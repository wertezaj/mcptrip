//go:build unix

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wertezaj/mcptrip/internal/mcp"
)

// runTap's child inherits the environment, so t.Setenv(helperEnv, mode)
// turns the test binary into the fake server.
const helperEnv = "MCPTRIP_TAP_HELPER"

func TestMain(m *testing.M) {
	if mode := os.Getenv(helperEnv); mode != "" {
		os.Exit(fakeServer(mode))
	}
	os.Exit(m.Run())
}

// The space after "tools": forces the trace to keep "raw".
const toolsResult = `{"tools": [{"name":"read_file","inputSchema":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}},{"name":"echo","inputSchema":{"type":"object"}}]}`

func fakeServer(mode string) int {
	fmt.Fprintln(os.Stderr, "Starting default (STDIO) server...")
	in := bufio.NewReader(os.Stdin)
	for {
		line, err := in.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			return 0
		}
		if err != nil {
			return 1
		}
		if mode == "crash" {
			return 7
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(line, &req) != nil {
			continue
		}
		var out string
		switch req.Method {
		case "initialize":
			out = `{"method":"notifications/tools/list_changed","jsonrpc":"2.0"}` + "\n" +
				`{"result":{"protocolVersion":"2025-11-25"},"jsonrpc":"2.0","id":` + string(req.ID) + "}\n"
		case "tools/list":
			out = `{"result":` + toolsResult + `,"jsonrpc":"2.0","id":` + string(req.ID) + "}\n"
		default:
			out = `{"jsonrpc":"2.0","id":` + string(req.ID) + `,"error":{"code":-32601,"message":"Method not found"}}` + "\n"
		}
		if _, err := os.Stdout.WriteString(out); err != nil {
			return 1
		}
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type tapRun struct {
	clientW *io.PipeWriter
	stdout  chan string
	stderr  *syncBuffer
	code    chan int
	trace   string
}

func startTap(t *testing.T, ctx context.Context, mode string) *tapRun {
	t.Helper()
	t.Setenv(helperEnv, mode)
	t.Setenv("GORACE", "atexit_sleep_ms=0")

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	r := &tapRun{
		clientW: stdinW,
		stdout:  make(chan string, 64),
		stderr:  &syncBuffer{},
		code:    make(chan int, 1),
		trace:   filepath.Join(t.TempDir(), "trace.jsonl"),
	}
	go func() {
		defer close(r.stdout)
		br := bufio.NewReader(stdoutR)
		for {
			line, err := br.ReadString('\n')
			if line != "" {
				r.stdout <- line
			}
			if err != nil {
				return
			}
		}
	}()
	args := []string{"--out", r.trace, "--grace", "500ms", "--", os.Args[0]}
	go func() {
		code := runTap(ctx, args, stdinR, stdoutW, r.stderr)
		// tap never closes its stdout.
		if err := stdoutW.Close(); err != nil {
			t.Errorf("close tap stdout: %v", err)
		}
		r.code <- code
	}()
	t.Cleanup(func() { stdinW.Close() })
	return r
}

func (r *tapRun) send(t *testing.T, line string) {
	t.Helper()
	if _, err := io.WriteString(r.clientW, line+"\n"); err != nil {
		t.Fatalf("client write: %v", err)
	}
}

func (r *tapRun) recv(t *testing.T) string {
	t.Helper()
	select {
	case line, ok := <-r.stdout:
		if !ok {
			t.Fatal("tap stdout closed")
		}
		return line
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for tap output")
	}
	return ""
}

func (r *tapRun) wait(t *testing.T) int {
	t.Helper()
	select {
	case c := <-r.code:
		return c
	case <-time.After(10 * time.Second):
		t.Fatal("runTap did not return")
	}
	return -1
}

func readTrace(t *testing.T, path string) []traceRecord {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var recs []traceRecord
	for i, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		var rec traceRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("trace line %d %q: %v", i+1, line, err)
		}
		if rec.Seq != uint64(i+1) {
			t.Fatalf("trace line %d has seq %d", i+1, rec.Seq)
		}
		if _, err := time.Parse(time.RFC3339Nano, rec.Time); err != nil {
			t.Fatalf("trace line %d ts: %v", i+1, err)
		}
		recs = append(recs, rec)
	}
	return recs
}

func exactBytes(t *testing.T, rec traceRecord) string {
	t.Helper()
	if rec.Raw != nil {
		return *rec.Raw
	}
	if rec.Frame == nil {
		t.Fatalf("frame record without bytes: %+v", rec)
	}
	return string(rec.Frame)
}

func TestTapProxiesAndTraces(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r := startTap(t, ctx, "serve")

	clientFrames := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}`,
		`not json`,
		`{"jsonrpc":"2.0","id":"t","method":"tools/list"}`,
	}
	wantServer := []string{
		`{"method":"notifications/tools/list_changed","jsonrpc":"2.0"}`,
		`{"result":{"protocolVersion":"2025-11-25"},"jsonrpc":"2.0","id":1}`,
		`{"result":` + toolsResult + `,"jsonrpc":"2.0","id":"t"}`,
	}
	r.send(t, clientFrames[0])
	for _, want := range wantServer[:2] {
		if got := r.recv(t); got != want+"\n" {
			t.Fatalf("client received %q, want %q", got, want)
		}
	}
	r.send(t, clientFrames[1])
	r.send(t, clientFrames[2])
	if got := r.recv(t); got != wantServer[2]+"\n" {
		t.Fatalf("client received %q, want %q", got, wantServer[2])
	}
	r.clientW.Close()

	if code := r.wait(t); code != 0 {
		t.Fatalf("exit code %d, stderr:\n%s", code, r.stderr.String())
	}

	snap, err := mcp.HashToolsList(json.RawMessage(toolsResult))
	if err != nil {
		t.Fatal(err)
	}
	stderr := r.stderr.String()
	if !strings.Contains(stderr, "Starting default (STDIO) server...\n") {
		t.Errorf("server stderr not passed through: %q", stderr)
	}
	if !strings.Contains(stderr, "tools/list sha256="+snap.SHA256+" tools=2") {
		t.Errorf("hash line missing from stderr: %q", stderr)
	}

	recs := readTrace(t, r.trace)
	if recs[0].Event != "start" || recs[0].Pid == 0 || recs[0].Argv[0] != os.Args[0] {
		t.Errorf("first record = %+v, want start event", recs[0])
	}
	last := recs[len(recs)-1]
	if last.Event != "exit" || last.ExitCode == nil || *last.ExitCode != 0 {
		t.Errorf("last record = %+v, want exit 0", last)
	}

	var c2s, s2c []string
	var hashEvents []traceRecord
	for _, rec := range recs {
		switch {
		case rec.Dir == "c2s":
			c2s = append(c2s, exactBytes(t, rec))
		case rec.Dir == "s2c":
			s2c = append(s2c, exactBytes(t, rec))
		case rec.Event == "tools_list":
			hashEvents = append(hashEvents, rec)
		case rec.Event == "error":
			t.Errorf("unexpected error record: %s", rec.Error)
		}
	}
	if strings.Join(c2s, "\n") != strings.Join(clientFrames, "\n") {
		t.Errorf("c2s frames:\n%q\nwant\n%q", c2s, clientFrames)
	}
	if strings.Join(s2c, "\n") != strings.Join(wantServer, "\n") {
		t.Errorf("s2c frames:\n%q\nwant\n%q", s2c, wantServer)
	}
	if len(hashEvents) != 1 {
		t.Fatalf("got %d tools_list events, want 1", len(hashEvents))
	}
	h := hashEvents[0]
	if h.SHA256 != snap.SHA256 || string(h.ID) != `"t"` || *h.ToolCount != 2 ||
		strings.Join(h.ToolNames, ",") != "echo,read_file" {
		t.Errorf("tools_list event = %+v", h)
	}

	kinds := map[string]string{}
	for _, rec := range recs {
		if rec.Dir != "" {
			kinds[exactBytes(t, rec)] = rec.Kind
		}
	}
	for frame, want := range map[string]string{
		clientFrames[1]: "invalid",
		clientFrames[2]: "request",
		wantServer[0]:   "notification",
		wantServer[2]:   "response",
	} {
		if kinds[frame] != want {
			t.Errorf("kind of %.40q = %q, want %q", frame, kinds[frame], want)
		}
	}
}

func TestTapServerExitsFirst(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r := startTap(t, ctx, "crash")
	r.send(t, `{"jsonrpc":"2.0","id":1,"method":"initialize"}`)
	if code := r.wait(t); code != 7 {
		t.Fatalf("exit code %d, want the server's 7; stderr:\n%s", code, r.stderr.String())
	}
	recs := readTrace(t, r.trace)
	last := recs[len(recs)-1]
	if last.Event != "exit" || last.ExitCode == nil || *last.ExitCode != 7 {
		t.Fatalf("last record = %+v", last)
	}
}

func TestTapContextCancelKillsServer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := startTap(t, ctx, "serve")
	r.send(t, `{"jsonrpc":"2.0","id":1,"method":"initialize"}`)
	r.recv(t)
	r.recv(t)

	cancel()
	if code := r.wait(t); code != 1 {
		t.Fatalf("exit code %d, want 1 after kill", code)
	}
	recs := readTrace(t, r.trace)
	last := recs[len(recs)-1]
	if last.Event != "exit" || last.ExitCode != nil || last.ExitState != "signal: killed" {
		t.Fatalf("last record = %+v, want killed", last)
	}
}

func TestTapUsageErrors(t *testing.T) {
	ctx := context.Background()
	out := filepath.Join(t.TempDir(), "t.jsonl")
	for name, args := range map[string][]string{
		"no out":       {"--", "true"},
		"no command":   {"--out", out},
		"bad grace":    {"--out", out, "--grace", "0s", "--", "true"},
		"unknown flag": {"--bogus", "--", "true"},
	} {
		var stderr syncBuffer
		if code := runTap(ctx, args, strings.NewReader(""), io.Discard, &stderr); code != 2 {
			t.Errorf("%s: exit code %d, want 2", name, code)
		}
	}
	var stderr syncBuffer
	if code := runTap(ctx, []string{"--out", out, "--", "/nonexistent/mcptrip-server"},
		strings.NewReader(""), io.Discard, &stderr); code != 1 {
		t.Errorf("missing server binary: exit code %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "start server") {
		t.Errorf("stderr = %q", stderr.String())
	}
}

func TestSetFrameBytes(t *testing.T) {
	tests := []struct {
		in        string
		wantFrame string
		wantRaw   *string
		wantB64   bool
	}{
		{in: `{"a":1}`, wantFrame: `{"a":1}`},
		{in: `{"a": 1}`, wantFrame: `{"a":1}`, wantRaw: ptr(`{"a": 1}`)},
		{in: "{\"a\":1}\r", wantFrame: `{"a":1}`, wantRaw: ptr("{\"a\":1}\r")},
		{in: `{"h":"<b>"}`, wantFrame: `{"h":"<b>"}`},
		{in: ``, wantRaw: ptr(``)},
		{in: `nope`, wantRaw: ptr(`nope`)},
		{in: "{\"a\":\"\xff\"}", wantB64: true},
	}
	for _, tc := range tests {
		var rec traceRecord
		setFrameBytes(&rec, []byte(tc.in))
		if string(rec.Frame) != tc.wantFrame {
			t.Errorf("%q: frame = %q, want %q", tc.in, rec.Frame, tc.wantFrame)
		}
		if (rec.Raw == nil) != (tc.wantRaw == nil) || (rec.Raw != nil && *rec.Raw != *tc.wantRaw) {
			t.Errorf("%q: raw = %v, want %v", tc.in, rec.Raw, tc.wantRaw)
		}
		if (rec.RawBase64 != "") != tc.wantB64 {
			t.Errorf("%q: raw_b64 = %q", tc.in, rec.RawBase64)
		}
	}
}

func TestTraceWriterDoesNotEscapeHTML(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.jsonl")
	w, err := createTrace(path)
	if err != nil {
		t.Fatal(err)
	}
	var rec traceRecord
	setFrameBytes(&rec, []byte(`{"h":"<b>&"}`))
	if err := w.write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.close(); err != nil {
		t.Fatal(err)
	}
	if err := w.write(rec); !errors.Is(err, errTraceClosed) {
		t.Fatalf("write after close: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(data, []byte(`"frame":{"h":"<b>&"}`)) {
		t.Fatalf("trace line %q escapes or alters the frame", data)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("trace mode = %v, %v; want 0600", info.Mode().Perm(), err)
	}
}

func ptr(s string) *string { return &s }
