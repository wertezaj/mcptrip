package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/wertezaj/mcptrip/internal/mcp"
	"github.com/wertezaj/mcptrip/internal/rpc"
	"github.com/wertezaj/mcptrip/internal/transport"
)

const tapUsage = `usage: mcptrip tap --out trace.jsonl [--grace 2s] [--write-timeout 30s] -- <cmd> [args...]

Runs <cmd> as an MCP stdio server and proxies frames between this process's
stdin/stdout and the server unchanged. Every frame is appended to the trace
file before it is forwarded. The server's stderr is passed through to this
process's stderr and is not traced.

`

type tapOptions struct {
	out          string
	grace        time.Duration
	writeTimeout time.Duration
	argv         []string
}

func parseTapArgs(args []string, stderr io.Writer) (tapOptions, error) {
	fs := flag.NewFlagSet("tap", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), tapUsage)
		fs.PrintDefaults()
	}
	var o tapOptions
	fs.StringVar(&o.out, "out", "", "trace file to write (`path`, .jsonl); required")
	fs.DurationVar(&o.grace, "grace", 2*time.Second,
		"after the client closes stdin, how long the server gets to exit before its process group is killed")
	fs.DurationVar(&o.writeTimeout, "write-timeout", 30*time.Second,
		"limit for one frame write to the server's stdin; exceeding it ends the session")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	o.argv = fs.Args()
	switch {
	case o.out == "":
		return o, errors.New("tap: --out is required")
	case len(o.argv) == 0:
		return o, errors.New("tap: missing server command after --")
	case o.grace <= 0 || o.writeTimeout <= 0:
		return o, errors.New("tap: --grace and --write-timeout must be positive")
	}
	return o, nil
}

// runTap returns the server's exit code, 2 on usage errors, 1 otherwise.
func runTap(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	opts, err := parseTapArgs(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "mcptrip: %v\n", err)
		return 2
	}

	trace, err := createTrace(opts.out)
	if err != nil {
		fmt.Fprintf(stderr, "mcptrip tap: %v\n", err)
		return 1
	}
	t := &tapper{trace: trace, stderr: stderr, writeTimeout: opts.writeTimeout, pending: map[string]bool{}}

	proc, err := transport.Start(ctx, transport.Config{
		Path:      opts.argv[0],
		Args:      opts.argv[1:],
		Stderr:    stderr,
		StopGrace: opts.grace,
	})
	if err != nil {
		t.fail("start server", err)
		t.finish()
		return 1
	}
	t.proc = proc
	t.writeEvent(traceRecord{Event: "start", Argv: opts.argv, Pid: proc.Pid()})

	c2sDone := make(chan struct{})
	s2cDone := make(chan struct{})
	go func() {
		defer close(c2sDone)
		t.clientToServer(ctx, stdin)
	}()
	go func() {
		defer close(s2cDone)
		t.serverToClient(ctx, stdout)
	}()

	select {
	case <-s2cDone:
	case <-ctx.Done():
	case <-c2sDone:
		// Let the server flush its last responses and exit on its own before
		// Close escalates to SIGKILL.
		grace := time.NewTimer(opts.grace)
		select {
		case <-s2cDone:
		case <-ctx.Done():
		case <-grace.C:
		}
		grace.Stop()
	}

	if err := proc.Close(); err != nil {
		t.fail("shut down server", err)
	}
	// serverToClient can still be blocked on a client that stopped reading.
	waitTimer := time.NewTimer(opts.grace)
	select {
	case <-s2cDone:
	case <-waitTimer.C:
		t.fail("shut down", errors.New("client is not reading stdout; abandoning server-to-client forwarder"))
	}
	waitTimer.Stop()
	// clientToServer is not awaited: a read on a blocking stdin fd cannot be
	// interrupted. finish() turns its remaining writes into no-ops.

	code := 1
	rec := traceRecord{Event: "exit"}
	if st := proc.ProcessState(); st != nil {
		rec.ExitState = st.String()
		if c := st.ExitCode(); c >= 0 {
			code = c
			rec.ExitCode = &c
		}
	}
	t.writeEvent(rec)
	t.finish()
	return code
}

type tapper struct {
	proc         *transport.Stdio
	writeTimeout time.Duration

	mu          sync.Mutex // guards the fields below
	trace       *traceWriter
	stderr      io.Writer
	finished    bool
	traceFailed bool
	pending     map[string]bool // rpc.IDKey of in-flight tools/list requests
}

func (t *tapper) clientToServer(ctx context.Context, stdin io.Reader) {
	r := rpc.NewReader(stdin)
	for {
		frame, rerr := r.ReadFrame()
		if rerr == nil || errors.Is(rerr, io.ErrUnexpectedEOF) {
			msg := t.recordFrame("c2s", frame, rerr != nil)
			t.observeClient(msg)

			wctx, cancel := context.WithTimeout(ctx, t.writeTimeout)
			err := t.proc.WriteFrame(wctx, frame)
			cancel()
			if err != nil {
				t.fail("forward to server", err)
				return
			}
		}
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) && !errors.Is(rerr, io.ErrUnexpectedEOF) {
				t.fail("read client stdin", rerr)
			}
			if err := t.proc.CloseStdin(); err != nil {
				t.fail("close server stdin", err)
			}
			return
		}
	}
}

func (t *tapper) serverToClient(ctx context.Context, stdout io.Writer) {
	for {
		frame, rerr := t.proc.ReadFrame(ctx)
		if rerr == nil || errors.Is(rerr, io.ErrUnexpectedEOF) {
			msg := t.recordFrame("s2c", frame, rerr != nil)
			t.observeServer(msg)

			line := make([]byte, len(frame)+1)
			copy(line, frame)
			line[len(frame)] = '\n'
			if _, err := stdout.Write(line); err != nil {
				t.fail("forward to client", err)
				return
			}
			continue
		}
		if !errors.Is(rerr, io.EOF) {
			t.fail("read server stdout", rerr)
		}
		return
	}
}

func (t *tapper) recordFrame(dir string, frame []byte, truncated bool) rpc.Message {
	rec := traceRecord{Dir: dir, Truncated: truncated}
	setFrameBytes(&rec, frame)
	msg, err := rpc.Decode(frame)
	rec.Kind = msg.Kind.String()
	switch {
	case err != nil:
		rec.Error = err.Error()
	case msg.Request != nil:
		rec.Method, rec.ID = msg.Request.Method, msg.Request.ID
	case msg.Notification != nil:
		rec.Method = msg.Notification.Method
	case msg.Response != nil:
		rec.ID = msg.Response.ID
	}
	t.writeEvent(rec)
	return msg
}

func (t *tapper) observeClient(msg rpc.Message) {
	if msg.Request == nil || msg.Request.Method != "tools/list" {
		return
	}
	key, err := rpc.IDKey(msg.Request.ID)
	if err != nil {
		return
	}
	t.mu.Lock()
	t.pending[key] = true
	t.mu.Unlock()
}

func (t *tapper) observeServer(msg rpc.Message) {
	if msg.Response == nil {
		return
	}
	key, err := rpc.IDKey(msg.Response.ID)
	if err != nil {
		return
	}
	t.mu.Lock()
	wasPending := t.pending[key]
	delete(t.pending, key)
	t.mu.Unlock()
	if !wasPending || msg.Response.Result == nil {
		return
	}

	snap, err := mcp.HashToolsList(msg.Response.Result)
	if err != nil {
		t.fail("hash tools/list", err)
		return
	}
	n := len(snap.Names)
	t.writeEvent(traceRecord{
		Event:      "tools_list",
		ID:         msg.Response.ID,
		SHA256:     snap.SHA256,
		ToolCount:  &n,
		ToolNames:  snap.Names,
		NextCursor: snap.NextCursor,
	})
	t.logf("tools/list sha256=%s tools=%d", snap.SHA256, n)
}

// A failed trace write is reported once; proxying continues regardless.
func (t *tapper) writeEvent(rec traceRecord) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finished {
		return
	}
	if err := t.trace.write(rec); err != nil && !t.traceFailed {
		t.traceFailed = true
		fmt.Fprintf(t.stderr, "mcptrip tap: %v; further trace records are dropped\n", err)
	}
}

func (t *tapper) fail(op string, err error) {
	msg := fmt.Sprintf("%s: %v", op, err)
	t.writeEvent(traceRecord{Event: "error", Error: msg})
	t.logf("%s", msg)
}

// Errors from writing diagnostics to stderr are not checked anywhere in tap:
// there is no other channel left to report them on.
func (t *tapper) logf(format string, args ...any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finished {
		return
	}
	fmt.Fprintf(t.stderr, "mcptrip tap: "+format+"\n", args...)
}

// finish makes later writeEvent/logf calls no-ops for the abandoned
// clientToServer goroutine.
func (t *tapper) finish() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.finished = true
	if err := t.trace.close(); err != nil {
		fmt.Fprintf(t.stderr, "mcptrip tap: %v\n", err)
	}
}
