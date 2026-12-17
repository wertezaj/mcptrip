//go:build unix

package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wertezaj/mcptrip/internal/rpc"
)

// With helperEnv set, the test binary runs as the child process.
const helperEnv = "MCPTRIP_TRANSPORT_HELPER"

func TestMain(m *testing.M) {
	if mode := os.Getenv(helperEnv); mode != "" {
		os.Exit(runHelper(mode))
	}
	os.Exit(m.Run())
}

func runHelper(mode string) int {
	switch mode {
	case "echo":
		fmt.Fprintln(os.Stderr, "helper: starting")
		if _, err := io.Copy(os.Stdout, os.Stdin); err != nil {
			return 1
		}
		return 0
	case "exit3":
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			return 1
		}
		return 3
	case "ignore-eof":
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			return 1
		}
		// select {} would trip the runtime deadlock detector without -race.
		for {
			time.Sleep(time.Hour)
		}
	case "no-read", "sleep":
		for {
			time.Sleep(time.Hour)
		}
	case "grandchild":
		// The grandchild inherits the process group but none of our pipes,
		// so only a group kill can reach it.
		gc := exec.Command(os.Args[0])
		gc.Env = append(os.Environ(), helperEnv+"=sleep")
		if err := gc.Start(); err != nil {
			return 1
		}
		fmt.Println(gc.Process.Pid)
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			return 1
		}
		return 0
	case "oversized":
		out := append(bytes.Repeat([]byte{'x'}, rpc.MaxFrameSize+1), "\n{\"after\":true}\n"...)
		if _, err := os.Stdout.Write(out); err != nil {
			return 1
		}
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			return 1
		}
		return 0
	case "flood":
		line := bytes.Repeat([]byte{'y'}, 1023)
		line = append(line, '\n')
		for i := 0; i < 4096; i++ {
			if _, err := os.Stdout.Write(line); err != nil {
				return 1
			}
			if _, err := os.Stderr.Write(line); err != nil {
				return 1
			}
		}
		return 0
	}
	return 99
}

func startHelper(t *testing.T, ctx context.Context, mode string, cfg Config) *Stdio {
	t.Helper()
	cfg.Path = os.Args[0]
	// Race-enabled binaries sleep 1s at exit by default, which would make
	// helpers outlive short grace periods.
	cfg.Env = append(os.Environ(), helperEnv+"="+mode, "GORACE=atexit_sleep_ms=0")
	s, err := Start(ctx, cfg)
	if err != nil {
		t.Fatalf("Start(%s): %v", mode, err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return s
}

func timeoutCtx(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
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

func TestEchoRoundTripAndStderrSeparation(t *testing.T) {
	ctx := timeoutCtx(t, 10*time.Second)
	var stderr syncBuffer
	s := startHelper(t, ctx, "echo", Config{Stderr: &stderr})

	frames := []string{`{"jsonrpc":"2.0","id":1,"method":"ping"}`, ``, `{"jsonrpc":"2.0","method":"n"}`}
	for _, f := range frames {
		if err := s.WriteFrame(ctx, []byte(f)); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range frames {
		got, err := s.ReadFrame(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	if err := s.CloseStdin(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadFrame(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("after stdin close: err = %v, want io.EOF", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := stderr.String(); got != "helper: starting\n" {
		t.Fatalf("stderr = %q", got)
	}
	if code := s.ProcessState().ExitCode(); code != 0 {
		t.Fatalf("exit code = %d", code)
	}
}

func TestExitCodeReported(t *testing.T) {
	s := startHelper(t, timeoutCtx(t, 10*time.Second), "exit3", Config{})
	if err := s.Close(); err != nil {
		t.Fatalf("non-zero exit must not be a Close error: %v", err)
	}
	if code := s.ProcessState().ExitCode(); code != 3 {
		t.Fatalf("exit code = %d, want 3", code)
	}
}

func TestReadFrameHonoursContext(t *testing.T) {
	s := startHelper(t, timeoutCtx(t, 10*time.Second), "echo", Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.ReadFrame(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	ctx2 := timeoutCtx(t, 5*time.Second)
	if err := s.WriteFrame(ctx2, []byte("late")); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ReadFrame(ctx2); err != nil || string(got) != "late" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestWriteFrameTimesOutWhenChildDoesNotRead(t *testing.T) {
	s := startHelper(t, timeoutCtx(t, 10*time.Second), "no-read", Config{StopGrace: 100 * time.Millisecond})
	frame := bytes.Repeat([]byte{'z'}, 64<<10)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	var err error
	for i := 0; i < 64 && err == nil; i++ {
		err = s.WriteFrame(ctx, frame)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if err := s.WriteFrame(timeoutCtx(t, time.Second), []byte("x")); err == nil {
		t.Fatal("write after failed write succeeded")
	}
}

func TestWriteFrameCancelWithoutDeadline(t *testing.T) {
	s := startHelper(t, timeoutCtx(t, 10*time.Second), "no-read", Config{StopGrace: 100 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	frame := bytes.Repeat([]byte{'z'}, 64<<10)
	var err error
	for i := 0; i < 64 && err == nil; i++ {
		err = s.WriteFrame(ctx, frame)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want Canceled", err)
	}
}

func TestCloseKillsChildIgnoringStdinEOF(t *testing.T) {
	const grace = 200 * time.Millisecond
	s := startHelper(t, timeoutCtx(t, 10*time.Second), "ignore-eof", Config{StopGrace: grace})
	start := time.Now()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed < grace || elapsed > grace+3*time.Second {
		t.Fatalf("Close took %v, want about the %v grace period", elapsed, grace)
	}
	ws := s.ProcessState().Sys().(syscall.WaitStatus)
	if !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("child state = %v, want killed by SIGKILL", s.ProcessState())
	}
}

func TestCloseKillsWholeProcessGroup(t *testing.T) {
	ctx := timeoutCtx(t, 10*time.Second)
	s := startHelper(t, ctx, "grandchild", Config{StopGrace: 100 * time.Millisecond})
	line, err := s.ReadFrame(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gcPid, err := strconv.Atoi(string(line))
	if err != nil {
		t.Fatalf("grandchild pid %q: %v", line, err)
	}
	if pgid, err := syscall.Getpgid(gcPid); err != nil || pgid != s.Pid() {
		t.Fatalf("grandchild pgid = %d, %v; want %d", pgid, err, s.Pid())
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if code := s.ProcessState().ExitCode(); code != 0 {
		t.Fatalf("leader exit code = %d", code)
	}
	waitGone(t, gcPid)
}

func TestStartContextCancelKillsGroup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := startHelper(t, ctx, "grandchild", Config{StopGrace: 5 * time.Second})
	line, err := s.ReadFrame(timeoutCtx(t, 5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	gcPid, err := strconv.Atoi(string(line))
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	// No Close: the EOF must come from os/exec's ctx watcher killing the group.
	readCtx := timeoutCtx(t, 2*time.Second)
	if _, err := s.ReadFrame(readCtx); !errors.Is(err, io.EOF) {
		t.Fatalf("after cancel: err = %v, want io.EOF", err)
	}
	waitGone(t, gcPid)
}

func TestOversizedFrameDoesNotBlockShutdown(t *testing.T) {
	ctx := timeoutCtx(t, 20*time.Second)
	s := startHelper(t, ctx, "oversized", Config{})
	if _, err := s.ReadFrame(ctx); !errors.Is(err, rpc.ErrFrameTooLarge) {
		t.Fatalf("err = %v, want ErrFrameTooLarge", err)
	}
	if _, err := s.ReadFrame(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("after oversized frame: err = %v, want io.EOF", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if code := s.ProcessState().ExitCode(); code != 0 {
		t.Fatalf("exit code = %d: child blocked on stdout and was killed", code)
	}
}

func TestCloseDrainsUnreadOutput(t *testing.T) {
	s := startHelper(t, timeoutCtx(t, 20*time.Second), "flood", Config{StopGrace: 10 * time.Second})
	start := time.Now()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if code := s.ProcessState().ExitCode(); code != 0 {
		t.Fatalf("exit code = %d, want 0 (child must finish writing, not be killed)", code)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("Close took %v", time.Since(start))
	}
}

func TestStartErrors(t *testing.T) {
	ctx := timeoutCtx(t, 5*time.Second)
	if _, err := Start(ctx, Config{}); err == nil {
		t.Error("empty path accepted")
	}
	if _, err := Start(ctx, Config{Path: "/nonexistent/mcptrip-test-binary"}); err == nil {
		t.Error("missing binary accepted")
	}
}

func waitGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err == nil {
			// Field 3 is the state; the command name in field 2 is in parens.
			if fields := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:])); len(fields) > 0 && fields[0] == "Z" {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("pid %d still alive", pid)
}
