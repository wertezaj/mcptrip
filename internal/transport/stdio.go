// Package transport runs MCP servers and exchanges JSON-RPC frames with them.
package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/wertezaj/mcptrip/internal/rpc"
)

const (
	defaultStopGrace    = 2 * time.Second
	defaultDrainTimeout = 2 * time.Second
	frameQueueLen       = 16
)

type Config struct {
	Path   string
	Args   []string
	Env    []string // nil inherits the parent environment
	Dir    string
	Stderr io.Writer // nil discards

	// StopGrace: time between closing the child's stdin and SIGKILL.
	StopGrace time.Duration
	// DrainTimeout bounds the wait for pipe EOF after SIGKILL.
	DrainTimeout time.Duration
}

type Stdio struct {
	cmd          *exec.Cmd
	pid          int
	stopGrace    time.Duration
	drainTimeout time.Duration

	stdin  *os.File
	stdout *os.File
	stderr *os.File

	writeMu     sync.Mutex
	stdinW      *rpc.Writer
	stdinBroken error
	stdinOnce   sync.Once
	stdinErr    error

	frames     chan frameResult
	closing    chan struct{}
	stdoutDone chan struct{}
	stderrDone chan struct{}
	stderrErr  error // written before stderrDone is closed

	closeOnce sync.Once
	closeErr  error
}

type frameResult struct {
	data []byte
	err  error
}

// Start runs the child in its own process group. When ctx is done the group
// is SIGKILLed; Close must still be called to reap it.
func Start(ctx context.Context, cfg Config) (*Stdio, error) {
	if cfg.Path == "" {
		return nil, errors.New("transport: empty command path")
	}
	attr := processGroupAttr()
	if attr == nil {
		return nil, errors.New("transport: stdio transport requires unix process groups")
	}

	var opened []*os.File
	closeOpened := func() error {
		var errs []error
		for _, f := range opened {
			if err := f.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
	newPipe := func() (r, w *os.File, err error) {
		r, w, err = os.Pipe()
		if err == nil {
			opened = append(opened, r, w)
		}
		return r, w, err
	}
	inR, inW, err := newPipe()
	if err != nil {
		return nil, fmt.Errorf("transport: stdin pipe: %w", err)
	}
	outR, outW, err := newPipe()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("transport: stdout pipe: %w", err), closeOpened())
	}
	errR, errW, err := newPipe()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("transport: stderr pipe: %w", err), closeOpened())
	}
	// WriteFrame relies on fd deadlines to honour its context.
	if err := inW.SetWriteDeadline(time.Time{}); err != nil {
		return nil, errors.Join(fmt.Errorf("transport: stdin pipe does not support deadlines: %w", err), closeOpened())
	}

	cmd := exec.CommandContext(ctx, cfg.Path, cfg.Args...)
	cmd.Env = cfg.Env
	cmd.Dir = cfg.Dir
	// *os.File values go to the child directly, so os/exec starts no copying
	// goroutines and Wait never closes the parent's ends.
	cmd.Stdin = inR
	cmd.Stdout = outW
	cmd.Stderr = errW
	cmd.SysProcAttr = attr
	cmd.Cancel = func() error { return killGroup(cmd.Process.Pid) }

	s := &Stdio{
		cmd:          cmd,
		stopGrace:    orDefault(cfg.StopGrace, defaultStopGrace),
		drainTimeout: orDefault(cfg.DrainTimeout, defaultDrainTimeout),
		stdin:        inW,
		stdout:       outR,
		stderr:       errR,
		stdinW:       rpc.NewWriter(inW),
		frames:       make(chan frameResult, frameQueueLen),
		closing:      make(chan struct{}),
		stdoutDone:   make(chan struct{}),
		stderrDone:   make(chan struct{}),
	}
	cmd.WaitDelay = s.drainTimeout

	if err := cmd.Start(); err != nil {
		return nil, errors.Join(fmt.Errorf("transport: start %s: %w", cfg.Path, err), closeOpened())
	}
	s.pid = cmd.Process.Pid

	stderrDst := cfg.Stderr
	if stderrDst == nil {
		stderrDst = io.Discard
	}
	go s.readStdout()
	go s.copyStderr(stderrDst)

	// Until the parent closes its copies of the child's ends, stdout and
	// stderr never report EOF.
	var errs []error
	for _, f := range []*os.File{inR, outW, errW} {
		if err := f.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return nil, errors.Join(fmt.Errorf("transport: close child pipe ends: %w", errors.Join(errs...)), s.Close())
	}
	return s, nil
}

// Pid is also the process group id.
func (s *Stdio) Pid() int { return s.pid }

// ProcessState is nil until Close returns.
func (s *Stdio) ProcessState() *os.ProcessState { return s.cmd.ProcessState }

// ReadFrame returns io.EOF after the last frame. A frame not taken because
// ctx ended stays queued.
func (s *Stdio) ReadFrame(ctx context.Context) ([]byte, error) {
	select {
	case fr, ok := <-s.frames:
		if !ok {
			return nil, io.EOF
		}
		return fr.data, fr.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// WriteFrame fails every later call after a failed write, because the pipe
// may hold a partial frame.
func (s *Stdio) WriteFrame(ctx context.Context, frame []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.stdinBroken != nil {
		return fmt.Errorf("transport: stdin unusable after earlier failure: %w", s.stdinBroken)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline() // the bool is not an error; zero time means none
	if err := s.stdin.SetWriteDeadline(deadline); err != nil {
		return fmt.Errorf("transport: set stdin deadline: %w", err)
	}
	// Cancellation without a deadline: a past deadline fails the pending Write.
	fired := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(fired)
		// Error dropped: SetWriteDeadline only fails once stdin is closed,
		// which already fails the pending Write.
		_ = s.stdin.SetWriteDeadline(time.Unix(1, 0))
	})
	err := s.stdinW.WriteFrame(frame)
	if !stop() {
		// Otherwise the callback could overwrite the next call's deadline.
		<-fired
	}
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = fmt.Errorf("%w (%w)", ctxErr, err)
	} else if errors.Is(err, os.ErrDeadlineExceeded) {
		// The fd deadline can fire before ctx's own timer marks ctx done.
		err = fmt.Errorf("%w (%w)", context.DeadlineExceeded, err)
	}
	s.stdinBroken = err
	return fmt.Errorf("transport: write child stdin: %w", err)
}

func (s *Stdio) CloseStdin() error {
	s.stdinOnce.Do(func() {
		if err := s.stdin.Close(); err != nil {
			s.stdinErr = fmt.Errorf("transport: close child stdin: %w", err)
		}
	})
	return s.stdinErr
}

// Close reaps the child. A non-zero exit is reported by ProcessState, not as
// an error.
func (s *Stdio) Close() error {
	s.closeOnce.Do(func() { s.closeErr = s.shutdown() })
	return s.closeErr
}

func (s *Stdio) shutdown() error {
	var errs []error
	close(s.closing)
	if err := s.CloseStdin(); err != nil {
		errs = append(errs, err)
	}

	waitFor(s.stdoutDone, s.stopGrace)

	// Killed unconditionally to remove descendants that outlived the leader.
	// The leader is not reaped yet, so its pid (the group id) cannot have
	// been reused.
	if err := killGroup(s.pid); err != nil {
		errs = append(errs, err)
	}

	outDone := waitFor(s.stdoutDone, s.drainTimeout)
	errDone := outDone && waitFor(s.stderrDone, s.drainTimeout)
	if !outDone || !errDone {
		// A process that left the group still holds a write end.
		errs = append(errs, errors.New("transport: pipes still open after process group kill; forcing close"))
	}
	if err := s.stdout.Close(); err != nil {
		errs = append(errs, fmt.Errorf("transport: close stdout: %w", err))
	}
	if err := s.stderr.Close(); err != nil {
		errs = append(errs, fmt.Errorf("transport: close stderr: %w", err))
	}
	if !waitFor(s.stdoutDone, s.drainTimeout) || !waitFor(s.stderrDone, s.drainTimeout) {
		errs = append(errs, errors.New("transport: reader goroutines did not exit after pipe close"))
	} else if s.stderrErr != nil {
		errs = append(errs, s.stderrErr)
	}

	if err := s.cmd.Wait(); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			errs = append(errs, fmt.Errorf("transport: wait: %w", err))
		}
	}
	return errors.Join(errs...)
}

func (s *Stdio) readStdout() {
	defer close(s.stdoutDone)

	r := rpc.NewReader(s.stdout)
	for {
		data, err := r.ReadFrame()
		if errors.Is(err, io.EOF) || errors.Is(err, os.ErrClosed) {
			break
		}
		if !s.deliver(frameResult{data: data, err: err}) || err != nil {
			break
		}
	}
	close(s.frames)

	// Keep the pipe empty until EOF so the child never blocks on stdout.
	// Error dropped: the data is discarded, and the only expected failure is
	// the forced close, which shutdown reports.
	_, _ = io.Copy(io.Discard, s.stdout)
}

func (s *Stdio) deliver(fr frameResult) bool {
	select {
	case s.frames <- fr:
		return true
	case <-s.closing:
		return false
	}
}

func (s *Stdio) copyStderr(dst io.Writer) {
	defer close(s.stderrDone)

	_, err := io.Copy(dst, s.stderr)
	if err == nil || errors.Is(err, os.ErrClosed) {
		return
	}
	s.stderrErr = fmt.Errorf("transport: copy child stderr: %w", err)
	// Keep draining so the child never blocks on stderr. Error dropped: the
	// first one is already recorded.
	_, _ = io.Copy(io.Discard, s.stderr)
}

func waitFor(ch <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ch:
		return true
	case <-t.C:
		return false
	}
}

func orDefault(d, def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return d
}
