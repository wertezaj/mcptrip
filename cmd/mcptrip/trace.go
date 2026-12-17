package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
	"unicode/utf8"
)

type traceRecord struct {
	Time string `json:"ts"`
	Seq  uint64 `json:"seq"`

	Dir       string          `json:"dir,omitempty"`
	Kind      string          `json:"kind,omitempty"`
	Method    string          `json:"method,omitempty"`
	ID        json.RawMessage `json:"id,omitempty"`
	Frame     json.RawMessage `json:"frame,omitempty"`
	Raw       *string         `json:"raw,omitempty"`
	RawBase64 string          `json:"raw_b64,omitempty"`
	Truncated bool            `json:"truncated,omitempty"`

	Event      string   `json:"event,omitempty"`
	Argv       []string `json:"argv,omitempty"`
	Pid        int      `json:"pid,omitempty"`
	SHA256     string   `json:"sha256,omitempty"`
	ToolCount  *int     `json:"tool_count,omitempty"`
	ToolNames  []string `json:"tool_names,omitempty"`
	NextCursor string   `json:"next_cursor,omitempty"`
	ExitCode   *int     `json:"exit_code,omitempty"`
	ExitState  string   `json:"exit_state,omitempty"`

	Error string `json:"error,omitempty"`
}

var errTraceClosed = errors.New("trace closed")

// seq and ts are assigned under mu, so file, seq and time order agree.
type traceWriter struct {
	mu     sync.Mutex
	f      *os.File
	seq    uint64
	closed bool
	err    error
	now    func() time.Time
}

func createTrace(path string) (*traceWriter, error) {
	// 0600: traces hold raw tool arguments and results, which may be secret.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open trace: %w", err)
	}
	return &traceWriter{f: f, now: time.Now}, nil
}

func (w *traceWriter) write(rec traceRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errTraceClosed
	}
	if w.err != nil {
		return w.err
	}
	w.seq++
	rec.Seq = w.seq
	rec.Time = w.now().UTC().Format(time.RFC3339Nano)

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(rec); err != nil {
		w.err = fmt.Errorf("encode trace record: %w", err)
		return w.err
	}
	if _, err := w.f.Write(buf.Bytes()); err != nil {
		w.err = fmt.Errorf("write trace: %w", err)
		return w.err
	}
	return nil
}

func (w *traceWriter) close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if err := w.f.Close(); err != nil {
		return fmt.Errorf("close trace: %w", err)
	}
	return nil
}

// setFrameBytes keeps the exact input recoverable: "raw" is added whenever
// the compacted "frame" differs from it, and non-UTF-8 input goes to raw_b64
// because JSON strings would replace invalid bytes.
func setFrameBytes(rec *traceRecord, frame []byte) {
	if !utf8.Valid(frame) {
		rec.RawBase64 = base64.StdEncoding.EncodeToString(frame)
		return
	}
	if !json.Valid(frame) {
		s := string(frame)
		rec.Raw = &s
		return
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, frame); err != nil {
		// Unreachable after json.Valid; fall back to the exact bytes.
		s := string(frame)
		rec.Raw = &s
		return
	}
	rec.Frame = compact.Bytes()
	if !bytes.Equal(compact.Bytes(), frame) {
		s := string(frame)
		rec.Raw = &s
	}
}
