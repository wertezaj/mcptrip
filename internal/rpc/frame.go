package rpc

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
)

// MaxFrameSize excludes the trailing '\n'.
const MaxFrameSize = 16 << 20

const readBufferSize = 64 << 10

var (
	// ErrFrameTooLarge is sticky on a Reader: after it the stream is no longer
	// aligned to a frame boundary.
	ErrFrameTooLarge = errors.New("rpc: frame exceeds size limit")
	ErrFrameNewline  = errors.New("rpc: frame contains a newline")
)

// Reader never buffers more than max+readBufferSize bytes for one frame.
// It is not safe for concurrent use.
type Reader struct {
	br  *bufio.Reader
	max int
	err error
}

func NewReader(r io.Reader) *Reader { return NewReaderSize(r, MaxFrameSize) }

func NewReaderSize(r io.Reader, max int) *Reader {
	if max <= 0 || max > MaxFrameSize {
		max = MaxFrameSize
	}
	return &Reader{br: bufio.NewReaderSize(r, readBufferSize), max: max}
}

// ReadFrame strips only the '\n'; a preceding '\r' is kept so frame+"\n"
// reproduces the input exactly. A final frame without '\n' is returned with
// io.ErrUnexpectedEOF; the next call returns io.EOF.
func (r *Reader) ReadFrame() ([]byte, error) {
	if r.err != nil {
		return nil, r.err
	}
	frame := []byte{}
	for {
		chunk, err := r.br.ReadSlice('\n')
		if n := len(chunk); n > 0 && chunk[n-1] == '\n' {
			chunk = chunk[:n-1]
		}
		if len(frame)+len(chunk) > r.max {
			r.err = fmt.Errorf("%w: more than %d bytes", ErrFrameTooLarge, r.max)
			return nil, r.err
		}
		// ReadSlice's result is only valid until the next read.
		frame = append(frame, chunk...)

		switch {
		case err == nil:
			return frame, nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			r.err = io.EOF
			if len(frame) == 0 {
				return nil, io.EOF
			}
			return frame, io.ErrUnexpectedEOF
		default:
			r.err = err
			return nil, err
		}
	}
}

// Writer emits each frame with a single Write under a mutex, so concurrent
// callers never interleave bytes.
type Writer struct {
	mu  sync.Mutex
	w   io.Writer
	max int
}

func NewWriter(w io.Writer) *Writer { return &Writer{w: w, max: MaxFrameSize} }

func (w *Writer) WriteFrame(frame []byte) error {
	if len(frame) > w.max {
		return fmt.Errorf("%w: %d bytes, limit %d", ErrFrameTooLarge, len(frame), w.max)
	}
	if bytes.IndexByte(frame, '\n') >= 0 {
		return ErrFrameNewline
	}
	buf := make([]byte, len(frame)+1)
	copy(buf, frame)
	buf[len(frame)] = '\n'

	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.w.Write(buf); err != nil {
		return fmt.Errorf("rpc: write frame: %w", err)
	}
	return nil
}

func (w *Writer) WriteMessage(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("rpc: marshal message: %w", err)
	}
	return w.WriteFrame(b)
}
