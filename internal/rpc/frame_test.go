package rpc

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
)

func readAll(t *testing.T, r *Reader) ([]string, error) {
	t.Helper()
	var frames []string
	for {
		f, err := r.ReadFrame()
		if err == nil || errors.Is(err, io.ErrUnexpectedEOF) {
			frames = append(frames, string(f))
		}
		if err != nil {
			return frames, err
		}
	}
}

func TestReaderSplitsFrames(t *testing.T) {
	in := "{\"a\":1}\n\n{\"b\":2}\r\n{\"c\":3}\n"
	frames, err := readAll(t, NewReader(strings.NewReader(in)))
	if !errors.Is(err, io.EOF) {
		t.Fatalf("err = %v, want io.EOF", err)
	}
	want := []string{`{"a":1}`, ``, "{\"b\":2}\r", `{"c":3}`}
	if strings.Join(frames, "|") != strings.Join(want, "|") {
		t.Fatalf("frames = %q, want %q", frames, want)
	}
	var rebuilt strings.Builder
	for _, f := range frames {
		rebuilt.WriteString(f + "\n")
	}
	if rebuilt.String() != in {
		t.Fatalf("rebuilt %q != input %q", rebuilt.String(), in)
	}
}

func TestReaderPartialFinalFrame(t *testing.T) {
	r := NewReader(strings.NewReader("{\"a\":1}\n{\"tail\""))
	frames, err := readAll(t, r)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
	if len(frames) != 2 || frames[1] != `{"tail"` {
		t.Fatalf("frames = %q", frames)
	}
	if _, err := r.ReadFrame(); !errors.Is(err, io.EOF) {
		t.Fatalf("after partial frame: err = %v, want io.EOF", err)
	}
}

func TestReaderFrameLargerThanBuffer(t *testing.T) {
	big := strings.Repeat("x", 3*readBufferSize+17)
	// HalfReader forces short reads, so the frame spans many ReadSlice chunks.
	r := NewReader(iotest.HalfReader(strings.NewReader(big + "\nnext\n")))
	frames, err := readAll(t, r)
	if !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if len(frames) != 2 || frames[0] != big || frames[1] != "next" {
		t.Fatalf("got %d frames, first len %d", len(frames), len(frames[0]))
	}
}

func TestReaderSizeLimit(t *testing.T) {
	const max = 10
	exact := strings.Repeat("a", max)
	r := NewReaderSize(strings.NewReader(exact+"\n"+exact+"b\nnever\n"), max)

	f, err := r.ReadFrame()
	if err != nil || string(f) != exact {
		t.Fatalf("frame at limit: %q, %v", f, err)
	}
	f, err = r.ReadFrame()
	if !errors.Is(err, ErrFrameTooLarge) || f != nil {
		t.Fatalf("over limit: %q, %v; want ErrFrameTooLarge", f, err)
	}
	if _, err := r.ReadFrame(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("after overflow: err = %v, want sticky ErrFrameTooLarge", err)
	}
}

func TestReaderDefaultLimitStopsEarly(t *testing.T) {
	src := &countingReader{remaining: MaxFrameSize + 4*readBufferSize}
	_, err := NewReader(src).ReadFrame()
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("err = %v, want ErrFrameTooLarge", err)
	}
	if src.read > MaxFrameSize+2*readBufferSize {
		t.Fatalf("read %d bytes before rejecting; want at most limit + 2 buffers", src.read)
	}
}

type countingReader struct{ remaining, read int }

func (c *countingReader) Read(p []byte) (int, error) {
	if c.remaining == 0 {
		return 0, io.EOF
	}
	n := min(len(p), c.remaining)
	for i := range p[:n] {
		p[i] = 'x'
	}
	c.remaining -= n
	c.read += n
	return n, nil
}

func TestReaderPropagatesReadError(t *testing.T) {
	boom := errors.New("boom")
	r := NewReader(io.MultiReader(strings.NewReader("{}\n{\"x\""), iotest.ErrReader(boom)))
	if f, err := r.ReadFrame(); err != nil || string(f) != "{}" {
		t.Fatalf("first frame: %q, %v", f, err)
	}
	if _, err := r.ReadFrame(); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if _, err := r.ReadFrame(); !errors.Is(err, boom) {
		t.Fatalf("err not sticky: %v", err)
	}
}

func TestWriterRejectsBadFrames(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	if err := w.WriteFrame([]byte("{\"a\":\n1}")); !errors.Is(err, ErrFrameNewline) {
		t.Fatalf("newline frame: err = %v", err)
	}
	if err := w.WriteFrame(make([]byte, MaxFrameSize+1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized frame: err = %v", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("rejected frames wrote %d bytes", buf.Len())
	}
}

func TestWriterMessageEscapesNewlines(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	n := &Notification{JSONRPC: Version, Method: "x", Params: []byte(`{"s":"a\nb"}`)}
	if err := w.WriteMessage(n); err != nil {
		t.Fatal(err)
	}
	if bytes.Count(buf.Bytes(), []byte{'\n'}) != 1 {
		t.Fatalf("output %q is not exactly one frame", buf.String())
	}
}

func TestWriterConcurrentFramesStayIntact(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	const writers, perWriter = 8, 200
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		frame := []byte(strings.Repeat(string(rune('a'+i)), 512))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				if err := w.WriteFrame(frame); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()

	frames, err := readAll(t, NewReader(&buf))
	if !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if len(frames) != writers*perWriter {
		t.Fatalf("got %d frames, want %d", len(frames), writers*perWriter)
	}
	for _, f := range frames {
		if len(f) != 512 || strings.Count(f, f[:1]) != 512 {
			t.Fatalf("interleaved frame: %.40q", f)
		}
	}
}
