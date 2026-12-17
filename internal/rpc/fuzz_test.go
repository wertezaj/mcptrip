package rpc

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"testing"
)

func FuzzReadFrame(f *testing.F) {
	seeds := []string{
		"",
		"\n",
		"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n",
		"a\r\nb\n\nc",
		"0123456789abcdef\n",
		"0123456789abcdefg\n",
		"\xff\xfe\x00\n",
	}
	for _, s := range seeds {
		f.Add([]byte(s), uint8(16))
	}
	f.Fuzz(func(t *testing.T, input []byte, limit uint8) {
		max := int(limit) + 1
		r := NewReaderSize(bytes.NewReader(input), max)
		var rebuilt []byte
		for i := 0; ; i++ {
			if i > len(input)+1 {
				t.Fatal("reader did not terminate")
			}
			frame, err := r.ReadFrame()
			if bytes.IndexByte(frame, '\n') >= 0 {
				t.Fatalf("frame contains newline: %q", frame)
			}
			if len(frame) > max {
				t.Fatalf("frame of %d bytes exceeds limit %d", len(frame), max)
			}
			switch {
			case err == nil:
				rebuilt = append(append(rebuilt, frame...), '\n')
			case errors.Is(err, io.ErrUnexpectedEOF):
				rebuilt = append(rebuilt, frame...)
			}
			if !bytes.HasPrefix(input, rebuilt) {
				t.Fatalf("rebuilt %q is not a prefix of input %q", rebuilt, input)
			}
			if err == nil {
				continue
			}
			switch {
			case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
				if !bytes.Equal(rebuilt, input) {
					t.Fatalf("EOF but rebuilt %q != input %q", rebuilt, input)
				}
			case errors.Is(err, ErrFrameTooLarge):
				// Rest of input is unread by design.
			default:
				t.Fatalf("unexpected error: %v", err)
			}
			return
		}
	})
}

func FuzzDecode(f *testing.F) {
	seeds := []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
		`{"method":"notifications/tools/list_changed","jsonrpc":"2.0"}`,
		`{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}`,
		`{"jsonrpc":"2.0","error":{"code":-32000,"message":"Bad Request: Server not initialized"},"id":null}`,
		`{"jsonrpc":"2.0","id":"x","result":{"tools":[]}}`,
		`[{"jsonrpc":"2.0","id":1,"method":"ping"}]`,
		`{"jsonrpc":"2.0","id":1,"method":"a","method":"b"}`,
		`{"jsonrpc":"2.0","id":1e400,"result":1}`,
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, frame []byte) {
		msg, err := Decode(frame)
		if err != nil {
			if msg.Kind != KindInvalid || msg.Request != nil || msg.Notification != nil || msg.Response != nil {
				t.Fatalf("error %v returned with message %+v", err, msg)
			}
			return
		}
		var v any
		set := 0
		if msg.Request != nil {
			v, set = msg.Request, set+1
		}
		if msg.Notification != nil {
			v, set = msg.Notification, set+1
		}
		if msg.Response != nil {
			v, set = msg.Response, set+1
		}
		if set != 1 {
			t.Fatalf("%d message pointers set for kind %v", set, msg.Kind)
		}
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal accepted message: %v", err)
		}
		again, err := Decode(b)
		if err != nil {
			t.Fatalf("re-decode %s: %v (original %q)", b, err, frame)
		}
		if again.Kind != msg.Kind {
			t.Fatalf("kind changed %v -> %v for %q", msg.Kind, again.Kind, frame)
		}
	})
}
