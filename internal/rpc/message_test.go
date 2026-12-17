package rpc

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestDecodeValid(t *testing.T) {
	tests := []struct {
		name   string
		frame  string
		kind   Kind
		method string
		id     string
	}{
		{
			name:  "request with numeric id",
			frame: `{"jsonrpc":"2.0","id":3,"method":"tools/list"}`,
			kind:  KindRequest, method: "tools/list", id: `3`,
		},
		{
			name:  "request with string id and params",
			frame: `{"jsonrpc":"2.0","id":"a-1","method":"tools/call","params":{"name":"echo","arguments":{"message":"hi"}}}`,
			kind:  KindRequest, method: "tools/call", id: `"a-1"`,
		},
		{
			name:  "notification emitted before initialize response",
			frame: `{"method":"notifications/tools/list_changed","jsonrpc":"2.0"}`,
			kind:  KindNotification, method: "notifications/tools/list_changed",
		},
		{
			name:  "method not found error",
			frame: `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}`,
			kind:  KindResponse, id: `1`,
		},
		{
			name:  "server not initialized error with null id",
			frame: `{"jsonrpc":"2.0","error":{"code":-32000,"message":"Bad Request: Server not initialized"},"id":null}`,
			kind:  KindResponse, id: `null`,
		},
		{
			name:  "result with surrounding whitespace and CR",
			frame: " {\"result\":{},\"jsonrpc\":\"2.0\",\"id\":2}\r",
			kind:  KindResponse, id: `2`,
		},
		{
			name:  "null result is still a result",
			frame: `{"jsonrpc":"2.0","id":2,"result":null}`,
			kind:  KindResponse, id: `2`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg, err := Decode([]byte(tc.frame))
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if msg.Kind != tc.kind {
				t.Fatalf("kind = %v, want %v", msg.Kind, tc.kind)
			}
			var method string
			var id json.RawMessage
			switch msg.Kind {
			case KindRequest:
				method, id = msg.Request.Method, msg.Request.ID
			case KindNotification:
				method = msg.Notification.Method
			case KindResponse:
				id = msg.Response.ID
			}
			if method != tc.method {
				t.Errorf("method = %q, want %q", method, tc.method)
			}
			if string(id) != tc.id {
				t.Errorf("id = %s, want %s", id, tc.id)
			}
		})
	}
}

func TestDecodeErrorObject(t *testing.T) {
	msg, err := Decode([]byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32020,"message":"HeaderMismatch","data":{"x":1}}}`))
	if err != nil {
		t.Fatal(err)
	}
	e := msg.Response.Error
	if e == nil || e.Code != -32020 || e.Message != "HeaderMismatch" || string(e.Data) != `{"x":1}` {
		t.Fatalf("error object = %+v", e)
	}
	if msg.Response.Result != nil {
		t.Fatalf("result = %s, want absent", msg.Response.Result)
	}
}

func TestDecodeInvalid(t *testing.T) {
	tests := []struct {
		name  string
		frame string
		want  error
	}{
		{"empty", ``, ErrInvalid},
		{"whitespace only", " \r", ErrInvalid},
		{"batch", `[{"jsonrpc":"2.0","id":1,"method":"ping"}]`, ErrBatch},
		{"scalar", `42`, ErrInvalid},
		{"truncated object", `{"jsonrpc":"2.0","id":1`, ErrInvalid},
		{"missing jsonrpc", `{"id":1,"method":"ping"}`, ErrInvalid},
		{"wrong jsonrpc", `{"jsonrpc":"1.0","id":1,"method":"ping"}`, ErrInvalid},
		{"empty method", `{"jsonrpc":"2.0","id":1,"method":""}`, ErrInvalid},
		{"method with result", `{"jsonrpc":"2.0","id":1,"method":"ping","result":{}}`, ErrInvalid},
		{"null request id", `{"jsonrpc":"2.0","id":null,"method":"ping"}`, ErrInvalid},
		{"object request id", `{"jsonrpc":"2.0","id":{},"method":"ping"}`, ErrInvalid},
		{"scalar params", `{"jsonrpc":"2.0","id":1,"method":"ping","params":5}`, ErrInvalid},
		{"response without id", `{"jsonrpc":"2.0","result":{}}`, ErrInvalid},
		{"result and error", `{"jsonrpc":"2.0","id":1,"result":{},"error":{"code":1,"message":"x"}}`, ErrInvalid},
		{"neither result nor error", `{"jsonrpc":"2.0","id":1}`, ErrInvalid},
		{"result with null id", `{"jsonrpc":"2.0","id":null,"result":{}}`, ErrInvalid},
		{"error not object", `{"jsonrpc":"2.0","id":1,"error":"boom"}`, ErrInvalid},
		{"error without code", `{"jsonrpc":"2.0","id":1,"error":{"message":"x"}}`, ErrInvalid},
		{"error non-integer code", `{"jsonrpc":"2.0","id":1,"error":{"code":1.5,"message":"x"}}`, ErrInvalid},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg, err := Decode([]byte(tc.frame))
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if msg.Kind != KindInvalid {
				t.Fatalf("kind = %v on error", msg.Kind)
			}
		})
	}
}

func TestIDKey(t *testing.T) {
	same := [][2]string{
		{`"a"`, `"a"`},
		{`7`, `7`},
	}
	for _, p := range same {
		a, errA := IDKey(json.RawMessage(p[0]))
		b, errB := IDKey(json.RawMessage(p[1]))
		if errA != nil || errB != nil || a != b {
			t.Errorf("IDKey(%s)=%q,%v IDKey(%s)=%q,%v; want equal", p[0], a, errA, p[1], b, errB)
		}
	}
	s, errS := IDKey(json.RawMessage(`"7"`))
	n, errN := IDKey(json.RawMessage(`7`))
	if errS != nil || errN != nil || s == n {
		t.Errorf(`IDKey("7")=%q IDKey(7)=%q; want different`, s, n)
	}
	for _, bad := range []string{``, `null`, `{}`, `true`} {
		if _, err := IDKey(json.RawMessage(bad)); err == nil {
			t.Errorf("IDKey(%q) succeeded, want error", bad)
		}
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	msgs := []any{
		&Request{JSONRPC: Version, ID: json.RawMessage(`1`), Method: "tools/list"},
		&Notification{JSONRPC: Version, Method: "notifications/initialized"},
		&Response{JSONRPC: Version, ID: json.RawMessage(`"x"`), Result: json.RawMessage(`{"tools":[]}`)},
		&Response{JSONRPC: Version, Error: &Error{Code: -32000, Message: "not initialized"}},
	}
	wantKinds := []Kind{KindRequest, KindNotification, KindResponse, KindResponse}
	for i, m := range msgs {
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(b)
		if err != nil {
			t.Fatalf("Decode(%s): %v", b, err)
		}
		if got.Kind != wantKinds[i] {
			t.Errorf("Decode(%s).Kind = %v, want %v", b, got.Kind, wantKinds[i])
		}
	}
}
