// Package rpc implements JSON-RPC 2.0 messages and newline-delimited framing.
package rpc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

const Version = "2.0"

type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type Notification struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *Error          `json:"error,omitempty"`
}

type Error struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *Error) Error() string {
	return fmt.Sprintf("jsonrpc error %d: %s", e.Code, e.Message)
}

type Kind int

const (
	KindInvalid Kind = iota
	KindRequest
	KindNotification
	KindResponse
)

func (k Kind) String() string {
	switch k {
	case KindRequest:
		return "request"
	case KindNotification:
		return "notification"
	case KindResponse:
		return "response"
	default:
		return "invalid"
	}
}

// Message has exactly one non-nil pointer, matching Kind.
type Message struct {
	Kind         Kind
	Request      *Request
	Notification *Notification
	Response     *Response
}

var (
	// MCP removed JSON-RPC batching in protocol version 2025-06-18.
	ErrBatch   = errors.New("rpc: batch messages are not supported")
	ErrInvalid = errors.New("rpc: invalid JSON-RPC 2.0 message")
)

// RawMessage fields tell an absent member (nil) from an explicit null
// ("null"): encoding/json calls RawMessage.UnmarshalJSON for a null literal.
type wireMessage struct {
	JSONRPC *string         `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  *string         `json:"method"`
	Params  json.RawMessage `json:"params"`
	Result  json.RawMessage `json:"result"`
	Error   json.RawMessage `json:"error"`
}

func Decode(frame []byte) (Message, error) {
	trimmed := bytes.TrimSpace(frame)
	if len(trimmed) == 0 {
		return Message{}, fmt.Errorf("%w: empty frame", ErrInvalid)
	}
	switch trimmed[0] {
	case '[':
		return Message{}, ErrBatch
	case '{':
	default:
		return Message{}, fmt.Errorf("%w: top-level value is not an object", ErrInvalid)
	}

	var w wireMessage
	if err := json.Unmarshal(trimmed, &w); err != nil {
		return Message{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if w.JSONRPC == nil || *w.JSONRPC != Version {
		return Message{}, fmt.Errorf("%w: jsonrpc member must be %q", ErrInvalid, Version)
	}

	if w.Method != nil {
		return decodeCall(&w)
	}
	return decodeResponse(&w)
}

func decodeCall(w *wireMessage) (Message, error) {
	if w.Result != nil || w.Error != nil {
		return Message{}, fmt.Errorf("%w: message has both method and result/error", ErrInvalid)
	}
	if *w.Method == "" {
		return Message{}, fmt.Errorf("%w: empty method", ErrInvalid)
	}
	if w.Params != nil && !isObjectOrArray(w.Params) {
		return Message{}, fmt.Errorf("%w: params must be an object or array", ErrInvalid)
	}
	if w.ID == nil {
		return Message{Kind: KindNotification, Notification: &Notification{
			JSONRPC: Version, Method: *w.Method, Params: w.Params,
		}}, nil
	}
	// MCP forbids null request ids.
	if !isStringOrNumber(w.ID) {
		return Message{}, fmt.Errorf("%w: request id must be a string or number", ErrInvalid)
	}
	return Message{Kind: KindRequest, Request: &Request{
		JSONRPC: Version, ID: w.ID, Method: *w.Method, Params: w.Params,
	}}, nil
}

func decodeResponse(w *wireMessage) (Message, error) {
	if w.ID == nil {
		return Message{}, fmt.Errorf("%w: response without id", ErrInvalid)
	}
	if (w.Result == nil) == (w.Error == nil) {
		return Message{}, fmt.Errorf("%w: response must have exactly one of result or error", ErrInvalid)
	}
	resp := &Response{JSONRPC: Version, ID: w.ID, Result: w.Result}
	if w.Error != nil {
		var e Error
		if err := decodeErrorObject(w.Error, &e); err != nil {
			return Message{}, err
		}
		resp.Error = &e
		if !isStringOrNumber(w.ID) && !isNull(w.ID) {
			return Message{}, fmt.Errorf("%w: error response id must be a string, number or null", ErrInvalid)
		}
	} else if !isStringOrNumber(w.ID) {
		return Message{}, fmt.Errorf("%w: result response id must be a string or number", ErrInvalid)
	}
	return Message{Kind: KindResponse, Response: resp}, nil
}

func decodeErrorObject(raw json.RawMessage, e *Error) error {
	var probe struct {
		Code    *json.Number    `json:"code"`
		Message *string         `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if raw[0] != '{' {
		return fmt.Errorf("%w: error member must be an object", ErrInvalid)
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return fmt.Errorf("%w: error object: %v", ErrInvalid, err)
	}
	if probe.Code == nil || probe.Message == nil {
		return fmt.Errorf("%w: error object needs code and message", ErrInvalid)
	}
	code, err := probe.Code.Int64()
	if err != nil || code != int64(int(code)) {
		return fmt.Errorf("%w: error code %q is not an integer", ErrInvalid, probe.Code.String())
	}
	*e = Error{Code: int(code), Message: *probe.Message, Data: probe.Data}
	return nil
}

// IDKey keys string ids by decoded value and number ids by literal text, so
// "a" matches "a" but "7" does not match 7.
func IDKey(id json.RawMessage) (string, error) {
	switch {
	case len(id) == 0:
		return "", fmt.Errorf("%w: empty id", ErrInvalid)
	case id[0] == '"':
		var s string
		if err := json.Unmarshal(id, &s); err != nil {
			return "", fmt.Errorf("%w: id: %v", ErrInvalid, err)
		}
		return "s:" + s, nil
	case isNumberStart(id[0]):
		return "n:" + string(id), nil
	default:
		return "", fmt.Errorf("%w: id must be a string or number", ErrInvalid)
	}
}

// First-byte checks are sufficient: encoding/json has already validated and
// trimmed these values.

func isStringOrNumber(raw json.RawMessage) bool {
	return len(raw) > 0 && (raw[0] == '"' || isNumberStart(raw[0]))
}

func isNumberStart(c byte) bool { return c == '-' || (c >= '0' && c <= '9') }

func isNull(raw json.RawMessage) bool { return string(raw) == "null" }

func isObjectOrArray(raw json.RawMessage) bool {
	return len(raw) > 0 && (raw[0] == '{' || raw[0] == '[')
}
