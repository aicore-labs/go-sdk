package sdk

import (
	"bytes"
	"encoding/json"
)

type messageKind int

const (
	messageInvalid messageKind = iota
	messageRequest
	messageNotification
	messageResponse
)

// message is a decoded JSON-RPC frame. id is nil when the frame has no id or
// carries id:null, which the contract treats as a notification.
type message struct {
	kind    messageKind
	id      json.RawMessage
	method  string
	params  json.RawMessage
	result  json.RawMessage
	failure *errorObject
}

func (m *message) idText() string {
	return idText(m.id)
}

// idKey keeps string and number ids apart while remaining stable across the
// stringified ids the host uses in $/cancel.
func (m *message) idKey() string {
	if len(m.id) > 0 && m.id[0] == '"' {
		return "s:" + m.idText()
	}
	return "n:" + m.idText()
}

func idText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	if raw[0] == '"' {
		var text string
		if err := json.Unmarshal(raw, &text); err == nil {
			return text
		}
	}
	return string(bytes.TrimSpace(raw))
}

// decodeMessage classifies one frame. On failure it returns the partially
// decoded message when an answerable id was already found, so the caller can
// answer -32600 instead of dropping the frame silently.
func decodeMessage(line []byte) (*message, *RPCError) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil, NewError(CodeParseError, nil)
	}
	if trimmed[0] != '{' {
		if !json.Valid(trimmed) {
			return nil, NewError(CodeParseError, nil)
		}
		return nil, NewError(CodeInvalidRequest, nil)
	}

	var object map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &object); err != nil {
		return nil, NewError(CodeParseError, nil)
	}

	decoded := &message{}
	if raw, ok := object["id"]; ok {
		id, valid := normalizeID(raw)
		if !valid {
			return decoded, NewError(CodeInvalidRequest, nil)
		}
		decoded.id = id
	}
	if raw, ok := object["jsonrpc"]; !ok {
		return decoded, NewError(CodeInvalidRequest, nil)
	} else {
		var version string
		if err := json.Unmarshal(raw, &version); err != nil || version != jsonrpcVersion {
			return decoded, NewError(CodeInvalidRequest, nil)
		}
	}

	if raw, ok := object["method"]; ok {
		var method string
		if err := json.Unmarshal(raw, &method); err != nil || method == "" {
			return decoded, NewError(CodeInvalidRequest, nil)
		}
		decoded.method = method
		decoded.params = object["params"]
		if decoded.id == nil {
			decoded.kind = messageNotification
		} else {
			decoded.kind = messageRequest
		}
		return decoded, nil
	}

	if decoded.id == nil {
		return decoded, NewError(CodeInvalidRequest, nil)
	}
	decoded.kind = messageResponse
	if raw, ok := object["error"]; ok {
		var failure errorObject
		if err := json.Unmarshal(raw, &failure); err != nil {
			return decoded, NewError(CodeInvalidRequest, nil)
		}
		decoded.failure = &failure
		return decoded, nil
	}
	if raw, ok := object["result"]; ok {
		decoded.result = raw
		return decoded, nil
	}
	return decoded, NewError(CodeInvalidRequest, nil)
}

// normalizeID accepts string and number ids, treats null as "no id", and
// rejects every other JSON type.
func normalizeID(raw json.RawMessage) (json.RawMessage, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, true
	}
	if !json.Valid(trimmed) {
		return nil, false
	}
	switch trimmed[0] {
	case '"', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return trimmed, true
	}
	return nil, false
}
