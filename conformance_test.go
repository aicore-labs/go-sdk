package sdk

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

// conformanceError is the error object shape used by frames.json outcomes.
type conformanceError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type conformanceOutcome struct {
	Kind   string            `json:"kind"`
	ID     any               `json:"id"`
	Method string            `json:"method"`
	Error  *conformanceError `json:"error"`
}

type conformanceFrameCase struct {
	Name     string   `json:"name"`
	Severity string   `json:"severity"`
	Bytes    int      `json:"bytes"`
	Stream   []string `json:"stream"`
	Expect   struct {
		Frames   int                  `json:"frames"`
		Outcomes []conformanceOutcome `json:"outcomes"`
	} `json:"expect"`
	Notes string `json:"notes"`
}

// observedOutcome is what the SDK's reader and classifier produced for a frame.
type observedOutcome struct {
	Kind   string
	ID     any
	Method string
	Code   int
}

// TestConformanceFrames runs every vector in conformance/frames.json through
// FrameReader plus decodeMessage, which is exactly the reader contract the
// vectors describe.
func TestConformanceFrames(t *testing.T) {
	var file struct {
		Protocol  int                    `json:"protocol"`
		Transport string                 `json:"transport"`
		Cases     []conformanceFrameCase `json:"cases"`
	}
	readConformanceFile(t, "frames.json", &file)

	if file.Protocol != ProtocolVersion {
		t.Fatalf("frames protocol = %d, want %d", file.Protocol, ProtocolVersion)
	}
	if file.Transport != "ndjson" {
		t.Fatalf("frames transport = %q, want ndjson", file.Transport)
	}
	if len(file.Cases) == 0 {
		t.Fatalf("frames.json has no cases")
	}

	for _, testCase := range file.Cases {
		t.Run(testCase.Name, func(t *testing.T) {
			stream := strings.Join(testCase.Stream, "")
			if testCase.Bytes > 0 {
				stream = strings.Repeat("a", testCase.Bytes)
			}
			observed := observeFrames(t, stream)
			frames := 0
			for _, outcome := range observed {
				if outcome.Kind != "fatal" {
					frames++
				}
			}
			if frames != testCase.Expect.Frames {
				t.Fatalf("extracted %d frames, want %d: %+v", frames, testCase.Expect.Frames, observed)
			}
			for index, want := range testCase.Expect.Outcomes {
				got := observed[index]
				if got.Kind != want.Kind {
					t.Fatalf("outcome %d kind = %q, want %q", index, got.Kind, want.Kind)
				}
				if want.ID != nil && got.ID != want.ID {
					t.Fatalf("outcome %d id = %#v, want %#v", index, got.ID, want.ID)
				}
				if want.Method != "" && got.Method != want.Method {
					t.Fatalf("outcome %d method = %q, want %q", index, got.Method, want.Method)
				}
				if want.Error != nil {
					if got.Code != want.Error.Code {
						t.Fatalf("outcome %d code = %d, want %d", index, got.Code, want.Error.Code)
					}
					if want.Error.Message != "" && CanonicalMessage(got.Code) != want.Error.Message {
						t.Fatalf("outcome %d message = %q, want %q", index, CanonicalMessage(got.Code), want.Error.Message)
					}
				}
			}
		})
	}
}

// observeFrames classifies every frame the reader extracts. A frame that is not
// valid JSON-RPC becomes "reject" with the code the server would answer.
func observeFrames(t *testing.T, stream string) []observedOutcome {
	t.Helper()
	reader := NewFrameReader(strings.NewReader(stream), DefaultMaxFrameBytes)
	var observed []observedOutcome
	for {
		line, err := reader.ReadFrame()
		if errors.Is(err, io.EOF) {
			return observed
		}
		if errors.Is(err, ErrFrameTooLarge) {
			return append(observed, observedOutcome{Kind: "fatal", Code: CodeResourceLimit})
		}
		if err != nil {
			t.Fatalf("ReadFrame: %v", err)
		}
		observed = append(observed, observeFrame(t, line))
	}
}

func observeFrame(t *testing.T, line []byte) observedOutcome {
	t.Helper()
	message, rpcErr := decodeMessage(line)
	if rpcErr != nil {
		return observedOutcome{Kind: "reject", Code: rpcErr.Code}
	}
	switch message.kind {
	case messageRequest:
		if strings.HasPrefix(message.method, "host/") {
			return observedOutcome{
				Kind:   "host-rejects-request",
				ID:     decodeRawID(t, message.id),
				Method: message.method,
				Code:   CodeMethodNotFound,
			}
		}
		return observedOutcome{Kind: "request", ID: decodeRawID(t, message.id), Method: message.method}
	case messageNotification:
		return observedOutcome{Kind: "notification", Method: message.method}
	case messageResponse:
		outcome := observedOutcome{Kind: "response", ID: decodeRawID(t, message.id)}
		if message.failure != nil {
			outcome.Code = message.failure.Code
		}
		return outcome
	default:
		t.Fatalf("decoder returned an invalid message kind for %q", line)
		return observedOutcome{}
	}
}

func decodeRawID(t *testing.T, raw json.RawMessage) any {
	t.Helper()
	if len(raw) == 0 {
		return nil
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatalf("decode id %q: %v", raw, err)
	}
	return value
}

// TestFrameReaderSurvivesRejectedFrame proves a malformed line is reported once
// and the following complete line is still dispatched, which frames.json also
// asserts.
func TestFrameReaderSurvivesRejectedFrame(t *testing.T) {
	reader := NewFrameReader(strings.NewReader("{\"jsonrpc\":\"2.0\",\"id\":\n{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"echo\"}\n"), DefaultMaxFrameBytes)
	first, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("first frame: %v", err)
	}
	if _, rpcErr := decodeMessage(first); rpcErr == nil || rpcErr.Code != CodeParseError {
		t.Fatalf("first frame error = %v, want -32700", rpcErr)
	}
	second, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("second frame: %v", err)
	}
	message, rpcErr := decodeMessage(second)
	if rpcErr != nil {
		t.Fatalf("second frame rejected: %v", rpcErr)
	}
	if message.method != "echo" || message.idText() != "2" {
		t.Fatalf("second frame = %+v, want echo id 2", message)
	}
}

func TestDecodeMessageOutcomeTable(t *testing.T) {
	cases := []struct {
		name   string
		frame  string
		kind   messageKind
		code   int
		method string
		id     string
	}{
		{"request", `{"jsonrpc":"2.0","id":1,"method":"echo"}`, messageRequest, 0, "echo", "1"},
		{"notification", `{"jsonrpc":"2.0","method":"watch.changed"}`, messageNotification, 0, "watch.changed", ""},
		{"null id notification", `{"jsonrpc":"2.0","id":null,"method":"watch.changed"}`, messageNotification, 0, "watch.changed", ""},
		{"response", `{"jsonrpc":"2.0","id":11,"result":{}}`, messageResponse, 0, "", "11"},
		{"empty method", `{"jsonrpc":"2.0","id":1,"method":""}`, messageInvalid, CodeInvalidRequest, "", ""},
		{"missing id on response", `{"jsonrpc":"2.0","result":{}}`, messageInvalid, CodeInvalidRequest, "", ""},
		{"response without payload", `{"jsonrpc":"2.0","id":1}`, messageInvalid, CodeInvalidRequest, "", ""},
		{"array frame", `[1]`, messageInvalid, CodeInvalidRequest, "", ""},
		{"truncated frame", `{"jsonrpc":"2.0"`, messageInvalid, CodeParseError, "", ""},
		{"wrong version", `{"jsonrpc":"1.0","id":3,"method":"echo"}`, messageInvalid, CodeInvalidRequest, "", ""},
		{"boolean id", `{"jsonrpc":"2.0","id":true,"method":"echo"}`, messageInvalid, CodeInvalidRequest, "", ""},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			message, rpcErr := decodeMessage([]byte(testCase.frame))
			if testCase.code != 0 {
				if rpcErr == nil || rpcErr.Code != testCase.code {
					t.Fatalf("error = %v, want code %d", rpcErr, testCase.code)
				}
				return
			}
			if rpcErr != nil {
				t.Fatalf("unexpected rejection: %v", rpcErr)
			}
			if message.kind != testCase.kind {
				t.Fatalf("kind = %d, want %d", message.kind, testCase.kind)
			}
			if message.method != testCase.method {
				t.Fatalf("method = %q, want %q", message.method, testCase.method)
			}
			if message.idText() != testCase.id {
				t.Fatalf("id = %q, want %q", message.idText(), testCase.id)
			}
		})
	}
}

func TestDecodeMessageStringIDKeepsEscapes(t *testing.T) {
	message, rpcErr := decodeMessage([]byte(`{"jsonrpc":"2.0","id":"a\"b","method":"echo"}`))
	if rpcErr != nil {
		t.Fatalf("decode: %v", rpcErr)
	}
	if got := message.idText(); got != `a"b` {
		t.Fatalf("id = %q, want %q", got, `a"b`)
	}
	if key := message.idKey(); key != `s:a"b` {
		t.Fatalf("idKey = %q", key)
	}
	if numeric, _ := decodeMessage([]byte(`{"jsonrpc":"2.0","id":12,"method":"echo"}`)); numeric.idKey() != "n:12" {
		t.Fatalf("numeric idKey = %q", numeric.idKey())
	}
}

func TestCanonicalMessageTable(t *testing.T) {
	cases := []struct {
		code int
		want string
	}{
		{CodeMethodNotFound, "method not found or unauthorized"},
		{CodeCancelled, "cancelled"},
		{CodeResourceLimit, "resource limit"},
		{-32999, fmt.Sprintf("error %d", -32999)},
	}
	for _, testCase := range cases {
		if got := CanonicalMessage(testCase.code); got != testCase.want {
			t.Fatalf("CanonicalMessage(%d) = %q, want %q", testCase.code, got, testCase.want)
		}
	}
}
