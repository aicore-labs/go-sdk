package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func initializeWithHostRequests(requests ...string) map[string]any {
	return notification("initialize", map[string]any{
		"protocol": 1,
		"extension": map[string]any{
			"id":      "com.example.test",
			"version": "1.0.0",
		},
		"capabilities": map[string]any{"hostRequests": requests},
	})
}

func TestRequestRequiresAdvertisedCapability(t *testing.T) {
	h := startTestServer(t, nil)
	_, err := h.server.Request(context.Background(), "host/llm.models", nil)
	if !errors.Is(err, ErrHostRequestUnsupported) {
		t.Fatalf("want ErrHostRequestUnsupported, got %v", err)
	}
	h.expectSilence(testSilence)
}

func TestRequestReturnsHostResult(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(initializeWithHostRequests("host/llm.models"))
	time.Sleep(testSilence)

	type outcome struct {
		raw json.RawMessage
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		raw, err := h.server.Request(context.Background(), "host/llm.models", map[string]any{})
		done <- outcome{raw: raw, err: err}
	}()

	frame, ok := h.next(testFrameTimeout)
	if !ok {
		t.Fatalf("no host request frame")
	}
	if frame["method"] != "host/llm.models" {
		t.Fatalf("method = %v", frame["method"])
	}
	id, ok := frame["id"].(string)
	if !ok || id == "" {
		t.Fatalf("id = %#v", frame["id"])
	}
	h.sendJSON(resultResponse(id, map[string]any{"granted": true}))

	result := <-done
	if result.err != nil {
		t.Fatalf("request: %v", result.err)
	}
	if string(result.raw) != `{"granted":true}` {
		t.Fatalf("result = %s", result.raw)
	}
}

func TestRequestErrorMapsToRPCError(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(initializeWithHostRequests("host/llm.chat"))
	time.Sleep(testSilence)

	done := make(chan error, 1)
	go func() {
		_, err := h.server.Request(context.Background(), "host/llm.chat", map[string]any{})
		done <- err
	}()

	frame, _ := h.next(testFrameTimeout)
	id := frame["id"].(string)
	h.sendJSON(errorResponseWithData(id, CodeBusinessErrorFloor, map[string]any{"reason": "llm_not_granted"}))

	err := <-done
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != CodeBusinessErrorFloor {
		t.Fatalf("error = %#v", err)
	}
	data, ok := rpcErr.Data.(map[string]any)
	if !ok || data["reason"] != "llm_not_granted" {
		t.Fatalf("data = %#v", rpcErr.Data)
	}
}

func TestLLMHelpersParseModelsAndChat(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(initializeWithHostRequests("host/llm.models", "host/llm.chat"))
	time.Sleep(testSilence)

	modelsDone := make(chan LLMModels, 1)
	go func() {
		result, err := h.server.LLMModels(context.Background())
		if err != nil {
			t.Errorf("models: %v", err)
		}
		modelsDone <- result
	}()
	modelsFrame, _ := h.next(testFrameTimeout)
	h.sendJSON(resultResponse(modelsFrame["id"].(string), map[string]any{
		"granted": true,
		"default": "mdl-a",
		"models": []map[string]any{{
			"id": "mdl-a", "name": "A", "provider": "deepseek", "model": "deepseek-chat", "tags": []string{}, "health": "ready",
		}},
		"limits": map[string]any{"maxMessages": 64, "maxInputBytes": 1024, "maxOutputTokens": 4096, "timeoutMs": 120000},
	}))
	models := <-modelsDone
	if !models.Granted || len(models.Models) != 1 || models.Models[0].Model != "deepseek-chat" {
		t.Fatalf("models = %+v", models)
	}

	chatDone := make(chan LLMChatResult, 1)
	go func() {
		result, err := h.server.LLMChat(context.Background(), LLMChatRequest{
			Messages: []LLMMessage{{Role: "user", Content: "hi"}},
		})
		if err != nil {
			t.Errorf("chat: %v", err)
		}
		chatDone <- result
	}()
	chatFrame, _ := h.next(testFrameTimeout)
	h.sendJSON(resultResponse(chatFrame["id"].(string), map[string]any{
		"model":   "mdl-a",
		"message": map[string]any{"role": "assistant", "content": "ok"},
		"usage":   map[string]any{"promptTokens": 1, "completionTokens": 2, "totalTokens": 3},
	}))
	chatResult := <-chatDone
	if chatResult.Message.Content != "ok" || chatResult.Usage == nil || chatResult.Usage.TotalTokens != 3 {
		t.Fatalf("chat = %+v", chatResult)
	}
}

func TestRequestCancellationSendsCancelNotification(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(initializeWithHostRequests("host/llm.chat"))
	time.Sleep(testSilence)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := h.server.Request(ctx, "host/llm.chat", map[string]any{})
		done <- err
	}()

	request, _ := h.next(testFrameTimeout)
	id := request["id"].(string)
	err := <-done
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != CodeTimeout {
		t.Fatalf("error = %#v", err)
	}
	cancelFrame, ok := h.next(testFrameTimeout)
	if !ok {
		t.Fatalf("no cancel notification")
	}
	if cancelFrame["method"] != "$/cancel" {
		t.Fatalf("method = %v", cancelFrame["method"])
	}
	params, _ := cancelFrame["params"].(map[string]any)
	if params["id"] != id {
		t.Fatalf("cancel id = %#v, want %s", params["id"], id)
	}
}
