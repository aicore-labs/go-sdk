package sdk

import (
	"context"
	"encoding/json"
	"fmt"
)

// Host LLM methods advertised in initialize.params.capabilities.hostRequests.
const (
	MethodLLMModels = "host/llm.models"
	MethodLLMChat   = "host/llm.chat"
)

// LLMMessage is one chat message.
type LLMMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// LLMModel is safe model metadata returned by the host.
type LLMModel struct {
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	Provider      string   `json:"provider"`
	Model         string   `json:"model"`
	ContextWindow int      `json:"contextWindow,omitempty"`
	Tags          []string `json:"tags"`
	Health        string   `json:"health"`
}

// LLMLimits is the host-enforced request budget.
type LLMLimits struct {
	MaxMessages     int   `json:"maxMessages"`
	MaxInputBytes   int   `json:"maxInputBytes"`
	MaxOutputTokens int   `json:"maxOutputTokens"`
	TimeoutMs       int64 `json:"timeoutMs"`
}

// LLMModels is the result of host/llm.models.
type LLMModels struct {
	Granted bool       `json:"granted"`
	Default string     `json:"default,omitempty"`
	Models  []LLMModel `json:"models"`
	Limits  LLMLimits  `json:"limits"`
}

// LLMUsage is token usage returned by the host.
type LLMUsage struct {
	PromptTokens     int `json:"promptTokens"`
	CompletionTokens int `json:"completionTokens"`
	TotalTokens      int `json:"totalTokens"`
}

// LLMChatRequest is a non-streaming chat request.
type LLMChatRequest struct {
	Model           string       `json:"model,omitempty"`
	Messages        []LLMMessage `json:"messages"`
	Temperature     *float64     `json:"temperature,omitempty"`
	MaxOutputTokens int          `json:"maxOutputTokens,omitempty"`
}

// LLMChatResult is a non-streaming chat response.
type LLMChatResult struct {
	Model        string     `json:"model"`
	Message      LLMMessage `json:"message"`
	FinishReason string     `json:"finishReason,omitempty"`
	Usage        *LLMUsage  `json:"usage,omitempty"`
}

// LLMModels returns the models the host granted to this extension.
func (s *Server) LLMModels(ctx context.Context) (LLMModels, error) {
	raw, err := s.Request(ctx, MethodLLMModels, map[string]any{})
	if err != nil {
		return LLMModels{}, err
	}
	var result LLMModels
	if err := json.Unmarshal(raw, &result); err != nil {
		return LLMModels{}, fmt.Errorf("sdk: decode llm models: %w", err)
	}
	return result, nil
}

// LLMChat runs one non-streaming chat through the host.
func (s *Server) LLMChat(ctx context.Context, request LLMChatRequest) (LLMChatResult, error) {
	raw, err := s.Request(ctx, MethodLLMChat, request)
	if err != nil {
		return LLMChatResult{}, err
	}
	var result LLMChatResult
	if err := json.Unmarshal(raw, &result); err != nil {
		return LLMChatResult{}, fmt.Errorf("sdk: decode llm chat: %w", err)
	}
	return result, nil
}

// LLMModels returns the models granted to this extension.
func (c *Context) LLMModels() (LLMModels, error) {
	if c == nil || c.srv == nil {
		return LLMModels{}, fmt.Errorf("%w: LLMModels needs a server context", ErrHostRequestUnsupported)
	}
	return c.srv.LLMModels(c.Context)
}

// LLMChat runs one chat using this handler's cancellation context.
func (c *Context) LLMChat(request LLMChatRequest) (LLMChatResult, error) {
	if c == nil || c.srv == nil {
		return LLMChatResult{}, fmt.Errorf("%w: LLMChat needs a server context", ErrHostRequestUnsupported)
	}
	return c.srv.LLMChat(c.Context, request)
}
