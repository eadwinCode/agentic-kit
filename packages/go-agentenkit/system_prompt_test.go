package agentenkit_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zendev-sh/goai"
	"github.com/zendev-sh/goai/provider"
	"github.com/zendev-sh/goai/provider/anthropic"
	"github.com/zendev-sh/goai/provider/google"
	"github.com/zendev-sh/goai/provider/openai"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/core"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// sentBodies runs one step on each provider, streaming and not, and gives
// check the request its API would get. Anthropic and Google skip system
// messages without an error, so a test that stops at goai's parameters
// cannot see what is lost.
func sentBodies(t *testing.T, agent *core.RegisteredAgent, call core.StepCall, check func(t *testing.T, body string)) {
	t.Helper()
	var sent strings.Builder
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sent.Write(body)
		http.Error(w, `{"error":{"message":"stop here"}}`, http.StatusBadRequest)
	}))
	defer srv.Close()
	for name, model := range map[string]provider.LanguageModel{
		"anthropic": anthropic.Chat("claude-opus-5-5", anthropic.WithAPIKey("k"), anthropic.WithBaseURL(srv.URL)),
		"google":    google.Chat("gemini-4-neon", google.WithAPIKey("k"), google.WithBaseURL(srv.URL)),
		"openai":    openai.Chat("gpt-6.1", openai.WithAPIKey("k"), openai.WithBaseURL(srv.URL)),
	} {
		for _, kind := range []ports.AgentKind{ports.KindStreamText, ports.KindGenerateText} {
			t.Run(name+"/"+string(kind), func(t *testing.T) {
				sent.Reset()
				call.Kind, call.Model = kind, model
				_, _ = core.ExecuteStep(context.Background(), agent, call)
				check(t, sent.String())
			})
		}
	}
}

func textMessage(role provider.Role, s string) provider.Message {
	return provider.Message{Role: role, Content: []provider.Part{{Type: provider.PartText, Text: s}}}
}

func has(t *testing.T, body string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(body, want) {
			t.Errorf("the request lacks %s: %s", want, body)
		}
	}
}

const appNote = "(A note from the app, not from the user.)"

// The system prompt, a stored summary and a later system message all reach
// the model, and each says what it is.
func TestSystemMessages_ReachEveryProvider(t *testing.T) {
	history := agentenkit.MessagesFromDTOs([]ports.MessageDTO{
		{Role: ports.RoleSystem, Content: core.ContextSummaryContent("THE-SUMMARY", "a1")},
		{Role: ports.RoleUser, Content: core.TextContent("hi")},
	})
	messages := append(core.MarkPromptCaching(history), textMessage(provider.RoleSystem, "THE-NOTE"))
	sentBodies(t, &core.RegisteredAgent{}, core.StepCall{System: "THE-PROMPT", Messages: messages}, func(t *testing.T, body string) {
		has(t, body, "THE-PROMPT", "Summary of the conversation so far", "THE-SUMMARY", appNote, "THE-NOTE")
	})
	mustEqual(t, messages[2].Role, provider.RoleSystem, "the caller's messages are left alone")
	mustEqual(t, len(messages[2].Content), 1, "the caller's messages are left alone")
}

// A system prompt set through goai's own option stays when a system message
// leads the list.
func TestSystemMessages_KeepAPromptSetThroughOptions(t *testing.T) {
	agent := &core.RegisteredAgent{Args: core.AgentArgs{Options: []goai.Option{goai.WithSystem("THE-PROMPT")}}}
	sentBodies(t, agent, core.StepCall{Messages: []provider.Message{
		textMessage(provider.RoleSystem, "THE-NOTE"), textMessage(provider.RoleUser, "hi"),
	}}, func(t *testing.T, body string) { has(t, body, "THE-PROMPT", "THE-NOTE") })
}

// A list of system messages only is still sent.
func TestSystemMessages_AloneAreStillSent(t *testing.T) {
	sentBodies(t, &core.RegisteredAgent{}, core.StepCall{System: "THE-PROMPT", Messages: []provider.Message{
		textMessage(provider.RoleSystem, "THE-NOTE"),
	}}, func(t *testing.T, body string) { has(t, body, "THE-PROMPT", "THE-NOTE") })
}
