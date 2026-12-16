package agentenkit_test

import (
	"context"
	"strings"
	"testing"

	"github.com/zendev-sh/goai/provider"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/core"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// view_image (the same cases run in the TS package, test/view-image.test.ts).

// viewedTurn is the images a call was shown by view_image, nil when none.
func viewedTurn(params provider.GenerateParams) []string {
	if len(params.Messages) == 0 {
		return nil
	}
	last := params.Messages[len(params.Messages)-1]
	if last.Role != provider.RoleUser || len(last.Content) == 0 || !strings.Contains(last.Content[0].Text, "view_image") {
		return nil
	}
	var urls []string
	for _, p := range last.Content[1:] {
		urls = append(urls, p.URL)
	}
	return urls
}

func viewImageThread(t *testing.T, opts agentenkit.BuiltinToolOptions, second ...step) (*builtinHarness, string) {
	t.Helper()
	h := builtinRuntime(t, scripted(append([]step{{text: "a cat"}}, second...)...), ports.BuiltinToolPorts{}, nil)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Tools: h.builtin(t, []string{"view_image"}, opts),
	})
	first := h.run(t, chat, agentenkit.RunInput{
		Prompt: "what is this?", Attachments: []agentenkit.Attachment{{URL: "https://cdn.example/cat.png"}},
	})
	h.handleNext(t)
	h.run(t, chat, agentenkit.RunInput{ThreadID: first.ThreadID, Prompt: "look at the cat again"})
	h.handleNext(t)
	return h, first.ThreadID
}

func TestViewImage_AnAttachedImageIsShownOnTheNextStepOnly(t *testing.T) {
	h, threadID := viewImageThread(t, agentenkit.BuiltinToolOptions{},
		step{calls: []call{{"v1", "view_image", `{"url":"https://cdn.example/cat.png"}`}}},
		step{calls: []call{{"v2", "view_image", `{"url":"https://evil.example/x.png"}`}}},
		step{text: "still a cat"},
	)
	params := h.model.Params()
	mustEqual(t, strings.Join(viewedTurn(params[2]), ","), "https://cdn.example/cat.png", "the step after the call sees it")
	mustEqual(t, len(viewedTurn(params[3])), 0, "and the step after that does not")
	mustJSON(t, h.toolResult(t, threadID, "v1"), map[string]any{"ok": true, "viewing": "https://cdn.example/cat.png"}, "the result names it")
	refused, _ := h.toolResult(t, threadID, "v2")["error"].(string)
	if !strings.Contains(refused, "https://cdn.example/cat.png") {
		t.Fatalf("a link the user did not attach is refused, naming the ones they did: %q", refused)
	}
	for _, m := range h.storage.MessageRows(threadID) {
		if strings.Contains(string(m.Content), "shown for this step only") {
			t.Fatal("the shown turn is never stored")
		}
	}
}

func TestViewImage_AllowOpensALinkTheAppVouchesFor(t *testing.T) {
	opts := agentenkit.BuiltinToolOptions{ViewImage: agentenkit.ViewImageOptions{
		Allow: func(_ context.Context, run core.ToolRun, url string) (bool, error) {
			return run.ThreadID != "" && url == "https://app.example/mockup.png", nil
		},
	}}
	h, _ := viewImageThread(t, opts,
		step{calls: []call{{"v1", "view_image", `{"url":"https://app.example/mockup.png"}`}}},
		step{text: "a mockup"},
	)
	mustEqual(t, strings.Join(viewedTurn(h.model.Params()[2]), ","), "https://app.example/mockup.png", "the app's link opens")
}

func TestViewImage_OnlyResultsAfterTheLastAssistantTurnCount(t *testing.T) {
	result := func(id, url string) provider.Message {
		return provider.Message{Role: provider.RoleTool, Content: []provider.Part{{
			Type: provider.PartToolResult, ToolCallID: id, ToolName: "view_image",
			ToolOutput: `{"ok":true,"viewing":"` + url + `"}`,
		}}}
	}
	old := []provider.Message{
		{Role: provider.RoleUser, Content: []provider.Part{{Type: provider.PartText, Text: "hi"}}},
		{Role: provider.RoleAssistant, Content: []provider.Part{{Type: provider.PartToolCall, ToolCallID: "a"}}},
		result("a", "https://cdn.example/a.png"),
		{Role: provider.RoleAssistant, Content: []provider.Part{{Type: provider.PartToolCall, ToolCallID: "b"}}},
		result("b", "https://cdn.example/b.png"),
		result("c", "https://cdn.example/c.png"),
	}
	mustEqual(t, strings.Join(viewedTurn(provider.GenerateParams{Messages: core.WithViewedImages(old)}), ","),
		"https://cdn.example/b.png,https://cdn.example/c.png", "the latest step's images, in order")
	done := append(old, provider.Message{Role: provider.RoleAssistant, Content: []provider.Part{{Type: provider.PartText, Text: "ok"}}})
	mustEqual(t, len(core.WithViewedImages(done)), len(done), "after the next answer, nothing is added")
}
