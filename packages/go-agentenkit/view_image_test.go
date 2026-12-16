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

// toolCount is how many of the tools a call was offered have this name.
func toolCount(params provider.GenerateParams, name string) int {
	n := 0
	for _, td := range params.Tools {
		if td.Name == name {
			n++
		}
	}
	return n
}

// viewImageThread runs two turns: the user attaches a cat, then asks about
// it again. With opts, the agent brings its own view_image built with them;
// with nil, it has no tools of its own and gets the default one.
func viewImageThread(t *testing.T, opts *agentenkit.BuiltinToolOptions, second ...step) (*builtinHarness, string) {
	t.Helper()
	h := builtinRuntime(t, scripted(append([]step{{text: "a cat"}}, second...)...), ports.BuiltinToolPorts{}, nil)
	spec := agentenkit.StreamTextAgentSpec{Name: "chat"}
	if opts != nil {
		spec.Tools = h.builtin(t, []string{"view_image"}, *opts)
	}
	chat := h.rt.CreateStreamTextAgent(spec)
	first := h.run(t, chat, agentenkit.RunInput{
		Prompt: "what is this?", Attachments: []agentenkit.Attachment{{URL: "https://cdn.example/cat.png"}},
	})
	h.handleNext(t)
	h.run(t, chat, agentenkit.RunInput{ThreadID: first.ThreadID, Prompt: "look at the cat again"})
	h.handleNext(t)
	return h, first.ThreadID
}

func TestViewImage_EveryAgentHasItByDefault(t *testing.T) {
	h, _ := viewImageThread(t, nil, step{text: "a cat again"})
	mustEqual(t, toolCount(h.model.Params()[0], "view_image"), 1, "an agent with no tools of its own")
}

func TestViewImage_ASubagentHasItByDefault(t *testing.T) {
	h := makeRuntime(t, scripted(
		step{calls: []call{{"s1", "spawnSubagent", `{"name":"researcher","instructions":"find it"}`}}},
		step{text: "child: found"},
		step{text: "parent: done"},
	), noCaching)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Subagents: &agentenkit.SubagentsConfig{Profiles: map[string]agentenkit.SubagentProfile{
			"researcher": {Description: "finds facts", System: "You research."},
		}},
	})
	h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	mustEqual(t, toolCount(h.model.Params()[1], "view_image"), 1, "the child's call, from a profile with no tools")
}

func TestViewImage_ASubagentUsesItsParentAgentsOwnViewImage(t *testing.T) {
	h := builtinRuntime(t, scripted(
		step{calls: []call{{"s1", "spawnSubagent", `{"name":"researcher","instructions":"look at the mockup"}`}}},
		// the child opens a link only the parent's Allow approves
		step{calls: []call{{"v1", "view_image", `{"url":"https://app.example/mockup.png"}`}}},
		step{text: "child: a mockup"},
		step{text: "parent: done"},
	), ports.BuiltinToolPorts{}, nil)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: h.builtin(t, []string{"view_image"}, agentenkit.BuiltinToolOptions{ViewImage: agentenkit.ViewImageOptions{
			Allow: func(_ context.Context, _ core.ToolRun, url string) (bool, error) {
				return url == "https://app.example/mockup.png", nil
			},
		}}),
		Subagents: &agentenkit.SubagentsConfig{Profiles: map[string]agentenkit.SubagentProfile{
			"researcher": {Description: "finds facts", System: "You research."},
		}},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	mustEqual(t, toolCount(h.model.Params()[1], "view_image"), 1, "the child has one view_image")
	mustJSON(t, h.toolResult(t, ran.ThreadID, "v1"), map[string]any{"ok": true, "viewing": "https://app.example/mockup.png"}, "the parent's Allow opens it")
}

func TestViewImage_AnAttachedImageIsShownOnTheNextStepOnly(t *testing.T) {
	h, threadID := viewImageThread(t, nil,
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
	h, _ := viewImageThread(t, &opts,
		step{calls: []call{{"v1", "view_image", `{"url":"https://app.example/mockup.png"}`}}},
		step{text: "a mockup"},
	)
	mustEqual(t, strings.Join(viewedTurn(h.model.Params()[2]), ","), "https://app.example/mockup.png", "the app's link opens")
	mustEqual(t, toolCount(h.model.Params()[2], "view_image"), 1, "the agent's own one, in place of the default")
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
