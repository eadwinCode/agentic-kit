package agentenkit_test

import (
	"strings"
	"testing"

	"github.com/zendev-sh/goai/provider"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/core"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// The same cases run in the TS package (test/images.test.ts).

func promptImageURLs(params provider.GenerateParams) (images []string, text string) {
	var sb strings.Builder
	for _, m := range params.Messages {
		for _, p := range m.Content {
			switch p.Type {
			case provider.PartImage:
				images = append(images, p.URL)
			case provider.PartText:
				sb.WriteString(p.Text + "\n")
			}
		}
	}
	return images, sb.String()
}

func twoTurnsWithImages(t *testing.T, keep int) (*harness, string) {
	t.Helper()
	h := makeRuntime(t, scripted(step{text: "a cat"}, step{text: "a dog"}), func(c *agentenkit.AgentConfig) {
		c.KeepImageTurns = keep
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	first := h.run(t, chat, agentenkit.RunInput{
		Prompt: "what is this?", Attachments: []agentenkit.Attachment{{URL: "https://cdn.example/cat.png"}},
	})
	h.handleNext(t)
	h.run(t, chat, agentenkit.RunInput{
		ThreadID: first.ThreadID, Prompt: "and this?", Attachments: []agentenkit.Attachment{{URL: "https://cdn.example/dog.png"}},
	})
	h.handleNext(t)
	return h, first.ThreadID
}

func TestImages_KeepImageTurnsShowsOnlyTheLatestTurnsImages(t *testing.T) {
	h, threadID := twoTurnsWithImages(t, 1)
	images, text := promptImageURLs(h.model.Params()[1])
	mustEqual(t, strings.Join(images, ","), "https://cdn.example/dog.png", "only the latest turn's image goes")
	if !strings.Contains(text, core.ImagePlaceholder("https://cdn.example/cat.png")) {
		t.Fatalf("the older image is a line with its link: %q", text)
	}
	stored := agentenkit.ParseContent(h.storage.MessageRows(threadID)[0].Content)
	mustEqual(t, stored[1].Image, "https://cdn.example/cat.png", "the stored turn keeps its image")
}

func TestImages_ByDefaultEveryImageStays(t *testing.T) {
	h, _ := twoTurnsWithImages(t, 0)
	images, _ := promptImageURLs(h.model.Params()[1])
	mustEqual(t, len(images), 2, "both images go")
}

func TestImages_ADataURLIsNotRepeatedInItsPlaceholder(t *testing.T) {
	data := "data:image/png;base64," + strings.Repeat("A", 4_000)
	history := []ports.MessageDTO{
		{ID: "1", Role: ports.RoleUser, Content: core.UserContent("old", []ports.Attachment{{URL: data}})},
		{ID: "2", Role: ports.RoleAssistant, Content: core.TextContent("ok")},
		{ID: "3", Role: ports.RoleUser, Content: core.TextContent("new")},
	}
	trimmed := core.TrimOldImages(history, 1)
	if strings.Contains(string(trimmed[0].Content), "base64") {
		t.Fatalf("the data is gone: %s", trimmed[0].Content)
	}
	if !strings.Contains(string(history[0].Content), "base64") {
		t.Fatal("the caller's history is not touched")
	}
	mustEqual(t, len(core.TrimOldImages(history, 2)), 3, "fewer turns than kept: unchanged")
	if string(core.TrimOldImages(history, 2)[0].Content) != string(history[0].Content) {
		t.Fatal("an image inside the kept turns stays")
	}
}

func TestImages_AnImageCountsAsTheFixedEstimateNotItsLength(t *testing.T) {
	data := "data:image/png;base64," + strings.Repeat("A", 400_000)
	withData := []ports.MessageDTO{{Role: ports.RoleUser, Content: core.UserContent("hi", []ports.Attachment{{URL: data}})}}
	tokens := core.HistoryTokens(withData)
	if tokens < core.ImageTokenEstimate || tokens > core.ImageTokenEstimate+50 {
		t.Fatalf("a large data URL counts as one image, got %d", tokens)
	}
	withLink := []ports.MessageDTO{{Role: ports.RoleUser, Content: core.UserContent("hi", []ports.Attachment{{URL: "https://cdn.example/a.png"}})}}
	if got := core.HistoryTokens(withLink); got < core.ImageTokenEstimate {
		t.Fatalf("a short link still counts as an image, got %d", got)
	}
	prompt := []provider.Message{{Role: provider.RoleUser, Content: []provider.Part{
		{Type: provider.PartText, Text: "hi"}, {Type: provider.PartImage, URL: data},
	}}}
	// goai's message JSON carries its empty fields too, a few hundred characters.
	if got := core.EstimateMessages(prompt); got < core.ImageTokenEstimate || got > core.ImageTokenEstimate+500 {
		t.Fatalf("the prompt estimate counts the image the same way, got %d", got)
	}
}

func TestImages_AParkResultIsNotAUserTurn(t *testing.T) {
	history := []ports.MessageDTO{
		{ID: "1", Role: ports.RoleUser, Content: core.UserContent("check this", []ports.Attachment{{URL: "https://cdn.example/cat.png"}})},
		{ID: "2", Role: ports.RoleAssistant, Content: core.TextContent("working on it")},
		{ID: "3", Role: ports.RoleUser, Content: []byte(`[{"type":"park-result","toolCallId":"p1","toolName":"render","status":"finished","result":"done"}]`)},
	}
	trimmed := core.TrimOldImages(history, 1)
	if string(trimmed[0].Content) != string(history[0].Content) {
		t.Fatalf("the user's latest image stays while a job reports back: %s", trimmed[0].Content)
	}
}

func TestImages_ASummaryKeepingADataImageCountsItAsOneImage(t *testing.T) {
	data := "data:image/png;base64," + strings.Repeat("A", 400_000)
	turn := core.UserContent("make it like this", []ports.Attachment{{URL: data}})
	summary := []byte(`{"type":"CONTEXT_SUMMARY","text":"the story so far","coversUpTo":"1","userTurn":` + string(turn) + `}`)
	tokens := core.HistoryTokens([]ports.MessageDTO{{Role: ports.RoleSystem, Content: summary}})
	if tokens < core.ImageTokenEstimate || tokens > core.ImageTokenEstimate+100 {
		t.Fatalf("the kept turn's image counts as one image, got %d", tokens)
	}
}

func TestImages_ASummaryKeepingATextTurnCountsAsTheWholeRow(t *testing.T) {
	summary := []byte(`{"type":"CONTEXT_SUMMARY","text":"the story so far, with an image mentioned","coversUpTo":"1","userTurn":"make it blue"}`)
	mustEqual(t, core.HistoryTokens([]ports.MessageDTO{{Role: ports.RoleSystem, Content: summary}}),
		(len(summary)+3)/4, "no image, so the row's own estimate")
}

func TestImages_ANegativeKeepImageTurnsIsRefused(t *testing.T) {
	if _, err := ports.ResolveConfig(&agentenkit.AgentConfig{KeepImageTurns: -1}); err == nil {
		t.Fatal("a negative KeepImageTurns is refused")
	}
	config, err := ports.ResolveConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, config.KeepImageTurns, 0, "off by default")
}
