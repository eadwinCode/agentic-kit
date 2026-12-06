package agentenkit_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/zendev-sh/goai/provider"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/core"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// A thread also compacts between the steps of one run, not only when a run
// starts: tool results pile up step by step, and one long run must not grow
// past the window. The same cases run in the TS package
// (test/compaction-midrun.test.ts).

// countingSummarizer answers every summary call "summary" and counts them.
type countingSummarizer struct {
	mu    sync.Mutex
	calls int
	fail  bool // every call fails, as a provider outage would
}

func (m *countingSummarizer) ModelID() string { return "mock-summarizer" }

func (m *countingSummarizer) DoGenerate(context.Context, provider.GenerateParams) (*provider.GenerateResult, error) {
	m.mu.Lock()
	m.calls++
	fail := m.fail
	m.mu.Unlock()
	if fail {
		return nil, errBoom
	}
	return &provider.GenerateResult{Text: "summary", FinishReason: provider.FinishStop,
		Usage: provider.Usage{InputTokens: 100, OutputTokens: 10}}, nil
}

func (m *countingSummarizer) DoStream(context.Context, provider.GenerateParams) (*provider.StreamResult, error) {
	panic("the summarizer is never streamed")
}

func (m *countingSummarizer) Calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// syncBuffer is a log sink a test can read while the runtime writes to it.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// midRunRuntime: a 1,800-token budget, compacting past 1,440, keeping a
// 450-token tail. The agent calls "fetch" toolSteps times, then answers;
// each fetch returns resultChars characters.
func midRunRuntime(t *testing.T, toolSteps, resultChars int) (*harness, *agentenkit.AgentHandle, *countingSummarizer, *syncBuffer) {
	t.Helper()
	steps := make([]step, 0, toolSteps+1)
	for i := 1; i <= toolSteps; i++ {
		steps = append(steps, step{calls: []call{{id: fmt.Sprintf("c%d", i), name: "fetch", args: `{}`}}})
	}
	steps = append(steps, step{text: "done"})
	summarizer := &countingSummarizer{}
	logs := &syncBuffer{}
	var h *harness
	h = makeRuntimeOpts(t, scripted(steps...), func(o *agentenkit.RuntimeOptions) {
		o.Log = slog.New(slog.NewTextHandler(logs, nil))
		o.ResolveModel = func(name string) (agentenkit.ResolvedModel, error) {
			if name == "summarizer" {
				return agentenkit.ResolvedModel{Instance: func() provider.LanguageModel { return summarizer }, ContextWindow: 128_000}, nil
			}
			return agentenkit.ResolvedModel{Instance: func() provider.LanguageModel { return h.model }, ContextWindow: 128_000}, nil
		}
	}, func(c *agentenkit.AgentConfig) {
		c.ContextCeilingTokens = 2_000
		c.ContextOutputReserveTokens = 200
		c.CompactionModel = "summarizer"
		c.PromptCaching = false
	})
	n := 0
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("fetch", func(context.Context, map[string]any) (string, error) {
			n++
			return fmt.Sprintf("result-%d %s", n, strings.Repeat("r", resultChars)), nil
		})},
	})
	return h, chat, summarizer, logs
}

// userWords is a request whose exact words matter: a link and copy text.
const userWords = "look it all up at https://example.com/menu?id=42 and use this copy as is: Fresh Bread Daily, since 1987"

// promptHasText reports whether any text part of a prompt holds text.
func promptHasText(messages []provider.Message, text string) bool {
	for _, m := range messages {
		for _, p := range m.Content {
			if p.Type == provider.PartText && strings.Contains(p.Text, text) {
				return true
			}
		}
	}
	return false
}

// promptTokens sizes a prompt the way compaction sizes the stored history.
func promptTokens(messages []provider.Message) int {
	rows := make([]ports.MessageDTO, 0, len(messages))
	for _, m := range messages {
		rows = append(rows, ports.MessageDTO{Content: core.ContentFromMessage(m)})
	}
	return core.HistoryTokens(rows)
}

func TestCompaction_ALongRunCompactsBetweenItsSteps(t *testing.T) {
	// Each fetch result is about 300 tokens: eight of them are far past the
	// line, and the run starts well under it.
	h, chat, summarizer, _ := midRunRuntime(t, 8, 1_200)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: userWords})
	h.handleNext(t)

	mustEqual(t, h.thread(t, ran.ThreadID).State, ports.StateCompleted, "the run finishes")
	mustEqual(t, h.model.Calls(), 9, "every step ran")

	// Every call stayed under the line.
	line := 1_440
	for i, p := range h.model.Params() {
		if got := promptTokens(p.Messages); got > line {
			t.Fatalf("call %d sent %d tokens, past the %d line", i+1, got, line)
		}
	}

	// The thread got a summary in the middle of the run, after some of the
	// run's own steps and before its answer.
	if summarizer.Calls() == 0 {
		t.Fatal("no summary call")
	}
	msgs, _ := h.storage.Messages().List(h.ctx, ran.ThreadID, agentenkit.MainAgent, agentenkit.StorageContext{})
	firstSummary, firstCall, answer := -1, -1, -1
	for i, m := range msgs {
		switch {
		case strings.Contains(string(m.Content), core.ContextSummaryType) && firstSummary < 0:
			firstSummary = i
		case m.Role == ports.RoleAssistant && strings.Contains(string(m.Content), "tool-call") && firstCall < 0:
			firstCall = i
		case m.Role == ports.RoleAssistant && strings.Contains(string(m.Content), "done"):
			answer = i
		}
	}
	if firstSummary < 0 || firstCall < 0 || answer < 0 || firstSummary < firstCall || firstSummary > answer {
		t.Fatalf("summary at %d, first call at %d, answer at %d: not in the middle of the run", firstSummary, firstCall, answer)
	}

	// The first prompt after the cut opens on the summary as a user turn,
	// then the kept step's assistant turn: a list every provider takes.
	var after []provider.Message
	for _, p := range h.model.Params() {
		if strings.Contains(string(promptJSON(p.Messages)), "Summary of the conversation so far") {
			after = p.Messages
			break
		}
	}
	if len(after) < 2 {
		t.Fatal("no prompt carried the summary")
	}
	mustEqual(t, after[0].Role, provider.RoleUser, "the summary goes as a user turn")
	mustEqual(t, after[1].Role, provider.RoleAssistant, "the kept tail opens on an assistant turn")
	// The run's own user turn went into the summary, but the summary keeps
	// it word for word, and so does every later call.
	params := h.model.Params()
	for _, p := range []provider.GenerateParams{{Messages: after}, params[len(params)-1]} {
		if !promptHasText(p.Messages, userWords) {
			t.Fatalf("a call after the cut lost the user's words: %s", promptJSON(p.Messages))
		}
	}
	if !promptHasText(after[:1], "The user's latest request, word for word") {
		t.Fatal("the summary turn does not say it quotes the user")
	}

	// Billed to the run, and announced.
	compactions := 0
	for _, r := range h.storage.UsageRows() {
		if r.Kind == agentenkit.KindCompaction {
			compactions++
			mustEqual(t, r.RunID, ran.RunID, "the summary call is billed to the run")
		}
	}
	mustEqual(t, compactions, summarizer.Calls(), "one usage row per summary call")
	if len(h.events(ran.ThreadID, "CONTEXT_COMPACTED")) == 0 {
		t.Fatal("no CONTEXT_COMPACTED event")
	}
	// Compacted in big pieces, not on every step.
	if n := len(h.events(ran.ThreadID, "CONTEXT_COMPACTED")); n > 3 {
		t.Fatalf("%d compactions for 8 steps: compacting too often", n)
	}
}

func TestCompaction_AStepLargerThanTheTailDoesNotLoop(t *testing.T) {
	// One fetch result alone (about 1,600 tokens) is past the line, so no
	// compaction can get the prompt under it.
	h, chat, summarizer, logs := midRunRuntime(t, 3, 6_400)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "fetch the big one"})
	h.handleNext(t)

	mustEqual(t, h.thread(t, ran.ThreadID).State, ports.StateCompleted, "the run finishes")
	mustEqual(t, h.model.Calls(), 4, "every step ran once")
	// A history this size takes a few summary calls (it is cut into chunks
	// the summarizer can hold), so compactions are counted by their event.
	if n := len(h.events(ran.ThreadID, "CONTEXT_COMPACTED")); summarizer.Calls() == 0 || n == 0 || n > 3 {
		t.Fatalf("%d compactions for 3 tool steps: want at most one per step", n)
	}
	if !strings.Contains(logs.String(), "prompt still past the compaction line") {
		t.Fatalf("no warning logged; logs:\n%s", logs.String())
	}
}

func TestCompaction_AFailedSummaryBetweenStepsDoesNotFailTheRun(t *testing.T) {
	h, chat, summarizer, logs := midRunRuntime(t, 8, 1_200)
	summarizer.fail = true
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "look it all up"})
	h.handleNext(t)

	mustEqual(t, h.thread(t, ran.ThreadID).State, ports.StateCompleted, "the run finishes")
	mustEqual(t, h.model.Calls(), 9, "every step ran")
	if summarizer.Calls() == 0 {
		t.Fatal("no summary was tried")
	}
	if !strings.Contains(logs.String(), "compaction between steps failed") {
		t.Fatalf("no warning logged; logs:\n%s", logs.String())
	}
}

func TestCompaction_ANestedRunCompactsItsOwnStreamBetweenSteps(t *testing.T) {
	// The parent spawns one child. The child calls "fetch" eight times, each
	// result about 300 tokens, then answers; the parent then finishes.
	steps := []step{{calls: []call{{"s1", "spawnSubagent", spawnArgs}}}}
	for i := 1; i <= 8; i++ {
		steps = append(steps, step{calls: []call{{id: fmt.Sprintf("c%d", i), name: "fetch", args: `{}`}}})
	}
	steps = append(steps, step{text: "child done"}, step{text: "parent done"})
	summarizer := &countingSummarizer{}
	var h *harness
	h = makeRuntimeOpts(t, scripted(steps...), func(o *agentenkit.RuntimeOptions) {
		o.ResolveModel = func(name string) (agentenkit.ResolvedModel, error) {
			if name == "summarizer" {
				return agentenkit.ResolvedModel{Instance: func() provider.LanguageModel { return summarizer }, ContextWindow: 128_000}, nil
			}
			return agentenkit.ResolvedModel{Instance: func() provider.LanguageModel { return h.model }, ContextWindow: 128_000}, nil
		}
	}, func(c *agentenkit.AgentConfig) {
		c.ContextCeilingTokens = 2_000
		c.ContextOutputReserveTokens = 200
		c.CompactionModel = "summarizer"
		c.PromptCaching = false
	})
	n := 0
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Subagents: &agentenkit.SubagentsConfig{Tools: []agentenkit.Tool{tool("fetch", func(context.Context, map[string]any) (string, error) {
			n++
			return fmt.Sprintf("result-%d %s", n, strings.Repeat("r", 1_200)), nil
		})}},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "research this"})
	h.handleNext(t)

	mustEqual(t, h.thread(t, ran.ThreadID).State, ports.StateCompleted, "the run finishes")
	mustEqual(t, h.model.Calls(), 11, "every step ran")
	for i, p := range h.model.Params() {
		if got := promptTokens(p.Messages); got > 1_440 {
			t.Fatalf("call %d sent %d tokens, past the 1440 line", i+1, got)
		}
	}

	// The summary is in the child's stream, not the parent's.
	childID := subagentsOf(t, h, ran.ThreadID).started[0].SubagentID
	count := func(scope *ports.MessageScope) int {
		msgs, _ := h.storage.Messages().List(h.ctx, ran.ThreadID, scope, agentenkit.StorageContext{})
		k := 0
		for _, m := range msgs {
			if strings.Contains(string(m.Content), core.ContextSummaryType) {
				k++
			}
		}
		return k
	}
	if count(agentenkit.AgentScope(childID)) == 0 {
		t.Fatal("the child's stream has no summary")
	}
	mustEqual(t, count(agentenkit.MainAgent), 0, "the parent's stream has no summary")

	// The child's brief is kept word for word after the cut.
	params := h.model.Params()
	if !promptHasText(params[len(params)-2].Messages, "Find the answer and report back.") {
		t.Fatal("the child's last call lost its brief")
	}
	// Billed to the run, on the child's line, and announced for the child.
	for _, r := range h.storage.UsageRows() {
		if r.Kind == agentenkit.KindCompaction {
			mustEqual(t, r.RunID, ran.RunID, "the summary call is billed to the run")
			mustEqual(t, r.AgentID, childID, "on the child's line")
			mustEqual(t, r.AgentName, "researcher", "with the child's name")
		}
	}
	events := h.events(ran.ThreadID, "CONTEXT_COMPACTED")
	if len(events) == 0 || !strings.Contains(string(promptJSON(events[0].Payload)), childID) {
		t.Fatalf("no CONTEXT_COMPACTED for the child: %s", promptJSON(events))
	}
}

func TestCompaction_TheKeptUserTurnIsShownOnlyWhileItIsTheLatest(t *testing.T) {
	summary := ports.MessageDTO{ID: "s1", Role: ports.RoleSystem, Content: json.RawMessage(
		`{"type":"CONTEXT_SUMMARY","text":"summary","coversUpTo":"u1","userTurn":"translate X"}`)}
	call := ports.MessageDTO{ID: "a1", Role: ports.RoleAssistant, Content: core.TextContent("working")}
	later := ports.MessageDTO{ID: "u2", Role: ports.RoleUser, Content: core.TextContent("now summarize Y")}

	during := agentenkit.MessagesFromDTOs([]ports.MessageDTO{summary, call})
	if !promptHasText(during[:1], "translate X") {
		t.Fatal("while the run goes on, the summary turn quotes the request")
	}
	after := agentenkit.MessagesFromDTOs([]ports.MessageDTO{summary, call, later})
	if promptHasText(after[:1], "translate X") || promptHasText(after[:1], "word for word") {
		t.Fatal("once a newer request follows, the old one is not shown as the latest")
	}
}

func TestCompaction_AUserTurnLargerThanTheTailIsNotKeptWordForWord(t *testing.T) {
	h, _, _ := compactingRuntime(t)
	deps := h.rt.Ports(nil)
	th, _ := h.storage.Threads().Create(h.ctx, ports.ThreadInit{}, agentenkit.StorageContext{})
	add := func(role ports.MessageRole, content json.RawMessage) {
		if _, err := h.storage.Messages().Append(h.ctx, th.ID, ports.NewMessage{Role: role, Content: content}, agentenkit.StorageContext{}); err != nil {
			t.Fatal(err)
		}
	}
	// A pasted document past the 450-token tail: the reason a provider
	// refuses the prompt. A forced compaction must not send it again.
	add(ports.RoleUser, core.TextContent("read this "+strings.Repeat("d", 2_400)))
	add(ports.RoleAssistant, core.PartsContent([]core.ContentPart{{Type: "tool-call", ToolCallID: "c1", ToolName: "lookup", Args: json.RawMessage(`{}`)}}))
	add(ports.RoleTool, core.ToolResultContent("c1", "lookup", "found"))
	out, err := agentenkit.CompactContext(h.ctx, deps, th.ID, "gpt-4o", core.CompactOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, out[1].Role, ports.RoleAssistant, "only the latest step is kept")
	if strings.Contains(string(out[0].Content), "userTurn") {
		t.Fatalf("the summary kept a turn past the tail share: %s", out[0].Content[:120])
	}
}
