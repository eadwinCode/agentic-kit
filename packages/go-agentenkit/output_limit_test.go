package agentenkit_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zendev-sh/goai"
	"github.com/zendev-sh/goai/provider"
	"github.com/zendev-sh/goai/provider/anthropic"
	"github.com/zendev-sh/goai/provider/openai"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// stopReasonOf is why a run ended, from its record.
func stopReasonOf(h *harness, runID string) string {
	rec, err := h.admin.Runs().Get(h.ctx, runID)
	if err != nil || rec == nil {
		panic(fmt.Sprintf("run record: %v %v", rec, err))
	}
	return rec.StopReason
}

// limitNotes counts the notes the loop added after a cut-off reply.
func limitNotes(h *harness, threadID string) int {
	n := 0
	for _, p := range hostNotes(h, threadID) {
		if p.Source == agentenkit.OutputLimitSource {
			n++
		}
	}
	return n
}

// resultOf is the stored result of a tool call, or "".
func resultOf(h *harness, threadID, callID string) string {
	for _, m := range h.storage.MessageRows(threadID) {
		for _, p := range agentenkit.ParseContent(m.Content) {
			if p.Type == "tool-result" && p.ToolCallID == callID {
				return string(p.Result)
			}
		}
	}
	return ""
}

// sentInput is a tool call's input in a request.
func sentInput(p provider.GenerateParams, callID string) string {
	for _, m := range p.Messages {
		for _, part := range m.Content {
			if part.Type == provider.PartToolCall && part.ToolCallID == callID {
				return string(part.ToolInput)
			}
		}
	}
	return "no such call"
}

func writer(ran *[]string) agentenkit.Tool {
	return tool("write", func(_ context.Context, in map[string]any) (string, error) {
		*ran = append(*ran, fmt.Sprint(in["file"]))
		return "ok", nil
	})
}

const cutArgs = `{"file":"page.css","text":"half of a lo`

// A reply that hits its output limit inside a tool call: the call never ran,
// the model is told so, and it goes on in smaller parts.
func TestOutputLimit_ACutCallIsToldAndTheRunGoesOn(t *testing.T) {
	for name, cut := range map[string]step{
		"left open":   {text: "building", finish: provider.FinishLength, openCall: &call{"c1", "write", ""}},
		"closed half": {text: "building", finish: provider.FinishLength, calls: []call{{"c1", "write", cutArgs}}},
	} {
		t.Run(name, func(t *testing.T) {
			h := makeRuntime(t, scripted(cut, step{calls: []call{{"c2", "write", `{"file":"a.css"}`}}}, step{text: "done"}))
			var ran []string
			chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Tools: []agentenkit.Tool{writer(&ran)}})
			res := h.run(t, chat, agentenkit.RunInput{Prompt: "build it"})
			h.handleNext(t)

			mustEqual(t, h.model.Calls(), 3, "model calls")
			mustStrings(t, ran, []string{"a.css"}, "only the whole call ran")
			if got := resultOf(h, res.ThreadID, "c1"); !strings.Contains(got, "did not run") || strings.Contains(got, "cancelled") {
				t.Fatalf("the cut call's result: %q", got)
			}
			mustEqual(t, limitNotes(h, res.ThreadID), 1, "notes")
			if got := lastUserText(h.model.Params()[1]); !strings.Contains(got, "output limit") {
				t.Fatalf("the next request ends on: %q", got)
			}
			// A provider may refuse to read half-written input back.
			mustEqual(t, sentInput(h.model.Params()[1], "c1"), "{}", "the cut call's input in the next request")
			mustStrings(t, h.roles(res.ThreadID), []string{"user", "assistant", "tool", "user", "assistant", "tool", "assistant"}, "stored roles")
			mustEqual(t, h.lastTerminal(res.ThreadID)["stopReason"], "completed", "stop reason")
		})
	}
}

// The reply had a whole call before the cut one: that one ran and keeps its
// result.
func TestOutputLimit_AWholeCallBeforeTheCutOneStillRuns(t *testing.T) {
	h := makeRuntime(t, scripted(
		step{finish: provider.FinishLength, calls: []call{{"c1", "write", `{"file":"a.css"}`}}, openCall: &call{"c2", "write", ""}},
		step{text: "done"},
	))
	var ran []string
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Tools: []agentenkit.Tool{writer(&ran)}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "build it"})
	h.handleNext(t)
	mustStrings(t, ran, []string{"a.css"}, "ran")
	mustEqual(t, resultOf(h, res.ThreadID, "c1"), `"ok"`, "the whole call's result")
	if got := resultOf(h, res.ThreadID, "c2"); !strings.Contains(got, "did not run") {
		t.Fatalf("the cut call's result: %q", got)
	}
	mustEqual(t, h.model.Calls(), 2, "model calls")
}

// A model that keeps hitting the limit gets two more tries in a run, then
// the run ends saying so.
func TestOutputLimit_EndsTheRunAfterTwoMoreTries(t *testing.T) {
	for name, cut := range map[string]step{
		"left open":   {finish: provider.FinishLength, openCall: &call{"c1", "write", ""}},
		"closed half": {finish: provider.FinishLength, calls: []call{{"c1", "write", cutArgs}}},
		"text":        {finish: provider.FinishLength, text: "a long story"},
	} {
		t.Run(name, func(t *testing.T) {
			h := makeRuntime(t, scripted(cut))
			var ran []string
			spy := &finishSpy{note: "check your work"}
			chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
				Name: "chat", Tools: []agentenkit.Tool{writer(&ran)}, BeforeFinish: spy.check,
			})
			res := h.run(t, chat, agentenkit.RunInput{Prompt: "build it"})
			h.handleNext(t)
			mustEqual(t, h.model.Calls(), 3, "model calls")
			mustEqual(t, len(ran), 0, "tool runs")
			mustEqual(t, limitNotes(h, res.ThreadID), 2, "notes")
			mustEqual(t, spy.calls.Load(), int32(0), "a cut-off reply is not a final answer")
			mustEqual(t, h.lastTerminal(res.ThreadID)["state"], "COMPLETED", "state")
			mustEqual(t, h.lastTerminal(res.ThreadID)["stopReason"], "output_limit", "stop reason")
			mustEqual(t, stopReasonOf(h, res.RunID), "output_limit", "the run record")
		})
	}
}

// Text cut off half way goes on, and the run's answer is all of it.
func TestOutputLimit_CutTextIsJoined(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "one two ", finish: provider.FinishLength}, step{text: "three"}))
	chat := h.rt.CreateGenerateTextAgent(agentenkit.GenerateTextAgentSpec{Name: "chat"})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "count"})
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 2, "model calls")
	snap, err := h.streams.Snapshot(h.ctx, ports.StreamIDOf(res.RunID, 1), "")
	must(t, err)
	mustEqual(t, snap.End.(*ports.RunFinishedEvent).Text, "one two three", "the whole answer")
}

// A retry after the cut keeps the first part, and does not mix in an answer
// from an earlier run.
func TestOutputLimit_CutTextIsJoinedAfterARetry(t *testing.T) {
	h := makeRuntime(t, scripted(
		step{text: "an old answer"},
		step{text: "one ", finish: provider.FinishLength},
		step{text: "two ", finish: provider.FinishLength},
		step{err: errors.New("provider down")},
		step{text: "three"},
	), func(c *agentenkit.AgentConfig) { c.RunRetryBackoff = 0 })
	chat := h.rt.CreateGenerateTextAgent(agentenkit.GenerateTextAgentSpec{Name: "chat"})
	first := h.run(t, chat, agentenkit.RunInput{Prompt: "hello"})
	h.handleNext(t)
	res := h.run(t, chat, agentenkit.RunInput{ThreadID: first.ThreadID, Prompt: "count"})
	h.drain(t)
	mustEqual(t, h.model.Calls(), 5, "model calls")
	mustEqual(t, answerOf(t, h, res.RunID), "one two three", "the whole answer")
}

// answerOf is a run's final text, from the last segment that finished.
func answerOf(t *testing.T, h *harness, runID string) string {
	t.Helper()
	text := "no answer"
	for seg := 1; seg <= 4; seg++ {
		snap, err := h.streams.Snapshot(h.ctx, ports.StreamIDOf(runID, seg), "")
		must(t, err)
		if snap == nil {
			break
		}
		if end, ok := snap.End.(*ports.RunFinishedEvent); ok {
			text = end.Text
		}
	}
	return text
}

// A web search the provider ran has its result already: it is not told that
// it did not run, and the answer after it is still joined.
func TestOutputLimit_ACallTheProviderRanIsLeftAlone(t *testing.T) {
	for name, meta := range map[string]map[string]any{
		"openai":    {"rawItem": map[string]any{"type": "web_search_call"}},
		"anthropic": {"resultBlock": map[string]any{"type": "web_search_tool_result"}},
		"marked":    {"providerExecuted": true},
	} {
		t.Run(name, func(t *testing.T) {
			h := makeRuntime(t, scripted(
				step{text: "one two ", finish: provider.FinishLength, calls: []call{{"ws1", "web_search_call", `{}`}}, callMeta: meta},
				step{text: "three"},
			))
			var ran []string
			chat := h.rt.CreateGenerateTextAgent(agentenkit.GenerateTextAgentSpec{Name: "chat", Tools: []agentenkit.Tool{writer(&ran)}})
			res := h.run(t, chat, agentenkit.RunInput{Prompt: "search"})
			h.handleNext(t)
			mustEqual(t, h.model.Calls(), 2, "model calls")
			mustEqual(t, resultOf(h, res.ThreadID, "ws1"), "", "a result for the search")
			mustEqual(t, answerOf(t, h, res.RunID), "one two three", "the whole answer")
		})
	}
}

// A provider may close the call it was cut off in: its input is valid JSON,
// but a part of it is missing. The whole call before it still runs.
func TestOutputLimit_ACallClosedEarlyDoesNotRun(t *testing.T) {
	calls := []call{{"c1", "write", `{"file":"a.css"}`}, {"c2", "write", `{}`}}
	for _, kind := range []string{"stream", "one-shot"} {
		t.Run(kind, func(t *testing.T) {
			h := makeRuntime(t, scripted(step{finish: provider.FinishLength, calls: calls}, step{text: "done"}))
			var ran []string
			tools := []agentenkit.Tool{writer(&ran)}
			chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Tools: tools})
			if kind == "one-shot" {
				chat = h.rt.CreateGenerateTextAgent(agentenkit.GenerateTextAgentSpec{Name: "chat", Tools: tools})
			}
			res := h.run(t, chat, agentenkit.RunInput{Prompt: "build it"})
			h.handleNext(t)
			mustStrings(t, ran, []string{"a.css"}, "ran")
			if got := resultOf(h, res.ThreadID, "c2"); !strings.Contains(got, "did not run") {
				t.Fatalf("the cut call's result: %q", got)
			}
		})
	}
}

// The caps still hold: a run out of money does not get another try.
func TestOutputLimit_StopsAtTheBudget(t *testing.T) {
	h := makeRuntime(t, scripted(step{finish: provider.FinishLength, openCall: &call{"c1", "write", ""}, usage: &[2]int{10, 500}}))
	var ran []string
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Tools: []agentenkit.Tool{writer(&ran)}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "build it", TokenBudget: 100})
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 1, "model calls")
	mustEqual(t, limitNotes(h, res.ThreadID), 0, "notes")
	mustEqual(t, h.lastTerminal(res.ThreadID)["stopReason"], "token_budget", "stop reason")
	// The history is still whole: the next run is not told it was cancelled.
	if got := resultOf(h, res.ThreadID, "c1"); !strings.Contains(got, "did not run") {
		t.Fatalf("the cut call's result: %q", got)
	}
}

// The clients see the cut call end, so its card does not spin for ever.
func TestOutputLimit_ClientsSeeTheCutCallEnd(t *testing.T) {
	h := makeRuntime(t, scripted(step{finish: provider.FinishLength, openCall: &call{"c1", "write", ""}}, step{text: "done"}))
	var ran []string
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Tools: []agentenkit.Tool{writer(&ran)}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "build it"})
	h.handleNext(t)
	ended := 0
	for _, item := range streamItems(t, h.streams, ports.StreamIDOf(res.RunID, 1)) {
		if e, ok := item.Event.(*ports.ToolCallResultEvent); ok && e.ToolCallID == "c1" {
			ended++
		}
	}
	mustEqual(t, ended, 1, "results on the stream for the cut call")
}

// The real Anthropic client, in the shape production showed: max_tokens in
// the middle of a tool call, whose block is never closed.
func TestOutputLimit_AnthropicStream(t *testing.T) {
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(b))
		w.Header().Set("Content-Type", "text/event-stream")
		send := func(typ, data string) { _, _ = fmt.Fprintf(w, "event: %s\ndata: {\"type\":%q,%s}\n\n", typ, typ, data) }
		send("message_start", `"message":{"id":"m","role":"assistant","content":[],"usage":{"input_tokens":4,"output_tokens":1}}`)
		if len(bodies) > 1 {
			send("content_block_start", `"index":0,"content_block":{"type":"text","text":""}`)
			send("content_block_delta", `"index":0,"delta":{"type":"text_delta","text":"done"}`)
			send("content_block_stop", `"index":0`)
			send("message_delta", `"delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}`)
			send("message_stop", `"x":0`)
			return
		}
		send("content_block_start", `"index":0,"content_block":{"type":"text","text":""}`)
		send("content_block_delta", `"index":0,"delta":{"type":"text_delta","text":"Building"}`)
		send("content_block_stop", `"index":0`)
		send("content_block_start", `"index":1,"content_block":{"type":"tool_use","id":"tu1","name":"write","input":{}}`)
		send("content_block_delta", `"index":1,"delta":{"type":"input_json_delta","partial_json":"{\"file\":\"a.css"}`)
		send("message_delta", `"delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":16384}`)
		send("message_stop", `"x":0`)
	}))
	defer srv.Close()
	h := makeRuntimeOpts(t, scripted(step{text: "unused"}), func(o *agentenkit.RuntimeOptions) {
		o.ResolveModel = func(string) (agentenkit.ResolvedModel, error) {
			return agentenkit.ResolvedModel{ContextWindow: 128_000, Instance: func() provider.LanguageModel {
				return anthropic.Chat("claude-opus-5-6", anthropic.WithAPIKey("test"), anthropic.WithBaseURL(srv.URL))
			}}, nil
		}
	})
	ran := 0
	type in struct {
		File string `json:"file"`
	}
	write := agentenkit.WrapTool(goai.NewTool("write", "write a file", func(context.Context, in) (string, error) { ran++; return "ok", nil }))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Tools: []agentenkit.Tool{write}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "build it"})
	h.handleNext(t)
	mustEqual(t, len(bodies), 2, "model calls")
	mustEqual(t, ran, 0, "the cut call did not run")
	if !strings.Contains(bodies[1], "did not run") || strings.Contains(bodies[1], "cancelled") {
		t.Fatalf("the second request: %s", bodies[1])
	}
	mustEqual(t, h.lastTerminal(res.ThreadID)["stopReason"], "completed", "stop reason")
}

// The real OpenAI client. It says "tool-calls" for a reply cut off inside a
// call, so the half-written input is the sign.
func TestOutputLimit_OpenAIStream(t *testing.T) {
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(b))
		w.Header().Set("Content-Type", "text/event-stream")
		send := func(typ, data string) { _, _ = fmt.Fprintf(w, "event: %s\ndata: {\"type\":%q,%s}\n\n", typ, typ, data) }
		send("response.output_item.added", `"output_index":0,"item":{"type":"function_call","id":"fc1","call_id":"c1","name":"write","arguments":""}`)
		send("response.function_call_arguments.delta", `"output_index":0,"item_id":"fc1","delta":"{\"file\":\"a.css"`)
		send("response.incomplete", `"response":{"id":"r1","model":"gpt-6.1-sol","output":[{"type":"function_call","id":"fc1","call_id":"c1","name":"write","arguments":"{\"file\":\"a.css","status":"incomplete"}],"incomplete_details":{"reason":"max_output_tokens"},"usage":{"input_tokens":4,"output_tokens":100}}`)
	}))
	defer srv.Close()
	h := makeRuntimeOpts(t, scripted(step{text: "unused"}), func(o *agentenkit.RuntimeOptions) {
		o.ResolveModel = func(string) (agentenkit.ResolvedModel, error) {
			return agentenkit.ResolvedModel{ContextWindow: 128_000, Instance: func() provider.LanguageModel {
				return openai.Chat("gpt-6.1-sol", openai.WithAPIKey("test"), openai.WithBaseURL(srv.URL))
			}}, nil
		}
	})
	var ran []string
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Tools: []agentenkit.Tool{writer(&ran)}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "build it"})
	h.handleNext(t)
	mustEqual(t, len(bodies), 3, "model calls")
	mustEqual(t, len(ran), 0, "tool runs")
	if !strings.Contains(bodies[1], "did not run") || !strings.Contains(bodies[1], `"arguments":"{}"`) {
		t.Fatalf("the second request: %s", bodies[1])
	}
	mustEqual(t, h.lastTerminal(res.ThreadID)["stopReason"], "output_limit", "stop reason")
}

// The tries are counted per run, not per segment: a park between two cut-off
// replies does not give the run fresh ones.
func TestOutputLimit_TheTriesHoldAcrossAPark(t *testing.T) {
	cut := step{finish: provider.FinishLength, openCall: &call{"c1", "write", ""}}
	h := makeRuntime(t, scripted(cut, step{calls: []call{{"p1", "danger", `{}`}}}, cut, cut, step{text: "never"}))
	var ran []string
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Tools: []agentenkit.Tool{
		writer(&ran),
		agentenkit.MarkRequiresConfirmation(tool("danger", func(context.Context, map[string]any) (string, error) { return "ran", nil })),
	}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateWaitingForInput, "parked")
	h.queue.Shift() // p1's expiry job
	answer(t, h, res.ThreadID, "p1", true)
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 4, "model calls")
	mustEqual(t, limitNotes(h, res.ThreadID), 2, "notes")
	mustEqual(t, h.lastTerminal(res.ThreadID)["stopReason"], "output_limit", "stop reason")
}

// A tool that needs approval must not ask for it with half its input.
func TestOutputLimit_ACutCallNeverAsksForApproval(t *testing.T) {
	h := makeRuntime(t, scripted(
		step{finish: provider.FinishLength, calls: []call{{"c1", "danger", cutArgs}}},
		step{text: "done"},
	))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Tools: []agentenkit.Tool{
		agentenkit.MarkRequiresConfirmation(tool("danger", nil)),
	}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateCompleted, "state")
	mustEqual(t, h.model.Calls(), 2, "model calls")
}

// A helper's cut-off reply goes on in its own history, and leaves its
// parent's tries alone.
func TestOutputLimit_AHelperGoesOnToo(t *testing.T) {
	h := makeRuntime(t, scripted(
		step{calls: []call{{"s1", "spawnSubagent", spawnArgs}}},
		step{text: "forty ", finish: provider.FinishLength},
		step{text: "two"},
		step{text: "parent done"},
	))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o", Subagents: &agentenkit.SubagentsConfig{}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "research this"})
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 4, "model calls")
	if got := resultOf(h, res.ThreadID, "s1"); !strings.Contains(got, "forty two") {
		t.Fatalf("the parent read: %s", got)
	}
	parent, err := h.storage.Messages().List(h.ctx, res.ThreadID, agentenkit.MainAgent, agentenkit.StorageContext{})
	must(t, err)
	mustEqual(t, len(parent), 4, "the note is not in the parent's history")
}

// A reply cut off while the model was still thinking leaves nothing behind.
func TestOutputLimit_CutWhileThinking(t *testing.T) {
	h := makeRuntime(t, scripted(step{reasoning: "hmm", finish: provider.FinishLength}, step{text: "done"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	mustStrings(t, h.roles(res.ThreadID), []string{"user", "user", "assistant"}, "stored roles")
	mustEqual(t, h.lastTerminal(res.ThreadID)["stopReason"], "completed", "stop reason")
}
