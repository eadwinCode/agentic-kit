package agentenkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zendev-sh/goai/provider"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
)

// finishSpy is a BeforeFinish hook that records what it saw and answers
// with note every time.
type finishSpy struct {
	mu    sync.Mutex
	seen  []agentenkit.FinishCheckInfo
	note  string
	err   error
	calls atomic.Int32
}

func (s *finishSpy) check(_ context.Context, info agentenkit.FinishCheckInfo) (string, error) {
	s.calls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen = append(s.seen, info)
	return s.note, s.err
}

// hostNotes lists the host notes stored on a thread.
func hostNotes(h *harness, threadID string) []agentenkit.ContentPart {
	var out []agentenkit.ContentPart
	for _, m := range h.storage.MessageRows(threadID) {
		for _, p := range agentenkit.ParseContent(m.Content) {
			if p.Type == agentenkit.HostNoteType {
				if m.Role != agentenkit.RoleUser {
					panic("a host note must be on a user row")
				}
				out = append(out, p)
			}
		}
	}
	return out
}

// lastUserText is the text of the last user message of a model request.
func lastUserText(p provider.GenerateParams) string {
	for i := len(p.Messages) - 1; i >= 0; i-- {
		if p.Messages[i].Role == provider.RoleUser {
			text := ""
			for _, part := range p.Messages[i].Content {
				text += part.Text
			}
			return text
		}
	}
	return ""
}

func TestFinishCheck_ANoteGivesTheModelOneMoreStep(t *testing.T) {
	h := makeRuntime(t, scripted(
		step{text: "all done"},
		step{calls: []call{{"c1", "mark_done", `{}`}}},
		step{text: "marked and done"},
	))
	spy := &finishSpy{note: "Before you finish: mark your workflow's items done."}
	marked := 0
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", BeforeFinish: spy.check,
		Tools: []agentenkit.Tool{tool("mark_done", func(context.Context, map[string]any) (string, error) {
			marked++
			return "ok", nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "build it", State: agentenkit.AgentRunState{"orgId": "acme"}})
	h.handleNext(t)

	// One note, one more turn of work: the model marks its items and answers
	// again. The default cap is one note, so the second answer ends the run.
	mustEqual(t, h.model.Calls(), 3, "model calls")
	mustEqual(t, marked, 1, "the model acted on the note")
	mustEqual(t, spy.calls.Load(), int32(1), "checks")
	seen := spy.seen[0]
	mustEqual(t, seen.RunID, ran.RunID, "run id")
	mustEqual(t, seen.ThreadID, ran.ThreadID, "thread id")
	mustEqual(t, seen.State["orgId"], "acme", "run state")
	mustEqual(t, seen.Text, "all done", "the final answer")
	mustEqual(t, seen.Steps, 1, "steps so far")
	mustEqual(t, seen.Check, 1, "first check")

	// The note is stored as a host note, on a user row, after the first
	// answer: the next request and any replay carry it.
	mustStrings(t, h.roles(ran.ThreadID), []string{"user", "assistant", "user", "assistant", "tool", "assistant"}, "stored roles")
	notes := hostNotes(h, ran.ThreadID)
	mustEqual(t, len(notes), 1, "host notes")
	mustEqual(t, notes[0].Text, spy.note, "note text")
	mustEqual(t, notes[0].Source, "finish-check", "note source")
	mustEqual(t, notes[0].RunID, ran.RunID, "note run")
	// The model reads it as a short user turn.
	mustEqual(t, lastUserText(h.model.Params()[1]), spy.note, "the next request ends on the note")
	// Clients hear of it like any appended row, and can hide it by its type.
	appended := 0
	for _, e := range h.events(ran.ThreadID, "MESSAGE_APPENDED") {
		raw, _ := json.Marshal(payload(e)["content"])
		for _, p := range agentenkit.ParseContent(raw) {
			if p.Type == agentenkit.HostNoteType {
				appended++
			}
		}
	}
	mustEqual(t, appended, 1, "MESSAGE_APPENDED for the note")
	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "state")
}

func TestFinishCheck_NoHookChangesNothing(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "done"}, step{text: "never"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 1, "model calls")
	mustStrings(t, h.roles(ran.ThreadID), []string{"user", "assistant"}, "stored roles")
	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "state")
}

func TestFinishCheck_AnEmptyNoteOrAnErrorEndsTheRun(t *testing.T) {
	for name, spy := range map[string]*finishSpy{
		"empty":  {note: "  "},
		"error":  {note: "ignored", err: errors.New("workflow store down")},
		"panics": nil,
	} {
		t.Run(name, func(t *testing.T) {
			h := makeRuntime(t, scripted(step{text: "done"}, step{text: "never"}))
			check := agentenkit.FinishCheckFunc(func(context.Context, agentenkit.FinishCheckInfo) (string, error) { panic("boom") })
			if spy != nil {
				check = spy.check
			}
			chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", BeforeFinish: check})
			ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
			h.handleNext(t)
			mustEqual(t, h.model.Calls(), 1, "model calls")
			mustEqual(t, len(hostNotes(h, ran.ThreadID)), 0, "host notes")
			mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "state")
		})
	}
}

func TestFinishCheck_TheCapHolds(t *testing.T) {
	for _, tc := range []struct {
		max, calls int
	}{{0, 2}, {1, 2}, {3, 4}} {
		h := makeRuntime(t, scripted(step{text: "a"}, step{text: "b"}, step{text: "c"}, step{text: "d"}, step{text: "e"}, step{text: "f"}))
		spy := &finishSpy{note: "check your workflow"}
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", BeforeFinish: spy.check, MaxFinishChecks: tc.max})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)
		mustEqual(t, h.model.Calls(), tc.calls, "model calls")
		mustEqual(t, len(hostNotes(h, ran.ThreadID)), tc.calls-1, "host notes")
		mustEqual(t, int(spy.calls.Load()), tc.calls-1, "checks: none once the cap is reached")
		for i, s := range spy.seen {
			mustEqual(t, s.Check, i+1, "check number")
		}
	}
}

// A run that parks after its note and resumes counts the note it already
// has: the cap is per run, not per segment.
func TestFinishCheck_TheCapHoldsAcrossAPark(t *testing.T) {
	h := makeRuntime(t, scripted(
		step{text: "done"},
		step{calls: []call{{"c1", "danger", `{}`}}},
		step{text: "done again"},
		step{text: "never"},
	))
	spy := &finishSpy{note: "check your workflow"}
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", BeforeFinish: spy.check,
		Tools: []agentenkit.Tool{agentenkit.MarkRequiresConfirmation(tool("danger", func(context.Context, map[string]any) (string, error) { return "ran", nil }))},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "parked")
	mustEqual(t, spy.calls.Load(), int32(1), "checks before the park")
	h.queue.Shift() // c1's expiry job
	answer(t, h, ran.ThreadID, "c1", true)
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 3, "model calls")
	mustEqual(t, spy.calls.Load(), int32(1), "no check after the resume: the run has its note")
	mustEqual(t, len(hostNotes(h, ran.ThreadID)), 1, "host notes")
	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "state")
}

func TestFinishCheck_NeverOnAParkAStopAFailureOrABudget(t *testing.T) {
	t.Run("parked", func(t *testing.T) {
		h := makeRuntime(t, scripted(step{calls: []call{{"c1", "danger", `{}`}}}))
		spy := &finishSpy{note: "check"}
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
			Name: "chat", BeforeFinish: spy.check,
			Tools: []agentenkit.Tool{agentenkit.MarkRequiresConfirmation(tool("danger", nil))},
		})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
		h.handleNext(t)
		mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "parked")
		mustEqual(t, spy.calls.Load(), int32(0), "checks")
	})
	t.Run("failed", func(t *testing.T) {
		h := makeRuntime(t, scripted(step{err: errors.New("provider down")}), func(c *agentenkit.AgentConfig) { c.RunMaxAttempts = 1 })
		spy := &finishSpy{note: "check"}
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", BeforeFinish: spy.check})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
		h.handleNext(t)
		mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateFailed, "failed")
		mustEqual(t, spy.calls.Load(), int32(0), "checks")
	})
	t.Run("stopped", func(t *testing.T) {
		h := makeRuntime(t, scripted(step{text: "slow", delay: 500 * time.Millisecond}))
		spy := &finishSpy{note: "check"}
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", BeforeFinish: spy.check})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
		job, _ := h.queue.Shift()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = h.rt.Worker.HandleJob(h.ctx, job)
		}()
		time.Sleep(30 * time.Millisecond)
		if _, err := chat.Stop(h.ctx, ran.ThreadID, nil); err != nil {
			t.Fatal(err)
		}
		<-done
		mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCancelled, "stopped")
		mustEqual(t, spy.calls.Load(), int32(0), "checks")
	})
	t.Run("max steps", func(t *testing.T) {
		h := makeRuntime(t, scripted(step{text: "done"}, step{text: "never"}), func(c *agentenkit.AgentConfig) { c.MaxSteps = 1; c.SubagentMaxSteps = 1 })
		spy := &finishSpy{note: "check"}
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", BeforeFinish: spy.check})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)
		mustEqual(t, h.model.Calls(), 1, "model calls")
		mustEqual(t, spy.calls.Load(), int32(0), "no check without a step left")
		mustEqual(t, len(hostNotes(h, ran.ThreadID)), 0, "host notes")
	})
	t.Run("cost budget", func(t *testing.T) {
		h := makeRuntimeOpts(t, scripted(
			step{calls: []call{{"c1", "probe", `{}`}}},
			step{text: "done"},
			step{text: "never"},
		), withPricer(testTable))
		spy := &finishSpy{note: "check"}
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
			Name: "chat", Model: "gpt-4o", BeforeFinish: spy.check,
			Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) { return `{}`, nil })},
		})
		// 400 micros: the first step (250) stays under, the answer crosses it.
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi", CostBudgetMicros: 400})
		h.handleNext(t)
		mustEqual(t, h.model.Calls(), 2, "model calls")
		mustEqual(t, spy.calls.Load(), int32(0), "checks")
		mustEqual(t, h.lastTerminal(ran.ThreadID)["stopReason"], "cost_budget", "stopReason")
	})
}

// A budget check the host replaced is asked again, with WillContinue set,
// before the step the note asks for: it may skip its read on a final step.
func TestFinishCheck_TheExtraStepPassesTheBudgetCheck(t *testing.T) {
	var asked []bool
	h := makeRuntimeOpts(t, scripted(step{text: "done"}, step{text: "never"}), func(o *agentenkit.RuntimeOptions) {
		o.CheckCostBudgetExhausted = func(_ context.Context, c agentenkit.CostBudgetCheck) (bool, error) {
			asked = append(asked, c.WillContinue)
			return c.WillContinue, nil // no money for another step
		}
	})
	spy := &finishSpy{note: "check"}
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", BeforeFinish: spy.check})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 1, "model calls")
	mustEqual(t, spy.calls.Load(), int32(1), "checks")
	mustEqual(t, len(asked), 2, "budget checks")
	mustEqual(t, asked[1], true, "the second check knows a step would follow")
	mustEqual(t, len(hostNotes(h, ran.ThreadID)), 0, "no note without a step to read it")
	// The run ended on its own answer: a normal finish, not a budget stop.
	mustEqual(t, h.lastTerminal(ran.ThreadID)["stopReason"], "completed", "stopReason")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "state")
}

// A message waiting in the inbox keeps the run going on its own: the check
// waits for the answer to it, so the one note is not spent next to it.
func TestFinishCheck_WaitsForAMessageInTheInbox(t *testing.T) {
	model := scripted(step{text: "first answer"}, step{text: "second answer"}, step{text: "after the note"}, step{text: "never"})
	h := makeRuntime(t, model)
	var chat *agentenkit.AgentHandle
	var threadID string
	sent := false
	spy := &finishSpy{note: "check your workflow"}
	chat = h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", BeforeFinish: spy.check,
		PrepareStep: func(ctx context.Context, _ string, _ agentenkit.AgentRunState, msgs []provider.Message) ([]provider.Message, error) {
			if !sent {
				sent = true
				h.steer(t, chat, agentenkit.SteerInput{ThreadID: threadID, Prompt: "and one more thing"})
			}
			return msgs, nil
		},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	threadID = ran.ThreadID
	h.handleNext(t)
	h.drain(t)

	mustEqual(t, model.Calls(), 3, "model calls")
	mustEqual(t, spy.calls.Load(), int32(1), "one check")
	mustEqual(t, spy.seen[0].Text, "second answer", "the check saw the answer to the message")
	mustStrings(t, h.roles(ran.ThreadID), []string{"user", "assistant", "user", "assistant", "user", "assistant"}, "stored roles")
	mustEqual(t, len(hostNotes(h, ran.ThreadID)), 1, "host notes")
}

// The hook runs on a context a stop cancels: a hook that waits ends with the
// stop, and the run ends cancelled.
func TestFinishCheck_AStopReachesTheHook(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "done"}, step{text: "never"}))
	entered := make(chan struct{})
	var sawStop atomic.Bool
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat",
		BeforeFinish: func(ctx context.Context, _ agentenkit.FinishCheckInfo) (string, error) {
			close(entered)
			select {
			case <-ctx.Done():
				sawStop.Store(true)
				return "", ctx.Err()
			case <-time.After(5 * time.Second):
				return "too late", nil
			}
		},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	job, _ := h.queue.Shift()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = h.rt.Worker.HandleJob(h.ctx, job)
	}()
	<-entered
	if _, err := chat.Stop(h.ctx, ran.ThreadID, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the run did not end with the stop")
	}
	mustEqual(t, sawStop.Load(), true, "the hook saw the stop")
	mustEqual(t, h.model.Calls(), 1, "model calls")
	mustEqual(t, len(hostNotes(h, ran.ThreadID)), 0, "host notes")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCancelled, "state")
}
