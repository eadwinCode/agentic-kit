package agentenkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zendev-sh/goai/provider"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// Steering fixes that keep the Go and TS runtimes the same. The same cases
// run in the TS package.

// faultyStorage fails one write while armed: the first record entry of
// failEvent, or the first move to RUNNING when failRunning is set.
type faultyStorage struct {
	ports.Storage
	failEvent   string
	failRunning bool
	armed       *atomic.Bool
}

type faultyEvents struct {
	ports.EventStore
	s faultyStorage
}

type faultyThreads struct {
	ports.ThreadStore
	s faultyStorage
}

func (s faultyStorage) Events() ports.EventStore   { return faultyEvents{s.Storage.Events(), s} }
func (s faultyStorage) Threads() ports.ThreadStore { return faultyThreads{s.Storage.Threads(), s} }

func (e faultyEvents) Append(ctx context.Context, threadID string, ev ports.NewThreadEvent, sc ports.StorageContext) (ports.AgentEvent, error) {
	if ev.Type == e.s.failEvent && e.s.armed.CompareAndSwap(true, false) {
		return ports.AgentEvent{}, errors.New("storage down")
	}
	return e.EventStore.Append(ctx, threadID, ev, sc)
}

func (th faultyThreads) Transition(ctx context.Context, threadID string, tr ports.ThreadTransition, sc ports.StorageContext) (bool, error) {
	if th.s.failRunning && tr.To == ports.StateRunning && th.s.armed.CompareAndSwap(true, false) {
		return false, errors.New("storage down")
	}
	return th.ThreadStore.Transition(ctx, threadID, tr, sc)
}

// faultyRuntime is makeRuntime over faultyStorage. The fault is off until
// the test arms it.
func faultyRuntime(t *testing.T, model *scriptedModel, failEvent string, failRunning bool, tune ...func(*agentenkit.AgentConfig)) (*harness, *atomic.Bool) {
	armed := &atomic.Bool{}
	h := makeRuntimeOpts(t, model, func(o *agentenkit.RuntimeOptions) {
		o.Storage = faultyStorage{Storage: o.Storage, failEvent: failEvent, failRunning: failRunning, armed: armed}
	}, tune...)
	return h, armed
}

// Item 2: every take checks the lock first, the take after a saved step too.
func TestSteer_ARunThatLostItsLockTakesNothingAfterASavedStep(t *testing.T) {
	model := scripted(step{text: "first answer"})
	h := makeRuntime(t, model)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	fenceChecks, takes := 0, 0
	_, err := agentenkit.RunLoop(h.ctx, h.rt.Ports(nil), chat.Agent(), ran.ThreadID, agentenkit.LoopInput{
		RunID: ran.RunID, Kind: agentenkit.KindStreamText, Model: model, MaxSteps: 5,
		Messages: []provider.Message{{Role: provider.RoleUser, Content: []provider.Part{{Type: provider.PartText, Text: "hi"}}}},
		// The lock is held while the step is saved, and lost right after.
		Fenced: func() bool { fenceChecks++; return fenceChecks > 1 },
		TakeInbox: func(context.Context) ([]provider.Message, error) {
			takes++
			return nil, nil
		},
	}, &agentenkit.RunLedger{})
	if err == nil || err.Error() != "agentenkit: run lock lost" {
		t.Fatalf("want the lock lost error, got %v", err)
	}
	mustEqual(t, takes, 0, "no take once the lock is gone")
	mustStrings(t, h.roles(ran.ThreadID), []string{"user", "assistant"}, "the step was saved")
}

// Item 3: a run left WAITING with no open park, because a steer let go of
// every park and died before going on, goes on with the waiting message.
func TestSteer_AWaitingRunWithNoOpenParkGoesOnWithTheWaitingMessage(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "running; hello"})
	h, armed := faultyRuntime(t, model, "", true, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	wake := h.shiftKind(t, agentenkit.JobWake)
	in := agentenkit.ExecuteInput{ThreadID: wake.ThreadID, RunID: wake.RunID, Model: wake.Model, Kind: wake.Kind}

	armed.Store(true) // the park is let go of, then the run cannot go on
	if _, err := chat.Execute(h.ctx, in); err == nil {
		t.Fatal("the first try fails")
	}
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 1, "the park was let go of")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "still WAITING")
	open, _ := agentenkit.LoadOpenHitls(h.ctx, h.rt.Ports(nil), ran.ThreadID)
	mustEqual(t, len(open), 0, "with no open park")

	if _, err := chat.Execute(h.ctx, in); err != nil {
		t.Fatalf("the next try goes on: %v", err)
	}
	mustEqual(t, model.Calls(), 2, "the run went on")
	mustEqual(t, textOf(h.lastPrompt(1)), "hello", "with the message")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
}

// Item 7: a run with no run id has steering off. It takes nothing, and no
// look after it starts a run.
func TestSteer_ARunWithNoRunIDTakesNothingFromTheInbox(t *testing.T) {
	model := scripted(step{text: "ok"})
	h := makeRuntime(t, model)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second"})
	jobs := h.queue.Len()

	if _, err := chat.Execute(h.ctx, agentenkit.ExecuteInput{ThreadID: ran.ThreadID, Model: "gpt-4o"}); err != nil {
		t.Fatal(err)
	}
	mustEqual(t, model.Calls(), 1, "one call")
	mustStrings(t, h.promptRoles(0), []string{"user"}, "the waiting message is not taken")
	mustEqual(t, len(h.events(ran.ThreadID, "MESSAGE_STEERED")), 0, "no MESSAGE_STEERED")
	inbox, _ := agentenkit.LoadInbox(h.ctx, h.rt.Ports(nil), ran.ThreadID)
	mustEqual(t, len(inbox), 1, "the message still waits")
	mustEqual(t, h.queue.Len(), jobs, "no run started and no wake queued")
}

// Item 11: a detached result whose record entry cannot be written frees
// the answer, so a retry lands it.
func TestSteer_ADetachedResultThatCouldNotBeQueuedCanBeSentAgain(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "running"})
	h, armed := faultyRuntime(t, model, "PARK_RESULT_QUEUED", false, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 1, "detached")

	armed.Store(true)
	answer := agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true, Payload: map[string]any{"url": "u"}}
	if _, err := h.rt.HITL.Respond(h.ctx, answer); err == nil {
		t.Fatal("the first answer fails")
	}
	mustEqual(t, h.kvGet(agentenkit.HitlDetachedKey("c1")), "", "the answer is freed")
	again, err := h.rt.HITL.Respond(h.ctx, answer)
	if err != nil || !again.Delivered {
		t.Fatalf("a retry lands: %v %+v", err, again)
	}
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_RESULT_QUEUED")), 1, "queued once")
}

// Item 12: a cancel whose record entry cannot be written frees its claim,
// so a retry works.
func TestSteer_ACancelThatCouldNotBeRecordedCanBeTriedAgain(t *testing.T) {
	h, armed := faultyRuntime(t, scripted(step{text: "ok"}), "MESSAGE_UNQUEUED", false)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	sent := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "never mind"})

	armed.Store(true)
	cancel := agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: sent.MessageID}
	if _, err := chat.CancelSteer(h.ctx, cancel); err == nil {
		t.Fatal("the first cancel fails")
	}
	mustEqual(t, h.kvGet(agentenkit.InboxClaimKey(sent.MessageID)), "", "the claim is freed")
	res, err := chat.CancelSteer(h.ctx, cancel)
	if err != nil || !res.Accepted {
		t.Fatalf("a retry works: %v %+v", err, res)
	}
	mustEqual(t, len(h.events(ran.ThreadID, "MESSAGE_UNQUEUED")), 1, "unqueued once")
}

// Item 13: a claim left by a run that died for good does not hold the item.
func TestSteer_AClaimLeftByADeadRunFreesTheItem(t *testing.T) {
	t.Run("the current run takes it", func(t *testing.T) {
		model := scripted(step{text: "both answered"})
		h := makeRuntime(t, model)
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
		sent := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second"})
		_, _ = h.kv.Set(h.ctx, agentenkit.InboxClaimKey(sent.MessageID), "taken:an-old-run", agentenkit.SetOptions{})
		h.drain(t)
		mustEqual(t, textOf(h.lastPrompt(0)), "second", "the message is taken")
		mustEqual(t, h.kvGet(agentenkit.InboxClaimKey(sent.MessageID)), "taken:"+ran.RunID, "by the current run")
	})
	t.Run("a cancel takes it back", func(t *testing.T) {
		h := makeRuntime(t, scripted(step{text: "ok"}))
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
		dead := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "a"})
		live := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "b"})
		_, _ = h.kv.Set(h.ctx, agentenkit.InboxClaimKey(dead.MessageID), "taken:an-old-run", agentenkit.SetOptions{})
		_, _ = h.kv.Set(h.ctx, agentenkit.InboxClaimKey(live.MessageID), "taken:"+ran.RunID, agentenkit.SetOptions{})

		res, err := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: dead.MessageID})
		if err != nil || !res.Accepted {
			t.Fatalf("a dead run's claim is taken back: %v %+v", err, res)
		}
		held, _ := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: live.MessageID})
		mustEqual(t, held.Error, "The run has already taken this message", "the current run's claim holds")
	})
}

// Item 14: cancelling the last waiting interrupt clears the interrupt, so
// the run does not cut a call for nothing.
func TestSteer_CancellingTheLastInterruptClearsIt(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	a := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "a", Mode: agentenkit.SteerModeInterrupt})
	b := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "b", Mode: agentenkit.SteerModeInterrupt})
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "c"})
	key := agentenkit.InterruptKey(ran.ThreadID)

	if res, err := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: a.MessageID}); err != nil || !res.Accepted {
		t.Fatalf("cancel a: %v %+v", err, res)
	}
	if h.kvGet(key) == "" {
		t.Fatal("another interrupt still waits, so the interrupt stays")
	}
	if res, err := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: b.MessageID}); err != nil || !res.Accepted {
		t.Fatalf("cancel b: %v %+v", err, res)
	}
	mustEqual(t, h.kvGet(key), "", "a queue-mode message does not keep the interrupt")
}

// markerKv runs a hook around the write of a steer marker to an answer key:
// before runs just before it, after just after. Each runs once.
type markerKv struct {
	ports.Kv
	before, after *func()
}

func (k markerKv) Set(ctx context.Context, key, value string, opts ports.SetOptions) (bool, error) {
	marker := strings.Contains(value, `"steered"`)
	if marker && *k.before != nil {
		f := *k.before
		*k.before = nil
		f()
	}
	written, err := k.Kv.Set(ctx, key, value, opts)
	if marker && *k.after != nil {
		f := *k.after
		*k.after = nil
		f()
	}
	return written, err
}

// markerRuntime is makeRuntime with hooks around the steer marker's write.
func markerRuntime(t *testing.T, model *scriptedModel, before, after *func()) *harness {
	return makeRuntimeOpts(t, model, func(o *agentenkit.RuntimeOptions) {
		o.Kv = markerKv{Kv: o.Kv, before: before, after: after}
	}, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
}

// Section A: an answer that lands after the segment saw the park open, but
// before it claimed it, wins: the park settles as answered, not detached.
func TestSteer_AnAnswerThatLandsBeforeTheDetachClaimIsSettledNormally(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "rendered; hello"})
	var before, after func()
	h := markerRuntime(t, model, &before, &after)
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	var answered agentenkit.RespondResult
	var answerErr error
	before = func() {
		answered, answerErr = h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true, Payload: map[string]any{"url": "https://cdn/a"}})
	}
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)

	if answerErr != nil || !answered.Delivered {
		t.Fatalf("the answer lands: %v %+v", answerErr, answered)
	}
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 0, "not detached")
	mustStrings(t, resumed, []string{"https://cdn/a"}, "the tool ran on the answer")
	mustStrings(t, h.promptRoles(1), []string{"user", "assistant", "tool", "user"}, "the real result, then the message")
	mustEqual(t, h.model.Params()[1].Messages[2].Content[0].ToolOutput, `{"url":"https://cdn/a"}`, "the real result")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
}

// Section A: an answer that meets the detach marker is the detached job's
// result: it is queued, and the run takes it.
func TestSteer_AnAnswerThatMeetsTheDetachMarkerIsQueuedAsAResult(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "running; hello"}, step{text: "render a is done"})
	var before, after func()
	h := markerRuntime(t, model, &before, &after)
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	var answered agentenkit.RespondResult
	var answerErr error
	after = func() {
		answered, answerErr = h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true, Payload: map[string]any{"url": "https://cdn/a"}})
	}
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)

	if answerErr != nil || !answered.Delivered {
		t.Fatalf("the answer lands: %v %+v", answerErr, answered)
	}
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 1, "detached")
	queued := h.events(ran.ThreadID, "PARK_RESULT_QUEUED")
	mustEqual(t, len(queued), 1, "the answer is queued as the job's result")
	mustEqual(t, payload(queued[0])["status"], "finished", "status")
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_RESULT_DELIVERED")), 1, "and taken")
	mustStrings(t, resumed, []string{"https://cdn/a"}, "the tool ran once, on the answer")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
}

// Section A: an answer that meets the skip marker is refused: the run is
// closing that park.
func TestSteer_AnAnswerThatMeetsTheSkipMarkerIsRefused(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "deploy", `{}`}}}, step{text: "ok, not deploying"})
	var before, after func()
	h := markerRuntime(t, model, &before, &after)
	var ran []string
	chat := approvalAgent(h, "chat", &ran)
	started := h.run(t, chat, agentenkit.RunInput{Prompt: "deploy"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	var answered agentenkit.RespondResult
	var answerErr error
	after = func() {
		answered, answerErr = h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: started.ThreadID, ToolCallID: "c1", Approved: true})
	}
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: started.ThreadID, Prompt: "wait, don't", Mode: agentenkit.SteerModeInterrupt})
	h.drain(t)

	if answerErr != nil {
		t.Fatal(answerErr)
	}
	mustEqual(t, answered.Delivered, false, "refused")
	mustEqual(t, answered.Error, "No matching pending input request", "the park is being closed")
	mustEqual(t, len(ran), 0, "the tool never ran")
	mustEqual(t, h.thread(t, started.ThreadID).State, agentenkit.StateCompleted, "the run went on and completed")
}

// Section B: a wake that can change nothing opens no segment and runs no
// billing check.
func TestSteer_AWakeThatCanChangeNothingOpensNoSegment(t *testing.T) {
	pickups := 0
	h := makeRuntime(t, scripted(step{calls: []call{{"c1", "deploy", `{}`}}}), func(c *agentenkit.AgentConfig) {
		c.BillingPreCheck = func(_ context.Context, check agentenkit.BillingCheck) error {
			if check.Stage == agentenkit.BillingAtPickup {
				pickups++
			}
			return nil
		}
	})
	var ran []string
	chat := approvalAgent(h, "chat", &ran)
	started := h.run(t, chat, agentenkit.RunInput{Prompt: "deploy"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	pickupsBefore, segmentsBefore := pickups, len(h.events(started.ThreadID, "RUN_STARTED"))

	h.steer(t, chat, agentenkit.SteerInput{ThreadID: started.ThreadID, Prompt: "also, a question"})
	h.handle(t, h.shiftKind(t, agentenkit.JobWake))

	mustEqual(t, pickups, pickupsBefore, "no billing check")
	mustEqual(t, len(h.events(started.ThreadID, "RUN_STARTED")), segmentsBefore, "no segment")
	mustEqual(t, h.thread(t, started.ThreadID).State, agentenkit.StateWaitingForInput, "still parked")
	inbox, _ := agentenkit.LoadInbox(h.ctx, h.rt.Ports(nil), started.ThreadID)
	mustEqual(t, len(inbox), 1, "the message still waits")
}

// Round 3, item 1: a wake does not reset the retry budget of a run that is
// waiting out a retry.
func TestSteer_AWakeKeepsTheRetryCount(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	_, _ = h.kv.Set(h.ctx, agentenkit.AttemptsKey(ran.RunID), "1", agentenkit.SetOptions{})
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second"})
	h.handle(t, h.shiftKind(t, agentenkit.JobWake))
	mustEqual(t, h.kvGet(agentenkit.AttemptsKey(ran.RunID)), "1", "the attempts count is still there")
}

// Round 3, item 2: an interrupt never closes a subagent's park. The message
// waits for the answer, then the run takes it.
func TestSteer_AnInterruptLeavesASubagentsParkOpen(t *testing.T) {
	h := nestedParkSetup(t, step{text: "child: wiped, done"}, step{text: "parent: done, and stopping"})
	ran := h.run(t, h.chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	h.steer(t, h.chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "stop", Mode: agentenkit.SteerModeInterrupt})
	h.drain(t)

	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "still parked")
	mustEqual(t, len(h.events(ran.ThreadID, "INPUT_EXPIRED")), 0, "nothing closed")
	mustEqual(t, h.model.Calls(), 2, "no call")

	if res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "d1", Approved: true}); err != nil || !res.Delivered {
		t.Fatalf("respond: %v %+v", err, res)
	}
	h.drain(t)
	mustStrings(t, *h.executed, []string{"prod"}, "the approved tool ran")
	mustEqual(t, textOf(h.lastPrompt(3)), "stop", "the parent's next call sees the message")
	mustEqual(t, len(h.events(ran.ThreadID, "MESSAGE_STEERED")), 1, "taken")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
}

// Round 3, item 3: an interrupt that comes while a tool runs lets the tool
// finish. The step is saved, and the message is taken at the boundary.
func TestSteer_AnInterruptWhileAToolRunsLetsItFinish(t *testing.T) {
	for _, kind := range []string{"stream", "generate"} {
		t.Run(kind, func(t *testing.T) {
			model := scripted(step{calls: []call{{"c1", "lookup", `{}`}}}, step{text: "about the new thing"})
			h := makeRuntime(t, model)
			inTool, release := make(chan struct{}), make(chan struct{})
			runs := 0
			look := tool("lookup", func(ctx context.Context, _ map[string]any) (string, error) {
				runs++
				close(inTool)
				select {
				case <-release:
					return "found A", nil
				case <-ctx.Done():
					return "", ctx.Err() // the tool was cut
				}
			})
			var chat *agentenkit.AgentHandle
			if kind == "stream" {
				chat = h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o", Tools: []agentenkit.Tool{look}})
			} else {
				chat = h.rt.CreateGenerateTextAgent(agentenkit.GenerateTextAgentSpec{Name: "chat", Model: "gpt-4o", Tools: []agentenkit.Tool{look}})
			}
			ran := h.run(t, chat, agentenkit.RunInput{Prompt: "look"})
			job, _ := h.queue.Shift()
			done := make(chan error, 1)
			go func() {
				_, err := h.rt.Worker.HandleJob(h.ctx, job)
				done <- err
			}()
			<-inTool
			h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "look at this instead", Mode: agentenkit.SteerModeInterrupt})
			time.Sleep(60 * time.Millisecond) // several polls see the interrupt
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			h.drain(t)

			mustEqual(t, runs, 1, "the tool ran once")
			mustEqual(t, h.cuts(t, ran.RunID), 0, "nothing was cut")
			mustStrings(t, h.promptRoles(1), []string{"user", "assistant", "tool", "user"}, "the step was saved, then the message")
			mustEqual(t, h.model.Params()[1].Messages[2].Content[0].ToolOutput, "found A", "the tool's own result")
			mustEqual(t, textOf(h.lastPrompt(1)), "look at this instead", "the message")
			mustEqual(t, h.kvGet(agentenkit.InterruptKey(ran.ThreadID)), "", "the interrupt is cleared")
			mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
		})
	}
}

// Round 3, item 5: a detached park's timeout that could not be saved is
// tried again by a new expiry job.
func TestSteer_ADetachedTimeoutThatCouldNotBeSavedIsTriedAgain(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "running; hello"})
	h, armed := faultyRuntime(t, model, "PARK_RESULT_QUEUED", false)
	var started, resumed []string
	chat := renderAgent(h, 300*time.Millisecond, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	expiry := h.shiftKind(t, agentenkit.JobExpiry)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 1, "detached")

	time.Sleep(350 * time.Millisecond)
	armed.Store(true)
	h.handle(t, expiry)
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_RESULT_QUEUED")), 0, "the timeout was not saved")
	mustEqual(t, h.kvGet(agentenkit.HitlDetachedKey("c1")), "", "the detached key is freed")
	again := h.shiftKind(t, agentenkit.JobExpiry)
	mustEqual(t, again.RunID, ran.RunID, "a new expiry job for the run")

	h.handle(t, again)
	queued := h.events(ran.ThreadID, "PARK_RESULT_QUEUED")
	mustEqual(t, len(queued), 1, "the timeout is saved on the next try")
	mustEqual(t, payload(queued[0])["status"], "timed_out", "status")
}

// Round 3, item 6: a resend of a message that was taken back is a new
// message.
func TestSteer_AResendOfACancelledMessageIsSentAnew(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	one := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second", ClientMessageID: "client-1"})
	if res, err := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: one.MessageID}); err != nil || !res.Accepted {
		t.Fatalf("cancel: %v %+v", err, res)
	}
	two := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second", ClientMessageID: "client-1"})
	if two.MessageID == one.MessageID {
		t.Fatal("the resend is a new message")
	}
	mustEqual(t, len(h.events(ran.ThreadID, "MESSAGE_QUEUED")), 2, "queued again")
	h.drain(t)
	mustEqual(t, textOf(h.lastPrompt(0)), "second", "and taken")
}

// Round 4: a message an older run took is not taken back once a newer run
// is the current one. Its claim looks stale then, but the message is no
// longer waiting.
func TestSteer_AMessageAnOlderRunTookCannotBeCancelled(t *testing.T) {
	model := scripted(step{text: "one"}, step{text: "two"})
	h := makeRuntime(t, model)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	kept := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "keep me"})
	h.drain(t)
	mustEqual(t, textOf(h.lastPrompt(0)), "keep me", "the first run took it")

	again := h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "again"})
	mustEqual(t, again.RunID != ran.RunID, true, "a newer run is current")
	res, err := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: kept.MessageID})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, res.Accepted, false, "refused")
	mustEqual(t, res.Error, "The run has already taken this message", "as taken")
	mustEqual(t, len(h.events(ran.ThreadID, "MESSAGE_UNQUEUED")), 0, "nothing unqueued")
}

// Round 4: a detach whose PARK_DETACHED cannot be written leaves the park
// open with its marker, so the retry detaches it, and the job's result
// still lands.
func TestSteer_ADetachWhoseRecordFailsIsDoneAgain(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "running; hello"})
	h, armed := faultyRuntime(t, model, "PARK_DETACHED", false)
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	armed.Store(true)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)

	mustEqual(t, armed.Load(), false, "the write failed once")
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 1, "detached")
	mustEqual(t, countOf(h.roles(ran.ThreadID), "tool"), 1, "one placeholder")
	assertDetachedAnswerLands(t, h, ran.ThreadID)
}

// toolFailStorage fails the first save of a tool message while armed.
type toolFailStorage struct {
	ports.Storage
	armed *atomic.Bool
}

type toolFailMessages struct {
	ports.MessageStore
	armed *atomic.Bool
}

func (s toolFailStorage) Messages() ports.MessageStore {
	return toolFailMessages{s.Storage.Messages(), s.armed}
}

func (m toolFailMessages) Append(ctx context.Context, threadID string, msg ports.NewMessage, sc ports.StorageContext) (*ports.MessageDTO, error) {
	if msg.Role == ports.RoleTool && m.armed.CompareAndSwap(true, false) {
		return nil, errors.New("storage down")
	}
	return m.MessageStore.Append(ctx, threadID, msg, sc)
}

// Round 4: a detach whose placeholder cannot be saved is done again: the
// park was still open, and its marker still there.
func TestSteer_ADetachWhosePlaceholderFailsIsDoneAgain(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "running; hello"})
	armed := &atomic.Bool{}
	h := makeRuntimeOpts(t, model, func(o *agentenkit.RuntimeOptions) {
		o.Storage = toolFailStorage{Storage: o.Storage, armed: armed}
	})
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	armed.Store(true)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)

	mustEqual(t, armed.Load(), false, "the save failed once")
	mustEqual(t, countOf(h.roles(ran.ThreadID), "tool"), 1, "one placeholder")
	assertDetachedAnswerLands(t, h, ran.ThreadID)
}

// assertDetachedAnswerLands answers the detached park c1 and checks its
// result is queued.
func assertDetachedAnswerLands(t *testing.T, h *harness, threadID string) {
	t.Helper()
	res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: threadID, ToolCallID: "c1", Approved: true, Payload: map[string]any{"url": "https://cdn/a"}})
	if err != nil || !res.Delivered {
		t.Fatalf("the job's answer lands: %v %+v", err, res)
	}
	queued := h.events(threadID, "PARK_RESULT_QUEUED")
	mustEqual(t, len(queued), 1, "queued as the job's result")
	mustEqual(t, payload(queued[0])["status"], "finished", "status")
}

func countOf(list []string, s string) int {
	n := 0
	for _, x := range list {
		if x == s {
			n++
		}
	}
	return n
}

// lateKeyKv sets the interrupt key once, right after the first message
// claim of a take: the take has read the key by then, as with a steer whose
// key lands just after that read.
type lateKeyKv struct {
	ports.Kv
	thread *string
	done   *atomic.Bool
}

func (k lateKeyKv) Set(ctx context.Context, key, value string, opts ports.SetOptions) (bool, error) {
	ok, err := k.Kv.Set(ctx, key, value, opts)
	if err == nil && strings.HasPrefix(key, "agent:inbox-claim:") && strings.HasPrefix(value, "taken:") && k.done.CompareAndSwap(false, true) {
		_, _ = k.Kv.Set(ctx, agentenkit.InterruptKey(*k.thread), "late", ports.SetOptions{})
	}
	return ok, err
}

// Round 4: a key a steer sets just after the take read it is cleared when no
// interrupt message is left, so it does not cut the next call for nothing.
func TestSteer_AKeySetJustAfterTheTakeDoesNotCutTheNextCall(t *testing.T) {
	model := scripted(step{text: "ok", delay: 200 * time.Millisecond}, step{text: "cut for nothing, then again"})
	late := &atomic.Bool{}
	threadID := ""
	h := makeRuntimeOpts(t, model, func(o *agentenkit.RuntimeOptions) {
		o.Kv = lateKeyKv{Kv: o.Kv, thread: &threadID, done: late}
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	threadID = ran.ThreadID
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "b", Mode: agentenkit.SteerModeInterrupt})
	h.drain(t)

	mustEqual(t, late.Load(), true, "the late key was set")
	mustEqual(t, model.Calls(), 1, "the call was not cut")
	mustStrings(t, h.promptRoles(0), []string{"user", "user"}, "the message went in")
}

// Round 4: a detach marker on a park past its deadline, whose answer is
// already queued as the job's result, finishes the detach: the model gets
// the placeholder and then the result, not a timeout as well.
func TestSteer_AMarkerOnAnExpiredParkWithAQueuedAnswerFinishesTheDetach(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "ok"})
	h := makeRuntime(t, model)
	var started, resumed []string
	chat := renderAgent(h, 300*time.Millisecond, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	// A segment claimed the park to detach it and died; the job's answer
	// then met the marker and was queued as its result.
	_, _ = h.kv.Set(h.ctx, agentenkit.HitlKey("c1"), `{"steered":"detach"}`, agentenkit.SetOptions{})
	res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true, Payload: map[string]any{"url": "https://cdn/a"}})
	if err != nil || !res.Delivered {
		t.Fatalf("the answer is queued: %v %+v", err, res)
	}
	time.Sleep(350 * time.Millisecond) // past the deadline before any segment ran
	h.drain(t)

	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 1, "detached")
	tools := 0
	for _, m := range h.storage.MessageRows(ran.ThreadID) {
		if m.Role != agentenkit.RoleTool {
			continue
		}
		tools++
		b, _ := json.Marshal(m.Content)
		mustEqual(t, strings.Contains(string(b), "timeout"), false, "no timeout result")
	}
	mustEqual(t, tools, 1, "one tool result: the placeholder")
	delivered := h.events(ran.ThreadID, "PARK_RESULT_DELIVERED")
	mustEqual(t, len(delivered), 1, "the result is taken")
	mustEqual(t, payload(delivered[0])["status"], "finished", "as finished")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
}

// Round 4: a job result read by a run whose agent has no such tool goes in
// as the job answered it, not as "Unknown tool".
func TestSteer_AJobResultReadWithoutItsToolGoesInAsAnswered(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "running"}, step{text: "here it is"})
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	other := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "other", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "meanwhile"})
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "the first run ended")
	res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true, Payload: map[string]any{"url": "https://cdn/a"}})
	if err != nil || !res.Delivered {
		t.Fatalf("the answer is queued: %v %+v", err, res)
	}
	h.drain(t)
	h.run(t, other, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "is it done?"})
	h.drain(t)

	mustStrings(t, resumed, nil, "the tool did not run: this agent has none")
	found := false
	for _, m := range h.storage.MessageRows(ran.ThreadID) {
		b, _ := json.Marshal(m.Content)
		if strings.Contains(string(b), `"park-result"`) {
			found = true
			mustEqual(t, strings.Contains(string(b), "https://cdn/a"), true, "the job's answer goes in")
			mustEqual(t, strings.Contains(string(b), "Unknown tool"), false, "not an unknown tool error")
		}
	}
	mustEqual(t, found, true, "the result was delivered")
}

// Round 4: the snapshot carries a job a past run let go of, until a run
// takes its result, so a client that reloads still shows it.
func TestSteer_TheSnapshotCarriesAJobAPastRunLetGoOf(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "running"}, step{text: "here it is"})
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "meanwhile"})
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "the run ended")
	types := func() []string {
		snap, err := h.rt.GetThreadSnapshot(h.ctx, ran.ThreadID, nil)
		if err != nil {
			t.Fatal(err)
		}
		out := []string{}
		for _, e := range snap.ActiveEvents {
			out = append(out, e.Type)
		}
		return out
	}
	mustStrings(t, types(), []string{"PARK_DETACHED"}, "the job, after its run ended")

	res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true, Payload: map[string]any{"url": "https://cdn/a"}})
	if err != nil || !res.Delivered {
		t.Fatalf("the answer is queued: %v %+v", err, res)
	}
	h.drain(t)
	mustStrings(t, types(), []string{"PARK_DETACHED", "PARK_RESULT_QUEUED"}, "with its result waiting")

	h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "is it done?"})
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_RESULT_DELIVERED")), 1, "the result was taken")
	mustStrings(t, types(), []string{}, "gone once taken")
}
