package agentenkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zendev-sh/goai/provider"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// Run steering: a user sends a message to a run that is already working.
// The same cases run in the TS package.

// textOf is a prompt message's text parts, joined.
func textOf(m provider.Message) string {
	var b strings.Builder
	for _, p := range m.Content {
		if p.Type == provider.PartText {
			b.WriteString(p.Text)
		}
	}
	return b.String()
}

// promptRoles lists the roles of the messages the model got on call i.
func (h *harness) promptRoles(i int) []string {
	var out []string
	for _, m := range h.model.Params()[i].Messages {
		out = append(out, string(m.Role))
	}
	return out
}

// lastPrompt is the last message the model got on call i.
func (h *harness) lastPrompt(i int) provider.Message {
	msgs := h.model.Params()[i].Messages
	return msgs[len(msgs)-1]
}

// runIDs lists the distinct run ids the thread's STATE_CHANGE events name.
func (h *harness) runIDs(threadID string) []string {
	seen := map[string]bool{}
	var out []string
	for _, e := range h.events(threadID, "STATE_CHANGE") {
		id, _ := payload(e)["runId"].(string)
		if id != "" && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// eventTypes lists the types of the thread's events among want, in order.
func (h *harness) eventTypes(threadID string, want ...string) []string {
	keep := map[string]bool{}
	for _, w := range want {
		keep[w] = true
	}
	var out []string
	for _, e := range h.events(threadID, "") {
		if keep[e.Type] {
			out = append(out, e.Type)
		}
	}
	return out
}

func (h *harness) steer(t *testing.T, handle *agentenkit.AgentHandle, in agentenkit.SteerInput) agentenkit.SteerResult {
	t.Helper()
	res, err := handle.Steer(h.ctx, in)
	if err != nil {
		t.Fatalf("steer: %v", err)
	}
	if !res.Accepted {
		t.Fatalf("steer refused: %s (%s)", res.Error, res.Reason)
	}
	return res
}

// shiftKind takes the oldest job of a kind off the queue, leaving the rest.
func (h *harness) shiftKind(t *testing.T, kind agentenkit.JobKind) agentenkit.RunJob {
	t.Helper()
	var found *agentenkit.RunJob
	var rest []agentenkit.RunJob
	for {
		job, ok := h.queue.Shift()
		if !ok {
			break
		}
		if found == nil && job.Kind == kind {
			j := job
			found = &j
			continue
		}
		rest = append(rest, job)
	}
	for _, job := range rest {
		_ = h.queue.Enqueue(h.ctx, job, nil)
	}
	if found == nil {
		t.Fatalf("no %q job queued", kind)
	}
	return *found
}

// dropKind takes every job of a kind off the queue and returns them.
func (h *harness) dropKind(kind agentenkit.JobKind) []agentenkit.RunJob {
	var dropped, rest []agentenkit.RunJob
	for {
		job, ok := h.queue.Shift()
		if !ok {
			break
		}
		if job.Kind == kind {
			dropped = append(dropped, job)
		} else {
			rest = append(rest, job)
		}
	}
	for _, job := range rest {
		_ = h.queue.Enqueue(h.ctx, job, nil)
	}
	return dropped
}

func (h *harness) handle(t *testing.T, job agentenkit.RunJob) {
	t.Helper()
	if _, err := h.rt.Worker.HandleJob(h.ctx, job); err != nil {
		t.Fatalf("handleJob: %v", err)
	}
}

func lookupTool(fn func(ctx context.Context)) agentenkit.Tool {
	return tool("lookup", func(ctx context.Context, _ map[string]any) (string, error) {
		if fn != nil {
			fn(ctx)
		}
		return "found A", nil
	})
}

// Phase 1: queue mode.

func TestSteer_AMessageSentWhileAStepRunsIsTakenAtTheNextStepBoundary(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "lookup", `{}`}}}, step{text: "done"})
	h := makeRuntime(t, model)
	var chat *agentenkit.AgentHandle
	var threadID string
	var steered agentenkit.SteerResult
	var steerErr error
	chat = h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{lookupTool(func(ctx context.Context) {
			steered, steerErr = chat.Steer(ctx, agentenkit.SteerInput{ThreadID: threadID, Prompt: "also check B"})
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "check A"})
	threadID = ran.ThreadID
	h.handleNext(t)
	h.drain(t)

	if steerErr != nil || !steered.Accepted {
		t.Fatalf("steer: %v %+v", steerErr, steered)
	}
	mustEqual(t, steered.RunID, ran.RunID, "the message went to the running run")
	mustEqual(t, steered.Mode, agentenkit.SteerModeQueue, "queue is the default mode")
	mustEqual(t, model.Calls(), 2, "two calls")
	mustStrings(t, h.promptRoles(1), []string{"user", "assistant", "tool", "user"}, "the message comes after the step's tool results")
	mustEqual(t, textOf(h.lastPrompt(1)), "also check B", "the next call sees it")
	mustStrings(t, h.eventTypes(ran.ThreadID, "MESSAGE_QUEUED", "MESSAGE_STEERED"), []string{"MESSAGE_QUEUED", "MESSAGE_STEERED"}, "queued, then taken")
	took := payload(h.events(ran.ThreadID, "MESSAGE_STEERED")[0])
	mustEqual(t, took["runId"], ran.RunID, "taken by the same run")
	mustEqual(t, took["messageId"], steered.MessageID, "the same message")
	rows := h.storage.MessageRows(ran.ThreadID)
	mustEqual(t, took["historyMessageId"], rows[3].ID, "it names the stored turn")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
	mustStrings(t, h.runIDs(ran.ThreadID), []string{ran.RunID}, "one run")
}

func TestSteer_AMessageTakenAfterAFinalAnswerKeepsTheRunGoing(t *testing.T) {
	model := scripted(step{text: "first answer"}, step{text: "second answer"})
	h := makeRuntime(t, model)
	var chat *agentenkit.AgentHandle
	var threadID string
	sent := false
	chat = h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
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

	mustEqual(t, model.Calls(), 2, "the model is called again in the same run")
	mustStrings(t, h.roles(ran.ThreadID), []string{"user", "assistant", "user", "assistant"}, "roles")
	mustEqual(t, textOf(h.lastPrompt(1)), "and one more thing", "the second call answers the message")
	mustEqual(t, h.lastTerminal(ran.ThreadID)["stopReason"], "completed", "completed")
	mustStrings(t, h.runIDs(ran.ThreadID), []string{ran.RunID}, "one run")
}

func TestSteer_AMessageSentWhileTheRunIsQueuedGoesWithTheFirstStep(t *testing.T) {
	model := scripted(step{text: "both answered"})
	h := makeRuntime(t, model)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second"})
	h.drain(t)

	mustEqual(t, model.Calls(), 1, "one call answers both")
	mustStrings(t, h.promptRoles(0), []string{"user", "user"}, "both turns go with the first step")
	mustEqual(t, textOf(h.lastPrompt(0)), "second", "the steer message is last")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
	mustEqual(t, h.kvGet(agentenkit.InboxKey(ran.ThreadID)), "", "the hint is gone once taken")
}

func TestSteer_AResendWithTheSameClientMessageIDIsANoOp(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	one := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second", ClientMessageID: "client-1"})
	jobs := h.queue.Len()
	two := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second", ClientMessageID: "client-1"})
	mustEqual(t, two.MessageID, one.MessageID, "the resend names the first message")
	mustEqual(t, len(h.events(ran.ThreadID, "MESSAGE_QUEUED")), 1, "one MESSAGE_QUEUED")
	mustEqual(t, h.queue.Len(), jobs, "no second poke")
	h.drain(t)
	appended := h.events(ran.ThreadID, "MESSAGE_APPENDED")
	mustEqual(t, payload(appended[len(appended)-1])["clientMessageId"], "client-1", "the client's id rides the appended turn")
}

func TestSteer_AnIdleThreadIsRefusedAndRunCanSteerWithIfActive(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	h.drain(t)

	res, err := chat.Steer(h.ctx, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "late"})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, res.Accepted, false, "an idle thread has no run to steer")
	mustEqual(t, res.Reason, agentenkit.RefusedNoActiveRun, "reason")

	bad, _ := chat.Steer(h.ctx, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "x", Mode: "later"})
	mustEqual(t, bad.Reason, agentenkit.RefusedBadInput, "a bad mode")
	empty, _ := chat.Steer(h.ctx, agentenkit.SteerInput{ThreadID: ran.ThreadID})
	mustEqual(t, empty.Reason, agentenkit.RefusedBadInput, "no text and no image")

	again := h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "second"})
	plain, _ := chat.Run(h.ctx, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "third"})
	mustEqual(t, plain.Reason, agentenkit.RefusedActiveRun, "without IfActive an active thread still refuses")
	edit, _ := chat.Run(h.ctx, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "third", IfActive: "queue", EditMessageID: "m1"})
	mustEqual(t, edit.Reason, agentenkit.RefusedActiveRun, "an edit cannot be steered")
	wrong, _ := chat.Run(h.ctx, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "third", IfActive: "soon"})
	mustEqual(t, wrong.Reason, agentenkit.RefusedBadInput, "a bad IfActive")

	steered, err := chat.Run(h.ctx, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "third", IfActive: agentenkit.SteerModeQueue})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, steered.Accepted, true, "steered")
	mustEqual(t, steered.Steered, true, "says it steered")
	mustEqual(t, steered.RunID, again.RunID, "to the active run")
	if steered.MessageID == "" {
		t.Fatal("the steer message's id is set")
	}
	mustEqual(t, steered.State, agentenkit.StateQueued, "the thread's state")
}

func TestSteer_TheInboxCapRefusesWithInboxFull(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}), func(c *agentenkit.AgentConfig) { c.SteerInboxMax = 2 })
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "a"})
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "b"})
	res, err := chat.Steer(h.ctx, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "c"})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, res.Accepted, false, "refused")
	mustEqual(t, res.Reason, agentenkit.RefusedInboxFull, "reason")
	mustEqual(t, len(h.events(ran.ThreadID, "MESSAGE_QUEUED")), 2, "nothing queued")
}

func TestSteer_CancelBeforeTheTakeUnqueuesAndAfterTheTakeIsRefused(t *testing.T) {
	model := scripted(step{text: "ok"})
	h := makeRuntime(t, model)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	a := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "never mind this"})
	b := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "keep this"})

	res, err := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: a.MessageID})
	if err != nil || !res.Accepted {
		t.Fatalf("cancel: %v %+v", err, res)
	}
	unqueued := h.events(ran.ThreadID, "MESSAGE_UNQUEUED")
	mustEqual(t, len(unqueued), 1, "one unqueued")
	mustEqual(t, payload(unqueued[0])["reason"], "cancelled", "reason")
	mustEqual(t, payload(unqueued[0])["runId"], ran.RunID, "the run it was sent to")
	h.drain(t)

	for _, m := range model.Params()[0].Messages {
		if textOf(m) == "never mind this" {
			t.Fatal("a cancelled message never reaches the model")
		}
	}
	mustEqual(t, textOf(h.lastPrompt(0)), "keep this", "the other one does")
	twice, _ := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: a.MessageID})
	mustEqual(t, twice.Error, "This message was already cancelled", "a second cancel")
	late, _ := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: b.MessageID})
	mustEqual(t, late.Accepted, false, "too late")
	mustEqual(t, late.Error, "The run has already taken this message", "after the take")
	missing, _ := chat.CancelSteer(h.ctx, agentenkit.CancelSteerInput{ThreadID: ran.ThreadID, MessageID: "nope"})
	mustEqual(t, missing.Error, "Message not found", "unknown id")
}

func TestSteer_AMessageThatLandsAfterTheLastLookStillGetsAnswered(t *testing.T) {
	model := scripted(step{text: "first answer"}, step{text: "answer to the late one"})
	h := makeRuntime(t, model)
	var chat *agentenkit.AgentHandle
	var threadID string
	sent := false
	chat = h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		// The settle runs after the loop's last take, while the thread is
		// still RUNNING: a message sent here comes too late for the run.
		OnSettle: func(ctx context.Context, _ agentenkit.RunFinishInfo) error {
			if !sent {
				sent = true
				h.steer(t, chat, agentenkit.SteerInput{ThreadID: threadID, Prompt: "one more"})
			}
			return nil
		},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	threadID = ran.ThreadID
	h.drain(t)

	mustEqual(t, model.Calls(), 2, "the late message was answered")
	ids := h.runIDs(ran.ThreadID)
	mustEqual(t, len(ids), 2, "by a new run")
	mustEqual(t, textOf(h.lastPrompt(1)), "one more", "the new run's call sees it")
	took := payload(h.events(ran.ThreadID, "MESSAGE_STEERED")[0])
	mustEqual(t, took["runId"], ids[1], "the new run took it")
	mustStrings(t, h.roles(ran.ThreadID), []string{"user", "assistant", "user", "assistant"}, "no empty turn for the new run")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
}

func TestSteer_StopUnqueuesWaitingMessages(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	sent := h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second"})
	if res, err := chat.Stop(h.ctx, ran.ThreadID, nil); err != nil || !res.Accepted {
		t.Fatalf("stop: %v %+v", err, res)
	}
	unqueued := h.events(ran.ThreadID, "MESSAGE_UNQUEUED")
	mustEqual(t, len(unqueued), 1, "unqueued")
	mustEqual(t, payload(unqueued[0])["reason"], "stopped", "reason")
	mustEqual(t, payload(unqueued[0])["messageId"], sent.MessageID, "the message")
	h.drain(t)
	mustEqual(t, h.model.Calls(), 0, "the stopped run never ran")
	inbox, _ := agentenkit.LoadInbox(h.ctx, h.rt.Ports(nil), ran.ThreadID)
	mustEqual(t, len(inbox), 0, "nothing waits")
}

func TestSteer_ABillingRefusalAtTheSteerStage(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}), func(c *agentenkit.AgentConfig) {
		c.BillingPreCheck = func(_ context.Context, check agentenkit.BillingCheck) error {
			if check.Stage == agentenkit.BillingAtSteer {
				if check.RunID == "" {
					return errors.New("the steer check names no run")
				}
				return errors.New("out of credits")
			}
			return nil
		}
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "first"})
	res, err := chat.Steer(h.ctx, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "second"})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, res.Accepted, false, "refused")
	mustEqual(t, res.Reason, agentenkit.RefusedBilling, "reason")
	mustEqual(t, res.Error, "out of credits", "the check's error")
	mustEqual(t, len(h.events(ran.ThreadID, "MESSAGE_QUEUED")), 0, "nothing queued")
	refused := h.events(ran.ThreadID, "RUN_REFUSED")
	mustEqual(t, len(refused), 1, "the refusal is published")
	mustEqual(t, payload(refused[0])["reason"], "billing", "as billing")
}

// Phase 2: interrupt mode.

func TestSteer_AnInterruptCutsTheCallInFlightAndTheRunGoesOn(t *testing.T) {
	model := scripted(step{text: "half an answ", hang: 10 * time.Second}, step{text: "about the new thing"})
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.StreamFlush = 0 })
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "tell me everything"})
	job, _ := h.queue.Shift()
	done := make(chan error, 1)
	go func() {
		_, err := h.rt.Worker.HandleJob(h.ctx, job)
		done <- err
	}()
	waitFor(t, func() bool { return model.Calls() == 1 })
	time.Sleep(30 * time.Millisecond) // the partial text is out
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "stop, look at this instead", Mode: agentenkit.SteerModeInterrupt})
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call in flight was never cut")
	}
	h.drain(t)

	mustEqual(t, model.Calls(), 2, "the run went on")
	mustStrings(t, h.promptRoles(1), []string{"user", "user"}, "nothing of the cut step was saved")
	mustEqual(t, textOf(h.lastPrompt(1)), "stop, look at this instead", "the next call sees the message")
	mustStrings(t, h.roles(ran.ThreadID), []string{"user", "user", "assistant"}, "stored turns")
	// The cut goes on the run stream, after the text it cuts, so a client
	// drops all of that text. Not on the bus: there it could land first.
	mustEqual(t, len(h.events(ran.ThreadID, "STEP_INTERRUPTED")), 0, "not on the bus")
	mustEqual(t, h.cuts(t, ran.RunID), 1, "STEP_INTERRUPTED is on the stream")
	items := streamItems(t, h.streams, ports.StreamIDOf(ran.RunID, 1))
	types := itemTypes(items)
	cut := slices.Index(types, ports.EventStepInterrupted)
	mustEqual(t, cut > slices.Index(types, ports.EventTextMessageEnd), true, "after the cut text ends")
	mustEqual(t, slices.Index(types, ports.EventTextMessageEnd) > slices.Index(types, ports.EventTextMessageContent), true, "the cut text came first")
	mustEqual(t, items[cut].Event.(*ports.StepInterruptedEvent).Step, 1, "for step 1")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
	mustStrings(t, h.runIDs(ran.ThreadID), []string{ran.RunID}, "one run")
	mustEqual(t, h.kvGet(agentenkit.InterruptKey(ran.ThreadID)), "", "the interrupt is cleared")
}

func approvalAgent(h *harness, name string, ran *[]string) *agentenkit.AgentHandle {
	return h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: name, Model: "gpt-4o",
		Tools: []agentenkit.Tool{agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) {
			*ran = append(*ran, "deploy")
			return `{"deployed":true}`, nil
		}))},
	})
}

func TestSteer_AnInterruptWhileParkedOnAnApprovalDeniesIt(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "deploy", `{}`}}}, step{text: "ok, not deploying"})
	h := makeRuntime(t, model)
	var ran []string
	chat := approvalAgent(h, "chat", &ran)
	started := h.run(t, chat, agentenkit.RunInput{Prompt: "deploy"})
	h.handleNext(t)
	mustEqual(t, h.thread(t, started.ThreadID).State, agentenkit.StateWaitingForInput, "parked")
	h.dropKind(agentenkit.JobExpiry)

	h.steer(t, chat, agentenkit.SteerInput{ThreadID: started.ThreadID, Prompt: "wait, don't", Mode: agentenkit.SteerModeInterrupt})
	h.drain(t)

	mustEqual(t, len(ran), 0, "the tool never ran")
	mustEqual(t, h.thread(t, started.ThreadID).State, agentenkit.StateCompleted, "the run went on and completed")
	mustStrings(t, h.promptRoles(1), []string{"user", "assistant", "tool", "user"}, "the closed call, then the message")
	mustEqual(t, textOf(h.lastPrompt(1)), "wait, don't", "the message")
	toolMsg := h.model.Params()[1].Messages[2]
	mustEqual(t, toolMsg.Content[0].ToolOutput, `{"denied":true,"reason":"the user sent a new message"}`, "an approval is closed as denied")
	expired := h.events(started.ThreadID, "INPUT_EXPIRED")
	mustEqual(t, len(expired), 1, "INPUT_EXPIRED")
	mustEqual(t, payload(expired[0])["reason"], "steered", "reason")
	mustStrings(t, h.runIDs(started.ThreadID), []string{started.RunID}, "one run")

	late, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: started.ThreadID, ToolCallID: "c1", Approved: true})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, late.Delivered, false, "a late answer")
	mustEqual(t, late.Error, "No matching pending input request", "finds nothing open")
}

func TestSteer_QueueModeWhileParkedOnAnApprovalWaitsForTheAnswer(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "deploy", `{}`}}}, step{text: "deployed, and about your question"})
	h := makeRuntime(t, model)
	var ran []string
	chat := approvalAgent(h, "chat", &ran)
	started := h.run(t, chat, agentenkit.RunInput{Prompt: "deploy"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)

	h.steer(t, chat, agentenkit.SteerInput{ThreadID: started.ThreadID, Prompt: "also, a question"})
	h.drain(t)
	mustEqual(t, h.thread(t, started.ThreadID).State, agentenkit.StateWaitingForInput, "still parked")
	mustEqual(t, model.Calls(), 1, "no call while parked")

	res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: started.ThreadID, ToolCallID: "c1", Approved: true})
	if err != nil || !res.Delivered {
		t.Fatalf("respond: %v %+v", err, res)
	}
	h.drain(t)
	mustEqual(t, len(ran), 1, "the tool ran on the answer")
	mustStrings(t, h.promptRoles(1), []string{"user", "assistant", "tool", "user"}, "the message comes after the tool result")
	mustEqual(t, textOf(h.lastPrompt(1)), "also, a question", "the message")
	mustEqual(t, h.thread(t, started.ThreadID).State, agentenkit.StateCompleted, "completed")
}

// Phase 2b: detached parks.

// renderAgent's render tool starts a job and parks on it, detachable. On the
// resume it returns the url the job's owner sent back.
func renderAgent(h *harness, ttl time.Duration, started, resumed *[]string, prepare agentenkit.PrepareStepFunc) *agentenkit.AgentHandle {
	var mu sync.Mutex // one step's calls run at once
	return h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o", PrepareStep: prepare,
		Tools: []agentenkit.Tool{
			tool("render", func(ctx context.Context, args map[string]any) (string, error) {
				mu.Lock()
				defer mu.Unlock()
				if a := agentenkit.ApprovalFromContext(ctx); a != nil {
					var p struct {
						URL string `json:"url"`
					}
					_ = json.Unmarshal(a.Payload, &p)
					*resumed = append(*resumed, p.URL)
					return fmt.Sprintf(`{"url":%q}`, p.URL), nil
				}
				*started = append(*started, fmt.Sprint(args["scene"]))
				return "", agentenkit.ParkForInput(agentenkit.ParkRequest{Reason: "job", TTL: ttl, Detachable: true})
			}),
			agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) {
				return "deployed", nil
			})),
		},
	})
}

func TestSteer_DetachableJobParksLetTheUserKeepTalking(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "render", `{"scene":"a"}`}, {"c2", "render", `{"scene":"b"}`}, {"c3", "render", `{"scene":"c"}`}}},
		step{text: "three renders are running; the weather is fine"},
		step{text: "render a is done"},
		step{text: "you are welcome; b and c are done too"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var started, resumed []string
	var threadID string
	answered := false
	chat := renderAgent(h, 0, &started, &resumed, func(ctx context.Context, _ string, _ agentenkit.AgentRunState, msgs []provider.Message) ([]provider.Message, error) {
		// The first job finishes while the run answers the user.
		if len(msgs) > 0 && textOf(msgs[len(msgs)-1]) == "what's the weather?" && !answered {
			answered = true
			res, err := h.rt.HITL.Respond(ctx, agentenkit.RespondInput{ThreadID: threadID, ToolCallID: "c1", Approved: true, Payload: map[string]any{"url": "https://cdn/a"}})
			if err != nil || !res.Delivered {
				t.Errorf("respond c1: %v %+v", err, res)
			}
		}
		return msgs, nil
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a, b and c"})
	threadID = ran.ThreadID
	h.handleNext(t)
	mustEqual(t, h.thread(t, threadID).State, agentenkit.StateWaitingForInput, "parked on three jobs")
	mustEqual(t, len(h.dropKind(agentenkit.JobExpiry)), 3, "three expiry rows")

	h.steer(t, chat, agentenkit.SteerInput{ThreadID: threadID, Prompt: "what's the weather?"})
	h.drain(t)

	mustEqual(t, len(h.events(threadID, "PARK_DETACHED")), 3, "PARK_DETACHED x3")
	second := h.model.Params()[1].Messages
	mustStrings(t, h.promptRoles(1), []string{"user", "assistant", "tool", "tool", "tool", "user"}, "three placeholders, then the message")
	mustEqual(t, second[2].Content[0].ToolOutput, `{"status":"running","note":"This job is still running. Its result will arrive later as a message. Do not start it again."}`, "the default placeholder")
	mustEqual(t, textOf(h.lastPrompt(2)), `[Background job c1 (render) finished] {"url":"https://cdn/a"}`, "c1's result reaches the model at a step boundary")
	mustEqual(t, h.thread(t, threadID).State, agentenkit.StateCompleted, "the run completed")
	mustStrings(t, h.runIDs(threadID), []string{ran.RunID}, "one run so far")
	mustEqual(t, len(h.events(threadID, "PARK_RESULT_QUEUED")), 1, "one result queued")

	// The other two finish after the run ended: they wait for the next run.
	for i, id := range []string{"c2", "c3"} {
		res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: threadID, ToolCallID: id, Approved: true, Payload: map[string]any{"url": "https://cdn/" + []string{"b", "c"}[i]}})
		if err != nil || !res.Delivered {
			t.Fatalf("respond %s: %v %+v", id, err, res)
		}
	}
	h.drain(t)
	mustEqual(t, model.Calls(), 3, "a result after the run waits; it starts nothing by default")

	h.run(t, chat, agentenkit.RunInput{ThreadID: threadID, Prompt: "thanks"})
	h.drain(t)
	last := h.model.Params()[3].Messages
	n := len(last)
	mustEqual(t, textOf(last[n-3]), "thanks", "the user's message first")
	mustEqual(t, textOf(last[n-2]), `[Background job c2 (render) finished] {"url":"https://cdn/b"}`, "then c2's result")
	mustEqual(t, textOf(last[n-1]), `[Background job c3 (render) finished] {"url":"https://cdn/c"}`, "then c3's")
	sort.Strings(started)
	mustStrings(t, started, []string{"a", "b", "c"}, "each job started once")
	mustStrings(t, resumed, []string{"https://cdn/a", "https://cdn/b", "https://cdn/c"}, "each resumed once, with its payload")
	delivered := h.events(threadID, "PARK_RESULT_DELIVERED")
	mustEqual(t, len(delivered), 3, "PARK_RESULT_DELIVERED x3")
	mustEqual(t, payload(delivered[0])["status"], "finished", "status")
}

func TestSteer_ADetachedParkPastItsDeadlineTimesOut(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "render", `{"scene":"a"}`}}},
		step{text: "running; hello"},
		step{text: "the render timed out"},
	)
	h := makeRuntime(t, model)
	var started, resumed []string
	chat := renderAgent(h, 300*time.Millisecond, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	expiry := h.shiftKind(t, agentenkit.JobExpiry)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 1, "detached")

	time.Sleep(350 * time.Millisecond)
	h.handle(t, expiry)
	queued := h.events(ran.ThreadID, "PARK_RESULT_QUEUED")
	mustEqual(t, len(queued), 1, "the timeout is queued")
	mustEqual(t, payload(queued[0])["status"], "timed_out", "status")

	h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "any news?"})
	h.drain(t)
	mustEqual(t, textOf(h.lastPrompt(2)), `[Background job c1 (render) timed out] {"timedOut":true}`, "a timed out notice")
	mustEqual(t, len(resumed), 0, "the job is never resumed")
	late, _ := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true})
	mustEqual(t, late.Delivered, false, "a late answer is refused")
}

func TestSteer_ADetachedResultAfterTheRunEndedCanStartARunWithWake(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "render", `{"scene":"a"}`}}},
		step{text: "running; hello"},
		step{text: "your render is ready"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) {
		c.HITLTTL = time.Hour
		c.DetachedResults = agentenkit.DetachedResultsWake
	})
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "the run ended")

	res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true, Payload: map[string]any{"url": "u"}})
	if err != nil || !res.Delivered {
		t.Fatalf("respond: %v %+v", err, res)
	}
	h.drain(t)
	mustEqual(t, model.Calls(), 3, "the result started a run by itself")
	mustEqual(t, len(h.runIDs(ran.ThreadID)), 2, "a new run")
	mustEqual(t, textOf(h.lastPrompt(2)), `[Background job c1 (render) finished] {"url":"u"}`, "it sees the result")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
}

func TestSteer_ASecondAnswerForADetachedParkIsRefused(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}}}, step{text: "running"})
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render a"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)

	first, _ := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true})
	mustEqual(t, first.Delivered, true, "the first answer lands")
	second, _ := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: false})
	mustEqual(t, second.Delivered, false, "a second answer is refused")
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_RESULT_QUEUED")), 1, "one result queued")
}

func TestSteer_AnApprovalParkBesideAJobParkNeverDetachesInQueueMode(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{"scene":"a"}`}, {"c2", "deploy", `{}`}}}, step{text: "ok"})
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var started, resumed []string
	chat := renderAgent(h, 0, &started, &resumed, nil)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render and deploy"})
	h.handleNext(t)
	h.dropKind(agentenkit.JobExpiry)
	h.steer(t, chat, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "hello"})
	h.drain(t)

	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "still parked")
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 0, "nothing detached")
	mustEqual(t, model.Calls(), 1, "no call")
	inbox, _ := agentenkit.LoadInbox(h.ctx, h.rt.Ports(nil), ran.ThreadID)
	mustEqual(t, len(inbox), 1, "the message waits")
}

// parity/park-result-notices.json: the text the model sees for a park
// result, the same in both runtimes.
func TestParity_ParkResultNoticesReadTheSame(t *testing.T) {
	raw, err := os.ReadFile("../parity/park-result-notices.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name string          `json:"name"`
		Part json.RawMessage `json:"part"`
		Text string          `json:"text"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	mustEqual(t, len(cases) >= 3, true, "a case per status")
	for _, c := range cases {
		content := json.RawMessage("[" + string(c.Part) + "]")
		m := agentenkit.MessageFromDTO(agentenkit.MessageDTO{Role: agentenkit.RoleUser, Content: content})
		if len(m.Content) != 1 {
			t.Fatalf("%s: one text part, got %d", c.Name, len(m.Content))
		}
		mustEqual(t, m.Content[0].Text, c.Text, c.Name)
	}
}

func TestConfig_SteeringDefaultsAndChecks(t *testing.T) {
	config, err := agentenkit.ResolveConfig(&agentenkit.AgentConfig{MaxSteps: 50})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, config.SteerInboxMax, 20, "default inbox cap")
	mustEqual(t, config.DetachedResults, agentenkit.DetachedResultsWait, "default detached results")
	if _, err := agentenkit.ResolveConfig(&agentenkit.AgentConfig{DetachedResults: "later"}); err == nil {
		t.Fatal("a bad DetachedResults is refused")
	}
	if _, err := agentenkit.ResolveConfig(&agentenkit.AgentConfig{SteerInboxMax: -1}); err == nil {
		t.Fatal("a negative SteerInboxMax is refused")
	}
}
