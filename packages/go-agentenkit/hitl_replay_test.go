package agentenkit_test

import (
	"context"
	"testing"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
)

// openParksIn replays a snapshot's activeEvents the way a client does: a
// park opens on INPUT_REQUIRED and closes on its answer, its expiry, or
// being let go of. It returns the parks still open, in order.
func openParksIn(t *testing.T, snap *agentenkit.ThreadSnapshot) []string {
	t.Helper()
	var open []string
	for _, e := range snap.ActiveEvents {
		id, _ := payload(e)["toolCallId"].(string)
		switch e.Type {
		case "INPUT_REQUIRED":
			open = append(open, id)
		case "HITL_RESPONSE", "INPUT_EXPIRED", "PARK_DETACHED":
			for i, o := range open {
				if o == id {
					open = append(open[:i], open[i+1:]...)
					break
				}
			}
		}
	}
	return open
}

func answer(t *testing.T, h *harness, threadID, toolCallID string, approved bool) {
	t.Helper()
	res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: threadID, ToolCallID: toolCallID, Approved: approved})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Delivered {
		t.Fatalf("answer to %s not delivered: %s", toolCallID, res.Error)
	}
}

func TestReload_AnsweredApprovalsDoNotComeBackAsWaiting(t *testing.T) {
	h := makeRuntime(t, scripted(
		step{calls: []call{{"c1", "danger", `{}`}}},
		step{calls: []call{{"c2", "danger", `{}`}}},
		step{calls: []call{{"c3", "danger", `{}`}}},
	))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{agentenkit.MarkRequiresConfirmation(tool("danger", func(context.Context, map[string]any) (string, error) { return "ran", nil }))},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	h.queue.Shift() // c1's expiry job
	answer(t, h, ran.ThreadID, "c1", true)
	h.handleNext(t)
	h.queue.Shift() // c2's expiry job
	answer(t, h, ran.ThreadID, "c2", false)

	// Answered, but the run has not taken the answer yet: no tool result
	// says so, only the saved answer.
	snap, err := h.rt.GetThreadSnapshot(h.ctx, ran.ThreadID, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, snap.Thread.State, agentenkit.StateWaitingForInput, "state before the resume")
	mustStrings(t, openParksIn(t, snap), nil, "nothing waits while the resume is queued")

	h.handleNext(t)
	snap, err = h.rt.GetThreadSnapshot(h.ctx, ran.ThreadID, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, snap.Thread.State, agentenkit.StateWaitingForInput, "state")
	mustStrings(t, openParksIn(t, snap), []string{"c3"}, "only the park that waits is open")

	// Each answer is a record entry of the run, with how it was answered.
	answers := map[string]any{}
	for _, e := range snap.ActiveEvents {
		if e.Type == "HITL_RESPONSE" {
			if e.Seq <= 0 {
				t.Fatalf("answer not saved: seq %d", e.Seq)
			}
			p := payload(e)
			answers[p["toolCallId"].(string)] = p["approved"]
		}
	}
	mustEqual(t, len(answers), 2, "answers in the snapshot")
	mustEqual(t, answers["c1"], true, "c1 approved")
	mustEqual(t, answers["c2"], false, "c2 denied")
}

func TestReload_AnsweredNestedApprovalsDoNotComeBackAsWaiting(t *testing.T) {
	// The child asks for d1, then, once d1 is approved, for d2.
	h := nestedParkSetup(t, step{calls: []call{{"d2", "wipe", `{"target":"staging"}`}}})
	ran := h.run(t, h.chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	h.queue.Shift() // d1's expiry job
	answer(t, h.harness, ran.ThreadID, "d1", true)
	h.handleNext(t)

	mustStrings(t, *h.executed, []string{"prod"}, "d1 ran in the child")
	snap, err := h.rt.GetThreadSnapshot(h.ctx, ran.ThreadID, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, snap.Thread.State, agentenkit.StateWaitingForInput, "state")
	mustStrings(t, openParksIn(t, snap), []string{"d2"}, "only the child's new park is open")
}
