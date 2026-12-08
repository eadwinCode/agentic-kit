package agentenkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// Approval modes: each call has a risk and a kind, and the thread's mode
// decides which calls wait for a person. The same cases run in the TS
// package (test/approval-modes.test.ts).

func TestApprovalModes_TheTable(t *testing.T) {
	low := agentenkit.CallRisk{Risk: agentenkit.RiskLow, Kind: agentenkit.KindRead}
	edit := agentenkit.CallRisk{Risk: agentenkit.RiskMedium, Kind: agentenkit.KindEdit}
	other := agentenkit.CallRisk{Risk: agentenkit.RiskMedium, Kind: agentenkit.KindOther}
	high := agentenkit.CallRisk{Risk: agentenkit.RiskHigh, Kind: agentenkit.KindEdit}
	unknown := agentenkit.CallRisk{Risk: "extreme", Kind: agentenkit.KindOther}
	cases := []struct {
		mode agentenkit.ApprovalMode
		want [5]bool // low, medium edit, medium other, high, unknown: true runs
	}{
		{agentenkit.ApprovalManual, [5]bool{true, false, false, false, false}},
		{agentenkit.ApprovalAcceptEdits, [5]bool{true, true, false, false, false}},
		{agentenkit.ApprovalAuto, [5]bool{true, true, true, false, false}},
	}
	for _, c := range cases {
		got := [5]bool{c.mode.Allows(low), c.mode.Allows(edit), c.mode.Allows(other), c.mode.Allows(high), c.mode.Allows(unknown)}
		if got != c.want {
			t.Fatalf("%s: got %v, want %v", c.mode, got, c.want)
		}
	}
}

// modesRuntime has three tools, one per risk that can wait: an edit, a
// medium call that is not an edit, and a delete (high).
func modesRuntime(t *testing.T, steps []step, tune ...func(*agentenkit.AgentConfig)) (*harness, *agentenkit.AgentHandle, *[]string) {
	ran := &[]string{}
	runs := func(name string) agentenkit.Tool {
		return tool(name, func(context.Context, map[string]any) (string, error) {
			*ran = append(*ran, name)
			return `{"ok":true}`, nil
		})
	}
	h := makeRuntime(t, scripted(steps...), tune...)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{
			agentenkit.MarkRisk(runs("edit_file"), agentenkit.RiskMedium, agentenkit.KindEdit),
			agentenkit.MarkRisk(runs("send_draft"), agentenkit.RiskMedium, agentenkit.KindOther),
			agentenkit.MarkRequiresConfirmation(runs("delete_file")), // no risk set: high
			runs("read_file"), // no risk set: low
		},
	})
	return h, chat, ran
}

func oneCallEach(names ...string) []step {
	var steps []step
	for i, n := range names {
		steps = append(steps, step{calls: []call{{"c" + string(rune('1'+i)), n, `{}`}}})
	}
	return append(steps, step{text: "done"})
}

func TestApprovalModes_ManualIsTheDefaultAndAsksForMedium(t *testing.T) {
	h, chat, ran := modesRuntime(t, oneCallEach("read_file", "edit_file"))
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	mustStrings(t, *ran, []string{"read_file"}, "the low call ran, the edit waits")
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateWaitingForInput, "state")
	req := payload(h.events(res.ThreadID, "INPUT_REQUIRED")[0])
	mustEqual(t, req["toolCallId"], "c2", "the edit waits")
	mustEqual(t, req["risk"], "medium", "its risk rides the park")
	mustEqual(t, req["kind"], "edit", "and its kind")
	mode, err := h.rt.HITL.Mode(h.ctx, res.ThreadID, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, mode, agentenkit.ApprovalManual, "the default mode")
}

func TestApprovalModes_AcceptEditsRunsEditsAndAsksForTheRest(t *testing.T) {
	h, chat, ran := modesRuntime(t, oneCallEach("edit_file", "send_draft"))
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go", ApprovalMode: agentenkit.ApprovalAcceptEdits})
	h.handleNext(t)
	mustStrings(t, *ran, []string{"edit_file"}, "the edit ran")
	req := payload(h.events(res.ThreadID, "INPUT_REQUIRED")[0])
	mustEqual(t, req["toolCallId"], "c2", "the medium call that is not an edit waits")
	auto := h.events(res.ThreadID, "TOOL_AUTO_APPROVED")
	mustEqual(t, len(auto), 1, "one call ran without a person")
	p := payload(auto[0])
	mustEqual(t, p["toolCallId"], "c1", "the edit")
	mustEqual(t, p["mode"], "accept_edits", "let by the mode")
	mustEqual(t, p["by"], "mode", "not by a policy")
	mustEqual(t, auto[0].RunID, res.RunID, "an entry of the run")
}

func TestApprovalModes_AutoRunsMediumButAHighCallStillWaits(t *testing.T) {
	h, chat, ran := modesRuntime(t, oneCallEach("edit_file", "send_draft", "delete_file"))
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go", ApprovalMode: agentenkit.ApprovalAuto})
	h.handleNext(t)
	mustStrings(t, *ran, []string{"edit_file", "send_draft"}, "both medium calls ran")
	req := payload(h.events(res.ThreadID, "INPUT_REQUIRED")[0])
	mustEqual(t, req["toolCallId"], "c3", "the delete waits")
	mustEqual(t, req["risk"], "high", "a confirmed tool with no risk is high")
	snap, err := h.rt.GetThreadSnapshot(h.ctx, res.ThreadID, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, snap.ApprovalMode, agentenkit.ApprovalAuto, "the snapshot carries the mode")
}

func TestApprovalModes_AModeSetDuringTheRunAppliesToTheNextCall(t *testing.T) {
	h, chat, ran := modesRuntime(t, oneCallEach("edit_file", "send_draft"))
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	h.queue.Shift() // c1's expiry job
	// The waiting edit is not approved by the new mode; its answer is.
	if err := h.rt.HITL.SetMode(h.ctx, agentenkit.SetApprovalModeInput{ThreadID: res.ThreadID, Mode: agentenkit.ApprovalAuto}); err != nil {
		t.Fatal(err)
	}
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateWaitingForInput, "a new mode approves nothing on its own")
	answer(t, h, res.ThreadID, "c1", true)
	h.handleNext(t)
	mustStrings(t, *ran, []string{"edit_file", "send_draft"}, "the next medium call ran under auto")
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateCompleted, "state")
	mustEqual(t, len(h.events(res.ThreadID, "APPROVAL_MODE_SET")), 1, "one mode entry")
	// Setting the same mode again writes nothing.
	if err := h.rt.HITL.SetMode(h.ctx, agentenkit.SetApprovalModeInput{ThreadID: res.ThreadID, Mode: agentenkit.ApprovalAuto}); err != nil {
		t.Fatal(err)
	}
	mustEqual(t, len(h.events(res.ThreadID, "APPROVAL_MODE_SET")), 1, "still one")
}

func TestApprovalModes_AnUnknownModeOrThreadIsRefused(t *testing.T) {
	h, chat, _ := modesRuntime(t, oneCallEach("read_file"))
	if err := h.rt.HITL.SetMode(h.ctx, agentenkit.SetApprovalModeInput{ThreadID: "nope", Mode: agentenkit.ApprovalAuto}); err == nil {
		t.Fatal("a mode for a thread that does not exist is refused")
	}
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	if err := h.rt.HITL.SetMode(h.ctx, agentenkit.SetApprovalModeInput{ThreadID: res.ThreadID, Mode: "yolo"}); err == nil {
		t.Fatal("an unknown mode is refused")
	}
	refused, err := chat.Run(h.ctx, agentenkit.RunInput{Prompt: "go", ApprovalMode: "yolo"})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, refused.Accepted, false, "a run with an unknown mode is refused")
	mustEqual(t, refused.ThreadID, "", "and a new chat gets no thread")
	mustEqual(t, refused.Reason, ports.RefusedBadInput, "bad input")
	if _, err := ports.ResolveConfig(&agentenkit.AgentConfig{ApprovalMode: "yolo"}); err == nil {
		t.Fatal("an unknown default mode is refused")
	}
}

func TestApprovalModes_TheConfigDefaultIsTheModeOfANewThread(t *testing.T) {
	h, chat, ran := modesRuntime(t, oneCallEach("send_draft"), func(c *agentenkit.AgentConfig) { c.ApprovalMode = agentenkit.ApprovalAuto })
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	mustStrings(t, *ran, []string{"send_draft"}, "ran under the default auto")
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateCompleted, "state")
}

func TestApprovalModes_APolicyDecidesBeforeTheMode(t *testing.T) {
	var seen []agentenkit.ApprovalCall
	policy := func(_ context.Context, c agentenkit.ApprovalCall) (agentenkit.ApprovalVerdict, error) {
		seen = append(seen, c)
		switch c.ToolName {
		case "delete_file":
			return agentenkit.VerdictRun, nil // the app's own call, even for high
		case "send_draft", "read_file":
			return agentenkit.VerdictAsk, nil
		}
		return agentenkit.VerdictMode, nil
	}
	h, chat, ran := modesRuntime(t, oneCallEach("delete_file", "edit_file", "read_file", "send_draft"),
		func(c *agentenkit.AgentConfig) { c.ApprovalPolicy = policy })
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go", ApprovalMode: agentenkit.ApprovalAuto})
	h.handleNext(t)
	mustStrings(t, *ran, []string{"delete_file", "edit_file", "read_file"}, "the policy ran the delete, the mode ran the edit, the read never waits")
	req := payload(h.events(res.ThreadID, "INPUT_REQUIRED")[0])
	mustEqual(t, req["toolCallId"], "c4", "the policy held back a medium call auto would run")
	mustEqual(t, len(seen), 3, "asked about every call above low risk, never the read")
	mustEqual(t, seen[0].Risk, agentenkit.RiskHigh, "it sees the risk")
	mustEqual(t, seen[0].Mode, agentenkit.ApprovalAuto, "and the mode")
	by := map[string]any{}
	for _, e := range h.events(res.ThreadID, "TOOL_AUTO_APPROVED") {
		p := payload(e)
		by[p["toolName"].(string)] = p["by"]
	}
	mustEqual(t, by["delete_file"], "policy", "the delete ran by the policy")
	mustEqual(t, by["edit_file"], "mode", "the edit by the mode")
}

func TestApprovalModes_AToolWithNothingToRunWaitsWithNoAutoApproval(t *testing.T) {
	asked := 0
	policy := func(context.Context, agentenkit.ApprovalCall) (agentenkit.ApprovalVerdict, error) {
		asked++
		return agentenkit.VerdictRun, nil
	}
	h := makeRuntime(t, scripted(step{calls: []call{{"c1", "pick_file", `{}`}}}, step{text: "done"}),
		func(c *agentenkit.AgentConfig) { c.ApprovalPolicy = policy })
	// A client-side tool: the browser answers it, the server runs nothing.
	pick := agentenkit.MarkRequiresConfirmation(tool("pick_file", nil))
	pick.Execute = nil
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o", Tools: []agentenkit.Tool{pick}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go", ApprovalMode: agentenkit.ApprovalAuto})
	h.handleNext(t)
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateWaitingForInput, "it waits")
	mustEqual(t, asked, 0, "the policy is not asked about a call that must wait")
	mustEqual(t, len(h.events(res.ThreadID, "TOOL_AUTO_APPROVED")), 0, "no auto approval for a waiting call")
}

func TestApprovalModes_APolicyErrorIsTheCallsError(t *testing.T) {
	policy := func(context.Context, agentenkit.ApprovalCall) (agentenkit.ApprovalVerdict, error) {
		return "", errors.New("policy broke")
	}
	h, chat, ran := modesRuntime(t, oneCallEach("send_draft"), func(c *agentenkit.AgentConfig) { c.ApprovalPolicy = policy })
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	mustStrings(t, *ran, nil, "the call did not run")
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateCompleted, "the model saw the error and the run went on")
}

func TestApprovalModes_OneAutoApprovalPerCall(t *testing.T) {
	h := makeRuntime(t, scripted(step{calls: []call{{"c1", "edit", `{}`}}}, step{text: "done"}))
	edit := agentenkit.MarkRisk(tool("edit", func(ctx context.Context, args map[string]any) (string, error) {
		// The tool asks again itself, with the same risk.
		if ask, err := agentenkit.AskFor(ctx, args, agentenkit.CallRisk{Risk: agentenkit.RiskMedium, Kind: agentenkit.KindEdit}); err != nil || ask {
			return "", fmt.Errorf("asked again: %v %v", ask, err)
		}
		return `{"ok":true}`, nil
	}), agentenkit.RiskMedium, agentenkit.KindEdit)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o", Tools: []agentenkit.Tool{edit}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go", ApprovalMode: agentenkit.ApprovalAuto})
	h.handleNext(t)
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateCompleted, "state")
	mustEqual(t, len(h.events(res.ThreadID, "TOOL_AUTO_APPROVED")), 1, "one entry for the call")
}

func TestApprovalModes_RiskOfDecidesPerCall(t *testing.T) {
	h := makeRuntime(t, scripted(
		step{calls: []call{{"c1", "files", `{"op":"view"}`}}},
		step{calls: []call{{"c2", "files", `{"op":"rm"}`}}},
		step{text: "done"},
	))
	var ran []string
	files := tool("files", func(_ context.Context, args map[string]any) (string, error) {
		ran = append(ran, args["op"].(string))
		return `{"ok":true}`, nil
	})
	files.RiskOf = func(_ context.Context, input json.RawMessage) (agentenkit.CallRisk, error) {
		if string(input) == `{"op":"rm"}` {
			return agentenkit.CallRisk{Risk: agentenkit.RiskHigh}, nil
		}
		return agentenkit.CallRisk{Risk: agentenkit.RiskLow, Kind: agentenkit.KindRead}, nil
	}
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o", Tools: []agentenkit.Tool{files}})
	res := h.run(t, chat, agentenkit.RunInput{Prompt: "go", ApprovalMode: agentenkit.ApprovalAuto})
	h.handleNext(t)
	mustStrings(t, ran, []string{"view"}, "the view ran, the rm waits")
	req := payload(h.events(res.ThreadID, "INPUT_REQUIRED")[0])
	mustEqual(t, req["kind"], "other", "an empty kind is other")
	answer(t, h, res.ThreadID, "c2", true)
	h.handleNext(t)
	mustStrings(t, ran, []string{"view", "rm"}, "the approved rm ran")
}

func TestApprovalModes_ANestedRunFollowsTheThreadsMode(t *testing.T) {
	h2 := nestedRiskSetup(t)
	res := h2.run(t, h2.chat, agentenkit.RunInput{Prompt: "go", ApprovalMode: agentenkit.ApprovalAuto})
	h2.handleNext(t)
	mustStrings(t, *h2.executed, []string{"prod"}, "the child's medium call ran under auto")
	mustEqual(t, h2.lastTerminal(res.ThreadID)["state"], "COMPLETED", "state")
	auto := h2.events(res.ThreadID, "TOOL_AUTO_APPROVED")
	mustEqual(t, len(auto), 1, "recorded")
	if payload(auto[0])["agentId"] == nil {
		t.Fatal("the entry names the child that made the call")
	}
}

// nestedRiskSetup is nestedParkSetup with the child's wipe as a medium edit.
func nestedRiskSetup(t *testing.T) *nestedParkHarness {
	executed := &[]string{}
	h := makeRuntime(t, scripted(
		step{calls: []call{{"s1", "spawnSubagent", spawnArgs}}},
		step{calls: []call{{"d1", "wipe", `{"target":"prod"}`}}},
		step{text: "child: wiped, done"},
		step{text: "parent: all done"},
	))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Subagents: &agentenkit.SubagentsConfig{
			Tools: []agentenkit.Tool{agentenkit.MarkRisk(tool("wipe", func(_ context.Context, args map[string]any) (string, error) {
				*executed = append(*executed, args["target"].(string))
				return `{"wiped":true}`, nil
			}), agentenkit.RiskMedium, agentenkit.KindEdit)},
		},
	})
	return &nestedParkHarness{harness: h, chat: chat, executed: executed}
}

func TestApprovalModes_TheSandboxToolsFollowTheMode(t *testing.T) {
	h := toolsRuntime(t, [][]toolCall{
		{editCall("e1", map[string]any{"command": "create", "path": "a.txt", "file_text": "x"})},
		{bashCall("b1", "cat a.txt")},
	}, []string{"bash", "text_editor"}, agentenkit.BuiltinToolOptions{}, nil)
	res := h.run(t, h.agent, agentenkit.RunInput{Prompt: "go", ApprovalMode: agentenkit.ApprovalAcceptEdits})
	h.handleNext(t)
	mustJSON(t, h.result(t, res.ThreadID, "e1"), map[string]any{"ok": true, "message": "Created a.txt."}, "the edit ran under accept_edits")
	mustEqual(t, h.thread(t, res.ThreadID).State, ports.StateWaitingForInput, "bash still waits")
	req := payload(h.events(res.ThreadID, "INPUT_REQUIRED")[0])
	mustEqual(t, req["toolCallId"], "b1", "the waiting call")
	mustEqual(t, req["risk"], "high", "bash is high")
	auto := h.events(res.ThreadID, "TOOL_AUTO_APPROVED")
	mustEqual(t, len(auto), 1, "the edit is recorded")
	mustEqual(t, payload(auto[0])["kind"], "edit", "as an edit")
}
