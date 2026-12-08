package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// Approval modes (see ports.ApprovalMode). Each tool call has a risk and a
// kind; the thread's mode, and the app's ApprovalPolicy before it, decide
// whether a call runs at once or waits for a person. The TS runtime has the
// same rules (src/core/approval.ts).

// approvalModeSet is the record entry that sets a thread's mode. The latest
// one is the mode.
const approvalModeSet = "APPROVAL_MODE_SET"

// toolAutoApproved is the record entry for a call above low risk that ran
// without a person: what ran, and what let it.
const toolAutoApproved = "TOOL_AUTO_APPROVED"

// approvalModeError is the refusal for a mode that is not one of the three.
var approvalModeError = fmt.Sprintf("approvalMode must be %q, %q or %q", ports.ApprovalManual, ports.ApprovalAcceptEdits, ports.ApprovalAuto)

// ThreadApprovalMode is the thread's approval mode: the latest one set, or
// the config's default.
func ThreadApprovalMode(ctx context.Context, deps ports.RuntimePorts, threadID string) (ports.ApprovalMode, error) {
	e, err := deps.Storage.Events.Latest(ctx, threadID, approvalModeSet)
	if err != nil {
		return "", err
	}
	if e != nil {
		var p struct {
			Mode ports.ApprovalMode `json:"mode"`
		}
		if e.PayloadInto(&p) == nil && p.Mode.Valid() {
			return p.Mode, nil
		}
	}
	if deps.Config.ApprovalMode.Valid() {
		return deps.Config.ApprovalMode, nil
	}
	return ports.ApprovalManual, nil
}

// SetApprovalMode sets a thread's approval mode. The next tool call follows
// it, in a run that is going too. Parks already waiting stay as they are: a
// new mode approves nothing on its own. Setting the mode it already has
// writes nothing.
func SetApprovalMode(ctx context.Context, deps ports.RuntimePorts, input ports.SetApprovalModeInput) error {
	if !input.Mode.Valid() {
		return fmt.Errorf("approval mode must be %q, %q or %q, not %q", ports.ApprovalManual, ports.ApprovalAcceptEdits, ports.ApprovalAuto, input.Mode)
	}
	thread, err := deps.Storage.Threads.Get(ctx, input.ThreadID)
	if err != nil {
		return err
	}
	if thread == nil {
		return errors.New("Thread not found")
	}
	return setApprovalMode(ctx, deps, input.ThreadID, input.Mode)
}

func setApprovalMode(ctx context.Context, deps ports.RuntimePorts, threadID string, mode ports.ApprovalMode) error {
	current, err := ThreadApprovalMode(ctx, deps, threadID)
	if err != nil || current == mode {
		return err
	}
	_, err = Publish(ctx, deps, threadID, approvalModeSet, map[string]any{"mode": mode})
	return err
}

// riskOf is one call's risk and kind: the tool's RiskOf, else its Risk and
// Kind, else high for a tool that RequiresConfirmation and low for any other.
func riskOf(ctx context.Context, t ports.Tool, input json.RawMessage) (ports.CallRisk, error) {
	r := ports.CallRisk{Risk: t.Risk, Kind: t.Kind}
	if t.RiskOf != nil {
		var err error
		if r, err = t.RiskOf(ctx, input); err != nil {
			return r, err
		}
	}
	if r.Risk == "" {
		r.Risk = ports.RiskLow
		if t.RequiresConfirmation {
			r.Risk = ports.RiskHigh
		}
	}
	if r.Kind == "" {
		r.Kind = ports.KindOther
	}
	return r, nil
}

// approvalGate decides whether one call waits. It is made per tool by
// WithHitl and rides the call's context, so a tool that asks for approval
// itself (the sandbox tools) decides by the same rules.
type approvalGate func(ctx context.Context, input json.RawMessage, r ports.CallRisk) (bool, error)

type approvalGateKey struct{}

func contextWithApprovalGate(ctx context.Context, gate approvalGate) context.Context {
	return context.WithValue(ctx, approvalGateKey{}, gate)
}

// AskFor reports whether a call with this risk must wait for a person, by
// the thread's mode and the app's policy. A tool that asks for approval
// itself calls it. Outside a run (no gate) it decides as ApprovalManual. The
// approved call coming back never waits.
func AskFor(ctx context.Context, input map[string]any, r ports.CallRisk) (bool, error) {
	if ApprovalFromContext(ctx) != nil {
		return false, nil
	}
	if gate, ok := ctx.Value(approvalGateKey{}).(approvalGate); ok {
		return gate(ctx, MarshalPayload(input), r)
	}
	return !ports.ApprovalManual.Allows(r), nil
}

// newApprovalGate is the gate for one tool of a run.
func newApprovalGate(deps ports.RuntimePorts, threadID, toolName string, hc HitlCtx) approvalGate {
	return func(ctx context.Context, input json.RawMessage, r ports.CallRisk) (bool, error) {
		// Low risk never waits, and the policy is not asked about it: a
		// tool that asks for approval itself (the sandbox tools) is low as a
		// whole and asks again, with its call's real risk, through AskFor.
		if r.Risk == ports.RiskLow {
			return false, nil
		}
		policy := deps.Config.ApprovalPolicy
		mode, err := ThreadApprovalMode(ctx, deps, threadID)
		if err != nil {
			return false, err
		}
		toolCallID := toolCallIDOr(ctx)
		agentID := hc.AgentID
		verdict := ports.VerdictMode
		if policy != nil {
			call := ports.ApprovalCall{
				ThreadID: threadID, ToolCallID: toolCallID, ToolName: toolName, AgentID: agentID,
				Input: input, CallRisk: r, Mode: mode,
			}
			if verdict, err = policy(ctx, call); err != nil {
				return false, err
			}
		}
		switch {
		case verdict == ports.VerdictAsk:
			return true, nil
		case verdict == ports.VerdictRun:
		case !mode.Allows(r):
			return true, nil
		}
		by := "mode"
		if verdict == ports.VerdictRun {
			by = "policy"
		}
		recordAutoApproved(ctx, deps, threadID, hc, toolCallID, toolName, agentID, r, mode, by)
		return false, nil
	}
}

// autoApprovedTTL is how long a call's TOOL_AUTO_APPROVED claim is kept: far
// longer than a step and its retries.
const autoApprovedTTL = 24 * time.Hour

// recordAutoApproved saves a call that was let through without a person, so
// a UI can say so and anyone can check later. It is written when the call is
// let through, before it runs: it says nobody was asked, not that the call
// finished. One entry per call: a retried step, or a tool that asks again
// through AskFor, writes nothing more. Best effort: the call runs either way.
func recordAutoApproved(ctx context.Context, deps ports.RuntimePorts, threadID string, hc HitlCtx, toolCallID, toolName, agentID string, r ports.CallRisk, mode ports.ApprovalMode, by string) {
	ctx = context.WithoutCancel(ctx)
	if toolCallID != "" {
		won, err := deps.Kv.Set(ctx, "agent:autoapproved:"+toolCallID, "1", ports.SetOptions{Expiry: autoApprovedTTL, OnlyIfNotExists: true})
		if err == nil && !won {
			return
		}
	}
	runID := hc.Resume.RunID
	payload := map[string]any{
		"toolCallId": toolCallID, "toolName": toolName, "risk": r.Risk, "kind": r.Kind,
		"mode": mode, "by": by,
	}
	if agentID != "" {
		payload["agentId"] = agentID
	}
	if _, err := PublishFor(ctx, deps, threadID, runID, toolAutoApproved, payload); err != nil {
		Logger(deps).Warn("auto approval not recorded", "thread", threadID, "toolCall", toolCallID, "err", err)
	}
}
