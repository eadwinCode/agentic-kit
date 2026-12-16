package core

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// A detached park is one the run let go of so the user could keep talking
// (see ParkRequest.Detachable). Its call got a placeholder result, so the
// conversation goes on; the job's real result comes back later through the
// inbox, as a notice message. Its answer key keeps the detach marker (see
// claimPark), and its expiry row stays to time the job out. HitlDetachedKey
// guards its result: the first answer, or the timeout, wins it.

// defaultPlaceholder is what the model sees for a detached call when the
// tool gave no placeholder of its own.
var defaultPlaceholder = json.RawMessage(`{"status":"running","note":"This job is still running. Its result will arrive later as a message. Do not start it again."}`)

// steeredReason is why a park was let go of: the user sent a new message.
const steeredReason = "the user sent a new message"

// detachPark lets go of one park in the segment that holds the lock:
// PARK_DETACHED is recorded, and its call gets the placeholder as its
// result. From here LoadOpenHitls sees the call answered.
//
// PARK_DETACHED is written first. If the placeholder then fails, the park
// is still open and keeps its marker, so the next segment detaches it again.
// The other order could lose the job's result: a park with its placeholder
// but no PARK_DETACHED is neither open nor detached.
func detachPark(ctx context.Context, deps ports.RuntimePorts, threadID, runID string, p PendingHitl) error {
	placeholder := p.Placeholder
	if len(placeholder) == 0 || string(placeholder) == "null" {
		placeholder = defaultPlaceholder
	}
	if _, err := Publish(ctx, deps, threadID, "PARK_DETACHED", map[string]any{
		"toolCallId": p.ToolCallID, "toolName": p.ToolName, "runId": runID,
		"expiresAt": p.Deadline(deps.Config),
	}); err != nil {
		return err
	}
	if _, err := deps.Storage.Messages.Append(ctx, threadID, ports.NewMessage{
		Role: ports.RoleTool, Content: ToolResultContent(p.ToolCallID, p.ToolName, placeholder),
	}); err != nil {
		return err
	}
	streamToolResult(ctx, deps, threadID, "", p.ToolCallID, p.ToolName, placeholder)
	return nil
}

// skipPark closes one park an interrupt passes over: an approval is denied,
// any other park is cancelled, and a late answer then finds nothing open.
func skipPark(ctx context.Context, deps ports.RuntimePorts, threadID string, p PendingHitl) error {
	cancelled := map[string]any{"cancelled": true, "reason": steeredReason}
	result := cancelled
	if p.IsApproval() {
		result = map[string]any{"denied": true, "reason": steeredReason}
	}
	if err := closePark(ctx, deps, threadID, p, result, cancelled, nil); err != nil {
		return err
	}
	if _, err := Publish(ctx, deps, threadID, "INPUT_EXPIRED", map[string]any{"toolCallId": p.ToolCallID, "reason": "steered"}); err != nil {
		return err
	}
	// Nothing waits on a skipped session any more: it is stopped, once its
	// park is closed, so its end cannot answer the park too. No agent is at
	// hand here; the stopped run is settled by the late-settle sweep.
	if h, ok := sessionOfPark(p); ok {
		endParkedSession(ctx, deps, h, SessionCancelled, steeredReason, nil)
	}
	// The skip marker stays in HitlKey until it lapses: an answer that read
	// the park as open a moment ago must still lose its write, and be refused.
	if err := deps.Queue.Cancel(ctx, expiryJobKey(p.ToolCallID)); err != nil {
		Logger(deps).Warn("park expiry row not withdrawn", "thread", threadID, "toolCall", p.ToolCallID, "err", err)
	}
	return nil
}

// LoadDetachedParks lists the parks a run let go of whose result has not
// come back yet, from any run on the thread.
func LoadDetachedParks(ctx context.Context, deps ports.RuntimePorts, threadID string) ([]PendingHitl, error) {
	events, err := deps.Storage.Events.List(ctx, threadID, ports.ThreadEventFilter{Types: []string{"INPUT_REQUIRED", "PARK_DETACHED", "PARK_RESULT_QUEUED"}})
	if err != nil {
		return nil, err
	}
	detached, queued := map[string]bool{}, map[string]bool{}
	for _, e := range events {
		var p struct {
			ToolCallID string `json:"toolCallId"`
		}
		if e.PayloadInto(&p) != nil || p.ToolCallID == "" {
			continue
		}
		switch e.Type {
		case "PARK_DETACHED":
			detached[p.ToolCallID] = true
		case "PARK_RESULT_QUEUED":
			queued[p.ToolCallID] = true
		}
	}
	var out []PendingHitl
	for _, e := range events {
		if e.Type != "INPUT_REQUIRED" {
			continue
		}
		p, err := fromInputRequired(e)
		if err != nil || !detached[p.ToolCallID] || queued[p.ToolCallID] {
			continue
		}
		out = append(out, p)
	}
	return out, nil
}

// respondDetached answers a detached park: its result is queued in the
// inbox, and the run is poked to take it. The thread's state does not
// matter: the run may be working, parked on something else, or over.
func respondDetached(ctx context.Context, deps ports.RuntimePorts, input ports.RespondInput) (ports.RespondResult, error) {
	parks, err := LoadDetachedParks(ctx, deps, input.ThreadID)
	if err != nil {
		return ports.RespondResult{}, err
	}
	var match *PendingHitl
	for i := range parks {
		if parks[i].ToolCallID == input.ToolCallID {
			match = &parks[i]
			break
		}
	}
	if match == nil {
		return ports.RespondResult{Delivered: false, Error: "No matching pending input request"}, nil
	}
	return answerDetached(ctx, deps, input, *match)
}

// answerDetached queues the answer to a detached park, or to one the run is
// detaching right now (see claimPark), as its result.
func answerDetached(ctx context.Context, deps ports.RuntimePorts, input ports.RespondInput, match PendingHitl) (ports.RespondResult, error) {
	deadline := match.Deadline(deps.Config)
	if !time.Now().Before(deadline) {
		return ports.RespondResult{Delivered: false, Error: "This request has expired"}, nil
	}
	// The first answer wins, as for an open park.
	answer, _ := json.Marshal(HitlResponse{Approved: input.Approved, Payload: input.Payload})
	written, err := deps.Kv.Set(ctx, HitlDetachedKey(input.ToolCallID), string(answer), ports.SetOptions{
		Expiry: max(time.Until(deadline), time.Minute), OnlyIfNotExists: true,
	})
	if err != nil {
		return ports.RespondResult{}, err
	}
	if !written {
		return ports.RespondResult{Delivered: false, Error: "This request was already answered"}, nil
	}
	status := parkFinished
	if !input.Approved {
		status = parkDenied
	}
	if err := queueParkResult(ctx, deps, input.ThreadID, match, status, input.Approved, MarshalPayload(input.Payload)); err != nil {
		return ports.RespondResult{}, err // a retry of the request can land it
	}
	// The answer belongs to the run that made the park, which may be over.
	parkRun := ""
	if match.Resume != nil {
		parkRun = match.Resume.RunID
	}
	recordAnswer(ctx, deps, input, parkRun)
	if err := deps.Queue.Cancel(ctx, expiryJobKey(input.ToolCallID)); err != nil {
		Logger(deps).Warn("park expiry row not withdrawn", "thread", input.ThreadID, "toolCall", input.ToolCallID, "err", err)
	}
	// The thread's current run takes it. The park's ticket only fits that
	// run when the park is its own.
	runID, err := CurrentRunID(ctx, deps, input.ThreadID)
	if err != nil {
		return ports.RespondResult{}, err
	}
	var ticket *ports.ResumeInfo
	agentName := ""
	if r := match.Resume; r != nil {
		agentName = r.Agent
		if r.RunID == runID {
			ticket = r
		}
	}
	if err := poke(ctx, deps, input.ThreadID, runID, ticket, agentName); err != nil {
		Logger(deps).Warn("wake not queued; a later look takes the result", "thread", input.ThreadID, "toolCall", input.ToolCallID, "err", err)
	}
	return ports.RespondResult{Delivered: true}, nil
}

// queueParkResult records a detached park's result in the inbox and sets
// the hint. The caller has won the park's HitlDetachedKey. When the result
// cannot be recorded, the key is cleared, so a later answer or the expiry
// can land it. A crash between the two writes still leaves the key with no
// result: the park then waits for nothing until the key lapses.
func queueParkResult(ctx context.Context, deps ports.RuntimePorts, threadID string, p PendingHitl, status string, approved bool, payload json.RawMessage) error {
	runID, agent := "", ""
	if p.Resume != nil {
		runID, agent = p.Resume.RunID, p.Resume.Agent
	}
	if _, err := Publish(ctx, deps, threadID, "PARK_RESULT_QUEUED", parkResultQueuedPayload{
		ToolCallID: p.ToolCallID, ToolName: p.ToolName, RunID: runID, Status: status,
		Approved: approved, Payload: payload, Agent: agent,
	}); err != nil {
		if delErr := deps.Kv.Del(ctx, HitlDetachedKey(p.ToolCallID)); delErr != nil {
			Logger(deps).Warn("detached key of a park result not recorded left in place", "thread", threadID, "toolCall", p.ToolCallID, "err", delErr)
		}
		return err
	}
	return setInboxHint(ctx, deps, threadID)
}

// expireDetachedParks times out every detached park of the thread that is
// past its deadline: its result is queued as timed out, and the job is never
// resumed. Run by a park's expiry job (input), before anything else.
// Best-effort: errors are logged, never returned. A timeout that could not
// be queued is tried again by a new expiry job.
func expireDetachedParks(ctx context.Context, deps ports.RuntimePorts, agent *RegisteredAgent, input ExecuteInput) {
	threadID := input.ThreadID
	log := Logger(deps).With("thread", threadID)
	parks, err := LoadDetachedParks(ctx, deps, threadID)
	if err != nil {
		log.Warn("detached parks not read", "err", err)
		return
	}
	now := time.Now()
	for _, p := range parks {
		if now.Before(p.Deadline(deps.Config)) {
			continue
		}
		// The detached key decides between a late answer and the timeout.
		won, err := deps.Kv.Set(ctx, HitlDetachedKey(p.ToolCallID), `{"approved":false,"timedOut":true}`, ports.SetOptions{Expiry: time.Minute, OnlyIfNotExists: true})
		if err != nil {
			log.Warn("detached park not timed out", "toolCall", p.ToolCallID, "err", err)
			continue
		}
		if !won {
			continue
		}
		status, approved, payload := parkTimedOut, false, json.RawMessage(nil)
		if h, ok := sessionOfPark(p); ok {
			// A session out of time is stopped, and its call runs again with
			// "timed_out", like a session that waits in the foreground.
			status, approved = parkFinished, true
			payload = MarshalPayload(timeOutSession(ctx, deps, h, agent.lookupOrSelf))
		}
		if err := queueParkResult(ctx, deps, threadID, p, status, approved, payload); err != nil {
			log.Warn("detached park's timeout not queued; trying again in a minute", "toolCall", p.ToolCallID, "err", err)
			if err := EnqueueJob(ctx, deps, input.job(agent.Name, ports.JobExpiry), &ports.EnqueueOptions{
				Delay: time.Minute, Key: expiryJobKey(p.ToolCallID), Priority: ports.PriorityLow,
			}); err != nil && !errors.Is(err, ports.ErrDuplicateJob) {
				log.Warn("detached park's expiry not queued again", "toolCall", p.ToolCallID, "err", err)
			}
		}
	}
}
