package core

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/zendev-sh/goai/provider"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// The inbox is what waits for a thread's run: a steer message (a user
// message sent while a run is active) or a park result (the answer, or the
// timeout, of a detached park). It lives in the thread record, so no port
// changes for it: an item is queued by one record entry and done by
// another. Pending is queued minus taken minus cancelled.
//
// Only the run that holds the run lock takes items into the history. A
// producer saves its item first, then sets the inbox hint (InboxKey), then
// pokes the run with a wake job. A reader that finds no hint skips every
// read.

// Inbox item kinds.
const (
	inboxMessage    = "message"
	inboxParkResult = "park-result"
)

// InboxItem is one thing waiting in a thread's inbox.
type InboxItem struct {
	// Kind is "message" (a steer message) or "park-result".
	Kind string
	// ID is the message id for a message, the tool call id for a park result.
	ID  string
	Seq int64
	// RunID is the run a message was sent to, or the run that raised the park.
	RunID string
	// Mode is a message's steer mode.
	Mode string
	// Content is a message's stored user content.
	Content         json.RawMessage
	ClientMessageID string
	// ToolCallID, ToolName, Status, Approved and Payload are a park result's.
	ToolCallID string
	ToolName   string
	Status     string
	Approved   bool
	Payload    json.RawMessage
	// AgentName is the park's resume agent, for a park result.
	AgentName string
}

// messageQueuedPayload is the MESSAGE_QUEUED entry.
type messageQueuedPayload struct {
	MessageID       string          `json:"messageId"`
	RunID           string          `json:"runId"`
	Mode            string          `json:"mode"`
	Content         json.RawMessage `json:"content"`
	ClientMessageID string          `json:"clientMessageId,omitempty"`
	QueuedAt        time.Time       `json:"queuedAt"`
}

// parkResultQueuedPayload is the PARK_RESULT_QUEUED entry.
type parkResultQueuedPayload struct {
	ToolCallID string          `json:"toolCallId"`
	ToolName   string          `json:"toolName"`
	RunID      string          `json:"runId"`
	Status     string          `json:"status"`
	Approved   bool            `json:"approved"`
	Payload    json.RawMessage `json:"payload"`
	Agent      string          `json:"agent"`
}

var inboxTypes = []string{"MESSAGE_QUEUED", "PARK_RESULT_QUEUED", "MESSAGE_STEERED", "MESSAGE_UNQUEUED", "PARK_RESULT_DELIVERED"}

// loadInbox reads every item ever queued on the thread, in seq order, and
// which of them are done: done maps an item's id to the record entry that
// closed it (MESSAGE_STEERED, MESSAGE_UNQUEUED or PARK_RESULT_DELIVERED).
// One read of the thread record.
func loadInbox(ctx context.Context, deps ports.RuntimePorts, threadID string) ([]InboxItem, map[string]string, error) {
	events, err := deps.Storage.Events.List(ctx, threadID, ports.ThreadEventFilter{Types: inboxTypes})
	if err != nil {
		return nil, nil, err
	}
	var all []InboxItem
	doneMessages, doneParks := map[string]string{}, map[string]string{}
	for _, e := range events {
		switch e.Type {
		case "MESSAGE_QUEUED":
			var p messageQueuedPayload
			if e.PayloadInto(&p) != nil || p.MessageID == "" {
				continue
			}
			if p.Mode != ports.SteerModeInterrupt {
				p.Mode = ports.SteerModeQueue // unset reads as queue
			}
			all = append(all, InboxItem{
				Kind: inboxMessage, ID: p.MessageID, Seq: e.Seq, RunID: p.RunID, Mode: p.Mode,
				Content: p.Content, ClientMessageID: p.ClientMessageID,
			})
		case "PARK_RESULT_QUEUED":
			var p parkResultQueuedPayload
			if e.PayloadInto(&p) != nil || p.ToolCallID == "" {
				continue
			}
			if p.Status != parkFinished && p.Status != parkDenied {
				p.Status = parkTimedOut // a status this runtime does not know
			}
			all = append(all, InboxItem{
				Kind: inboxParkResult, ID: p.ToolCallID, Seq: e.Seq, RunID: p.RunID,
				ToolCallID: p.ToolCallID, ToolName: p.ToolName, Status: p.Status, Approved: p.Approved,
				Payload: p.Payload, AgentName: p.Agent,
			})
		case "MESSAGE_STEERED", "MESSAGE_UNQUEUED":
			var p struct {
				MessageID string `json:"messageId"`
			}
			if e.PayloadInto(&p) == nil && p.MessageID != "" {
				doneMessages[p.MessageID] = e.Type
			}
		case "PARK_RESULT_DELIVERED":
			var p struct {
				ToolCallID string `json:"toolCallId"`
			}
			if e.PayloadInto(&p) == nil && p.ToolCallID != "" {
				doneParks[p.ToolCallID] = e.Type
			}
		}
	}
	done := map[string]string{}
	for _, it := range all {
		closed := doneParks[it.ID]
		if it.Kind == inboxMessage {
			closed = doneMessages[it.ID]
		}
		if closed != "" {
			done[it.ID] = closed
		}
	}
	return all, done, nil
}

// LoadInbox lists what waits for a thread's run, in the order it came.
func LoadInbox(ctx context.Context, deps ports.RuntimePorts, threadID string) ([]InboxItem, error) {
	all, done, err := loadInbox(ctx, deps, threadID)
	if err != nil {
		return nil, err
	}
	var pending []InboxItem
	for _, it := range all {
		if done[it.ID] == "" {
			pending = append(pending, it)
		}
	}
	return pending, nil
}

// setInboxHint says something may be waiting. Called once the item is saved.
func setInboxHint(ctx context.Context, deps ports.RuntimePorts, threadID string) error {
	_, err := deps.Kv.Set(ctx, InboxKey(threadID), NewID(), ports.SetOptions{Expiry: ThreadKeyTTL})
	return err
}

// claimInboxItem gives an item to one taker, or to a cancel: the first
// writer wins. A run that took an item in an earlier delivery that died part
// way takes it again (the same "taken:<runId>"). A claim left by a run that
// died for good (see staleClaim) is cleared and the claim tried once more.
// current is the thread's current run id. Returns whether this caller has
// it, and who holds it.
func claimInboxItem(ctx context.Context, deps ports.RuntimePorts, itemID, value, current string) (bool, string, error) {
	key := InboxClaimKey(itemID)
	try := func() (bool, string, error) {
		won, err := deps.Kv.Set(ctx, key, value, ports.SetOptions{Expiry: ThreadKeyTTL, OnlyIfNotExists: true})
		if err != nil || won {
			return won, value, err
		}
		holder, _, err := deps.Kv.Get(ctx, key)
		if err != nil {
			return false, "", err
		}
		return holder == value && strings.HasPrefix(value, "taken:"), holder, nil
	}
	won, holder, err := try()
	if err != nil || won || !staleClaim(holder, value, current) {
		return won, holder, err
	}
	if _, err := deps.Kv.DelIfValue(ctx, key, holder); err != nil {
		return false, holder, err
	}
	return try()
}

// staleClaim reports whether holder is a "taken:<run>" claim of a run that
// died for good: it is not the thread's current run, nor the caller's own
// (own is the caller's claim value). Such an item is free again.
func staleClaim(holder, own, current string) bool {
	run, ok := strings.CutPrefix(holder, "taken:")
	return ok && run != current && holder != own
}

// inboxTake is what a take needs from the segment that holds the lock.
type inboxTake struct {
	threadID string
	runID    string
	// genCtx runs a detached park's tool call, as a resume runs one.
	genCtx   context.Context
	rawTools []ports.Tool
	state    ports.AgentRunState
	toolRun  ToolRun
}

// takeInbox moves every pending item into the history, in order, and
// returns them as the model will see them. Only the lock holder's main loop
// calls it. A message becomes the user turn it carries; a park result
// becomes a user turn with one park-result part.
//
// A crash between an append and the entry that marks the item done can
// append it twice on the retake. That is accepted: the claim keeps every
// other run from taking it at all.
func takeInbox(ctx context.Context, deps ports.RuntimePorts, t inboxTake) ([]provider.Message, error) {
	hint, found, err := deps.Kv.Get(ctx, InboxKey(t.threadID))
	if err != nil || !found {
		return nil, err
	}
	items, err := LoadInbox(ctx, deps, t.threadID)
	if err != nil {
		return nil, err
	}
	current, err := CurrentRunID(ctx, deps, t.threadID)
	if err != nil {
		return nil, err
	}
	var parks map[string]PendingHitl // the parks' own requests, read once if needed
	var out []provider.Message
	for _, item := range items {
		won, _, err := claimInboxItem(ctx, deps, item.ID, "taken:"+t.runID, current)
		if err != nil {
			return out, err
		}
		if !won {
			continue // cancelled, or another run has it
		}
		var row *ports.MessageDTO
		switch item.Kind {
		case inboxMessage:
			if row, err = deps.Storage.Messages.Append(ctx, t.threadID, ports.NewMessage{Role: ports.RoleUser, Content: item.Content}); err != nil {
				return out, err
			}
			if err := publishAppended(ctx, deps, t.threadID, row, item.ClientMessageID); err != nil {
				return out, err
			}
			if _, err := Publish(ctx, deps, t.threadID, "MESSAGE_STEERED", map[string]any{
				"messageId": item.ID, "runId": t.runID, "historyMessageId": row.ID,
			}); err != nil {
				return out, err
			}
		case inboxParkResult:
			if item.Status == parkFinished && parks == nil {
				if parks, err = parkRequests(ctx, deps, t.threadID); err != nil {
					return out, err
				}
			}
			result, err := parkResultValue(ctx, deps, t, item, parks)
			if err != nil {
				return out, err
			}
			if row, err = deps.Storage.Messages.Append(ctx, t.threadID, ports.NewMessage{
				Role: ports.RoleUser, Content: parkResultContent(item.ToolCallID, item.ToolName, item.Status, result),
			}); err != nil {
				return out, err
			}
			if err := publishAppended(ctx, deps, t.threadID, row, ""); err != nil {
				return out, err
			}
			if _, err := Publish(ctx, deps, t.threadID, "PARK_RESULT_DELIVERED", map[string]any{
				"toolCallId": item.ToolCallID, "toolName": item.ToolName, "runId": t.runID,
				"historyMessageId": row.ID, "status": item.Status,
			}); err != nil {
				return out, err
			}
			// The kept output is done with. The answer stays: it guards
			// against a second answer until it lapses.
			if err := deps.Kv.Del(ctx, HitlDoneKey(item.ToolCallID)); err != nil {
				return out, err
			}
		default:
			continue
		}
		out = append(out, MessageFromDTO(*row))
	}
	// Every pending item is handled. The hint read before the load goes; one
	// set since then is newer and stays.
	if _, err := deps.Kv.DelIfValue(ctx, InboxKey(t.threadID), hint); err != nil {
		return out, err
	}
	return out, nil
}

// parkRequests reads every park request on the thread, by tool call id.
func parkRequests(ctx context.Context, deps ports.RuntimePorts, threadID string) (map[string]PendingHitl, error) {
	events, err := deps.Storage.Events.ListByType(ctx, threadID, "INPUT_REQUIRED")
	if err != nil {
		return nil, err
	}
	out := map[string]PendingHitl{}
	for _, e := range events {
		if p, err := fromInputRequired(e); err == nil {
			out[p.ToolCallID] = p
		}
	}
	return out, nil
}

// parkResultValue turns a detached park's result into what the model reads.
// A finished job runs the tool's call again with the answer's payload,
// exactly as a resume runs an approved call. When the run that reads it has
// no such tool (another agent's run), the job's answer goes in as it came,
// so the job's output is not lost to an "Unknown tool" error.
func parkResultValue(ctx context.Context, deps ports.RuntimePorts, t inboxTake, item InboxItem, parks map[string]PendingHitl) (json.RawMessage, error) {
	switch item.Status {
	case parkFinished:
		p, ok := parks[item.ToolCallID]
		if !ok {
			p = PendingHitl{ToolCallID: item.ToolCallID, ToolName: item.ToolName}
		}
		tool := findTool(t.rawTools, item.ToolName)
		if tool == nil || tool.Execute == nil {
			if len(item.Payload) == 0 {
				return json.RawMessage("null"), nil
			}
			return item.Payload, nil
		}
		run := t.toolRun
		run.AgentID = ""
		return runApprovedCall(ctx, t.genCtx, deps, t.threadID, p, item.Payload, tool, t.state, run)
	case parkDenied:
		return MarshalPayload(map[string]any{"denied": true}), nil
	default:
		return MarshalPayload(map[string]any{"timedOut": true}), nil
	}
}

// publishAppended says a turn was added to the history: MESSAGE_APPENDED,
// with the sender's own name for it when it has one.
func publishAppended(ctx context.Context, deps ports.RuntimePorts, threadID string, row *ports.MessageDTO, clientMessageID string) error {
	appended := map[string]any{
		"id": row.ID, "role": row.Role, "content": row.Content,
		"agentId": nullable(row.AgentID), "createdAt": row.CreatedAt,
	}
	if clientMessageID != "" {
		appended["clientMessageId"] = clientMessageID // the sender's own name for it
	}
	_, err := Publish(ctx, deps, threadID, "MESSAGE_APPENDED", appended)
	return err
}

// unqueueMessages takes back every pending steer message, with reason: the
// run they were sent to has ended and will never take them. Park results
// stay.
func unqueueMessages(ctx context.Context, deps ports.RuntimePorts, threadID, reason string) error {
	items, err := LoadInbox(ctx, deps, threadID)
	if err != nil {
		return err
	}
	current, err := CurrentRunID(ctx, deps, threadID)
	if err != nil {
		return err
	}
	for _, item := range items {
		if item.Kind != inboxMessage {
			continue
		}
		if _, _, err := unqueueMessage(ctx, deps, threadID, item, reason, current); err != nil {
			return err
		}
	}
	return nil
}

// unqueueMessage takes back one waiting message, with reason. It returns
// whether this call took it back, and who holds the item when it did not.
// When the entry that marks it done cannot be written, the claim is let go
// of, so a retry can take it back.
func unqueueMessage(ctx context.Context, deps ports.RuntimePorts, threadID string, item InboxItem, reason, current string) (bool, string, error) {
	won, holder, err := claimInboxItem(ctx, deps, item.ID, "cancelled", current)
	if err != nil || !won {
		return false, holder, err
	}
	if _, err := Publish(ctx, deps, threadID, "MESSAGE_UNQUEUED", map[string]any{
		"messageId": item.ID, "runId": item.RunID, "reason": reason,
	}); err != nil {
		if _, delErr := deps.Kv.DelIfValue(ctx, InboxClaimKey(item.ID), "cancelled"); delErr != nil {
			Logger(deps).Warn("claim of a message not taken back left in place", "thread", threadID, "message", item.ID, "err", delErr)
		}
		return false, holder, err
	}
	return true, holder, nil
}

// poke queues a wake job, so a run that is idle or parked looks at its
// inbox. The job carries the run's ticket: a park's when one is given or the
// thread is parked on one, else the run's record. It is housekeeping, so it
// does not count against MaxQueueWait.
func poke(ctx context.Context, deps ports.RuntimePorts, threadID, runID string, ticket *ports.ResumeInfo, agentName string) error {
	thread, err := deps.Storage.Threads.Get(ctx, threadID)
	if err != nil || thread == nil {
		return err // a deleted thread has no run to wake
	}
	if ticket == nil && thread.State == ports.StateWaitingForInput {
		open, err := LoadOpenHitls(ctx, deps, threadID)
		if err != nil {
			return err
		}
		for _, p := range open {
			if p.Resume != nil {
				ticket = p.Resume
				break
			}
		}
	}
	job := ports.RunJob{ThreadID: threadID, RunID: runID, Agent: agentName, Kind: ports.JobWake}
	switch {
	case ticket != nil:
		job.Model, job.DispatchedAt = ticket.Model, ticket.DispatchedAt
		if ticket.Agent != "" {
			job.Agent = ticket.Agent
		}
		job.TokenBudget, job.CostBudgetMicros = ticket.TokenBudget, ticket.CostBudgetMicros
		job.ProviderOptions, job.State, job.MaxSteps = ticket.ProviderOptions, ticket.State, ticket.MaxSteps
	default:
		// With no run id there is no record to read.
		var rec *ports.RunRecord
		if runID != "" {
			if rec, err = deps.Admin.Runs().Get(ctx, runID); err != nil {
				return err
			}
		}
		if rec != nil {
			job.Model, job.CostBudgetMicros, job.MaxSteps = rec.Model, rec.CostBudgetMicros, rec.MaxSteps
			if rec.Agent != "" {
				job.Agent = rec.Agent
			}
			job.State, job.ProviderOptions = rec.RunState, rec.ProviderOptions
			if rec.TokenBudget != nil {
				job.TokenBudget = *rec.TokenBudget
			}
		} else {
			job.Model = thread.Model
		}
	}
	return EnqueueJob(ctx, deps, job, nil)
}
