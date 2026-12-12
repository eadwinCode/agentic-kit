package core

import (
	"context"
	"encoding/json"
	"time"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// RecentEnd is how long after its end a stream still rides on the snapshot.
const RecentEnd = time.Minute

// contentEvents are the events that are part of a step's content, and so
// of its saved messages.
var contentEvents = map[string]bool{
	ports.EventTextMessageStart: true, ports.EventTextMessageContent: true, ports.EventTextMessageEnd: true,
	ports.EventReasoningStart: true, ports.EventReasoningContent: true, ports.EventReasoningEnd: true,
	ports.EventToolCallStart: true, ports.EventToolCallArgs: true, ports.EventToolCallEnd: true,
	ports.EventToolCallResult: true, ports.EventSource: true,
}

// ownerOf is whose step an item belongs to ("" the main agent), and
// whether it is content.
func ownerOf(item ports.StreamItem) (string, bool) {
	if w, ok := item.Event.(*ports.SubagentEventEvent); ok {
		return w.SubagentID, contentEvents[w.Event.StreamEventType()]
	}
	return "", contentEvents[item.Event.StreamEventType()]
}

// CutCommitted drops each agent's content up to its last finished step
// (see ports.SnapshotStream.Items).
func CutCommitted(items []ports.StreamItem) []ports.StreamItem {
	lastStep := map[string]int{}
	for i, item := range items {
		if s, ok := item.Event.(*ports.StepFinishedEvent); ok {
			agent := ""
			if s.AgentID != nil {
				agent = *s.AgentID
			}
			lastStep[agent] = i
		}
	}
	out := []ports.StreamItem{}
	for i, item := range items {
		agent, content := ownerOf(item)
		last, ok := lastStep[agent]
		if !content || !ok || i > last {
			out = append(out, item)
		}
	}
	return out
}

// SnapshotStreamOf is the thread's current run stream, from the thread
// record: the latest segment that started, while it is open or only just
// ended. Nil when there is none, or it is gone.
func SnapshotStreamOf(ctx context.Context, deps ports.RuntimePorts, threadID string) (*ports.SnapshotStream, error) {
	if deps.Streams == nil {
		return nil, nil
	}
	started, err := deps.Storage.Events.Latest(ctx, threadID, "RUN_STARTED")
	if err != nil || started == nil {
		return nil, err
	}
	var at struct {
		StreamID string `json:"streamId"`
		RunID    string `json:"runId"`
	}
	_ = json.Unmarshal(started.Payload, &at)
	ended, err := deps.Storage.Events.Latest(ctx, threadID, "RUN_ENDED")
	if err != nil {
		return nil, err
	}
	if ended != nil && ended.Seq > started.Seq {
		var end struct {
			StreamID string `json:"streamId"`
		}
		_ = json.Unmarshal(ended.Payload, &end)
		if end.StreamID == at.StreamID && time.Since(ended.CreatedAt) > RecentEnd {
			return nil, nil
		}
	}
	snap, err := deps.Streams.Snapshot(ctx, at.StreamID, "")
	if err != nil || snap == nil {
		return nil, err
	}
	items := CutCommitted(snap.Items)
	if ports.IsIncompleteEnd(snap.End) && len(snap.Items) > 0 {
		// A cut stream is missing events, so what it holds has a gap; the
		// messages hold the whole segment. Only its end is kept.
		items = snap.Items[len(snap.Items)-1:]
	}
	out := &ports.SnapshotStream{StreamID: at.StreamID, RunID: at.RunID, Items: items, End: snap.End}
	if n := len(snap.Items); n > 0 {
		out.Offset = snap.Items[n-1].Offset
	}
	return out, nil
}

// ThreadSnapshotOf is one read for a UI: the thread, its messages, its runs,
// the unfinished run's record entries and its run stream. Nil when the
// thread is gone. afterMessageID keeps only the messages after that one:
// what a tab that already has it is missing (a SNAPSHOT frame). An id the
// thread does not have keeps them all.
func ThreadSnapshotOf(ctx context.Context, deps ports.RuntimePorts, threadID, afterMessageID string) (*ports.ThreadSnapshot, error) {
	thread, err := deps.Storage.Threads.Get(ctx, threadID)
	if err != nil || thread == nil {
		return nil, err
	}
	messages, err := deps.Storage.Messages.List(ctx, threadID, nil)
	if err != nil {
		return nil, err
	}
	if afterMessageID != "" {
		for i, m := range messages {
			if m.ID == afterMessageID {
				messages = messages[i+1:]
				break
			}
		}
	}
	runs, err := deps.Admin.Runs().ListByThread(ctx, threadID)
	if err != nil {
		return nil, err
	}
	// The record is small (parks, refusals, each segment's start and end),
	// and the run's live events come from its stream, not from here.
	events, err := deps.Storage.Events.ListSince(ctx, threadID, -1)
	if err != nil {
		return nil, err
	}
	snap := &ports.ThreadSnapshot{Thread: *thread, Messages: messages, Runs: runs, LastEventSeq: -1, ActiveEvents: []ports.AgentEvent{}}
	if snap.Messages == nil {
		snap.Messages = []ports.MessageDTO{}
	}
	if snap.Runs == nil {
		snap.Runs = []ports.RunRecord{}
	}
	if len(events) > 0 {
		snap.LastEventSeq = events[len(events)-1].Seq
	}
	// The unfinished run's record entries (its open park, a refusal), and
	// the entries of background jobs whose result no run has taken yet, from
	// any run: a job outlives the run that let it go.
	runID := ""
	if IsActive(thread.State) {
		if runID, err = CurrentRunID(ctx, deps, threadID); err != nil {
			return nil, err
		}
	}
	jobs := openJobs(events)
	for _, e := range events {
		if (runID != "" && e.RunID == runID) || (jobEntries[e.Type] && jobs[toolCallIDOf(e)]) {
			snap.ActiveEvents = append(snap.ActiveEvents, e)
		}
	}
	if snap.Stream, err = SnapshotStreamOf(ctx, deps, threadID); err != nil {
		return nil, err
	}
	if snap.ApprovalMode, err = ThreadApprovalMode(ctx, deps, threadID); err != nil {
		return nil, err
	}
	return snap, nil
}

// jobEntries are a background job's own record entries, before a run takes
// its result.
var jobEntries = map[string]bool{"PARK_DETACHED": true, "PARK_RESULT_QUEUED": true}

func toolCallIDOf(e ports.AgentEvent) string {
	var p struct {
		ToolCallID string `json:"toolCallId"`
	}
	_ = e.PayloadInto(&p)
	return p.ToolCallID
}

// openJobs lists the jobs let go of (or with a result queued) whose result
// no run has taken yet.
func openJobs(events []ports.AgentEvent) map[string]bool {
	open := map[string]bool{}
	for _, e := range events {
		if !jobEntries[e.Type] && e.Type != "PARK_RESULT_DELIVERED" {
			continue
		}
		id := toolCallIDOf(e)
		if id == "" {
			continue
		}
		if jobEntries[e.Type] {
			open[id] = true
		} else {
			delete(open, id)
		}
	}
	return open
}
