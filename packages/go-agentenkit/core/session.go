package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/zendev-sh/goai"
	"github.com/zendev-sh/goai/provider"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// A session is an agent run on its own thread, started by a tool of the
// main agent. Its thread is a sub-thread of the main thread: the link is kept
// in the session thread's record (SESSION_LINK) and the main thread's record
// (SESSION_STARTED, SESSION_COMPLETED, SESSION_FAILED).
//
// The tool usually parks on the session (ParkOnSession). When the session's
// run ends, the kit answers that park with a SessionResult, and the same tool
// call runs again with it. A tool that does not park still hears back: the
// kit sends the main thread a short report message when the session ends.
//
// A session is billed to the main run, the way a nested subagent is: its
// usage rows are written on the main thread, under the main run, with the
// session's run id as their agent id. So the main run's budgets cover its
// sessions, and the main run's settle bill includes them.

// ReasonSession marks a park that waits on a session.
const ReasonSession = "session"

// Session states, as a SessionResult reports them.
const (
	SessionCompleted = "completed"
	SessionFailed    = "failed"
	SessionCancelled = "cancelled"
	SessionTimedOut  = "timed_out"
)

// SessionRequest is what StartSession needs.
type SessionRequest struct {
	// Name is shown in the UI, in the run record and to the main agent.
	Name string
	// Instructions are the session's first user message.
	Instructions string
	// Model is a model registry key. Empty uses the main run's model, as it
	// was resolved for it.
	Model string
	// Agent is a registered agent's name. Empty uses the main run's agent.
	Agent string
	// Tools, when set, keeps only these of the agent's tools, by name. Nil
	// keeps them all.
	Tools []string
}

// SessionHandle names a started session.
type SessionHandle struct {
	ThreadID   string `json:"threadId"`
	RunID      string `json:"runId"`
	Name       string `json:"name"`
	ToolCallID string `json:"toolCallId"`
	Depth      int    `json:"depth"`
}

// SessionResult is what a tool parked on a session gets back.
type SessionResult struct {
	ThreadID string `json:"threadId"`
	RunID    string `json:"runId"`
	// State is "completed", "failed", "cancelled" or "timed_out".
	State string `json:"state"`
	// Text is the session's last answer, capped at SubagentResultCapChars.
	Text  string `json:"text,omitempty"`
	Error string `json:"error,omitempty"`
}

// ParkOnSessionOptions tunes ParkOnSession.
type ParkOnSessionOptions struct {
	// Detachable is kept for older callers: every session park is detached
	// now.
	Detachable bool
	// TTL is kept for older callers: nothing waits on a session now.
	TTL time.Duration
	// Placeholder is the result the model sees for the call. Nil keeps a
	// note that the session is working and will report.
	Placeholder any
}

// ParkOnSession is what a tool returns after it starts a session:
//
//	return "", agentenkit.ParkOnSession(h, agentenkit.ParkOnSessionOptions{})
//
// It never blocks the main thread: the call gets a placeholder at once and
// the run goes on. The session shows as open on the main thread until it
// reports (its first task done), as a chat message.
//
// Experimental: sessions are not fully built yet and may change in any
// release.
func ParkOnSession(h SessionHandle, opts ParkOnSessionOptions) error {
	placeholder := opts.Placeholder
	if placeholder == nil {
		placeholder = map[string]any{
			"status": "running", "session": h.Name, "threadId": h.ThreadID,
			"note": "This session works on its own. It will report to this thread when it is done with its task. Do not start it again.",
		}
	}
	return ParkForInput(ParkRequest{Reason: ReasonSession, Payload: h, Detachable: true, Placeholder: placeholder})
}

// sessionParkKey marks the output a session "park" turns into, so the
// ToolRun wrapper finds the session and the placeholder (see
// sessionParkOutput).
const sessionParkKey = "__agentenkit_session_park__"

// sessionParkOutput is what a call that "parked" on a session returns: no
// park, a box with the session and the placeholder.
func sessionParkOutput(req ParkRequest) string {
	return string(MarshalPayload(map[string]any{sessionParkKey: req.Payload, "placeholder": req.Placeholder}))
}

// sessionParkOf reads a session park back: from the error (no approval
// wrapper around the tool), or from the box sessionParkOutput made.
func sessionParkOf(output string, err error) (SessionHandle, string, bool) {
	var raw []byte
	if req, ok := AsParkRequest(err); ok {
		if req.Reason != ReasonSession {
			return SessionHandle{}, "", false
		}
		raw = []byte(sessionParkOutput(req))
	} else if err == nil && strings.Contains(output, sessionParkKey) {
		raw = []byte(output)
	} else {
		return SessionHandle{}, "", false
	}
	var box map[string]json.RawMessage
	if json.Unmarshal(raw, &box) != nil {
		return SessionHandle{}, "", false
	}
	var h SessionHandle
	if json.Unmarshal(box[sessionParkKey], &h) != nil || h.RunID == "" {
		return SessionHandle{}, "", false
	}
	placeholder := string(box["placeholder"])
	if placeholder == "" || placeholder == "null" {
		placeholder = "{}"
	}
	return h, placeholder, true
}

// SessionResultFrom is kept for older callers. A session never resumes the
// tool that started it now, so it is false, unless the call was answered
// some other way with a session result.
func SessionResultFrom(ctx context.Context) (SessionResult, bool) {
	a := ApprovalFromContext(ctx)
	if a == nil || len(a.Payload) == 0 {
		return SessionResult{}, false
	}
	var r SessionResult
	if err := json.Unmarshal(a.Payload, &r); err != nil || r.State == "" || r.RunID == "" {
		return SessionResult{}, false
	}
	return r, true
}

// sessionLink is the session thread's link to the thread that started it,
// written once in its record as SESSION_LINK.
type sessionLink struct {
	ParentThreadID string `json:"parentThreadId"`
	ParentRunID    string `json:"parentRunId"`
	ParentAgent    string `json:"parentAgent"`
	ToolCallID     string `json:"toolCallId"`
	Name           string `json:"name"`
	Agent          string `json:"agent"`
	RunID          string `json:"runId"`
	Depth          int    `json:"depth"`
	// Tools, when set, are the only tools the session keeps, by name.
	Tools []string `json:"tools,omitempty"`
	// BillingThreadID and BillingRunID are where the session's spend is
	// booked: the main thread and a run. The first run books on the main run
	// that started it; a carried-on run books on itself, so it settles when
	// it ends.
	BillingThreadID string `json:"billingThreadId"`
	BillingRunID    string `json:"billingRunId"`
	// What its first run ran with, so a carried-on run runs the same way.
	// Empty on links written before these were kept.
	Model            string                `json:"model,omitempty"`
	TokenBudget      int                   `json:"tokenBudget,omitempty"`
	CostBudgetMicros int64                 `json:"costBudgetMicros,omitempty"`
	ProviderOptions  ports.ProviderOptions `json:"providerOptions,omitempty"`
}

// Keys for sessions.
func sessionThreadKey(threadID string) string { return "agent:session-thread:" + threadID }
func sessionCallKey(toolCallID string) string { return "agent:session-call:" + toolCallID }
func sessionDoneKey(runID string) string      { return "agent:session-done:" + runID }

// sessionClosedKey is set on a session stopped because its main thread or
// run stopped: it is not carried on again. A session the user stopped by
// itself can be.
func sessionClosedKey(threadID string) string { return "agent:session-closed:" + threadID }
func sessionResultKey(toolCallID string) string {
	return "agent:session-result:" + toolCallID
}
func sessionUnparkedKey(toolCallID string) string {
	return "agent:session-unparked:" + toolCallID
}

// sessionKeyTTL is how long the session keys live: far past any wait.
const sessionKeyTTL = 7 * 24 * time.Hour

// loadSessionLink reads a thread's link to its main thread; nil when the
// thread is not a session.
func loadSessionLink(ctx context.Context, deps ports.RuntimePorts, threadID string) (*sessionLink, error) {
	e, err := deps.Storage.Events.Latest(ctx, threadID, "SESSION_LINK")
	if err != nil || e == nil {
		return nil, err
	}
	var link sessionLink
	if err := e.PayloadInto(&link); err != nil {
		return nil, err
	}
	if link.ParentThreadID == "" {
		return nil, nil
	}
	return &link, nil
}

// MainThreadOf returns the main thread a thread belongs to: the thread
// itself, or, for a session's sub-thread, the top thread its chain of
// sessions started from. Check access to a session thread against this
// thread's owner. Read from the stored link, so it holds even when the KV
// marker is gone.
func MainThreadOf(ctx context.Context, deps ports.RuntimePorts, threadID string) (string, error) {
	id := threadID
	// Sessions nest only SessionMaxDepth deep; the bound guards a bad link.
	for i := 0; i < 16; i++ {
		link, err := loadSessionLink(ctx, deps, id)
		if err != nil {
			return "", err
		}
		if link == nil {
			return id, nil
		}
		id = link.ParentThreadID
	}
	return "", fmt.Errorf("agentenkit: session links of thread %s do not end", threadID)
}

// IsSessionThread reports whether a thread is a session's sub-thread.
func IsSessionThread(ctx context.Context, deps ports.RuntimePorts, threadID string) (bool, error) {
	_, found, err := deps.Kv.Get(ctx, sessionThreadKey(threadID))
	return found, err
}

// sessionHost is what a run's tools need to start and control sessions. One
// per segment, shared by every call of it.
type sessionHost struct {
	mu    sync.Mutex
	agent *RegisteredAgent
	// runID is the run the calls belong to (ToolRun.RunID is the billing run).
	runID string
	// model is the run's model key, as resolved.
	model            string
	tokenBudget      int
	costBudgetMicros int64
	providerOptions  ports.ProviderOptions
	maxSteps         int
	// link is this run's own link when it is a session; nil otherwise.
	link *sessionLink
	// started is set once a call of this segment starts a session, so the
	// prompt note shows it from the next step.
	started bool
	// hadSessions is whether the run had sessions when the segment began.
	hadSessions bool
}

// noteDue reports whether the prompt note needs reading: the run has
// sessions, or a call of this segment started one.
func (h *sessionHost) noteDue() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hadSessions || h.started
}

func (h *sessionHost) lookup(name string) *RegisteredAgent {
	if h == nil || h.agent == nil {
		return nil
	}
	if name == "" || name == h.agent.Name {
		return h.agent
	}
	if h.agent.lookup != nil {
		return h.agent.lookup(name)
	}
	return nil
}

// sessionCall is a box a tool call carries, so the kit knows whether the
// call started a session and whether it parked on it.
type sessionCall struct {
	mu      sync.Mutex
	started *SessionHandle
}

type sessionCallCtxKey struct{}

func contextWithSessionCall(ctx context.Context) (context.Context, *sessionCall) {
	box := &sessionCall{}
	return context.WithValue(ctx, sessionCallCtxKey{}, box), box
}

// afterSessionCall runs after a tool call. A call that started a session and
// did not park on it is marked, so the session reports to the main thread
// with a message when it ends. A session that already ended reports now.
func afterSessionCall(ctx context.Context, run ToolRun, box *sessionCall, output string, err error) (string, error) {
	// A park on a session never blocks: the call gets its placeholder now,
	// and the session reports with a message when it is done.
	if sh, placeholder, ok := sessionParkOf(output, err); ok {
		markUnparked(ctx, run, sh)
		return placeholder, nil
	}
	box.mu.Lock()
	h := box.started
	box.mu.Unlock()
	if h == nil {
		return output, err
	}
	if _, parked := IsParked(output); parked {
		return output, err
	}
	if _, isPark := AsParkRequest(err); isPark {
		return output, err
	}
	markUnparked(ctx, run, *h)
	return output, err
}

// markUnparked marks a session no tool call waits on, so it reports to the
// main thread with a message when it ends. A session that already ended
// reports now.
func markUnparked(ctx context.Context, run ToolRun, h SessionHandle) {
	ctx = context.WithoutCancel(ctx)
	deps := run.Deps
	if _, err := deps.Kv.Set(ctx, sessionUnparkedKey(h.ToolCallID), "1", ports.SetOptions{Expiry: sessionKeyTTL}); err != nil {
		Logger(deps).Warn("session not marked as unparked; its report may not reach the main thread", "toolCall", h.ToolCallID, "err", err)
		return
	}
	raw, found, err := deps.Kv.Get(ctx, sessionResultKey(h.ToolCallID))
	if err != nil || !found {
		return
	}
	var res SessionResult
	if json.Unmarshal([]byte(raw), &res) != nil {
		return
	}
	link, _ := loadSessionLink(ctx, deps, h.ThreadID)
	if link != nil {
		reportSession(ctx, deps, link, res, run.sessions.lookup)
	}
}

// StartSession starts a session: a run of an agent on a new sub-thread of
// this run's thread. Only the main agent's tools can start one (not a nested
// subagent's), and only inside a tool call. One tool call starts at most one
// session: a second call with the same tool call id gives back the first.
//
// Experimental: sessions are not fully built yet and may change in any
// release.
func (t ToolRun) StartSession(ctx context.Context, req SessionRequest) (SessionHandle, error) {
	host := t.sessions
	if host == nil || host.agent == nil {
		return SessionHandle{}, errors.New("agentenkit: StartSession needs a tool call inside a run")
	}
	if t.AgentID != "" {
		return SessionHandle{}, errors.New("agentenkit: only the main agent's tools can start a session, not a subagent's")
	}
	toolCallID := goai.ToolCallIDFromContext(ctx)
	if toolCallID == "" {
		toolCallID = toolCallIDFromContext(ctx) // a resumed call
	}
	if toolCallID == "" {
		return SessionHandle{}, errors.New("agentenkit: StartSession needs a tool call id")
	}
	if strings.TrimSpace(req.Instructions) == "" {
		return SessionHandle{}, errors.New("agentenkit: a session needs instructions")
	}
	deps := t.Deps
	ioCtx := context.WithoutCancel(ctx)

	// One session per tool call: a resumed or retried call gets the same one.
	if h, ok, err := existingSession(ioCtx, deps, toolCallID); err != nil {
		return SessionHandle{}, err
	} else if ok {
		markSessionCall(ctx, h)
		return h, nil
	}

	depth := 1
	if host.link != nil {
		depth = host.link.Depth + 1
	}
	if depth > deps.Config.SessionMaxDepth {
		return SessionHandle{}, fmt.Errorf("agentenkit: max session depth (%d) reached", deps.Config.SessionMaxDepth)
	}
	target := host.lookup(req.Agent)
	if target == nil {
		return SessionHandle{}, fmt.Errorf("agentenkit: no agent registered as %q", req.Agent)
	}
	model := req.Model
	if model == "" {
		model = host.model
	}
	name := req.Name
	if name == "" {
		name = target.Name
	}

	// The cap is counted under the host's lock, so calls of one step that
	// start sessions side by side see each other.
	host.mu.Lock()
	defer host.mu.Unlock()
	// Counted over the thread: sessions outlive the run that started them.
	running, err := runningSessions(ioCtx, deps, t.ThreadID, "")
	if err != nil {
		return SessionHandle{}, err
	}
	if running >= deps.Config.SessionMaxConcurrent {
		return SessionHandle{}, fmt.Errorf("agentenkit: this thread already has %d sessions going (SessionMaxConcurrent)", running)
	}
	// Claimed before anything is made, so two deliveries of one call cannot
	// both start one.
	claimed, err := deps.Kv.Set(ioCtx, sessionCallKey(toolCallID), "starting", ports.SetOptions{Expiry: time.Minute, OnlyIfNotExists: true})
	if err != nil {
		return SessionHandle{}, err
	}
	if !claimed {
		if h, ok, err := existingSession(ioCtx, deps, toolCallID); err != nil || ok {
			if ok {
				markSessionCall(ctx, h)
			}
			return h, err
		}
		return SessionHandle{}, errors.New("agentenkit: a session for this tool call is starting already")
	}
	release := func() { _, _ = deps.Kv.DelIfValue(ioCtx, sessionCallKey(toolCallID), "starting") }

	thread, err := deps.Storage.Threads.Create(ioCtx, ports.ThreadInit{Model: model})
	if err != nil {
		release()
		return SessionHandle{}, err
	}
	billThread, billRun := t.ThreadID, host.runID
	if host.link != nil {
		billThread, billRun = host.link.BillingThreadID, host.link.BillingRunID
	}
	runID := NewID()
	link := sessionLink{
		ParentThreadID: t.ThreadID, ParentRunID: host.runID, ParentAgent: host.agent.Name,
		ToolCallID: toolCallID, Name: name, Agent: target.Name, RunID: runID, Depth: depth,
		Tools: req.Tools, BillingThreadID: billThread, BillingRunID: billRun,
		Model: model, TokenBudget: host.tokenBudget, CostBudgetMicros: host.costBudgetMicros,
		ProviderOptions: host.providerOptions,
	}
	// The marker hides the thread from ListThreads; the link is the truth.
	if _, err := deps.Kv.Set(ioCtx, sessionThreadKey(thread.ID), t.ThreadID, ports.SetOptions{}); err != nil {
		release()
		return SessionHandle{}, err
	}
	if _, err := Publish(ioCtx, deps, thread.ID, "SESSION_LINK", link); err != nil {
		release()
		return SessionHandle{}, err
	}
	// Started is written before the run is queued, so a session that ends at
	// once never has its end before its start.
	if _, err := PublishFor(ioCtx, deps, t.ThreadID, host.runID, "SESSION_STARTED", map[string]any{
		"toolCallId": toolCallID, "threadId": thread.ID, "runId": runID, "name": name,
		"agent": target.Name, "depth": depth, "parentRunId": host.runID,
	}); err != nil {
		release()
		dropSessionThread(ioCtx, deps, thread.ID)
		return SessionHandle{}, err
	}
	res, err := run(ioCtx, deps, target, ports.RunInput{
		ThreadID: thread.ID, Prompt: req.Instructions, State: t.State, Model: model, RunID: runID,
		TokenBudget: host.tokenBudget, CostBudgetMicros: host.costBudgetMicros,
		ProviderOptions: host.providerOptions,
	}, runOptions{parentRunID: host.runID, depth: depth})
	if err == nil && !res.Accepted {
		err = fmt.Errorf("agentenkit: session not started: %s", res.Error)
	}
	if err != nil {
		release()
		// It never ran: the main thread hears it failed, and no hidden
		// thread is left behind.
		_, _ = deps.Kv.Set(ioCtx, sessionDoneKey(runID), string(ports.StateFailed), ports.SetOptions{Expiry: sessionKeyTTL})
		_, _ = PublishFor(ioCtx, deps, t.ThreadID, host.runID, "SESSION_FAILED", map[string]any{
			"toolCallId": toolCallID, "threadId": thread.ID, "runId": runID, "name": name,
			"parentRunId": host.runID, "state": SessionFailed, "error": err.Error(),
		})
		dropSessionThread(ioCtx, deps, thread.ID)
		return SessionHandle{}, err
	}
	h := SessionHandle{ThreadID: thread.ID, RunID: runID, Name: name, ToolCallID: toolCallID, Depth: depth}
	if _, err := deps.Kv.Set(ioCtx, sessionCallKey(toolCallID), string(MarshalPayload(h)), ports.SetOptions{Expiry: sessionKeyTTL}); err != nil {
		Logger(deps).Warn("session handle not kept; a retried call may start a second one", "toolCall", toolCallID, "err", err)
	}
	host.started = true
	markSessionCall(ctx, h)
	return h, nil
}

// dropSessionThread removes a session thread that never ran.
func dropSessionThread(ctx context.Context, deps ports.RuntimePorts, threadID string) {
	if err := deps.Storage.Threads.Delete(ctx, threadID); err != nil {
		Logger(deps).Warn("unused session thread not deleted", "thread", threadID, "err", err)
	}
	_ = deps.Kv.Del(ctx, sessionThreadKey(threadID))
}

func markSessionCall(ctx context.Context, h SessionHandle) {
	if box, ok := ctx.Value(sessionCallCtxKey{}).(*sessionCall); ok {
		box.mu.Lock()
		box.started = &h
		box.mu.Unlock()
	}
}

// existingSession is the session a tool call already started, if any.
func existingSession(ctx context.Context, deps ports.RuntimePorts, toolCallID string) (SessionHandle, bool, error) {
	raw, found, err := deps.Kv.Get(ctx, sessionCallKey(toolCallID))
	if err != nil || !found || raw == "starting" {
		return SessionHandle{}, false, err
	}
	var h SessionHandle
	if err := json.Unmarshal([]byte(raw), &h); err != nil || h.RunID == "" {
		return SessionHandle{}, false, nil
	}
	return h, true, nil
}

// SessionInfo is one session of a run, as the main agent and the app see it.
type SessionInfo struct {
	Name       string `json:"name"`
	ThreadID   string `json:"threadId"`
	RunID      string `json:"runId"`
	ToolCallID string `json:"toolCallId"`
	Agent      string `json:"agent,omitempty"`
	// State is "running", "waiting" (on an approval), or how it ended.
	State string `json:"state"`
	Error string `json:"error,omitempty"`
	// Approvals are the session's open approvals, while it waits on them.
	Approvals []SessionApproval `json:"approvals,omitempty"`
}

// SessionApproval is one approval a session waits on.
type SessionApproval struct {
	ToolCallID string          `json:"toolCallId"`
	ToolName   string          `json:"toolName"`
	Arguments  json.RawMessage `json:"arguments,omitempty"`
}

// ListSessions lists the sessions a run started on threadID, oldest first.
// An empty runID lists every run's.
//
// Experimental: sessions are not fully built yet and may change in any
// release.
func ListSessions(ctx context.Context, deps ports.RuntimePorts, threadID, runID string) ([]SessionInfo, error) {
	events, err := deps.Storage.Events.List(ctx, threadID, ports.ThreadEventFilter{
		Types: []string{"SESSION_STARTED", "SESSION_RESUMED", "SESSION_COMPLETED", "SESSION_FAILED"},
	})
	if err != nil {
		return nil, err
	}
	var out []SessionInfo
	// Keyed by the session's thread: a resumed session keeps its thread and
	// gets a new run id.
	index := map[string]int{}
	for _, e := range events {
		var p struct {
			ToolCallID  string `json:"toolCallId"`
			ThreadID    string `json:"threadId"`
			RunID       string `json:"runId"`
			Name        string `json:"name"`
			Agent       string `json:"agent"`
			ParentRunID string `json:"parentRunId"`
			State       string `json:"state"`
			Error       string `json:"error"`
		}
		if e.PayloadInto(&p) != nil || p.RunID == "" || p.ThreadID == "" {
			continue
		}
		if e.Type == "SESSION_STARTED" {
			if runID != "" && p.ParentRunID != runID {
				continue
			}
			index[p.ThreadID] = len(out)
			out = append(out, SessionInfo{
				Name: p.Name, ThreadID: p.ThreadID, RunID: p.RunID, ToolCallID: p.ToolCallID,
				Agent: p.Agent, State: "running",
			})
			continue
		}
		i, ok := index[p.ThreadID]
		if !ok {
			continue
		}
		if e.Type == "SESSION_RESUMED" {
			out[i].RunID, out[i].State, out[i].Error = p.RunID, "running", ""
			continue
		}
		// Only the end of the session's latest run counts.
		if p.RunID == out[i].RunID {
			out[i].State, out[i].Error = p.State, p.Error
		}
	}
	return out, nil
}

// withLiveState fills in which running sessions wait on an approval.
func withLiveState(ctx context.Context, deps ports.RuntimePorts, list []SessionInfo) []SessionInfo {
	for i := range list {
		if list[i].State != "running" {
			continue
		}
		thread, err := deps.Storage.Threads.Get(ctx, list[i].ThreadID)
		if err != nil || thread == nil || thread.State != ports.StateWaitingForInput {
			continue
		}
		open, err := LoadOpenHitls(ctx, deps, list[i].ThreadID)
		if err != nil {
			continue
		}
		for _, p := range open {
			if p.IsApproval() && !p.Landed {
				list[i].Approvals = append(list[i].Approvals, SessionApproval{ToolCallID: p.ToolCallID, ToolName: p.ToolName, Arguments: p.Arguments})
			}
		}
		if len(list[i].Approvals) > 0 {
			list[i].State = "waiting"
		}
	}
	return list
}

func runningSessions(ctx context.Context, deps ports.RuntimePorts, threadID, runID string) (int, error) {
	list, err := ListSessions(ctx, deps, threadID, runID)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, s := range list {
		if s.State == "running" {
			n++
		}
	}
	return n, nil
}

// sessionStateOf maps how a run ended to a session state.
func sessionStateOf(state ports.ExecutionState) string {
	switch state {
	case ports.StateCompleted:
		return SessionCompleted
	case ports.StateCancelled:
		return SessionCancelled
	default:
		return SessionFailed
	}
}

// finishSession runs once when a session's run ends, however it ended: it
// tells the main thread, and answers the tool call that waits on it. Safe to
// call more than once; the first call does the work.
func finishSession(ctx context.Context, deps ports.RuntimePorts, threadID, runID string, state ports.ExecutionState, errMsg string, lookup func(string) *RegisteredAgent) {
	ctx = context.WithoutCancel(ctx)
	link, err := loadSessionLink(ctx, deps, threadID)
	if err != nil || link == nil || (runID != "" && link.RunID != runID) {
		return
	}
	log := Logger(deps).With("session", link.RunID, "thread", link.ParentThreadID)
	won, err := deps.Kv.Set(ctx, sessionDoneKey(link.RunID), string(state), ports.SetOptions{Expiry: sessionKeyTTL, OnlyIfNotExists: true})
	if err != nil {
		log.Warn("session end not claimed", "err", err)
		return
	}
	if !won {
		return
	}
	res := SessionResult{ThreadID: threadID, RunID: link.RunID, State: sessionStateOf(state), Error: errMsg}
	if res.State == SessionCompleted {
		res.Text = capRunes(lastAnswer(ctx, deps, threadID), deps.Config.SubagentResultCapChars)
	}
	event := "SESSION_COMPLETED"
	if res.State != SessionCompleted {
		event = "SESSION_FAILED"
	}
	if _, err := PublishFor(ctx, deps, link.ParentThreadID, link.ParentRunID, event, map[string]any{
		"toolCallId": link.ToolCallID, "threadId": threadID, "runId": link.RunID, "name": link.Name,
		"parentRunId": link.ParentRunID, "state": res.State, "error": res.Error,
	}); err != nil {
		log.Warn("session end not published on the main thread", "err", err)
	}
	// Only the first task reports by itself. A session that carried on after
	// it reports with reportToMain, when asked.
	if first, ok, _ := existingSession(ctx, deps, link.ToolCallID); ok && first.RunID != link.RunID {
		return
	}
	deliverSession(ctx, deps, link, res, lookup)
}

// deliverSession hands a session's result to the main thread: to the tool
// call parked on it, or, when that call did not park, as a report message.
// The result is kept first, so a park written just after still finds it.
func deliverSession(ctx context.Context, deps ports.RuntimePorts, link *sessionLink, res SessionResult, lookup func(string) *RegisteredAgent) {
	log := Logger(deps).With("session", link.RunID, "thread", link.ParentThreadID)
	if _, err := deps.Kv.Set(ctx, sessionResultKey(link.ToolCallID), string(MarshalPayload(res)), ports.SetOptions{Expiry: sessionKeyTTL}); err != nil {
		log.Warn("session result not kept", "err", err)
	}
	answer, err := Respond(ctx, deps, ports.RespondInput{
		ThreadID: link.ParentThreadID, ToolCallID: link.ToolCallID, Approved: true, Payload: res,
	})
	if err != nil {
		log.Warn("session result not delivered", "err", err)
		return
	}
	if answer.Delivered {
		return
	}
	// No park took it. A call that never parked gets a report message; a
	// park not written yet picks the kept result up (see sessionParked).
	if _, unparked, _ := deps.Kv.Get(ctx, sessionUnparkedKey(link.ToolCallID)); unparked {
		reportSession(ctx, deps, link, res, lookup)
	}
}

// sessionParked runs once a park on a session is written. A session that
// ended before the park was written left its result; the park is answered
// with it now.
func sessionParked(ctx context.Context, deps ports.RuntimePorts, threadID, toolCallID string) {
	raw, found, err := deps.Kv.Get(ctx, sessionResultKey(toolCallID))
	if err != nil || !found {
		return
	}
	var res SessionResult
	if json.Unmarshal([]byte(raw), &res) != nil {
		return
	}
	if _, err := Respond(ctx, deps, ports.RespondInput{ThreadID: threadID, ToolCallID: toolCallID, Approved: true, Payload: res}); err != nil {
		Logger(deps).Warn("early session result not delivered", "thread", threadID, "toolCall", toolCallID, "err", err)
	}
}

// reportSession tells the main thread a session ended, as a message: queued
// for its running run, or a new run when it has none.
func reportSession(ctx context.Context, deps ports.RuntimePorts, link *sessionLink, res SessionResult, lookup func(string) *RegisteredAgent) {
	// Always sent, even to a main thread the user stopped: the report wakes
	// it like any idle thread.
	won, err := deps.Kv.Set(ctx, sessionDoneKey(link.RunID)+":report", "1", ports.SetOptions{Expiry: sessionKeyTTL, OnlyIfNotExists: true})
	if err != nil || !won {
		return
	}
	var agent *RegisteredAgent
	if lookup != nil {
		agent = lookup(link.ParentAgent)
	}
	if agent == nil {
		Logger(deps).Warn("session report not sent: the main thread's agent is not registered here", "session", link.RunID, "agent", link.ParentAgent)
		return
	}
	text := fmt.Sprintf("[session report] Session %q (run %s) ended: %s.", link.Name, res.RunID, res.State)
	if res.Error != "" {
		text += "\nError: " + res.Error
	}
	if res.Text != "" {
		text += "\nResult:\n" + res.Text
	}
	r, err := Run(withSessionReport(ctx, link.Name, res.State, text), deps, agent, ports.RunInput{ThreadID: link.ParentThreadID, Prompt: text, IfActive: ports.SteerModeQueue})
	if err != nil || !r.Accepted {
		msg := r.Error
		if err != nil {
			msg = err.Error()
		}
		Logger(deps).Warn("session report not sent", "session", link.RunID, "err", msg)
	}
}

// lastAnswer is the text of a thread's last assistant turn.
func lastAnswer(ctx context.Context, deps ports.RuntimePorts, threadID string) string {
	msgs, err := deps.Storage.Messages.List(ctx, threadID, ports.MainAgent)
	if err != nil {
		return ""
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role != ports.RoleAssistant {
			continue
		}
		text := ""
		for _, p := range ParseContent(msgs[i].Content) {
			if p.Type == "text" {
				text += p.Text
			}
		}
		if text != "" {
			return text
		}
	}
	return ""
}

// stopSessionThread stops one session's run. Its end then reaches the main
// thread like any other end.
func stopSessionThread(ctx context.Context, deps ports.RuntimePorts, threadID string, lookup func(string) *RegisteredAgent) (ports.StopResult, error) {
	return StopRun(context.WithoutCancel(ctx), deps, threadID, StopOptions{Agent: lookup})
}

// stopChildSessions stops every session a run started that is still going.
func stopChildSessions(ctx context.Context, deps ports.RuntimePorts, threadID, runID string, lookup func(string) *RegisteredAgent) {
	ctx = context.WithoutCancel(ctx)
	list, err := ListSessions(ctx, deps, threadID, runID)
	if err != nil {
		Logger(deps).Warn("sessions of a stopped run not read", "thread", threadID, "run", runID, "err", err)
		return
	}
	for _, s := range list {
		if s.State != "running" {
			continue
		}
		// Stopped with its main thread or run: closed for good.
		if _, err := deps.Kv.Set(ctx, sessionClosedKey(s.ThreadID), "1", ports.SetOptions{}); err != nil {
			Logger(deps).Warn("session not marked closed", "thread", s.ThreadID, "err", err)
		}
		if _, err := stopSessionThread(ctx, deps, s.ThreadID, lookup); err != nil {
			Logger(deps).Warn("session not stopped", "thread", s.ThreadID, "err", err)
		}
	}
}

// sessionOfPark is the session a park waits on, from its payload.
func sessionOfPark(p PendingHitl) (SessionHandle, bool) {
	if p.Reason != ReasonSession {
		return SessionHandle{}, false
	}
	var h SessionHandle
	if json.Unmarshal(p.Arguments, &h) != nil || h.ThreadID == "" {
		return SessionHandle{}, false
	}
	return h, true
}

// timeOutSession stops the session a park waits on, once the park's TTL ran
// out. Its result is "timed_out", unless it ended on its own just before.
func timeOutSession(ctx context.Context, deps ports.RuntimePorts, h SessionHandle, lookup func(string) *RegisteredAgent) SessionResult {
	return endParkedSession(ctx, deps, h, SessionTimedOut, "the session ran past its time limit and was stopped", lookup)
}

// endParkedSession stops the session a park waits on and says how it ended.
// The done key is taken first, so the stop does not answer the park itself.
// A session that ended on its own just before keeps its own result: its
// end holds the done key, and its result follows in a moment.
func endParkedSession(ctx context.Context, deps ports.RuntimePorts, h SessionHandle, state, errMsg string, lookup func(string) *RegisteredAgent) SessionResult {
	ctx = context.WithoutCancel(ctx)
	res := SessionResult{ThreadID: h.ThreadID, RunID: h.RunID, State: state, Error: errMsg}
	won, err := deps.Kv.Set(ctx, sessionDoneKey(h.RunID), string(ports.StateCancelled), ports.SetOptions{Expiry: sessionKeyTTL, OnlyIfNotExists: true})
	if err == nil && !won {
		// Wait a little for its result: finishSession writes it right after
		// it takes the key.
		for i := 0; i < 50; i++ {
			if raw, found, _ := deps.Kv.Get(ctx, sessionResultKey(h.ToolCallID)); found {
				var own SessionResult
				if json.Unmarshal([]byte(raw), &own) == nil && own.State != "" {
					return own
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if _, err := stopSessionThread(ctx, deps, h.ThreadID, lookup); err != nil {
		Logger(deps).Warn("session not stopped", "thread", h.ThreadID, "err", err)
	}
	if won {
		link, _ := loadSessionLink(ctx, deps, h.ThreadID)
		if link != nil {
			_, _ = PublishFor(ctx, deps, link.ParentThreadID, link.ParentRunID, "SESSION_FAILED", map[string]any{
				"toolCallId": h.ToolCallID, "threadId": h.ThreadID, "runId": h.RunID, "name": h.Name,
				"parentRunId": link.ParentRunID, "state": res.State, "error": res.Error,
			})
		}
	}
	return res
}

// sessionNote is the short list of a run's sessions the main agent sees each
// step, as a system message at the end of its prompt.
// noteEndedMax is how many ended sessions the note lists, newest first.
// Live ones are always listed.
const noteEndedMax = 5

func sessionNote(all []SessionInfo) string {
	if len(all) == 0 {
		return ""
	}
	live := func(s SessionInfo) bool { return s.State == "running" || s.State == "waiting" }
	ended := 0
	for _, s := range all {
		if !live(s) {
			ended++
		}
	}
	skip := max(0, ended-noteEndedMax) // the oldest ended ones
	list := make([]SessionInfo, 0, len(all))
	for _, s := range all {
		if !live(s) && skip > 0 {
			skip--
			continue
		}
		list = append(list, s)
	}
	var b strings.Builder
	b.WriteString("Your sessions (sub-threads you started; the manageSessions tool, when you have it, controls them):\n")
	for _, s := range list {
		fmt.Fprintf(&b, "- %s: run %s, %s", s.Name, s.RunID, s.State)
		if len(s.Approvals) > 0 {
			names := make([]string, 0, len(s.Approvals))
			for _, a := range s.Approvals {
				names = append(names, a.ToolName+" ("+a.ToolCallID+")")
			}
			sort.Strings(names)
			b.WriteString(", waiting on approval of " + strings.Join(names, ", "))
		}
		b.WriteString("\n")
	}
	if hidden := len(all) - len(list); hidden > 0 {
		fmt.Fprintf(&b, "(%d older ended sessions not shown; manageSessions list has them all)\n", hidden)
	}
	return b.String()
}

// manageSessionsInput is the manageSessions tool's input.
type manageSessionsInput struct {
	Action     string `json:"action" jsonschema:"enum=list,enum=stop,enum=message,enum=cancel_message,enum=answer,enum=resume,description=What to do: list your sessions; stop one; send one a message; take back a message it has not read yet; answer one of its approvals; or resume one with a new message (an ended one carries on; one still going gets it as a message)"`
	RunID      string `json:"runId,omitempty" jsonschema:"description=The session's run id (from list). Needed for every action but list"`
	Message    string `json:"message,omitempty" jsonschema:"description=For message and resume: the text to send"`
	Interrupt  bool   `json:"interrupt,omitempty" jsonschema:"description=For message: cut the session's current step and read the message now, instead of after the step"`
	MessageID  string `json:"messageId,omitempty" jsonschema:"description=For cancel_message: the id message gave back"`
	ToolCallID string `json:"toolCallId,omitempty" jsonschema:"description=For answer: the approval's tool call id (from list)"`
	Approved   bool   `json:"approved,omitempty" jsonschema:"description=For answer: true to approve, false to deny"`
}

// manageSessionsTool lets the main agent see and control its thread's
// sessions: the ones any run of this thread started. It never acts on
// another thread's.
func manageSessionsTool(deps ports.RuntimePorts, threadID string, host *sessionHost, state ports.AgentRunState) ports.Tool {
	return ports.WrapTool(goai.NewTool("manageSessions",
		"See and control the sessions (sub-threads) this thread started: list them, stop one, send one a message, take back a message, answer an approval one waits on, or reopen one that ended.",
		func(ctx context.Context, in manageSessionsInput) (string, error) {
			// Every session of the thread: sessions outlive the run that
			// started them.
			list, err := ListSessions(ctx, deps, threadID, "")
			if err != nil {
				return "", err
			}
			list = withLiveState(ctx, deps, list)
			if in.Action == "list" || in.Action == "" {
				return string(MarshalPayload(map[string]any{"sessions": list})), nil
			}
			var target *SessionInfo
			for i := range list {
				if list[i].RunID == in.RunID {
					target = &list[i]
					break
				}
			}
			if target == nil {
				return jsonString(map[string]any{"error": "No session of yours has run id " + in.RunID}), nil
			}
			agent := host.lookup(target.Agent)
			switch in.Action {
			case "stop":
				r, err := stopSessionThread(ctx, deps, target.ThreadID, host.lookup)
				if err != nil {
					return "", err
				}
				return string(MarshalPayload(r)), nil
			case "message":
				if agent == nil {
					return jsonString(map[string]any{"error": "The session's agent is not registered here"}), nil
				}
				mode := ports.SteerModeQueue
				if in.Interrupt {
					mode = ports.SteerModeInterrupt
				}
				r, err := Steer(ctx, deps, agent, ports.SteerInput{ThreadID: target.ThreadID, Prompt: in.Message, Mode: mode, State: state})
				if err != nil {
					return "", err
				}
				return string(MarshalPayload(r)), nil
			case "cancel_message":
				r, err := CancelSteer(ctx, deps, ports.CancelSteerInput{ThreadID: target.ThreadID, MessageID: in.MessageID, State: state})
				if err != nil {
					return "", err
				}
				return string(MarshalPayload(r)), nil
			case "resume":
				if strings.TrimSpace(in.Message) == "" {
					return jsonString(map[string]any{"error": "resume needs a message"}), nil
				}
				// Run sees the session link and reopens an ended session; one
				// still going gets the message queued into its run.
				r, err := Run(ctx, deps, host.agent, ports.RunInput{ThreadID: target.ThreadID, Prompt: in.Message, IfActive: "queue", State: state})
				if err != nil {
					return "", err
				}
				return string(MarshalPayload(r)), nil
			case "answer":
				r, err := Respond(ctx, deps, ports.RespondInput{ThreadID: target.ThreadID, ToolCallID: in.ToolCallID, Approved: in.Approved, State: state})
				if err != nil {
					return "", err
				}
				return string(MarshalPayload(r)), nil
			}
			return jsonString(map[string]any{"error": "Unknown action " + in.Action}), nil
		}))
}

// keepTools keeps the tools named in names.
func keepTools(tools []ports.Tool, names []string) []ports.Tool {
	keep := map[string]bool{}
	for _, n := range names {
		keep[n] = true
	}
	out := make([]ports.Tool, 0, len(names))
	for _, t := range tools {
		if keep[t.Name] {
			out = append(out, t)
		}
	}
	return out
}

// withSessionNote adds the thread's session list to the end of each step's
// prompt, after the app's own PrepareStep.
func withSessionNote(deps ports.RuntimePorts, threadID string, host *sessionHost, inner ports.PrepareStepFunc) ports.PrepareStepFunc {
	return func(ctx context.Context, tid string, state ports.AgentRunState, messages []provider.Message) ([]provider.Message, error) {
		if inner != nil {
			var err error
			if messages, err = inner(ctx, tid, state, messages); err != nil {
				return nil, err
			}
		}
		if !host.noteDue() {
			return messages, nil
		}
		// Every session of the thread: sessions outlive the run that
		// started them, so a later run (one a report woke) still sees them.
		list, err := ListSessions(ctx, deps, threadID, "")
		if err != nil {
			Logger(deps).Warn("session list not read for the prompt", "thread", threadID, "err", err)
			return messages, nil
		}
		note := sessionNote(withLiveState(ctx, deps, list))
		if note == "" {
			return messages, nil
		}
		return append(messages, provider.Message{Role: provider.RoleSystem, Content: []provider.Part{{Type: provider.PartText, Text: note}}}), nil
	}
}

// SessionResultFromPayload reads a session result out of a stored answer.
func SessionResultFromPayload(raw json.RawMessage) (SessionResult, bool) {
	var answer struct {
		Payload SessionResult `json:"payload"`
	}
	if json.Unmarshal(raw, &answer) != nil || answer.Payload.State == "" {
		return SessionResult{}, false
	}
	return answer.Payload, true
}

// lookupOrSelf finds a registered agent by name: this one, or one beside it.
func (a *RegisteredAgent) lookupOrSelf(name string) *RegisteredAgent {
	if a == nil {
		return nil
	}
	if name == a.Name {
		return a
	}
	if a.lookup != nil {
		return a.lookup(name)
	}
	return nil
}

// afterRunEnds runs once a run has settled, for its sessions: a session
// tells its main thread how it ended, and a run that failed or was stopped
// stops the sessions it still has going. A run that completed leaves them:
// only a detached park can still wait on one then, and its result comes
// back later.
func afterRunEnds(ctx context.Context, deps ports.RuntimePorts, agent *RegisteredAgent, info ports.RunFinishInfo, hookErr error) {
	if info.RunID == "" {
		return
	}
	state, errMsg := info.State, info.Error
	if hookErr != nil && state != ports.StateCancelled {
		state, errMsg = ports.StateFailed, hookErr.Error()
	}
	var lookup func(string) *RegisteredAgent
	if agent != nil {
		lookup = agent.lookupOrSelf
	}
	// A user stop on the main thread stops every session still going on it:
	// sessions outlive the run that started them. A failed run stops its own.
	if state == ports.StateCancelled {
		stopChildSessions(ctx, deps, info.ThreadID, "", lookup)
	} else if state != ports.StateCompleted {
		stopChildSessions(ctx, deps, info.ThreadID, info.RunID, lookup)
	}
	finishSession(ctx, deps, info.ThreadID, info.RunID, state, errMsg, lookup)
}

// ListAllSessions is ListSessions with each running session's open
// approvals filled in.
func ListAllSessions(ctx context.Context, deps ports.RuntimePorts, threadID, runID string) ([]SessionInfo, error) {
	list, err := ListSessions(ctx, deps, threadID, runID)
	if err != nil {
		return nil, err
	}
	return withLiveState(ctx, deps, list), nil
}

// sessionResume is what run needs to reopen an ended session on its thread.
type sessionResume struct {
	agent *RegisteredAgent
	link  *sessionLink
}

// prepareSessionResume is called by run for a new run on a thread that is
// not running. When the thread is a session's, the run carries the session
// on: it runs the session's own agent, stays linked to the main thread and
// billed to it. It does not report by itself when it ends (only the first
// task does). Nil when the thread is not a session's. A non-empty reason is
// a refusal.
func prepareSessionResume(ctx context.Context, deps ports.RuntimePorts, agent *RegisteredAgent, threadID string) (*sessionResume, string, string, error) {
	// Most threads are not sessions: the marker is one cheap read.
	if is, err := IsSessionThread(ctx, deps, threadID); err != nil || !is {
		return nil, "", "", err
	}
	link, err := loadSessionLink(ctx, deps, threadID)
	if err != nil || link == nil {
		return nil, "", "", err
	}
	// Decided by how the session itself ended: one stopped with its main
	// thread or run is closed; any other can carry on.
	if _, closed, err := deps.Kv.Get(ctx, sessionClosedKey(threadID)); err != nil {
		return nil, "", "", err
	} else if closed {
		return nil, ports.RefusedSessionClosed, "This session was stopped with its main thread, so it can not be carried on", nil
	}
	target := agent.lookupOrSelf(link.Agent)
	if target == nil {
		return nil, ports.RefusedSessionClosed, fmt.Sprintf("The session's agent %q is not registered here", link.Agent), nil
	}
	// The run before this one may have ended a moment ago, before its end
	// was handled. Handle it now, so its end (and a first task's report) is
	// not lost when the link moves to the new run.
	if _, done, err := deps.Kv.Get(ctx, sessionDoneKey(link.RunID)); err == nil && !done {
		state := ports.StateCompleted
		if th, err := deps.Storage.Threads.Get(ctx, threadID); err == nil && th != nil {
			state = th.State
		}
		finishSession(ctx, deps, threadID, link.RunID, state, "", agent.lookupOrSelf)
	}
	list, err := ListSessions(ctx, deps, link.ParentThreadID, "")
	if err != nil {
		return nil, "", "", err
	}
	running := 0
	for _, s := range list {
		if s.State == "running" && s.ThreadID != threadID {
			running++
		}
	}
	if running >= deps.Config.SessionMaxConcurrent {
		return nil, ports.RefusedSessionLimit, fmt.Sprintf("The main thread already has %d sessions going (SessionMaxConcurrent)", running), nil
	}
	return &sessionResume{agent: target, link: link}, "", "", nil
}

// markSessionResumed is called by run once a resumed session's run is
// admitted: the link now names the new run, and the main thread hears the
// session is back.
func markSessionResumed(ctx context.Context, deps ports.RuntimePorts, threadID string, resume *sessionResume, runID string) error {
	prev := resume.link
	link := *prev
	link.RunID = runID
	// The new run books its own spend: the run that first started the
	// session has usually settled long ago.
	link.BillingRunID = runID
	if _, err := Publish(ctx, deps, threadID, "SESSION_LINK", link); err != nil {
		return err
	}
	_, err := PublishFor(ctx, deps, prev.ParentThreadID, prev.ParentRunID, "SESSION_RESUMED", map[string]any{
		"toolCallId": prev.ToolCallID, "threadId": threadID, "runId": runID,
		"name": prev.Name, "agent": prev.Agent, "parentRunId": prev.ParentRunID,
	})
	return err
}

// SessionPrompt is the static prompt the kit adds to an agent's system
// prompt when it runs as a session.
const SessionPrompt = "You are a session: an independent worker started by a main thread. Work on your own. " +
	"When you finish the task you were started for, the main thread hears about it by itself. " +
	"Use the reportToMain tool when the user asks you to update the main thread, " +
	"or when something the main thread must know has changed. " +
	"reportToMain does not wait for a reply: after you send an update, carry on with your task. " +
	"Never send the same update twice. If you cannot go on without an answer, send one question " +
	"and end your turn: the answer comes to you as a new message."

// SessionStatuses are the kinds of status a session sends its main thread.
var SessionStatuses = []string{"done", "waiting", "working", "problem", "question"}

// reportToMainInput is the reportToMain tool's input.
type reportToMainInput struct {
	Status string `json:"status,omitempty" jsonschema:"enum=done,enum=waiting,enum=working,enum=problem,enum=question,description=done: you finished something; waiting: you wait on an approval or input; working: progress; problem: something went wrong; question: the main thread must decide something. Default working"`
	Text   string `json:"text" jsonschema:"description=What to tell the main thread"`
}

// reportToMainTool is the built-in tool every session's run gets to send its
// main thread a status update.
func reportToMainTool(deps ports.RuntimePorts, threadID string, link *sessionLink, lookup func(string) *RegisteredAgent, state ports.AgentRunState) ports.Tool {
	return ports.WrapTool(goai.NewTool("reportToMain",
		"Send a short status update to the main thread that started you. Use it when the user asks you to update the main thread, "+
			"or when something it must know has changed. If the main agent is busy it reads the update at its next step; if it is idle, it wakes up to read it.",
		func(ctx context.Context, in reportToMainInput) (string, error) {
			text := strings.TrimSpace(in.Text)
			if text == "" {
				return jsonString(map[string]any{"sent": false, "error": "text is empty"}), nil
			}
			status := in.Status
			if status == "" {
				status = "working"
			}
			if !slices.Contains(SessionStatuses, status) {
				return jsonString(map[string]any{"sent": false, "error": "status must be one of " + strings.Join(SessionStatuses, ", ")}), nil
			}
			var agent *RegisteredAgent
			if lookup != nil {
				agent = lookup(link.ParentAgent)
			}
			if agent == nil {
				return jsonString(map[string]any{"sent": false, "error": "The main thread's agent is not registered here"}), nil
			}
			if _, err := PublishFor(ctx, deps, link.ParentThreadID, link.ParentRunID, "SESSION_STATUS", map[string]any{
				"toolCallId": link.ToolCallID, "threadId": threadID, "runId": link.RunID, "name": link.Name,
				"status": status, "text": text, "parentRunId": link.ParentRunID,
			}); err != nil {
				Logger(deps).Warn("session status not published on the main thread", "err", err)
			}
			prompt := fmt.Sprintf("[session status] Session %q (run %s): %s\n%s", link.Name, link.RunID, status, text)
			r, err := Run(withSessionReport(ctx, link.Name, status, prompt), deps, agent, ports.RunInput{ThreadID: link.ParentThreadID, Prompt: prompt, IfActive: ports.SteerModeQueue, State: state})
			if err != nil {
				return "", err
			}
			if !r.Accepted {
				msg := r.Error
				if msg == "" {
					msg = "not sent"
				}
				return jsonString(map[string]any{"sent": false, "error": msg}), nil
			}
			if r.Steered {
				return jsonString(map[string]any{"sent": true, "queued": true}), nil
			}
			return jsonString(map[string]any{"sent": true, "woke": true}), nil
		}))
}
