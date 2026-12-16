package core

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// Run steering: a user sends a message to a run that is already working.
// In queue mode the run takes it at its next step boundary. In interrupt
// mode the model call in flight is cut, and the run goes on with the
// message. A run parked on jobs that can detach lets go of them, so the
// user can keep talking while the jobs run.

// Steer sends a message to the thread's active run. The message waits in
// the inbox until the run takes it; the run is poked so an idle or parked
// one looks. A resend with the same ClientMessageID is a no-op.
func Steer(ctx context.Context, deps ports.RuntimePorts, agent *RegisteredAgent, input ports.SteerInput) (ports.SteerResult, error) {
	threadID := input.ThreadID
	refuse := func(reason, msg string) (ports.SteerResult, error) {
		return ports.SteerResult{Accepted: false, ThreadID: threadID, Error: msg, Reason: reason}, nil
	}
	mode := input.Mode
	if mode == "" {
		mode = ports.SteerModeQueue
	}
	if mode != ports.SteerModeQueue && mode != ports.SteerModeInterrupt {
		return refuse(ports.RefusedBadInput, `Mode must be "queue" or "interrupt"`)
	}
	if input.Prompt == "" && !slices.ContainsFunc(input.Attachments, func(a ports.Attachment) bool { return a.URL != "" }) {
		return refuse(ports.RefusedBadInput, "A message needs text or an image")
	}
	// Heal an orphaned wait first, as Run does (§2.5)
	if _, err := ReclaimIfOrphaned(ctx, deps, threadID); err != nil {
		return ports.SteerResult{}, err
	}
	hot, _, err := deps.Kv.Get(ctx, StateKey(threadID))
	if err != nil {
		return ports.SteerResult{}, err
	}
	thread, err := deps.Storage.Threads.Get(ctx, threadID)
	if err != nil {
		return ports.SteerResult{}, err
	}
	if thread == nil {
		return refuse("", "Thread not found")
	}
	if !IsActive(ports.ExecutionState(hot)) && !IsActive(thread.State) {
		return refuse(ports.RefusedNoActiveRun, "No active run on this thread; send it with Run")
	}
	runID, err := CurrentRunID(ctx, deps, threadID)
	if err != nil {
		return ports.SteerResult{}, err
	}

	all, done, err := loadInbox(ctx, deps, threadID)
	if err != nil {
		return ports.SteerResult{}, err
	}
	waiting := 0
	for _, it := range all {
		if it.Kind != inboxMessage {
			continue
		}
		// A resend of a message already sent, waiting or taken, is a no-op.
		// One that was taken back (cancelled, stopped, failed) is sent anew.
		if input.ClientMessageID != "" && it.ClientMessageID == input.ClientMessageID && done[it.ID] != "MESSAGE_UNQUEUED" {
			return ports.SteerResult{Accepted: true, ThreadID: threadID, RunID: runID, MessageID: it.ID, Mode: it.Mode}, nil
		}
		if done[it.ID] == "" {
			waiting++
		}
	}
	limit := deps.Config.SteerInboxMax
	if limit <= 0 {
		limit = ports.DefaultConfig().SteerInboxMax
	}
	if waiting >= limit {
		return refuse(ports.RefusedInboxFull, "Too many messages are waiting; try again when the run has taken some")
	}

	// Billing (§4), as Run checks it: a refusal is published on the thread
	// as well as returned.
	if deps.Config.BillingPreCheck != nil {
		check := ports.BillingCheck{
			ThreadID: threadID, RunID: runID, State: input.State, Stage: ports.BillingAtSteer,
			PublishEvent: billingPublisher(deps, threadID),
		}
		if err := deps.Config.BillingPreCheck(ctx, check); err != nil {
			_ = PublishNotice(ctx, deps, threadID, "RUN_REFUSED", map[string]any{"reason": "billing", "error": err.Error()})
			return refuse(ports.RefusedBilling, err.Error())
		}
	}

	// Saved first, then the hint, then the poke: a reader that sees the hint
	// always finds the item.
	messageID := NewID()
	if _, err := Publish(ctx, deps, threadID, "MESSAGE_QUEUED", messageQueuedPayload{
		MessageID: messageID, RunID: runID, Mode: mode, Content: inputContent(ctx, input.Prompt, input.Attachments),
		ClientMessageID: input.ClientMessageID, QueuedAt: time.Now(),
	}); err != nil {
		return ports.SteerResult{}, err
	}
	if err := setInboxHint(ctx, deps, threadID); err != nil {
		return ports.SteerResult{}, err
	}
	if mode == ports.SteerModeInterrupt {
		if _, err := deps.Kv.Set(ctx, InterruptKey(threadID), NewID(), ports.SetOptions{Expiry: ThreadKeyTTL}); err != nil {
			return ports.SteerResult{}, err
		}
	}
	// The message is saved, so a failed poke loses nothing: the run's own
	// look and later pokes still find it.
	if err := poke(ctx, deps, threadID, runID, nil, agent.Name); err != nil {
		Logger(deps).Warn("steer: wake not queued", "thread", threadID, "run", runID, "err", err)
	}
	return ports.SteerResult{Accepted: true, ThreadID: threadID, RunID: runID, MessageID: messageID, Mode: mode}, nil
}

// CancelSteer takes back a steer message the run has not taken yet.
func CancelSteer(ctx context.Context, deps ports.RuntimePorts, input ports.CancelSteerInput) (ports.CancelSteerResult, error) {
	all, done, err := loadInbox(ctx, deps, input.ThreadID)
	if err != nil {
		return ports.CancelSteerResult{}, err
	}
	var item *InboxItem
	for i := range all {
		if all[i].Kind == inboxMessage && all[i].ID == input.MessageID {
			item = &all[i]
			break
		}
	}
	if item == nil {
		return ports.CancelSteerResult{Accepted: false, Error: "Message not found"}, nil
	}
	// Only a message still waiting can be taken back. One a run took, or one
	// already taken back, is refused here: its claim may look stale once a
	// newer run is the current one, and must not be claimed again.
	switch done[input.MessageID] {
	case "MESSAGE_UNQUEUED":
		return ports.CancelSteerResult{Accepted: false, Error: "This message was already cancelled"}, nil
	case "MESSAGE_STEERED":
		return ports.CancelSteerResult{Accepted: false, Error: "The run has already taken this message"}, nil
	}
	current, err := CurrentRunID(ctx, deps, input.ThreadID)
	if err != nil {
		return ports.CancelSteerResult{}, err
	}
	won, holder, err := unqueueMessage(ctx, deps, input.ThreadID, *item, "cancelled", current)
	if err != nil {
		return ports.CancelSteerResult{}, err
	}
	if !won {
		if holder == "cancelled" {
			return ports.CancelSteerResult{Accepted: false, Error: "This message was already cancelled"}, nil
		}
		return ports.CancelSteerResult{Accepted: false, Error: "The run has already taken this message"}, nil
	}
	if item.Mode == ports.SteerModeInterrupt {
		// With no other interrupt waiting, the run must not cut a call for
		// nothing. Best-effort: a cut with nothing to take only costs a step.
		if err := dropInterrupt(ctx, deps, input.ThreadID); err != nil {
			Logger(deps).Warn("interrupt not withdrawn after a cancel", "thread", input.ThreadID, "err", err)
		}
	}
	return ports.CancelSteerResult{Accepted: true}, nil
}

// dropInterrupt clears the interrupt key when no interrupt-mode message
// waits. The key is read before the inbox, and only that value is cleared:
// a steer's message is saved before its key is set, so an interrupt that
// came after the read keeps its key.
func dropInterrupt(ctx context.Context, deps ports.RuntimePorts, threadID string) error {
	nonce, found, err := deps.Kv.Get(ctx, InterruptKey(threadID))
	if err != nil || !found {
		return err
	}
	items, err := LoadInbox(ctx, deps, threadID)
	if err != nil {
		return err
	}
	for _, it := range items {
		if it.Kind == inboxMessage && it.Mode == ports.SteerModeInterrupt {
			return nil
		}
	}
	_, err = deps.Kv.DelIfValue(ctx, InterruptKey(threadID), nonce)
	return err
}

// billingPublisher is the PublishEvent a BillingCheck gets: the app's own
// events on the thread.
func billingPublisher(deps ports.RuntimePorts, threadID string) func(ctx context.Context, typ string, payload any, durable bool) (ports.AgentEvent, error) {
	return func(ctx context.Context, typ string, payload any, durable bool) (ports.AgentEvent, error) {
		return PublishEvent(ctx, deps, threadID, typ, payload, PublishOptions{Durable: durable})
	}
}

// Steering is one segment's interrupt state, for the main loop only. The
// segment's poll calls interrupt when it sees the interrupt key. A model
// call that is still talking is cut at once; once its tools run, or with no
// call in flight, the loop takes the inbox at the next step boundary.
type Steering struct {
	mu         sync.Mutex
	cancelStep context.CancelFunc
	pending    bool
	// seen is the last interrupt nonce acted on, so one interrupt cuts once.
	seen string
	cut  bool
}

// interrupt acts on an interrupt nonce, once.
func (s *Steering) interrupt(nonce string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if nonce == s.seen {
		return
	}
	s.seen = nonce
	if s.cancelStep != nil {
		s.cut = true
		s.cancelStep()
		return
	}
	s.pending = true
}

// stepContext is the context one model call runs under, so an interrupt can
// cut it. done ends it once the call is over.
func (s *Steering) stepContext(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	s.mu.Lock()
	s.cancelStep, s.cut = cancel, false
	s.mu.Unlock()
	return ctx, func() {
		s.mu.Lock()
		s.cancelStep = nil
		s.mu.Unlock()
		cancel()
	}
}

// toolsStarted disarms the cut: the model is done talking and the step's
// tools run now. An interrupt from here waits for the step boundary, so a
// cut never drops tool work or runs a tool twice.
func (s *Steering) toolsStarted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelStep = nil
}

// wasCut reports whether an interrupt cut the last call.
func (s *Steering) wasCut() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cut
}

// takePending reports whether an interrupt came while no call was in
// flight, and clears it.
func (s *Steering) takePending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.pending
	s.pending = false
	return p
}

// markTaken notes the inbox was taken with this interrupt nonce in place,
// so the poll does not act on it again.
func (s *Steering) markTaken(nonce string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if nonce != "" {
		s.seen = nonce
	}
	s.pending = false
}

// steerDecision says whether waiting messages let a parked run go on (§8):
// each open park that can detach is detached; in interrupt mode each other
// main-agent park is skipped (closed). A queue-mode message waits for a park
// that cannot detach, and any message waits for a subagent's park, so then
// nothing happens. readiness is verdictReady's answer for each park in open.
func steerDecision(open []PendingHitl, readiness []string, inbox []InboxItem) (act bool, detach, skip []PendingHitl) {
	messages, interrupt := 0, false
	for _, it := range inbox {
		if it.Kind == inboxMessage {
			messages++
			interrupt = interrupt || it.Mode == ports.SteerModeInterrupt
		}
	}
	if messages == 0 {
		return false, nil, nil
	}
	for i, p := range open {
		if readiness[i] != "open" {
			continue // answered or expired: the resume settles it
		}
		switch {
		case canDetach(p):
			detach = append(detach, p)
		case interrupt && mainAgentPark(p):
			skip = append(skip, p)
		default:
			// A queue-mode message waits for this park; any message waits
			// for a subagent's park, which an interrupt never closes.
			return false, nil, nil
		}
	}
	if len(detach) == 0 && len(skip) == 0 {
		return false, nil, nil
	}
	return true, detach, skip
}

// mainAgentPark reports whether the main agent raised the park itself, not
// a subagent under it. Only such a park can be detached or skipped.
func mainAgentPark(p PendingHitl) bool {
	return p.AgentID == "" && len(p.Frames) == 0 && p.Nested == nil && !p.Landed
}

// readinessOf is verdictReady for each park.
func readinessOf(ctx context.Context, deps ports.RuntimePorts, open []PendingHitl) ([]string, error) {
	readiness, _, err := parkStates(ctx, deps, open)
	return readiness, err
}

// Steer markers. Before a segment lets go of a park (detach) or closes it
// (skip), it writes a marker to the park's answer key (see claimPark), so
// an answer cannot land at the same moment. A marker is not an answer.
const (
	steerDetach = "detach"
	steerSkip   = "skip"
)

// steerMarkerValue is the marker for an action, as stored.
func steerMarkerValue(action string) string { return `{"steered":"` + action + `"}` }

// steerMarker reads a steer marker from an answer key's value.
func steerMarker(raw string) (string, bool) {
	var m struct {
		Steered string `json:"steered"`
	}
	if raw == "" || json.Unmarshal([]byte(raw), &m) != nil {
		return "", false
	}
	if m.Steered == steerDetach || m.Steered == steerSkip {
		return m.Steered, true
	}
	return "", false
}

// parkStates reads each park's answer key once: its readiness (see
// verdictReady), and the steer marker on it when the park is still open
// (a segment claimed it and died before it acted), or when it is past its
// deadline with a detach marker and an answer already queued.
func parkStates(ctx context.Context, deps ports.RuntimePorts, open []PendingHitl) (readiness, markers []string, err error) {
	readiness, markers = make([]string, len(open)), make([]string, len(open))
	for i, p := range open {
		raw, found := "", false
		if !p.Landed {
			if raw, found, err = deps.Kv.Get(ctx, HitlKey(p.ToolCallID)); err != nil {
				return nil, nil, err
			}
		}
		readiness[i] = readinessFrom(p, raw, found, deps.Config)
		action, marked := steerMarker(raw)
		if !marked {
			continue
		}
		if readiness[i] == "open" {
			markers[i] = action
			continue
		}
		// Past its deadline, a marked park times out, unless it was being
		// detached and its answer is already queued as the job's result:
		// then the detach is finished, so the model does not get both a
		// timeout and the result.
		if readiness[i] == "expired" && action == steerDetach {
			_, answered, err := deps.Kv.Get(ctx, HitlDetachedKey(p.ToolCallID))
			if err != nil {
				return nil, nil, err
			}
			if answered {
				markers[i] = action
			}
		}
	}
	return readiness, markers, nil
}

// claimPark writes the steer marker for action to a park's answer key. It
// reports false when an answer got there first: the park is answered, so it
// settles the normal way instead.
func claimPark(ctx context.Context, deps ports.RuntimePorts, p PendingHitl, action string) (bool, error) {
	return deps.Kv.Set(ctx, HitlKey(p.ToolCallID), steerMarkerValue(action), ports.SetOptions{
		Expiry: max(time.Until(p.Deadline(deps.Config)), time.Minute), OnlyIfNotExists: true,
	})
}

// steerPark detaches or skips one park the segment has claimed.
func steerPark(ctx context.Context, deps ports.RuntimePorts, threadID, runID string, p PendingHitl, action string) error {
	if action == steerDetach {
		return detachPark(ctx, deps, threadID, runID, p)
	}
	return skipPark(ctx, deps, threadID, p)
}

// steerParked lets a parked run go of the parks its waiting messages pass
// (see steerDecision), in the segment that holds the lock. Each park is
// claimed first (see claimPark); one an answer got to first is left to
// settle as answered. A park that already holds a marker gets that same
// action again. It returns the parks still open, read again: the detached
// and closed ones have results now.
func steerParked(ctx context.Context, deps ports.RuntimePorts, threadID, runID string, open []PendingHitl) ([]PendingHitl, error) {
	readiness, markers, err := parkStates(ctx, deps, open)
	if err != nil {
		return nil, err
	}
	acted := false
	var rest []PendingHitl
	var restReadiness []string
	for i, p := range open {
		if markers[i] == "" {
			rest, restReadiness = append(rest, p), append(restReadiness, readiness[i])
			continue
		}
		if err := steerPark(ctx, deps, threadID, runID, p, markers[i]); err != nil {
			return nil, err
		}
		acted = true
	}
	if _, found, err := deps.Kv.Get(ctx, InboxKey(threadID)); err != nil {
		return nil, err
	} else if found {
		inbox, err := LoadInbox(ctx, deps, threadID)
		if err != nil {
			return nil, err
		}
		if act, detach, skip := steerDecision(rest, restReadiness, inbox); act {
			acted = true
			for _, step := range []struct {
				parks  []PendingHitl
				action string
			}{{detach, steerDetach}, {skip, steerSkip}} {
				for _, p := range step.parks {
					won, err := claimPark(ctx, deps, p, step.action)
					if err != nil {
						return nil, err
					}
					if !won {
						continue // answered first: it settles as answered
					}
					if err := steerPark(ctx, deps, threadID, runID, p, step.action); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	if !acted {
		return open, nil
	}
	return LoadOpenHitls(ctx, deps, threadID)
}

// wakeCanAct reports whether a wake job on a parked run can change
// anything: every open park is ready (the run resumes), a park holds a
// steer marker (its action is redone), or a waiting message lets the run go
// of some parks. When none holds, the wake ends at once: no billing check,
// no segment.
func wakeCanAct(ctx context.Context, deps ports.RuntimePorts, threadID string) (bool, error) {
	open, err := LoadOpenHitls(ctx, deps, threadID)
	if err != nil {
		return false, err
	}
	readiness, markers, err := parkStates(ctx, deps, open)
	if err != nil {
		return false, err
	}
	allReady := true
	for i := range open {
		if markers[i] != "" {
			return true, nil
		}
		allReady = allReady && readiness[i] != "open"
	}
	if allReady {
		return true, nil
	}
	if _, found, err := deps.Kv.Get(ctx, InboxKey(threadID)); err != nil || !found {
		return false, err
	}
	inbox, err := LoadInbox(ctx, deps, threadID)
	if err != nil {
		return false, err
	}
	act, _, _ := steerDecision(open, readiness, inbox)
	return act, nil
}

// messageWaiting reports whether a steer message waits in the inbox.
func messageWaiting(ctx context.Context, deps ports.RuntimePorts, threadID string) (bool, error) {
	if _, found, err := deps.Kv.Get(ctx, InboxKey(threadID)); err != nil || !found {
		return false, err
	}
	items, err := LoadInbox(ctx, deps, threadID)
	if err != nil {
		return false, err
	}
	for _, it := range items {
		if it.Kind == inboxMessage {
			return true, nil
		}
	}
	return false, nil
}

// inboxLook is the inbox's part of the look a segment takes after it let go
// of the lock (§9): an item that came too late for the run's last take must
// still reach a run. A parked run that the items can move on is poked; an
// ended one starts a new run from the inbox, or its messages are unqueued.
func inboxLook(ctx context.Context, deps ports.RuntimePorts, agent *RegisteredAgent, input ExecuteInput) error {
	if input.RunID == "" {
		return nil // steering is off for a run with no id
	}
	hint, found, err := deps.Kv.Get(ctx, InboxKey(input.ThreadID))
	if err != nil || !found {
		return err
	}
	thread, err := deps.Storage.Threads.Get(ctx, input.ThreadID)
	if err != nil || thread == nil {
		return err
	}
	items, err := LoadInbox(ctx, deps, input.ThreadID)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		_, err := deps.Kv.DelIfValue(ctx, InboxKey(input.ThreadID), hint)
		return err
	}
	current, err := CurrentRunID(ctx, deps, input.ThreadID)
	if err != nil {
		return err
	}
	if items, err = unclaimed(ctx, deps, items, current); err != nil || len(items) == 0 {
		return err
	}
	messages := 0
	for _, it := range items {
		if it.Kind == inboxMessage {
			messages++
		}
	}
	switch thread.State {
	case ports.StateWaitingForInput:
		// Only this job's own run: an older job's look leaves a newer run alone.
		if current != input.RunID {
			return nil
		}
		open, err := LoadOpenHitls(ctx, deps, input.ThreadID)
		if err != nil {
			return err
		}
		readiness, err := readinessOf(ctx, deps, open)
		if err != nil {
			return err
		}
		if act, _, _ := steerDecision(open, readiness, items); act {
			return poke(ctx, deps, input.ThreadID, current, nil, agent.Name)
		}
	case ports.StateCompleted:
		if messages > 0 || deps.Config.DetachedResults == ports.DetachedResultsWake {
			return startFromInbox(ctx, deps, agent, input)
		}
	case ports.StateCancelled:
		return unqueueMessages(ctx, deps, input.ThreadID, "stopped")
	case ports.StateFailed:
		return unqueueMessages(ctx, deps, input.ThreadID, "failed")
	}
	// QUEUED or RUNNING: a dispatch, a retry or the lock holder takes them.
	return nil
}

// unclaimed keeps the items nobody holds. One the current run claimed and
// never marked done (it died part way) is that run's to take again; starting
// a new run for it would start one for ever. One an older run claimed is
// free again (see staleClaim): a new run can take it.
func unclaimed(ctx context.Context, deps ports.RuntimePorts, items []InboxItem, current string) ([]InboxItem, error) {
	var out []InboxItem
	for _, it := range items {
		holder, claimed, err := deps.Kv.Get(ctx, InboxClaimKey(it.ID))
		if err != nil {
			return nil, err
		}
		if !claimed || staleClaim(holder, "", current) {
			out = append(out, it)
		}
	}
	return out, nil
}

// startFromInbox starts a new run that answers what waits in the inbox,
// with the ended run's ticket. A run already under way takes the items
// itself. Any other refusal unqueues the waiting messages with its reason.
func startFromInbox(ctx context.Context, deps ports.RuntimePorts, agent *RegisteredAgent, input ExecuteInput) error {
	res, err := run(ctx, deps, agent, ports.RunInput{
		ThreadID: input.ThreadID, Model: input.Model, State: input.State, TokenBudget: input.TokenBudget,
		CostBudgetMicros: input.CostBudgetMicros, ProviderOptions: input.ProviderOptions,
		MaxSteps: input.MaxSteps, PartitionKey: input.PartitionKey,
	}, runOptions{fromInbox: true})
	if err != nil || res.Accepted || res.Reason == ports.RefusedActiveRun {
		return err
	}
	reason := res.Reason
	if reason == "" {
		reason = "failed"
	}
	Logger(deps).Info("run from the inbox refused; waiting messages unqueued", "thread", input.ThreadID, "reason", reason, "error", res.Error)
	return unqueueMessages(ctx, deps, input.ThreadID, reason)
}
