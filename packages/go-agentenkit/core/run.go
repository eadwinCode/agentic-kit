package core

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// DefaultModel is used when neither the run input nor the spec names one.
const DefaultModel = "gpt-4o"

// capText keeps a recorded value small (§2.9).
func capText(text string, limit int) string {
	if limit > 0 && len([]rune(text)) > limit {
		return string([]rune(text)[:limit]) + "…"
	}
	return text
}

// capRunState keeps a recorded run state small (§2.9): each value larger
// than the cap is stored as a cut string, so a host cannot fill the
// operational store through it, while the small keys a listing needs (a
// tenant, a project) survive intact.
func capRunState(state ports.AgentRunState, limit int) ports.AgentRunState {
	if state == nil || limit <= 0 {
		return state
	}
	out := make(ports.AgentRunState, len(state))
	for k, v := range state {
		b, err := json.Marshal(v)
		if err != nil || len([]rune(string(b))) <= limit {
			out[k] = v
			continue
		}
		out[k] = capText(string(b), limit)
	}
	return out
}

// IsActive reports whether a thread state means a run is under way: waiting
// for a worker, running, or parked on a human (§2.1).
func IsActive(state ports.ExecutionState) bool {
	return state == ports.StateQueued || state == ports.StateRunning || state == ports.StateWaitingForInput
}

// Run is the §5.1 behavior: heal orphans → billing pre-check (§4) → persist
// the user message → state QUEUED (hot + durable) → enqueue on the dispatch
// queue (§2.8). It accepts no execution responsibility whatsoever; the queue
// does the rest, and the job dispatches back to THIS handle. The worker that
// picks the job up moves the thread to RUNNING.
func Run(ctx context.Context, deps ports.RuntimePorts, agent *RegisteredAgent, input ports.RunInput) (ports.RunResult, error) {
	return run(ctx, deps, agent, input, runOptions{})
}

// runOptions are run's own options, beyond what a caller sends.
type runOptions struct {
	// fromInbox starts a run that answers what waits in the inbox.
	fromInbox bool
	// parentRunID and depth link a session's run record to the run that
	// started it.
	parentRunID string
	depth       int
}

// run is Run. fromInbox starts a run that answers what waits in the thread's
// inbox (see inboxLook): it has no prompt of its own, so no user turn is
// appended at dispatch; its segment start takes the inbox instead.
func run(ctx context.Context, deps ports.RuntimePorts, agent *RegisteredAgent, input ports.RunInput, opts runOptions) (result ports.RunResult, runErr error) {
	fromInbox := opts.fromInbox
	if fromInbox {
		input.Prompt, input.Attachments, input.EditMessageID, input.IfActive = "", nil, "", ""
	}
	if input.IfActive != "" && input.IfActive != ports.SteerModeQueue && input.IfActive != ports.SteerModeInterrupt {
		return ports.RunResult{Accepted: false, ThreadID: input.ThreadID, Error: `IfActive must be "", "queue" or "interrupt"`, Reason: ports.RefusedBadInput}, nil
	}
	// Checked before a new chat gets its thread, so a bad mode leaves none.
	if input.ApprovalMode != "" && !input.ApprovalMode.Valid() {
		return ports.RunResult{Accepted: false, ThreadID: input.ThreadID, Error: approvalModeError, Reason: ports.RefusedBadInput}, nil
	}
	// Model resolution order (§3.1): run input → spec default → DefaultModel
	model := input.Model
	if model == "" {
		model = agent.Spec.Model
	}
	if model == "" {
		model = DefaultModel
	}

	threadID := input.ThreadID
	if threadID == "" {
		created, err := deps.Storage.Threads.Create(ctx, ports.ThreadInit{Model: model})
		if err != nil {
			return ports.RunResult{}, err
		}
		threadID = created.ID
	}
	refuse := func(msg string) (ports.RunResult, error) {
		return ports.RunResult{Accepted: false, ThreadID: threadID, Error: msg}, nil
	}
	refuseFor := func(reason, msg string) (ports.RunResult, error) {
		return ports.RunResult{Accepted: false, ThreadID: threadID, Error: msg, Reason: reason}, nil
	}

	// Heal an orphaned HITL wait first (§2.5)
	if _, err := ReclaimIfOrphaned(ctx, deps, threadID); err != nil {
		return ports.RunResult{}, err
	}

	state, _, err := deps.Kv.Get(ctx, StateKey(threadID))
	if err != nil {
		return ports.RunResult{}, err
	}
	thread, err := deps.Storage.Threads.Get(ctx, threadID)
	if err != nil {
		return ports.RunResult{}, err
	}
	if thread == nil {
		return refuse("Thread not found")
	}
	initialState := thread.State
	if IsActive(ports.ExecutionState(state)) || IsActive(thread.State) {
		// An edit cannot be steered: it rewrites turns the run is using.
		if input.IfActive == "" || input.EditMessageID != "" {
			return refuseFor(ports.RefusedActiveRun, "Thread has an active run")
		}
		// The mode first: written after the steer, a failed write would
		// answer an error for a prompt that is already queued, and a retry
		// would queue it twice.
		if input.ApprovalMode != "" {
			if err := setApprovalMode(ctx, deps, threadID, input.ApprovalMode); err != nil {
				return ports.RunResult{}, err
			}
		}
		steered, err := Steer(ctx, deps, agent, ports.SteerInput{
			ThreadID: threadID, Prompt: input.Prompt, Attachments: input.Attachments, Mode: input.IfActive,
			ClientMessageID: input.ClientMessageID, State: input.State,
		})
		if err != nil {
			return ports.RunResult{}, err
		}
		return ports.RunResult{
			Accepted: steered.Accepted, ThreadID: threadID, RunID: steered.RunID, State: thread.State,
			Error: steered.Error, Reason: steered.Reason, Steered: true, MessageID: steered.MessageID,
		}, nil
	}

	// Billing pre-execution check (§4), a user-injected hook. A refusal is
	// published on the thread as well as returned, so every client on the
	// thread sees it. It is live only: no run exists yet, and a user who
	// keeps pressing Send must not grow the thread by a row each time.
	if deps.Config.BillingPreCheck != nil {
		check := ports.BillingCheck{
			ThreadID: threadID, State: input.State, Stage: ports.BillingAtDispatch,
			PublishEvent: billingPublisher(deps, threadID),
		}
		if err := deps.Config.BillingPreCheck(ctx, check); err != nil {
			_ = PublishNotice(ctx, deps, threadID, "RUN_REFUSED", map[string]any{"reason": "billing", "error": err.Error()})
			return refuseFor(ports.RefusedBilling, err.Error())
		}
	}

	// Overload check (§2.8), BEFORE anything is written: a queue at its
	// depth cap refuses the run outright, the thread stays as it was, and
	// the caller can say "try again shortly". Only new work is refused here;
	// a retry, a resume or an expiry belongs to a run already under way and
	// always goes in.
	if deps.Config.MaxQueueDepth > 0 {
		stats, err := deps.Queue.Stats(ctx)
		if err != nil && !errors.Is(err, ports.ErrUnsupported) {
			return ports.RunResult{}, err
		}
		if err == nil && stats.Ready >= deps.Config.MaxQueueDepth {
			Logger(deps).Warn("run refused: queue full", "thread", threadID, "ready", stats.Ready, "maxQueueDepth", deps.Config.MaxQueueDepth)
			_ = PublishNotice(ctx, deps, threadID, "RUN_REFUSED", map[string]any{"reason": ports.RefusedQueueFull, "error": ports.ErrQueueFull.Error()})
			return refuseFor(ports.RefusedQueueFull, "The assistant is busy right now. Try again shortly.")
		}
	}

	// A new run on an ended session's thread reopens the session (it is not a
	// plain chat): the session's own agent runs, linked and billed to the
	// main thread. StartSession's own first run names its parent and skips
	// this.
	// An inbox run (a message that waited for the last run to end) carries
	// the session on too.
	var resume *sessionResume
	if opts.parentRunID == "" {
		r, reason, msg, err := prepareSessionResume(ctx, deps, agent, threadID)
		if err != nil {
			return ports.RunResult{}, err
		}
		if reason != "" {
			return refuseFor(reason, msg)
		}
		if r != nil {
			resume = r
			agent = r.agent
			opts.parentRunID, opts.depth = r.link.ParentRunID, r.link.Depth
			// The session carries on as it ran first: its own model and
			// budgets, not the caller's (a main agent, or a UI's model picker).
			l := r.link
			model = l.Model
			if model == "" {
				model = agent.Spec.Model
			}
			if model == "" {
				model = DefaultModel
			}
			input.Model = model
			if input.TokenBudget == 0 {
				input.TokenBudget = l.TokenBudget
			}
			if input.CostBudgetMicros == 0 {
				input.CostBudgetMicros = l.CostBudgetMicros
			}
			if len(input.ProviderOptions) == 0 {
				input.ProviderOptions = l.ProviderOptions
			}
		}
	}

	// A caller-named run (§2.1) is checked before anything is written: a
	// reused id must refuse, never resend.
	if input.RunID != "" {
		existing, err := deps.Admin.Runs().Get(ctx, input.RunID)
		if err != nil {
			return ports.RunResult{}, err
		}
		if existing != nil {
			return refuse("Run id already used")
		}
	}
	if input.MaxSteps < 0 {
		return refuse("maxSteps must be zero or a positive number")
	}
	// A run may cap itself below the config, never above it.
	maxSteps := input.MaxSteps
	if maxSteps > deps.Config.MaxSteps {
		maxSteps = deps.Config.MaxSteps
	}

	// Edit + resend (§5.1): the edited turn and everything it led to are
	// dropped, then the new text is appended in its place. Only a user turn
	// may be edited: cutting from anywhere else can strip a tool result off
	// the assistant tool-call that produced it.
	if input.EditMessageID != "" {
		// Only the main agent's turns are editable (§2.7)
		history, err := deps.Storage.Messages.List(ctx, threadID, ports.MainAgent)
		if err != nil {
			return ports.RunResult{}, err
		}
		var target *ports.MessageDTO
		for i := range history {
			if history[i].ID == input.EditMessageID {
				target = &history[i]
				break
			}
		}
		if target == nil {
			return refuse("Message not found")
		}
		if target.Role != ports.RoleUser {
			return refuse("Only a user message can be edited")
		}
	}

	// Claim durable state before changing history. Only the winning send can
	// append a message or dispatch a job, even when the hot cache is missing.
	runID := input.RunID
	if runID == "" {
		runID = NewID()
	}
	previousRunID, err := CurrentRunID(ctx, deps, threadID)
	if err != nil {
		return ports.RunResult{}, err
	}
	// The thread now belongs to this run: every later state change names it,
	// so a run that is stopped or replaced can never move the thread (§3.4).
	admitted, err := Transition(ctx, deps, threadID, StateChange{
		From: []ports.ExecutionState{initialState}, To: ports.StateQueued, NewRunID: runID, Model: model,
	})
	if err != nil {
		return ports.RunResult{}, err
	}
	if !admitted {
		return refuseFor(ports.RefusedActiveRun, "Thread has an active run")
	}
	installed := false
	resumeMarked := false
	defer func() {
		if runErr == nil {
			return
		}
		original := runErr.Error()
		var prior *string
		if !installed {
			prior = &previousRunID
		}
		cleanupErr := failDispatch(context.WithoutCancel(ctx), deps, threadID, runID, model, original, prior)
		// The session was marked as carried on, but its run never got
		// queued: end it, so it does not stay "running".
		if resumeMarked {
			finishSession(context.WithoutCancel(ctx), deps, threadID, runID, ports.StateFailed, original, nil)
		}
		runErr = errors.Join(runErr, cleanupErr)
		result = ports.RunResult{Accepted: false, ThreadID: threadID, RunID: runID, Error: original}
		if errors.Is(runErr, ports.ErrQueueFull) {
			result.Reason = ports.RefusedQueueFull
		}
	}()
	if _, err := ClaimRunAs(ctx, deps, threadID, runID); err != nil {
		return ports.RunResult{}, err
	}
	installed = true
	// Before the job is queued, so the worker finds the link naming this run.
	// The run's durable record opens here (§2.9), QUEUED: no worker has it
	// yet. The record remembers when it was enqueued, so the wait is visible
	// while it lasts and measurable once it ends.
	enqueuedAt := time.Now()
	rec := ports.NewRunRecord{
		ID: runID, ThreadID: threadID, Agent: agent.Name, Model: model,
		State: ports.StateQueued, EnqueuedAt: &enqueuedAt,
		CostBudgetMicros: input.CostBudgetMicros, MaxSteps: maxSteps,
		ParentRunID: opts.parentRunID, Depth: opts.depth,
	}
	start := &ports.ThreadStart{RunID: runID, Agent: agent.Name, Model: model, At: enqueuedAt}
	if deps.Config.RecordPayloads {
		rec.Prompt = capText(input.Prompt, deps.Config.PayloadCapChars)
		if input.TokenBudget > 0 {
			rec.TokenBudget = ports.Ptr(input.TokenBudget)
		}
		rec.RunState = capRunState(input.State, deps.Config.PayloadCapChars)
		rec.ProviderOptions = providerOptionsFor(deps, agent, input)
		start.Prompt, start.TokenBudget, start.State, start.ProviderOptions = rec.Prompt, rec.TokenBudget, rec.RunState, rec.ProviderOptions
	}
	if _, err := deps.Admin.Runs().Start(ctx, rec); err != nil {
		return ports.RunResult{}, err
	}
	if active, err := dispatchActive(ctx, deps, threadID, runID); err != nil {
		return ports.RunResult{}, err
	} else if !active {
		return refuse("Run was stopped before dispatch")
	}

	if input.EditMessageID != "" {
		if _, err := deps.Storage.Messages.DeleteFrom(ctx, threadID, input.EditMessageID); err != nil {
			return ports.RunResult{}, err
		}
		// Other clients are showing turns that no longer exist (§2.2).
		if _, err := Publish(ctx, deps, threadID, "MESSAGES_DROPPED", map[string]any{"fromMessageId": input.EditMessageID}); err != nil {
			return ports.RunResult{}, err
		}
	}

	// A run from the inbox has no turn of its own: its segment start takes
	// the inbox's.
	if !fromInbox {
		userMessage, err := deps.Storage.Messages.Append(ctx, threadID, ports.NewMessage{
			Role: ports.RoleUser, Content: inputContent(ctx, input.Prompt, input.Attachments),
		})
		if err != nil {
			return ports.RunResult{}, err
		}
		// The user's turn goes on the bus like everything else (§2.2). Without
		// it a second client watching the same thread sees the reply stream in
		// with no question in front of it.
		if err := publishAppended(ctx, deps, threadID, userMessage, input.ClientMessageID); err != nil {
			return ports.RunResult{}, err
		}
	}

	if active, err := dispatchActive(ctx, deps, threadID, runID); err != nil {
		return ports.RunResult{}, err
	} else if !active {
		return refuse("Run was stopped before dispatch")
	}
	// A durable run boundary lets reconnecting clients distinguish this
	// turn's in-flight chunks from earlier completed turns. It names the run
	// and when it was accepted; the worker that picks it up publishes
	// RUNNING with the moment work started, so a client's clock measures
	// work, not waiting.
	if _, err := Publish(ctx, deps, threadID, "STATE_CHANGE", map[string]any{
		"state": ports.StateQueued, "runId": runID, "enqueuedAt": enqueuedAt,
	}); err != nil {
		return ports.RunResult{}, err
	}

	// What started the thread (§2.9), recorded once: the first dispatched
	// run's parameters. A later run never overwrites it. Observability must
	// never fail a run, so this is best-effort.
	_ = deps.Admin.Threads().Upsert(ctx, ports.NewAdminThread{ID: threadID, State: ports.StateQueued, Model: model, StartedWith: start})

	// A mode sent with the run is the thread's from now on. Written before
	// the job exists, so the run's first call already follows it.
	if input.ApprovalMode != "" {
		if err := setApprovalMode(ctx, deps, threadID, input.ApprovalMode); err != nil {
			return ports.RunResult{}, err
		}
	}
	if active, err := dispatchActive(ctx, deps, threadID, runID); err != nil {
		return ports.RunResult{}, err
	} else if !active {
		return refuse("Run was stopped before dispatch")
	}
	// Last, just before the job is queued: the worker must find the link
	// naming this run, and a run refused before here leaves the session as
	// it was.
	if resume != nil {
		if err := markSessionResumed(ctx, deps, threadID, resume, runID); err != nil {
			return ports.RunResult{}, err
		}
		resumeMarked = true
	}
	if err := EnqueueJob(ctx, deps, ports.RunJob{
		ThreadID: threadID, RunID: runID, Model: model, Agent: agent.Name,
		Kind: ports.JobDispatch, PartitionKey: input.PartitionKey,
		EnqueuedAt: enqueuedAt.UnixMilli(), DispatchedAt: enqueuedAt.UnixMilli(),
		// Persisted on the ticket so a worker, or a resume after an approval,
		// hours later, in another process, rehydrates the same state (§2.10).
		State: input.State, TokenBudget: input.TokenBudget,
		CostBudgetMicros: input.CostBudgetMicros, ProviderOptions: input.ProviderOptions,
		MaxSteps: maxSteps,
	}, nil); err != nil {
		return ports.RunResult{}, err
	}
	return ports.RunResult{Accepted: true, ThreadID: threadID, RunID: runID, State: ports.StateQueued}, nil
}

// A stop can arrive while the request is still preparing its dispatch.
func dispatchActive(ctx context.Context, deps ports.RuntimePorts, threadID, runID string) (bool, error) {
	current, err := CurrentRunID(ctx, deps, threadID)
	if err != nil {
		return false, err
	}
	thread, err := deps.Storage.Threads.Get(ctx, threadID)
	if err != nil {
		return false, err
	}
	if current == runID && thread != nil && thread.State == ports.StateQueued {
		return true, nil
	}
	recordStoppedRun(ctx, deps, runID, time.Now())
	if current == runID && thread != nil && thread.State == ports.StateCancelled {
		_, err = deps.Kv.Set(ctx, StateKey(threadID), string(ports.StateCancelled), ports.SetOptions{Expiry: ThreadKeyTTL})
	}
	return false, err
}

// A dispatch rejected by the queue must release the thread for another run.
// Conditional cleanup cannot replace a cancellation or a newer admission.
func failDispatch(ctx context.Context, deps ports.RuntimePorts, threadID, runID, model, reason string, previousRunID *string) error {
	current, err := CurrentRunID(ctx, deps, threadID)
	if err != nil {
		return err
	}
	if current != runID && (previousRunID == nil || current != *previousRunID) {
		return nil
	}
	changed, err := Transition(ctx, deps, threadID, StateChange{
		From: []ports.ExecutionState{ports.StateQueued}, To: ports.StateFailed, RunID: runID, Model: model,
	})
	if err != nil || !changed {
		return err
	}
	endedAt := closeRunRecord(ctx, deps, runID, FinalizeInput{State: ports.StateFailed, StopReason: "failed", Error: reason})
	_, err = Publish(ctx, deps, threadID, "STATE_CHANGE", map[string]any{
		"state": ports.StateFailed, "stopReason": "failed", "runId": runID, "error": reason, "endedAt": endedAt,
	})
	return err
}

// runStatePayload is a non-terminal STATE_CHANGE: the state, the run it
// belongs to, and when that run started, read off its record. Every
// STATE_CHANGE names its run, so a client keeps one timer per run and never
// refetches history to find its start.
func runStatePayload(ctx context.Context, deps ports.RuntimePorts, state ports.ExecutionState, runID string) map[string]any {
	p := map[string]any{"state": state}
	if runID == "" {
		return p
	}
	p["runId"] = runID
	if rec, err := deps.Admin.Runs().Get(ctx, runID); err == nil && rec != nil {
		p["startedAt"] = rec.StartedAt
	}
	return p
}

// providerOptionsFor is the provider options a run is dispatched with (§3.1):
// config → spec → input, each winning over the one before, per provider
// namespace. Nil when no level sets any, so the column stays empty.
func providerOptionsFor(deps ports.RuntimePorts, agent *RegisteredAgent, input ports.RunInput) ports.ProviderOptions {
	merged := ports.MergeProviderOptions(
		ports.MergeProviderOptions(deps.Config.ProviderOptions, agent.Spec.ProviderOptions), input.ProviderOptions)
	if len(merged) == 0 {
		return nil
	}
	return merged
}
