package ports

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/zendev-sh/goai"
	"github.com/zendev-sh/goai/provider"
)

// RuntimePorts is the ports bundle: everything in core receives this and
// nothing else.
//
// Storage is the caller's implementation with THIS run's context already
// bound (§2.10). Admin is the platform's own operational store (§2.9).
type RuntimePorts struct {
	Storage BoundStorage
	Admin   AdminStore
	Bus     EventBus
	Queue   Queue
	Kv      Kv
	// Streams holds the run streams, one per segment; nil writes none.
	Streams RunStreams
	// ResolveModel is user-provided model resolution (§3.3): models can live
	// in any shape on the consumer side; the platform only sees ResolvedModel.
	ResolveModel func(modelName string) (ResolvedModel, error)
	// Pricer puts a price on every model call before its usage row is
	// stored (§4). Nil stores every row unpriced.
	Pricer Pricer
	// CheckTokenBudgetExhausted says whether a run has spent its token
	// budget, after every step (§2.1). Nil uses the default, which checks
	// TokenBudget.
	CheckTokenBudgetExhausted CheckTokenBudgetExhaustedFunc
	// CheckCostBudgetExhausted says whether a run has spent its money
	// budget, after every step (§4). Nil uses the default, which checks
	// CostBudgetMicros.
	CheckCostBudgetExhausted CheckCostBudgetExhaustedFunc
	// Log is where the platform reports what it could not do without
	// failing the run, such as a usage row it failed to store.
	Log    *slog.Logger
	Config AgentConfig
	// Tools are the adapters behind the built-in tools.
	Tools BuiltinToolPorts
}

// Pricer turns one model call into money (§4). The runtime calls it after
// every call, before the usage row is stored, so cost is part of the row
// rather than something a reader has to work out later.
//
// It runs on the run's own path: keep it fast and side-effect free. A price
// list lookup is the intended shape; a network call is not.
type Pricer interface {
	// Price returns nil, nil when it cannot price this call. The row is then
	// stored unpriced, and in a Chain the next pricer gets its turn. An
	// error is logged and treated the same way: an unpriceable call must
	// never fail a run.
	Price(ctx context.Context, usage NewUsage) (*Cost, error)
}

// BudgetCheck is what a budget check is told after a step (§2.1, §4).
type BudgetCheck struct {
	// RunID is the DISPATCHED run the spend is billed to: a nested run is
	// checked against its parent's run (§4). Empty for a run dispatched
	// without one.
	RunID    string
	ThreadID string
	// AgentID is empty for the main run, the nested run's id otherwise.
	AgentID string
	State   AgentRunState
	// Step is the step that just finished. Text and ToolCalls are only set
	// with RecordPayloads.
	Step StepRecord
	// WillContinue is true when another step would follow if the check
	// says no. A check that does a costly read can skip it when this is
	// false: a run that ends here has nothing left to stop.
	WillContinue bool
	// Publish publishes a platform event on the run's thread. A check that
	// stops the run says why with it, as the defaults do:
	// TOKEN_BUDGET_EXHAUSTED or COST_BUDGET_EXHAUSTED. A failure is logged,
	// and it always returns nil.
	Publish func(ctx context.Context, eventType string, payload map[string]any) error
}

// TokenBudgetCheck is what a CheckTokenBudgetExhaustedFunc is told.
type TokenBudgetCheck struct {
	BudgetCheck
	// TokensUsed is what the run has used so far, nested runs included.
	TokensUsed int
	// TokenBudget is the run's cap; zero when it has none.
	TokenBudget int
	// Super is the default check, DefaultCheckTokenBudgetExhausted. Call it
	// with this same check to keep the token cap and add your own rule on
	// top. The loop always sets it; a check you build by hand, such as in a
	// test, must set it too.
	Super CheckTokenBudgetExhaustedFunc
}

// CostBudgetCheck is what a CheckCostBudgetExhaustedFunc is told.
type CostBudgetCheck struct {
	BudgetCheck
	// CostMicros is what the run has spent so far, in millionths of the
	// pricer's currency, nested runs included. Only priced calls count.
	CostMicros int64
	Currency   string
	// CostBudgetMicros is the run's cap; zero when it has none.
	CostBudgetMicros int64
	// Super is the default check, DefaultCheckCostBudgetExhausted. Call it
	// with this same check to keep the money cap and add your own rule on
	// top. The loop always sets it; a check you build by hand, such as in a
	// test, must set it too.
	Super CheckCostBudgetExhaustedFunc
}

// CheckTokenBudgetExhaustedFunc says whether a run has used up its tokens.
// The loop asks it after every step; true ends the run cleanly before the
// next step starts. An error or a panic is logged and read as false: a
// check that fails must never fail a run.
type CheckTokenBudgetExhaustedFunc func(ctx context.Context, check TokenBudgetCheck) (bool, error)

// CheckCostBudgetExhaustedFunc says whether a run has used up its money.
// The loop asks it after every step, after the token check; true ends the
// run cleanly before the next step starts, with stopReason cost_budget. An
// error or a panic is logged and read as false, so a host that wants to
// fail closed handles its own errors and returns true.
//
// Replace it to read a live balance that other runs spend at the same
// time. It runs on the run's own path, and nested runs call it from their
// own goroutines, so it must be safe to call at once: keep it to one read.
type CheckCostBudgetExhaustedFunc func(ctx context.Context, check CostBudgetCheck) (bool, error)

// PricerFunc adapts a plain function into a Pricer.
type PricerFunc func(ctx context.Context, usage NewUsage) (*Cost, error)

// Price implements Pricer.
func (f PricerFunc) Price(ctx context.Context, u NewUsage) (*Cost, error) { return f(ctx, u) }

// RuntimeOptions is what SetupAgentCore takes.
type RuntimeOptions struct {
	Storage Storage
	// Admin is where operational history goes (§2.9). Nil picks one from the
	// environment: Postgres when AGENTIC_KIT_ADMIN_DATABASE_URL is set, SQLite
	// on disk otherwise (both need a database/sql driver registered).
	Admin AdminStore
	Bus   EventBus
	Queue Queue
	Kv    Kv
	// Streams holds short-lived logs, one per run segment: where a run's
	// live events go. Nil keeps them in memory, which only this process can
	// read: fine for one process, not for web servers and workers that run
	// apart.
	Streams RunStreams
	// ResolveModel turns a registry key into a provider instance and a
	// context window.
	ResolveModel func(modelName string) (ResolvedModel, error)
	// Pricer prices every model call (§4). Nil records tokens only, and
	// every UsageTotals comes back with Unpriced above zero. See the
	// pricing package for the three that ship: a price table, a provider
	// receipt reader, and a chain of both.
	Pricer Pricer
	// CheckTokenBudgetExhausted says whether a run has spent its token
	// budget, after every step (§2.1). Nil uses
	// DefaultCheckTokenBudgetExhausted, which checks TokenBudget.
	CheckTokenBudgetExhausted CheckTokenBudgetExhaustedFunc
	// CheckCostBudgetExhausted says whether a run has spent its money
	// budget, after every step (§4). Nil uses
	// DefaultCheckCostBudgetExhausted, which checks CostBudgetMicros.
	CheckCostBudgetExhausted CheckCostBudgetExhaustedFunc
	// Log is where the platform reports what it could not do without
	// failing the run. Nil uses slog.Default().
	Log *slog.Logger
	// Config is nil for the defaults.
	Config *AgentConfig
	// Tools are the adapters behind the built-in tools: a search engine for
	// web_search, a page reader for web_fetch, a sandbox provider for the
	// tools that run commands. Only the tools you ask BuiltinTools for need
	// theirs.
	Tools BuiltinToolPorts
}

// RunInput starts a run.
type RunInput struct {
	// ThreadID is empty to create a fresh thread first (§3.2).
	ThreadID string
	Prompt   string
	// State is carried through this whole run (§2.10): every storage call,
	// every tool, every nested run. Persisted on the dispatch.
	State AgentRunState
	// EditMessageID: edit + resend (§5.1). Replace this user message with
	// Prompt and drop every message after it, then answer again.
	EditMessageID string
	// Model overrides the spec default; resolved via ResolveModel.
	Model string
	// TokenBudget overrides the spec / config default (§2.1 safety cap).
	TokenBudget int
	// CostBudgetMicros overrides the spec / config money cap (§4), in
	// millionths of the pricer's currency: 250_000 stops the run after
	// roughly $0.25. Needs a Pricer; without one nothing is ever priced and
	// the cap can never be reached.
	CostBudgetMicros int64
	// ProviderOptions merge over the spec default, per provider namespace.
	ProviderOptions ProviderOptions
	// RunID lets the caller name the run (§2.1). Empty mints one. A caller
	// that keys its own records (a workspace, a billing line) by run id can
	// open them before dispatch and know the worker will see the same id.
	// Reusing an id is refused, not silently re-run.
	RunID string
	// MaxSteps caps this run's round trips below the config's MaxSteps. Zero
	// keeps the config value; a larger value is clamped to it.
	MaxSteps int
	// ApprovalMode, when set, sets the thread's approval mode before the run
	// is queued, as HITLAPI.SetMode does: a new chat can start in a mode it
	// has no thread for yet. Empty leaves the thread's mode as it is.
	ApprovalMode ApprovalMode
	// Attachments are images the user sent with the prompt. They are stored
	// as image parts on the user message and reach the model natively.
	Attachments []Attachment
	// PartitionKey is the caller's tenant, written on the dispatch ticket so
	// a queue that spreads its claims across partitions can keep one tenant's
	// backlog from starving the others. Opaque to the platform; empty means
	// one shared lane.
	PartitionKey string
	// ClientMessageID is the sending client's own name for the user turn.
	// It comes back on the turn's MESSAGE_APPENDED, so the client that sent
	// it can swap its optimistic copy for the real one by id, never by
	// matching text. Opaque to the platform, and not stored.
	ClientMessageID string
	// IfActive says what to do when the thread already has a run. Empty
	// refuses with RefusedActiveRun. SteerModeQueue or SteerModeInterrupt
	// sends the prompt to that run instead, as Steer does, and the result
	// says Steered.
	IfActive string
}

// How a steer message reaches a run that is already working.
const (
	// SteerModeQueue: the run takes the message at its next step boundary.
	SteerModeQueue = "queue"
	// SteerModeInterrupt: the model call in flight is cut, and the run goes
	// on with the message.
	SteerModeInterrupt = "interrupt"
)

// SteerInput sends a message to a run that is already working.
type SteerInput struct {
	ThreadID    string
	Prompt      string
	Attachments []Attachment
	// Mode is SteerModeQueue (the default when empty) or SteerModeInterrupt.
	Mode string
	// ClientMessageID is the sending client's own name for the message. A
	// resend with the same one is a no-op.
	ClientMessageID string
	// State is for the storage calls steering makes (§2.10).
	State AgentRunState
}

// SteerResult is what Steer answers. Accepted false carries a reason in
// Error and, for the refusals a host acts on, a code in Reason.
type SteerResult struct {
	Accepted  bool   `json:"accepted"`
	ThreadID  string `json:"threadId"`
	RunID     string `json:"runId,omitempty"`
	MessageID string `json:"messageId,omitempty"`
	Mode      string `json:"mode,omitempty"`
	Error     string `json:"error,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// CancelSteerInput takes back a steer message the run has not taken yet.
type CancelSteerInput struct {
	ThreadID  string
	MessageID string
	State     AgentRunState
}

// CancelSteerResult is what CancelSteer answers.
type CancelSteerResult struct {
	Accepted bool   `json:"accepted"`
	Error    string `json:"error,omitempty"`
}

// Attachment is one image on a user turn: a URL the provider can fetch, or
// a data: URL.
type Attachment struct {
	URL       string `json:"url"`
	MediaType string `json:"mediaType,omitempty"`
}

// SystemFunc builds the system prompt for one step, with the run's state in
// hand (§3.1). Called once per step, so a prompt can read the project it is
// acting on. Keep the stable part first: a cached prefix is only a prefix
// while it does not move.
type SystemFunc func(ctx context.Context, threadID string, state AgentRunState) (string, error)

// PrepareStepFunc edits the prompt for one step, just before it is sent
// (§3.1): messages is the durable history the platform assembled (compacted,
// repaired, cache-stamped) and the return value is what the model sees. It
// is the place for context that must NOT be persisted — a screenshot the
// model should look at once, an editor snapshot — because anything appended
// here is gone on the next step unless it is appended again.
type PrepareStepFunc func(ctx context.Context, threadID string, state AgentRunState, messages []provider.Message) ([]provider.Message, error)

// SettleFunc runs after a run's last step and BEFORE its terminal
// STATE_CHANGE is written (§5.6): the place to commit what the run produced
// so every client sees it settled the moment the state flips. An error fails
// the run. A user stop reaches it with Cancelled set, on a ctx that is not
// cancelled, so the hook's own writes land; tell a stop apart by Cancelled,
// never by ctx.Err().
//
// It may run more than once for one run: a worker that dies inside it is
// redelivered. Keep it idempotent on RunID.
type SettleFunc func(ctx context.Context, info RunFinishInfo) error

// FinishCheckInfo is what a spec's BeforeFinish sees when the run is about
// to end on a final answer.
type FinishCheckInfo struct {
	ThreadID string
	RunID    string
	// State is the run's state (§2.10).
	State AgentRunState
	// Text is the final answer the model just gave.
	Text string
	// Steps is how many steps this part of the run has made so far.
	Steps int
	// Check is which check this is in the run, counted from 1.
	Check int
}

// FinishCheckFunc is a spec's check at the end of a run (see BeforeFinish).
// It runs when the model gave a final answer (no tool calls) and the run is
// about to end. A non-empty note is added to the conversation as a host note
// and the run takes one more step, so the model can act on it. An empty note
// lets the run end. An error is logged and the run ends as if the note were
// empty.
//
// It is called only when nothing else keeps the run going (no tool calls, no
// message waiting in the inbox) and a step is left. Never on a stop, a
// failure, a spent budget or a park. ctx is cancelled by a user stop: keep
// the hook quick, and it ends with the stop.
type FinishCheckFunc func(ctx context.Context, info FinishCheckInfo) (note string, err error)

// DefaultMaxFinishChecks is how many notes BeforeFinish may add in one run
// when the spec sets no MaxFinishChecks.
const DefaultMaxFinishChecks = 1

// Why a run was refused, for a host that answers differently to each.
const (
	// RefusedActiveRun: the thread already has a run.
	RefusedActiveRun = "active_run"
	// RefusedQueueFull: the queue is at its depth cap; try again shortly.
	RefusedQueueFull = "queue_full"
	// RefusedBilling: the BillingPreCheck said no.
	RefusedBilling = "billing"
	// RefusedNoActiveRun: a steer found no run on the thread; send it with Run.
	RefusedNoActiveRun = "no_active_run"
	// RefusedInboxFull: too many steer messages are waiting on the thread.
	RefusedInboxFull = "inbox_full"
	// RefusedBadInput: a bad steer mode, or a message with no text and no image.
	RefusedBadInput = "bad_input"
	// RefusedSessionClosed: a run on an ended session's thread can not
	// reopen it (its main run was stopped, or its agent is not registered).
	RefusedSessionClosed = "session_closed"
	// RefusedSessionLimit: reopening the session would pass
	// SessionMaxConcurrent of its main run.
	RefusedSessionLimit = "session_limit"
)

// RunResult is what Run answers. Accepted false carries a reason in Error
// and, for the refusals a host acts on, a code in Reason.
type RunResult struct {
	Accepted bool           `json:"accepted"`
	ThreadID string         `json:"threadId"`
	RunID    string         `json:"runId,omitempty"`
	State    ExecutionState `json:"state,omitempty"`
	Error    string         `json:"error,omitempty"`
	Reason   string         `json:"reason,omitempty"`
	// Steered is true when IfActive sent the prompt to the active run.
	Steered bool `json:"steered,omitempty"`
	// MessageID is the steer message's id, when Steered.
	MessageID string `json:"messageId,omitempty"`
}

// StopResult is what Stop answers.
type StopResult struct {
	Accepted bool   `json:"accepted"`
	Error    string `json:"error,omitempty"`
}

// DeleteThreadResult is what DeleteThread answers.
type DeleteThreadResult struct {
	Accepted bool   `json:"accepted"`
	Error    string `json:"error,omitempty"`
}

// RespondInput answers a parked approval (§2.5).
type RespondInput struct {
	ThreadID   string
	ToolCallID string
	Approved   bool
	Payload    any
	// State is for the storage calls answering makes (§2.10). The RESUMED
	// run rebuilds its own state from the park's ticket.
	State AgentRunState
}

// SetApprovalModeInput sets a thread's approval mode.
type SetApprovalModeInput struct {
	ThreadID string
	Mode     ApprovalMode
	// State is for the storage calls setting the mode makes (§2.10).
	State AgentRunState
}

// RespondResult is what Respond answers.
type RespondResult struct {
	Delivered bool   `json:"delivered"`
	Error     string `json:"error,omitempty"`
}

// ThreadUsage is what a thread has spent and how full its context is.
type ThreadUsage struct {
	Tokens  UsageTotals  `json:"tokens"`
	Context ContextUsage `json:"context"`
	Model   string       `json:"model"`
}

// ThreadSnapshot is the durable state used to hydrate a client before it
// starts live event replay.
type ThreadSnapshot struct {
	Thread   ThreadDTO    `json:"thread"`
	Messages []MessageDTO `json:"messages"`
	// Runs are the runs on this thread (§2.7), so a reconnecting client
	// rebuilds its subagent panel.
	Runs []RunRecord `json:"runs"`
	// LastEventSeq is the thread record's last seq.
	LastEventSeq int64 `json:"lastEventSeq"`
	// ActiveEvents are the unfinished run's record entries (its open park, a
	// refusal), and the PARK_DETACHED and PARK_RESULT_QUEUED entries of every
	// background job whose result no run has taken yet, from any run.
	ActiveEvents []AgentEvent `json:"activeEvents"`
	// Stream is the run stream in flight, or one that just ended: what the
	// messages do not have yet, and where a live read picks up.
	Stream *SnapshotStream `json:"stream"`
	// ApprovalMode is the thread's approval mode now (see HITLAPI.SetMode).
	ApprovalMode ApprovalMode `json:"approvalMode"`
}

// SnapshotStream is the run stream a snapshot carries: the segment in
// flight, or one that ended a moment ago, so a tab that loads just as a run
// ends still sees its end.
type SnapshotStream struct {
	StreamID string `json:"streamId"`
	RunID    string `json:"runId"`
	// Items are what the messages do not have yet: each agent's events
	// after its last finished step. A finished step is in the messages
	// already, and showing its deltas too would put its text on screen
	// twice.
	Items []StreamItem `json:"items"`
	// End is the stream's end, when it has one.
	End StreamEnd `json:"-"`
	// Offset is where a live read picks up: the last offset the stream
	// held, cut items included. Empty for a stream with nothing in it.
	Offset string `json:"offset"`
}

// MarshalJSON writes End as its event JSON, or null, and Offset as null
// when empty, as the TS runtime does.
func (s SnapshotStream) MarshalJSON() ([]byte, error) {
	var end json.RawMessage = []byte("null")
	if s.End != nil {
		b, err := EncodeStreamEvent(s.End)
		if err != nil {
			return nil, err
		}
		end = b
	}
	var offset *string
	if s.Offset != "" {
		offset = &s.Offset
	}
	items := s.Items
	if items == nil {
		items = []StreamItem{}
	}
	return json.Marshal(struct {
		StreamID string          `json:"streamId"`
		RunID    string          `json:"runId"`
		Items    []StreamItem    `json:"items"`
		End      json.RawMessage `json:"end"`
		Offset   *string         `json:"offset"`
	}{s.StreamID, s.RunID, items, end, offset})
}

// RunFinishInfo is handed to a spec's OnFinish after the platform finalized
// the run.
type RunFinishInfo struct {
	ThreadID   string
	RunID      string
	State      ExecutionState
	StopReason string
	TokensUsed int
	// Attribution is what THIS segment spent. A run that parked and resumed
	// finishes once, so this is the last segment, not the whole run.
	Attribution UsageTotals
	Steps       int
	// Cancelled is a user stop (§2.1).
	Cancelled bool
	// Error is why the run failed, when it did.
	Error string
	// Usage is the whole run's tokens AND money: every segment and every
	// nested run, read back with Total(threadID, UsageFilter{RunID: runID}).
	// Its Lines are the bill, one per agent and model, so a settle hook
	// charges in one pass without keeping its own tally (§4). Zero-valued
	// when the storage read failed; Unpriced above zero means some calls went
	// unpriced and CostMicros is a floor.
	Usage UsageTotals
	// UsageErr is set when the platform could not read the run's rows back.
	// Usage is then zero-valued, and a hook that bills from it should refuse
	// to settle rather than charge nothing: return the error from OnSettle
	// and the run fails instead of going free.
	UsageErr error
}

// StreamTextAgentSpec describes a stream-text agent (§3.1). The platform
// owns the model, messages, prompt, MaxSteps and stop handling; everything
// else about generation is yours.
type StreamTextAgentSpec struct {
	// Name is the unique handle key and the queue dispatch key (§5).
	Name string
	// Model is the registry key for this agent's model.
	Model string
	// Subagents opts in to delegation (§2.7). Nil is off; an empty config
	// takes the defaults.
	Subagents *SubagentsConfig
	// TokenBudget is the default per-run budget (input + output). Zero is
	// unbounded apart from MaxSteps.
	TokenBudget int
	// CostBudgetMicros is the default per-run money cap (§4), in millionths
	// of the pricer's currency. Zero is unbounded. Needs a Pricer: an
	// unpriced call spends no money and so can never exhaust it.
	CostBudgetMicros int64
	// ProviderOptions are this agent's defaults; the run input wins.
	ProviderOptions ProviderOptions
	// System is the static persona.
	System string
	// SystemFn builds the persona per step, with the run's state (§3.1). It
	// wins over System when set.
	SystemFn SystemFunc
	// PrepareStep edits the prompt per step, for ephemeral context. See
	// PrepareStepFunc.
	PrepareStep PrepareStepFunc
	Tools       []Tool
	// Options are extra goai options (temperature, hooks, retries, ...).
	// Platform-owned options are applied after these and win.
	Options []goai.Option
	// OnChunk fires per stream chunk, after the platform persisted it.
	OnChunk func(chunk provider.StreamChunk)
	// BeforeFinish is checked when the run is about to end on a final
	// answer. A note it returns is added as a hidden host note and the run
	// takes one more step. Nil, the default, changes nothing. See
	// FinishCheckFunc. It runs for this agent's own runs only, never for the
	// subagents it spawns.
	BeforeFinish FinishCheckFunc
	// MaxFinishChecks is the most notes BeforeFinish may add in one run.
	// Zero means DefaultMaxFinishChecks (1).
	MaxFinishChecks int
	// OnSettle runs after the last step and before the terminal state is
	// written; an error fails the run. See SettleFunc.
	OnSettle SettleFunc
	// OnFinish fires once, after the platform finalized the run.
	OnFinish func(info RunFinishInfo)
}

// GenerateTextAgentSpec describes a generate-text agent (§3.1).
type GenerateTextAgentSpec struct {
	Name             string
	Model            string
	Subagents        *SubagentsConfig
	TokenBudget      int
	CostBudgetMicros int64
	ProviderOptions  ProviderOptions
	System           string
	SystemFn         SystemFunc
	PrepareStep      PrepareStepFunc
	Tools            []Tool
	Options          []goai.Option
	// BeforeFinish and MaxFinishChecks: see StreamTextAgentSpec.
	BeforeFinish    FinishCheckFunc
	MaxFinishChecks int
	OnSettle        SettleFunc
	OnFinish        func(info RunFinishInfo)
}
