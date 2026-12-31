import type { LanguageModel, ToolSet } from 'ai';
import type { AgentRunState } from './state.js';
import type { SandboxDefaults, SandboxScope } from '../ports/sandbox.js';

/** Lifecycle of a thread. Durable truth lives in Storage.threads; the kv copy
 *  (`agent:state:{threadId}`) is a hot cache the engine polls (§2.1, §3.4). */
export type ExecutionState =
  | 'IDLE'
  /** Accepted and waiting for a worker. It becomes RUNNING the moment a
   *  worker picks the job up, and goes back to QUEUED while a failed run
   *  waits for its retry. */
  | 'QUEUED'
  | 'RUNNING'
  | 'WAITING_FOR_INPUT'
  | 'CANCELLED'
  | 'COMPLETED'
  | 'FAILED';

export type MessageRole = 'user' | 'assistant' | 'system' | 'tool';

/** Generation flavor of a handle / spawned subagent (§4). */
export type AgentKind = 'stream-text' | 'generate-text';

export interface ThreadDTO {
  id: string;
  state: ExecutionState;
  model: string;
  createdAt: Date;
  updatedAt: Date;
}

/** One compare-and-set on a thread's state (§3.4). It lands only while the
 *  thread is in one of `from` AND still belongs to `runId`, so a run that has
 *  been stopped or replaced can never move the thread again: its write simply
 *  loses. */
export interface ThreadTransition {
  from: ExecutionState[];
  to: ExecutionState;
  /** The run the caller acts for. The transition lands only while the
   *  thread's current run is this one, or the thread has no run recorded yet
   *  (a thread from before run ids were stored). Omitted means any run. */
  runId?: string;
  /** Makes the thread belong to a new run: set by run admission. Omitted
   *  keeps the current one. */
  newRunId?: string;
}

export interface MessageDTO {
  id: string;
  threadId: string;
  /** Producing agent; null = main agent (§2.7) */
  agentId: string | null;
  role: MessageRole;
  /** AI SDK message state, plain text, or a CONTEXT_SUMMARY envelope (§2.6) */
  content: unknown;
  createdAt: Date;
}

export interface NewMessage {
  agentId?: string | null;
  role: MessageRole;
  content: unknown;
}

/** Append-only event log entry: the replay source for SSE (re)connects and the
 *  durable record of INPUT_REQUIRED (HITL) requests. `seq` is assigned by the
 *  engine via Kv.incr before append (§3.4). */
export interface AgentEvent {
  threadId: string;
  /** The thread record's order, minted by the store on insert. 0 for a
   *  notice, which is never stored. */
  seq: number;
  type: string;
  payload: unknown;
  createdAt: Date;
  /** The run the entry belongs to, when it belongs to one. */
  runId?: string | null;
}

/** An entry for the thread record, before the store gives it its seq. */
export interface NewThreadEvent {
  type: string;
  payload: unknown;
  runId?: string | null;
  /** When it happened; now when omitted. */
  createdAt?: Date;
}

/** Which record entries to read back: all of them by default, oldest first. */
export interface ThreadEventFilter {
  types?: string[];
  runId?: string;
  /** Only entries after this seq. */
  after?: number;
  limit?: number;
}

/** The durable record of ONE agent run (§2.9): when it started, how it ended,
 *  what it cost. Keyed by the run id the platform already mints to fence stale
 *  workers (§2.1), so a run is observable by the same identity that makes it
 *  correct. A thread accumulates many of these over its life — `Thread.state`
 *  only ever describes the latest one. */
export interface RunRecord {
  /** The run id (§2.1) for a dispatched run; the nested run's id otherwise —
   *  which is also the `agentId` its messages and events are tagged with. */
  id: string;
  threadId: string;
  /** The run that spawned this one; null for a dispatched run (§2.7). */
  parentRunId?: string | null;
  /** 0 = the main agent, 1+ = nested. */
  depth: number;
  /** Registered handle for a dispatched run; the delegation's name for a
   *  nested one. */
  agent: string;
  model: string;
  state: ExecutionState;
  /** 'completed' | 'cancelled' | 'token_budget' | 'cost_budget' |
   *  'output_limit' | 'max_steps', set at finalize. */
  stopReason?: string | null;
  /** Why it failed, when it did. Previously dropped on the floor (§2.8). */
  error?: string | null;
  /** When a worker first started work on it. Until then (a QUEUED run) the
   *  time it was accepted. */
  startedAt: Date;
  /** When the run was accepted and enqueued (§2.8): a queued run's wait
   *  shows while it lasts. Null on records from before the QUEUED stage. */
  enqueuedAt?: Date | null;
  endedAt?: Date | null;
  /** endedAt - startedAt, denormalised so a listing never recomputes it. A
   *  parked run legitimately spans however long the human took (§2.5). */
  durationMs?: number | null;
  /** Milliseconds between enqueue and a worker starting work — the number that
   *  says whether workers are keeping up (§2.8). */
  queuedMs?: number | null;
  /** When the spec's `onSettle` ran for this run (§5.6). A run settles exactly
   *  once: whoever ends it, or the late-settle sweep. Unset until then. */
  settledAt?: Date | null;
  /** When a settle claimed the run and started its hook. Cleared when the
   *  settle ends; one left behind for long is a settler that died, and the
   *  next settle takes the run over. */
  settlingAt?: Date | null;
  /** Loop iterations completed, summed across every segment of the run. */
  steps: number;
  inputTokens: number;
  cachedInputTokens: number;
  outputTokens: number;
  totalTokens: number;
  /** §2.8 redrive attempts consumed. Only a dispatched run has these. */
  attempts: number;
  /** What the run was dispatched with (§2.9) — the prompt that started it, the
   *  budget it was given, and the state it carries. Present only when
   *  `recordPayloads` is on. A nested run's is its brief. */
  prompt?: string | null;
  tokenBudget?: number | null;
  runState?: Record<string, unknown> | null;
  /** The provider options the run was dispatched with (§3.1), merged across
   *  config, spec and input. Present only when `recordPayloads` is on. */
  providerOptions?: Record<string, unknown> | null;
  /** A nested run's capped result, handed back to its parent (§2.7). */
  result?: unknown;
  /** The caps the run was dispatched with (§4, §2.1), kept so a run
   *  re-dispatched from its record keeps them. */
  costBudgetMicros?: number | null;
  maxSteps?: number | null;
}

export interface NewRunRecord {
  id: string;
  threadId: string;
  agent: string;
  model: string;
  prompt?: string | null;
  tokenBudget?: number | null;
  runState?: Record<string, unknown> | null;
  providerOptions?: Record<string, unknown> | null;
  /** Defaults to 0 — a dispatched run. */
  depth?: number;
  parentRunId?: string | null;
  /** A dispatched run opens QUEUED; a nested run starts RUNNING (the
   *  default). */
  state?: ExecutionState;
  /** When a dispatched run was accepted. */
  enqueuedAt?: Date | null;
  /** The caps the run was dispatched with (§4, §2.1), kept so a run
   *  re-dispatched from its record keeps them. */
  costBudgetMicros?: number | null;
  maxSteps?: number | null;
}

export type RunPatch = Partial<Omit<RunRecord, 'id' | 'threadId'>>;

/** Cumulative token AND money attribution across every run on a thread (§4).
 *  Tokens are what the provider reported; the money is what the Pricer put on
 *  each row as it was stored. */
export interface UsageTotals {
  /** Fresh (uncached) prompt tokens. */
  inputTokens: number;
  /** Prompt tokens served from the provider's prompt cache (§2.6). */
  cachedInputTokens: number;
  outputTokens: number;
  /** input + cached + output. */
  totalTokens: number;
  /** Summed cost in millionths of one `currency` unit: 1_000_000 is one
   *  dollar when the currency is USD. */
  costMicros: number;
  /** The unit `costMicros` is in: the first currency priced, absent when
   *  nothing was. Money is never converted, so a call priced in another
   *  currency is left out of `costMicros` and counted in `unpriced`; `costs`
   *  has every currency's own total. */
  currency?: string;
  /** How many calls `costMicros` leaves out: calls no pricer answered for,
   *  and calls priced in another currency. Above zero, `costMicros` is a
   *  floor and not the whole bill. */
  unpriced: number;
  /** The money per currency, in the order each was first seen. One run is
   *  only ever priced in one currency (a second one is refused when the call
   *  is recorded), so a run's bill has at most one entry; a thread whose
   *  pricer changed currency between runs can have more. */
  costs?: CurrencyCost[];
  /** The same spend grouped by agent, model and currency: one line per agent
   *  and model, which is the shape a bill wants. Summing the lines of one
   *  currency gives that currency's entry in `costs`. */
  lines: UsageLine[];
}

/** The money spent in one currency (§4). */
export interface CurrencyCost {
  currency: string;
  costMicros: number;
  /** How many calls were priced in this currency. */
  calls: number;
}

/** One agent's spend on one model, summed over its calls (§4). This is the
 *  bill line a credit system charges for. */
export interface UsageLine {
  /** null for the main run, the nested run's id otherwise. */
  agentId?: string | null;
  agentName?: string | null;
  /** The registry key; `modelId` is the wire id it resolved to. */
  model?: string | null;
  modelId?: string | null;
  /** The unit `costMicros` is in, absent when none of the line's calls was
   *  priced. */
  currency?: string;
  inputTokens: number;
  cacheReadInputTokens: number;
  cacheWriteInputTokens: number;
  outputTokens: number;
  reasoningTokens: number;
  /** How many model calls this line covers. */
  calls: number;
  /** How many of those had estimated tokens, because they were cut off
   *  before the provider reported real ones. */
  estimated: number;
  costMicros: number;
}

/** Narrows a usage read (§4). */
export interface UsageFilter {
  /** Limit the read to one dispatched run, nested runs included. Omitted
   *  reads the whole thread. */
  runId?: string;
}

/** How the model call that produced a usage row ended. */
export type UsageOutcome =
  /** Ran to its finish; the provider reported the counters itself. */
  | 'finished'
  /** A user stop cut the call mid-stream, so no finish arrived and the
   *  tokens are estimated. */
  | 'aborted'
  /** The provider failed mid-call. What it had already streamed was still
   *  billed, so the row is kept. */
  | 'error';

/** Which part of the platform made the call. */
export type UsageKind =
  /** A step of an agent loop, main run or nested (§2.1, §2.7). */
  | 'step'
  /** The summary the platform writes to keep the prompt inside the model's
   *  window (§2.6). Nobody asked for it, so it is worth being able to see
   *  what it costs on its own. */
  | 'compaction'
  /** A built-in tool (§ built-in tools): one row per use of a paid service
   *  (a search, a page read), with `model` = `tool:<tool name>` and
   *  `modelId` = the adapter, and one per model call a tool makes itself
   *  (reading a page with a question). */
  | 'tool';

/** Starts the `model` of a usage row, and so of its line, for one use of a
 *  paid tool service: `tool:web_search`. A tool's own model calls carry the
 *  model's key instead. */
export const TOOL_USE_PREFIX = 'tool:';

/** Whether a usage row's or line's `model` is one use of a paid tool service
 *  (a search, a page read, sandbox time) rather than a model call. A bill
 *  prices such a line per use, and must not look it up as a model. */
export function isToolUse(model: string | null | undefined): boolean {
  return typeof model === 'string' && model.startsWith(TOOL_USE_PREFIX);
}

/** The money one model call cost. */
export interface Cost {
  /** Millionths of one `currency` unit: 1_000_000 is one dollar when the
   *  currency is USD. Integers, because money summed as a float drifts. */
  micros: number;
  /** ISO-4217 code — 'USD' for the shipped table pricer. */
  currency: string;
  /** Where the number came from: 'receipt' when the provider computed it,
   *  'table' from a price list, 'estimate' for anything a pricer worked out
   *  itself. It rides along so a bill can be audited. */
  source: 'receipt' | 'table' | 'estimate';
}

/** How full the next run's prompt would be (§2.6). Token counts are the same
 *  rough estimate the engine itself compacts on, so the number a user sees is
 *  the number the platform acts on. */
export interface ContextUsage {
  /** Estimated tokens the stored history occupies right now. */
  usedTokens: number;
  /** What history may fill: the model's window minus the output reserve. */
  budgetTokens: number;
  /** Compaction runs above this — `budgetTokens × compactionTrigger`. */
  compactAtTokens: number;
  /** Messages currently in the thread, summaries included. */
  messages: number;
}

/** ONE model call, recorded by the engine after every call it makes: a step
 *  of the main run, a step of a nested run, a compaction pass, streamed or
 *  not, finished or cut short.
 *
 *  It carries everything a Pricer needs to put a price on the call, so pricing
 *  never has to reach back into the run to find out what happened. */
export interface NewUsage {
  /** The DISPATCHED run this call belongs to (§2.9). A nested run's calls
   *  carry their parent's run id, so one run's bill is one query. */
  runId?: string | null;
  /** Whose stream made the call (§2.7): null is the main run, otherwise the
   *  nested run's id. */
  agentId?: string | null;
  /** The registered handle for the main run, the delegation's name for a
   *  nested one. What a bill line should say. */
  agentName?: string | null;
  kind: UsageKind;
  /** 1-based iteration inside its loop; 0 for a compaction. */
  step: number;
  /** The registry key the call was made with, e.g. 'claude-sonnet-4@high' —
   *  what a price list is usually keyed by. */
  model?: string | null;
  /** The wire id the provider reported back, which can differ from the key
   *  that asked for it (an alias, a dated snapshot). */
  modelId?: string | null;
  /** Fresh (uncached) prompt tokens. */
  inputTokens: number;
  /** Prompt tokens served from the provider's prompt cache (§2.6 caching). */
  cacheReadInputTokens: number;
  /** Prompt tokens WRITTEN into that cache — a separate line on the
   *  provider's bill, and not part of `totalTokens`. */
  cacheWriteInputTokens: number;
  outputTokens: number;
  /** Thinking tokens. Most providers already count these inside
   *  `outputTokens`, so price them at zero unless yours bills them
   *  separately (see the pricing module). */
  reasoningTokens: number;
  /** input + cache reads + output: the counter the token budget is measured
   *  against. Cache writes and reasoning are deliberately outside it — cache
   *  writes are their own bill line, and reasoning tokens are usually already
   *  inside the output count. */
  totalTokens: number;
  outcome: UsageOutcome;
  /** True when no finish arrived and the counters are the platform's own
   *  estimate over what it does know: the prompt it sent and the text that did
   *  stream, measured the same way compaction measures context fill. */
  estimated?: boolean;
  /** Whatever the provider attached to the finish: a gateway receipt, a
   *  generation id, anything a Pricer wants to read. Two reserved keys are
   *  added by the platform: `responseId` and `responseHeaders`, because a
   *  gateway bills through a header. */
  providerMetadata?: Record<string, unknown> | null;
  /** Filled by the Pricer before the row is stored. Absent means the call
   *  went unpriced, and any total over it is a floor. */
  cost?: Cost | null;
}


/** Additional provider-specific options, passed through to the provider from
 *  the AI SDK. Namespaced per provider — the platform never inspects them. */
export interface ProviderOptions {
  [provider: string]: any;
}

/** Shallow per-provider merge: the execute input wins over the spec default. */
export function mergeProviderOptions(
  base?: ProviderOptions,
  override?: ProviderOptions,
): ProviderOptions | undefined {
  if (!base) return override;
  if (!override) return base;
  return { ...base, ...override };
}

/** Dispatch ticket for the queue (§2.8). At-least-once — consumers must be
 *  idempotent. `agent` resolves via `AgentCore.getAgent`; when missing, the
 *  default handle executes. */
/** Why a job was enqueued (see `RunJob.kind`):
 *  - `retry`: the same run trying again after a failure (§2.8);
 *  - `redrive`: a job that found the run lock held by an older run;
 *  - `resume`: a parked run continuing after an answer (§2.5);
 *  - `expiry`: a park's own deadline (§2.5);
 *  - `reclaim`: an orphaned thread re-dispatched (§2.5);
 *  - `wake`: a poke: something is in the run's inbox (a steer message or a
 *    detached park's result). */
export type JobKind = 'retry' | 'redrive' | 'resume' | 'expiry' | 'reclaim' | 'wake';

export interface RunJob {
  threadId: string;
  model: string;
  agent?: string;
  /** Identifies THIS dispatch (§2.1). A thread has one live run at a time and
   *  `agent:run:{threadId}` holds its id; a job whose id no longer matches has
   *  been replaced by a newer run and must not execute. Omitted on legacy
   *  dispatches, which keep the old no-identity behavior. */
  runId?: string;
  /** Names THIS enqueue of the run: a fresh dispatch, a retry, a resume each
   *  get their own. A queue that delivers one job twice delivers the same
   *  id, which is how the run lock tells a duplicate apart from another
   *  delivery of the same run (§3.4). Stamped by `enqueueJob`; absent on
   *  jobs written before it. */
  dispatchId?: string;
  /** Epoch ms at enqueue. The worker subtracts it on pickup to record how long
   *  the job waited — the number that says whether workers keep up (§2.9). */
  enqueuedAt?: number;
  /** Why the job exists, so a queue can log it, order it and cap only the
   *  kind that brings new work in. Absent is a fresh dispatch from `run`, the
   *  only kind a depth cap refuses. */
  kind?: JobKind;
  /** The run's state (§2.10), so a worker rehydrates exactly what the caller
   *  attached — hours later, in another process, after an approval. */
  state?: AgentRunState;
  tokenBudget?: number;
  /** The money cap for this run (§4), carried so the worker enforces the same
   *  cap the caller asked for. */
  costBudgetMicros?: number;
  providerOptions?: ProviderOptions;
  /** The run's own step cap, when the caller set one (§2.1). */
  maxSteps?: number;
  /** The caller's tenant, opaque to the platform. A queue that spreads its
   *  claims across partitions keeps one tenant's backlog from starving the
   *  others. */
  partitionKey?: string;
  /** Epoch ms of the run's first dispatch, carried onto every retry and
   *  resume so the run keeps its place in line. */
  dispatchedAt?: number;
}

/** Identifies a nested run well enough to re-enter its loop (§2.7). Persisted
 *  in the INPUT_REQUIRED payload so a resume never has to read it back. */
export interface NestedDescriptor {
  agentId: string;
  name: string;
  model: string;
  depth: number;
}

/** Everything needed to resume a parked HITL run segment (§2.5). Persisted
 *  inside the INPUT_REQUIRED event payload so any late reader — /respond or
 *  TTL reclamation — can rebuild the dispatch ticket without extra state. */
export interface ResumeInfo {
  agent: string;
  model: string;
  /** The run these segments belong to (§2.9). */
  runId?: string;
  tokenBudget?: number;
  costBudgetMicros?: number;
  providerOptions?: ProviderOptions;
  /** The run's state (§2.10). A park can outlive the process that made it, so
   *  the state has to travel on the ticket — rebuilt from here, not from a
   *  closure that is long gone. Without it every storage call after an
   *  approval loses whatever the caller attached, tenant scope included. */
  state?: AgentRunState;
  /** The run's own step cap (§2.1), so a resumed segment keeps it. */
  maxSteps?: number;
  /** Epoch ms of the run's first dispatch, so a resume keeps its place in
   *  line. */
  dispatchedAt?: number;
}

/** A model identity after resolution: the real provider instance (created
 *  lazily per run) and the declared context window, which feeds the §2.6
 *  compaction budget math. */
export interface ResolvedModel {
  instance: () => LanguageModel;
  contextWindow?: number;
  /** The wire id this key resolves to, e.g. 'gpt-4o-2024-11-20' for the key
   *  'gpt-4o'. It goes onto every usage row, so a price list keyed by wire
   *  ids can match one (§4). Omitted means the key IS the id. */
  modelId?: string;
}

/** The model id to record for a registry key: what `resolveModel` declared,
 *  or the key itself when it declared nothing. */
export const wireId = (model: ResolvedModel, key: string): string =>
  model.modelId && model.modelId.length > 0 ? model.modelId : key;

/** Opt-in subagent delegation config (§2.7): the platform constructs the
 *  run-scoped spawnSubagent tool — users cannot build it themselves. */
export interface SubagentsConfig {
  /** Generation flavor for spawned subagents — picks the nested loop (§4).
   *  Default: 'stream-text'. A 'generate-text' child publishes only
   *  SUBAGENT_STARTED / SUBAGENT_COMPLETED / SUBAGENT_FAILED. */
  kind?: AgentKind;
  /** Registry key used when a delegation call omits `model`, or for a
   *  profile that has no `model` of its own. `INHERIT_MODEL` runs the child
   *  on the model of the run that spawns it. */
  model?: string;
  /** Extra tools merged into every spawned subagent's toolset
   *  (HITL-wrapped identically to the parent's tools). */
  tools?: ToolSet;
  /** `spawnSubagent`'s own time limit in ms (see `withToolTimeout`). A nested
   *  run, all its steps and tools included, happens inside one call to it, so
   *  inside one step of the parent: without this it must fit in
   *  `stepTimeoutMs`. A child's own timed tool can only run as long as this
   *  allows. 0 or absent keeps the step's limit. */
  timeoutMs?: number;
  /** Named specialists (§2.7). When set, `spawnSubagent` must name one of
   *  them (unless `allowUnnamed`): the child takes the profile's persona,
   *  model, tools and step cap instead of the shared defaults above. The
   *  model still writes the brief; the profile says who reads it. Without
   *  `allowUnnamed` the tool has no `model` field, so the calling model
   *  cannot pick the child's model; a profile's child never runs on a model
   *  the call asks for. */
  profiles?: Record<string, SubagentProfile>;
  /** Lets `spawnSubagent` take a name that is not a profile. Such a child runs
   *  as a plain subagent, on the shared `tools` and `model` above, just as when
   *  no profiles are set; the tool keeps its `model` field, which only a plain
   *  subagent uses. A profile name still gets its profile. Off by default:
   *  with profiles set, an unknown name is an error. */
  allowUnnamed?: boolean;
}

/** A reserved model value for `SubagentsConfig.model` and
 *  `SubagentProfile.model`. It means "run on the parent's model": the model of
 *  the run that spawns the child, whatever that run was given. The kit puts
 *  the parent's real key in its place before the child starts, so the child's
 *  run record, `resolveModel` and pricing all see a normal key, never this
 *  one. At depth 2 and below the parent is itself a subagent, so it chains. */
export const INHERIT_MODEL = '@parent';

/** One named specialist a run may delegate to. */
export interface SubagentProfile {
  /** Shown to the model beside the name, so it can choose. */
  description?: string;
  /** The child's static persona; `systemFn` wins when set. */
  system?: string;
  systemFn?: import('../ports/runtime.js').SystemFn;
  /** Edits the child's prompt per step; see PrepareStepFn. */
  prepareStep?: import('../ports/runtime.js').PrepareStepFn;
  /** Registry key the child always runs on, whatever the calling model
   *  asks for. Absent falls back to the config's `model`, then the
   *  default. `INHERIT_MODEL` runs the child on the model of the run that
   *  spawns it. */
  model?: string;
  /** The child's own tools, HITL-wrapped like the parent's. They replace the
   *  shared `tools` above. */
  tools?: ToolSet;
  /** Caps the child's round trips; 0 or absent keeps `subagentMaxSteps`. */
  maxSteps?: number;
}

export interface AgentConfig {
  /** How long a parked HITL request stays answerable (§2.5) — expiry turns
   *  it into the timeout denial ("user had no response") and the run continues. */
  hitlTtlMs: number;
  /** Grace beyond the HITL TTL before orphan reclamation may claim a thread (§2.5) */
  reclaimGraceMs: number;
  /** AI-SDK round-trip ceiling per run (§2.1 safety cap) — the platform loop
   *  runs one executeStep (maxSteps: 1) per iteration up to this count. */
  maxSteps: number;
  /** Queue redrive attempts before a run finalizes FAILED (§2.8) */
  runMaxAttempts: number;
  /** How often a running worker re-reads the stop signal (§2.1). Also the
   *  window in which it notices that a newer run has replaced it. */
  stopPollMs: number;
  /** Delay (seconds) before re-dispatching a job that found the run lock still
   *  held by an OLDER run (§2.8). That job has not executed at all — dropping
   *  it would strand the user's message — so it comes back once the previous
   *  run has let go. */
  runRedriveDelaySeconds: number;
  /** A failed run waits this long before its first retry, twice as long each
   *  time after, up to `runRetryBackoffMaxMs`, with up to a quarter of jitter
   *  so a fleet that failed together does not retry together (§2.8). 0 retries
   *  at once. */
  runRetryBackoffMs: number;
  runRetryBackoffMaxMs: number;
  /** Default per-run token budget (input + output) when neither the execute
   *  input nor the agent spec declares one. `undefined` = unbounded apart
   *  from `maxSteps` (§2.1 safety cap). */
  tokenBudget?: number;
  /** Default per-run money cap (§4), in millionths of the pricer's currency:
   *  250_000 is roughly a quarter of a dollar when the pricer works in USD.
   *  `undefined` = unbounded. Checked between steps, exactly like
   *  `tokenBudget`, so the step that crossed the line is always kept in full.
   *  Needs a pricer: an unpriced call spends no money and so can never
   *  exhaust it. */
  costBudgetMicros?: number;
  /** Subagent nesting cap (§2.7) */
  subagentMaxDepth: number;
  /** Concurrent subagents per run (§2.7) */
  subagentMaxConcurrent: number;
  /** AI-SDK step ceiling per subagent run (§2.7) — tighter than `maxSteps` */
  subagentMaxSteps: number;
  /** Characters of a subagent result handed back to the parent (§2.7). A
   *  session's result is capped the same way. */
  subagentResultCapChars: number;
  /** How deep sessions go: a session started by a session is one level
   *  deeper. Default 2. */
  sessionMaxDepth: number;
  /** The sessions one main thread has going at a time, whichever run
   *  started them. Default 3. */
  sessionMaxConcurrent: number;
  /** How long a tool waits for a session when it sets no `ttlMs` of its own.
   *  Past it the session is stopped and the tool gets "timed_out". Default
   *  one hour. */
  sessionTtlMs: number;
  /** Record payloads into the operational store (§2.9): the prompt and state a
   *  run was dispatched with, and the text and tool arguments/results each step
   *  produced. Off means timings and counts only.
   *
   *  On by default because a dashboard that cannot show what happened is worth
   *  little — but this is the flag to turn off when prompts or tool payloads
   *  carry anything that should not sit in an operational database. */
  recordPayloads: boolean;
  /** Characters kept per recorded value, so one large prompt or tool result
   *  cannot bloat the store. */
  payloadCapChars: number;
  /** Universal context ceiling (§2.6) */
  contextCeilingTokens: number;
  /** Tokens reserved for the completion when compacting (§2.6) */
  contextOutputReserveTokens: number;
  /** Compact when history estimate exceeds this share of budget (§2.6) */
  compactionTrigger: number;
  /** Share of budget kept verbatim as the recent tail (§2.6) */
  contextTailShare: number;
  /** Registry key of the cheap model that writes the context summary (§2.6).
   *  It is resolved through your own `resolveModel`, so it must be a key that
   *  resolver knows — a registry with no 'gpt-4o-mini' in it has to name its
   *  own. The call is billed like any other, under `kind: 'compaction'` (§4).
   *  Default: 'gpt-4o-mini'. */
  compactionModel: string;
  /** Prompt caching (§2.6): when true, the engine stamps Anthropic-style
   *  ephemeral cache breakpoints on the prompt prefix so providers that
   *  support marking cache it. OpenAI models cache automatically (≥1024
   *  tokens) and ignore the flag. Default: true. */
  promptCaching: boolean;
  /** Keeps images in the prompt for the latest this many user turns (§2.6).
   *  An older image becomes a line of text with its link: it would be paid
   *  for again on every step it stays. The stored turns keep their images.
   *  0, the default, keeps every image. */
  keepImageTurns: number;
  /** Per-model native windows below the ceiling (§2.6) — merged over defaults.
   *  A `contextWindow` declared via `resolveModel` wins over this table. */
  nativeWindows?: Record<string, number>;
  /** Lease (seconds) for the per-thread run lock. The holder renews it every
   *  sixth of the lease while it holds it, so an expired lock means a dead
   *  worker; parked HITL waits hold NO lock (§2.8, §3.4). */
  runLockLeaseSeconds: number;
  /** Bounds one model round trip in wall time (ms). A model that accepts the
   *  call and never answers ends that step like any failed step, and the run
   *  takes the retry policy (§2.8). 0 means no bound. */
  stepTimeoutMs: number;
  /** Bounds one worker segment in wall time (ms). Past it the run ends FAILED
   *  with stopReason `timeout`, rather than holding the worker. 0 means no
   *  bound. */
  segmentTimeoutMs: number;
  /** The longest a job may wait in the queue (ms). A job picked up later
   *  fails its run with the reason, instead of doing work nobody is waiting
   *  for any more. 0 means no limit. */
  maxQueueWaitMs: number;
  /** How long a run stream is kept after its segment ends (ms). A tab that
   *  reconnects within it resumes inside the stream; one that comes later
   *  gets a snapshot, which has the final text in the messages. */
  streamGraceMs: number;
  /** How long a stream lives if nothing ever closes it (ms): the last guard
   *  when the worker and the sweep both failed. */
  streamTtlMs: number;
  /** How long stream events wait to be appended together (ms). A step end,
   *  a tool result, a park and a close go out at once. 0 sends every event
   *  as it comes. */
  streamFlushMs: number;
  /** Append at once when this many stream events are waiting. */
  streamFlushEvents: number;
  /** The most characters a built-in tool hands the model in one result: a
   *  page's text, a reader's answer. Past it the text is cut and the result
   *  says `truncated: true`, so one huge page cannot fill the context window
   *  or the database. Default 20,000. */
  builtinToolResultCapChars: number;
  /** A thread's sandbox ends after it has sat unused this long, and the
   *  next call makes a fresh one. Default 30 minutes. */
  sandboxIdleTtlMs: number;
  /** A thread's sandbox ends this long after it was made, however much it
   *  is used: the backstop on what one sandbox can cost. Default 24 hours. */
  sandboxMaxLifetimeMs: number;
  /** How long a sandbox is kept: `'thread'` (the default) keeps one per
   *  thread, between messages; `'run'` gives each run its own, ended when
   *  the run ends, so a sandbox is held only while the agent works. */
  sandboxScope: SandboxScope;
  /** Keep a run's sandbox while the run waits for an approval or an answer.
   *  Only with `sandboxScope: 'run'`. Off by default: a park can wait for
   *  hours, so the sandbox is ended and the resumed run gets a fresh one.
   *  Unless the provider restores the work folder (`restoresWorkdir`), the
   *  files made before the park are then gone. */
  sandboxKeepOnPark: boolean;
  /** Merged into every sandbox the runtime makes: network, envs, template,
   *  image, resources, extra. The runtime still sets `timeoutMs` and
   *  `metadata` itself. */
  sandboxDefaults: SandboxDefaults;
  /** Where the sandbox tools keep their own files (the bash folder, the
   *  programs code_execution ran, the editor's undo history). A relative
   *  path is inside the work folder; an absolute one, such as
   *  `/home/app/.agentenkit`, keeps them out of it, with a folder per sandbox
   *  under it. Default `.agentenkit`. */
  sandboxStateDir: string;
  /** Refuse a new run (RUN_REFUSED, reason `queue_full`) once this many jobs
   *  are ready and waiting (§2.8). Needs a queue that can count; one that
   *  cannot is never refused on. 0 means no cap. */
  maxQueueDepth: number;
  /** Billing pre-execution check (§4). Return `{ ok: false, error }` to reject
   *  a run. The check can publish on the thread (a credit warning, a reset
   *  date) so every client sees why; the platform also publishes RUN_REFUSED
   *  with the error. */
  billingPreCheck?: (check: BillingCheck) => Promise<{ ok: boolean; error?: string }>;
  // It runs twice for a run: at dispatch, before anything is written, and
  // again at pickup, however long the job waited — see BillingCheck.stage.
  /** Provider-specific options applied to EVERY run (§3.1) — a reasoning
   *  budget, a service tier, a safety identifier. The lowest of three levels:
   *  an agent spec overrides this, and a run input overrides both, per
   *  provider namespace. */
  providerOptions?: ProviderOptions;
  /** The most steer messages that may wait at once on a thread. A steer past
   *  it is refused with `inbox_full`. Default 20. */
  steerInboxMax: number;
  /** What a detached park's result does when it arrives after its run
   *  ended. `'wait'` (the default): it waits in the inbox and goes with the
   *  user's next message. `'wake'`: it starts a new run on its own. */
  detachedResults: 'wait' | 'wake';
  /** A thread's approval mode until someone sets one (see `hitl.setMode`).
   *  Default `'manual'`: every call above low risk waits for a person, as
   *  before modes existed. */
  approvalMode: ApprovalMode;
  /** Asked about each call above low risk before the mode is. Unset leaves
   *  every call to the mode. */
  approvalPolicy?: ApprovalPolicy;
}

/** How much harm one tool call can do. `low` changes nothing (a read, a
 *  search) and never waits. `medium` changes something that can be put back
 *  (an edit, a draft). `high` cannot be undone, or reaches outside (a delete,
 *  an email, a payment, a shell command): it waits for a person in every
 *  mode. */
export type Risk = 'low' | 'medium' | 'high';

/** What sort of change a call makes. Only `'accept_edits'` reads it. */
export type ToolKind = 'read' | 'edit' | 'other';

/** One call's risk and kind. */
export interface CallRisk {
  risk: Risk;
  kind: ToolKind;
}

/** Which calls run without a person approving them first. Low risk always
 *  runs and high risk always waits; the mode decides medium. `'manual'`:
 *  every medium call waits. `'accept_edits'`: a medium edit runs, any other
 *  medium call waits. `'auto'`: every medium call runs. */
export type ApprovalMode = 'manual' | 'accept_edits' | 'auto';

export const APPROVAL_MODES: readonly ApprovalMode[] = ['manual', 'accept_edits', 'auto'];

export function isApprovalMode(m: unknown): m is ApprovalMode {
  return typeof m === 'string' && (APPROVAL_MODES as readonly string[]).includes(m);
}

/** Whether the mode lets a call with this risk run without a person. An
 *  unknown risk is read as high. */
export function modeAllows(mode: ApprovalMode, r: CallRisk): boolean {
  if (r.risk === 'low') return true;
  if (r.risk === 'medium') return mode === 'auto' || (mode === 'accept_edits' && r.kind === 'edit');
  return false;
}

/** A call that may wait for approval, as `approvalPolicy` sees it. */
export interface ApprovalCall extends CallRisk {
  threadId: string;
  toolCallId: string;
  toolName: string;
  /** The nested run that made the call; absent for the main agent. */
  agentId?: string;
  input: unknown;
  /** The thread's mode right now. */
  mode: ApprovalMode;
}

/** `approvalPolicy`'s answer: `'run'` runs the call without asking, whatever
 *  its risk (the app's choice to make); `'ask'` makes it wait, whatever the
 *  mode; `undefined` leaves it to the mode. */
export type ApprovalVerdict = 'run' | 'ask' | undefined;

/** An app's own rule for which calls wait, for cases a risk level cannot say
 *  ("deletes under /tmp are fine"). */
export type ApprovalPolicy = (call: ApprovalCall) => ApprovalVerdict | Promise<ApprovalVerdict>;

/** What `billingPreCheck` receives: the thread about to run, the run's state
 *  (§2.10), and a way to publish on the thread before the refusal reaches the
 *  caller. `publishEvent(type, payload, { durable })` — durable by default. */
export interface BillingCheck {
  threadId: string;
  /** Set at pickup; absent at dispatch, where the run has no id yet. */
  runId?: string;
  state: AgentRunState;
  /** When the check runs. `dispatch` is inside `run`, before anything is
   *  written: a refusal means the run never exists. `pickup` is when a worker
   *  takes the job (a first dispatch, a retry, a resume): a refusal fails the
   *  run. `steer` is inside `steer`, before the message is saved: a refusal
   *  means the message never reaches the run. */
  stage: 'dispatch' | 'pickup' | 'steer';
  /** The caps the job carries, at pickup only. The check may LOWER either and
   *  the segment runs with the lowered cap; raising is ignored. */
  budget?: RunBudget;
  publishEvent: (
    type: string,
    payload: unknown,
    options?: { durable?: boolean },
  ) => Promise<AgentEvent>;
}

/** The money and step cap a segment runs with. 0 is no cap from this level. */
export interface RunBudget {
  costBudgetMicros: number;
  maxSteps: number;
}

export const DEFAULT_CONFIG: AgentConfig = {
  hitlTtlMs: 15 * 60_000,
  reclaimGraceMs: 60_000,
  maxSteps: 25,
  runMaxAttempts: 3,
  stopPollMs: 500,
  runRedriveDelaySeconds: 2,
  runRetryBackoffMs: 5_000,
  runRetryBackoffMaxMs: 120_000,
  subagentMaxDepth: 2,
  subagentMaxConcurrent: 3,
  subagentMaxSteps: 10,
  subagentResultCapChars: 8_000,
  sessionMaxDepth: 2,
  sessionMaxConcurrent: 3,
  sessionTtlMs: 60 * 60_000,
  recordPayloads: true,
  payloadCapChars: 2_000,
  contextCeilingTokens: 265_000,
  contextOutputReserveTokens: 16_000,
  compactionTrigger: 0.8,
  contextTailShare: 0.25,
  compactionModel: 'gpt-4o-mini',
  promptCaching: true,
  keepImageTurns: 0,
  runLockLeaseSeconds: 2 * 60,
  stepTimeoutMs: 0,
  segmentTimeoutMs: 0,
  maxQueueWaitMs: 0,
  maxQueueDepth: 0,
  streamGraceMs: 10 * 60_000,
  streamTtlMs: 24 * 60 * 60_000,
  streamFlushMs: 50,
  streamFlushEvents: 32,
  builtinToolResultCapChars: 20_000,
  sandboxIdleTtlMs: 30 * 60_000,
  sandboxMaxLifetimeMs: 24 * 60 * 60_000,
  sandboxScope: 'thread',
  sandboxKeepOnPark: false,
  sandboxDefaults: {},
  sandboxStateDir: '.agentenkit',
  steerInboxMax: 20,
  detachedResults: 'wait',
  approvalMode: 'manual',
};

export function resolveConfig(partial?: Partial<AgentConfig>): AgentConfig {
  const config = { ...DEFAULT_CONFIG, ...partial };
  if (config.subagentMaxSteps < 1 || config.subagentMaxSteps > config.maxSteps) {
    // A subagent must never get a looser step ceiling than its parent run (§2.7)
    throw new Error(
      `Invalid config: subagentMaxSteps (${config.subagentMaxSteps}) must be between 1 and maxSteps (${config.maxSteps})`,
    );
  }
  if (!config.compactionModel) {
    // Compaction has no fallback: without a model to summarize with, a thread
    // that outgrows its window cannot run at all (§2.6).
    throw new Error('Invalid config: compactionModel must be a non-empty registry key');
  }
  if (!Number.isInteger(config.stopPollMs) || config.stopPollMs < 1) {
    // The poll is the only thing that delivers a stop to a running worker (§2.1)
    throw new Error(
      `Invalid config: stopPollMs (${config.stopPollMs}) must be an integer of at least 1`,
    );
  }
  if (!Number.isInteger(config.keepImageTurns) || config.keepImageTurns < 0) {
    throw new Error(`Invalid config: keepImageTurns (${config.keepImageTurns}) must be a non-negative integer`);
  }
  for (const key of ['runRetryBackoffMs', 'runRetryBackoffMaxMs'] as const) {
    if (!Number.isInteger(config[key]) || config[key] < 0) {
      throw new Error(`Invalid config: ${key} (${config[key]}) must be a non-negative integer`);
    }
  }
  if (!Number.isInteger(config.runRedriveDelaySeconds) || config.runRedriveDelaySeconds < 0) {
    throw new Error(
      `Invalid config: runRedriveDelaySeconds (${config.runRedriveDelaySeconds}) must be a non-negative integer`,
    );
  }
  for (const key of ['streamGraceMs', 'streamTtlMs', 'streamFlushEvents', 'builtinToolResultCapChars', 'sandboxIdleTtlMs', 'sandboxMaxLifetimeMs', 'steerInboxMax'] as const) {
    if (!Number.isInteger(config[key]) || config[key] < 1) {
      throw new Error(`Invalid config: ${key} (${config[key]}) must be an integer of at least 1`);
    }
  }
  if (config.sandboxScope !== 'thread' && config.sandboxScope !== 'run') {
    throw new Error(`Invalid config: sandboxScope (${JSON.stringify(config.sandboxScope)}) must be "thread" or "run"`);
  }
  if (config.detachedResults !== 'wait' && config.detachedResults !== 'wake') {
    throw new Error(`Invalid config: detachedResults (${JSON.stringify(config.detachedResults)}) must be "wait" or "wake"`);
  }
  if (!isApprovalMode(config.approvalMode)) {
    throw new Error(`Invalid config: approvalMode (${JSON.stringify(config.approvalMode)}) must be "manual", "accept_edits" or "auto"`);
  }
  if (!config.sandboxStateDir) config.sandboxStateDir = DEFAULT_CONFIG.sandboxStateDir;
  for (const key of ['stepTimeoutMs', 'segmentTimeoutMs', 'maxQueueWaitMs', 'maxQueueDepth', 'streamFlushMs'] as const) {
    if (!Number.isFinite(config[key]) || config[key] < 0) {
      throw new Error(`Invalid config: ${key} (${config[key]}) must not be negative`);
    }
  }
  if (!Number.isInteger(config.runLockLeaseSeconds) || config.runLockLeaseSeconds < 1) {
    // The lease is the only thing that heals a crashed worker's lock — a
    // zero/fractional value would deadlock the thread forever (§3.4)
    throw new Error(
      `Invalid config: runLockLeaseSeconds (${config.runLockLeaseSeconds}) must be an integer of at least 1`,
    );
  }
  return config;
}
