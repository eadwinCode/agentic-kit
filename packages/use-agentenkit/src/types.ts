/** The shapes a UI renders. Nothing here knows how the data arrived — the
 *  transport lives in `config.ts`, so an app can move every endpoint without
 *  touching a component. */

export type AgentState =
  | 'IDLE'
  /** Accepted and waiting for a worker. Nothing has started yet. */
  | 'QUEUED'
  | 'RUNNING'
  | 'WAITING_FOR_INPUT'
  | 'CANCELLED'
  | 'COMPLETED'
  | 'FAILED';

export type MessageRole = 'user' | 'assistant' | 'system' | 'tool';

/** One structured piece of an entry, for a UI that renders more than text:
 *  a tool card with its state, an image the user attached, the thinking.
 *  Filled the same way from the durable snapshot and from the live stream,
 *  so a reload and a live run produce the same shape. */
export type EntryPart =
  | { type: 'text'; text: string }
  | { type: 'reasoning'; text: string }
  | { type: 'image'; image: string; mimeType?: string }
  | {
      type: 'tool-call';
      toolCallId: string;
      toolName: string;
      args: unknown;
      /** `running` until its result lands; `done` or `error` after. */
      state: 'streaming' | 'running' | 'done' | 'error';
      result?: unknown;
    }
  | { type: 'tool-result'; toolCallId: string; toolName?: string; result: unknown }
  /** A background job's result, put in the history as a user turn. It is a
   *  notice, not something the user typed: the entry that holds it is a
   *  `system` line. */
  | {
      type: 'park-result';
      toolCallId: string;
      toolName: string;
      status: ParkResultStatus;
      result: unknown;
    }
  /** A session's report or status update to its main thread. The model
   *  reads it as a user turn, but the session agent sent it: the entry that
   *  holds it is an `assistant` entry with `session` set. */
  | { type: 'session-report'; session: string; status: string; text: string };

/** How a background job (a detached park) ended. */
export type ParkResultStatus = 'finished' | 'denied' | 'timed_out';

export interface ChatEntry {
  id: string;
  /** `reasoning` is the model's thinking, which arrives as its own stream and
   *  is kept apart from the answer so a UI can fold it away. */
  kind: 'text' | 'tool' | 'reasoning';
  role: MessageRole;
  text: string;
  agentId?: string | null;
  /** Set when a session agent sent this entry (its report to the main
   *  thread): the session's name. */
  session?: string;
  /** The entry's structured parts. `text` stays the flat rendering. */
  parts: EntryPart[];
}

/** An image sent with a prompt: a URL the provider can fetch, or a data: URL. */
export interface Attachment {
  url: string;
  mediaType?: string;
}

export type ActivityPhase =
  | 'idle'
  | 'loading'
  /** The run is accepted and waiting for a worker. */
  | 'queued'
  | 'thinking'
  | 'responding'
  | 'tool-call'
  | 'tool-result'
  | 'waiting-input'
  | 'completed'
  | 'stopped'
  | 'failed';

/** Where the live stream stands: being opened, open, retrying after a
 *  dropped connection, or closed for good (the hook then re-reads the thread
 *  and opens a new one). */
export type ConnectionState = 'connecting' | 'open' | 'reconnecting' | 'closed';

export interface AgentActivity {
  phase: ActivityPhase;
  label: string;
  detail?: string;
}

export type SubagentStatus =
  | 'RUNNING'
  | 'WAITING_FOR_INPUT'
  | 'COMPLETED'
  | 'FAILED'
  | 'CANCELLED';

export interface SubagentView {
  agentId: string;
  name: string;
  /** 1 = spawned by the main agent; deeper runs nest further. */
  depth: number;
  status: SubagentStatus;
  text: string;
  /** Why it died — SUBAGENT_FAILED carries the reason. */
  error?: string;
}

export interface UsageTotals {
  inputTokens: number;
  cachedInputTokens: number;
  outputTokens: number;
  totalTokens: number;
  /** What the thread cost so far, in millionths of `currency`: 1_000_000 is
   *  one dollar when the currency is USD. Zero when the server has no pricer
   *  configured — check `unpriced` to tell that apart from a free thread. */
  costMicros?: number;
  /** The unit `costMicros` is in, absent when nothing was priced. */
  currency?: string;
  /** How many model calls had no cost on them. Above zero, `costMicros` is a
   *  floor and not the whole bill. */
  unpriced?: number;
  /** The same spend grouped by agent and model — one line per pair, the shape
   *  a bill or a per-agent breakdown wants. */
  lines?: UsageLine[];
}

/** One agent's spend on one model, summed over its calls. */
export interface UsageLine {
  agentId?: string | null;
  agentName?: string | null;
  model?: string | null;
  modelId?: string | null;
  inputTokens: number;
  cacheReadInputTokens: number;
  cacheWriteInputTokens: number;
  outputTokens: number;
  reasoningTokens: number;
  calls: number;
  /** How many of those calls had estimated tokens, because they were cut off
   *  before the provider reported real ones. */
  estimated: number;
  costMicros: number;
}

export interface ContextUsage {
  usedTokens: number;
  budgetTokens: number;
  compactAtTokens: number;
  messages: number;
}

export interface ThreadUsage {
  tokens: UsageTotals;
  context: ContextUsage;
  model: string;
}

export interface PendingInput {
  toolCallId: string;
  toolName: string;
  /** `approval` when a person decides; anything else is a tool that parked
   *  itself on work it started (a job, a build) and is resumed by whoever
   *  finishes it. A UI shows a card for the first and a status for the rest. */
  reason: string;
  /** When the request stops being answerable, ISO time; absent on a park
   *  recorded before per-park deadlines. */
  expiresAt?: string;
  /** The stream that asked — null when the main agent did. */
  agentId?: string | null;
  /** The nested run's own name and depth, straight off the park, so a card can
   *  say "mailer" rather than an opaque id. */
  agentName?: string;
  depth?: number;
  arguments: unknown;
  /** The tool said this park may step aside: if the user sends a message
   *  while the run waits on it, the run goes on and the job's result comes
   *  later as a notice. See `backgroundJobs`. */
  detachable?: boolean;
  /** How much harm the call can do, for an approval: `low`, `medium` or
   *  `high`. Absent from a server older than approval modes. */
  risk?: Risk;
  /** What sort of change it makes: `read`, `edit` or `other`. */
  kind?: ToolKind;
}

/** How much harm one tool call can do. */
export type Risk = 'low' | 'medium' | 'high';
/** What sort of change a call makes. */
export type ToolKind = 'read' | 'edit' | 'other';

/** Which calls run without a person approving them first. Low risk always
 *  runs and high risk always waits; the mode decides medium. `manual`: every
 *  medium call waits. `accept_edits`: a medium edit runs, any other medium
 *  call waits. `auto`: every medium call runs. */
export type ApprovalMode = 'manual' | 'accept_edits' | 'auto';

export const APPROVAL_MODES: readonly ApprovalMode[] = ['manual', 'accept_edits', 'auto'];

/** How a message sent during a run is handled. `queue` waits for the end of
 *  the current step. `interrupt` cuts the step that is running. */
export type SteerMode = 'queue' | 'interrupt';

/** A message sent while a run was going, waiting for the run to take it. */
export interface QueuedMessage {
  /** The server's id for it. Before the server answers, the sender's own
   *  copy has `optimistic:queued:<clientMessageId>` here. */
  messageId: string;
  clientMessageId?: string;
  /** The run that was active when it was sent. */
  runId?: string;
  mode: SteerMode;
  text: string;
  parts: EntryPart[];
  /** When the server queued it, ISO time. */
  queuedAt?: string;
  /** `sending` until the server has it, then `queued`. */
  status: 'sending' | 'queued';
}

/** A queued message the run never took: the run was stopped, failed, or the
 *  server refused the run that would have taken it. Kept so an app can offer
 *  to send it again. A message the user cancelled is not returned. */
export interface ReturnedMessage extends QueuedMessage {
  /** `stopped`, `failed`, or the reason the server gave. */
  reason: string;
}

/** A tool that stepped aside so the run could go on (a detached park). Its
 *  result comes later as a notice in the conversation. */
export interface BackgroundJob {
  toolCallId: string;
  toolName: string;
  /** The run that started it. */
  runId?: string;
  /** When the job stops being answerable, ISO time. */
  expiresAt?: string;
  /** `running` until its result arrives; then how it ended. The job leaves
   *  the list once the run has taken its result. */
  status: 'running' | ParkResultStatus;
  /** What the tool asked with, when this client saw its park. */
  arguments?: unknown;
  /** The park's reason, when this client saw its park. */
  reason?: string;
}

/** A session: an agent run on its own sub-thread, started by a tool of this
 *  thread's run. Open its thread with another `useAgentThread` to show it in
 *  full. */
export interface SessionView {
  name: string;
  /** The session's own thread. */
  threadId: string;
  runId: string;
  /** The tool call that started it. */
  toolCallId: string;
  agent?: string;
  /** `running`, `waiting` (on an approval), or how it ended: `completed`,
   *  `failed`, `cancelled`, `timed_out`. `waiting` comes only from the
   *  sessions route; refresh with `loadSessions`. */
  state: string;
  error?: string;
  /** The approvals it waits on, from the sessions route. Answer one with
   *  `answerSession`. */
  approvals?: Array<{ toolCallId: string; toolName: string; arguments?: unknown }>;
}

/** What the steer route answers. */
export interface SteerResult {
  accepted: boolean;
  threadId?: string;
  runId?: string;
  messageId?: string;
  mode?: SteerMode;
  error?: string;
  /** Why it was refused: `no_active_run`, `inbox_full`, `bad_input`,
   *  `billing`, or your route's own code. */
  reason?: string;
}

export interface ThreadListItem {
  id: string;
  title: string;
  state: AgentState;
  model: string;
  updatedAt: string;
}

export interface SnapshotMessage {
  id: string;
  role: MessageRole;
  content: unknown;
  agentId?: string | null;
}

export interface StreamEvent {
  seq: number;
  type: string;
  payload: any;
  /** When the server wrote it, ISO time. */
  createdAt?: string;
}

export interface SnapshotRun {
  id: string;
  agent: string;
  /** 0 is the dispatched run itself; nested runs are 1+. */
  depth: number;
  state: SubagentStatus | 'QUEUED';
  /** ISO time the run was accepted and put on the queue. */
  enqueuedAt?: string;
  /** ISO time a worker picked the run up; the clock a "running for" timer
   *  counts from. A queued run's is its enqueue time until then. */
  startedAt?: string;
  /** ISO time it ended, once it has. */
  endedAt?: string;
  /** Why it ended, once it has: 'completed', 'output_limit', … */
  stopReason?: string | null;
}

/** The thread's latest run and its clocks, kept from `STATE_CHANGE` alone:
 *  every one names its run and carries `enqueuedAt` (while it waits for a
 *  worker), `startedAt` (while it runs or waits on a human) or `endedAt`
 *  (when it ends), so a timer never refetches history. */
export interface ThreadRun {
  id: string;
  /** Set while the run waits for a worker, and kept after. */
  enqueuedAt?: string;
  /** Set once a worker has the run; absent while it is still queued. */
  startedAt?: string;
  /** Set once the run ended; absent while it is running or waiting. */
  endedAt?: string;
  /** Why the run ended, set with `endedAt`: 'completed', 'cancelled',
   *  'token_budget', 'cost_budget', 'max_steps', or 'output_limit' when the
   *  model's reply was cut off and it could not finish. */
  stopReason?: string;
}

/** An item from a run stream, as the server sends it: a typed event (see the
 *  agentenkit StreamEvent union) with the offset its store gave it. */
export interface WireStreamItem {
  type: string;
  offset: string;
  [key: string]: any;
}

/** The run stream a snapshot carries: what the messages do not have yet, and
 *  where a live read picks up. */
export interface SnapshotStream {
  streamId: string;
  runId: string;
  items: WireStreamItem[];
  end: WireStreamItem | null;
  offset: string | null;
}

export interface ThreadSnapshot {
  thread: { id: string; state: AgentState };
  messages: SnapshotMessage[];
  runs: SnapshotRun[];
  /** The thread record's last seq. */
  lastEventSeq: number;
  /** The unfinished run's record entries (its open park, a refusal), and the
   *  entries of background jobs whose result no run has taken yet. */
  activeEvents: StreamEvent[];
  /** The run stream in flight, or one that just ended. Absent from a server
   *  older than run streams. */
  stream?: SnapshotStream | null;
  /** The thread's approval mode. Absent from a server older than approval
   *  modes. */
  approvalMode?: ApprovalMode;
}

/** One frame of a thread's follow. */
export type FollowFrame =
  | { kind: 'thread'; event: StreamEvent }
  | { kind: 'stream'; streamId: string; item: WireStreamItem }
  | { kind: 'snapshot'; snapshot: ThreadSnapshot };

export interface RunResult {
  accepted: boolean;
  threadId?: string;
  runId?: string;
  error?: string;
  /** Why the server refused the run: `active_run`, `queue_full`,
   *  `billing`, or your route's own code. */
  reason?: string;
  /** How long to wait before sending again, when the server said: the
   *  body's `retryAfterSeconds`, or else a `Retry-After` header in seconds. */
  retryAfterSeconds?: number;
  /** The thread had a run going, so the message was sent to that run
   *  instead of starting a new one (see `whenBusy`). */
  steered?: boolean;
  /** The queued message's id, when `steered` is true. */
  messageId?: string;
}
