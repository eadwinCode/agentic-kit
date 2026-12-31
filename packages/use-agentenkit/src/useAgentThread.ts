'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import {
  resolveConfig,
  routeUrl,
  withQuery,
  type AgentRunConfig,
  type ResolvedConfig,
} from './config.js';
import { mergeConfig, useAgentRunConfig } from './context.js';
import {
  contentToParts,
  contentToText,
  isToolError,
  isToolParked,
  messageToEntries,
  messageToEntry,
  stateActivity,
  toolCallOutcomes,
  toolCallResults, sessionReportOf } from './format.js';
import { formatCursor, streamItemEvents } from './frames.js';
import type {
  AgentActivity,
  AgentState,
  Attachment,
  BackgroundJob,
  SessionView,
  ChatEntry,
  ConnectionState,
  EntryPart,
  MessageRole,
  FollowFrame,
  PendingInput,
  QueuedMessage,
  ReturnedMessage,
  RunResult,
  SnapshotMessage,
  SteerMode,
  SteerResult,
  StreamEvent,
  SubagentStatus,
  SubagentView,
  ThreadListItem,
  ThreadRun,
  ThreadSnapshot,
  ThreadUsage,
  WireStreamItem,
  ApprovalMode,
  Risk,
  ToolKind,
} from './types.js';
import { APPROVAL_MODES } from './types.js';

export interface UseAgentThreadOptions extends AgentRunConfig {
  /** Open this thread instead of whatever persistence remembers. */
  initialThreadId?: string;
}

export interface UseAgentThread {
  threadId: string | undefined;
  entries: ChatEntry[];
  agentState: AgentState;
  activity: AgentActivity;
  historyLoading: boolean;
  pendingInputs: PendingInput[];
  subagents: SubagentView[];
  threads: ThreadListItem[];
  threadsLoading: boolean;
  usage: ThreadUsage | null;
  /** The thread's latest run with its clocks, for a "running for" timer.
   *  Hydrated from the snapshot, then kept from `STATE_CHANGE` alone; null
   *  before the first run. */
  currentRun: ThreadRun | null;
  /** Where the live stream stands. `closed` means the transport gave up; the
   *  hook re-reads the thread and opens a new stream on its own. */
  connection: ConnectionState;
  /** Why the last send did not go through, or why the server refused it
   *  (RUN_REFUSED). A send that fails leaves the conversation as it was and
   *  says so here, rather than marking the thread FAILED. Cleared by the next
   *  send that is accepted. */
  error: string | null;
  /** Messages sent while a run was going, waiting for the run to take
   *  them, oldest first. The sender's own copy shows at once with status
   *  `sending`. A message leaves the list when the run takes it (it then
   *  shows in `entries`) or when it is cancelled. */
  queuedMessages: QueuedMessage[];
  /** Queued messages the run never took, because it was stopped or failed.
   *  Kept so the app can offer to send them again; `dismissReturned`
   *  clears them. */
  returnedMessages: ReturnedMessage[];
  /** Tools that stepped aside so the run could go on (detached parks). A job
   *  stays here until the run has taken its result. */
  backgroundJobs: BackgroundJob[];
  /** Sessions started by this thread's runs: agent runs on their own
   *  sub-threads. Kept live from SESSION_* events; `loadSessions` re-reads
   *  them with the approvals each one waits on. */
  sessions: SessionView[];
  /** The thread's approval mode: which calls run without a person (see
   *  ApprovalMode). Null on a new chat until it is known: the server's
   *  default applies, unless `setApprovalMode` picks one first. */
  approvalMode: ApprovalMode | null;
  loadThreads: () => Promise<void>;
  loadUsage: (threadId?: string) => Promise<void>;
  /** Re-read the sessions (the `sessions` route), with their approvals. */
  loadSessions: () => Promise<void>;
  /** Stop one session. Its tool gets "cancelled" and the run goes on. */
  stopSession: (sessionThreadId: string) => Promise<boolean>;
  /** Answer an approval a session waits on, on the session's thread. */
  answerSession: (sessionThreadId: string, toolCallId: string, approved: boolean, payload?: unknown) => Promise<boolean>;
  /** Send a session a message. `interrupt: true` cuts its current step. A
   *  session that ended is reopened: the message starts a new run on its
   *  thread, and its new result goes to the main thread. */
  messageSession: (sessionThreadId: string, text: string, options?: { interrupt?: boolean }) => Promise<boolean>;
  newThread: () => void;
  selectThread: (threadId: string) => void;
  deleteThread: (threadId: string) => Promise<boolean>;
  /** Refused, with `error` set, while a run is queued, running or waiting on
   *  an approval, or while an earlier send is still in flight. With
   *  `whenBusy` set to `queue` or `interrupt`, a send while a run is going
   *  is steered into that run instead (see `steer`). */
  run: (prompt: string, options?: RunOptions) => Promise<RunResult>;
  /** Send a message to the run that is going. By default it waits for the
   *  end of the current step; `interrupt: true` cuts the step. Refused, with
   *  `error` set, when the thread has no run going. */
  steer: (text: string, options?: SteerOptions) => Promise<SteerResult>;
  /** Take back a queued message the run has not taken yet. False when the
   *  run already took it, or on a transport failure. */
  cancelQueued: (messageId: string) => Promise<boolean>;
  /** Forget a returned message, or all of them when no id is given. */
  dismissReturned: (messageId?: string) => void;
  /** False on refusal or transport failure; activity.detail explains why. */
  stop: () => Promise<boolean>;
  respondToInput: (toolCallId: string, approved: boolean, payload?: unknown) => Promise<boolean>;
  /** Set the thread's approval mode. It shows at once; the next tool call
   *  follows it, in a run that is going too. Parks already waiting stay as
   *  they are. On a new chat it is sent with the first message. False when
   *  the server refused it (`error` says why), and the mode goes back. */
  setApprovalMode: (mode: ApprovalMode) => Promise<boolean>;
}

export interface SteerOptions {
  /** Cut the step that is running, rather than wait for its end. */
  interrupt?: boolean;
  /** Images sent with the message. */
  attachments?: Attachment[];
  /** Anything else the steer route accepts — merged into the request body. */
  [key: string]: unknown;
}

export interface RunOptions {
  model?: string;
  /** Replace this user turn and everything it led to, then answer again. */
  editMessageId?: string;
  /** Images sent with the prompt; they become image parts on the user turn. */
  attachments?: Attachment[];
  /** Name the run yourself, so your own records can be keyed by it before
   *  the server answers. Reusing an id is refused. */
  runId?: string;
  /** Cap this run's round trips below the server's configured ceiling. */
  maxSteps?: number;
  /** Anything else the run route accepts — merged into the request body. */
  [key: string]: unknown;
}

/** States in which a thread already has a run: a new one is refused. */
const ACTIVE: readonly AgentState[] = ['QUEUED', 'RUNNING', 'WAITING_FOR_INPUT'];

/** How long a closed stream waits before the thread is read again, doubled
 *  per try up to the cap. */
const RECONNECT_BASE_MS = 1_000;
const RECONNECT_MAX_MS = 30_000;

/** Mark the call a result belongs to as done (or failed) on the entry that
 *  announced it, so a tool card can flip state in place. */
function settleToolCall(entries: ChatEntry[], toolCallId: string, result: unknown): ChatEntry[] {
  const failed = isToolError(result);
  let touched = false;
  const next = entries.map((entry) => {
    if (!entry.parts.some((p) => p.type === 'tool-call' && p.toolCallId === toolCallId)) return entry;
    touched = true;
    return {
      ...entry,
      parts: entry.parts.map((p): EntryPart =>
        p.type === 'tool-call' && p.toolCallId === toolCallId
          ? { ...p, state: failed ? 'error' : 'done', result }
          : p,
      ),
    };
  });
  return touched ? next : entries;
}

/** The run a STATE_CHANGE speaks for, with the clock it carries:
 *  `enqueuedAt` while the run waits for a worker, `startedAt` once one has
 *  it, `endedAt` once it ended. A server that leaves a clock off still gets
 *  a timer: the frame's own `createdAt` is when the change happened. An event
 *  without a run id says nothing about timing and leaves what is known. */
function runFromStateChange(prev: ThreadRun | null, state: AgentState, p: any, at?: string): ThreadRun | null {
  if (typeof p?.runId !== 'string') return prev;
  const same = prev?.id === p.runId;
  const next: ThreadRun = { id: p.runId };
  const clock = (key: 'enqueuedAt' | 'startedAt' | 'endedAt', now: boolean) =>
    typeof p[key] === 'string' ? p[key] : same && prev?.[key] ? prev[key] : now ? at : undefined;
  const enqueuedAt = clock('enqueuedAt', state === 'QUEUED');
  if (enqueuedAt) next.enqueuedAt = enqueuedAt;
  const startedAt = clock('startedAt', state === 'RUNNING' || state === 'WAITING_FOR_INPUT');
  if (startedAt) next.startedAt = startedAt;
  if (state === 'COMPLETED' || state === 'FAILED' || state === 'CANCELLED') {
    const endedAt = clock('endedAt', true);
    if (endedAt) next.endedAt = endedAt;
    const stopReason = typeof p.stopReason === 'string' ? p.stopReason : same ? prev?.stopReason : undefined;
    if (stopReason) next.stopReason = stopReason;
  }
  return next;
}

/** The snapshot's own dispatched run: the latest at depth 0. */
function latestRun(runs: readonly ThreadSnapshot['runs'][number][] | undefined): ThreadRun | null {
  let latest: ThreadSnapshot['runs'][number] | undefined;
  for (const r of runs ?? []) {
    if (r.depth !== 0) continue;
    if (!latest || (r.startedAt ?? '') > (latest.startedAt ?? '')) latest = r;
  }
  if (!latest) return null;
  const run: ThreadRun = { id: latest.id };
  if (latest.enqueuedAt) run.enqueuedAt = latest.enqueuedAt;
  // A run still waiting has no start of its own: its record's startedAt is
  // the enqueue time until a worker picks it up.
  if (latest.startedAt && latest.state !== 'QUEUED') run.startedAt = latest.startedAt;
  if (latest.endedAt) run.endedAt = latest.endedAt;
  if (latest.stopReason) run.stopReason = latest.stopReason;
  return run;
}

/** Streamed text not yet shown: deltas are gathered here and shown once per
 *  frame, rather than re-rendering the conversation on every token. */
type Pending = { kind: 'text' | 'reasoning'; text: string; serial: number; floor: number };

/** The number a live entry was given (see nextLive), or 0 for any other. */
function liveSerialOf(id: string): number {
  return id.startsWith('live:') ? Number(id.slice(id.lastIndexOf(':') + 1)) || 0 : 0;
}

/** Add streamed text to the conversation: onto the live entry of its kind
 *  when that is the last one and belongs to the same step, as a new live
 *  entry otherwise. */
function appendDelta(prev: ChatEntry[], d: Pending): ChatEntry[] {
  const prefix = d.kind === 'text' ? 'live:assistant:' : 'live:reasoning:';
  const last = prev.at(-1);
  if (last?.kind === d.kind && last.id.startsWith(prefix) && !last.agentId && liveSerialOf(last.id) > d.floor) {
    const text = last.text + d.text;
    return [...prev.slice(0, -1), { ...last, text, parts: [{ type: d.kind, text }] }];
  }
  return [
    ...prev,
    { id: `${prefix}${d.serial}`, kind: d.kind, role: 'assistant', text: d.text, parts: [{ type: d.kind, text: d.text }] },
  ];
}

/** Run `fn` on the next frame, or soon after where there are no frames. */
function nextFrame(fn: () => void): () => void {
  if (typeof window !== 'undefined' && typeof window.requestAnimationFrame === 'function') {
    const id = window.requestAnimationFrame(fn);
    return () => window.cancelAnimationFrame(id);
  }
  const id = setTimeout(fn, 16);
  return () => clearTimeout(id);
}

/** Hydrates durable messages first, then resumes the canonical event stream at
 *  the snapshot cursor, so a reload — or a second tab — rebuilds the same
 *  conversation with the server as the only source of truth.
 *
 *  Every endpoint, label and formatter is replaceable through the options or a
 *  surrounding provider; see `AgentRunConfig`. */
/** The platform's own event types. Any other type on the thread is an
 *  app's event, handed to `onCustom` as well. */
const PLATFORM_TYPES: ReadonlySet<string> = new Set([
  'CHUNK', 'STATE_CHANGE', 'STEP_COMMITTED', 'STEP_FINISHED', 'INPUT_REQUIRED', 'INPUT_EXPIRED',
  'HITL_RESPONSE', 'MESSAGE_APPENDED', 'MESSAGES_DROPPED', 'CONTEXT_COMPACTED', 'SUBAGENT_STARTED',
  'SUBAGENT_CHUNK', 'SUBAGENT_COMPLETED', 'SUBAGENT_FAILED', 'TEXT_RESULT', 'THREAD_DELETED', 'HEARTBEAT',
  'RUN_REFUSED', 'TOKEN_BUDGET_EXHAUSTED', 'COST_BUDGET_EXHAUSTED', 'RUN_STARTED', 'RUN_ENDED',
  'RECORD_CHANGED', 'SNAPSHOT', 'MESSAGE_QUEUED', 'MESSAGE_STEERED', 'MESSAGE_UNQUEUED', 'PARK_DETACHED',
  'PARK_RESULT_QUEUED', 'PARK_RESULT_DELIVERED', 'STEP_INTERRUPTED', 'APPROVAL_MODE_SET', 'TOOL_AUTO_APPROVED',
  'SESSION_STARTED', 'SESSION_RESUMED', 'SESSION_COMPLETED', 'SESSION_FAILED', 'SESSION_STATUS',
]);

function isApprovalMode(m: unknown): m is ApprovalMode {
  return typeof m === 'string' && (APPROVAL_MODES as readonly string[]).includes(m);
}
const isRisk = (r: unknown): r is Risk => r === 'low' || r === 'medium' || r === 'high';
const isToolKind = (k: unknown): k is ToolKind => k === 'read' || k === 'edit' || k === 'other';

/** Record entries that close a park: its answer, its expiry, its detach. */
const SETTLES_PARK: ReadonlySet<string> = new Set(['HITL_RESPONSE', 'INPUT_EXPIRED', 'PARK_DETACHED']);

/** A fresh id for a message this client sends. The server echoes it back,
 *  so the real message can replace exactly this client's own copy. */
function newClientMessageId(): string {
  return `cm-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

/** The parts a message this client sends shows with: its text, then its
 *  images. */
function sentParts(text: string, attachments: readonly Attachment[] | undefined): EntryPart[] {
  const parts: EntryPart[] = text ? [{ type: 'text', text }] : [];
  for (const a of attachments ?? []) parts.push({ type: 'image', image: a.url, mimeType: a.mediaType });
  return parts;
}

export function useAgentThread(options: UseAgentThreadOptions = {}): UseAgentThread {
  const { initialThreadId, ...config } = options;

  // Provider first, own options over it. Resolved every render rather than
  // memoized: the options object is almost always an inline literal, so a
  // dependency array on it would either churn or go stale.
  const resolved = resolveConfig(mergeConfig(useAgentRunConfig(), config));

  // Callbacks below must stay stable across renders, so they read config from
  // a ref instead of listing it in deps. A route changed after mount therefore
  // applies to the NEXT request; an open stream keeps the URL it has.
  const cfgRef = useRef<ResolvedConfig>(resolved);
  cfgRef.current = resolved;

  const [threadId, setThreadId] = useState<string | undefined>(initialThreadId);
  const [entries, setEntries] = useState<ChatEntry[]>([]);
  const [agentState, setAgentState] = useState<AgentState>('IDLE');
  const [activity, setActivityState] = useState<AgentActivity>(() =>
    stateActivity('IDLE', resolved.labels),
  );
  const [historyLoading, setHistoryLoading] = useState(false);
  // A parent step can park several nested runs at once, so the run waits on a
  // SET of approvals — the thread resumes when the last one is answered.
  const [pendingInputs, setPendingInputs] = useState<PendingInput[]>([]);
  const [approvalMode, setApprovalModeState] = useState<ApprovalMode | null>(null);
  const approvalModeRef = useRef<ApprovalMode | null>(null);
  approvalModeRef.current = approvalMode;
  /** A mode picked on a new chat, before it has a thread: sent with the
   *  first message. */
  const pendingMode = useRef<ApprovalMode | null>(null);
  const [subagents, setSubagents] = useState<SubagentView[]>([]);
  const [threads, setThreads] = useState<ThreadListItem[]>([]);
  const [threadsLoading, setThreadsLoading] = useState(resolved.loadThreadsOnMount);
  const [usage, setUsage] = useState<ThreadUsage | null>(null);
  const [currentRun, setCurrentRun] = useState<ThreadRun | null>(null);
  const [connection, setConnection] = useState<ConnectionState>('connecting');
  const [error, setError] = useState<string | null>(null);
  const [queuedMessages, setQueuedMessages] = useState<QueuedMessage[]>([]);
  const [returnedMessages, setReturnedMessages] = useState<ReturnedMessage[]>([]);
  const [backgroundJobs, setBackgroundJobs] = useState<BackgroundJob[]>([]);
  const [sessions, setSessions] = useState<SessionView[]>([]);
  const sessionsRef = useRef(sessions);
  // The newest run each session's SESSION_RESUMED named (see mergeSessions).
  const resumedRef = useRef(new Map<string, string>());
  sessionsRef.current = sessions;
  /** The queue as last set. Kept beside the state so an event can read the
   *  item it moves (to `returnedMessages`) in the same pass. */
  const queuedRef = useRef<QueuedMessage[]>([]);
  const updateQueued = useCallback((fn: (prev: QueuedMessage[]) => QueuedMessage[]) => {
    const next = fn(queuedRef.current);
    if (next === queuedRef.current) return;
    queuedRef.current = next;
    setQueuedMessages(next);
  }, []);
  /** What each park asked, by tool call id, so a job that steps aside can
   *  keep its arguments and reason. */
  const parkInfo = useRef<Map<string, { arguments: unknown; reason: string }>>(new Map());
  /** While a snapshot is replayed: the parks it already shows as settled.
   *  Their INPUT_REQUIRED replays (from the record and from the run stream)
   *  must not show a card again. */
  const settledParks = useRef<Set<string> | null>(null);
  /** Bumped to read the thread again and open a new stream after the old one
   *  closed for good. */
  const [reloadKey, setReloadKey] = useState(0);
  const threadRef = useRef<string | undefined>(threadId);
  threadRef.current = threadId;
  /** What the last render showed, for `run()` to put back if a send fails. */
  const shownRef = useRef({ entries, agentState, activity, pendingInputs, subagents, currentRun });
  shownRef.current = { entries, agentState, activity, pendingInputs, subagents, currentRun };
  /** The activity as last set, so a delta only re-renders when the phase
   *  actually changes. */
  const activityRef = useRef(activity);
  const setActivity = useCallback((next: AgentActivity | ((current: AgentActivity) => AgentActivity)) => {
    setActivityState((current) => {
      const value = typeof next === 'function' ? next(current) : next;
      activityRef.current = value;
      return value;
    });
  }, []);
  /** When each run ended, as its terminal STATE_CHANGE said. A stop is
   *  accepted before the worker that held the run has torn down, so a
   *  snapshot taken in between can still lack the end; the event's word
   *  stands. */
  const runEndings = useRef<Map<string, string>>(new Map());
  /** Tool calls already visible from the durable messages. The snapshot's
   *  activeEvents can replay the same step's chunks, so without this a
   *  reconnect renders a finished tool call twice. */
  const seenToolCalls = useRef<Set<string>>(new Set());
  /** Results already visible from the durable messages, kept apart from the
   *  calls: a live result must still render after its live call did. */
  const seenToolResults = useRef<Set<string>>(new Set());
  /** The seq of the last event applied. An event at or below it is one this
   *  client already has — a replay, or a transport that resent — and is
   *  dropped before anything sees it. Notices (seq 0) always pass. */
  const lastSeqRef = useRef(-1);
  /** Numbers the live entries. Not the event's seq: a run stream item has
   *  none (it arrives as seq 0), and two entries with one id share a React
   *  key. */
  const liveSerial = useRef(0);
  const nextLive = () => ++liveSerial.current;
  /** The last live number from a step the server saved: its step ended, or
   *  a new segment began. What a failed step streamed after it was never
   *  saved, and is dropped. */
  const committedSerial = useRef(0);
  /** The run stream being read: its id, the offset of the last item
   *  applied, and every offset applied from it. An item already applied —
   *  one a snapshot covered, or a transport resent — is dropped. A new stream
   *  starts afresh. */
  const streamRef = useRef<{ streamId?: string; offset?: string; seen: Set<string> }>({ seen: new Set() });
  /** The messages the latest snapshot held, so a SNAPSHOT frame, which
   *  carries only the newer ones, can be laid over them. */
  const messagesRef = useRef<SnapshotMessage[]>([]);
  /** Streamed text waiting for the next frame. */
  const pendingDeltas = useRef<Pending[]>([]);
  const cancelFlush = useRef<(() => void) | null>(null);
  /** A send is on its way: a second one would race it (two threads made by
   *  two fast sends on a new thread). */
  const sending = useRef(false);
  /** Only the latest thread-list request may land. */
  const threadsRequest = useRef(0);
  /** Closed streams in a row, for the reconnect backoff. */
  const reconnectTries = useRef(0);
  /** The thread the per-thread state belongs to. */
  const shownThread = useRef<string | undefined>(threadId);

  /** Show the streamed text gathered so far, in one render. */
  const flushDeltas = useCallback(() => {
    cancelFlush.current?.();
    cancelFlush.current = null;
    const batch = pendingDeltas.current;
    if (batch.length === 0) return;
    pendingDeltas.current = [];
    setEntries((prev) => batch.reduce(appendDelta, prev));
  }, []);

  const queueDelta = useCallback(
    (d: Pending) => {
      const batch = pendingDeltas.current;
      const last = batch.at(-1);
      if (last?.kind === d.kind) last.text += d.text;
      else batch.push({ ...d });
      cancelFlush.current ??= nextFrame(() => {
        cancelFlush.current = null;
        flushDeltas();
      });
    },
    [flushDeltas],
  );

  /** Everything that belongs to one thread, back to empty. */
  const clearThreadState = useCallback(() => {
    cancelFlush.current?.();
    cancelFlush.current = null;
    pendingDeltas.current = [];
    lastSeqRef.current = -1;
    streamRef.current = { seen: new Set() };
    messagesRef.current = [];
    // runEndings stays: it is keyed by run id, and a stop's end must outlive
    // a switch away and back.
    seenToolCalls.current = new Set();
    seenToolResults.current = new Set();
    setEntries([]);
    setSubagents([]);
    setPendingInputs([]);
    setUsage(null);
    setCurrentRun(null);
    setError(null);
    queuedRef.current = [];
    setQueuedMessages([]);
    setReturnedMessages([]);
    setBackgroundJobs([]);
    setSessions([]);
    parkInfo.current = new Map();
  }, []);

  /** One place where the caller's headers and fetch are applied. */
  const request = useCallback(async (url: string, init: RequestInit = {}) => {
    const cfg = cfgRef.current;
    const extra = await cfg.headers();
    return cfg.fetch(url, {
      ...init,
      headers: { ...Object.fromEntries(new Headers(extra).entries()), ...(init.headers ?? {}) },
    });
  }, []);

  const postJson = useCallback(
    (url: string, body: unknown) =>
      request(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      }),
    [request],
  );

  /** Tokens spent and context load. Read after hydration and again whenever a
   *  run ends — both only change when a run writes. */
  const loadUsage = useCallback(
    async (id?: string) => {
      const cfg = cfgRef.current;
      const target = id ?? threadRef.current;
      if (!target) return;
      try {
        const res = await request(
          routeUrl(cfg.routes.usage, { threadId: target }, cfg.baseUrl),
        );
        if (!res.ok) return;
        const data = (await res.json()) as ThreadUsage;
        if (threadRef.current === target) setUsage(data);
      } catch {
        // usage is a read-only extra — never break the conversation over it
      }
    },
    [request],
  );

  /** The thread's sessions, with the approvals they wait on. Best-effort: an
   *  app without the route simply has none until events arrive. */
  const loadSessions = useCallback(async () => {
    const cfg = cfgRef.current;
    const target = threadRef.current;
    if (!target || !cfg.routes.sessions) return;
    try {
      const res = await request(routeUrl(cfg.routes.sessions, { threadId: target }, cfg.baseUrl));
      if (!res.ok) return;
      const data = (await res.json()) as { sessions?: SessionView[] };
      if (threadRef.current === target && Array.isArray(data.sessions)) {
        const listed = data.sessions;
        // Once the answer names the resumed run, it has caught up.
        for (const s of listed) if (resumedRef.current.get(s.threadId) === s.runId) resumedRef.current.delete(s.threadId);
        setSessions((prev) => mergeSessions(prev, listed, resumedRef.current));
      }
    } catch {
      // a read-only extra — never break the conversation over it
    }
  }, [request]);

  /** Thread picker / sidebar: best-effort refresh, most recent first. Only
   *  the latest request lands: an older, slower answer never replaces it. */
  const loadThreads = useCallback(async () => {
    const cfg = cfgRef.current;
    const mine = ++threadsRequest.current;
    try {
      setThreadsLoading(true);
      const res = await request(cfg.baseUrl + cfg.routes.threads);
      if (!res.ok || mine !== threadsRequest.current) return;
      const data = await res.json();
      if (mine === threadsRequest.current) setThreads(data.threads ?? []);
    } catch {
      // sidebar is best-effort — ignore transport errors
    } finally {
      if (mine === threadsRequest.current) setThreadsLoading(false);
    }
  }, [request]);

  useEffect(() => {
    if (!resolved.loadThreadsOnMount) return;
    void loadThreads();
  }, [loadThreads, resolved.loadThreadsOnMount]);

  /** Slow-cadence sidebar refresh: other tabs (or the worker) can flip thread
   *  states without this tab seeing the event. */
  useEffect(() => {
    const every = resolved.threadsRefreshMs;
    if (every === false) return;
    const id = setInterval(() => void loadThreads(), every);
    return () => clearInterval(id);
  }, [loadThreads, resolved.threadsRefreshMs]);

  /** Start a new thread: clear the pointer so the next run creates one. */
  const newThread = useCallback(() => {
    clearThreadState();
    shownThread.current = undefined;
    setThreadId(undefined);
    setAgentState('IDLE');
    setActivity(stateActivity('IDLE', cfgRef.current.labels));
    // A new chat starts on the server's default mode until one is picked.
    setApprovalModeState(null);
    pendingMode.current = null;
    cfgRef.current.persistence?.clear();
  }, [clearThreadState, setActivity]);

  /** Select an existing thread — hydration and stream resume run in the
   *  threadId effect below. */
  const selectThread = useCallback((id: string) => {
    setThreadId(id);
  }, []);

  /** Delete a thread: the platform cascades messages, events, usage and runs.
   *  If it is the open thread, reset the view; 404 counts as success (someone
   *  in another tab beat us to it). */
  const deleteThread = useCallback(
    async (id: string) => {
      const cfg = cfgRef.current;
      try {
        const res = await request(
          routeUrl(cfg.routes.deleteThread, { threadId: id }, cfg.baseUrl),
          { method: 'DELETE' },
        );
        if (!res.ok && res.status !== 404) return false;
        if (threadRef.current === id) newThread();
        void loadThreads();
        return true;
      } catch {
        return false;
      }
    },
    [newThread, loadThreads, request],
  );

  // Recover the last thread when the caller named none.
  useEffect(() => {
    if (initialThreadId || threadRef.current) return;
    const recovered = cfgRef.current.persistence?.load();
    if (recovered) setThreadId(recovered);
  }, [initialThreadId]);

  const applyEvent = useCallback(
    (data: StreamEvent) => {
      // Already applied: a replay the snapshot covered, or a transport that
      // resent after reconnecting. Dropped before anything sees it.
      if (data.seq !== 0 && data.seq <= lastSeqRef.current) return;
      if (data.seq !== 0) lastSeqRef.current = data.seq;

      const cfg = cfgRef.current;
      const { labels, format } = cfg;
      const p = data.payload ?? {};

      // Streamed text is gathered and shown once per frame; the activity only
      // changes when the phase does.
      if (data.type === 'CHUNK' && (p?.type === 'text-delta' || p?.type === 'reasoning')) {
        if (cfg.onEvent?.(data) === true) return;
        const kind = p.type === 'text-delta' ? 'text' : 'reasoning';
        const phase = kind === 'text' ? 'responding' : 'thinking';
        if (activityRef.current.phase !== phase) {
          setActivity({ phase, label: kind === 'text' ? labels.responding : labels.thinking });
        }
        // Providers that do not expose reasoning send none; an empty one is
        // only a phase change.
        if (typeof p.textDelta === 'string' && p.textDelta) {
          queueDelta({ kind, text: p.textDelta, serial: nextLive(), floor: committedSerial.current });
        }
        return;
      }
      // Anything else lands after the text before it.
      flushDeltas();

      // The app sees every event first, and can claim it.
      if (cfg.onEvent?.(data) === true) return;

      switch (data.type) {
        case 'STATE_CHANGE': {
          const nextState = p.state as AgentState;
          setAgentState(nextState);
          if (typeof p.runId === 'string' && typeof p.endedAt === 'string') {
            runEndings.current.set(p.runId, p.endedAt);
          }
          setCurrentRun((prev) => runFromStateChange(prev, nextState, p, data.createdAt));
          if (nextState === 'RUNNING') {
            // The park was resolved: every child that was waiting is re-entered
            // where it stopped.
            setSubagents((prev) =>
              prev.map((s) =>
                s.status === 'WAITING_FOR_INPUT' ? { ...s, status: 'RUNNING' } : s,
              ),
            );
          }
          setActivity((current) => {
            if (
              nextState === 'RUNNING' &&
              ['thinking', 'responding', 'tool-call', 'tool-result'].includes(current.phase)
            ) {
              return current;
            }
            // The park already said what it waits on: a tool waiting on its
            // own work is not "waiting for approval".
            if (nextState === 'WAITING_FOR_INPUT' && current.phase === 'waiting-input') return current;
            const next = stateActivity(nextState, labels);
            // A failure says why.
            return nextState === 'FAILED' && typeof p.error === 'string' ? { ...next, detail: p.error } : next;
          });
          if (nextState !== 'WAITING_FOR_INPUT') setPendingInputs([]);
          // Terminal states land in the durable thread row — refresh the
          // sidebar so it stops claiming a finished run is still RUNNING.
          if (nextState === 'COMPLETED' || nextState === 'FAILED' || nextState === 'CANCELLED') {
            void loadThreads();
            void loadUsage();
          }
          break;
        }

        // Another client sent a message on this thread, or this one's send
        // was confirmed. The sending client added it to its own state before
        // the request went out, so this is where every OTHER one learns what
        // was asked.
        case 'MESSAGE_APPENDED': {
          const entry = messageToEntry(
            {
              id: String(p.id),
              role: p.role as MessageRole,
              content: p.content,
              agentId: (p.agentId ?? null) as string | null,
            },
            format,
          );
          if (!entry) break;
          setEntries((prev) => {
            // Already have it — a replayed event, or our own optimistic copy
            // now confirmed. Replace the optimistic one so the real id lands
            // (editing a message needs it), otherwise it would show twice. It
            // is found by the id this client gave it; a server that does not
            // echo one is matched by text.
            if (prev.some((e) => e.id === entry.id)) return prev;
            const optimistic =
              typeof p.clientMessageId === 'string'
                ? prev.findIndex((e) => e.id === `optimistic:user:${p.clientMessageId}`)
                : prev.findIndex((e) => e.id.startsWith('optimistic:user:') && e.text === entry.text);
            if (optimistic !== -1) {
              const next = [...prev];
              next[optimistic] = entry;
              return next;
            }
            return [...prev, entry];
          });
          break;
        }

        // An edit dropped that turn and everything after it. The editing client
        // already truncated its own view; this is for the others.
        case 'MESSAGES_DROPPED': {
          setEntries((prev) => {
            const at = prev.findIndex((e) => e.id === p.fromMessageId);
            return at === -1 ? prev : prev.slice(0, at);
          });
          break;
        }

        // A generate-text agent streams nothing: its whole answer arrives here.
        case 'TEXT_RESULT': {
          if (typeof p.text !== 'string' || !p.text) break;
          const id = `live:text-result:${nextLive()}`;
          setEntries((prev) => [
            ...prev,
            {
              id,
              kind: 'text',
              role: 'assistant',
              text: p.text,
              parts: [{ type: 'text', text: p.text }],
            },
          ]);
          break;
        }

        // The thread is gone, deleted here or elsewhere: start afresh.
        case 'THREAD_DELETED': {
          if (!p.threadId || p.threadId === threadRef.current) {
            newThread();
            void loadThreads();
          }
          break;
        }

        // The thread's approval mode changed, here or in another tab.
        case 'APPROVAL_MODE_SET': {
          if (isApprovalMode(p.mode)) setApprovalModeState(p.mode);
          break;
        }

        // An approval was answered, here or in another tab: its card goes.
        case 'HITL_RESPONSE': {
          setPendingInputs((prev) => prev.filter((r) => r.toolCallId !== p.toolCallId));
          break;
        }

        // The server would not start the run: billing, a full queue.
        case 'RUN_REFUSED': {
          const why = typeof p.error === 'string' ? p.error : String(p.reason ?? '');
          setError(why || labels.runRefused);
          setActivity({ phase: 'failed', label: labels.runRefused, ...(why ? { detail: why } : {}) });
          break;
        }

        case 'CHUNK': {
          if (p?.type === 'source') {
            setActivity({ phase: 'thinking', label: labels.reviewingSources });
          } else if (p?.type === 'tool-call-streaming-start' || p?.type === 'tool-call-delta') {
            if (activityRef.current.phase !== 'tool-call' || activityRef.current.detail !== p.toolName) {
              setActivity({ phase: 'tool-call', label: labels.preparingToolCall, detail: p.toolName });
            }
          } else if (p?.type === 'tool-call') {
            if (p.toolCallId && seenToolCalls.current.has(p.toolCallId)) break; // already durable
            if (p.toolCallId) seenToolCalls.current.add(p.toolCallId);
            setActivity({ phase: 'tool-call', label: labels.callingTool, detail: p.toolName });
            const id = `live:tool-call:${nextLive()}`;
            setEntries((prev) => [
              ...prev,
              {
                id,
                kind: 'tool',
                role: 'tool',
                text: format.toolCall(p.toolName, p.args ?? {}),
                parts: [
                  {
                    type: 'tool-call',
                    toolCallId: p.toolCallId,
                    toolName: p.toolName,
                    args: p.args ?? {},
                    state: 'running',
                  },
                ],
              },
            ]);
          } else if (p?.type === 'tool-result') {
            // The park sentinel is an internal marker, not a result — it is
            // never persisted and must never be shown.
            if (isToolParked(p.result)) break;
            if (p.toolCallId && seenToolResults.current.has(p.toolCallId)) break; // already durable
            if (p.toolCallId) seenToolResults.current.add(p.toolCallId);
            setActivity({ phase: 'tool-result', label: labels.toolCompleted, detail: p.toolName });
            const id = `live:tool-result:${nextLive()}`;
            setEntries((prev) => [
              ...settleToolCall(prev, p.toolCallId, p.result),
              {
                id,
                kind: 'tool',
                role: 'tool',
                text: format.toolResult(p.toolName, p.result),
                parts: [
                  { type: 'tool-result', toolCallId: p.toolCallId, toolName: p.toolName, result: p.result },
                ],
              },
            ]);
          }
          break;
        }

        case 'INPUT_REQUIRED': {
          const reason: string = p.reason ?? 'approval';
          if (typeof p.toolCallId === 'string') {
            parkInfo.current.set(p.toolCallId, { arguments: p.arguments, reason });
          }
          // A replay of a park that was already answered, expired or let go
          // of: it waits on nothing, so it shows nothing.
          if (settledParks.current?.has(p.toolCallId)) break;
          setAgentState('WAITING_FOR_INPUT');
          setActivity({
            phase: 'waiting-input',
            label: reason === 'approval' ? labels.waitingApproval : labels.waitingWork,
            detail: p.toolName,
          });
          setPendingInputs((prev) =>
            prev.some((r) => r.toolCallId === p.toolCallId)
              ? prev // replayed on reconnect
              : [
                  ...prev,
                  {
                    toolCallId: p.toolCallId,
                    toolName: p.toolName,
                    agentId: p.agentId ?? null,
                    agentName: p.nested?.name,
                    depth: p.nested?.depth,
                    arguments: p.arguments,
                    reason,
                    ...(p.expiresAt ? { expiresAt: p.expiresAt } : {}),
                    ...(p.detachable === true ? { detachable: true } : {}),
                    ...(isRisk(p.risk) ? { risk: p.risk } : {}),
                    ...(isToolKind(p.kind) ? { kind: p.kind } : {}),
                  },
                ],
          );
          // The child that asked is suspended, not working.
          if (p.agentId) {
            setSubagents((prev) =>
              prev.map((s) =>
                s.agentId === p.agentId ? { ...s, status: 'WAITING_FOR_INPUT' } : s,
              ),
            );
          }
          break;
        }

        case 'INPUT_EXPIRED':
          // Only this request expired; any sibling approval is still open.
          setPendingInputs((prev) => prev.filter((r) => r.toolCallId !== p.toolCallId));
          // A park closed because the user sent a message is not a failure:
          // the run goes on with that message.
          if (p.reason !== 'steered') setActivity({ phase: 'failed', label: labels.approvalExpired });
          break;

        // A message sent during the run now waits for the run to take it.
        // The sender's own copy is found by the id it gave the message.
        case 'MESSAGE_QUEUED': {
          if (typeof p.messageId !== 'string') break;
          // A session's report is not the user's to see queued or take
          // back: it shows when it lands.
          if (sessionReportOf(p.content)) break;
          const clientMessageId = typeof p.clientMessageId === 'string' ? p.clientMessageId : undefined;
          const item: QueuedMessage = {
            messageId: p.messageId,
            ...(clientMessageId ? { clientMessageId } : {}),
            ...(typeof p.runId === 'string' ? { runId: p.runId } : {}),
            mode: p.mode === 'interrupt' ? 'interrupt' : 'queue',
            text: contentToText(p.content, format),
            parts: contentToParts(p.content),
            ...(typeof p.queuedAt === 'string' ? { queuedAt: p.queuedAt } : {}),
            status: 'queued',
          };
          updateQueued((prev) => {
            if (prev.some((m) => m.messageId === item.messageId)) return prev;
            const own = clientMessageId ? prev.findIndex((m) => m.clientMessageId === clientMessageId) : -1;
            if (own === -1) return [...prev, item];
            const next = [...prev];
            next[own] = item;
            return next;
          });
          break;
        }

        // The run took the message. It shows in the conversation through its
        // own MESSAGE_APPENDED, which comes first.
        case 'MESSAGE_STEERED':
          updateQueued((prev) => prev.filter((m) => m.messageId !== p.messageId));
          break;

        // The message left the queue without being taken. One the user
        // cancelled is simply gone; one the run dropped (it stopped or
        // failed) is kept so the app can offer it again.
        case 'MESSAGE_UNQUEUED': {
          const item = queuedRef.current.find((m) => m.messageId === p.messageId);
          updateQueued((prev) => prev.filter((m) => m.messageId !== p.messageId));
          if (!item || p.reason === 'cancelled') break;
          const reason = typeof p.reason === 'string' && p.reason ? p.reason : 'stopped';
          setReturnedMessages((prev) =>
            prev.some((m) => m.messageId === item.messageId) ? prev : [...prev, { ...item, reason }],
          );
          break;
        }

        // A park stepped aside so the run could go on: it is no longer
        // something the run waits on, but a job whose result comes later.
        case 'PARK_DETACHED': {
          if (typeof p.toolCallId !== 'string') break;
          setPendingInputs((prev) => prev.filter((r) => r.toolCallId !== p.toolCallId));
          const asked = parkInfo.current.get(p.toolCallId);
          const job: BackgroundJob = {
            toolCallId: p.toolCallId,
            toolName: String(p.toolName ?? 'tool'),
            ...(typeof p.runId === 'string' ? { runId: p.runId } : {}),
            ...(typeof p.expiresAt === 'string' ? { expiresAt: p.expiresAt } : {}),
            status: 'running',
            ...(asked ? { arguments: asked.arguments, reason: asked.reason } : {}),
          };
          setBackgroundJobs((prev) => (prev.some((j) => j.toolCallId === job.toolCallId) ? prev : [...prev, job]));
          break;
        }

        // The job's result arrived. It waits for the run to take it.
        case 'PARK_RESULT_QUEUED': {
          if (typeof p.toolCallId !== 'string') break;
          const status = p.status === 'denied' || p.status === 'timed_out' ? p.status : 'finished';
          setBackgroundJobs((prev) =>
            prev.some((j) => j.toolCallId === p.toolCallId)
              ? prev.map((j) => (j.toolCallId === p.toolCallId ? { ...j, status } : j))
              : [
                  ...prev,
                  {
                    toolCallId: p.toolCallId,
                    toolName: String(p.toolName ?? 'tool'),
                    ...(typeof p.runId === 'string' ? { runId: p.runId } : {}),
                    status,
                  },
                ],
          );
          break;
        }

        // Sessions: agent runs on their own sub-threads.
        case 'SESSION_STARTED': {
          if (typeof p.runId !== 'string') break;
          const view: SessionView = {
            name: String(p.name ?? 'session'), threadId: String(p.threadId ?? ''), runId: p.runId,
            toolCallId: String(p.toolCallId ?? ''), ...(typeof p.agent === 'string' ? { agent: p.agent } : {}),
            state: 'running',
          };
          setSessions((prev) => (prev.some((s) => s.threadId === view.threadId) ? prev : [...prev, view]));
          setActivity({ phase: 'tool-call', label: labels.sessionWorking, detail: view.name });
          break;
        }
        // A session that ended was reopened: same thread, a new run.
        case 'SESSION_RESUMED': {
          if (typeof p.runId !== 'string' || typeof p.threadId !== 'string') break;
          resumedRef.current.set(p.threadId, p.runId);
          setSessions((prev) =>
            prev.map((s) => {
              if (s.threadId !== p.threadId) return s;
              const { approvals: _a, error: _e, ...rest } = s;
              return { ...rest, runId: p.runId as string, state: 'running' };
            }),
          );
          setActivity({ phase: 'tool-call', label: labels.sessionWorking, detail: String(p.name ?? '') });
          break;
        }
        case 'SESSION_COMPLETED':
        case 'SESSION_FAILED': {
          if (typeof p.runId !== 'string') break;
          const state = String(p.state ?? (data.type === 'SESSION_COMPLETED' ? 'completed' : 'failed'));
          const error = typeof p.error === 'string' && p.error ? p.error : undefined;
          setSessions((prev) =>
            prev.map((s) => {
              if (s.runId !== p.runId) return s;
              const { approvals: _gone, ...rest } = s;
              return { ...rest, state, ...(error ? { error } : {}) };
            }),
          );
          break;
        }

        // The run took the result; its notice shows in the conversation.
        case 'PARK_RESULT_DELIVERED':
          setBackgroundJobs((prev) => prev.filter((j) => j.toolCallId !== p.toolCallId));
          break;

        // The step that was running was cut to read a new message. Nothing
        // of it was saved, so what it streamed goes: else its half answer
        // would run into the next step's text. A subagent's card stays.
        case 'STEP_INTERRUPTED': {
          const floor = committedSerial.current;
          setEntries((prev) =>
            prev.filter((e) => e.id.startsWith('live:subagent:') || liveSerialOf(e.id) <= floor),
          );
          setActivity({ phase: 'thinking', label: labels.thinking });
          break;
        }

        case 'SUBAGENT_STARTED': {
          setActivity({ phase: 'tool-call', label: labels.subagentWorking, detail: p.name });
          const id = `live:subagent:${p.agentId}:${nextLive()}`;
          setEntries((prev) => [
            ...prev,
            {
              id,
              kind: 'tool',
              role: 'tool',
              text: format.subagentStarted(p.name),
              parts: [{ type: 'text', text: format.subagentStarted(p.name) }],
            },
          ]);
          setSubagents((prev) =>
            prev.some((s) => s.agentId === p.agentId)
              ? // Already hydrated from its persisted turns — name it.
                prev.map((s) =>
                  s.agentId === p.agentId ? { ...s, name: p.name, depth: p.depth ?? s.depth } : s,
                )
              : [
                  ...prev,
                  {
                    agentId: p.agentId,
                    name: p.name,
                    depth: p.depth ?? 1,
                    status: 'RUNNING',
                    text: '',
                  },
                ],
          );
          break;
        }

        case 'SUBAGENT_CHUNK':
          // The child's answer only: its thinking and its tool traffic are
          // not what it said.
          if (p.chunk?.type !== 'text-delta' || typeof p.chunk.textDelta !== 'string') break;
          setSubagents((prev) =>
            prev.map((s) =>
              s.agentId === p.agentId ? { ...s, text: s.text + p.chunk.textDelta } : s,
            ),
          );
          break;

        case 'SUBAGENT_COMPLETED':
          setActivity({ phase: 'tool-result', label: labels.subagentCompleted, detail: p.name });
          setSubagents((prev) =>
            prev.map((s) => (s.agentId === p.agentId ? { ...s, status: 'COMPLETED' } : s)),
          );
          break;

        case 'SUBAGENT_FAILED':
          setSubagents((prev) =>
            prev.map((s) =>
              s.agentId === p.agentId
                ? { ...s, status: (p.state as SubagentStatus) ?? 'FAILED', error: p.error }
                : s,
            ),
          );
          break;
      }
    },
    [flushDeltas, loadThreads, loadUsage, newThread, queueDelta, setActivity, updateQueued],
  );

  /** One item from a run stream. A new stream starts its own cursor; an
   *  item already applied from this one is dropped. The reducer sees it as
   *  the thread event it stands for (see streamItemEvents). */
  const applyStreamItem = useCallback(
    (streamId: string, item: WireStreamItem) => {
      const at = streamRef.current;
      if (at.streamId !== streamId) {
        streamRef.current = { streamId, seen: new Set() };
        committedSerial.current = liveSerial.current;
      }
      const cur = streamRef.current;
      if (cur.seen.has(item.offset)) return;
      cur.seen.add(item.offset);
      cur.offset = item.offset;
      if (item.type === 'CUSTOM') cfgRef.current.onCustom?.(String(item.name), item.value);
      for (const event of streamItemEvents(item)) applyEvent(event);
      if (item.type === 'STEP_FINISHED') {
        flushDeltas();
        committedSerial.current = liveSerial.current;
      } else if (item.type === 'RUN_ERROR') {
        // The step that failed was never saved, and a retry streams it
        // again: what it showed goes, so the retry does not add to it. A
        // subagent's card stays; its run is its own.
        flushDeltas();
        const floor = committedSerial.current;
        setEntries((prev) =>
          prev.filter((e) => e.id.startsWith('live:subagent:') || liveSerialOf(e.id) <= floor),
        );
      }
    },
    [applyEvent, flushDeltas],
  );

  /** Show a snapshot: the durable messages, the subagent cards, the run's
   *  clocks, the unfinished run's record entries and its run stream. The
   *  history read and a SNAPSHOT frame both come through here. */
  const hydrate = useCallback(
    (snapshot: ThreadSnapshot, forThread: string) => {
      const cfg = cfgRef.current;
      // The snapshot is the whole durable truth: a re-read after a closed
      // stream starts from it too, with nothing streamed half-shown.
      cancelFlush.current?.();
      cancelFlush.current = null;
      pendingDeltas.current = [];

      // A nested run's turns live in the same log under its own agentId.
      // They are its transcript, not the main conversation's.
      messagesRef.current = snapshot.messages;
      const mainMessages = snapshot.messages.filter((m) => (m.agentId ?? null) === null);
      // A durable result settles its call, as done or as failed: a denied
      // approval or a stop never streams a result, so this is where a
      // reload learns how those calls ended.
      const outcomes = toolCallOutcomes(snapshot.messages);
      const results = toolCallResults(snapshot.messages);
      setEntries(mainMessages.flatMap((m) => messageToEntries(m, cfg.format, outcomes, results)));

      // Rebuild each child's card from what it actually wrote, so a reload
      // does not lose a subagent's output.
      const durableParts = snapshot.messages.flatMap((m) =>
        Array.isArray(m.content) ? (m.content as any[]) : [],
      );
      seenToolCalls.current = new Set(
        durableParts
          .filter((part) => part?.type === 'tool-call')
          .map((part) => part.toolCallId)
          .filter((id: unknown): id is string => typeof id === 'string'),
      );
      seenToolResults.current = new Set(outcomes.keys());

      // Name, depth and final state come from the durable run rows; the
      // SUBAGENT_* events only replay while a run is unfinished, so on a
      // completed thread they are all a client has.
      const byAgent = new Map<string, SubagentView>(
        // Nested runs only: depth 0 is this thread's own dispatched run,
        // which the transcript already represents.
        (snapshot.runs ?? [])
          .filter((r) => r.depth > 0)
          .map((r) => [
            r.id,
            // A nested run is never queued: it runs inside its parent's
            // segment. The type allows QUEUED for the dispatched run only.
            {
              agentId: r.id,
              name: r.agent,
              depth: r.depth,
              status: r.state === 'QUEUED' ? 'RUNNING' : r.state,
              text: '',
            },
          ]),
      );
      for (const m of snapshot.messages) {
        const id = m.agentId ?? null;
        if (id === null) continue;
        const view = byAgent.get(id) ?? {
          agentId: id,
          name: id.slice(0, 8),
          depth: 1,
          status: 'RUNNING' as const,
          text: '',
        };
        if (m.role === 'assistant') {
          const text = messageToEntry(m, cfg.format)?.text ?? '';
          if (text) view.text = view.text ? `${view.text}\n${text}` : text;
        }
        byAgent.set(id, view);
      }
      // Trailing break so live deltas from a resumed child start on their
      // own line instead of running into what it already wrote.
      for (const view of byAgent.values()) if (view.text) view.text += '\n';
      setSubagents([...byAgent.values()]);
      setPendingInputs([]);
      setApprovalModeState(isApprovalMode(snapshot.approvalMode) ? snapshot.approvalMode : null);
      pendingMode.current = null;
      // The queue and the jobs are rebuilt from the record entries below:
      // the active run's, and those of jobs whose result is not taken yet. A message this client is still sending is kept: the server
      // has not answered for it yet. Returned messages stay until the app
      // dismisses them.
      updateQueued((prev) => prev.filter((m) => m.status === 'sending'));
      setBackgroundJobs([]);
      void loadUsage(forThread);
      void loadSessions();
      // The latest run's clocks. An end this client already saw on the
      // wire stands over a snapshot that does not carry it yet.
      const run = latestRun(snapshot.runs);
      if (run && !run.endedAt) {
        const ended = runEndings.current.get(run.id);
        if (ended) run.endedAt = ended;
      }
      setCurrentRun(run);
      setAgentState(snapshot.thread.state);
      setActivity(stateActivity(snapshot.thread.state, cfg.labels));

      // The active run's record entries are at or below the snapshot's
      // cursor, so the cursor starts before them; after, it is the
      // snapshot's.
      lastSeqRef.current = -1;
      // A park is settled once its answer, its expiry or its detach is in
      // the record, or a saved tool result has its id. The record and the
      // run stream both replay every park of the run, the settled ones too,
      // so those must not come back as waiting. (The server's own list of
      // open parks goes by the tool result and the expiry alone: it keeps an
      // answered park until the run takes the answer.)
      const settled = new Set(outcomes.keys());
      for (const event of snapshot.activeEvents) {
        const id = (event.payload as { toolCallId?: unknown } | null)?.toolCallId;
        if (SETTLES_PARK.has(event.type) && typeof id === 'string') settled.add(id);
      }
      settledParks.current = settled;
      try {
        for (const event of snapshot.activeEvents) applyEvent(event);
        // The run stream's items the messages do not have yet, then the
        // stream's own offset: a live read picks up after it.
        streamRef.current = { seen: new Set() };
        if (snapshot.stream) {
          for (const item of snapshot.stream.items) applyStreamItem(snapshot.stream.streamId, item);
          streamRef.current.streamId = snapshot.stream.streamId;
          if (snapshot.stream.offset) streamRef.current.offset = snapshot.stream.offset;
        }
      } finally {
        settledParks.current = null;
      }
      flushDeltas();
      // A stream that already ended says nothing about now: its replayed
      // text must not leave the thread "Responding".
      if (snapshot.stream?.end) setActivity(stateActivity(snapshot.thread.state, cfg.labels));
      // Every park was answered, but the run has not taken the answer yet:
      // what a live tab shows right after the answer, not a wait with no card.
      if (snapshot.thread.state === 'WAITING_FOR_INPUT') {
        const parks = [
          ...snapshot.activeEvents.filter((e) => e.type === 'INPUT_REQUIRED').map((e) => e.payload?.toolCallId),
          ...(snapshot.stream?.items ?? []).filter((i) => i.type === 'INPUT_REQUIRED').map((i) => (i as { toolCallId?: unknown }).toolCallId),
        ].filter((id): id is string => typeof id === 'string');
        const answer = [...snapshot.activeEvents].reverse().find((e) => e.type === 'HITL_RESPONSE');
        if (parks.length > 0 && parks.every((id) => settled.has(id)) && answer) {
          const approved = (answer.payload as { approved?: unknown } | null)?.approved !== false;
          setActivity({ phase: 'thinking', label: approved ? cfg.labels.approvalSent : cfg.labels.requestDenied });
        }
      }
      lastSeqRef.current = Math.max(lastSeqRef.current, snapshot.lastEventSeq);
    },
    [applyEvent, applyStreamItem, flushDeltas, loadSessions, loadUsage, setActivity, updateQueued],
  );

  /** Where the hook is, as the server reads it. */
  const cursor = useCallback(
    () => formatCursor({ seq: lastSeqRef.current, streamId: streamRef.current.streamId, offset: streamRef.current.offset }),
    [],
  );

  /** One frame off the wire: a thread event, a run stream item, or a
   *  SNAPSHOT that lays the messages it carries over the ones on screen.
   *  A plain event is what a server older than run streams sends. */
  const applyFrame = useCallback(
    (frame: FollowFrame | StreamEvent, forThread: string) => {
      if (!('kind' in frame)) {
        applyEvent(frame);
        return;
      }
      switch (frame.kind) {
        case 'thread':
          if (!PLATFORM_TYPES.has(frame.event.type) && (frame.event.seq === 0 || frame.event.seq > lastSeqRef.current)) {
            cfgRef.current.onCustom?.(frame.event.type, frame.event.payload);
          }
          applyEvent(frame.event);
          return;
        case 'stream':
          applyStreamItem(frame.streamId, frame.item);
          return;
        case 'snapshot': {
          const known = new Set(messagesRef.current.map((m) => m.id));
          const messages = [...messagesRef.current, ...frame.snapshot.messages.filter((m) => !known.has(m.id))];
          hydrate({ ...frame.snapshot, messages }, forThread);
          return;
        }
      }
    },
    [applyEvent, applyStreamItem, hydrate],
  );

  useEffect(() => {
    if (!threadId) return;
    const cfg = cfgRef.current;
    cfg.persistence?.save(threadId);

    // Another thread's messages, cards and run must not stay on screen while
    // this one loads. A thread this client just created keeps what it shows:
    // that is its own optimistic turn.
    if (shownThread.current !== undefined && shownThread.current !== threadId) clearThreadState();
    shownThread.current = threadId;

    let cancelled = false;
    let stream: { close(): void } | undefined;
    let retry: ReturnType<typeof setTimeout> | undefined;
    // A slow answer for a thread the user already left must not land.
    const abort = new AbortController();
    setHistoryLoading(true);
    setConnection('connecting');
    setActivity({ phase: 'loading', label: cfg.labels.loading });

    void (async () => {
      try {
        const res = await request(routeUrl(cfg.routes.history, { threadId }, cfg.baseUrl), {
          signal: abort.signal,
        });
        if (cancelled) return;
        if (res.status === 404) {
          cfg.persistence?.clear();
          clearThreadState();
          shownThread.current = undefined;
          setThreadId(undefined);
          setAgentState('IDLE');
          setActivity(stateActivity('IDLE', cfg.labels));
          return;
        }
        if (!res.ok) throw new Error(`History request failed (${res.status})`);
        const snapshot = (await res.json()) as ThreadSnapshot;
        if (cancelled) return;

        hydrate(snapshot, threadId);

        stream = cfg.openStream(
          routeUrl(
            cfg.routes.stream,
            {
              threadId,
              since: lastSeqRef.current,
              cursor: cursor(),
              lastMessageId: messagesRef.current.at(-1)?.id,
            },
            cfg.baseUrl,
          ),
          {
            onMessage: (raw) => {
              let frame: FollowFrame | StreamEvent;
              try {
                frame = JSON.parse(raw) as FollowFrame | StreamEvent;
              } catch {
                return; // a frame that is not an event: nothing to show
              }
              applyFrame(frame, threadId);
            },
            onError: () => {
              // The transport retries on its own; keep the last meaningful
              // activity rather than showing a passing network blip.
              if (!cancelled) setConnection('reconnecting');
            },
            onOpen: () => {
              if (cancelled) return;
              reconnectTries.current = 0;
              setConnection('open');
            },
            onClose: () => {
              // The transport gave up for good (a 401, a 404): read the
              // thread again and open a new stream from where it stands,
              // waiting longer each time it happens in a row.
              if (cancelled) return;
              setConnection('closed');
              const wait = Math.min(RECONNECT_BASE_MS * 2 ** reconnectTries.current, RECONNECT_MAX_MS);
              reconnectTries.current += 1;
              retry = setTimeout(() => setReloadKey((k) => k + 1), wait);
            },
            getCursor: cursor,
          },
        );
        setConnection('open');
      } catch (err) {
        if (cancelled) return;
        setAgentState('FAILED');
        setActivity({
          phase: 'failed',
          label: cfgRef.current.labels.loadFailed,
          detail: err instanceof Error ? err.message : String(err),
        });
      } finally {
        if (!cancelled) setHistoryLoading(false);
      }
    })();

    return () => {
      cancelled = true;
      abort.abort();
      if (retry) clearTimeout(retry);
      stream?.close();
      flushDeltas();
    };
  }, [applyFrame, clearThreadState, cursor, flushDeltas, hydrate, request, setActivity, threadId, reloadKey]);

  const steer = useCallback(
    async (text: string, options: SteerOptions = {}): Promise<SteerResult> => {
      const cfg = cfgRef.current;
      const { interrupt, attachments, ...rest } = options;
      const target = threadRef.current;
      if (!target) {
        setError(cfg.labels.steerNoThread);
        return { accepted: false, error: cfg.labels.steerNoThread, reason: 'no_active_run' };
      }
      const mode: SteerMode = interrupt ? 'interrupt' : 'queue';
      // The sender sees its message in the queue at once. The server's
      // MESSAGE_QUEUED, or its answer, swaps in the real id.
      const clientMessageId = newClientMessageId();
      const optimisticId = `optimistic:queued:${clientMessageId}`;
      updateQueued((prev) => [
        ...prev,
        { messageId: optimisticId, clientMessageId, mode, text, parts: sentParts(text, attachments), status: 'sending' },
      ]);
      try {
        const response = await postJson(cfg.baseUrl + cfg.routes.steer, {
          threadId: target,
          prompt: text,
          mode,
          clientMessageId,
          ...(attachments ? { attachments } : {}),
          ...rest,
        });
        const data = (await response.json().catch(() => null)) as Record<string, unknown> | null;
        if (!response.ok || !data?.accepted) {
          throw new RunRefused(refusal(response, data, `${cfg.labels.steerFailed} (${response.status})`));
        }
        const accepted = data as unknown as SteerResult;
        if (threadRef.current === target) {
          setError(null);
          // Only a copy still waiting for this answer is touched: the
          // stream may already have named it, or the run taken it.
          updateQueued((prev) =>
            prev.map((m) =>
              m.messageId === optimisticId
                ? {
                    ...m,
                    messageId: accepted.messageId ?? m.messageId,
                    ...(accepted.runId ? { runId: accepted.runId } : {}),
                    mode: accepted.mode ?? m.mode,
                    status: 'queued',
                  }
                : m,
            ),
          );
        }
        return accepted;
      } catch (err) {
        const why = err instanceof Error ? err.message : String(err);
        if (threadRef.current === target) {
          updateQueued((prev) => prev.filter((m) => m.messageId !== optimisticId));
          setError(why);
        }
        const refused = err instanceof RunRefused ? err.result : {};
        return { ...refused, accepted: false, threadId: target, error: why };
      }
    },
    [postJson, updateQueued],
  );

  const cancelQueued = useCallback(
    async (messageId: string) => {
      const target = threadRef.current;
      if (!target) return false;
      const cfg = cfgRef.current;
      try {
        // A message the server has not confirmed has no id it knows.
        if (messageId.startsWith('optimistic:')) throw new Error(cfg.labels.cancelQueuedFailed);
        const response = await postJson(cfg.baseUrl + cfg.routes.cancelSteer, { threadId: target, messageId });
        await checkControlResponse(response, 'accepted', cfg.labels.cancelQueuedFailed);
        if (threadRef.current === target) updateQueued((prev) => prev.filter((m) => m.messageId !== messageId));
        return true;
      } catch (err) {
        if (threadRef.current === target) setActivity({
          phase: 'failed', label: cfg.labels.cancelQueuedFailed,
          detail: err instanceof Error ? err.message : String(err),
        });
        return false;
      }
    },
    [postJson, setActivity, updateQueued],
  );

  const dismissReturned = useCallback((messageId?: string) => {
    setReturnedMessages((prev) => (messageId === undefined ? [] : prev.filter((m) => m.messageId !== messageId)));
  }, []);

  const run = useCallback(
    async (prompt: string, options: RunOptions = {}): Promise<RunResult> => {
      const cfg = cfgRef.current;
      const { model = cfg.defaultModel, editMessageId, attachments, ...rest } = options;
      const shown = shownRef.current;
      let busy = ACTIVE.includes(shown.agentState);

      // Opted in: a send while a run is going goes to that run. An edit
      // cannot: it would rewrite turns the run is reading.
      if (busy && cfg.whenBusy !== 'refuse' && !editMessageId && threadRef.current) {
        const steered = await steer(prompt, { ...rest, interrupt: cfg.whenBusy === 'interrupt', attachments });
        if (steered.accepted) {
          return {
            accepted: true,
            threadId: steered.threadId ?? threadRef.current,
            ...(steered.runId ? { runId: steered.runId } : {}),
            steered: true,
            ...(steered.messageId ? { messageId: steered.messageId } : {}),
          };
        }
        // The run ended while the message was on its way: start a new one.
        if (steered.reason !== 'no_active_run') {
          const { accepted: _accepted, mode: _mode, messageId: _messageId, ...why } = steered;
          return { ...why, accepted: false, threadId: threadRef.current };
        }
        busy = false;
      }

      // One run at a time: a send while one is going would wipe its approval
      // cards, and two fast sends on a new thread would make two threads.
      if (sending.current || busy) {
        setError(cfg.labels.runBusy);
        return { accepted: false, threadId: threadRef.current, error: cfg.labels.runBusy };
      }
      // A turn the server has not confirmed has no id it knows.
      if (editMessageId?.startsWith('optimistic:')) {
        setError(cfg.labels.editUnconfirmed);
        return { accepted: false, threadId: threadRef.current, error: cfg.labels.editUnconfirmed };
      }
      sending.current = true;

      // Named here, echoed back on the turn's MESSAGE_APPENDED, so the real
      // message replaces exactly this optimistic one.
      const clientMessageId = newClientMessageId();
      setEntries((prev) => {
        // An edit replaces that turn and everything it led to, mirroring what
        // the server is about to do to the durable history.
        const at = editMessageId ? prev.findIndex((e) => e.id === editMessageId) : -1;
        const kept = at === -1 ? prev : prev.slice(0, at);
        const parts = sentParts(prompt, attachments);
        return [
          ...kept,
          { id: `optimistic:user:${clientMessageId}`, kind: 'text', role: 'user', text: prompt, parts },
        ];
      });
      setSubagents([]);
      setPendingInputs([]);
      // A new run is starting: the last one's clocks are no longer the
      // thread's. The server accepts it as QUEUED; the stream's RUNNING names
      // the run and its start once a worker has it.
      setCurrentRun(null);
      setAgentState('QUEUED');
      setActivity({ phase: 'queued', label: cfg.labels.queued });

      try {
        const response = await postJson(cfg.baseUrl + cfg.routes.run, {
          threadId: threadRef.current,
          prompt,
          // Left out when unset: the server then uses the agent's own model.
          ...(model !== undefined ? { model } : {}),
          editMessageId,
          attachments,
          clientMessageId,
          // A mode picked on a new chat goes with its first message.
          ...(!threadRef.current && pendingMode.current ? { approvalMode: pendingMode.current } : {}),
          ...rest,
        });
        // The status first: an error page is not JSON, and its parse error
        // would hide what actually went wrong.
        const data = (await response.json().catch(() => null)) as Record<string, unknown> | null;
        if (!response.ok || !data?.accepted) {
          throw new RunRefused(refusal(response, data, `Run request failed (${response.status})`));
        }
        setError(null);
        const accepted = data as unknown as RunResult;
        if (accepted.threadId) setThreadId(accepted.threadId);
        // The stream usually names the run first; a late answer must not
        // wipe the start it already carried.
        if (accepted.runId) setCurrentRun((prev) => (prev?.id === accepted.runId ? prev : { id: accepted.runId! }));
        void loadThreads(); // the sidebar reflects a new thread immediately
        return accepted;
      } catch (err) {
        // Nothing was sent: the conversation goes back to exactly what it
        // was, and the reason is shown apart from the thread's own state.
        const why = err instanceof Error ? err.message : String(err);
        setEntries(shown.entries);
        setSubagents(shown.subagents);
        setPendingInputs(shown.pendingInputs);
        setCurrentRun(shown.currentRun);
        setAgentState(shown.agentState);
        setActivity(shown.activity);
        setError(why);
        const refused = err instanceof RunRefused ? err.result : {};
        return { ...refused, accepted: false, threadId: threadRef.current, error: why };
      } finally {
        sending.current = false;
      }
    },
    [loadThreads, postJson, setActivity, steer],
  );

  const stop = useCallback(async () => {
    const requestedThread = threadRef.current;
    if (!requestedThread) return false;
    const cfg = cfgRef.current;
    try {
      const response = await postJson(cfg.baseUrl + cfg.routes.stop, { threadId: requestedThread });
      await checkControlResponse(response, 'accepted', cfg.labels.stopFailed);
      return true;
    } catch (err) {
      if (threadRef.current === requestedThread) setActivity({
        phase: 'failed', label: cfg.labels.stopFailed,
        detail: err instanceof Error ? err.message : String(err),
      });
      return false;
    }
  }, [postJson, setActivity]);

  const respondToInput = useCallback(
    async (toolCallId: string, approved: boolean, payload?: unknown) => {
      const requestedThread = threadRef.current;
      if (!requestedThread) return false;
      const cfg = cfgRef.current;
      try {
        const response = await postJson(cfg.baseUrl + cfg.routes.respond, {
          threadId: requestedThread, toolCallId, approved, payload,
        });
        await checkControlResponse(response, 'delivered', cfg.labels.responseFailed);
        if (threadRef.current === requestedThread) {
          setPendingInputs((prev) => prev.filter((r) => r.toolCallId !== toolCallId));
          // A stream event may already have resumed or finished the run.
          // A delayed HTTP acknowledgement must not replace that activity.
          setActivity((current) => current.phase === 'waiting-input' ||
            (current.phase === 'failed' && current.label === cfg.labels.responseFailed)
            ? { phase: 'thinking', label: approved ? cfg.labels.approvalSent : cfg.labels.requestDenied }
            : current);
        }
        return true;
      } catch (err) {
        if (threadRef.current === requestedThread) setActivity({
          phase: 'failed', label: cfg.labels.responseFailed,
          detail: err instanceof Error ? err.message : String(err),
        });
        return false;
      }
    },
    [postJson, setActivity],
  );

  /** One control call on a session's own thread. */
  const sessionAction = useCallback(
    async (url: string, body: Record<string, unknown>, field: 'accepted' | 'delivered') => {
      const cfg = cfgRef.current;
      try {
        const response = await postJson(cfg.baseUrl + url, body);
        await checkControlResponse(response, field, cfg.labels.sessionActionFailed);
        void loadSessions();
        return true;
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
        return false;
      }
    },
    [postJson, loadSessions],
  );

  const stopSession = useCallback(
    (sessionThreadId: string) => sessionAction(cfgRef.current.routes.stop, { threadId: sessionThreadId }, 'accepted'),
    [sessionAction],
  );
  const answerSession = useCallback(
    (sessionThreadId: string, toolCallId: string, approved: boolean, payload?: unknown) =>
      sessionAction(cfgRef.current.routes.respond, { threadId: sessionThreadId, toolCallId, approved, payload }, 'delivered'),
    [sessionAction],
  );
  const messageSession = useCallback(
    async (sessionThreadId: string, text: string, options: { interrupt?: boolean } = {}) => {
      const cfg = cfgRef.current;
      const clientMessageId = newClientMessageId();
      const steerIt = { url: cfg.routes.steer, body: { threadId: sessionThreadId, prompt: text, mode: options.interrupt ? 'interrupt' : 'queue', clientMessageId } };
      // An ended session is carried on by a new run on its thread.
      const runIt = { url: cfg.routes.run, body: { threadId: sessionThreadId, prompt: text, clientMessageId } };
      const s = sessionsRef.current.find((x) => x.threadId === sessionThreadId);
      const ended = !!s && s.state !== 'running' && s.state !== 'waiting';
      const [first, second] = ended ? [runIt, steerIt] : [steerIt, runIt];
      try {
        let response = await postJson(cfg.baseUrl + first.url, first.body);
        const data = (await response.clone().json().catch(() => null)) as { reason?: string } | null;
        // The list can be a moment behind: a session that just ended has no
        // run to steer, and one that just started cannot take a new run.
        // Then the other way is tried once.
        if (data?.reason === (ended ? 'active_run' : 'no_active_run')) {
          response = await postJson(cfg.baseUrl + second.url, second.body);
        }
        await checkControlResponse(response, 'accepted', cfg.labels.sessionActionFailed);
        void loadSessions();
        return true;
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
        return false;
      }
    },
    [postJson, loadSessions],
  );

  const setApprovalMode = useCallback(
    async (mode: ApprovalMode) => {
      const cfg = cfgRef.current;
      const thread = threadRef.current;
      if (!thread) {
        pendingMode.current = mode;
        setApprovalModeState(mode);
        return true;
      }
      const before = approvalModeRef.current;
      setApprovalModeState(mode);
      approvalModeRef.current = mode;
      try {
        const response = await postJson(cfg.baseUrl + cfg.routes.approvalMode, { threadId: thread, mode });
        await checkControlResponse(response, 'accepted', cfg.labels.approvalModeFailed);
        return true;
      } catch (err) {
        if (threadRef.current === thread) {
          // A newer pick, or the mode another tab set, stays.
          if (approvalModeRef.current === mode) {
            setApprovalModeState(before);
            approvalModeRef.current = before;
          }
          setError(err instanceof Error ? err.message : cfg.labels.approvalModeFailed);
        }
        return false;
      }
    },
    [postJson],
  );

  return {
    threadId,
    entries,
    agentState,
    activity,
    historyLoading,
    pendingInputs,
    subagents,
    threads,
    threadsLoading,
    usage,
    currentRun,
    connection,
    error,
    queuedMessages,
    returnedMessages,
    backgroundJobs,
    sessions,
    approvalMode,
    loadThreads,
    loadUsage,
    loadSessions,
    stopSession,
    answerSession,
    messageSession,
    newThread,
    selectThread,
    deleteThread,
    run,
    steer,
    cancelQueued,
    dismissReturned,
    stop,
    respondToInput,
    setApprovalMode,
  };
}

export { withQuery };

async function checkControlResponse(response: Response, field: 'accepted' | 'delivered', label: string): Promise<void> {
  const data = await response.json().catch(() => null);
  // Support custom routes returning { ok: true }, but an explicit refusal
  // always wins over that legacy envelope.
  if (!response.ok || !data || data[field] === false ||
      (data[field] !== true && data.ok !== true)) {
    throw new Error(errorText(data?.error) ?? data?.reason ?? `${label} (${response.status})`);
  }
}

/** A run the server would not start, with what it said about it. */
class RunRefused extends Error {
  constructor(readonly result: Omit<RunResult, 'accepted'> & { error: string }) {
    super(result.error);
  }
}

/** The error text a route sent: a string, or an object with a `message`
 *  (`{ error: { code, message } }`). */
function errorText(error: unknown): string | undefined {
  if (typeof error === 'string') return error;
  if (error && typeof error === 'object' && typeof (error as { message?: unknown }).message === 'string') {
    return (error as { message: string }).message;
  }
  return undefined;
}

/** What a refused run request said: the error, the reason (the body's
 *  `reason`, or the code of an `{ error: { code, message } }`), and how long
 *  to wait before sending again. */
function refusal(response: Response, data: Record<string, unknown> | null, fallback: string) {
  const code = data?.error && typeof data.error === 'object' ? (data.error as { code?: unknown }).code : undefined;
  const reason = typeof data?.reason === 'string' ? data.reason : typeof code === 'string' ? code : undefined;
  let retryAfterSeconds = typeof data?.retryAfterSeconds === 'number' ? data.retryAfterSeconds : undefined;
  if (retryAfterSeconds === undefined) {
    const header = Number(response.headers.get('Retry-After'));
    if (response.headers.has('Retry-After') && Number.isFinite(header) && header >= 0) retryAfterSeconds = header;
  }
  return {
    error: errorText(data?.error) ?? fallback,
    ...(reason ? { reason } : {}),
    ...(retryAfterSeconds !== undefined ? { retryAfterSeconds } : {}),
  };
}

/** The sessions route's answer, merged into what events already showed. The
 *  answer may have left before a live event arrived, so a session it does not
 *  know yet is kept, and an end an event already showed is not undone.
 *  `resumed` is the newest run a SESSION_RESUMED event named, per thread. */
export function mergeSessions(
  prev: SessionView[],
  listed: SessionView[],
  resumed: ReadonlyMap<string, string> = new Map(),
): SessionView[] {
  const ended = (s: SessionView) => s.state !== 'running' && s.state !== 'waiting';
  // Keyed by thread: a reopened session keeps its thread and gets a new run.
  const known = new Map(prev.map((s) => [s.threadId, s]));
  const out = listed.map((s) => {
    const seen = known.get(s.threadId);
    if (!seen) return s;
    if (seen.runId === s.runId) return ended(seen) && !ended(s) ? seen : s;
    // A different run. The server knows the latest run, so its answer wins,
    // unless a live event named this newer run after the answer left.
    return resumed.get(s.threadId) === seen.runId ? seen : s;
  });
  const listedIds = new Set(listed.map((s) => s.threadId));
  for (const s of prev) if (!listedIds.has(s.threadId)) out.push(s);
  return out;
}
