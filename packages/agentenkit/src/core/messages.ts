/** Prompt-side repair of the message history (§2.5).
 *
 *  History can carry an assistant tool call with no tool result: a run that
 *  was stopped while parked for approval persisted the call and never its
 *  result, or a worker died between the two. Strict providers (OpenAI,
 *  Anthropic) reject such a prompt outright, which would wedge the thread on
 *  every later run. The repair inserts a synthetic result saying so. It is
 *  prompt-side only; nothing is written back. */

interface PartLike {
  type?: string;
  toolCallId?: string;
  toolName?: string;
  [key: string]: unknown;
}

interface MessageLike {
  role: string;
  content: unknown;
  [key: string]: unknown;
}

const parts = (content: unknown): PartLike[] => (Array.isArray(content) ? (content as PartLike[]) : []);

/** Turn one stored message into the shape the SDK accepts as a prompt turn.
 *
 *  Everything the platform stores is already SDK-shaped except one thing: the
 *  compaction summary, which is persisted as a `{ type, text }` envelope so a
 *  client can tell it apart from something a person wrote (§2.6). Fed back
 *  verbatim, that object fails the SDK's prompt validation and takes the whole
 *  run with it — on the very run that compacted, and on every run after, since
 *  the summary is durable. Unwrapped to its text, it is an ordinary system
 *  turn again.
 *
 *  Prompt-side only; nothing is written back. */
export function promptMessage(m: { role: string; content: unknown }): { role: string; content: unknown } {
  const c = m.content;
  if (c && typeof c === 'object' && !Array.isArray(c)) {
    const envelope = c as { type?: unknown; text?: unknown };
    if (typeof envelope.type === 'string' && typeof envelope.text === 'string') {
      return { role: m.role, content: envelope.text };
    }
  }
  return { role: m.role, content: c };
}

const CONTEXT_SUMMARY = 'CONTEXT_SUMMARY';

/** The part type of a host note: text the host added to the conversation,
 *  not something a person typed. It is stored on a user row so the model
 *  reads it as a short user turn, and a client hides it by its type. The
 *  finish check (`beforeFinish`) writes one. */
export const HOST_NOTE_TYPE = 'host-note';

/** The `source` of a host note the finish check wrote. */
export const FINISH_CHECK_SOURCE = 'finish-check';

/** The `source` of the host note the loop writes after a reply that hit its
 *  output limit (cutoff.ts). */
export const OUTPUT_LIMIT_SOURCE = 'output-limit';

/** A host note as it is stored: one part on a user turn. */
export interface HostNotePart {
  type: 'host-note';
  /** What the model reads. */
  text: string;
  /** What wrote it, such as "finish-check". */
  source: string;
  /** The run it was written in. */
  runId?: string;
}

/** A host note's stored content: one host-note part. */
export function hostNoteContent(text: string, source: string, runId?: string): HostNotePart[] {
  return [{ type: 'host-note', text, source, ...(runId ? { runId } : {}) }];
}

/** Whether a stored message is a host note. */
export function isHostNote(m: { role: string; content: unknown }): boolean {
  return m.role === 'user' && Array.isArray(m.content)
    && (m.content[0] as { type?: unknown } | undefined)?.type === HOST_NOTE_TYPE;
}

/** Reads a stored message as a compaction summary: whether it is one, and the
 *  last message it covers (null on one written before the mark). */
export function summaryOf(m: { content: unknown }): { coversUpTo: string | null } | null {
  const c = m.content as { type?: unknown; coversUpTo?: unknown } | null;
  if (!c || typeof c !== 'object' || Array.isArray(c) || c.type !== CONTEXT_SUMMARY) return null;
  return { coversUpTo: typeof c.coversUpTo === 'string' ? c.coversUpTo : null };
}

/** The part of a stored history that goes to the model (§2.6): the latest
 *  compaction summary, then only the messages after the last one it covers.
 *  Everything before is in the summary already, and sending it again would
 *  undo the compaction. A summary written before the cover mark existed covers
 *  nothing known, so every summary is left out and the whole history goes; the
 *  next compaction writes a proper one. */
export function promptHistory<T extends { id: string; content: unknown }>(history: T[]): T[] {
  let latest = -1;
  let covers: string | null = null;
  history.forEach((m, i) => {
    const s = summaryOf(m);
    if (s) {
      latest = i;
      covers = s.coversUpTo;
    }
  });
  if (latest < 0) return history;
  const coveredAt = covers === null ? -1 : history.findIndex((m) => m.id === covers);
  const rest = history.slice(coveredAt + 1).filter((m) => !summaryOf(m));
  return coveredAt >= 0 ? [history[latest]!, ...rest] : rest;
}

/** `promptMessage` over a whole history.
 *
 *  A compaction summary goes as a system message when a user turn follows it.
 *  When the kept tail opens on an assistant turn instead (a cut in the middle
 *  of a run), the summary goes as a user turn: Anthropic and Google take
 *  system text out of the message list, and both refuse a list that opens on
 *  the model's own turn. */
export const promptMessages = (messages: Array<{ role: string; content: unknown }>) =>
  messages.map((m, i) => {
    if (!summaryOf(m)) return promptMessage(m);
    // A host note is not a user turn: the summary must not go as a system
    // message before one, or the kept request is lost.
    const next = messages[i + 1];
    const asUser = next?.role !== 'user' || isHostNote(next);
    // The kept user turn is the latest request only while no newer one
    // follows; after that it is history, and the summary has it.
    const keep = asUser && !messages.slice(i + 1).some((n) => n.role === 'user' && !isHostNote(n));
    return summaryMessage(m, asUser, keep);
  });

/** Renders a stored summary: a system message, or a user turn marked so the
 *  model reads it as a record of the past, not a new request. `keep` adds the
 *  user turn the summary keeps word for word, every part of it, after the
 *  summary text. */
function summaryMessage(
  m: { role: string; content: unknown },
  asUser: boolean,
  keep: boolean,
): { role: string; content: unknown } {
  const text = String(promptMessage(m).content);
  if (!asUser) return { role: 'system', content: text };
  const turn = keep ? summaryUserTurn(m) : undefined;
  const kept: any[] = turn === undefined
    ? []
    : typeof turn === 'string'
      ? [{ type: 'text', text: turn }]
      : Array.isArray(turn) ? turn : [];
  return {
    role: 'user',
    content: [
      { type: 'text', text: SUMMARY_TURN_PREFIX + text },
      ...(kept.length > 0 ? [{ type: 'text', text: USER_TURN_HEADING }, ...kept] : []),
    ],
  };
}

/** The user turn a summary keeps word for word, as it was stored; undefined
 *  when it is not a summary or keeps none. */
export function summaryUserTurn(m: { content: unknown }): unknown {
  if (!summaryOf(m)) return undefined;
  const turn = (m.content as { userTurn?: unknown }).userTurn;
  return turn === null ? undefined : turn;
}

/** Opens a summary sent as a user turn, so the model reads it as a record of
 *  the past, not a new request; and introduces the user turn it keeps word for
 *  word. The Go package uses the same words. */
const SUMMARY_TURN_PREFIX = 'Summary of the conversation so far (earlier turns were compacted into it):\n\n';
const USER_TURN_HEADING = "\n\nThe user's latest request, word for word:\n\n";

/** A user turn: plain text alone, or text plus the images attached to it
 *  (§5.1), in the shape the model reads natively. */
export function userContent(text: string, attachments?: Array<{ url: string; mediaType?: string }>): unknown {
  const images = (attachments ?? []).filter((a) => a.url);
  if (images.length === 0) return text;
  return [
    ...(text ? [{ type: 'text', text }] : []),
    ...images.map((a) => ({ type: 'image', image: a.url, ...(a.mediaType ? { mimeType: a.mediaType } : {}) })),
  ];
}

/** A session's report or status update as it is stored: a part on a user
 *  turn, because the model only reads user, assistant and tool turns. The
 *  user did not type it: a UI shows it as a notice from the session. */
export interface SessionReportPart {
  type: 'session-report';
  /** The session's name. */
  session: string;
  /** How its run ended (completed, failed, cancelled) for a report, or the
   *  status it sent (done, working, question, ...) for an update. */
  status: string;
  /** What the model reads: the whole report, as text. */
  text: string;
}

/** Set on a run's input (never by an app) so its prompt is stored as a
 *  session report instead of as text the user typed. */
export const SESSION_REPORT = Symbol.for('agentenkit.sessionReport');

/** A run or steer input's stored content: a session report part when the
 *  input carries one, else the user's text and images. */
export function inputContent(input: { prompt: string; attachments?: Array<{ url: string; mediaType?: string }> }): unknown {
  const report = (input as { [SESSION_REPORT]?: SessionReportPart })[SESSION_REPORT];
  return report ? [report] : userContent(input.prompt, input.attachments);
}

/** A detached park's result as it is stored: a part on a user turn, so the
 *  run can carry on while the job works and hear back from it later. */
export interface ParkResultPart {
  type: 'park-result';
  toolCallId: string;
  toolName: string;
  /** "finished", "denied" or "timed_out". */
  status: string;
  result: unknown;
}

const PARK_RESULT_WORDS: Record<string, string> = {
  finished: 'finished',
  denied: 'was denied',
  timed_out: 'timed out',
};

/** A park result's status as the runtime reads it: "finished", "denied",
 *  and anything else (unknown or unset) is "timed_out". */
export function parkStatus(status: unknown): 'finished' | 'denied' | 'timed_out' {
  return status === 'finished' || status === 'denied' ? status : 'timed_out';
}

/** What the model reads for a park-result part: one line of text. The Go
 *  runtime writes exactly the same text. */
export function parkResultText(p: { toolCallId?: unknown; toolName?: unknown; status?: unknown; result?: unknown }): string {
  const words = PARK_RESULT_WORDS[parkStatus(p.status)];
  return `[Background job ${String(p.toolCallId ?? '')} (${String(p.toolName ?? '')}) ${words}] ${toolOutputString(p.result)}`;
}

/** A tool result as one string: a string as it is, anything else as compact
 *  JSON. */
function toolOutputString(result: unknown): string {
  if (result === undefined) return '';
  if (typeof result === 'string') return result;
  return JSON.stringify(result);
}

export const DANGLING_CALL_RESULT = {
  cancelled: true,
  reason: 'no result was recorded for this call',
};

/** Close every assistant tool call that has no tool result before the next
 *  turn, and drop every tool result whose call is not in the history before
 *  it (an orphan: its call was cut away, or the result was written first).
 *  Strict providers reject both. Idempotent. */
export function repairDanglingToolCalls<T extends MessageLike>(input: T[]): T[] {
  const messages = dropOrphanResults(input);
  const out: T[] = [];
  for (let i = 0; i < messages.length; i += 1) {
    const m = messages[i]!;
    out.push(m);
    if (m.role !== 'assistant') continue;
    const calls = parts(m.content).filter((p) => p.type === 'tool-call' && p.toolCallId);
    if (calls.length === 0) continue;

    const answered = new Set<string>();
    let j = i + 1;
    for (; j < messages.length && messages[j]!.role === 'tool'; j += 1) {
      for (const p of parts(messages[j]!.content)) {
        if (p.type === 'tool-result' && p.toolCallId) answered.add(p.toolCallId);
      }
    }
    const missing = calls
      .filter((c) => !answered.has(c.toolCallId!))
      .map((c) => ({
        type: 'tool-result',
        toolCallId: c.toolCallId,
        toolName: c.toolName,
        result: DANGLING_CALL_RESULT,
      }));
    if (missing.length === 0) continue;

    // Keep the results together, right after the call, before any later turn.
    out.push(...messages.slice(i + 1, j));
    out.push({ role: 'tool', content: missing } as T);
    i = j - 1;
  }
  return out;
}

/** Tool results whose call has not appeared yet are dropped; a tool message
 *  left with no parts goes with them. */
function dropOrphanResults<T extends MessageLike>(messages: T[]): T[] {
  const called = new Set<string>();
  const out: T[] = [];
  for (const m of messages) {
    if (m.role === 'assistant') {
      for (const p of parts(m.content)) {
        if (p.type === 'tool-call' && p.toolCallId) called.add(p.toolCallId);
      }
    }
    if (m.role !== 'tool' || !Array.isArray(m.content)) {
      out.push(m);
      continue;
    }
    const all = parts(m.content);
    const kept = all.filter((p) => p.type !== 'tool-result' || !p.toolCallId || called.has(p.toolCallId));
    if (kept.length === all.length) out.push(m);
    else if (kept.length > 0) out.push({ ...m, content: kept } as T);
  }
  return out;
}
