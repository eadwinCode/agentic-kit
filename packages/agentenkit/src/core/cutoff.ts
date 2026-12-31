import type { RuntimePorts } from '../ports/runtime.js';
import { HOST_NOTE_TYPE, OUTPUT_LIMIT_SOURCE } from './messages.js';

// A model stops in the middle of its reply when it reaches its output limit
// (finish reason 'length'). If it was writing a tool call, that call is only
// half there: it does not run, and the model has to hear that it did not. The
// loop then lets the model go on in smaller parts, MAX_OUTPUT_RETRIES times in
// a run. A run still cut off after that ends with stop reason 'output_limit'.

/** How many times one run goes on after a cut-off reply. */
export const MAX_OUTPUT_RETRIES = 2;

/** What the model reads after a cut-off reply. */
export const OUTPUT_LIMIT_NOTE =
  'Your last reply reached the output limit and was cut off; a tool call you were still writing did not run. ' +
  'Go on from where it stopped, in smaller parts: write a long file in several tool calls, not in one.';

/** The result of a tool call the reply was cut off in. */
const CALL_CUT_OFF =
  'error: this call did not run: the reply reached its output limit before the call was complete';

type Part = { type?: string; toolCallId?: string; toolName?: string; result?: unknown; providerExecuted?: boolean };

/** A result written for a call that did not run. */
export interface CutResult {
  type: 'tool-result';
  toolCallId: string;
  toolName: string;
  result: string;
}

/** The messages of a step that hit its output limit, and the results added to
 *  them. The SDK runs no tool of such a reply: each call gets a result that
 *  says it did not run. A turn that holds only a thought is dropped: there is
 *  nothing in it to go on from, and a provider may refuse a turn that ends on
 *  one. */
export function cutStep(
  messages: Array<{ role: string; content: unknown }>,
  toolCalls: ReadonlyArray<{ toolCallId: string; invalid?: boolean }>,
): { messages: Array<{ role: string; content: unknown }>; added: CutResult[] } {
  const partsOf = (m: { content: unknown }) => (Array.isArray(m.content) ? (m.content as Part[]) : []);
  const broken = new Set(toolCalls.filter((c) => c.invalid).map((c) => c.toolCallId));
  const all = messages.flatMap(partsOf);
  const answered = new Set(all.filter((p) => p.type === 'tool-result').map((p) => p.toolCallId));
  const added = all
    .filter((p) => p.type === 'tool-call' && !p.providerExecuted && !answered.has(p.toolCallId))
    .map((p): CutResult => ({ type: 'tool-result', toolCallId: p.toolCallId!, toolName: p.toolName!, result: CALL_CUT_OFF }));
  const out = messages
    .filter((m) => !Array.isArray(m.content) || partsOf(m).some((p) => p.type !== 'reasoning' && p.type !== 'redacted-reasoning'))
    .map((m) => (Array.isArray(m.content)
      ? { ...m, content: partsOf(m).map((p) => (p.type === 'tool-result' && broken.has(p.toolCallId!) ? { ...p, result: CALL_CUT_OFF } : p)) }
      : m));
  const last = out.at(-1);
  if (added.length > 0 && last?.role === 'tool') out[out.length - 1] = { ...last, content: [...partsOf(last), ...added] };
  else if (added.length > 0) out.push({ role: 'tool', content: added });
  return { messages: out, added };
}

/** Counts the host notes from one source already added in a run, in its
 *  earlier segments (a park, a retry). A run with no id has none. */
export async function countHostNotes(
  deps: RuntimePorts, threadId: string, agentId: string | null, runId: string | undefined, source: string,
): Promise<number> {
  if (!runId) return 0;
  const messages = await deps.storage.messages.list(threadId, { agentId });
  let n = 0;
  for (const m of messages) {
    if (m.role !== 'user' || !Array.isArray(m.content)) continue;
    for (const p of m.content as Array<{ type?: unknown; source?: unknown; runId?: unknown }>) {
      if (p?.type === HOST_NOTE_TYPE && p.source === source && p.runId === runId) n += 1;
    }
  }
  return n;
}

/** The answer so far of a run that is taken up again after a cut-off reply (a
 *  retry): the text of the replies that end on a note. The history is read
 *  only when the prompt ends on one. */
export async function cutTextSoFar(
  deps: RuntimePorts, threadId: string,
  input: { agentId: string | null; runId?: string; messages: ReadonlyArray<{ role: string; content: unknown }> },
): Promise<string> {
  if (!input.runId) return '';
  type NotePart = { type?: string; text?: string; source?: string; runId?: string };
  const isNote = (m: { role: string; content: unknown }) => m.role === 'user' && Array.isArray(m.content)
    && (m.content as NotePart[]).some((p) => p?.type === HOST_NOTE_TYPE && p.source === OUTPUT_LIMIT_SOURCE && p.runId === input.runId);
  let i = input.messages.length - 1;
  while (i >= 0 && input.messages[i]!.role === 'user' && !isNote(input.messages[i]!)) i -= 1;
  if (i < 0 || !isNote(input.messages[i]!)) return '';
  let rows;
  try {
    rows = await deps.storage.messages.list(threadId, { agentId: input.agentId });
  } catch (err) {
    (deps.log ?? console).error('the first part of a cut-off answer is lost: could not read the history', { run: input.runId, err });
    return '';
  }
  let text = '';
  let noted = false;
  for (const row of [...rows].reverse()) {
    if (isNote(row)) noted = true;
    else if (row.role === 'user' && !noted) continue; // sent by the user after the note
    else if (row.role === 'assistant' && noted) {
      const part = Array.isArray(row.content)
        ? (row.content as NotePart[]).map((p) => (p?.type === 'text' ? p.text ?? '' : '')).join('')
        : String(row.content ?? '');
      text = part + text;
      noted = false;
    } else break;
  }
  return text;
}
