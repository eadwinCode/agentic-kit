import { generateText } from 'ai';
import type { RuntimePorts } from '../ports/runtime.js';
import type { ContextUsage, MessageDTO, NewUsage } from './types.js';
import { publish } from './publish.js';
import { fillTokens, providerMeta, recordCall, type RunLedger } from './usage.js';
import { wireId } from './types.js';
import { isHostNote, promptHistory, summaryOf, summaryUserTurn } from './messages.js';
import { contentTokens, trimOldImages } from './images.js';

/** Universal context ceiling across all models (§2.6) */
export const CONTEXT_TOKEN_CEILING = 265_000;

const DEFAULT_NATIVE_WINDOWS: Record<string, number> = {
  'gpt-4o': 128_000,
  'gpt-4o-mini': 128_000,
  'claude-3-5-sonnet': 200_000,
  'gemini-1.5-pro': 1_000_000,
};

/** Effective budget = min(native window, ceiling). The model's declared
 *  `contextWindow` (via `resolveModel`, §3.3) wins over the fallback tables;
 *  models below the ceiling keep their native window. */
export function contextBudget(deps: RuntimePorts, model: string): number {
  let declared: number | undefined;
  try {
    declared = deps.resolveModel(model).contextWindow;
  } catch {
    // unknown registry key — fall through to the tables below
  }
  const native =
    declared ??
    deps.config.nativeWindows?.[model] ??
    DEFAULT_NATIVE_WINDOWS[model] ??
    deps.config.contextCeilingTokens;
  return Math.min(native, deps.config.contextCeilingTokens);
}

/** The one token estimate the platform uses where a real count is
 *  unavailable: how full the context is (§2.6), and the output of a call that
 *  was cut off before the provider could report one (§4). One rule for both,
 *  so the two never disagree. */
export const estimateTokens = (content: unknown) =>
  Math.ceil(JSON.stringify(content).length / 4);

/** Read-only view of the §2.6 budget math — what compactContext would see on
 *  the next run, without summarizing anything. */
export async function contextUsage(
  deps: RuntimePorts,
  threadId: string,
  model: string,
): Promise<ContextUsage> {
  const { budget, line } = compactionLine(deps, model);
  // The main agent's stream only — a nested run's turns are its own (§2.7)
  const history = trimOldImages(
    promptHistory(await deps.storage.messages.list(threadId, { agentId: null })),
    deps.config.keepImageTurns,
  );
  return {
    usedTokens: historyTokens(history),
    budgetTokens: budget,
    compactAtTokens: line,
    messages: history.length,
  };
}

/** The §2.6 math in one place. `budget` is what the prompt may hold (the
 *  model's window less room for the answer), `line` is the size past which a
 *  thread compacts, and `tail` is how much a compaction keeps word for word. */
export function compactionLine(deps: RuntimePorts, model: string): { budget: number; line: number; tail: number } {
  const budget = contextBudget(deps, model) - deps.config.contextOutputReserveTokens;
  return {
    budget,
    line: Math.floor(budget * deps.config.compactionTrigger),
    tail: Math.floor(budget * deps.config.contextTailShare),
  };
}

/** The size of a stored history, counted the way compaction counts it: each
 *  image as IMAGE_TOKEN_ESTIMATE. */
export const historyTokens = (history: Array<{ content: unknown }>) =>
  history.reduce((sum, m) => sum + contentTokens(m.content), 0);

/** What a compaction needs to know about the run it serves. */
export interface CompactOptions {
  /** The run the compaction call is billed to (§4), so it counts in the run's
   *  bill and against its cost cap. */
  runId?: string;
  /** Cancels the summary call on a user stop. */
  abortSignal?: AbortSignal;
  /** The run's ledger, so the summary call counts against the run's caps like
   *  any other call. Absent records the row on its own. */
  ledger?: RunLedger;
  /** Compact whatever the history's size: everything older than the latest
   *  step goes into the summary. Used when a provider has refused a prompt as
   *  too long, and for a compaction someone asked for. */
  force?: boolean;
  /** The caller has already found the prompt past the line (the check
   *  between a run's steps), so the size is not measured again. The kept
   *  tail is the usual share. */
  due?: boolean;
  /** Whose stream is compacted (§2.7). Absent or null is the main agent; a
   *  nested run compacts its own stream, and its summary is stored there.
   *  The summary call's usage row carries it, and `agentName`, so a child's
   *  compaction is on the child's bill line. */
  agentId?: string | null;
  agentName?: string;
}

// Returns a history array guaranteed to fit the model's budget. Compaction is
// durable: the summary is persisted as a Message, so every client and every
// reconnect replay (§2.2) reconstructs the exact same context.
//
// The summary records the last message it covers, and the prompt carries the
// summary and only what came after (see promptHistory), so a thread compacts
// once each time it grows past the trigger, not on every run.
export async function compactContext(
  deps: RuntimePorts,
  threadId: string,
  model: string,
  opts: CompactOptions = {},
): Promise<MessageDTO[]> {
  const { budget, line, tail: tailBudget } = compactionLine(deps, model);
  // Scoped to one agent's stream: unscoped, delegated turns would be
  // compacted into — and then fed back through — the parent's prompt (§2.7)
  const agentId = opts.agentId ?? null;
  const history = trimOldImages(
    promptHistory(await deps.storage.messages.list(threadId, { agentId })),
    deps.config.keepImageTurns,
  );

  const total = historyTokens(history);
  if (!opts.force && !opts.due && total <= line) return history;

  // Keep the most recent tail verbatim ...
  let tailStart = history.length;
  let tailTokens = 0;
  for (let i = history.length - 1; i >= 0; i -= 1) {
    const t = contentTokens(history[i]!.content);
    if (tailTokens + t > tailBudget) break;
    tailStart = i;
    tailTokens += t;
  }
  // ... starting at a step boundary: a user turn, or an assistant turn (all
  // results of the step before it come before it). Cut anywhere else and the
  // tail can open on a tool result whose call went into the summary, which no
  // provider accepts. Cutting before an assistant turn lets one long run be
  // shrunk part way through, not only between runs.
  tailStart = stepStartAtOrAfter(history, tailStart);
  if (opts.force) {
    // Forced (a refusal, or asked for): the tail share is what proved too
    // much. The latest user turn and what came after stay verbatim when they
    // fit the tail share, so the user's own words are kept; otherwise only the
    // latest step does.
    tailStart = history.map((m) => m.role === 'user' && !isHostNote(m)).lastIndexOf(true);
    if (tailStart < 0 || historyTokens(history.slice(tailStart)) > tailBudget) {
      tailStart = stepStartAtOrAfter(history, history.length);
    }
  }
  const older = history.slice(0, tailStart);
  const tail = history.slice(tailStart);
  const coversUpTo = [...older].reverse().find((m) => !summaryOf(m))?.id;
  if (!coversUpTo) {
    // Nothing new to summarize: one turn is larger than the tail's share. It
    // goes as it is; the estimate is rough, and the provider decides.
    warnOverBudget(deps, threadId, total, budget);
    return history;
  }

  // ... and summarize everything before it with a cheap model: the last
  // summary and the turns since, never the whole history again.
  const lines = older.map((m) => `${m.role}: ${JSON.stringify(m.content)}\n`);
  const text = await summarizeLines(deps, threadId, opts, lines);
  // A cut inside a run can put the run's own user turn into the summary. The
  // model would then see only a retelling of the request, and exact words,
  // links or copy can be lost. So when the kept tail has no user turn, the
  // summary carries the latest one word for word. Only when it fits the tail
  // share: a turn larger than that is what made the prompt too big, and
  // keeping it would send the same prompt again.
  const latest = tail.some((m) => m.role === 'user' && !isHostNote(m)) ? undefined : latestUserTurn(older);
  const userTurn = latest !== undefined && contentTokens(latest) <= tailBudget ? latest : undefined;
  const summary = await deps.storage.messages.append(threadId, {
    role: 'system',
    content: { type: 'CONTEXT_SUMMARY', text, coversUpTo, ...(userTurn !== undefined ? { userTurn } : {}) },
    ...(agentId ? { agentId } : {}),
  });
  await publish(deps, threadId, 'CONTEXT_COMPACTED', {
    summarizedMessages: older.length,
    ...(agentId ? { agentId } : {}),
  });

  const out = [summary, ...tail];
  // Still over the window: a tail turn alone is larger than it. The next
  // compaction starts from this summary, so this never loops; the call goes as
  // it is and the provider decides, but it is worth saying.
  warnOverBudget(deps, threadId, historyTokens(out), budget);
  return out;
}

/** Move a tail start onto a step boundary: the first one at or after `start`,
 *  or failing that the last one before it. With none at all, the tail is
 *  empty. */
function stepStartAtOrAfter(history: MessageDTO[], start: number): number {
  for (let i = start; i < history.length; i += 1) if (isStepStart(history[i]!)) return i;
  for (let i = Math.min(start, history.length) - 1; i >= 0; i -= 1) {
    if (isStepStart(history[i]!)) return i;
  }
  return history.length;
}

/** The content of the newest user turn in a history: a user message, or
 *  failing that the one an earlier summary carried. A host note is skipped. */
function latestUserTurn(history: MessageDTO[]): unknown {
  for (let i = history.length - 1; i >= 0; i -= 1) {
    const m = history[i]!;
    if (m.role === 'user' && !isHostNote(m)) return m.content;
    const kept = summaryUserTurn(m);
    if (kept !== undefined) return kept;
  }
  return undefined;
}

/** Whether a tail may open on this message. A user turn may. So may an
 *  assistant turn: tool results always follow the call that asked for them,
 *  so every result before it answers a call before it too. A tool result
 *  never may, and neither may a summary. */
function isStepStart(m: MessageDTO): boolean {
  return !summaryOf(m) && (m.role === 'user' || m.role === 'assistant');
}

/** Log a prompt estimated past the whole window. */
function warnOverBudget(deps: RuntimePorts, threadId: string, used: number, budget: number) {
  if (used <= budget) return;
  const log = (deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void };
  log.warn?.('prompt larger than the context window after compaction', {
    threadId, estimatedTokens: used, budgetTokens: budget,
  });
}

/** The "prompt too long" refusals providers send. Not "too many tokens":
 *  that is also how a throttle is worded (Bedrock). */
const CONTEXT_OVERFLOW =
  /prompt is too long|context[_ ]length[_ ]exceeded|maximum context length|exceeds the context window|input is too long/i;

/** Whether a model call was refused because the prompt did not fit the
 *  model's context window. A rate limit (429) never is, whatever its
 *  wording: compacting would not help it. */
export function isContextOverflow(err: unknown): boolean {
  if (err === undefined || err === null) return false;
  const e = err as { statusCode?: unknown; lastError?: { statusCode?: unknown } };
  if (e.statusCode === 429 || e.lastError?.statusCode === 429) return false;
  return CONTEXT_OVERFLOW.test(err instanceof Error ? err.message : String(err));
}

const SUMMARY_PROMPT =
  'Summarize the following conversation history into a dense context brief ' +
  '(decisions, open threads, key facts) for an AI agent:\n\n';
const MERGE_PROMPT =
  'These are summaries of consecutive parts of one conversation, oldest first. ' +
  'Merge them into one dense context brief (decisions, open threads, key facts) for an AI agent, ' +
  'keeping later decisions over earlier ones:\n\n';

/** The token estimate of one line of text, counted as the Go runtime counts
 *  it: about four characters (UTF-16 units) a token. */
const lineTokens = (line: string) => Math.ceil(line.length / 4);

/** How much history one summary call carries: half the compaction model's
 *  own window, leaving room for its answer and for the estimate being rough.
 *  The history can be larger than the summarizer's window, and a call past it
 *  would be refused. */
export function summaryChunkTokens(deps: RuntimePorts): number {
  return Math.max(Math.floor(contextBudget(deps, deps.config.compactionModel) / 2), 1_000);
}

/** Summarizes the lines in as many calls as fit the compaction model, then
 *  merges the partial summaries the same way until one is left. */
async function summarizeLines(
  deps: RuntimePorts,
  threadId: string,
  opts: CompactOptions,
  lines: string[],
): Promise<string> {
  const limit = summaryChunkTokens(deps);
  let prompt = SUMMARY_PROMPT;
  for (;;) {
    const parts: string[] = [];
    for (const chunk of chunkLines(lines, limit)) {
      parts.push(await summaryCall(deps, threadId, opts, prompt + chunk));
    }
    if (parts.length === 1) return parts[0]!;
    // A third of a chunk per part fits at least two per merge call, so every
    // round at least halves the parts and the loop ends.
    lines = parts.map((part, i) => trimMiddle(`Part ${i + 1}:\n${part}\n\n`, Math.floor(limit / 3)));
    prompt = MERGE_PROMPT;
  }
}

/** Packs lines in order into chunks of at most `limit` tokens. A line larger
 *  than a chunk keeps its start and end; its middle goes. */
export function chunkLines(lines: string[], limit: number): string[] {
  const chunks: string[] = [];
  let current = '';
  let used = 0;
  for (const raw of lines) {
    const line = trimMiddle(raw, limit);
    const t = lineTokens(line);
    if (used > 0 && used + t > limit) {
      chunks.push(current);
      current = '';
      used = 0;
    }
    current += line;
    used += t;
  }
  if (used > 0 || chunks.length === 0) chunks.push(current);
  return chunks;
}

/** Cuts a line past `limit` tokens down to its start and end. */
export function trimMiddle(line: string, limit: number): string {
  if (lineTokens(line) <= limit) return line;
  const chars = Array.from(line);
  const keep = Math.floor((limit * 4) / 2); // about four characters a token
  if (keep * 2 >= chars.length) return line;
  return chars.slice(0, keep).join('') + '\n[... cut ...]\n' + chars.slice(chars.length - keep).join('');
}

/** One summary call, recorded on its own priced row. */
async function summaryCall(
  deps: RuntimePorts,
  threadId: string,
  opts: CompactOptions,
  prompt: string,
): Promise<string> {
  // The compaction model is named in config so a registry that has never
  // heard of 'gpt-4o-mini' can point this at its own (§2.6). Naming the key in
  // the error matters: resolveModel throws from deep inside compaction, on a
  // run that never mentioned this model, so the bare "Unknown model" says
  // nothing about where it came from.
  const compactionModel = deps.config.compactionModel;
  let compactor;
  try {
    compactor = deps.resolveModel(compactionModel);
  } catch (err) {
    throw new Error(
      `compactionModel ${JSON.stringify(compactionModel)} could not be resolved: ` +
        `${err instanceof Error ? err.message : String(err)}`,
    );
  }
  const { text, finalStep } = await generateText({
    model: compactor.instance(),
    prompt,
    ...(opts.abortSignal ? { abortSignal: opts.abortSignal } : {}),
  });

  // Compaction is a model call the platform made on its own account (§2.6),
  // so it gets its own priced row like any other (§4). Kind 'compaction' keeps
  // it separable: nobody asked for this call, and it is worth being able to
  // see what the platform's own housekeeping costs. It is billed to the run it
  // served, so it is on that run's bill and under its cap.
  const meta = finalStep.providerMetadata;
  const usageRow: NewUsage = {
    ...(opts.runId ? { runId: opts.runId } : {}),
    agentId: opts.agentId ?? null,
    ...(opts.agentName ? { agentName: opts.agentName } : {}),
    kind: 'compaction',
    step: 0,
    model: compactionModel,
    modelId: wireId(compactor, compactionModel),
    outcome: 'finished',
    providerMetadata: providerMeta(meta, finalStep.response),
    ...fillTokens(finalStep.usage, meta),
  };
  if (opts.ledger) await opts.ledger.record(deps, threadId, usageRow);
  else await recordCall(deps, threadId, usageRow);
  return text;
}
