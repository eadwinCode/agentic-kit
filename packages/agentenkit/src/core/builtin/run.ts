import type { RuntimePorts } from '../../ports/runtime.js';
import type { AgentRunState } from '../state.js';
import { TOOL_USE_PREFIX, type NewUsage } from '../types.js';
import { recordCall, type RunLedger } from '../usage.js';
import { withSessionCall } from '../session.js';

/** What a tool call knows about the run it is part of, beyond `state`: the
 *  run's own ports (its storage is bound to the run's state, so a tenant's
 *  usage rows land in the tenant's store), the thread, the run, and the ledger
 *  its spend is booked on so tool costs count against the run's caps. */
export interface ToolRun {
  deps: RuntimePorts;
  threadId: string;
  /** The dispatched run: a nested run's calls are billed to its parent. */
  runId?: string;
  /** null for the main agent, the nested run's id otherwise. */
  agentId: string | null;
  agentName?: string;
  ledger?: RunLedger;
  /** The run's state (§2.10), for adapters that pick per tenant. */
  state?: AgentRunState;
  /** Told the sandbox a call used, for `afterSandboxCall`. Set per call. */
  onSandbox?: (sandbox: import('../../ports/sandbox.js').Sandbox) => void;
  /** The run tool spend is booked on, when it is not `runId`: a session's
   *  spend goes on the main run. */
  billRunId?: string;
  /** Starts and controls sessions; absent outside a run. */
  sessions?: import('../session.js').SessionHost;
  /** Starts subagents (`spawnSubagent`); absent when the agent has them off. */
  spawnSubagent?: (args: { name: string; instructions: string; model?: string }, opts: object) => Promise<unknown>;
}

/** Where a tool call's options carry its ToolRun. A symbol, so it never
 *  clashes with a field the AI SDK or an app adds. */
export const TOOL_RUN = Symbol.for('agentenkit.toolRun');

/** Give every tool its ToolRun, and `threadId` / `runId` in plain sight on
 *  the options, next to `state`. */
export function withToolRun(tools: Record<string, any>, run: ToolRun): Record<string, any> {
  const out: Record<string, any> = {};
  for (const [name, t] of Object.entries(tools)) {
    out[name] =
      typeof t?.execute === 'function'
        ? {
            ...t,
            execute: (args: unknown, opts: object) =>
              withSessionCall(run, opts, (o) =>
                t.execute(args, { ...o, threadId: run.threadId, runId: run.runId, [TOOL_RUN]: run })),
          }
        : t;
  }
  return out;
}

/** The ToolRun a call was given, if it runs inside an agentenkit run. */
export function toolRunOf(opts: unknown): ToolRun | undefined {
  return (opts as { [TOOL_RUN]?: ToolRun } | undefined)?.[TOOL_RUN];
}

/** Book one row of a tool's spend: on the run's ledger when there is one, so
 *  it counts against the run's caps, else stored on its own. */
export async function recordToolUsage(run: ToolRun, usage: Omit<NewUsage, 'runId' | 'agentId' | 'agentName'>) {
  const row: NewUsage = {
    ...usage,
    ...(run.billRunId ?? run.runId ? { runId: run.billRunId ?? run.runId } : {}),
    agentId: run.agentId,
    ...(run.agentName ? { agentName: run.agentName } : {}),
  };
  return run.ledger ? run.ledger.record(run.deps, run.threadId, row) : recordCall(run.deps, run.threadId, row);
}

/** A usage row for one use of a paid tool service: no tokens, the tool and
 *  the adapter named where a price table looks. */
export function toolUseRow(
  tool: string,
  adapter: string,
  uses = 1,
  /** Sandbox time the call took, for a per-second price. */
  seconds?: number,
): Omit<NewUsage, 'runId' | 'agentId' | 'agentName'> {
  return {
    kind: 'tool',
    step: 0,
    model: `${TOOL_USE_PREFIX}${tool}`,
    modelId: adapter,
    inputTokens: 0,
    cacheReadInputTokens: 0,
    cacheWriteInputTokens: 0,
    outputTokens: 0,
    reasoningTokens: 0,
    totalTokens: 0,
    outcome: 'finished',
    providerMetadata: { tool, adapter, uses, ...(seconds !== undefined ? { seconds } : {}) },
  };
}

/** Start a nested subagent from a tool's code, the same way the built-in
 *  spawnSubagent tool does: on this thread, inside this call, with the same
 *  model choice, caps, billing and events. Returns what the built-in tool
 *  gives the model: `{ agentId, result }` or `{ agentId, error }`. The agent
 *  needs subagents turned on. */
export async function spawnSubagent(
  opts: unknown,
  req: { name: string; instructions: string; model?: string },
): Promise<unknown> {
  const run = toolRunOf(opts);
  if (!run?.spawnSubagent) throw new Error('agentenkit: spawnSubagent needs an agent with subagents turned on');
  return run.spawnSubagent(req, opts as object);
}
