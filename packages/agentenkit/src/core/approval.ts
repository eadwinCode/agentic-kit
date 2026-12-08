import type { RuntimePorts } from '../ports/runtime.js';
import { publish } from './publish.js';
import {
  isApprovalMode,
  modeAllows,
  type ApprovalMode,
  type ApprovalVerdict,
  type CallRisk,
  type ResumeInfo,
} from './types.js';

// Approval modes (see ApprovalMode). Each tool call has a risk and a kind;
// the thread's mode, and the app's approvalPolicy before it, decide whether
// a call runs at once or waits for a person. The Go runtime has the same
// rules (core/approval.go).

/** The record entry that sets a thread's mode. The latest one is the mode. */
export const APPROVAL_MODE_SET = 'APPROVAL_MODE_SET';
/** The record entry for a call above low risk that ran without a person:
 *  what ran, and what let it. */
export const TOOL_AUTO_APPROVED = 'TOOL_AUTO_APPROVED';

/** The thread's approval mode: the latest one set, or the config's default. */
export async function threadApprovalMode(deps: RuntimePorts, threadId: string): Promise<ApprovalMode> {
  const e = await deps.storage.events.latest(threadId, APPROVAL_MODE_SET);
  const mode = (e?.payload as { mode?: unknown } | null | undefined)?.mode;
  if (isApprovalMode(mode)) return mode;
  return isApprovalMode(deps.config.approvalMode) ? deps.config.approvalMode : 'manual';
}

/** Set a thread's approval mode. The next tool call follows it, in a run
 *  that is going too. Parks already waiting stay as they are: a new mode
 *  approves nothing on its own. Setting the mode it already has writes
 *  nothing. */
export async function setApprovalMode(
  deps: RuntimePorts,
  input: { threadId: string; mode: ApprovalMode },
): Promise<void> {
  if (!isApprovalMode(input.mode)) {
    throw new Error(`approval mode must be "manual", "accept_edits" or "auto", not ${JSON.stringify(input.mode)}`);
  }
  if (!(await deps.storage.threads.get(input.threadId))) throw new Error('Thread not found');
  await writeApprovalMode(deps, input.threadId, input.mode);
}

export async function writeApprovalMode(deps: RuntimePorts, threadId: string, mode: ApprovalMode): Promise<void> {
  if ((await threadApprovalMode(deps, threadId)) === mode) return;
  await publish(deps, threadId, APPROVAL_MODE_SET, { mode });
}

/** A tool's risk settings (see `markRisk`). */
export interface RiskSettings {
  requiresConfirmation?: boolean;
  risk?: CallRisk['risk'];
  kind?: CallRisk['kind'];
  /** Each call's own risk and kind from its input, in place of `risk` and
   *  `kind`: a view is low, a delete high. */
  riskOf?: (input: unknown) => Partial<CallRisk> | Promise<Partial<CallRisk>>;
}

/** One call's risk and kind: the tool's `riskOf`, else its `risk` and
 *  `kind`, else high for a tool that `requiresConfirmation` and low for any
 *  other. */
export async function riskOf(t: RiskSettings, input: unknown): Promise<CallRisk> {
  const r: Partial<CallRisk> = t.riskOf ? await t.riskOf(input) : { risk: t.risk, kind: t.kind };
  return {
    risk: r.risk ?? (t.requiresConfirmation ? 'high' : 'low'),
    kind: r.kind ?? 'other',
  };
}

/** Decides whether one call waits. Made per tool by withHitl, and handed to
 *  the tool in its options, so a tool that asks for approval itself (the
 *  sandbox tools) decides by the same rules. */
export type ApprovalGate = (input: unknown, r: CallRisk, toolCallId: string) => Promise<boolean>;

export const APPROVAL_GATE = Symbol.for('agentenkit.approvalGate');

/** Whether a call with this risk must wait for a person, by the thread's
 *  mode and the app's policy. A tool that asks for approval itself calls it
 *  with the options its `execute` got. Outside a run (no gate) it decides as
 *  `'manual'`. The approved call coming back never waits. */
export async function askFor(
  opts: { approval?: unknown; toolCallId?: string; [APPROVAL_GATE]?: ApprovalGate } | undefined,
  input: unknown,
  r: CallRisk,
): Promise<boolean> {
  if (opts?.approval) return false;
  const gate = opts?.[APPROVAL_GATE];
  if (gate) return gate(input, r, opts?.toolCallId ?? '');
  return !modeAllows('manual', r);
}

/** The gate for one tool of a run. */
export function approvalGate(
  deps: RuntimePorts,
  threadId: string,
  toolName: string,
  ctx: { resume: ResumeInfo; agentId?: string | null },
): ApprovalGate {
  return async (input, r, toolCallId) => {
    // Low risk never waits, and the policy is not asked about it: a tool
    // that asks for approval itself (the sandbox tools) is low as a whole
    // and asks again, with its call's real risk, through askFor.
    if (r.risk === 'low') return false;
    const policy = deps.config.approvalPolicy;
    const mode = await threadApprovalMode(deps, threadId);
    const agentId = ctx.agentId ?? undefined;
    let verdict: ApprovalVerdict;
    if (policy) {
      verdict = await policy({
        threadId, toolCallId, toolName, ...(agentId ? { agentId } : {}), input, ...r, mode,
      });
    }
    if (verdict === 'ask') return true;
    if (verdict !== 'run' && !modeAllows(mode, r)) return true;
    await recordAutoApproved(deps, threadId, ctx.resume.runId, {
      toolCallId, toolName, risk: r.risk, kind: r.kind, mode, by: verdict === 'run' ? 'policy' : 'mode',
      ...(agentId ? { agentId } : {}),
    });
    return false;
  };
}

/** How long a call's TOOL_AUTO_APPROVED claim is kept: far longer than a
 *  step and its retries. */
const AUTO_APPROVED_TTL_SECONDS = 24 * 60 * 60;

/** Save a call that was let through without a person, so a UI can say so and
 *  anyone can check later. It is written when the call is let through, before
 *  it runs: it says nobody was asked, not that the call finished. One entry
 *  per call: a retried step, or a tool that asks again through askFor, writes
 *  nothing more. Best effort: the call runs either way. */
async function recordAutoApproved(
  deps: RuntimePorts,
  threadId: string,
  runId: string | undefined,
  payload: { toolCallId: string } & Record<string, unknown>,
): Promise<void> {
  if (payload.toolCallId) {
    const won = await deps.kv
      .set(`agent:autoapproved:${payload.toolCallId}`, '1', { exSeconds: AUTO_APPROVED_TTL_SECONDS, onlyIfNotExists: true })
      .catch(() => true);
    if (!won) return;
  }
  await publish(deps, threadId, TOOL_AUTO_APPROVED, payload, runId).catch((err) => {
    ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
      'auto approval not recorded', { threadId, toolCallId: payload.toolCallId, err },
    );
  });
}
