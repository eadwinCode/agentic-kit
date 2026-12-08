import { afterEach, beforeEach, describe, expect, it } from 'bun:test';
import { act, cleanup, renderHook, waitFor } from '@testing-library/react';
import { useAgentThread } from '../src/useAgentThread.js';
import type { ThreadSnapshot } from '../src/types.js';
import type { AgentRunConfigLike } from './helpers.js';
import { harness } from './helpers.js';

// After a reload, the hook rebuilds its open parks from the snapshot. The
// record and the run stream replay every park of the run, the answered ones
// too. Only the parks that still wait may show a card.

afterEach(() => {
  cleanup();
  window.localStorage.clear();
});

beforeEach(() => {
  window.history.replaceState({}, '', 'http://localhost/');
});

async function mount(over: AgentRunConfigLike = {}) {
  const h = harness(over);
  const view = renderHook(() => useAgentThread({ initialThreadId: 't1', ...h.config }));
  await waitFor(() => expect(view.result.current.historyLoading).toBe(false));
  return { ...h, view };
}

const park = (seq: number, toolCallId: string, extra: Record<string, unknown> = {}) => ({
  seq, type: 'INPUT_REQUIRED', payload: { toolCallId, toolName: 'sendEmail', arguments: { to: toolCallId }, ...extra },
});
const answer = (seq: number, toolCallId: string, approved: boolean) => ({
  seq, type: 'HITL_RESPONSE', payload: { toolCallId, approved },
});
const waiting = (over: Partial<ThreadSnapshot>): ThreadSnapshot => ({
  thread: { id: 't1', state: 'WAITING_FOR_INPUT' },
  messages: [{ id: 'm1', role: 'user', content: 'go', agentId: null }],
  runs: [{ id: 'r1', agent: 'chat', depth: 0, state: 'WAITING_FOR_INPUT', startedAt: '2026-12-08T10:00:00Z' }],
  lastEventSeq: 9,
  activeEvents: [],
  ...over,
});
const ids = (view: { result: { current: { pendingInputs: { toolCallId: string }[] } } }) =>
  view.result.current.pendingInputs.map((p) => p.toolCallId);

describe('answered approvals after a reload', () => {
  it('shows only the park that waits; approved and denied ones stay gone', async () => {
    const { view } = await mount({
      snapshot: waiting({
        activeEvents: [park(3, 'c1'), answer(4, 'c1', true), park(5, 'c2'), answer(6, 'c2', false), park(7, 'c3')],
      }),
    });
    expect(ids(view)).toEqual(['c3']);
    expect(view.result.current.activity.phase).toBe('waiting-input');
  });

  it('every park answered, the resume not taken yet: no card and no wait', async () => {
    const { view } = await mount({
      snapshot: waiting({ activeEvents: [park(3, 'c1'), answer(4, 'c1', true)] }),
    });
    expect(ids(view)).toEqual([]);
    expect(view.result.current.agentState).toBe('WAITING_FOR_INPUT');
    expect(view.result.current.activity.phase).toBe('thinking');
  });

  it('a run that took every answer and works again shows no card and no wait', async () => {
    const { view } = await mount({
      snapshot: waiting({
        thread: { id: 't1', state: 'RUNNING' },
        activeEvents: [park(3, 'c1'), answer(4, 'c1', true)],
      }),
    });
    expect(ids(view)).toEqual([]);
    expect(view.result.current.agentState).toBe('RUNNING');
    expect(view.result.current.activity.phase).not.toBe('waiting-input');
  });

  it('a saved tool result settles a park too, for a server that does not save the answer', async () => {
    const { view } = await mount({
      snapshot: waiting({
        messages: [
          { id: 'm1', role: 'user', content: 'go', agentId: null },
          { id: 'm2', role: 'assistant', content: [{ type: 'tool-call', toolCallId: 'c1', toolName: 'sendEmail', args: {} }], agentId: null },
          { id: 'm3', role: 'tool', content: [{ type: 'tool-result', toolCallId: 'c1', toolName: 'sendEmail', result: { status: 'SENT' } }], agentId: null },
          { id: 'm4', role: 'assistant', content: [{ type: 'tool-call', toolCallId: 'c2', toolName: 'sendEmail', args: {} }], agentId: null },
        ],
        activeEvents: [park(3, 'c1'), park(5, 'c2')],
      }),
    });
    expect(ids(view)).toEqual(['c2']);
  });

  it('two helper runs parked in one step: the run stream does not bring the answered one back', async () => {
    const nested = (agentId: string, name: string) => ({ agentId, nested: { agentId, name, depth: 1 } });
    const { view } = await mount({
      snapshot: waiting({
        runs: [
          { id: 'r1', agent: 'chat', depth: 0, state: 'WAITING_FOR_INPUT', startedAt: '2026-12-08T10:00:00Z' },
          { id: 'a1', agent: 'alpha', depth: 1, state: 'RUNNING', startedAt: '2026-12-08T10:00:01Z' },
          { id: 'b1', agent: 'beta', depth: 1, state: 'RUNNING', startedAt: '2026-12-08T10:00:01Z' },
        ],
        activeEvents: [
          park(3, 'alpha_call', nested('a1', 'alpha')),
          park(4, 'beta_call', nested('b1', 'beta')),
          answer(5, 'alpha_call', true),
        ],
        // The segment that parked both is still on the snapshot, and its
        // stream carries both parks.
        stream: {
          streamId: 'r1:1',
          runId: 'r1',
          items: [
            { type: 'RUN_STARTED', offset: '1' },
            { type: 'INPUT_REQUIRED', toolCallId: 'alpha_call', toolName: 'sendEmail', arguments: {}, ...nested('a1', 'alpha'), offset: '2' },
            { type: 'INPUT_REQUIRED', toolCallId: 'beta_call', toolName: 'sendEmail', arguments: {}, ...nested('b1', 'beta'), offset: '3' },
          ],
          end: null,
          offset: '3',
        },
      }),
    });
    expect(ids(view)).toEqual(['beta_call']);
    const status = Object.fromEntries(view.result.current.subagents.map((s) => [s.agentId, s.status]));
    expect(status).toEqual({ a1: 'RUNNING', b1: 'WAITING_FOR_INPUT' });
  });

  it('a park let go of keeps what it asked on its job card', async () => {
    const { view } = await mount({
      snapshot: waiting({
        thread: { id: 't1', state: 'RUNNING' },
        messages: [
          { id: 'm1', role: 'user', content: 'go', agentId: null },
          { id: 'm2', role: 'tool', content: [{ type: 'tool-result', toolCallId: 'j1', toolName: 'sendEmail', result: { status: 'running in the background' } }], agentId: null },
        ],
        activeEvents: [
          park(3, 'j1'),
          { seq: 4, type: 'PARK_DETACHED', payload: { toolCallId: 'j1', toolName: 'sendEmail', runId: 'r1' } },
        ],
      }),
    });
    expect(ids(view)).toEqual([]);
    expect(view.result.current.backgroundJobs).toHaveLength(1);
    expect(view.result.current.backgroundJobs[0]!.arguments).toEqual({ to: 'j1' });
  });

  it('a new park that arrives live after the reload still shows', async () => {
    const { view, emit } = await mount({
      snapshot: waiting({ activeEvents: [park(3, 'c1'), answer(4, 'c1', true)] }),
    });
    expect(ids(view)).toEqual([]);
    await act(async () => {
      emit(park(10, 'c2'));
    });
    expect(ids(view)).toEqual(['c2']);
  });
});
