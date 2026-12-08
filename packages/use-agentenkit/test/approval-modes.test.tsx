import { afterEach, beforeEach, describe, expect, it } from 'bun:test';
import { act, cleanup, renderHook, waitFor } from '@testing-library/react';
import { useAgentThread } from '../src/useAgentThread.js';
import type { ThreadSnapshot } from '../src/types.js';
import type { AgentRunConfigLike } from './helpers.js';
import { harness } from './helpers.js';

// The hook shows the thread's approval mode, follows changes made in any
// tab, and sets it through the approval-mode route.

afterEach(() => {
  cleanup();
  window.localStorage.clear();
});

beforeEach(() => {
  window.history.replaceState({}, '', 'http://localhost/');
});

async function mount(over: AgentRunConfigLike = {}, initialThreadId: string | undefined = 't1') {
  const h = harness(over);
  const view = renderHook(() => useAgentThread({ ...(initialThreadId ? { initialThreadId } : {}), ...h.config }));
  await waitFor(() => expect(view.result.current.historyLoading).toBe(false));
  return { ...h, view };
}

const withMode = (mode: ThreadSnapshot['approvalMode']): ThreadSnapshot => ({
  thread: { id: 't1', state: 'COMPLETED' },
  messages: [{ id: 'm1', role: 'user', content: 'hello', agentId: null }],
  runs: [],
  lastEventSeq: 7,
  activeEvents: [],
  approvalMode: mode,
});

const bodyOf = (call: { init?: RequestInit }) => JSON.parse(String(call.init?.body ?? '{}'));

describe('approval modes in the hook', () => {
  it('shows the mode the snapshot carries', async () => {
    const { view } = await mount({ snapshot: withMode('accept_edits') });
    expect(view.result.current.approvalMode).toBe('accept_edits');
  });

  it('a server older than modes leaves it unknown', async () => {
    const { view } = await mount({ snapshot: withMode(undefined) });
    expect(view.result.current.approvalMode).toBeNull();
  });

  it('follows a mode set in another tab', async () => {
    const { view, emit } = await mount({ snapshot: withMode('manual') });
    await act(async () => {
      emit({ seq: 8, type: 'APPROVAL_MODE_SET', payload: { mode: 'auto' } });
    });
    expect(view.result.current.approvalMode).toBe('auto');
  });

  it('sets the mode through the route, and shows it at once', async () => {
    const { view, calls } = await mount({ snapshot: withMode('manual') });
    let ok = false;
    await act(async () => {
      ok = await view.result.current.setApprovalMode('auto');
    });
    expect(ok).toBe(true);
    expect(view.result.current.approvalMode).toBe('auto');
    const sent = calls.filter((c) => c.url.includes('/api/agent/approval-mode'));
    expect(sent).toHaveLength(1);
    expect(bodyOf(sent[0]!)).toEqual({ threadId: 't1', mode: 'auto' });
  });

  it('a refused change goes back and says why', async () => {
    const { view } = await mount({
      snapshot: withMode('manual'),
      approvalModeResult: { accepted: false, error: 'not allowed here' },
    });
    let ok = true;
    await act(async () => {
      ok = await view.result.current.setApprovalMode('auto');
    });
    expect(ok).toBe(false);
    expect(view.result.current.approvalMode).toBe('manual');
    expect(view.result.current.error).toBe('not allowed here');
  });

  it('a refused change does not undo a newer pick', async () => {
    // auto is refused, but only after accept_edits was picked and taken.
    let refuseAuto!: () => void;
    const { view } = await mount({
      snapshot: withMode('manual'),
      approvalModeResult: (body) => body.mode === 'auto'
        ? new Promise((resolve) => { refuseAuto = () => resolve({ accepted: false, error: 'no' }); })
        : Promise.resolve({ accepted: true, mode: body.mode }),
    });
    let first!: Promise<boolean>;
    await act(async () => {
      first = view.result.current.setApprovalMode('auto');
      await view.result.current.setApprovalMode('accept_edits');
    });
    await act(async () => {
      refuseAuto();
      expect(await first).toBe(false);
    });
    expect(view.result.current.approvalMode).toBe('accept_edits');
  });

  it('a mode picked on a new chat goes with its first message', async () => {
    const { view, calls } = await mount({}, undefined);
    act(() => view.result.current.newThread());
    expect(view.result.current.threadId).toBeUndefined();
    expect(view.result.current.approvalMode).toBeNull();
    await act(async () => {
      await view.result.current.setApprovalMode('accept_edits');
    });
    expect(view.result.current.approvalMode).toBe('accept_edits');
    expect(calls.some((c) => c.url.includes('approval-mode'))).toBe(false);
    await act(async () => {
      await view.result.current.run('hi');
    });
    const run = calls.find((c) => c.url.includes('/api/agent/run'));
    expect(bodyOf(run!).approvalMode).toBe('accept_edits');
  });

  it('a new chat forgets the last thread’s mode', async () => {
    const { view } = await mount({ snapshot: withMode('auto') });
    expect(view.result.current.approvalMode).toBe('auto');
    act(() => view.result.current.newThread());
    expect(view.result.current.approvalMode).toBeNull();
  });

  it('an approval card carries its risk and kind', async () => {
    const { view } = await mount({
      snapshot: {
        ...withMode('auto'),
        thread: { id: 't1', state: 'WAITING_FOR_INPUT' },
        activeEvents: [{
          seq: 3, type: 'INPUT_REQUIRED',
          payload: { toolCallId: 'c1', toolName: 'delete_file', arguments: {}, risk: 'high', kind: 'other' },
        }],
      },
    });
    expect(view.result.current.pendingInputs).toHaveLength(1);
    expect(view.result.current.pendingInputs[0]).toMatchObject({ toolCallId: 'c1', risk: 'high', kind: 'other' });
  });
});
