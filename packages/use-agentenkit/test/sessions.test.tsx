import { afterEach, beforeEach, describe, expect, it } from 'bun:test';
import { act, cleanup, renderHook, waitFor } from '@testing-library/react';
import { mergeSessions, useAgentThread } from '../src/useAgentThread.js';
import type { FetchLike } from '../src/config.js';
import type { SessionView, ThreadSnapshot } from '../src/types.js';
import { harness } from './helpers.js';
import { messageToEntry } from '../src/format.js';
import { defaultFormat } from '../src/config.js';

// Sessions: agent runs on their own sub-threads, started by a tool of this
// thread's run.

afterEach(() => {
  cleanup();
  window.localStorage.clear();
});

beforeEach(() => {
  window.history.replaceState({}, '', 'http://localhost/');
});

const running: ThreadSnapshot = {
  thread: { id: 't1', state: 'WAITING_FOR_INPUT' },
  messages: [{ id: 'm1', role: 'user', content: 'build the page', agentId: null }],
  runs: [{ id: 'r1', agent: 'chat', depth: 0, state: 'WAITING_FOR_INPUT', startedAt: '2026-12-16T10:00:00Z' }],
  lastEventSeq: 4,
  activeEvents: [],
};

async function mount(listed: SessionView[] = [], onCustom?: (name: string, value: unknown) => void) {
  const h = harness({ snapshot: running });
  const inner = h.config.fetch!;
  const fetch: FetchLike = async (input, init) => {
    if (String(input).includes('/api/agent/sessions')) {
      h.calls.push({ url: String(input), init });
      return new Response(JSON.stringify({ sessions: listed }), { headers: { 'Content-Type': 'application/json' } });
    }
    return inner(input, init);
  };
  const view = renderHook(() => useAgentThread({ initialThreadId: 't1', ...h.config, fetch, ...(onCustom ? { onCustom } : {}) }));
  await waitFor(() => expect(view.result.current.historyLoading).toBe(false));
  return { ...h, view };
}

const bodyOf = (calls: Array<{ url: string; init?: RequestInit }>, part: string) =>
  JSON.parse(String(calls.filter((c) => c.url.includes(part)).at(-1)!.init!.body));

describe('sessions', () => {
  it('reads the sessions with their approvals when the thread opens', async () => {
    const { view } = await mount([{
      name: 'hero:design', threadId: 's1', runId: 'sr1', toolCallId: 'c1', state: 'waiting',
      approvals: [{ toolCallId: 'a1', toolName: 'deploy' }],
    }]);
    await waitFor(() => expect(view.result.current.sessions).toHaveLength(1));
    const s = view.result.current.sessions[0]!;
    expect(s.state).toBe('waiting');
    expect(s.approvals?.[0]?.toolName).toBe('deploy');
  });

  it('asks for none when the server has no sessions route', async () => {
    const h = harness({ snapshot: running });
    const view = renderHook(() => useAgentThread({
      initialThreadId: 't1', ...h.config, routes: { ...h.config.routes, sessions: null },
    }));
    await waitFor(() => expect(view.result.current.historyLoading).toBe(false));
    expect(h.calls.some((c) => c.url.includes('sessions') || c.url.includes('null'))).toBe(false);
  });

  it('keeps the list live from SESSION_* events', async () => {
    const { view, emit } = await mount();
    act(() => {
      emit({ seq: 5, type: 'SESSION_STARTED', payload: { toolCallId: 'c1', threadId: 's1', runId: 'sr1', name: 'hero:design', agent: 'chat', depth: 1, parentRunId: 'r1' } });
    });
    await waitFor(() => expect(view.result.current.sessions.map((s) => s.state)).toEqual(['running']));
    expect(view.result.current.activity.detail).toBe('hero:design');
    act(() => {
      emit({ seq: 6, type: 'SESSION_FAILED', payload: { toolCallId: 'c1', threadId: 's1', runId: 'sr1', name: 'hero:design', state: 'cancelled', error: '' } });
    });
    await waitFor(() => expect(view.result.current.sessions.map((s) => s.state)).toEqual(['cancelled']));
  });

  it("stops, answers and messages a session on the session's own thread", async () => {
    const { view, calls } = await mount();
    await act(async () => {
      expect(await view.result.current.stopSession('s1')).toBe(true);
    });
    expect(bodyOf(calls, '/api/agent/control')).toEqual({ threadId: 's1' });

    await act(async () => {
      await view.result.current.answerSession('s1', 'a1', true);
    });
    expect(bodyOf(calls, '/api/agent/respond')).toMatchObject({ threadId: 's1', toolCallId: 'a1', approved: true });

    await act(async () => {
      await view.result.current.messageSession('s1', 'use the blue theme', { interrupt: true });
    });
    expect(bodyOf(calls, '/api/agent/steer')).toMatchObject({ threadId: 's1', prompt: 'use the blue theme', mode: 'interrupt' });
  });

  it('a session status update is a platform event, not a custom one', async () => {
    const seen: string[] = [];
    const { emit } = await mount([], (name) => seen.push(name));
    act(() => {
      emit({ kind: 'thread', event: { seq: 5, type: 'SESSION_STATUS', payload: { toolCallId: 'c1', threadId: 's1', runId: 'sr1', name: 'hero:design', status: 'working', text: 'halfway' } } } as any);
      emit({ kind: 'thread', event: { seq: 6, type: 'mine', payload: { id: 1 } } } as any);
    });
    await waitFor(() => expect(seen).toContain('mine'));
    expect(seen).not.toContain('SESSION_STATUS');
  });

  it('a resumed session runs again on its new run', async () => {
    const { view, emit } = await mount();
    act(() => {
      emit({ seq: 5, type: 'SESSION_STARTED', payload: { toolCallId: 'c1', threadId: 's1', runId: 'sr1', name: 'hero:design' } });
      emit({ seq: 6, type: 'SESSION_COMPLETED', payload: { toolCallId: 'c1', threadId: 's1', runId: 'sr1', state: 'completed' } });
      emit({ seq: 7, type: 'SESSION_RESUMED', payload: { toolCallId: 'c1', threadId: 's1', runId: 'sr2', previousRunId: 'sr1', name: 'hero:design' } });
    });
    await waitFor(() => expect(view.result.current.sessions[0]?.runId).toBe('sr2'));
    const s = view.result.current.sessions[0]!;
    expect(s.runId).toBe('sr2');
    expect(s.state).toBe('running');
    // The old run's end, read late, does not end the new run.
    act(() => {
      emit({ seq: 9, type: 'SESSION_COMPLETED', payload: { threadId: 's1', runId: 'sr1', state: 'completed' } });
    });
    expect(view.result.current.sessions[0]!.state).toBe('running');
  });

  it('messaging an ended session starts a new run on its thread', async () => {
    const { view, emit, calls } = await mount();
    act(() => {
      emit({ seq: 5, type: 'SESSION_STARTED', payload: { toolCallId: 'c1', threadId: 's1', runId: 'sr1', name: 'hero:design' } });
      emit({ seq: 6, type: 'SESSION_COMPLETED', payload: { toolCallId: 'c1', threadId: 's1', runId: 'sr1', state: 'completed' } });
    });
    await waitFor(() => expect(view.result.current.sessions[0]?.state).toBe('completed'));
    await act(async () => {
      await view.result.current.messageSession('s1', 'shorter please');
    });
    expect(bodyOf(calls, '/api/agent/run')).toMatchObject({ threadId: 's1', prompt: 'shorter please' });
  });
});

describe('messageSession when the list is behind', () => {
  it('steers first, and starts a run when the session had just ended', async () => {
    const h = harness({ snapshot: running });
    const inner = h.config.fetch!;
    const fetch: FetchLike = async (input, init) => {
      const url = String(input);
      if (url.includes('/api/agent/sessions')) {
        return new Response(JSON.stringify({ sessions: [{ name: 's', threadId: 's1', runId: 'sr1', toolCallId: 'c1', state: 'running' }] }), { headers: { 'Content-Type': 'application/json' } });
      }
      if (url.includes('/api/agent/steer')) {
        h.calls.push({ url, init });
        return new Response(JSON.stringify({ accepted: false, reason: 'no_active_run' }), { status: 409, headers: { 'Content-Type': 'application/json' } });
      }
      return inner(input, init);
    };
    const view = renderHook(() => useAgentThread({ initialThreadId: 't1', ...h.config, fetch }));
    await waitFor(() => expect(view.result.current.sessions).toHaveLength(1));
    let ok = false;
    await act(async () => {
      ok = await view.result.current.messageSession('s1', 'carry on');
    });
    expect(h.calls.some((c) => c.url.includes('/api/agent/steer'))).toBe(true);
    expect(bodyOf(h.calls, '/api/agent/run')).toMatchObject({ threadId: 's1', prompt: 'carry on' });
    expect(ok).toBe(true);
  });
});

describe('a session report', () => {
  it('is the session agent speaking, not the user', () => {
    const entry = messageToEntry({
      id: 'm1', role: 'user',
      content: [{ type: 'session-report', session: 'hero:design', status: 'completed', text: '[session report] done' }],
    }, defaultFormat);
    expect(entry).toMatchObject({ role: 'assistant', session: 'hero:design', kind: 'text', text: '[session report] done' });
  });
});

describe('mergeSessions', () => {
  const s = (runId: string, state: string): SessionView => ({ name: runId, threadId: `t-${runId}`, runId, toolCallId: `c-${runId}`, state });

  it('keeps a session a live event added after the list was read', () => {
    const merged = mergeSessions([s('a', 'running'), s('b', 'running')], [s('a', 'waiting')]);
    expect(merged.map((x) => [x.runId, x.state])).toEqual([['a', 'waiting'], ['b', 'running']]);
  });

  it('does not undo an end an event already showed', () => {
    const merged = mergeSessions([s('a', 'completed')], [s('a', 'running')]);
    expect(merged[0]!.state).toBe('completed');
  });

  it('follows a resumed session, and keeps a newer run an event showed', () => {
    // The answer knows the new run: it wins.
    const old = s('a', 'completed');
    const listedNew = { ...old, runId: 'a2', state: 'running' };
    expect(mergeSessions([old], [listedNew])[0]!.runId).toBe('a2');
    // An event showed the new run; the answer still has the old one.
    const seenNew = { ...old, runId: 'a2', state: 'running' };
    expect(mergeSessions([seenNew], [old], new Map([['t-a', 'a2']]))[0]!.runId).toBe('a2');
  });

  it('trusts the answer when the hook missed an old run\'s end', () => {
    // The hook still shows an old run going; no event named it as resumed.
    const stale = { ...s('a', 'running'), runId: 'a1' };
    const listed = { ...s('a', 'completed'), runId: 'a2' };
    expect(mergeSessions([stale], [listed])[0]).toMatchObject({ runId: 'a2', state: 'completed' });
  });
});
