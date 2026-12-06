import { afterEach, beforeEach, describe, expect, it } from 'bun:test';
import { act, cleanup, renderHook, waitFor } from '@testing-library/react';
import { useAgentThread } from '../src/useAgentThread.js';
import type { FetchLike } from '../src/config.js';
import type { ThreadSnapshot } from '../src/types.js';
import type { AgentRunConfigLike } from './helpers.js';
import { harness } from './helpers.js';

// Run steering: messages sent while a run is going, background jobs, and a
// step cut short to read a new message.

afterEach(() => {
  cleanup();
  window.localStorage.clear();
});

beforeEach(() => {
  window.history.replaceState({}, '', 'http://localhost/');
});

const running: ThreadSnapshot = {
  thread: { id: 't1', state: 'RUNNING' },
  messages: [{ id: 'm1', role: 'user', content: 'go', agentId: null }],
  runs: [{ id: 'r1', agent: 'chat', depth: 0, state: 'RUNNING', startedAt: '2026-12-06T10:00:00Z' }],
  lastEventSeq: 4,
  activeEvents: [],
};

/** Mount the hook. With `hold`, steer requests wait until `release()`. */
async function mount(over: AgentRunConfigLike = {}, hold = false) {
  const h = harness({ snapshot: running, ...over });
  let release: () => void = () => {};
  const gate = new Promise<void>((resolve) => (release = resolve));
  const inner = h.config.fetch!;
  const fetch: FetchLike = async (input, init) => {
    if (hold && String(input).includes('/steer')) await gate;
    return inner(input, init);
  };
  const view = renderHook(() => useAgentThread({ initialThreadId: 't1', ...h.config, fetch }));
  await waitFor(() => expect(view.result.current.historyLoading).toBe(false));
  return { ...h, view, release };
}

const bodyOf = (calls: Array<{ url: string; init?: RequestInit }>, part: string) =>
  JSON.parse(String(calls.find((c) => c.url.includes(part))!.init!.body));

describe('steer', () => {
  it('shows the sent message in the queue at once, then with the server id', async () => {
    const { view, calls, release } = await mount({}, true);

    let done!: Promise<unknown>;
    act(() => {
      done = view.result.current.steer('also check the logs');
    });
    await waitFor(() => expect(view.result.current.queuedMessages).toHaveLength(1));
    const sent = view.result.current.queuedMessages[0]!;
    expect(sent.status).toBe('sending');
    expect(sent.text).toBe('also check the logs');
    expect(sent.messageId.startsWith('optimistic:queued:')).toBe(true);

    await act(async () => {
      release();
      await done;
    });
    const queued = view.result.current.queuedMessages;
    expect(queued).toHaveLength(1);
    expect(queued[0]!.status).toBe('queued');
    expect(queued[0]!.messageId).toBe('q1');

    const body = bodyOf(calls, '/api/agent/steer');
    expect(body).toMatchObject({ threadId: 't1', prompt: 'also check the logs', mode: 'queue' });
    expect(body.clientMessageId).toBe(sent.clientMessageId);
  });

  it('sends interrupt mode when asked', async () => {
    const { view, calls } = await mount();
    await act(async () => {
      await view.result.current.steer('stop that, do this', { interrupt: true });
    });
    expect(bodyOf(calls, '/api/agent/steer').mode).toBe('interrupt');
  });

  it("swaps the sender's copy for the server's MESSAGE_QUEUED, without a second copy", async () => {
    const { view, emit, release } = await mount({}, true);
    let done!: Promise<unknown>;
    act(() => {
      done = view.result.current.steer('one more thing');
    });
    await waitFor(() => expect(view.result.current.queuedMessages).toHaveLength(1));
    const cid = view.result.current.queuedMessages[0]!.clientMessageId;

    await act(async () => {
      emit({
        seq: 5,
        type: 'MESSAGE_QUEUED',
        payload: { messageId: 'q1', runId: 'r1', mode: 'queue', content: 'one more thing', clientMessageId: cid, queuedAt: '2026-12-06T10:00:01Z' },
      });
    });
    expect(view.result.current.queuedMessages).toHaveLength(1);
    expect(view.result.current.queuedMessages[0]!.messageId).toBe('q1');

    await act(async () => {
      release();
      await done;
    });
    expect(view.result.current.queuedMessages.map((m) => m.messageId)).toEqual(['q1']);
  });

  it('a refusal takes the copy back and says why', async () => {
    const { view } = await mount({
      steerResult: { accepted: false, error: 'Too many messages are waiting', reason: 'inbox_full' },
    });
    let result: any;
    await act(async () => {
      result = await view.result.current.steer('hello?');
    });
    expect(result).toMatchObject({ accepted: false, reason: 'inbox_full', error: 'Too many messages are waiting' });
    expect(view.result.current.queuedMessages).toEqual([]);
    expect(view.result.current.error).toBe('Too many messages are waiting');
  });

  it('a message from another client shows in the queue, then in the conversation once taken', async () => {
    const { view, emit } = await mount();
    await act(async () => {
      emit({ seq: 5, type: 'MESSAGE_QUEUED', payload: { messageId: 'q7', runId: 'r1', mode: 'queue', content: [{ type: 'text', text: 'from the other tab' }] } });
    });
    expect(view.result.current.queuedMessages.map((m) => m.text)).toEqual(['from the other tab']);

    await act(async () => {
      emit({ seq: 6, type: 'MESSAGE_APPENDED', payload: { id: 'm9', role: 'user', content: [{ type: 'text', text: 'from the other tab' }], agentId: null } });
      emit({ seq: 7, type: 'MESSAGE_STEERED', payload: { messageId: 'q7', runId: 'r1', historyMessageId: 'm9' } });
    });
    expect(view.result.current.queuedMessages).toEqual([]);
    expect(view.result.current.entries.at(-1)).toMatchObject({ id: 'm9', role: 'user', text: 'from the other tab' });
  });

  it('a reload rebuilds the queue from the run record', async () => {
    const { view } = await mount({
      snapshot: {
        ...running,
        lastEventSeq: 7,
        activeEvents: [
          { seq: 5, type: 'MESSAGE_QUEUED', payload: { messageId: 'q1', runId: 'r1', mode: 'queue', content: 'first' } },
          { seq: 6, type: 'MESSAGE_QUEUED', payload: { messageId: 'q2', runId: 'r1', mode: 'interrupt', content: 'second' } },
          { seq: 7, type: 'MESSAGE_STEERED', payload: { messageId: 'q1', runId: 'r1', historyMessageId: 'm2' } },
        ],
      },
    });
    expect(view.result.current.queuedMessages.map((m) => [m.messageId, m.mode])).toEqual([['q2', 'interrupt']]);
  });

  it('a reload of a finished thread still shows the jobs a past run let go of', async () => {
    const { view } = await mount({
      snapshot: {
        ...running,
        thread: { id: 't1', state: 'COMPLETED' },
        runs: [{ id: 'r1', agent: 'chat', depth: 0, state: 'COMPLETED', startedAt: '2026-12-06T10:00:00Z', endedAt: '2026-12-06T10:01:00Z' }],
        lastEventSeq: 9,
        activeEvents: [
          { seq: 5, type: 'PARK_DETACHED', payload: { toolCallId: 'j1', toolName: 'render', runId: 'r1', expiresAt: '2026-12-06T11:00:00Z' } },
          { seq: 6, type: 'PARK_DETACHED', payload: { toolCallId: 'j2', toolName: 'render', runId: 'r1', expiresAt: '2026-12-06T11:00:00Z' } },
          { seq: 9, type: 'PARK_RESULT_QUEUED', payload: { toolCallId: 'j2', toolName: 'render', runId: 'r1', status: 'finished' } },
        ],
      },
    });
    expect(view.result.current.backgroundJobs.map((j) => [j.toolCallId, j.status])).toEqual([
      ['j1', 'running'],
      ['j2', 'finished'],
    ]);
    expect(view.result.current.pendingInputs).toEqual([]);
  });
});

describe('messages that leave the queue', () => {
  const queued = { seq: 5, type: 'MESSAGE_QUEUED', payload: { messageId: 'q1', runId: 'r1', mode: 'queue', content: 'later' } };

  it('a cancelled message is just gone', async () => {
    const { view, emit } = await mount();
    await act(async () => {
      emit(queued);
      emit({ seq: 6, type: 'MESSAGE_UNQUEUED', payload: { messageId: 'q1', runId: 'r1', reason: 'cancelled' } });
    });
    expect(view.result.current.queuedMessages).toEqual([]);
    expect(view.result.current.returnedMessages).toEqual([]);
  });

  it('a message the stopped run never took comes back, until dismissed', async () => {
    const { view, emit } = await mount();
    await act(async () => {
      emit(queued);
      emit({ seq: 6, type: 'MESSAGE_UNQUEUED', payload: { messageId: 'q1', runId: 'r1', reason: 'stopped' } });
    });
    expect(view.result.current.queuedMessages).toEqual([]);
    expect(view.result.current.returnedMessages).toHaveLength(1);
    expect(view.result.current.returnedMessages[0]).toMatchObject({ messageId: 'q1', text: 'later', reason: 'stopped' });

    act(() => view.result.current.dismissReturned('q1'));
    expect(view.result.current.returnedMessages).toEqual([]);
  });

  it('cancelQueued asks the server and drops the message', async () => {
    const { view, emit, calls } = await mount();
    await act(async () => emit(queued));
    let ok = false;
    await act(async () => {
      ok = await view.result.current.cancelQueued('q1');
    });
    expect(ok).toBe(true);
    expect(bodyOf(calls, '/api/agent/steer/cancel')).toEqual({ threadId: 't1', messageId: 'q1' });
    expect(view.result.current.queuedMessages).toEqual([]);
  });

  it('cancelQueued is false when the run already took the message', async () => {
    const { view, emit } = await mount({
      cancelSteerResult: { accepted: false, error: 'The run has already taken this message' },
    });
    await act(async () => emit(queued));
    let ok = true;
    await act(async () => {
      ok = await view.result.current.cancelQueued('q1');
    });
    expect(ok).toBe(false);
    expect(view.result.current.activity.detail).toBe('The run has already taken this message');
  });
});

describe('run() while a run is going', () => {
  it('is refused by default, as before', async () => {
    const { view, calls } = await mount();
    let result: any;
    await act(async () => {
      result = await view.result.current.run('another');
    });
    expect(result.accepted).toBe(false);
    expect(calls.some((c) => c.url.includes('/steer'))).toBe(false);
  });

  it("with whenBusy 'queue', sends the message to the run", async () => {
    const { view, calls } = await mount({ whenBusy: 'queue' });
    let result: any;
    await act(async () => {
      result = await view.result.current.run('another');
    });
    expect(result).toMatchObject({ accepted: true, steered: true, messageId: 'q1' });
    expect(bodyOf(calls, '/api/agent/steer').mode).toBe('queue');
    expect(calls.some((c) => c.url.includes('/api/agent/run'))).toBe(false);
  });

  it('starts a new run when the old one ended while the message was on its way', async () => {
    const { view, calls } = await mount({
      whenBusy: 'interrupt',
      steerResult: { accepted: false, error: 'No active run on this thread', reason: 'no_active_run' },
    });
    let result: any;
    await act(async () => {
      result = await view.result.current.run('another');
    });
    expect(bodyOf(calls, '/api/agent/steer').mode).toBe('interrupt');
    expect(result).toMatchObject({ accepted: true, runId: 'r1' });
    expect(calls.some((c) => c.url.includes('/api/agent/run'))).toBe(true);
    expect(view.result.current.error).toBeNull();
  });
});

describe('background jobs', () => {
  it('a park that steps aside becomes a job, then leaves once its result is taken', async () => {
    const { view, emit } = await mount();
    await act(async () => {
      emit({
        seq: 5,
        type: 'INPUT_REQUIRED',
        payload: { toolCallId: 'c1', toolName: 'generate_image', reason: 'job', arguments: { jobId: 'j1' }, detachable: true },
      });
    });
    expect(view.result.current.pendingInputs[0]!.detachable).toBe(true);

    await act(async () => {
      emit({ seq: 6, type: 'PARK_DETACHED', payload: { toolCallId: 'c1', toolName: 'generate_image', runId: 'r1', expiresAt: '2026-12-06T11:00:00Z' } });
    });
    expect(view.result.current.pendingInputs).toEqual([]);
    expect(view.result.current.backgroundJobs).toEqual([
      {
        toolCallId: 'c1',
        toolName: 'generate_image',
        runId: 'r1',
        expiresAt: '2026-12-06T11:00:00Z',
        status: 'running',
        arguments: { jobId: 'j1' },
        reason: 'job',
      },
    ]);

    await act(async () => {
      emit({ seq: 7, type: 'PARK_RESULT_QUEUED', payload: { toolCallId: 'c1', toolName: 'generate_image', runId: 'r1', status: 'finished', approved: true, payload: { url: 'x' }, agent: 'chat' } });
    });
    expect(view.result.current.backgroundJobs[0]!.status).toBe('finished');

    await act(async () => {
      emit({
        seq: 8,
        type: 'MESSAGE_APPENDED',
        payload: {
          id: 'm5', role: 'user', agentId: null,
          content: [{ type: 'park-result', toolCallId: 'c1', toolName: 'generate_image', status: 'finished', result: { url: 'x' } }],
        },
      });
      emit({ seq: 9, type: 'PARK_RESULT_DELIVERED', payload: { toolCallId: 'c1', toolName: 'generate_image', runId: 'r1', historyMessageId: 'm5', status: 'finished' } });
    });
    expect(view.result.current.backgroundJobs).toEqual([]);
    expect(view.result.current.entries.at(-1)).toMatchObject({
      id: 'm5', role: 'system', kind: 'tool', text: 'Background job generate_image finished',
    });
  });

  it('a park closed because the user sent a message is not shown as a failure', async () => {
    const { view, emit } = await mount();
    await act(async () => {
      emit({ seq: 5, type: 'INPUT_REQUIRED', payload: { toolCallId: 'c1', toolName: 'sendEmail', reason: 'approval', arguments: {} } });
      emit({ seq: 6, type: 'INPUT_EXPIRED', payload: { toolCallId: 'c1', reason: 'steered' } });
    });
    expect(view.result.current.pendingInputs).toEqual([]);
    expect(view.result.current.activity.phase).not.toBe('failed');
  });
});

describe('a step cut short', () => {
  const text = (offset: string, delta: string) => ({
    kind: 'stream', streamId: 'r1:1', item: { type: 'TEXT_MESSAGE_CONTENT', messageId: 'x', delta, offset },
  });

  it('drops the text the cut step streamed, so it does not run into the next step', async () => {
    const { view, emit } = await mount();
    await act(async () => {
      emit(text('1', 'Saved answer.'));
      emit({ kind: 'stream', streamId: 'r1:1', item: { type: 'STEP_FINISHED', step: 1, offset: '2' } });
      emit(text('3', 'Half an ans'));
      emit({ kind: 'thread', event: { seq: 0, type: 'STEP_INTERRUPTED', payload: { runId: 'r1', step: 2 } } });
      emit(text('4', 'A new answer.'));
    });
    const texts = view.result.current.entries.map((e) => e.text);
    expect(texts).toContain('Saved answer.');
    expect(texts.some((t) => t.includes('Half an ans'))).toBe(false);
    expect(texts.at(-1)).toBe('A new answer.');
  });

  it('on the run stream, drops every piece of the cut step, the last one too', async () => {
    const { view, emit } = await mount();
    await act(async () => {
      emit(text('1', 'Saved answer.'));
      emit({ kind: 'stream', streamId: 'r1:1', item: { type: 'STEP_FINISHED', step: 1, offset: '2' } });
      emit(text('3', 'Half an ans'));
      emit(text('4', 'wer, and'));
      emit({ kind: 'stream', streamId: 'r1:1', item: { type: 'TEXT_MESSAGE_END', messageId: 'x', offset: '5' } });
      emit({ kind: 'stream', streamId: 'r1:1', item: { type: 'STEP_INTERRUPTED', step: 2, offset: '6' } });
      emit(text('7', 'A new answer.'));
    });
    const texts = view.result.current.entries.map((e) => e.text);
    expect(texts).toContain('Saved answer.');
    expect(texts.some((t) => t.includes('Half an ans') || t.includes('wer, and'))).toBe(false);
    expect(texts.at(-1)).toBe('A new answer.');
  });
});
