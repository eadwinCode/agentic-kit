import type { RuntimePorts, ThreadSnapshot } from '../ports/runtime.js';
import { StreamGoneError } from '../ports/streams.js';
import { snapshotStream, threadSnapshot } from './snapshot.js';
import { isIncompleteEnd, isStreamEnd, type StreamItem } from './stream-events.js';
import type { AgentEvent } from './types.js';
import { agUiState, toAgUi, type AgUiState, type WireFormat } from './agui.js';

export interface FollowOptions {
  /** Resume after this seq. `-1` (the default) replays the thread from the
   *  start. Comes from the client's cursor — `Last-Event-ID` for SSE. */
  since?: number;
  /** Stops the stream and unsubscribes. Wire your request's abort signal to
   *  it, or the subscription outlives the client. */
  signal?: AbortSignal;
}

/** Caps the events a follower holds for a slow consumer. Past it the queue is
 *  dropped and the follower reads what it missed back from storage instead:
 *  the log has every durable event, so nothing is lost but notices, which
 *  nobody needs twice. */
const MAX_LIVE_QUEUE = 10_000;

/** How long a follower waits for a missing seq to reach storage: another
 *  process may have taken seq N, and still be writing it, when seq N+1
 *  arrives on the bus. */
const GAP_RETRIES = 3;
const GAP_WAIT_MS = 50;

/** Every event on a thread, replay first and then live, as one sequence.
 *
 *  The ordering here is the whole point, and it is easy to get wrong in a route
 *  handler:
 *
 *   1. **Subscribe before replaying.** An event published between the replay
 *      finishing and the tail starting is otherwise lost for ever.
 *   2. **Never emit at or below the cursor.** The client would render it twice.
 *   3. **`seq === 0` is a bus-only notice** (heartbeats, death notices).
 *      Always forward it, never let it move the cursor.
 *   4. **Never skip a seq.** The bus is at-most-once and does not promise
 *      order: an event can be dropped, or arrive after the one published
 *      behind it. An event that jumps past the next seq first has the gap
 *      read back from storage, in order.
 *
 *  Framework-neutral on purpose: an async iterable is something Express, Hono,
 *  Nest, Next and a plain worker can each consume in their own way. */
export async function* followEvents(
  deps: RuntimePorts,
  threadId: string,
  options: FollowOptions = {},
): AsyncGenerator<AgentEvent> {
  const since = options.since ?? -1;
  const { signal } = options;

  let lastSeq = since;
  let live = false;
  let closed = false;
  let overflow = false;
  /** Published while the replay is still running. */
  const pending: AgentEvent[] = [];
  /** Published once live, waiting for the consumer. */
  let queue: AgentEvent[] = [];
  let wake: (() => void) | null = null;

  const notify = () => {
    const w = wake;
    wake = null;
    w?.();
  };

  // Rule 1: subscribe FIRST.
  const unsubscribe = await deps.bus.subscribe(threadId, (event) => {
    if (!live) {
      pending.push(event);
      return;
    }
    if (queue.length >= MAX_LIVE_QUEUE) {
      queue = [];
      overflow = true;
    }
    queue.push(event);
    notify();
  });

  const onAbort = () => {
    closed = true;
    notify();
  };
  signal?.addEventListener('abort', onAbort, { once: true });

  /** Every stored event after the cursor and before `upTo` (all of them when
   *  absent), in order, moving the cursor. */
  const fromStorage = async (upTo?: number): Promise<AgentEvent[]> => {
    const out: AgentEvent[] = [];
    for (const e of await deps.storage.events.listSince(threadId, lastSeq)) {
      if (upTo !== undefined && e.seq >= upTo) break;
      if (e.seq > lastSeq) {
        out.push(e);
        lastSeq = e.seq;
      }
    }
    return out;
  };

  /** Rules 2 to 4 in one place, so no caller has to remember them. */
  const deliver = async (event: AgentEvent): Promise<AgentEvent[]> => {
    if (event.seq === 0) return [event]; // a notice: forward, but do not advance
    const out: AgentEvent[] = [];
    for (let attempt = 0; event.seq > Math.max(lastSeq, 0) + 1 && attempt < GAP_RETRIES; attempt++) {
      if (attempt > 0) await new Promise((r) => setTimeout(r, GAP_WAIT_MS));
      try {
        out.push(...(await fromStorage(event.seq)));
      } catch {
        break; // the live event still goes out; the gap stays
      }
    }
    if (event.seq > lastSeq) {
      lastSeq = event.seq;
      out.push(event);
    }
    return out;
  };

  try {
    if (signal?.aborted) return;

    // …then the durable log…
    for (const event of await fromStorage()) yield event;

    // …then whatever arrived behind it, in order.
    for (const event of pending.sort((a, b) => a.seq - b.seq)) {
      for (const e of await deliver(event)) yield e;
    }
    pending.length = 0;
    live = true;

    while (!closed && !signal?.aborted) {
      if (overflow) {
        // The consumer fell too far behind: catch up from the log.
        overflow = false;
        queue = [];
        for (const e of await fromStorage()) yield e;
      }
      while (queue.length > 0) {
        const event = queue.shift()!;
        for (const e of await deliver(event)) yield e;
      }
      if (closed || signal?.aborted) break;
      await new Promise<void>((resolve) => {
        wake = resolve;
      });
    }
  } finally {
    // Runs on abort, on a consumer that stops iterating, and on error alike —
    // a subscription that outlives its reader is a leak on every reconnect.
    signal?.removeEventListener('abort', onAbort);
    try {
      await unsubscribe();
    } catch {
      // A bus that fails to unsubscribe must not mask the reason we stopped.
    }
  }
}

/** Headers an SSE response needs. `X-Accel-Buffering` is for nginx, which
 *  otherwise buffers the stream and makes it look like nothing is happening. */
export const SSE_HEADERS: Record<string, string> = {
  'Content-Type': 'text/event-stream; charset=utf-8',
  'Cache-Control': 'no-cache, no-transform',
  Connection: 'keep-alive',
  'X-Accel-Buffering': 'no',
};

/** One event as an SSE frame.
 *
 *  A bus-only notice (`seq === 0`) is sent WITHOUT an `id:` line. EventSource
 *  stores any id it sees and sends it back as `Last-Event-ID` on reconnect —
 *  so stamping `id: 0` on a heartbeat would rewind the client's cursor to the
 *  beginning of the thread and replay everything. */
export function sseFrame(event: AgentEvent): string {
  const data = JSON.stringify(event);
  return event.seq === 0 ? `data: ${data}\n\n` : `id: ${event.seq}\ndata: ${data}\n\n`;
}

export interface SseOptions extends FollowOptions {
  /** Emitted once, up front: how long a browser waits before reconnecting. */
  retryMs?: number;
}

export interface SseStream {
  /** SSE-encoded bytes. Serve it directly where a web `Response` is native, or
   *  pipe it where it is not — see the docs for Express and Nest. */
  stream: ReadableStream<Uint8Array>;
  headers: Record<string, string>;
}

/** The event sequence, encoded as Server-Sent Events.
 *
 *  Returns the stream and the headers rather than a `Response`, because half
 *  the ecosystem does not have one. */
export function toSseStream(
  events: AsyncGenerator<AgentEvent>,
  options: SseOptions = {},
): SseStream {
  const encoder = new TextEncoder();
  let started = false;

  const stream = new ReadableStream<Uint8Array>({
    // `pull` rather than `start`: the consumer sets the pace, and a slow client
    // does not make an unbounded queue of encoded frames.
    async pull(controller) {
      if (!started) {
        started = true;
        if (options.retryMs !== undefined) {
          controller.enqueue(encoder.encode(`retry: ${options.retryMs}\n\n`));
          return;
        }
      }
      try {
        const { value, done } = await events.next();
        if (done) {
          controller.close();
          return;
        }
        controller.enqueue(encoder.encode(sseFrame(value)));
      } catch (error) {
        controller.error(error);
      }
    },
    // The client hung up: stop the generator so its `finally` unsubscribes.
    async cancel() {
      try {
        await events.return(undefined as never);
      } catch {
        // already finished
      }
    },
  });

  return { stream, headers: SSE_HEADERS };
}

/** Where a client is: the thread record's last seq, and its place in a run
 *  stream. On the wire (an SSE `id:`, or a `cursor` query) it is one string,
 *  `<seq> <streamId> <offset>`, with `-` for a part it does not have. */
export interface ThreadCursor {
  seq: number;
  streamId?: string;
  offset?: string | null;
}

/** One frame of a thread's follow: a thread event (a record entry, or a
 *  notice), an item from its run stream, or a SNAPSHOT when the stream the
 *  client was reading is gone. */
export type FollowFrame =
  | { kind: 'thread'; event: AgentEvent }
  | { kind: 'stream'; streamId: string; item: StreamItem }
  | { kind: 'snapshot'; snapshot: ThreadSnapshot };

export function formatCursor(c: ThreadCursor): string {
  return `${c.seq} ${c.streamId || '-'} ${c.offset || '-'}`;
}

/** Reads a cursor. A bare number is a record seq (what older clients send);
 *  anything unreadable is no cursor. */
export function parseCursor(raw: string | null | undefined): ThreadCursor | null {
  if (!raw) return null;
  const [seqPart, streamId, offset] = raw.trim().split(/\s+/);
  const seq = Number(seqPart);
  if (!Number.isFinite(seq)) return null;
  return {
    seq,
    ...(streamId && streamId !== '-' ? { streamId } : {}),
    ...(offset && offset !== '-' ? { offset } : {}),
  };
}

export interface FollowThreadOptions {
  /** Where the client is. Absent, it follows from now: the record from the
   *  start, and the run stream in flight from what the messages lack. */
  cursor?: ThreadCursor | null;
  /** The last message the client has, so a SNAPSHOT carries only newer
   *  ones. */
  lastMessageId?: string;
  signal?: AbortSignal;
}

/** A thread live, as one sequence of frames (§2.2): its record entries and
 *  notices (subscribe first, replay after the cursor, never skip a seq; see
 *  followEvents), and its run streams. The stream the cursor names is read
 *  on from its offset; a RUN_STARTED moves the read to the new segment's
 *  stream. What is left of a segment's stream goes out before its RUN_ENDED.
 *  A stream that is gone becomes one SNAPSHOT frame, after which the follow
 *  carries on from the snapshot's stream. A stream whose end says it
 *  is incomplete (the stream was full, so events are missing) is followed
 *  by a SNAPSHOT too, so the client gets the segment's saved messages. */
export async function* followThread(
  deps: RuntimePorts,
  threadId: string,
  options: FollowThreadOptions = {},
): AsyncGenerator<FollowFrame> {
  const outer = options.signal;
  const inner = new AbortController();
  const stop = () => inner.abort();
  outer?.addEventListener('abort', stop, { once: true });
  if (outer?.aborted) inner.abort();

  const queue: FollowFrame[] = [];
  let wake: (() => void) | null = null;
  let failure: unknown;
  /** The lastEventSeq of the latest SNAPSHOT sent. A thread event at or
   *  below it is in the snapshot already, so it is not sent again: the
   *  client's cursor never moves back, and nothing shows twice. */
  let snapshotSeq = -1;
  /** The open streams the SNAPSHOTs sent named. A RUN_STARTED of one of
   *  them is in a snapshot already, even when it was logged after the
   *  snapshot read the record: the snapshot reads the record first and the
   *  stream after. */
  const snapshotStreams = new Set<string>();
  /** A SNAPSHOT sent holds the event already. */
  const covered = (event: AgentEvent) =>
    (event.seq > 0 && event.seq <= snapshotSeq) ||
    (event.type === 'RUN_STARTED' && snapshotStreams.has(startedStream(event)));
  const deliver = (frame: FollowFrame) => {
    if (frame) {
      if (frame.kind === 'snapshot') {
        snapshotSeq = Math.max(snapshotSeq, frame.snapshot.lastEventSeq);
        const open = frame.snapshot.stream;
        if (open && !open.end) snapshotStreams.add(open.streamId);
      } else if (frame.kind === 'thread' && covered(frame.event)) return;
    }
    queue.push(frame);
    const w = wake;
    wake = null;
    w?.();
  };
  /** While a cut stream's SNAPSHOT is being taken, other frames wait here,
   *  so none lands between the end item and its snapshot, where the
   *  snapshot would wipe it from the client's view (a frame of the next
   *  segment, say). */
  let holding = 0;
  const held: FollowFrame[] = [];
  const push = (frame: FollowFrame) => (holding > 0 ? held.push(frame) : deliver(frame));
  /** Reads that wait for the SNAPSHOT too: a RUN_STARTED seen meanwhile,
   *  and the open stream the snapshot names. Once it is sent, a start the
   *  snapshot holds is not read from its start (its items so far are in
   *  the snapshot), and the snapshot's open stream is read on from its
   *  offset. */
  const startsHeld: AgentEvent[] = [];
  /** The streams whose RUN_ENDED says incomplete. */
  const cutEnded = new Set<string>();
  let openAfterSnapshot: { streamId: string; offset: string | null; seq: number } | null = null;

  /** Send the SNAPSHOT that follows an incomplete end: the stream is
   *  missing events, and the saved messages have them all. The worker
   *  closes the stream only after the segment's messages and state are
   *  saved, so the snapshot has them. When the next segment has started
   *  already, the snapshot names its stream, and the follow reads on from
   *  there. */
  const pushCutSnapshot = async () => {
    holding++;
    try {
      const snapshot = await threadSnapshot(deps, threadId, { afterMessageId: options.lastMessageId });
      if (snapshot) {
        (holding > 1 ? held.push.bind(held) : deliver)({ kind: 'snapshot', snapshot });
        const open = snapshot.stream && !snapshot.stream.end ? snapshot.stream : null;
        if (open && snapshot.lastEventSeq >= (openAfterSnapshot?.seq ?? -1)) {
          openAfterSnapshot = { streamId: open.streamId, offset: open.offset, seq: snapshot.lastEventSeq };
        }
      }
    } finally {
      if (--holding === 0) {
        for (const frame of held.splice(0)) deliver(frame);
        const open = openAfterSnapshot;
        openAfterSnapshot = null;
        // From the snapshot's offset, even if that stream is read already:
        // a read from its start would send again what the snapshot holds.
        if (open) readStream(open.streamId, open.offset, false, true);
        for (const start of startsHeld.splice(0)) {
          if (!covered(start)) readStream(startedStream(start), null, false);
        }
      }
    }
  };

  /** Send a stream item, and after an incomplete end, a SNAPSHOT of the
   *  thread. An item of a read that was stopped meanwhile is not sent:
   *  another stream is read now. */
  const pushItem = async (streamId: string, item: StreamItem, stop: AbortSignal) => {
    if (stop.aborted) return;
    push({ kind: 'stream', streamId, item });
    if (reading?.streamId === streamId) {
      reading.at = item.offset;
      reading.ended = isStreamEnd(item);
    }
    if (isIncompleteEnd(item)) await pushCutSnapshot();
  };

  /** The stream being read, the offset of its last item sent, whether its
   *  end item was sent, and the read's own stop. */
  type Reading = { streamId: string; at: string | null; stop: AbortController; ended: boolean };
  let reading: Reading | null = null;

  /** Read a run stream on from `after`. `replace` restarts a read of the
   *  same stream. */
  const readStream = (streamId: string, after: string | null, fromCursor: boolean, replace = false) => {
    if (reading?.streamId === streamId && !replace) return;
    reading?.stop.abort();
    const stopRead = new AbortController();
    const onStop = () => stopRead.abort();
    inner.signal.addEventListener('abort', onStop, { once: true });
    reading = { streamId, at: after, stop: stopRead, ended: false };
    void (async () => {
      try {
        for await (const item of deps.streams!.read(streamId, after, stopRead.signal)) {
          await pushItem(streamId, item, stopRead.signal);
          if (stopRead.signal.aborted) break; // another stream is read now
        }
      } catch (err) {
        if (!(err instanceof StreamGoneError)) {
          failure = err;
          deliver(null as never); // wake the consumer to see the failure
          return;
        }
        // Only a stream the client was already reading needs a catch-up:
        // one a RUN_STARTED named was never on its screen.
        if (fromCursor && !stopRead.signal.aborted) {
          const snapshot = await threadSnapshot(deps, threadId, { afterMessageId: options.lastMessageId });
          if (snapshot) {
            push({ kind: 'snapshot', snapshot });
            if (snapshot.stream && !snapshot.stream.end) readStream(snapshot.stream.streamId, snapshot.stream.offset, false, true);
          }
        }
      } finally {
        inner.signal.removeEventListener('abort', onStop);
      }
    })();
  };

  /** End the read in flight when `event` says its segment is over: its own
   *  RUN_ENDED, or the RUN_STARTED of the next one. It stops the read and
   *  sends the items it had not come to, up to the end item, so they come
   *  before what the record holds next (the answer to a question the segment
   *  asked, say). It takes what the stream holds now and never waits, so a
   *  stream its worker did not close holds nothing up. */
  const pushRest = async (event: AgentEvent) => {
    if (event.seq <= 0 || (event.type !== 'RUN_ENDED' && event.type !== 'RUN_STARTED')) return;
    const cur = reading as Reading | null; // set by the reads, which TS can not see
    if (!cur || cur.ended) return;
    if ((startedStream(event) === cur.streamId) !== (event.type === 'RUN_ENDED')) return;
    cur.stop.abort();
    reading = null;
    const rest = await deps.streams!.snapshot(cur.streamId, cur.at);
    for (const item of rest?.items ?? []) await pushItem(cur.streamId, item, inner.signal);
  };

  const cursor = options.cursor ?? null;
  try {
    if (deps.streams) {
      // A cursor comes from the client: its stream is read only when it is
      // this thread's. Any other is treated as gone, so the client gets a
      // SNAPSHOT of its own thread and never another thread's events.
      const current = cursor?.streamId ? await deps.streams.snapshot(cursor.streamId).catch(() => null) : null;
      const own = current?.meta.threadId === threadId;
      // The client is at a cut stream's end item already: it may have
      // dropped before the SNAPSHOT that follows it. It gets that SNAPSHOT
      // now, the same way as for a stream that is gone.
      const sawCutEnd = isIncompleteEnd(current?.end) && current?.items.at(-1)?.offset === cursor?.offset;
      if (cursor?.streamId && own && !sawCutEnd) {
        readStream(cursor.streamId, cursor.offset ?? null, true);
      } else if (cursor?.streamId) {
        const snapshot = await threadSnapshot(deps, threadId, { afterMessageId: options.lastMessageId });
        if (snapshot) {
          push({ kind: 'snapshot', snapshot });
          if (snapshot.stream && !snapshot.stream.end) readStream(snapshot.stream.streamId, snapshot.stream.offset, false, true);
        }
      } else {
        // No stream cursor: start from what the messages lack, as a
        // snapshot would. A segment that started after the cursor is left to
        // the record, which has its RUN_STARTED: sent here too, it would
        // come twice, and before the segments it follows.
        const current = await snapshotStream(deps, threadId);
        const started = cursor && current ? await deps.storage.events.latest(threadId, 'RUN_STARTED') : null;
        if (current && !(cursor && started && started.seq > cursor.seq)) {
          for (const item of current.items) await pushItem(current.streamId, item, inner.signal);
          if (!current.end) readStream(current.streamId, current.offset, false);
        }
      }
    }

    const thread = followEvents(deps, threadId, { since: cursor?.seq ?? -1, signal: inner.signal });
    void (async () => {
      try {
        for await (const event of thread) {
          if (event.type === 'RUN_ENDED' && (event.payload as { incomplete?: boolean } | null)?.incomplete) {
            cutEnded.add(startedStream(event));
          }
          // An event the SNAPSHOT holds is not sent, and its RUN_STARTED
          // starts no read: that stream is in the snapshot, or over.
          if (covered(event)) continue;
          const streamId = event.type === 'RUN_STARTED' && event.seq > 0 && deps.streams ? startedStream(event) : '';
          // The next segment started before the cut stream's end item was
          // read. That end item and its SNAPSHOT would be lost with the
          // read, so the SNAPSHOT goes now: it holds this start, and names
          // the new stream, which is read on from its offset.
          const cur = reading as Reading | null; // set by the reads, which TS can not see
          if (streamId && cur && !cur.ended && cutEnded.has(cur.streamId)) {
            cur.stop.abort();
            reading = null;
            await pushCutSnapshot();
            continue;
          }
          await pushRest(event);
          if (covered(event)) continue; // the rest ended in a SNAPSHOT, which holds it
          push({ kind: 'thread', event });
          if (streamId && holding > 0) startsHeld.push(event);
          else if (streamId) readStream(streamId, null, false);
        }
      } catch (err) {
        failure = err;
        deliver(null as never);
      }
    })();

    while (!inner.signal.aborted) {
      while (queue.length > 0) {
        const frame = queue.shift();
        if (failure !== undefined) throw failure;
        if (frame) yield frame;
      }
      if (failure !== undefined) throw failure;
      if (inner.signal.aborted) break;
      await new Promise<void>((resolve) => {
        wake = resolve;
        const onAbort = () => resolve();
        inner.signal.addEventListener('abort', onAbort, { once: true });
      });
    }
  } finally {
    outer?.removeEventListener('abort', stop);
    inner.abort(); // stops the record follow (and its subscription) and the stream read
  }
}

/** The stream a RUN_STARTED names. */
function startedStream(event: AgentEvent): string {
  return (event.payload as { streamId?: string } | null)?.streamId ?? '';
}

/** The SSE frame for a follow frame. A frame that moves the client's
 *  cursor carries it as its `id:`, so a browser that reconnects sends it
 *  back as Last-Event-ID; a notice carries none, and leaves it as it was. */
export function followFrame(frame: FollowFrame, cursor: ThreadCursor): string {
  let moved = false;
  if (frame.kind === 'thread' && frame.event.seq > 0) {
    cursor.seq = frame.event.seq;
    moved = true;
  } else if (frame.kind === 'stream') {
    cursor.streamId = frame.streamId;
    cursor.offset = frame.item.offset;
    moved = true;
  } else if (frame.kind === 'snapshot') {
    cursor.seq = frame.snapshot.lastEventSeq;
    cursor.streamId = frame.snapshot.stream?.streamId;
    cursor.offset = frame.snapshot.stream?.offset ?? null;
    moved = true;
  }
  const data = JSON.stringify(frame);
  return moved ? `id: ${formatCursor(cursor)}\ndata: ${data}\n\n` : `data: ${data}\n\n`;
}

/** The same frame as AG-UI events, one SSE message each; the frame's cursor
 *  rides on the first, so a reconnect resumes just as with our own frames. */
export function agUiFrame(frame: FollowFrame, cursor: ThreadCursor, state: AgUiState): string {
  const ours = followFrame(frame, cursor);
  const id = ours.startsWith('id: ') ? ours.slice(0, ours.indexOf('\n') + 1) : '';
  return toAgUi(frame, state)
    .map((event, i) => `${i === 0 ? id : ''}data: ${JSON.stringify(event)}\n\n`)
    .join('');
}

/** A thread's follow, encoded as Server-Sent Events (see followThread): our
 *  own frames, or with `wireFormat: 'ag-ui'` AG-UI events. */
export function toFollowSse(
  frames: AsyncGenerator<FollowFrame>,
  cursor: ThreadCursor | null,
  options: { retryMs?: number; wireFormat?: WireFormat; threadId?: string } = {},
): SseStream {
  const encoder = new TextEncoder();
  const at: ThreadCursor = cursor ? { ...cursor } : { seq: -1 };
  const agUi = options.wireFormat === 'ag-ui' ? agUiState(options.threadId ?? '') : null;
  let started = false;
  const stream = new ReadableStream<Uint8Array>({
    async pull(controller) {
      if (!started) {
        started = true;
        if (options.retryMs !== undefined) {
          controller.enqueue(encoder.encode(`retry: ${options.retryMs}\n\n`));
          return;
        }
      }
      try {
        const { value, done } = await frames.next();
        if (done) {
          controller.close();
          return;
        }
        const text = agUi ? agUiFrame(value, at, agUi) : followFrame(value, at);
        if (text) controller.enqueue(encoder.encode(text));
      } catch (error) {
        controller.error(error);
      }
    },
    async cancel() {
      try {
        await frames.return(undefined as never);
      } catch {
        // already finished
      }
    },
  });
  return { stream, headers: SSE_HEADERS };
}
