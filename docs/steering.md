# Run steering

A user can send a message while a run is still going. They do not have to
stop the run or wait for it to end. This is called *steering*.

The message goes to the run that is going. It keeps the same run id. The model
reads the message and goes on from there.

## Queue and interrupt

A steer message has a mode.

- **`queue`** (the default). The message waits until the end of the step that
  is running. The run reads it after that step's tool results and before the
  next model call. If the model had already given its final answer, the run
  does not end: it calls the model again to answer the new message.
- **`interrupt`**. While the model is still talking, its call is cut.
  Nothing of that step is saved: not its text, not its thinking, not its tool
  calls. The run sends `STEP_INTERRUPTED`, reads the message, and calls the
  model again. A cut step does not count against `maxSteps`. Once the step's
  tools have started, nothing is cut: the tools finish, the step is saved,
  and the message is read at the step boundary, as in `queue` mode. So a cut
  never stops a tool part way, and never runs a tool twice.

Where the run is when the message lands:

| The run is | What happens |
| :--- | :--- |
| `QUEUED` | The message goes with the first step. |
| `RUNNING` | As above: at the next step boundary (`queue`), or at once (`interrupt`). |
| `WAITING_FOR_INPUT` on a park that can step aside | The park steps aside and the run goes on with the message. See [Detached parks](#detached-parks). |
| `WAITING_FOR_INPUT` on an approval, `queue` mode | The run keeps waiting. Once the approval is answered, the message is read after the tool's result. |
| `WAITING_FOR_INPUT` on an approval, `interrupt` mode | The approval is closed as denied. The model sees `{"denied":true,"reason":"the user sent a new message"}`. A park that is not an approval is closed as `{"cancelled":true,...}`. `INPUT_EXPIRED` is sent with `reason: "steered"`. A late answer gets `No matching pending input request`. |
| `WAITING_FOR_INPUT` on a subagent's park, either mode | The run keeps waiting. An interrupt never closes a subagent's park. Once it is answered, the message is read after the result. |
| ended just as the message landed | The platform starts a new run from the waiting messages. It has a new run id. |

When a run is stopped, every message still waiting is taken back with
`MESSAGE_UNQUEUED` and `reason: "stopped"`. When a run fails, the reason is
`"failed"`. The messages are not lost: the event carries their id, and the
client hook keeps them so the user can send them again.

## The server API

### TypeScript

```ts
const res = await chat.steer({
  threadId,
  prompt: 'also check the logs',
  attachments,               // optional, [{ url, mediaType }]
  mode: 'queue',             // or 'interrupt'; 'queue' when left out
  clientMessageId,           // optional; makes a resend safe
  state,                     // optional run state
});
// → { accepted: true, threadId, runId, messageId, mode }
// → { accepted: false, error, reason? }

const cancel = await chat.cancelSteer({ threadId, messageId, state });
// → { accepted: true } | { accepted: false, error }
```

### Go

```go
res, err := chat.Steer(ctx, agentenkit.SteerInput{
    ThreadID:        threadID,
    Prompt:          "also check the logs",
    Mode:            "interrupt", // or "queue"; "queue" when empty
    ClientMessageID: clientMessageID,
})
// res.Accepted, res.ThreadID, res.RunID, res.MessageID, res.Mode, res.Error, res.Reason

cres, err := chat.CancelSteer(ctx, agentenkit.CancelSteerInput{
    ThreadID: threadID, MessageID: messageID,
})
// cres.Accepted, cres.Error
```

The JSON names are the same in both: `accepted`, `threadId`, `runId`,
`messageId`, `mode`, `error`, `reason`.

### When a steer is refused

| `reason` | Why |
| :--- | :--- |
| `no_active_run` | The thread has no run going. Send the message with `run` instead. |
| `inbox_full` | Too many messages are waiting (`steerInboxMax`). Try again once the run has taken some. |
| `bad_input` | A mode other than `queue` or `interrupt`, or no text and no image. |
| `billing` | Your billing check said no. It is called with stage `steer`. `RUN_REFUSED` is sent too. |

An unknown thread is refused with `Thread not found` and no reason.

A resend with the same `clientMessageId` does nothing new. It answers
`accepted: true` with the first message's id and mode. So a client can retry a
steer that timed out without sending the message twice.

### Taking a message back

`cancelSteer` works only while the message still waits. It answers:

- `Message not found`: no such message on this thread.
- `The run has already taken this message`: too late, the model has it.
- `This message was already cancelled`.

On success, `MESSAGE_UNQUEUED` is sent with `reason: "cancelled"`.

### `run` with `ifActive`

`run` can steer for you when the thread is busy. Set `ifActive`
(Go `RunInput.IfActive`) to `'queue'` or `'interrupt'`:

```ts
const res = await chat.run({ threadId, prompt, clientMessageId, ifActive: 'queue' });
// The thread was busy: { accepted: true, threadId, runId, steered: true, messageId }
// The thread was free: a normal run.
```

Left out, `run` on a busy thread is refused with `active_run`, as before. Any
other value is refused with `bad_input`. An edit (`editMessageId`) on a busy
thread is still refused with `active_run`: an edit cannot be steered.

## Settings

| Setting | Default | Meaning |
| :--- | ---: | :--- |
| `steerInboxMax` (`SteerInboxMax`) | `20` | The most steer messages that may wait at once on one thread. |
| `detachedResults` (`DetachedResults`) | `"wait"` | What a background job's result does when it arrives after its run ended. `"wait"`: it waits and goes with the user's next message. `"wake"`: it starts a new run on its own. |

## Events

All of these are written to the thread record, so a reload and a second tab
see them, except `STEP_INTERRUPTED`, which is a live notice only. JSON names
are camelCase in both runtimes.

| Event | Payload | When |
| :--- | :--- | :--- |
| `MESSAGE_QUEUED` | `{ messageId, runId, mode, content, clientMessageId?, queuedAt }` | A steer message was accepted. `content` is the stored user content. |
| `MESSAGE_STEERED` | `{ messageId, runId, historyMessageId }` | The run took the message. Its `MESSAGE_APPENDED` comes just before. |
| `MESSAGE_UNQUEUED` | `{ messageId, runId, reason }` | The message left without being taken. `reason` is `cancelled`, `stopped`, `failed`, or the reason a new run was refused. |
| `PARK_DETACHED` | `{ toolCallId, toolName, runId, expiresAt }` | A park stepped aside. |
| `PARK_RESULT_QUEUED` | `{ toolCallId, toolName, runId, status, approved, payload, agent }` | A detached park got its answer (`finished`, `denied`) or passed its deadline (`timed_out`). `runId` is the park's run. |
| `PARK_RESULT_DELIVERED` | `{ toolCallId, toolName, runId, historyMessageId, status }` | A run took the result. `runId` is the run that took it. |
| `STEP_INTERRUPTED` | `{ runId, step }` | A step was cut. Live notice only. |

The run stream does not carry these, except `STEP_INTERRUPTED`. While a run
stream is open, `STEP_INTERRUPTED` goes on the stream only, as `{ step }`,
after the cut step's text and the end of its text and thinking blocks. So a
client that drops the cut text on it drops every piece. With no run stream,
it goes on the bus.

`INPUT_REQUIRED` gets a `detachable: true` field when the park can step aside.

## Detached parks

A tool that [parks itself](./human-in-the-loop.md#a-tool-that-parks-itself) on
long work (a render, a build, a job on another system) blocks the whole run
until the work is done. If the user sends a message while it waits, they wait
too. A *detachable* park can step aside instead: the run goes on, and the
job's result comes back later as a notice.

### Marking a park

```ts
throw parkForInput({
  reason: 'job',
  payload: { jobId: job.id },
  ttlMs: 30 * 60_000,
  detachable: true,
  placeholder: { status: 'running', note: 'The image is being made.' }, // optional
});
```

```go
return "", agentenkit.ParkForInput(agentenkit.ParkRequest{
    Reason:      "job",
    Payload:     map[string]any{"jobId": job.ID},
    TTL:         30 * time.Minute,
    Detachable:  true,
    Placeholder: map[string]any{"status": "running"}, // optional
})
```

Only some parks can step aside. All of these must hold:

- the park is marked `Detachable`;
- it is not an approval (a person must still decide on an approval);
- it belongs to the main agent, not to a subagent;
- its answer has not already landed.

A park that cannot step aside works as before.

A tool that waits on a [session](./sessions.md) can use a detached park too:
`parkOnSession(h, { detachable: true })`. Steering the main thread never
steers a session; steer the session's own thread instead.

### What happens

A park steps aside only when a steer message is waiting. Then:

1. The model sees the placeholder as the tool's result. The default is
   `{"status":"running","note":"This job is still running. Its result will
   arrive later as a message. Do not start it again."}`.
2. `PARK_DETACHED` is sent.
3. The run goes on and reads the message.

The park is still open for its answer. Whoever finishes the job calls
`respond` as usual (see [Answering a detached park](./human-in-the-loop.md#answering-a-detached-park)).
That sends `PARK_RESULT_QUEUED`. It does not matter what the thread is doing
at that time: running, parked on something else, or ended.

### What the model sees

The result goes into the history as a user turn with one `park-result` part.
When it is approved, the tool's resume runs first, the same way an approved
park runs (the same tool call runs again with `approval.payload`). The model
sees one line of text:

```text
[Background job call_abc (generate_image) finished] {"url":"https://cdn/cat.png"}
[Background job call_abc (generate_image) was denied] {"denied":true}
[Background job call_abc (generate_image) timed out] {"timedOut":true}
```

The result is compact JSON, or the plain string when the tool returned a
string. The text is the same in both runtimes.

### When the result is read

- If a run is going, it reads the result at its next step boundary, like a
  queued message.
- If the run has ended, `detachedResults` decides. With `"wait"` (the
  default), the result waits and goes in right after the user's next message.
  With `"wake"`, it starts a new run on its own.

### Deadlines

A detached park keeps its own deadline (`ttlMs` / `TTL`). When it passes with
no answer, a `timed_out` result is queued. The tool does not run again. The
model sees the "timed out" line. An answer after the deadline gets
`This request has expired`. A second answer gets
`This request was already answered`.

## The client hook

[`useAgentThread`](./react.md) has all of this built in.

```tsx
const {
  steer, cancelQueued, queuedMessages,
  returnedMessages, dismissReturned, backgroundJobs,
} = useAgentThread();

await steer('also check the logs');                    // queue
await steer('stop, do this instead', { interrupt: true });
await steer('what is this?', { attachments: [{ url, mediaType: 'image/png' }] });
```

| Field or call | What it is |
| :--- | :--- |
| `steer(text, { interrupt?, attachments? })` | Sends a message to the run that is going. Resolves to the server's `SteerResult`. A refusal sets `error`. |
| `queuedMessages` | Messages waiting for the run, oldest first: `{ messageId, clientMessageId?, runId?, mode, text, parts, queuedAt?, status }`. The sender's own copy shows at once with `status: 'sending'`; it becomes `'queued'` with the server's id. A message leaves the list when the run takes it (it then shows in `entries`) or when it is cancelled. |
| `cancelQueued(messageId)` | Takes back a waiting message. `false` if the run already took it. |
| `returnedMessages` | Messages the run never took, because it stopped or failed. Each is a queued message plus `reason`. Offer them back, for example with a "send again" button that calls `run(m.text)`. |
| `dismissReturned(messageId?)` | Forgets one returned message, or all of them. |
| `backgroundJobs` | Detached parks: `{ toolCallId, toolName, runId?, expiresAt?, status, arguments?, reason? }`. `status` is `running` until the result arrives, then `finished`, `denied` or `timed_out`. The job leaves the list once a run has taken its result. |

A job's result shows in `entries` as a `system` line (`kind: 'tool'`), with a
`park-result` part, not as something the user typed. The default text is
"Background job generate_image finished". Change it with
`format.parkResult(toolName, status, result)`.

When a step is cut (`STEP_INTERRUPTED`), the hook drops the text that step
streamed, so a half answer does not run into the next step's text.

### Sending with `run()` while busy

By default `run()` is refused while a run is going. Set `whenBusy` to send the
message to that run instead:

```ts
useAgentThread({ whenBusy: 'queue' });      // or 'interrupt'
```

Then `run()` on a busy thread calls the steer route and resolves to
`{ accepted: true, steered: true, messageId }`. If the run ended while the
message was on its way (`no_active_run`), the hook starts a new run with it. An
edit is still refused. The default, `'refuse'`, keeps the old behavior.

### Routes

| Route | Default | Body |
| :--- | :--- | :--- |
| `steer` | `POST /api/agent/steer` | `{ threadId, prompt, mode, clientMessageId, attachments? }` → `SteerResult` |
| `cancelSteer` | `POST /api/agent/steer/cancel` | `{ threadId, messageId }` → `{ accepted, error? }` |

A Next.js pair:

```ts
// app/api/agent/steer/route.ts
export async function POST(req: NextRequest) {
  const { threadId, prompt, attachments, mode, clientMessageId } = await req.json();
  const result = await chat.steer({ threadId, prompt, attachments, mode, clientMessageId });
  return NextResponse.json(result, { status: result.accepted ? 202 : 409 });
}

// app/api/agent/steer/cancel/route.ts
export async function POST(req: NextRequest) {
  const { threadId, messageId } = await req.json();
  const result = await chat.cancelSteer({ threadId, messageId });
  return NextResponse.json(result, { status: result.accepted ? 200 : 409 });
}
```

No worker is started in the steer route. The run takes the message itself. If
the run is idle or parked, the platform queues a small `wake` job so it looks.

## Limits

- **An interrupted step is dropped whole.** Its text, thinking and tool calls
  are not saved. The tokens it used are still recorded, with outcome
  `aborted`.
- **An interrupt only cuts the model.** Once a step's tools are running, an
  interrupt waits for them like a queued message does. A long tool (a
  subagent, a build) is not stopped by a new message; stop the run if you
  need that.
- **Only the main agent reads messages.** A subagent's loop never takes a
  steer message. A message sent while a subagent works is read at the main
  agent's next step boundary.
- **Only some parks step aside.** Approvals, subagent parks and parks not
  marked `Detachable` never do.
- **A rare double.** If a worker dies just after it saved a taken message and
  before it sent `MESSAGE_STEERED`, the retry can add that message twice.
- **A job's result runs with the tools of the run that reads it.** The kit
  calls the tool once more to turn the result into a notice. It finds the tool
  by name among the tools of the agent whose run reads the inbox. If the thread
  moved to an agent without that tool, the tool is not called: the notice
  carries the job's answer as it came.
- **A run started by a wake has no partition key.** When a late message or a
  job's result starts a new run on its own, that run does not know the
  `PartitionKey` the first run was sent with.
- **Returned messages after a reload.** The snapshot carries the active run's
  record and the record of every job whose result no run has taken yet. So
  after a reload the hook rebuilds `queuedMessages` and `backgroundJobs`, even
  for a job a past run let go of. A returned message does not come back: its
  "dismiss" lives only in the page.
