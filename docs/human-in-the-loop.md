# Human in the loop

A tool that should not fire without a person's say-so is marked, and the run
parks when the model calls it.

## Marking a tool

```ts
import { markRequiresConfirmation } from 'agentenkit';

const sendEmail = markRequiresConfirmation(
  tool({
    description: 'Sends an email (destructive — requires approval)',
    inputSchema: z.object({ to: z.string().email(), subject: z.string(), body: z.string() }),
    execute: async (args) => send(args),
  }),
);
```

## What a park actually is

**A durable state transition that holds no process.**

When the model calls a marked tool, the platform first finishes and saves the
step that made the call, then:

1. moves the thread to `WAITING_FOR_INPUT`,
2. writes an `INPUT_REQUIRED` event carrying the tool name and arguments,
3. schedules the expiry as a *delayed queue message*,
4. ends the run segment and **releases the run lock**.

Nothing is written while the step is still running. A step that fails after a
tool asked for approval parks nothing and is retried; a stop that lands first
wins, and the park is skipped. An answer can therefore never arrive for a tool
call the history does not have yet.

No worker is blocked. No promise is pending. No memory is held. A thread can
wait for a week, across deploys and restarts, and cost nothing.

Point 3 is the one that is easy to get wrong. If expiry depended on a live
connection or a running worker, an approval nobody is watching would hang for
ever. It rides the queue, so it fires with nobody there.

## Answering

```ts
await runtime.hitl.respond({
  threadId,
  toolCallId,
  approved: true,
  payload,          // optional — becomes the tool result when approved
});
// → { delivered: true } | { delivered: false, error }
```

`delivered: false` means the wait is gone: it expired, it was already answered,
or the thread moved on. A park that [stepped aside](#a-park-that-steps-aside)
can still be answered after the run moved on. Show it as "too late", not as an error. The first answer
wins: a second one, from another tab or a retry, gets `This request was already
answered` and never replaces the first.

On approval the tool runs and the run resumes **where it stopped** — the step is
not replayed. The answer is kept until the tool's result is saved, and the
tool's output is kept as soon as it returns, so a worker that dies in between
does not lose the approval and does not run the tool a second time: the retry
saves the output it already has. On denial the tool returns a denial result and the model continues
from there. The model decides what to do about being refused; that is a
conversation, not an error.

## Expiry

An unanswered request resolves as a timeout denial — literally "user had no
response, action cancelled" — and the run continues. The window is
`hitlTtlMs` (default 15 minutes).

```ts
config: { hitlTtlMs: 5 * 60_000 }
```

There is a second, slower safety net: `reclaimIfOrphaned` heals a thread parked
before the expiry timer existed, or one whose queue adapter ignored the delay.
It is cheap to call on connect and costs one call per connection rather than a
poll per viewer.

## A tool that parks itself

An approval parks a tool *before* it runs, so a person can decide. A tool can
also park *after* it has started work it must not wait for in-process: a
build, a render, a job on another system. Same machinery, no human.

```ts
const render = agentTool({
  description: 'Render the scene',
  inputSchema: z.object({ scene: z.string() }),
  execute: async ({ scene }, { approval }) => {
    if (approval) return approval.payload;          // second call: the job finished
    const job = await renders.start(scene);         // first call: start it
    throw parkForInput({ reason: 'job', payload: { jobId: job.id }, ttlMs: 30 * 60_000 });
  },
});
```

```go
Execute: func(ctx context.Context, input json.RawMessage) (string, error) {
    if a := agentenkit.ApprovalFromContext(ctx); a != nil {
        return string(a.Payload), nil                // second call: the job finished
    }
    job := renders.Start(ctx, input)                 // first call: start it
    return "", agentenkit.ParkForInput(agentenkit.ParkRequest{
        Reason: "job", Payload: map[string]any{"jobId": job.ID}, TTL: 30 * time.Minute,
    })
},
```

What happens: the tool's first call returns the park; the run parks exactly
like an approval, worker and run lock released, `INPUT_REQUIRED` written with
`reason: "job"`, the payload as its `arguments`, and the park's own
`expiresAt`. Whoever finishes the job, a webhook, a queue consumer, a cron,
calls `respond(threadId, toolCallId, true, result)`. The run resumes, the
**same tool call runs again** with `approval.payload` set to that result, and
what it returns is the tool result the model sees.

Three things to know:

- **`reason` is how a UI tells the two apart.** `useAgentThread` puts it on
  every `pendingInputs` entry; render a card for `approval`, a status line for
  anything else. The platform itself does not treat them differently.
- **`ttlMs` / `TTL` is per park.** A job that outlives it resumes as expired,
  the same timeout result an unanswered approval gets, so the tool sees no
  `approval` and returns what it can. Leave it unset to use `hitlTtlMs`.
- **A resumed call must return.** Parking again from the resumed call is
  reported to the model as a tool error; if a job needs a second wait, start a
  new tool call.

## A park that steps aside

A park on long work blocks the whole run. If the user sends a message while it
waits, they wait too. Mark the park `detachable` (Go `Detachable`) and it can
step aside instead:

```ts
throw parkForInput({ reason: 'job', payload: { jobId: job.id }, detachable: true });
```

```go
return "", agentenkit.ParkForInput(agentenkit.ParkRequest{
    Reason: "job", Payload: map[string]any{"jobId": job.ID}, Detachable: true,
})
```

When a [steer message](./steering.md) arrives while the run waits on such a
park, the park steps aside. The model sees a placeholder as the tool's result
(set your own with `placeholder` / `Placeholder`), `PARK_DETACHED` is sent, and
the run goes on with the message. The job's result comes back later as a
notice the model reads at a step boundary.

Only a park that is not an approval, belongs to the main agent (not a
subagent), and has not had its answer yet can step aside. An approval never
does: a person must still decide. A park that is not marked works as before.
The run does not step aside on its own: only a waiting message makes it.

### Answering a detached park

Call `respond` as usual. It does not matter what the thread is doing now:
running, parked on something else, or ended.

- The answer is queued as `PARK_RESULT_QUEUED` (`finished` when approved,
  `denied` when not), and the run is woken to read it.
- On approval the tool's resume runs when the result is read, the same way an
  approved park runs. The model then sees one line:
  `[Background job <toolCallId> (<toolName>) finished] <result>`.
- If no run is going, `detachedResults` decides: `"wait"` (the default) keeps
  the result for the user's next message; `"wake"` starts a run on its own.
- A second answer gets `This request was already answered`. An answer after
  the park's deadline gets `This request has expired`.
- When the deadline passes with no answer, the model sees a "timed out" line
  and the tool does not run again.

See [Run steering](./steering.md#detached-parks) for the full rules and the
events.

## Several approvals at once

A single step can park more than one request — most often when a step spawns two
subagents and both park. The thread stays `WAITING_FOR_INPUT` until **every**
open approval is settled, and the pending set is derived from durable state on
every read rather than cached.

Practical consequences:

- Answering one request does not resume the run while a sibling is still open.
- Requests may be answered in any order. There is no "latest" to answer.
- One request expiring does not disturb its siblings.

## Nested approvals

A subagent can park too. The `INPUT_REQUIRED` event carries the asking run's
name and depth, so a card can say "mailer" rather than an opaque id, and the
frame stack unwinds the answer back through the nesting levels.

A child that fails while the answer is unwinding is reported to the level above
as the delegation's result, exactly as a live delegation reports it, and the
run goes on. An unwind cut short by a dead worker carries on from the first
level still waiting when the job comes back. Only the current run's requests
are ever open: one left behind by an earlier run (a failed one, or turns an
edit cut away) is ignored.

An approval can also be closed by the user: a steer message in `interrupt`
mode closes it as denied (`INPUT_EXPIRED` with `reason: "steered"`), and the
run goes on with the message. See [Run steering](./steering.md).

## Building the UI

With [`use-agentenkit`](./react.md) it is two fields and a call:

```tsx
{pendingInputs.map((input) => (
  <div key={input.toolCallId}>
    <code>{input.toolName}</code>
    <pre>{JSON.stringify(input.arguments, null, 2)}</pre>
    <button onClick={() => respondToInput(input.toolCallId, true)}>Approve</button>
    <button onClick={() => respondToInput(input.toolCallId, false)}>Deny</button>
  </div>
))}
```

The hook drops the card immediately and lets the server confirm, so a slow
network does not leave a button looking unpressed.

## Testing it

Nothing here needs a real model. Script a mock that calls the marked tool, run
the worker, and assert the thread is `WAITING_FOR_INPUT` with an
`INPUT_REQUIRED` event. Then call `respond` and run the worker again.
