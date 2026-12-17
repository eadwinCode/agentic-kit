# Agents and tools

## Registering an agent

```ts
export const chat = runtime.createStreamTextAgent({
  name: 'chat',            // the dispatch key — must be unique and stable
  model: 'gpt-4o',         // a key your resolveModel understands
  system: 'You are terse.',
  tools: { sendEmail },
});
```

`createGenerateTextAgent` is the same, without streaming.

`name` is how a queue job finds its way back to this handle. Renaming an agent
with jobs in flight strands them.

### Register where you build the runtime

The registry lives inside the runtime's closure. In frameworks that give each
route its own module instance — Next.js does — a worker route that imports the
runtime from a file which does **not** also register the agents will resolve
every job to an unknown agent.

Put `setupAgentCore` and every `create*Agent` call in one module, and import that
module everywhere.

### A system prompt built per step

`system` is a string. When the persona depends on what the run is acting on
— a project, a page, a user's settings — give the spec a `systemFn` (Go:
`SystemFn`) instead. It is called once per step with the thread id and the
run's [state](./run-state.md), and wins over `system`. A throw (Go: an error)
fails the step, like a model error:

```ts
runtime.createStreamTextAgent({
  name: 'designer',
  systemFn: async (threadId, state) => {
    const project = await projects.load(state.projectId as string);
    return `${stablePersona}\n\n${project.brief()}`;
  },
});
```

```go
rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
	Name: "designer",
	SystemFn: func(ctx context.Context, threadID string, state agentenkit.AgentRunState) (string, error) {
		project, err := projects.Load(ctx, state["projectId"].(string))
		if err != nil {
			return "", err // fails the run rather than prompting blind
		}
		return stablePersona + "\n\n" + project.Brief(), nil
	},
})
```

Keep the stable part first. Prompt caching stamps the system message as a
cached prefix, and a prefix that moves every step is a prefix that never
hits.

### Context for one step only

`prepareStep` (Go: `PrepareStep`) edits the prompt just before each step is
sent. It gets the thread id, the run's state and the messages the platform
assembled, and what it returns is what the model sees. It is the place for
context that must not be saved — a screenshot to look at once, an editor
snapshot — because nothing added here reaches the stored history:

```ts
prepareStep: (threadId, state, messages) => [
  ...messages,
  { role: 'user', content: [{ type: 'image', image: currentScreenshot() }] },
],
```

### A check before the run ends

Sometimes the model gives its final answer but has left something undone,
like items on a to-do list it never ticked off. `beforeFinish` (Go:
`BeforeFinish`) lets the host check for that. It is called when the model's
step is a final answer (no tool calls) and the run is about to end. If it
returns a note, the kit adds the note to the conversation and runs one more
step, so the model can act on it (call tools, then answer again). If it
returns nothing, the run ends as usual.

```ts
runtime.createStreamTextAgent({
  name: 'builder',
  beforeFinish: async (info) => {
    const open = await workflows.openItems(info.threadId);
    return open.length > 0
      ? "Before you finish: mark your workflow's items done or skipped, or set it incomplete."
      : ''; // nothing to say: the run ends
  },
  maxFinishChecks: 1, // the default
});
```

```go
rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
	Name: "builder",
	BeforeFinish: func(ctx context.Context, info agentenkit.FinishCheckInfo) (string, error) {
		open, err := workflows.OpenItems(ctx, info.ThreadID)
		if err != nil || len(open) == 0 {
			return "", err // an error is logged and the run ends
		}
		return "Before you finish: mark your workflow's items done or skipped, or set it incomplete.", nil
	},
	MaxFinishChecks: 1, // the default
})
```

The hook gets the thread id, the run id, the run's [state](./run-state.md),
the final answer's text, the steps so far and which check this is (from 1).
In TS it also gets `abortSignal`; in Go its `ctx` is the run's. Both end on a
user stop, so keep the hook quick and let it stop with the run.

Rules:

- **Only on a normal finish.** The hook is called only when nothing else
  keeps the run going: no tool calls, and no message from the user waiting
  in the inbox (the run answers that first, and the check comes after). It
  is never called when the run is stopped, fails, runs out of budget, has no
  step left (`maxSteps`), parks on an approval or waits for a job. If a stop
  lands while the hook runs, the hook's signal fires, the note is dropped
  and the run ends cancelled.
- **At most `maxFinishChecks` notes per run** (Go: `MaxFinishChecks`), 1 by
  default. The count holds across a park and a retry, so the check can never
  loop. An empty note does not count.
- **The extra step is a normal step.** The budget checks run again before it
  (with `willContinue` set), and stop, max steps and `systemFn` /
  `prepareStep` apply as for any step. If the budget says no, the note is
  dropped and the run ends on its answer as `completed`, not as a budget
  stop.
- **A failing hook ends the run normally.** A throw (Go: an error or a
  panic) is logged and read as no note.
- **Off by default.** A spec without the hook runs as before.
- **Main agent only.** It runs for the agent's own runs (a
  [session](./sessions.md) runs its own agent's hook), never for the
  subagents it spawns; subagents have no hook of their own.

The note is stored as a user turn with one `host-note` part:
`{ type: 'host-note', text, source: 'finish-check', runId }`. The model reads
it as a short user message, so it works the same with every provider. History
and replay carry it, and a `MESSAGE_APPENDED` event goes out for it like any
row. The user did not type it, so a chat UI should hide parts of type
`host-note` (`HOST_NOTE_TYPE`, Go: `agentenkit.HostNoteType`). The kit does
not treat it as the user's words either: compaction never keeps it as "the
user's latest request", and a link in it does not count as one the user
wrote for `web_fetch`.

## Models

`resolveModel` turns your registry key into the two things the platform needs:

```ts
resolveModel: (name) => {
  const model = registry[name];
  if (!model) throw new Error(`Unknown model: ${name}`);
  return { instance: () => model, contextWindow: 128_000 };
}
```

`contextWindow` feeds compaction. A window declared here wins over the
`nativeWindows` config table.

Throw for an unknown key. A model name can reach this function from a run
request or from a subagent the model itself named, and a wrong name should fail
loudly rather than silently fall back to something else.

## Tools

Tools are AI SDK tools. The platform does not wrap them unless you ask:

```ts
import { tool } from 'ai';
import { z } from 'zod';

const lookup = tool({
  description: 'Look something up',
  inputSchema: z.object({ query: z.string() }),
  execute: async ({ query }) => search(query),
});
```

For searching the web and reading pages there are built-in tools that work
with any model: see [Web tools](./web-tools.md). For tools from MCP servers,
see [MCP tools](./mcp.md).

### Tools that need a human first

```ts
import { markRequiresConfirmation } from 'agentenkit';

const sendEmail = markRequiresConfirmation(
  tool({
    description: 'Sends an email (destructive)',
    inputSchema: z.object({ to: z.string().email(), subject: z.string(), body: z.string() }),
    execute: async (args) => send(args),
  }),
);
```

The run parks instead of executing, and resumes where it stopped once a human
answers. See [Human in the loop](./human-in-the-loop.md).

A tool that throws (TS) or returns an error (Go) does not fail the run: the
model gets `error: <message>` as the call's result and decides what to do next,
in both runtimes. A user stop is the exception: it ends the run.

### Tools that need more time

`stepTimeoutMs` (`StepTimeout` in Go) bounds one model round trip, tools
included. Keep it short, so a hung model call does not hold a worker for long,
and give the one slow tool a limit of its own:

```ts
import { withToolTimeout } from 'agentenkit';

const designSheet = withToolTimeout(
  tool({
    description: 'Makes a design sheet (slow)',
    inputSchema: z.object({ brief: z.string() }),
    execute: async ({ brief }, { abortSignal }) => makeSheet(brief, abortSignal),
  }),
  30 * 60_000, // 30 minutes
);
```

```go
designSheet := agentenkit.WithToolTimeout(agentenkit.AgentTool("design_sheet", "Makes a design sheet (slow)", makeSheet), 30*time.Minute)
// or set the field: t.Timeout = 30 * time.Minute
```

How it works, the same in both runtimes:

- While a call to the tool runs, its step has at least that long, even when
  the step limit is shorter. Once the call returns, the step is back to the
  step limit, counted from then. A step with no limit keeps none.
- The tool's own call has that long. A call past it ends the step the way a
  step past the step limit ends: the same `step N ran longer than …` error
  (naming the tool's limit) and the same retry.
- Other tools keep the step limit. If they run in the same step as a slow tool,
  they share its longer time.
- The tool must stop when its `abortSignal` fires (Go: when its `ctx` is done),
  as with the step limit.
- In Go, a step whose tools include one with a `Timeout` has a context that is
  cancelled when time runs out, with no deadline of its own, since a deadline
  cannot be moved: `context.Cause` says `DeadlineExceeded`. The timed call
  itself gets a real deadline. Steps with no timed tool are as before.
- It does not lift `segmentTimeoutMs` (`SegmentTimeout`), or a queue's own limit
  on one job (for example Flow's step timeout). Keep those longer than your
  slowest tool. For work that takes much longer, have the tool start a
  background job and park the run with `parkForInput` (`ParkForInput`), as in
  [Human in the loop](./human-in-the-loop.md).
- It applies inside a step. An approved call that runs on resume (see
  [Human in the loop](./human-in-the-loop.md)) is not bounded by it.
- A subagent's whole run happens inside one `spawnSubagent` call, so inside
  one step of the parent. Give that call more time with `subagents.timeoutMs`
  (Go: `SubagentsConfig.Timeout`). A timed tool inside the child can only run
  as long as that allows.

### Tools see the run's state

Every tool receives the run's [state](./run-state.md) as part of its second
argument — the same object the caller attached to `run()`, present for nested
runs and for segments resumed after an approval.

Use `agentTool` to get it **typed**:

```ts
import { agentTool } from 'agentenkit';

const lookupInvoice = agentTool({
  description: 'Find one invoice',
  inputSchema: z.object({ invoiceId: z.string() }),
  execute: async ({ invoiceId }, { state, toolCallId }) =>
    db.invoice.findFirst({ where: { id: invoiceId, orgId: state.orgId } }),
});
```

It returns an ordinary AI SDK tool, so it goes anywhere `tool()` does — and
composes with `markRequiresConfirmation`:

```ts
const sendEmail = markRequiresConfirmation(
  agentTool({
    inputSchema: z.object({ to: z.string().email() }),
    execute: async ({ to }, { state }) => send(to, state.orgId),
  }),
);
```

**Why a helper rather than plain `tool()`?** The platform injects `state` at
call time, but the AI SDK's own `ToolExecutionOptions` has no field for it, and
narrowing that parameter yourself is rejected by TypeScript as unsound:

```ts
// ✗ Property 'state' does not exist on type 'ToolExecutionOptions'
tool({ parameters, execute: async (args, { state }) => … })
```

With a plain `tool()` the state still arrives — you just have to reach for it
yourself:

```ts
import type { ToolContext } from 'agentenkit';

tool({
  parameters,
  execute: async (args, options) => {
    const { state } = options as ToolContext;
    …
  },
});
```

The model cannot reach outside the tenant even if it asks to, because the tool
— not the prompt — decides what it can see.

### Tools can publish events

The same second argument carries `publishEvent`, bound to the thread the tool
runs on. Anything the tool learns can reach the UI through the same follow the
text comes through:

```ts
execute: async ({ brief }, { publishEvent }) => {
  const url = await render(brief);
  await publishEvent('DESIGN_PREVIEW', { url }, { durable: true });
  return { url };
},
```

An event is live only by default: it goes to the run's stream. Pass
`{ durable: true }` to keep it in the thread record, so it survives a reload.
See [Custom events](./custom-events.md) for the choice and the client side.

## Budgets and ceilings

Three different limits, easy to confuse:

| Limit | Set by | What it stops |
| :--- | :--- | :--- |
| `tokenBudget` | run input, agent spec, or config | Spend, in tokens, across the whole run including nested runs |
| `maxSteps` | config (default 25) | Runaway loops — model round trips per run |
| `contextCeilingTokens` | config | The prompt growing past what a model can take |

```ts
await chat.run({ prompt: 'hi', tokenBudget: 50_000 });
```

The budget counts a child's spend against its parent the moment it happens — a
budget that ignores delegated work is not a budget.

## Provider-specific options

```ts
runtime.createStreamTextAgent({
  name: 'researcher',
  model: 'claude-sonnet-4',
  providerOptions: { anthropic: { thinking: { type: 'enabled', budgetTokens: 8_000 } } },
});
```

Settable at three levels — runtime config, agent spec, run input — each
overriding the one before it per provider namespace. See
[Provider options](./provider-options.md).

## Starting a run

```ts
const result = await chat.run({
  threadId,               // omit to create a thread
  prompt: 'hi',
  model: 'gpt-4o',        // optional — falls back to the spec, then 'gpt-4o'
  tokenBudget: 50_000,
  state: { orgId: 'acme' },
  editMessageId,          // replace this user turn and resend
  providerOptions: { openai: { serviceTier: 'flex' } },
});
// → { accepted, threadId, runId }  |  { accepted: false, error }
```

Model resolution order: run input → agent spec → `'gpt-4o'`.

`accepted: false` means the thread already has an active run, or your
`billingPreCheck` rejected it. Nothing was written.

Four more fields:

| Field | What it does |
| :--- | :--- |
| `runId` | Name the run yourself. Your own records (a workspace, a billing line) can be keyed by it *before* dispatch, and the worker sees the same id. A reused id is refused with `accepted: false`. |
| `maxSteps` | Cap this run's round trips below the config's `maxSteps`. 0 keeps the config value; more is clamped to it; a negative one is refused. |
| `attachments` | Images sent with the prompt (`{ url, mediaType }`). Stored as image parts on the user turn and handed to the model natively. |
| `partitionKey` | Your tenant, written on the dispatch ticket so a queue that spreads its claims across partitions keeps one tenant's backlog from starving the others. |

A refusal carries a `reason` a host can act on: `active_run`, `queue_full`
(try again shortly) or `billing`.

A budget (`tokenBudget`, `costBudgetMicros`) of `0` means "no cap from this
level": the agent spec's applies, then the config's. A negative one is refused.

```ts
await chat.run({
  prompt: 'what is in this picture?', runId, maxSteps: 8,
  attachments: [{ url: 'https://cdn.example/cat.png', mediaType: 'image/png' }],
});
```

```go
chat.Run(ctx, agentenkit.RunInput{
	Prompt: "what is in this picture?", RunID: runID, MaxSteps: 8,
	Attachments: []agentenkit.Attachment{{URL: "https://cdn.example/cat.png", MediaType: "image/png"}},
})
```

## Settling a run

`onFinish` fires after the terminal state is written, which is too late for
work every client must see as done the moment the run ends: committing the
files a run edited, charging for it. `onSettle` (Go: `OnSettle`) runs after
the last step and **before** the terminal `STATE_CHANGE`. It gets the run's
state as `info.runState` (Go: `RunStateFromContext(ctx)`), also when the
sweep retries it later:

```ts
runtime.createStreamTextAgent({
  name: 'designer',
  onSettle: async (info) => {
    if (info.cancelled) return repo.discard(info.runId!);
    await repo.commit(info.runId!); // a throw finalizes the run FAILED, with this reason
    await billing.charge(info.runId!, info.usage);
  },
});
```

```go
rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
	Name: "designer",
	OnSettle: func(ctx context.Context, info agentenkit.RunFinishInfo) error {
		if info.Cancelled {
			return repo.Discard(ctx, info.RunID)
		}
		if err := repo.Commit(ctx, info.RunID); err != nil {
			return err // the run finalizes FAILED, with this reason
		}
		return billing.Charge(ctx, info.RunID, info.Usage)
	},
})
```

It runs once per run, **whatever way the run ends**:

| End | Who settles |
| :--- | :--- |
| Completed, or stopped mid-step | The worker, before the terminal state |
| Stopped while queued or parked | The stop itself, with `cancelled` set and the usage of the steps it did make |
| Failed (attempts spent, lock never cleared) | Whoever fails it, with `error` set |
| The settler died, or the hook failed | The late-settle sweep, `reclaimStuckRuns` (Go: `ReclaimStuckRuns`) |

Rules:

- An error fails a run that was going to complete: the reason lands on the
  terminal event and the run record. A stop reaches the hook with `cancelled`
  set, and its error is ignored.
- An error also leaves the run **unsettled**, so the sweep runs the hook
  again. Call `reclaimStuckRuns` from a periodic job to get that retry.
- In Go the hook's `ctx` is never cancelled, not by a stop and not by a
  shutdown, so its writes land. Tell a stop apart by `Cancelled`, not by
  `ctx.Err()`.
- `onFinish` fires once too, on every end, after the terminal state.

**Once** is kept by a claim on the run record: before the hook runs, one
conditional write claims the run, and only the settler that wins calls the
hook. A stop and a worker that arrive together cannot both bill. Success marks
the run settled (`settledAt`); a claim left by a settler that died is taken
over after 10 minutes. So the hook can still, rarely, see one run twice — a
hook slower than 10 minutes, or a settle mark that could not be written — and
**must be idempotent on `runId`**. Pass it as the idempotency key to whatever
you charge.

## Stopping

```ts
await chat.stop(threadId);
```

Works regardless of which agent's run is active — stop belongs to the thread,
not the handle. One durable write; the worker notices within `stopPollMs`.

## Streaming callbacks

`onChunk`, `onFinish` and `onStepEnd` (or its older name, `onStepFinish`) still
fire. The
platform chains its own handlers around yours rather than replacing them, so
your callback runs *and* the event still reaches the run stream.

Platform-owned keys — `model`, `messages`, `tools`, `stopWhen`, `abortSignal` —
are set by the engine and cannot be overridden from the spec. The persona goes
in `system`; the SDK's newer name for it, `instructions`, is read the same way.
