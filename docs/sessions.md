# Sessions

> **Experimental.** Sessions are not fully built yet. Their API and
> behaviour may change in any release, without a major version bump.

A **session** is an independent worker: an agent run that a tool starts on
its own thread. The new thread is a sub-thread of the main thread. The main
thread **never waits** for a session. The tool gets a placeholder at once,
the main run goes on, and the session works on its own.

A session is not a [subagent](./subagents.md). A subagent is called and
returns a result. A session is started and **reports**:

- once by itself, when it is done with the task it was started for;
- after that, only when its model calls `reportToMain` (for example when the
  user, chatting with the session, asks it to update the main thread).

Use a session when:

- the work is long, and the main thread should carry on meanwhile;
- the work may ask for approvals of its own;
- you want to watch, chat with, steer or stop the work on its own.

A session is still a run. It has its own run record, its own transcript on its
own thread, and the normal run events on that thread.

## Starting a session

A tool calls `StartSession`, then returns `ParkOnSession` on the handle. The
"park" never blocks: the call gets a placeholder as its result right away.

```go
tool("design", func(ctx context.Context, args map[string]any) (string, error) {
	run, _ := agentenkit.ToolRunFromContext(ctx)
	h, err := run.StartSession(ctx, agentenkit.SessionRequest{
		Name:         "hero:design",
		Instructions: "Build the hero section.",
	})
	if err != nil {
		return "", err
	}
	return "", agentenkit.ParkOnSession(h, agentenkit.ParkOnSessionOptions{})
})
```

```ts
const design = tool({
  description: 'Design one section of the page',
  inputSchema: z.object({ section: z.string() }),
  // It always throws, so name the return type for the AI SDK's tool().
  execute: async ({ section }, opts): Promise<unknown> => {
    const h = await startSession(opts, {
      name: `${section}:design`,
      instructions: `Build the ${section} section.`,
    });
    throw parkOnSession(h);
  },
});
```

A tool may also just return after `startSession` without `parkOnSession`.
The session works and reports the same way; `parkOnSession` only gives the
model a clear placeholder ("this session works on its own and will report").

### The request

| Field | Meaning |
| :--- | :--- |
| `name` | Shown in the UI, in the run record and to the main agent. |
| `instructions` | The session's first user message: the task it was started for. |
| `model` | A model registry key. Empty uses the main run's model, as it was resolved. |
| `agent` | A registered agent's name. Empty uses the main run's agent. |
| `tools` | Names of the agent's tools to keep. Not set keeps them all. `reportToMain` is always added. |

### The session prompt

When an agent runs as a session, the kit puts a short, fixed prompt before
its own system prompt (`SESSION_PROMPT`, Go: `SessionPrompt`). It tells the
model it is an independent worker, that its first task reports by itself,
and to use `reportToMain` when asked or when something the main thread must
know has changed. It also says `reportToMain` does not wait for a reply: the
session carries on, never sends the same update twice, and when it cannot go
on without an answer it asks once and ends its turn. Apps do not set it.

### Rules

- One session per tool call. A second `StartSession` in the same call returns
  the same session.
- Only the main agent's tools can start one, not a nested subagent's tools.
  And only inside a tool call: the model cannot start one by itself.
- `parkOnSession` takes an optional `placeholder` (the result the model sees).
  Its old `detachable` and `ttlMs` (Go: `TTL`) options are ignored: every
  session park is detached, and nothing waits on a session.
- `sessionResultOf` (Go: `SessionResultFrom`) is kept for older code. A
  session never runs the tool that started it again, so it finds nothing.

## Reporting to the main thread

### The first task reports by itself

When the session's first run ends (the task it was started for), the kit
sends the main thread a user message that starts with `[session report]`. It
says how the run ended (`completed`, `failed` or `cancelled`) and, when it
completed, its last answer. If the main thread has a run going, the message
is queued for it. If the thread is idle, a new run starts, so the main agent
can react.

The report is the session agent speaking, not the user. The model reads it as
a user turn (providers take only user, assistant and tool turns), but it is
stored with one `session-report` part: `{ type, session, status, text }`.
The React hook shows it as an `assistant` entry with `session` set, so a UI
labels it with the session's name. `reportToMain` updates are stored the same
way.

After that, the session does not report by itself.

### `reportToMain`: status updates

Every session run has a built-in tool, `reportToMain`:

```
reportToMain({ status?: 'done' | 'waiting' | 'working' | 'problem' | 'question', text: string })
```

| Status | Meaning |
| :--- | :--- |
| `done` | It finished something. |
| `waiting` | It waits on an approval or input. |
| `working` | Progress on a task still going. The default. |
| `problem` | Something went wrong or blocks it. |
| `question` | The main thread must decide something. The session does not wait; the main agent answers with `manageSessions` `message`. |

- The main thread gets a user message that starts with `[session status]`,
  delivered like the first report: queued into its run, or starting one.
- The main thread also gets a `SESSION_STATUS` event.
- It is sent even when the main thread was stopped: it wakes the main
  thread like any idle one.
- Only a session gets this tool. A main thread does not.

The other way, main thread to session, is `manageSessions` `message` (see
[The main agent's control](#the-main-agents-control)).

## Limits

| Setting | Default | Meaning |
| :--- | ---: | :--- |
| `sessionMaxConcurrent` | `3` | Sessions one main thread has going at a time, whichever run started them. |
| `sessionMaxDepth` | `2` | How deep sessions go (a session's tool may start one more). |

The main agent's "Your sessions" note lists every live session, and only the
5 most recent ended ones; it says how many it left out.

## Billing

A session's usage rows go on the **main** thread, with `agentId` set to the
session's run id. The session's **first** run books them under the main run
that started it. So:

- the main run's budgets cover its sessions' first tasks;
- the main run's `onSettle` bill includes them;
- the session run's own settle sees zero usage, so nothing is billed twice.

A run that **carries a session on** books under its own run id instead (still
on the main thread). The run that first started the session has usually
settled long ago, so the carried-on run pays for itself: its own budgets
apply, and its own `onSettle` bills it.

The session's run record still keeps its own tokens, with `parentRunId` set
to the main run and its `depth`.

## Stopping

- Stop a session by stopping its thread: `stop(sessionThreadId)`. If it was
  on its first task, the main thread gets a report that it was `cancelled`.
- Stopping the main thread stops every session on it that is still going,
  whichever run started it. A main run that fails stops the sessions it
  started.
- When the main run completes, its sessions keep going. They report when
  their first task is done.

## Approvals

A session asks for approvals on **its own thread**, and they are answered
there, like any [approval](./human-in-the-loop.md). While it waits,
`listSessions` shows it with state `waiting` and its open approvals.

## Carrying on after it ends

A session that ended is not gone. A new message to it (a normal run on the
session's thread, `run({ threadId: sessionThreadId, prompt })`, or
`manageSessions` `resume` from the main agent) **carries it on as the same
session**. It is not a plain chat on its thread. The session:

- runs its own agent and keeps its tool list, not the agent your route
  passed;
- stays linked to the main thread, at the same depth, with the same name;
- is billed to the main thread, on the same main run as before;
- gets a new run id. The main thread gets `SESSION_RESUMED`, and
  `listSessions` shows the session on its new run;
- does **not** report by itself when this run ends. Only the first task
  does. It reports with `reportToMain` when asked.

`run` refuses to carry a session on when:

- it was stopped together with its main thread or main run (reason
  `session_closed`). A session the user stopped by itself can still carry on;
- the session's agent is not registered on this runtime (`session_closed`);
- the main thread already has `sessionMaxConcurrent` sessions going
  (`session_limit`).

A message that waited in the session's inbox for its last run to end
carries it on the same way.

A carried-on run uses the session's own model, token budget, cost budget
and provider options from its first run, whatever model the caller names.

## The main agent's control

Once its thread has sessions, the main agent gets two things, in every run
of the thread (sessions outlive the run that started them, so the run a
report wakes can still control them):

- a `manageSessions` tool, with these actions:
  - `list`: the thread's sessions and their state;
  - `stop`: stop one;
  - `message`: send one a message. With `interrupt: true` it cuts the
    session's step (a steer interrupt); without it, the message is queued;
  - `cancel_message`: take back a message the session has not read yet;
  - `answer`: approve or deny one of a session's approvals;
  - `resume`: send a session a new `message`. One that ended carries on;
    one still going gets the message queued into its run.
- a short "Your sessions" note at the end of its prompt, each step.

> **Warning.** `answer` lets the model approve a session's actions with no
> human in the loop. If a tool needs a person to decide, do not give it to a
> session whose main agent you do not trust to decide for them.

The tool only acts on this thread's sessions.

## Steering

Steering the main thread never steers a session. A session's thread can be
[steered](./steering.md) on its own, by its thread id.

## Finding sessions

Session threads are hidden from `listThreads`. Find them from the main thread:

```ts
const sessions = await runtime.listSessions(threadId); // runId?, state?
```

```go
list, err := rt.ListSessions(ctx, threadID, "", nil) // runID, state
```

Each entry has `name`, `threadId`, `runId`, `toolCallId`, `agent`, `state`
(`running`, `waiting`, or how it ended), `error` and `approvals`.

## Who may control a session

The kit makes a session's thread, so your app's own access table has never
seen its id. A user who stops, answers or messages a session sends that id to
your `stop`, `respond` and `steer` routes. Check access against the thread
the session belongs to instead:

```ts
const owner = await runtime.mainThreadOf(threadId); // the thread itself, or its main thread
if (!(await userOwnsThread(user, owner))) return forbidden();
```

```go
owner, err := rt.MainThreadOf(ctx, threadID, nil)
```

`mainThreadOf` walks up to the top thread, so a session started by another
session resolves too. For a normal thread it gives the thread back, so every
route can call it.

## Events

On the main thread (stored in the thread record):

| Event | Fields |
| :--- | :--- |
| `SESSION_STARTED` | `toolCallId`, `threadId`, `runId`, `name`, `agent`, `depth`, `parentRunId` |
| `SESSION_RESUMED` | `toolCallId`, `threadId`, `runId` (the new run), `name`, `agent`, `parentRunId` |
| `SESSION_STATUS` | `toolCallId`, `threadId`, `runId`, `name`, `status`, `text`, `parentRunId` |
| `SESSION_COMPLETED` / `SESSION_FAILED` | `toolCallId`, `threadId`, `runId`, `name`, `parentRunId`, `state`, `error` |

On the session thread: `SESSION_LINK` (the link back to the main thread and
tool call), then the normal run events. A session that carries on writes a
new `SESSION_LINK` naming its new run.

No storage port changed. The link lives in the thread record and a KV marker.
