# Sessions

A **session** is an agent run that a tool starts on its own thread. The new
thread is a sub-thread of the main thread. The tool waits for the session (it
parks), and when the session ends, the same tool call runs again with the
result.

Use a session when a [subagent](./subagents.md) is not enough:

- the work is long, and the main run should not hold one step open for it;
- the work may ask for approvals, and the tool must still finish its own work
  after;
- you want to watch, steer or stop the work on its own.

A session is still a run. It has its own run record, its own transcript on its
own thread, and the normal run events on that thread.

## Starting a subagent from a tool

Before sessions, note the smaller tool. A tool can start the same nested
subagent the built-in `spawnSubagent` tool starts. Same rules, same events,
same caps, same billing, and the same JSON result (`agentId` with `result`, or
`agentId` with `error`). The agent needs `subagents` turned on.

```ts
execute: async (args, opts) => {
  const out = await spawnSubagent(opts, {
    name: 'copywriter',
    instructions: `Write a heading for: ${args.topic}`,
  });
  return out;
},
```

```go
run, _ := agentenkit.ToolRunFromContext(ctx)
out, err := run.SpawnSubagent(ctx, agentenkit.SubagentRequest{
	Name:         "copywriter",
	Instructions: "Write a heading for: " + topic,
})
```

`model` (Go: `Model`) works as on the built-in tool. With profiles, `name` must
be a profile, and the profile's model wins.

**Known limit.** If that subagent parks on an approval, your tool does not
run again. The subagent's result becomes the call's result, as with the
built-in tool. When the tool must finish its own work after, use a session.

## Starting a session

A tool calls `StartSession`, then parks on the handle. When the session ends,
the same tool call runs again, and reads the result.

```go
tool("design", func(ctx context.Context, args map[string]any) (string, error) {
	// Second time in: the session has ended.
	if res, ok := agentenkit.SessionResultFrom(ctx); ok {
		if res.State != "completed" {
			return `{"built":false,"state":"` + res.State + `"}`, nil
		}
		saveSection("hero", res.Text)
		return `{"built":true}`, nil
	}
	// First time in: start the session and wait for it.
	run, _ := agentenkit.ToolRunFromContext(ctx)
	h, err := run.StartSession(ctx, agentenkit.SessionRequest{
		Name:         "hero:design",
		Instructions: "Build the hero section.",
	})
	if err != nil {
		return "", err
	}
	return "", agentenkit.ParkOnSession(h, agentenkit.ParkOnSessionOptions{
		Detachable: true,
		TTL:        30 * time.Minute,
	})
})
```

```ts
const design = tool({
  description: 'Design one section of the page',
  inputSchema: z.object({ section: z.string() }),
  execute: async ({ section }, opts) => {
    // Second time in: the session has ended.
    const res = sessionResultOf(opts);
    if (res) {
      if (res.state !== 'completed') return { built: false, state: res.state };
      await saveSection(section, res.text);
      return { built: true };
    }
    // First time in: start the session and wait for it.
    const h = await startSession(opts, {
      name: `${section}:design`,
      instructions: `Build the ${section} section.`,
    });
    throw parkOnSession(h, { detachable: true, ttlMs: 30 * 60_000 });
  },
});
```

### The request

| Field | Meaning |
| :--- | :--- |
| `name` | Shown in the UI, in the run record and to the main agent. |
| `instructions` | The session's first user message. |
| `model` | A model registry key. Empty uses the main run's model, as it was resolved. |
| `agent` | A registered agent's name. Empty uses the main run's agent. |
| `tools` | Names of the agent's tools to keep. Not set keeps them all. |

### The result

`SessionResult` has `threadId`, `runId`, `state`, `text` and `error`. `state`
is one of:

- `completed`: the session gave an answer; `text` is its last answer.
- `failed`: the session failed; `error` says why.
- `cancelled`: the session was stopped.
- `timed_out`: the wait passed its TTL. The session was stopped.

### Rules

- One session per tool call. A second `StartSession` in the same call returns
  the same session.
- Only the main agent's tools can start one, not a nested subagent's tools.
  And only inside a tool call: the model cannot start one by itself.
- `parkOnSession` options: `detachable`, `ttlMs` (Go: `TTL`) and
  `placeholder`. They work as on any [detached park](./steering.md#detached-parks),
  `detachedResults: 'wake'` included.

## Limits

| Setting | Default | Meaning |
| :--- | ---: | :--- |
| `sessionMaxConcurrent` | `3` | Sessions one run has going at a time. |
| `sessionMaxDepth` | `2` | How deep sessions go (a session's tool may start one more). |
| `sessionTtlMs` (Go: `SessionTTL`) | 1 hour | How long a tool waits when it sets no TTL. Past it, the session is stopped and the tool runs again with `timed_out`. |

## Billing

A session's usage rows go on the **main** thread, under the main run, with
`agentId` set to the session's run id. So:

- the main run's budgets cover its sessions;
- the main run's `onSettle` bill includes them;
- the session run's own settle sees zero usage, so nothing is billed twice.

The session's run record still keeps its own tokens, with `parentRunId` set
to the main run and its `depth`.

## Stopping

- Stop a session by stopping its thread: `stop(sessionThreadId)`. The tool
  runs again with `cancelled`, and the main run goes on.
- Stopping the main run, or the main run failing, stops all its sessions.
- When the main run completes, its sessions keep going. That only happens
  when nothing waits on them in the foreground: a detached park, or a tool that
  did not park. The result still reaches the main thread when the session ends.

## Approvals

A session asks for approvals on **its own thread**, and they are answered
there, like any [approval](./human-in-the-loop.md). While it waits,
`listSessions` shows it with state `waiting` and its open approvals.

## The session always reports

If the tool did not park on the session, the session still reports. When it
ends, the kit sends the main thread a user message that starts with
`[session report]`. If the main thread has a run going, the message is queued
for it. If the thread is idle, a new run starts.

## The main agent's control

Once a run has sessions, the main agent gets two things:

- a `manageSessions` tool, with these actions:
  - `list`: its sessions and their state;
  - `stop`: stop one;
  - `message`: send one a message. With `interrupt: true` it cuts the
    session's step (a steer interrupt); without it, the message is queued;
  - `cancel_message`: take back a message the session has not read yet;
  - `answer`: approve or deny one of a session's approvals.
- a short "Your sessions" note at the end of its prompt, each step.

> **Warning.** `answer` lets the model approve a session's actions with no
> human in the loop. If a tool needs a person to decide, do not give it to a
> session whose main agent you do not trust to decide for them.

The tool only acts on the run's own sessions.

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
| `SESSION_COMPLETED` / `SESSION_FAILED` | `toolCallId`, `threadId`, `runId`, `name`, `parentRunId`, `state`, `error` |

On the session thread: `SESSION_LINK` (the link back to the main thread and
tool call), then the normal run events.

No storage port changed. The link lives in the thread record and a KV marker.
