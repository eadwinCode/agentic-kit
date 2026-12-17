# Subagents

## The idea

**A subagent is a run.** Not a special object, not a second engine — the same
loop, the same table, the same persistence, with `depth > 0` and a
`parentRunId`.

That one decision buys everything else: a subagent can use tools, can park for a
human, can be resumed after an approval, and shows up in the operational store
next to every other run. Nothing had to be built twice.

> To start a subagent from your own tool code, or to run an agent on its own
> thread that a tool waits for, see [Sessions](./sessions.md).

## Turning it on

Delegation is opt-in:

```ts
export const chat = runtime.createStreamTextAgent({
  name: 'chat',
  model: 'gpt-4o',
  subagents: true,
});
```

The platform injects a scoped `spawnSubagent` tool. The model calls it with a
name and instructions, and may name a `model` registry key. Without one, the
child runs on `subagents.model`, then the default.

## Giving children tools

```ts
runtime.createStreamTextAgent({
  name: 'chat',
  model: 'gpt-4o',
  subagents: { tools: { sendEmail } },
  tools: { sendEmail },
});
```

Tools listed under `subagents` are merged into every child and wrapped exactly
as the parent's are — so a child that calls a marked tool parks for approval,
and is resumed where it stopped rather than restarted.

The built-in [web tools](./web-tools.md) work in children too: pass
`runtime.builtinTools([...])` under `subagents.tools`, and a researcher child
searches and reads pages on its own, billed to the parent's run.

Every child also has [`view_image`](./context-and-tokens.md#images), with no
setup, so it can look again at an image the user attached. A child without
its own `view_image` gets the parent agent's, so an `allow` set there opens the
same links in the child.

## Named profiles

The default child is a generalist with one persona and the shared tools.
When delegation should go to specialists — a page manager, a copywriter, an
analyst — name them:

```ts
subagents: {
  profiles: {
    'page-manager': {
      description: 'edits and reorders the pages of the site',
      systemFn: pageManagerPrompt,
      model: 'gpt-4o-mini',
      tools: pageTools,
      maxSteps: 20,
    },
    copywriter: { description: 'writes headings and body copy', system: 'You write clean copy.' },
  },
},
```

```go
Subagents: &agentenkit.SubagentsConfig{
	Profiles: map[string]agentenkit.SubagentProfile{
		"page-manager": {
			Description: "edits and reorders the pages of the site",
			SystemFn:    pageManagerPrompt,
			Model:       "gpt-4o-mini",
			Tools:       pageTools,
			MaxSteps:    20,
		},
		"copywriter": {Description: "writes headings and body copy", System: "You write clean copy."},
	},
},
```

With profiles set, `spawnSubagent`'s description lists the names and what
each one does, and `name` must be one of them (unless you turn on
`allowUnnamed`, below); an unknown name comes back to
the model as a tool error, not a crash. The child takes the profile's
persona (`systemFn` wins over `system`), model, tools and step cap. Everything
else is unchanged: it is still a run, it still parks for approval, and it is
re-entered under the same profile after one.

With profiles (and `allowUnnamed` off), the calling model does not pick the
child's model. The tool has no `model` field, and a `model` sent anyway is dropped. The child runs on the
profile's `model`, then `subagents.model`, then the default. This keeps your
choice of model in your hands: a model cannot copy its own key into the call,
or ask for a costly one, to get around it.

### Profiles and plain subagents together

By default, once profiles are set, every name must be a profile. Turn on
`allowUnnamed` (`AllowUnnamed` in Go) to keep plain subagents too. A name that
is a profile still gets its profile. Any other name runs a plain subagent: the
shared `tools` and `model`, exactly as when no profiles are set.

```ts
subagents: {
  tools: sharedTools,
  model: 'gpt-4o-mini',
  allowUnnamed: true,
  profiles: { 'section-builder': { description: 'builds page sections', tools: builderTools, model: 'builder' } },
},
```

```go
Subagents: &agentenkit.SubagentsConfig{
	Tools:        sharedTools,
	Model:        "gpt-4o-mini",
	AllowUnnamed: true,
	Profiles: map[string]agentenkit.SubagentProfile{
		"section-builder": {Description: "builds page sections", Tools: builderTools, Model: "builder"},
	},
},
```

The tool's description lists the profiles and says that other names run as
plain subagents with the shared tools. `name` is free text, and the tool keeps
its `model` field. Only a plain subagent uses that field: a profile still runs
on its own model. If you need to limit which plain names may run, check the
name in your own code, for example in a shared tool.

Two things to know. A plain subagent may name any model key you resolve, as
it can with no profiles; give your `resolveModel` only the keys you are happy
to pay for. And a plain subagent only has the shared `tools`: if you set none,
it can do little more than reply.

### Running on the parent's model

Sometimes a child must run on the same model as its parent, and the parent's
model changes per run: the user picks it, an "Auto" choice picks it, or a team
brings its own key. Set the child's model to `INHERIT_MODEL` (`InheritModel`
in Go). Its value is `"@parent"`. It works for a profile's `model` and for
`subagents.model`.

```ts
import { INHERIT_MODEL } from 'agentenkit';

subagents: {
  profiles: { 'section-builder': { tools: builderTools, model: INHERIT_MODEL } },
},
```

```go
Subagents: &agentenkit.SubagentsConfig{
	Profiles: map[string]agentenkit.SubagentProfile{
		"section-builder": {Tools: builderTools, Model: agentenkit.InheritModel},
	},
},
```

The kit swaps in the parent's real key before the child starts. "The parent"
is the run that spawns the child: the main run's model at depth 1, and the
spawning subagent's own model deeper down, so it chains. The child's run
record, `resolveModel`, the context window and pricing all see that real key.
`resolveModel` is never given `"@parent"`.

A profile still ignores any model the call asks for. If the parent's model is not known, or its key does not resolve,
the spawn fails with a clear error; the child never runs on some
other model instead.

## What a child gets

A child receives its **brief**, not the parent's transcript. Its turns are
persisted in the same thread under its own `agentId`, so they are its
transcript, not the conversation's. A UI that renders the main thread filters to
`agentId === null`.

The result handed back to the parent is capped at
`subagentResultCapChars` (default 8000).

## Limits

| Setting | Default | Meaning |
| :--- | :--- | :--- |
| `subagentMaxDepth` | 2 | How deep nesting may go |
| `subagentMaxConcurrent` | 3 | Children running at once per run, at each depth |
| `subagentMaxSteps` | 10 | Model round trips per child |
| `subagentResultCapChars` | 8000 | Characters returned to the parent |

Depth 2 means a child may spawn a grandchild, and there it stops. Exceeding the
cap is reported to the caller as a tool result, not raised as a crash.

A child's whole run happens inside the parent's one `spawnSubagent` call, so
inside one step of the parent, and that step's `stepTimeoutMs` covers all of
it. To give children longer, set `timeoutMs` on the subagents config (Go:
`SubagentsConfig.Timeout`): it is `spawnSubagent`'s own time limit, as in
[Tools that need more time](./agents-and-tools.md#tools-that-need-more-time).

The concurrency cap belongs to one run: another run's children never take its
slots. And each depth has slots of its own. A parent keeps its slot while its
child runs, so a single pool for every depth would let three children each wait
for a slot only a finished child can free, and the run would never end. Waiting
for a slot ends at once when the run is stopped.

## Failure is a result, not a crash

A child that fails reports back to its parent instead of killing the run. A
child whose model stream ended with no finish counts as failed too: its partial
text is not a result. A child cut off by a user stop is recorded `CANCELLED`, and
the stop ends the whole run. The
parent's model sees a failed tool result and decides what to do — retry
differently, work around it, or tell the user. That is usually what you want; an
agent whose helper failed is not an agent that should stop existing.

The failure carries the reason, which matters more than it sounds: a model that
invents a model name gets a clear "unknown model" rather than a silent
disappearance.

## The token ledger

A child's spend counts against the run's budget the moment it happens, through a
ledger shared by reference. Attribution still records which agent spent what, so
you can see the split — but the cap is enforced across the whole tree.

## Watching them

Three run stream events describe a child's life: `SUBAGENT_STARTED`
(`subagentId`, `name`, `depth`), `SUBAGENT_EVENT` (one of the child's own
stream events, wrapped, with its `subagentId`) and `SUBAGENT_FINISHED`
(`status` is `completed`, `failed` or `cancelled`, with an `error` when it
has one). They travel on the parent run's stream. `use-agentenkit` turns them
into a `subagents` array:

```tsx
{subagents.map((s) => (
  <div key={s.agentId} data-depth={s.depth}>
    <strong>{s.name}</strong> — {s.status}
    {s.error && <span>{s.error}</span>}
    <pre>{s.text}</pre>
  </div>
))}
```

Those events live only as long as the run stream (`streamGraceMs` after the
segment ends). On a finished thread the hook rebuilds each card from the
durable run rows and the child's persisted turns instead, so a reload does not
lose a subagent's output.
