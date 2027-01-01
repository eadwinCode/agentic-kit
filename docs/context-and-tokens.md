# Context and tokens

## Compaction

Before every run segment, and again between the steps of a run, the platform
checks whether the history still fits, and summarizes the older part if it
does not. History always fits the model's budget; you never have to prune by
hand.

```
budget = min(model contextWindow, contextCeilingTokens) - contextOutputReserveTokens

prompt = the latest summary + the messages after the last one it covers
if estimate(prompt) > budget × compactionTrigger:
    keep the last  budget × contextTailShare  verbatim, starting at a step boundary
    summarize everything before it (the last summary included) into one new
    system message that records the last message it covers
```

The summary records which message it covers up to, and from then on the
prompt carries the summary and only what came after. So a thread compacts
once each time it grows past the trigger, never on every run after, and the
summary call only ever reads the last summary plus the turns since. The kept
tail always starts at a step boundary: a user turn, or an assistant turn with
every result of the step before it behind it. So it can never open on a tool
result whose call went into the summary. A single turn larger than the whole
window is sent as it is, with a warning logged: the estimate is rough, and the
provider decides.

### Between the steps of a run

One long run can grow past the window on its own, as tool calls and results
pile up. So the same check runs before every step after the first, and when
the prompt is past the line the thread is compacted right there and the run
goes on with the smaller history. The cut can fall inside the run: the run's
own user turn and its earlier steps go into the summary, and the latest steps
stay as they are.

It compacts rarely and in big pieces, down to the tail share, so the cached
prompt prefix holds for many steps in between. When the latest steps alone are
past the line, nothing more can be cut: a warning is logged, the call goes as
it is, and the next try waits until the prompt has grown by another tail's
worth. A summary call that fails between steps is logged and the run goes on
without it, since the prompt is past the line but still inside the window.
The token and cost caps are checked again after the summary call.

Nested runs (subagents) compact too, the same way: when they start or
re-enter, and between their steps. Each compacts its own stream, against its
own model's window, and its summary is stored in that stream, so the parent's
history never sees it. The summary call is billed to the parent run, on the
nested run's own bill line (its `agentId` and `agentName`), and the
`CONTEXT_COMPACTED` entry carries its `agentId`. If the summary call fails, the
nested run logs a warning and goes on with its whole history.

The summary is sent as a user turn that starts "Summary of the conversation so
far". It is not a system message, because some providers refuse those among the
messages and some leave them out. Anthropic and Google also refuse a message
list that opens on the model's own turn.

When the kept tail has no user turn, the summary also keeps the latest user
turn word for word (as `userTurn` in the stored summary), and sends it right
after the summary text under "The user's latest request, word for word". So
exact words, links and copy in the request are not lost to the summarizer's
retelling, however many times the run compacts. A nested run keeps its brief
the same way. Two limits: a user turn larger than the tail share is not kept
(it is what made the prompt too big), and once a newer user turn follows, the
kept one is no longer shown, since it is no longer the latest request.

| Setting | Default | Meaning |
| :--- | :--- | :--- |
| `contextCeilingTokens` | 265000 | Universal ceiling |
| `contextOutputReserveTokens` | 16000 | Held back for the completion |
| `compactionTrigger` | 0.8 | Compact past this share of budget |
| `contextTailShare` | 0.25 | Share kept verbatim |
| `compactionModel` | gpt-4o-mini | Registry key of the model that writes the summary |
| `keepImageTurns` | 0 | Images stay in the prompt for the latest this many user turns; 0 keeps all |

### Images

An image costs the same tokens on every step it stays in the prompt, and a
user's attachment stays in the history for good. With `keepImageTurns: 1`,
only the images of the latest user turn go to the model; each older one goes
as a line of text with its link, "[An image from an earlier turn, not shown
again: https://…]". A `data:` URL is the image itself, so its line leaves the
data out. A detached job's result, stored on a user row, does not count as a
user turn. Only the prompt changes: the stored turns, and what clients show,
keep their images.

```ts
config: { keepImageTurns: 1 } // Go: AgentConfig{KeepImageTurns: 1}
```

Every agent has the built-in `view_image` tool, the main agent and each
subagent alike, with nothing to set up, so it can look at an older image again
when it needs to. It takes the link from the line, and the image is shown on
the model's next call only, as a user turn added to that one prompt and never
stored. If the run stops before that call, the image shows on the first call of
the next run. It opens images a user attached anywhere in the thread.

To open other links your app vouches for, such as images it made, give the
agent its own `view_image` with `allow` (Go: `ViewImageOptions.Allow`). It
takes the place of the default one, and the agent's subagents use it too. An
`activeTools` list (TS) cannot hide it: `view_image` is added to the list.

```ts
tools: { ...runtime.builtinTools(['view_image'], {
  viewImage: { allow: (url) => url.startsWith('https://assets.example/') },
}) }
```

The estimate counts each image as 1,600 tokens (`IMAGE_TOKEN_ESTIMATE`, Go:
`ImageTokenEstimate`), about the most Claude bills for one, rather than the
length of its link or data. A short link no longer looks free, and a `data:`
URL no longer looks like a book.

The summary is written by a cheap model, and that model is resolved through
your own `resolveModel` — so a registry that has never heard of `gpt-4o-mini`
must name its own, or the first thread to outgrow its window fails:

```ts
config: { compactionModel: 'claude-haiku' }
```

The call is billed like any other, under `kind: 'compaction'`, so what the
platform's own housekeeping costs is visible on its own (see
[Cost and pricing](./cost-and-pricing.md)). It is billed to the run it served,
so it is on that run's bill and counts toward its cost cap, and a stop cancels
it like any other call of the run.

The summary is persisted as a `system` message and a `CONTEXT_COMPACTED` entry
is added to the thread record. Reading current load:

```ts
const usage = await runtime.getThreadUsage(threadId);
usage.context; // { usedTokens, budgetTokens, compactAtTokens, messages }
```

### When the provider says the prompt is too long

The estimate is rough, so a provider can still refuse a prompt the platform
thought would fit ("prompt is too long", `context_length_exceeded`, …). The
run does not fail on it: the thread is compacted at once, keeping the latest
user turn and what came after verbatim if that fits the tail share (else only
the latest step), and the run goes on from the steps it already
saved. This happens once per segment; a second refusal fails the step like
any other error. `isContextOverflow(err)` (Go: `core.IsContextOverflow`) is
the check.

### Compacting on request

`compactThread` (Go: `CompactThread`) summarizes a thread now, whatever its
size, for a `/compact` command. The latest user turn and what came after stay
as they are when they fit the tail share; otherwise only the latest step does.
It
is refused while a run is queued or running, and the summary call is recorded
without a run.

```ts
const { compacted, reason } = await runtime.compactThread(threadId, state);
```

### A history larger than the summarizer

A thread that was never compacted can be larger than the compaction model's
own window. The older history then goes in parts of half that window, each
summarized on its own billed call, and the parts are merged the same way
until one summary is left. A single message larger than a part keeps its
start and end.

## Prompt caching

On by default. The engine stamps cache breakpoints on the stable prefix of the
prompt, so a provider that supports marking serves the prefix from its cache.

```ts
config: { promptCaching: true }
```

Three details worth knowing, because each was a bug before it was a feature:

- **The system prompt is part of the cached prefix.** In TypeScript it is
  carried as a stamped message, because the SDK's `instructions` string cannot
  hold a breakpoint. In Go it goes as goai's `System` string, and the breakpoint
  on the last message covers everything before it. To let Claude share the
  tools and the prompt between threads too, pass `goai.WithPromptCaching(true)`
  in the agent's `Options`. Use it for Claude only: most other providers print a
  warning on every call.
- **Nested runs are stamped too.** A child re-sends its whole brief and history
  on every step, which is exactly the shape caching rewards.
- **OpenAI models ignore the markers** and cache automatically at ≥1024 prompt
  tokens. The markers are for providers that require them, Anthropic in
  particular.

Turning it off (`promptCaching: false`) sends no breakpoints. In TypeScript the
system prompt then goes as the SDK's plain `instructions` parameter.

A system message that `prepareStep` (Go: `PrepareStep`) adds does not stay one,
for the same reason as the summary. It goes as a user message, in its place, and
opens with "(A note from the app, not from the user.)". Rules the
model must follow belong in the system prompt.

## Token attribution

One usage row per **model call** — a step of the main run, a step of a nested
run, a compaction pass — totalled per thread:

```ts
const { tokens } = await runtime.getThreadUsage(threadId);
// { inputTokens, cachedInputTokens, outputTokens, totalTokens,
//   costMicros, currency, unpriced, lines }
```

The money is there too once a pricer is configured, and `lines` breaks the
same spend down by agent and model. See [Cost and pricing](./cost-and-pricing.md).

### The part that bites

Providers disagree about what the prompt count means, and getting it wrong
doubles the bill:

| Provider | Reports | So input is |
| :--- | :--- | :--- |
| OpenAI | `promptTokens` **includes** the cached ones | `promptTokens − cached` |
| Anthropic | `cacheReadInputTokens` sits **alongside** input | as reported |

The library handles both. `totalTokens` is always `input + cached + output`,
worked out by the library rather than taken from the provider, whose own total
does not mean the same thing everywhere (Anthropic's leaves the cache reads
out).

Cache hits are reported **only** in provider metadata — the SDK's `usage` object
has no field for them. Any code that attributes spend from `usage` alone reports
zero cache hits for ever and books every cached prompt at full price.

## Budgets

```ts
await chat.run({ prompt: 'hi', tokenBudget: 50_000 });
```

Order: run input → agent spec → `config.tokenBudget`. Undefined means unbounded
apart from `maxSteps`. Spend is checked between steps against a ledger shared
with nested runs. The ledger counts the **whole run**: each segment starts from
what the run already spent (before a park, before a retry, and the
platform's compaction calls), so a run that parks three times does not get
three budgets.

There is a money cap in the same shape, once a pricer is configured:

```ts
await chat.run({ prompt: 'hi', costBudgetMicros: 250_000 }); // about $0.25
```

Same rules, same place, and `COST_BUDGET_EXHAUSTED` in place of
`TOKEN_BUDGET_EXHAUSTED`. See [Cost and pricing](./cost-and-pricing.md).

## Billing gates

Reject a run before it costs anything:

```ts
config: {
  billingPreCheck: async ({ threadId, state, publishEvent }) => {
    const org = await orgById(state.orgId);
    if (org.credits > 0) return { ok: true };
    await publishEvent('CREDIT_LIMIT', { resetAt: org.periodEndsAt }, { durable: true });
    return { ok: false, error: 'Out of credits' };
  },
}
```

A rejected run writes no message and returns `accepted: false` with your
error. It does publish: your own event, if the check sent one, and the
platform's `RUN_REFUSED` with the error, so the chat can show the refusal
where the user is looking rather than only in an HTTP response. A refusal
when the user sends is live only, so a user who keeps pressing Send does not
grow the thread; a refusal at pickup belongs to a run and is kept in the
thread record. Your own event is kept only with `{ durable: true }`, as above.

Mid-run, the budget is the credit check. When the run's cumulative spend
crosses `tokenBudget` between steps, the platform publishes
`TOKEN_BUDGET_EXHAUSTED` (`tokensUsed`, `tokenBudget`, `agentId`) and then
finalizes with `stopReason: 'token_budget'`. To decide this yourself, give
`setupAgentCore` a `checkTokenBudgetExhausted`; see
[Your own budget checks](./cost-and-pricing.md#your-own-budget-checks).

With a pricer configured you can cap the number the account actually cares
about instead of deriving a token budget from it: pass the remaining credit as
`costBudgetMicros` and the run stops on `COST_BUDGET_EXHAUSTED` /
`stopReason: 'cost_budget'`.
