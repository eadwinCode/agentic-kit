# Web tools, in Go

The built-in `web_search` and `web_fetch` tools, plus one fake slow job, `render_report`, to try run steering. The agent searches the web, opens results by their id, and has a small model read a page and answer a question about it, so a long page never fills the main context. Subagents search on their own, billed to the same run.

It is one small app with nothing else to stand up: SQLite on disk, a queue in
the same process, and the shared page from [`tools-ui`](../tools-ui). The
setup is in [`main.go`](./main.go) (the routes are in [`server.go`](./server.go)). The same app in TypeScript is
[`web-tools-ts`](../web-tools-ts), on the same page.

## Run it

You need:

- `OPENAI_API_KEY`
- `BRAVE_API_KEY` or `JINA_API_KEY` for search. Without one the agent can still read pages, but not search.

Put them in `.env` here (see [`.env.example`](./.env.example)), or in the
repository's root `.env`, which the app reads too.

```bash
bun install                               # once, at the repository root
bun run --cwd examples/tools-ui build     # once: the page
cd examples/web-tools-go && go run .
```

Then open http://localhost:3102.

It listens on this machine only (`127.0.0.1`). `ADDR=:3102` opens it to your
network, but there is no login: anyone who can reach it can spend your keys
on searches and model calls.

## Try these

| Prompt | What it shows |
| :--- | :--- |
| *What is the latest version of the MCP spec? Cite the page.* | `web_search`, then `web_fetch` on a result id with a prompt |
| *Summarise https://en.wikipedia.org/wiki/Ada_Lovelace in three sentences.* | `web_fetch` on a URL |
| *Compare the three biggest vector databases, one subagent each.* | subagents that search and read on their own |
| *Render a report on solar power, then tell me a joke while it runs.* | a slow job that steps aside when you send a message (see below) |

Open a tool call to see what it was sent and what came back. The header shows
what the thread has cost. See [Web tools](../../docs/web-tools.md).

## Try steering

`render_report` is a fake slow job. It starts a timer in the server (20
seconds unless you ask for another time, 5 to 120) and parks the run on it.
The worker is free while it waits. When the timer fires, the server answers
the park with `{"status": "done", "report": "The report on <topic> is done: ...", "jobId": "..."}`, and
that is the tool's result.

The park is *detachable*. If you send a message while it waits, the run does
not wait with it:

1. Ask: *Render a report on solar power, then tell me a joke while it runs.*
2. While the job runs, send another message, for example *What is 2 + 2?*
3. The run answers you at once. The report call shows as still running.
4. When the timer fires, the report arrives as a notice, and the model reads it.

If you send nothing, the run just waits and goes on once the report is ready.
The timer lives in the server, so a restart loses it: the job then times out
a minute after it should have finished.

You need `OPENAI_API_KEY` for this too: the app has no fake model, so with no
key it does not start. See [Run steering](../../docs/steering.md#detached-parks).
