# tools-ui

The one page the four tool examples share:
[web-tools-ts](../web-tools-ts), [web-tools-go](../web-tools-go),
[sandbox-tools-ts](../sandbox-tools-ts) and [sandbox-tools-go](../sandbox-tools-go).
The two Flow examples, [flow-queue-ts](../flow-queue-ts) and
[flow-queue-go](../flow-queue-go), use it too.

It is a chat over [`use-agentenkit`](../../packages/use-agentenkit): threads,
each tool call with its input and result, a command's output as it runs,
approval cards, and what the thread has cost. The server says what it is at
`/api/info` (a title, its tools, prompts to try, setup notes), so the same
build serves all four.

```bash
bun run --cwd examples/tools-ui build   # once; the servers serve dist/
```

To try steering, send a long task (say, a search with several steps), then
type again while it works. The "While busy" switch under the input picks what
happens: **Queue** waits for the end of the current step, **Interrupt** cuts
that step. Your message shows under "Waiting" until the run reads it, and you
can cancel it there. If you stop the run first, it moves to "Returned", where
"Put back" puts the text back in the input. A tool that steps aside so the run
can go on shows under "Background jobs", and its result comes later as a grey
notice line in the thread.

To work on the page itself, run an example, then `bun run dev` here: Vite
serves the page on http://localhost:5174 and forwards `/api` to the example on
`API` (default `http://localhost:3101`, web-tools-ts).
