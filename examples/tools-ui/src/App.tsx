import { useCallback, useEffect, useState } from 'react';
import {
  formatCost, useAgentThread,
  type BackgroundJob, type EntryPart, type PendingInput, type QueuedMessage, type ReturnedMessage,
} from 'use-agentenkit';

/** What the server says about itself at /api/info: the one thing that
 *  differs between the four tool examples. */
interface Info {
  title: string;
  subtitle: string;
  /** The built-in tools this server gave its agent. */
  tools: string[];
  /** Prompts to try, shown on an empty thread. */
  prompts: string[];
  /** Setup notes: a missing key, the sandbox in use. */
  notes: string[];
  runtime: 'ts' | 'go';
}

const stateLabel: Record<string, string> = {
  IDLE: 'idle', QUEUED: 'queued', RUNNING: 'running', WAITING_FOR_INPUT: 'waiting for you',
  CANCELLED: 'stopped', COMPLETED: 'done', FAILED: 'failed',
};

type ToolCall = Extract<EntryPart, { type: 'tool-call' }>;

export function App() {
  const [info, setInfo] = useState<Info | null>(null);
  // What a sandbox command printed, live, by tool call: bash and
  // code_execution send it as tool.output events while they run. Live only,
  // so a reload shows the result, not this.
  const [liveOutput, setLiveOutput] = useState<Record<string, string>>({});
  const onCustom = useCallback((name: string, value: unknown) => {
    if (name !== 'tool.output') return;
    const { toolCallId, text } = value as { toolCallId?: string; text?: string };
    if (!toolCallId || !text) return;
    setLiveOutput((prev) => ({ ...prev, [toolCallId]: ((prev[toolCallId] ?? '') + text).slice(-4_000) }));
  }, []);
  // What a send does while a run works: wait for the end of the step
  // (queue) or cut the step (interrupt). Either way the run gets it.
  const [whenBusy, setWhenBusy] = useState<'queue' | 'interrupt'>('queue');
  const {
    threadId, entries, agentState, activity, historyLoading, pendingInputs, threads, usage, error,
    queuedMessages, returnedMessages, backgroundJobs,
    selectThread, deleteThread, newThread, run, stop, respondToInput, cancelQueued, dismissReturned,
  } = useAgentThread({ onCustom, whenBusy });
  const [prompt, setPrompt] = useState('');

  useEffect(() => {
    void fetch('/api/info').then((r) => r.json()).then(setInfo).catch(() => undefined);
  }, []);
  useEffect(() => {
    if (info) document.title = info.title;
  }, [info]);

  const running = agentState === 'QUEUED' || agentState === 'RUNNING' || agentState === 'WAITING_FOR_INPUT';
  // While a run works, run() sends the text to that run (see whenBusy).
  const send = (text: string) => {
    if (!text.trim()) return;
    void run(text.trim());
    setPrompt('');
  };
  const cost = formatCost(usage?.tokens);

  return (
    <div className="layout">
      <aside className="sidebar">
        <button type="button" className="new" onClick={() => newThread()}>+ New thread</button>
        <ul>
          {threads.map((t) => (
            <li key={t.id} className={t.id === threadId ? 'active' : ''}>
              <button type="button" onClick={() => selectThread(t.id)}>
                <span className="title">{t.title || 'New thread'}</span>
                <span className="meta">{stateLabel[t.state] ?? t.state.toLowerCase()}</span>
              </button>
              <button type="button" className="delete" aria-label="Delete thread" onClick={() => void deleteThread(t.id)}>×</button>
            </li>
          ))}
        </ul>
      </aside>

      <main>
        <header>
          <div>
            <h1>{info?.title ?? 'agentenkit tools'}</h1>
            {info && <p className="subtitle">{info.subtitle}</p>}
          </div>
          <div className="header-meta">
            {info && <span className="runtime">{info.runtime === 'go' ? 'Go' : 'TypeScript'}</span>}
            {cost && <span className="cost" title="This thread's spend">{cost}</span>}
          </div>
        </header>
        {info && (
          <div className="tools">
            {info.tools.map((t) => <code key={t}>{t}</code>)}
            {info.notes.map((n) => <span key={n} className="note">{n}</span>)}
          </div>
        )}

        <section className="thread">
          {entries.length === 0 && !historyLoading && (
            <div className="empty">
              <p>Try one of these:</p>
              {(info?.prompts ?? []).map((p) => (
                <button key={p} type="button" className="suggestion" onClick={() => send(p)} disabled={running}>{p}</button>
              ))}
            </div>
          )}
          {entries.map((e) =>
            e.role === 'system' ? (
              // A notice, such as a background job's result. Not typed by you.
              <p key={e.id} className="notice">{e.text}</p>
            ) : e.kind === 'tool' ? (
              <div key={e.id} className="tool-entry">
                {e.parts.filter((p): p is ToolCall => p.type === 'tool-call').map((call) => (
                  <ToolCallView key={call.toolCallId} call={call} live={liveOutput[call.toolCallId]} />
                ))}
              </div>
            ) : e.kind === 'reasoning' ? (
              <details key={e.id} className="thought"><summary>Thinking</summary><p>{e.text}</p></details>
            ) : (
              <div key={e.id} className={`message ${e.role}`}>
                <span className="role">{e.role === 'user' ? 'You' : 'Agent'}</span>
                <div className="bubble">{e.text}</div>
              </div>
            ),
          )}
          {pendingInputs.map((req) => <Approval key={req.toolCallId} req={req} onRespond={respondToInput} />)}
          {running && agentState !== 'WAITING_FOR_INPUT' && <p className="activity">{activity.label}…</p>}
          {error && <p className="error">✕ {error}</p>}
        </section>

        <div className="tray">
          {backgroundJobs.length > 0 && <BackgroundJobs jobs={backgroundJobs} />}
          {returnedMessages.length > 0 && (
            <Returned
              messages={returnedMessages}
              onPutBack={(m) => { setPrompt(m.text); dismissReturned(m.messageId); }}
              onDismiss={(m) => dismissReturned(m.messageId)}
            />
          )}
          {queuedMessages.length > 0 && (
            <Waiting messages={queuedMessages} onCancel={(m) => void cancelQueued(m.messageId)} />
          )}
        </div>

        <form className="composer" onSubmit={(ev) => { ev.preventDefault(); send(prompt); }}>
          <fieldset className="busy-mode">
            <legend>While busy:</legend>
            {(['queue', 'interrupt'] as const).map((mode) => (
              <label key={mode}>
                <input type="radio" name="when-busy" checked={whenBusy === mode} onChange={() => setWhenBusy(mode)} />
                {mode === 'queue' ? 'Queue' : 'Interrupt'}
              </label>
            ))}
          </fieldset>
          <textarea
            value={prompt}
            placeholder={!running ? 'Ask the agent…'
              : whenBusy === 'queue' ? 'Add a message; the run reads it after this step…'
              : 'Add a message; it cuts the step that is running…'}
            rows={2}
            onChange={(ev) => setPrompt(ev.target.value)}
            onKeyDown={(ev) => {
              if (ev.key === 'Enter' && !ev.shiftKey) {
                ev.preventDefault();
                send(prompt);
              }
            }}
          />
          <button type="submit" disabled={!prompt.trim()}>Send</button>
          {running && <button type="button" className="stop" onClick={() => void stop()}>Stop</button>}
        </form>
      </main>
    </div>
  );
}

/** One tool call: its name, what it was sent, what came back, and, while a
 *  sandbox command runs, its output as it comes. */
function ToolCallView({ call, live }: { call: ToolCall; live?: string }) {
  const state = call.state === 'done' ? '✓' : call.state === 'error' ? '✕' : '…';
  return (
    <details className={`tool-call ${call.state}`} open={call.state === 'running'}>
      <summary>
        <span className="tool-state">{state}</span> <code>{call.toolName}</code>
        <span className="tool-args">{summarize(call.args)}</span>
      </summary>
      {live && call.state === 'running' && <pre className="live">{live}</pre>}
      <h4>Input</h4>
      <pre>{JSON.stringify(call.args, null, 2)}</pre>
      {call.result !== undefined && (
        <>
          <h4>Result</h4>
          <pre>{truncate(JSON.stringify(call.result, null, 2), 6_000)}</pre>
        </>
      )}
    </details>
  );
}

function Approval({ req, onRespond }: {
  req: PendingInput;
  onRespond: (toolCallId: string, approved: boolean) => Promise<boolean>;
}) {
  // A tool that parked on work it started (a job) is not a question for the
  // user: whoever finishes the work answers it. Show it as a status.
  if (req.reason !== 'approval') {
    return (
      <div className="notice">
        ⏳ <code>{req.toolName}</code> is running
        {req.detachable ? ': send a message and the run goes on without it' : null}
      </div>
    );
  }
  return (
    <div className="approval">
      <p>
        ⏸ <code>{req.toolName}</code> waits for your approval
        {req.agentName ? <> (asked by <strong>{req.agentName}</strong>)</> : null}
      </p>
      <pre>{truncate(JSON.stringify(req.arguments, null, 2), 2_000)}</pre>
      <div className="row">
        <button type="button" className="approve" onClick={() => void onRespond(req.toolCallId, true)}>Approve</button>
        <button type="button" className="deny" onClick={() => void onRespond(req.toolCallId, false)}>Deny</button>
      </div>
    </div>
  );
}

/** Messages sent while the run works, that it has not read yet. */
function Waiting({ messages, onCancel }: {
  messages: QueuedMessage[];
  onCancel: (m: QueuedMessage) => void;
}) {
  return (
    <div className="panel">
      <h4>Waiting</h4>
      <ul>
        {messages.map((m) => (
          <li key={m.messageId}>
            <span className="text">{m.text}</span>
            <span className="tag">{m.status === 'sending' ? 'sending…' : 'waiting'}{m.mode === 'interrupt' ? ' · interrupt' : ''}</span>
            {/* A message still on its way has no server id yet, so it cannot be cancelled. */}
            <button type="button" onClick={() => onCancel(m)} disabled={m.status === 'sending'}>Cancel</button>
          </li>
        ))}
      </ul>
    </div>
  );
}

/** Messages a run never read, because it stopped or failed. */
function Returned({ messages, onPutBack, onDismiss }: {
  messages: ReturnedMessage[];
  onPutBack: (m: ReturnedMessage) => void;
  onDismiss: (m: ReturnedMessage) => void;
}) {
  return (
    <div className="panel returned">
      <h4>Returned</h4>
      <ul>
        {messages.map((m) => (
          <li key={m.messageId}>
            <span className="text">{m.text}</span>
            <span className="tag">{m.reason}</span>
            <button type="button" onClick={() => onPutBack(m)}>Put back</button>
            <button type="button" onClick={() => onDismiss(m)}>Dismiss</button>
          </li>
        ))}
      </ul>
    </div>
  );
}

const jobStatus: Record<BackgroundJob['status'], string> = {
  running: 'running', finished: 'finished', denied: 'denied', timed_out: 'timed out',
};

/** Tools that stepped aside so the run could go on. Their results come
 *  later as notices in the thread. */
function BackgroundJobs({ jobs }: { jobs: BackgroundJob[] }) {
  // Tick once a second while a job runs, so "time left" counts down.
  const [now, setNow] = useState(Date.now());
  const anyRunning = jobs.some((j) => j.status === 'running' && j.expiresAt);
  useEffect(() => {
    if (!anyRunning) return;
    const timer = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(timer);
  }, [anyRunning]);
  return (
    <div className="panel">
      <h4>Background jobs</h4>
      <ul>
        {jobs.map((j) => (
          <li key={j.toolCallId}>
            <code>{j.toolName}</code>
            <span className={`tag ${j.status}`}>{jobStatus[j.status] ?? j.status}</span>
            {j.status === 'running' && j.expiresAt && <span className="tag">{timeLeft(j.expiresAt, now)}</span>}
          </li>
        ))}
      </ul>
    </div>
  );
}

/** "4m 12s left", or "expired" once the time has passed. */
function timeLeft(expiresAt: string, now: number): string {
  const ms = Date.parse(expiresAt) - now;
  if (Number.isNaN(ms)) return '';
  if (ms <= 0) return 'expired';
  const s = Math.ceil(ms / 1_000);
  const h = Math.floor(s / 3_600);
  const m = Math.floor((s % 3_600) / 60);
  return `${h ? `${h}h ` : ''}${h || m ? `${m}m ` : ''}${s % 60}s left`;
}

/** The one input a reader wants to see in the collapsed line. */
function summarize(args: unknown): string {
  const a = (args ?? {}) as Record<string, unknown>;
  // text_editor: "view notes.txt"
  if (typeof a.path === 'string' && typeof a.command === 'string') return `${a.command} ${a.path}`;
  const text = a.query ?? a.command ?? a.url ?? a.id ?? a.path ?? a.code;
  return typeof text === 'string' ? truncate(text.split('\n')[0]!, 80) : '';
}

function truncate(s: string, n: number): string {
  return s.length > n ? `${s.slice(0, n)}…` : s;
}
