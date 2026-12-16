'use client';

import { useCallback, useEffect, useState } from 'react';
import { SessionPane } from './session-pane';
import {
  formatCost,
  useAgentThread,
  type PendingInput,
  type SubagentStatus,
  type ThreadUsage,
} from 'use-agentenkit';

const stateLabel: Record<string, string> = {
  IDLE: 'idle',
  RUNNING: 'running…',
  WAITING_FOR_INPUT: 'waiting for your approval',
  CANCELLED: 'stopped',
  COMPLETED: 'completed',
  FAILED: 'failed',
};

export default function Page() {
  const {
    threadId,
    entries,
    agentState,
    activity,
    historyLoading,
    pendingInputs,
    subagents,
    threads,
    threadsLoading,
    usage,
    connection,
    error,
    selectThread,
    deleteThread,
    newThread,
    run,
    stop,
    respondToInput,
    sessions,
    loadSessions,
    stopSession,
    answerSession,
  } = useAgentThread({ onCustom: useCallback((name: string, value: unknown) => onToolOutput(name, value), []) });
  const [prompt, setPrompt] = useState('');
  // The session open in the side pane, by its thread id.
  const [openSession, setOpenSession] = useState<string | null>(null);
  const shownSession = sessions.find((s) => s.threadId === openSession);
  // Nothing on this thread says a session now waits on an approval, so the
  // list is re-read every few seconds while any session is live.
  const liveSessions = sessions.some((s) => s.state === 'running' || s.state === 'waiting');
  useEffect(() => {
    if (!liveSessions) return;
    const t = setInterval(() => void loadSessions(), 4000);
    return () => clearInterval(t);
  }, [liveSessions, loadSessions]);
  // What a sandbox command printed, live, by tool call: the built-in bash and
  // code_execution tools send it as tool.output events while they run. Live
  // only, so a reload shows the result, not this.
  const [liveOutput, setLiveOutput] = useState<Record<string, string>>({});
  function onToolOutput(name: string, value: unknown) {
    if (name !== 'tool.output') return;
    const { toolCallId, text } = value as { toolCallId?: string; text?: string };
    if (!toolCallId || !text) return;
    setLiveOutput((prev) => ({ ...prev, [toolCallId]: ((prev[toolCallId] ?? '') + text).slice(-4_000) }));
  }
  // The message being edited, and its working text. Editing is a resend: the
  // turn and everything after it is replaced (§5.1).
  const [editing, setEditing] = useState<{ id: string; text: string } | null>(null);
  // Subagent cards a user has toggled by hand; anything absent falls back to
  // the default for its state.
  const [openAgents, setOpenAgents] = useState<Record<string, boolean>>({});
  // Same for thought blocks.
  const [openThoughts, setOpenThoughts] = useState<Record<string, boolean>>({});
  // One button, two jobs: while a run is live it stops; otherwise it sends.
  const running =
    agentState === 'QUEUED' || agentState === 'RUNNING' || agentState === 'WAITING_FOR_INPUT';
  const waiting = agentState === 'WAITING_FOR_INPUT';
  const canSend = !historyLoading && !running && prompt.trim().length > 0;

  // A thought is still being written while it is the newest entry of a live
  // run — once the answer starts, another entry follows it.
  const lastEntry = entries.at(-1);
  const streamingThoughtId =
    running && lastEntry?.kind === 'reasoning' ? lastEntry.id : undefined;
  // Open while it streams, folded once it is done — unless the user said
  // otherwise for that particular block.
  const thoughtOpen = (id: string) => openThoughts[id] ?? id === streamingThoughtId;

  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    if (!canSend) return;
    void run(prompt.trim());
    setPrompt('');
  };

  const submitEdit = (e: React.FormEvent) => {
    e.preventDefault();
    if (!editing || running || !editing.text.trim()) return;
    void run(editing.text.trim(), { editMessageId: editing.id });
    setEditing(null);
  };

  return (
    <div className="app-shell">
      <aside className="thread-sidebar" aria-label="Conversation threads">
        <div className="thread-sidebar-head">
          <strong>Threads</strong>
          <button type="button" className="new-thread" onClick={newThread}>
            + New
          </button>
          <a className="admin-link" href="/admin" title="Runs, steps and timings (§2.9)">
            ◴
          </a>
        </div>
        <nav className="thread-list">
          {threadsLoading && threads.length === 0 && (
            <span className="thread-list-empty">Loading threads…</span>
          )}
          {!threadsLoading && threads.length === 0 && (
            <span className="thread-list-empty">No threads yet.</span>
          )}
          {threads.map((thread) => (
            <div key={thread.id} className="thread-option-row">
              <button
                type="button"
                className={`thread-option ${thread.id === threadId ? 'active' : ''}`}
                onClick={() => selectThread(thread.id)}
                aria-current={thread.id === threadId ? 'page' : undefined}
              >
                <span className="thread-option-title">{thread.title || 'New Thread'}</span>
                <span className="thread-option-meta">
                  <span
                    className={`thread-status ${thread.state.toLowerCase()}`}
                    aria-label={`Status: ${stateLabel[thread.state] ?? thread.state.toLowerCase()}`}
                  >
                    <span className="thread-status-dot" aria-hidden="true" />
                    {stateLabel[thread.state] ?? thread.state.toLowerCase()}
                  </span>
                  <time dateTime={thread.updatedAt}>{formatRelativeDate(thread.updatedAt)}</time>
                </span>
              </button>
              <button
                type="button"
                className="thread-delete"
                title="Delete thread (cascades messages, events, usage)"
                onClick={() => void deleteThread(thread.id)}
              >
                ×
              </button>
            </div>
          ))}
        </nav>
      </aside>

      <main>
      <header>
        <h1>
          <span className={`dot ${agentState.toLowerCase()}`} /> agentenkit example
        </h1>
        <p className="hint">
          {threadId ? (
            <>
              thread <code>{threadId}</code> · {stateLabel[agentState]} · open this page in a
              second tab — it stays in sync (§2.2)
            </>
          ) : (
            <>type a prompt and send — execution is queue-dispatched and survives disconnects (§2.1)</>
          )}
        </p>
        {usage && <UsageBar usage={usage} />}
      </header>

      {(threadId || activity.phase !== 'idle') && (
        <section className={`activity ${activity.phase}`} aria-live="polite">
          <span className="activity-mark" aria-hidden="true" />
          <div>
            <strong>{activity.label}</strong>
            {activity.detail && <span>{activity.detail}</span>}
          </div>
        </section>
      )}
      {/* A send that did not go through leaves the thread as it was, and says why here. */}
      {error && <p className="send-error" role="alert">{error}</p>}
      {threadId && (connection === 'reconnecting' || connection === 'closed') && (
        <p className="connection" aria-live="polite">Reconnecting to the live stream…</p>
      )}

      <section className="thread">
        {entries.length === 0 && (
          <p className="empty">{historyLoading ? 'Loading previous messages…' : 'No messages yet.'}</p>
        )}
        {entries.map((e) =>
          e.kind === 'reasoning' ? (
            <ThoughtBlock
              key={e.id}
              text={e.text}
              streaming={e.id === streamingThoughtId}
              open={openThoughts[e.id]}
              onToggle={() =>
                setOpenThoughts((prev) => ({ ...prev, [e.id]: !thoughtOpen(e.id) }))
              }
              isOpen={thoughtOpen(e.id)}
            />
          ) : e.kind === 'tool' ? (
            <div key={e.id}>
              <p className="tool">{e.text}</p>
              {e.parts.map((p) =>
                p.type === 'tool-call' && liveOutput[p.toolCallId] ? (
                  <pre key={p.toolCallId} className="tool-output">
                    {liveOutput[p.toolCallId]}
                  </pre>
                ) : null,
              )}
            </div>
          ) : (
            <div key={e.id} className={`message ${e.role}`}>
              <span className="message-role">{e.session ? `Session · ${e.session}` : e.role === 'user' ? 'You' : 'Agent'}</span>
              {editing?.id === e.id ? (
                <form className="bubble editing" onSubmit={submitEdit}>
                  <textarea
                    value={editing.text}
                    autoFocus
                    rows={Math.min(8, editing.text.split('\n').length + 1)}
                    onChange={(ev) => setEditing({ id: e.id, text: ev.target.value })}
                    onKeyDown={(ev) => {
                      if (ev.key === 'Escape') setEditing(null);
                      if (ev.key === 'Enter' && !ev.shiftKey) {
                        ev.preventDefault();
                        submitEdit(ev);
                      }
                    }}
                  />
                  <div className="edit-actions">
                    <span className="edit-note">replaces everything below</span>
                    <button type="button" onClick={() => setEditing(null)}>
                      Cancel
                    </button>
                    <button type="submit" className="send" disabled={!editing.text.trim()}>
                      Resend
                    </button>
                  </div>
                </form>
              ) : (
                <div className="bubble">
                  {e.text}
                  {e.role === 'user' && !e.id.startsWith('optimistic:') && (
                    <button
                      type="button"
                      className="edit-message"
                      title={running ? 'Stop the run to edit' : 'Edit and resend'}
                      aria-label="Edit this message and resend"
                      disabled={running}
                      onClick={() => setEditing({ id: e.id, text: e.text })}
                    >
                      ✎
                    </button>
                  )}
                </div>
              )}
            </div>
          ),
        )}

        {waiting && pendingInputs.length > 1 && (
          <p className="hitl-count">
            {pendingInputs.length} approvals open — the run continues once every one is
            answered (§2.7)
          </p>
        )}

        {/* A nested run's approval belongs to the agent that raised it, so it
            renders inside that agent's card rather than floating free (§2.7).
            A child that is no longer running is dropped entirely: whatever it
            produced — a result, or the reason it failed — has already been
            reported to the agent that delegated it and is in the transcript,
            so the card would only say it twice. */}
        {subagents
          .filter((s) => s.status === 'RUNNING' || s.status === 'WAITING_FOR_INPUT')
          .map((s) => {
            // Working children stay folded; anything needing attention opens.
            const open = openAgents[s.agentId] ?? s.status !== 'RUNNING';
            const asks = waiting
              ? pendingInputs.filter((req) => req.agentId === s.agentId)
              : [];
            return (
              <div key={s.agentId} className={`subagent ${s.status.toLowerCase()}`}>
                <button
                  type="button"
                  className="subagent-head"
                  aria-expanded={open}
                  onClick={() =>
                    setOpenAgents((prev) => ({ ...prev, [s.agentId]: !open }))
                  }
                >
                  <span className="subagent-caret" aria-hidden="true">
                    {open ? '▾' : '▸'}
                  </span>
                  {s.name}
                  {s.depth > 1 && <span className="subagent-depth">depth {s.depth}</span>}
                  <span className={`dot ${s.status.toLowerCase()}`} />
                  {subagentLabel[s.status]}
                </button>
                {open && s.text && <pre>{s.text}</pre>}
                {open && s.error && <p className="subagent-error">✕ {s.error}</p>}
                {/* Always shown: a decision you cannot see is one you cannot make. */}
                {asks.map((req) => (
                  <Approval key={req.toolCallId} req={req} onRespond={respondToInput} />
                ))}
              </div>
            );
          })}

        {/* Sessions: agent runs on their own sub-threads. Open one to see
            its messages, its own subagents and its approvals. */}
        {sessions.length > 0 && (
          <div className="sessions">
            <div className="sessions-head">
              <span className="usage-label">Sessions</span>
              <button type="button" onClick={() => void loadSessions()}>Refresh</button>
            </div>
            {sessions.map((s) => (
              <div key={s.threadId} className={`session-card ${s.state}${s.threadId === openSession ? ' active' : ''}`}>
                <button type="button" className="session-open" onClick={() => setOpenSession(s.threadId)}>
                  <span className={`dot ${s.state}`} />
                  <strong>{s.name}</strong>
                  <span className={`session-state ${s.state}`}>{s.state}</span>
                  {s.approvals?.length ? <span className="session-asks">{s.approvals.length} approval{s.approvals.length > 1 ? 's' : ''}</span> : null}
                  <span className="session-go">open ›</span>
                </button>
                {s.error && <p className="subagent-error">✕ {s.error}</p>}
                {s.approvals?.map((a) => (
                  <div key={a.toolCallId} className="row session-ask">
                    <span>wants <code>{a.toolName}</code></span>
                    <button type="button" className="approve" onClick={() => void answerSession(s.threadId, a.toolCallId, true)}>Approve</button>
                    <button type="button" className="deny" onClick={() => void answerSession(s.threadId, a.toolCallId, false)}>Deny</button>
                  </div>
                ))}
                {(s.state === 'running' || s.state === 'waiting') && (
                  <button type="button" className="session-stop" onClick={() => void stopSession(s.threadId)}>Stop</button>
                )}
              </div>
            ))}
          </div>
        )}

        {/* Approvals the MAIN agent raised have no subagent to sit under. */}
        {waiting &&
          pendingInputs
            // A tool waiting on a session or a job asks no one: it shows in
            // the Sessions panel, not as an approval card.
            .filter((req) => !req.agentId && (!req.reason || req.reason === 'approval'))
            .map((req) => (
              <Approval key={req.toolCallId} req={req} onRespond={respondToInput} />
            ))}
      </section>

      <form className="composer" onSubmit={submit}>
        <input
          value={prompt}
          onChange={(e) => setPrompt(e.target.value)}
          placeholder={
            historyLoading
              ? 'loading conversation…'
              : running
                ? 'stop the run to send this…'
                : 'Ask the agent something…'
          }
          disabled={historyLoading}
        />
        <button
          type={running ? 'button' : 'submit'}
          className={`composer-action ${running ? 'stop' : 'send'}`}
          onClick={running ? () => void stop() : undefined}
          disabled={!running && !canSend}
          title={running ? 'Stop this run' : 'Send'}
          aria-label={running ? 'Stop this run' : 'Send message'}
        >
          <span aria-hidden="true">{running ? '■' : '↑'}</span>
        </button>
      </form>
      </main>
      {shownSession && (
        <SessionPane key={shownSession.threadId} session={shownSession} onClose={() => setOpenSession(null)} />
      )}
    </div>
  );
}

const subagentLabel: Record<SubagentStatus, string> = {
  RUNNING: 'working',
  WAITING_FOR_INPUT: 'waiting for you',
  COMPLETED: 'done',
  FAILED: 'failed',
  CANCELLED: 'stopped',
};

/** One approval, rendered wherever the agent that raised it lives (§2.5). */
function Approval({
  req,
  onRespond,
}: {
  req: PendingInput;
  onRespond: (toolCallId: string, approved: boolean) => void | Promise<unknown>;
}) {
  return (
    <div className="hitl">
      <p>
        ⏸ approval required — <code>{req.toolName}</code>
        {req.agentName ? (
          <>
            {' '}
            asked by <strong>{req.agentName}</strong>
          </>
        ) : (
          ' asked by the main agent'
        )}
      </p>
      <pre>{truncate(JSON.stringify(req.arguments, null, 2), 400)}</pre>
      <div className="row">
        <button className="approve" onClick={() => void onRespond(req.toolCallId, true)}>
          Approve
        </button>
        <button className="deny" onClick={() => void onRespond(req.toolCallId, false)}>
          Deny
        </button>
      </div>
    </div>
  );
}

/** Tokens spent (§4) and how full the next prompt would be (§2.6). The
 *  context numbers are the platform's own estimate, so the bar moves at the
 *  same moment the engine decides to compact. */
function UsageBar({ usage }: { usage: ThreadUsage }) {
  const { tokens, context } = usage;
  const pct = context.budgetTokens
    ? (context.usedTokens / context.budgetTokens) * 100
    : 0;
  const triggerPct = context.budgetTokens
    ? (context.compactAtTokens / context.budgetTokens) * 100
    : 0;
  const near = context.usedTokens >= context.compactAtTokens;

  // What the thread has spent (§4). The runtime prices every model call before
  // it stores the usage row, so this is read straight off the same store the
  // token counts come from. Null when nothing was priced — a server with no
  // pricer configured leaves the slot empty rather than claiming $0.00.
  const cost = formatCost(tokens);

  return (
    <section className="usage" aria-label="Token, cost and context usage">
      <div className="usage-item">
        <span className="usage-label">Tokens</span>
        <strong>{formatTokens(tokens.totalTokens)}</strong>
        <span className="usage-detail">
          {formatTokens(tokens.inputTokens)} in · {formatTokens(tokens.cachedInputTokens)} cached
          · {formatTokens(tokens.outputTokens)} out
        </span>
      </div>

      {cost && (
        <div className="usage-item">
          <span className="usage-label">Cost</span>
          <strong>{cost}</strong>
          <span className="usage-detail">
            {tokens.lines?.length
              ? tokens.lines
                  .map((l) => `${l.agentName ?? 'agent'} · ${l.calls} call${l.calls === 1 ? '' : 's'}`)
                  .join(' · ')
              : 'across every model call'}
            {tokens.unpriced ? ` · ${tokens.unpriced} unpriced` : ''}
          </span>
        </div>
      )}

      <div className={`usage-item ${near ? 'near' : ''}`}>
        <span className="usage-label">Context</span>
        <strong>{pct < 1 && pct > 0 ? '<1' : Math.round(pct)}%</strong>
        <span className="usage-detail">
          {formatTokens(context.usedTokens)} / {formatTokens(context.budgetTokens)} ·{' '}
          {context.messages} msg · compacts at {formatTokens(context.compactAtTokens)}
        </span>
        <div
          className="usage-bar"
          role="progressbar"
          aria-valuenow={Math.round(pct)}
          aria-valuemin={0}
          aria-valuemax={100}
          aria-label={`Context ${Math.round(pct)} percent full`}
        >
          <span className="usage-bar-fill" style={{ width: `${Math.min(100, pct)}%` }} />
          <span
            className="usage-bar-mark"
            style={{ left: `${Math.min(100, triggerPct)}%` }}
            title={`Compaction runs above ${formatTokens(context.compactAtTokens)} tokens`}
          />
        </div>
      </div>
    </section>
  );
}

/** The model's thinking. Shown live while it is being written, then folded to
 *  a single line — it is context for the answer, not the answer. */
function ThoughtBlock({
  text,
  streaming,
  isOpen,
  onToggle,
}: {
  text: string;
  streaming: boolean;
  open: boolean | undefined;
  isOpen: boolean;
  onToggle: () => void;
}) {
  return (
    <div className={`thought${streaming ? ' streaming' : ''}${isOpen ? ' open' : ''}`}>
      <button type="button" className="thought-header" onClick={onToggle}>
        <span className="thought-caret" aria-hidden>
          {isOpen ? '▾' : '▸'}
        </span>
        <span className="thought-title">{streaming ? 'Thinking' : 'Thought'}</span>
        {!isOpen && <span className="thought-peek">{truncate(text.replace(/\s+/g, ' '), 90)}</span>}
      </button>
      {isOpen && <div className="thought-body">{text}</div>}
    </div>
  );
}

function formatTokens(n: number): string {
  return n >= 10_000
    ? new Intl.NumberFormat(undefined, { notation: 'compact', maximumFractionDigits: 1 }).format(n)
    : n.toLocaleString();
}

function truncate(s: string, n = 220): string {
  return s.length > n ? `${s.slice(0, n)}…` : s;
}

function formatRelativeDate(value: string): string {
  const date = new Date(value);
  return Number.isNaN(date.getTime())
    ? ''
    : new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric' }).format(date);
}
