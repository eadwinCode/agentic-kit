"use client";

import { useEffect, useMemo, useState } from "react";
import { useAgentThread, type SessionView } from "use-agentenkit";

const live = (state: string) => state === "running" || state === "waiting";

const endedText: Record<string, string> = {
  completed: "finished",
  failed: "failed",
  cancelled: "was cancelled",
  timed_out: "timed out",
};

/** One session, opened on its own sub-thread. It is a second useAgentThread
 *  bound to the session's thread, so everything the main page shows for a
 *  thread works here too: the session's messages, its own subagents, the
 *  approvals it waits on, stopping it and sending it a message. */
export function SessionPane({
  session,
  onClose,
}: {
  session: SessionView;
  onClose: () => void;
}) {
  const {
    entries,
    agentState,
    activity,
    historyLoading,
    pendingInputs,
    subagents,
    queuedMessages,
    respondToInput,
    run,
    steer,
    stop,
  } = useAgentThread({
    initialThreadId: session.threadId,
    // Not the page's thread: keep it out of the URL and the thread list.
    persistence: false,
    loadThreadsOnMount: false,
    threadsRefreshMs: false,
  });
  const [text, setText] = useState("");
  const [interrupt, setInterrupt] = useState(false);
  const [sendError, setSendError] = useState<string | null>(null);
  // The brief is the first user message; later ones are yours.
  // An old error goes away once the session moves on.
  useEffect(() => setSendError(null), [session.state]);
  const briefId = useMemo(
    () => entries.find((x) => x.role === "user")?.id,
    [entries],
  );
  const running =
    agentState === "QUEUED" ||
    agentState === "RUNNING" ||
    agentState === "WAITING_FOR_INPUT";

  const send = async (e: React.FormEvent) => {
    e.preventDefault();
    const msg = text.trim();
    if (!msg) return;
    setText("");
    setSendError(null);
    // While the session works, the message joins its run. Once it is done,
    // the message starts a new run on the session's thread, so you can keep
    // talking to it. That follow-up is a plain chat: the main agent is not
    // told about it.
    const res = running ? await steer(msg, { interrupt }) : await run(msg);
    if (!res.accepted) {
      // Refused (the session may have just ended): give the text back.
      setText(msg);
      setSendError(
        res.error ?? res.reason ?? "The session did not take this message.",
      );
    }
  };

  return (
    <aside className="session-pane" aria-label={`Session ${session.name}`}>
      <div className="session-pane-head">
        <div>
          <strong>{session.name}</strong>
          <span className={`session-state ${session.state}`}>
            {session.state}
          </span>
          <code className="session-thread">{session.threadId}</code>
        </div>
        <div className="row">
          {running && (
            <button type="button" className="deny" onClick={() => void stop()}>
              Stop
            </button>
          )}
          <button type="button" onClick={onClose} aria-label="Close session">
            ✕
          </button>
        </div>
      </div>

      {running && (
        <p className="session-activity">
          <span className={`dot ${agentState.toLowerCase()}`} />{" "}
          {activity.label}
          {activity.detail ? ` · ${activity.detail}` : ""}
        </p>
      )}

      <div className="session-body">
        {historyLoading && <p className="empty">Loading session…</p>}
        {entries.map((e) =>
          e.kind === "tool" ? (
            <p key={e.id} className="tool">
              {e.text}
            </p>
          ) : e.kind === "reasoning" ? null : (
            <div key={e.id} className={`message ${e.role}`}>
              <span className="message-role">
                {e.role !== "user"
                  ? "Session"
                  : e.id === briefId
                    ? "Brief"
                    : "You"}
              </span>
              <div className="bubble">{e.text}</div>
            </div>
          ),
        )}

        {/* The session's own subagents: a session is a full agent run, so it
            can hand work to subagents like the main agent does. */}
        {subagents.length > 0 && (
          <div className="session-subagents">
            <span className="usage-label">Subagents of this session</span>
            {subagents.map((s) => (
              <details
                key={s.agentId}
                className={`subagent ${s.status.toLowerCase()}`}
                open={s.status !== "COMPLETED"}
              >
                <summary>
                  <span className={`dot ${s.status.toLowerCase()}`} /> {s.name}{" "}
                  · {s.status.toLowerCase()}
                </summary>
                {s.text && <pre>{s.text}</pre>}
                {s.error && <p className="subagent-error">✕ {s.error}</p>}
              </details>
            ))}
          </div>
        )}

        {agentState === "WAITING_FOR_INPUT" &&
          pendingInputs
            .filter((r) => !r.reason || r.reason === "approval")
            .map((r) => (
              <div key={r.toolCallId} className="hitl">
                <p>
                  ⏸ the session asks to run <code>{r.toolName}</code>
                  {r.agentName ? (
                    <>
                      {" "}
                      (its subagent <strong>{r.agentName}</strong>)
                    </>
                  ) : null}
                </p>
                <pre>{JSON.stringify(r.arguments, null, 2).slice(0, 400)}</pre>
                <div className="row">
                  <button
                    className="approve"
                    onClick={() => void respondToInput(r.toolCallId, true)}
                  >
                    Approve
                  </button>
                  <button
                    className="deny"
                    onClick={() => void respondToInput(r.toolCallId, false)}
                  >
                    Deny
                  </button>
                </div>
              </div>
            ))}

        {queuedMessages.map((m) => (
          <p key={m.messageId} className="tool">
            ✉ queued for the session: {m.text}
          </p>
        ))}
      </div>

      {/* The chat box: send the session a message. While it works, the
          message is read at its next step (or now, with interrupt). */}
      {sendError && <p className="session-ended">✕ {sendError}</p>}
      {!live(session.state) && !running && (
        <p className="session-ended">
          This session {endedText[session.state] ?? `ended (${session.state})`}.
          A new message starts a follow-up chat here.
        </p>
      )}
      {
        <form className="session-composer" onSubmit={(e) => void send(e)}>
          <input
            value={text}
            onChange={(e) => {
              setText(e.target.value);
              if (sendError) setSendError(null);
            }}
            placeholder="Message this session…"
          />
          {running && (
            <label title="Cut its current step and read this now">
              <input
                type="checkbox"
                checked={interrupt}
                onChange={(e) => setInterrupt(e.target.checked)}
              />{" "}
              interrupt
            </label>
          )}
          <button type="submit" className="composer-action send" disabled={!text.trim()} aria-label="Send to session" title="Send">
            ↑
          </button>
        </form>
      }
    </aside>
  );
}
