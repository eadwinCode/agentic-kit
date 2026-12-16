package agentenkit_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
)

// sessionAgent is a main agent whose "design" tool hands one section to a
// session, parks on it, and marks the section built when the result comes
// back. results gets every result the tool was resumed with; starts counts
// how many sessions the tool started.
func sessionAgent(h *harness, opts agentenkit.ParkOnSessionOptions, results *[]agentenkit.SessionResult, starts *int, extra ...agentenkit.Tool) *agentenkit.AgentHandle {
	tools := append([]agentenkit.Tool{
		tool("design", func(ctx context.Context, args map[string]any) (string, error) {
			if res, ok := agentenkit.SessionResultFrom(ctx); ok {
				*results = append(*results, res)
				return `{"built":true,"state":"` + res.State + `"}`, nil
			}
			run, _ := agentenkit.ToolRunFromContext(ctx)
			hd, err := run.StartSession(ctx, agentenkit.SessionRequest{
				Name: "hero:design", Instructions: "Build the hero section.",
			})
			if err != nil {
				return "", err
			}
			*starts++
			return "", agentenkit.ParkOnSession(hd, opts)
		}),
	}, extra...)
	return h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o", Tools: tools})
}

func sessionsOf(t *testing.T, h *harness, threadID string) []agentenkit.SessionInfo {
	t.Helper()
	list, err := h.rt.ListSessions(h.ctx, threadID, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	return list
}

// The normal path: the tool starts a session on a new sub-thread and parks;
// the session ends; the same tool call runs again with "completed" and the
// session's text; the main run goes on.
func TestSession_StartParkResume(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}}, // main: start the session
		step{text: "hero built: big headline"},      // the session's answer
		step{text: "section done"},                  // main: after the resume
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "build the page", Model: "team-model"})
	h.drain(t)

	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "main run completed")
	mustEqual(t, starts, 1, "one session started")
	mustEqual(t, len(results), 1, "the tool ran again once")
	res := results[0]
	mustEqual(t, res.State, "completed", "state")
	mustEqual(t, res.Text, "hero built: big headline", "the session's text")

	// The session lives on its own sub-thread, hidden from the thread list.
	if res.ThreadID == ran.ThreadID || res.ThreadID == "" {
		t.Fatalf("session thread = %q", res.ThreadID)
	}
	mustEqual(t, h.thread(t, res.ThreadID).State, agentenkit.StateCompleted, "session completed")
	threads, err := h.rt.ListThreads(h.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, th := range threads {
		if th.ID == res.ThreadID {
			t.Fatal("a session thread must not be in the thread list")
		}
	}
	mustEqual(t, len(threads), 1, "only the main thread is listed")
	// Its access is checked against the main thread.
	for _, id := range []string{res.ThreadID, ran.ThreadID} {
		main, err := h.rt.MainThreadOf(h.ctx, id, nil)
		if err != nil {
			t.Fatal(err)
		}
		mustEqual(t, main, ran.ThreadID, "main thread of "+id)
	}

	// Its run is linked to the main run and runs on the main run's model.
	rec, err := h.rt.Admin.GetRun(h.ctx, res.RunID)
	if err != nil || rec == nil {
		t.Fatalf("session run record: %v", err)
	}
	mustEqual(t, rec.Run.ParentRunID, ran.RunID, "parent run")
	mustEqual(t, rec.Run.Depth, 1, "depth")
	mustEqual(t, rec.Run.Model, "team-model", `Model "" is the main run's model`)

	// The main thread hears about it, with the existing SUBAGENT-like events.
	started := h.events(ran.ThreadID, "SESSION_STARTED")
	mustEqual(t, len(started), 1, "SESSION_STARTED")
	p := payload(started[0])
	mustEqual(t, p["toolCallId"], "c1", "toolCallId")
	mustEqual(t, p["threadId"], res.ThreadID, "threadId")
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_COMPLETED")), 1, "SESSION_COMPLETED")
	list := sessionsOf(t, h, ran.ThreadID)
	mustEqual(t, len(list), 1, "one session listed")
	mustEqual(t, list[0].State, "completed", "listed state")

	// Billing: every model call of the session is on the main thread, under
	// the main run, with the session's run id as its agent id.
	sessionRows := 0
	for _, r := range h.storage.UsageRows() {
		if r.AgentID == res.RunID {
			sessionRows++
			mustEqual(t, r.ThreadID, ran.ThreadID, "session usage on the main thread")
			mustEqual(t, r.RunID, ran.RunID, "session usage on the main run")
		}
		if r.ThreadID == res.ThreadID {
			t.Fatal("no usage row may be on the session thread")
		}
	}
	mustEqual(t, sessionRows, 1, "the session's one call is billed")
}

// A resumed tool, or a retried one, never starts a second session for the
// same call.
func TestSession_OneSessionPerToolCall(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "done"},
		step{text: "ok"},
	)
	h := makeRuntime(t, model)
	var handles []agentenkit.SessionHandle
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("design", func(ctx context.Context, _ map[string]any) (string, error) {
			run, _ := agentenkit.ToolRunFromContext(ctx)
			// Even a careless tool that starts again on resume gets the same one.
			hd, err := run.StartSession(ctx, agentenkit.SessionRequest{Name: "s", Instructions: "go"})
			if err != nil {
				return "", err
			}
			handles = append(handles, hd)
			if _, ok := agentenkit.SessionResultFrom(ctx); ok {
				return "built", nil
			}
			return "", agentenkit.ParkOnSession(hd, agentenkit.ParkOnSessionOptions{})
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
	mustEqual(t, len(handles), 2, "called twice")
	mustEqual(t, handles[0].RunID, handles[1].RunID, "the same session both times")
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_STARTED")), 1, "started once")
}

// The session parks on its own approval. The approval is asked on the
// session's thread; the main agent sees it in its session list; answering
// it there finishes the session, and the main run resumes.
func TestSession_ApprovalOnItsOwnThread(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}}, // main
		step{calls: []call{{"s1", "deploy", `{}`}}}, // session asks to deploy
		step{text: "deployed the hero"},             // session, after the approval
		step{text: "all done"},                      // main
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) {
		return "ok", nil
	}))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)

	list := sessionsOf(t, h, ran.ThreadID)
	mustEqual(t, len(list), 1, "one session")
	s := list[0]
	mustEqual(t, s.State, "waiting", "the session waits on its approval")
	mustEqual(t, len(s.Approvals), 1, "its approval is listed")
	mustEqual(t, s.Approvals[0].ToolName, "deploy", "which tool")
	mustEqual(t, len(h.events(s.ThreadID, "INPUT_REQUIRED")), 1, "asked on the session's thread")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "the main run waits")

	r, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: s.ThreadID, ToolCallID: "s1", Approved: true})
	if err != nil || !r.Delivered {
		t.Fatalf("respond: %v %+v", err, r)
	}
	h.drain(t)
	mustEqual(t, len(results), 1, "the main tool resumed")
	mustEqual(t, results[0].State, "completed", "state")
	mustEqual(t, results[0].Text, "deployed the hero", "text")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "main completed")
}

// Stopping a session ends only the session; the main tool gets "cancelled"
// and the main run goes on.
func TestSession_StopTheSession(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{calls: []call{{"s1", "deploy", `{}`}}},
		step{text: "the session was stopped"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]

	stop, err := chat.Stop(h.ctx, s.ThreadID, nil)
	if err != nil || !stop.Accepted {
		t.Fatalf("stop: %v %+v", err, stop)
	}
	h.drain(t)
	mustEqual(t, len(results), 1, "the main tool resumed")
	mustEqual(t, results[0].State, "cancelled", "state")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "main went on")
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_FAILED")), 1, "SESSION_FAILED on the main thread")
}

// Stopping the main run stops its sessions.
func TestSession_StopTheMainRunStopsItsSessions(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{calls: []call{{"s1", "deploy", `{}`}}},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]

	stop, err := chat.Stop(h.ctx, ran.ThreadID, nil)
	if err != nil || !stop.Accepted {
		t.Fatalf("stop: %v %+v", err, stop)
	}
	h.drain(t)
	mustEqual(t, h.thread(t, s.ThreadID).State, agentenkit.StateCancelled, "the session stopped too")
	mustEqual(t, len(results), 0, "a stopped main run is not resumed")
}

// A session that fails is a result, not a crash: the tool gets "failed".
func TestSession_FailedSessionIsAResult(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{err: errBoom}, // the session's call fails
		step{text: "the session failed"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.RunMaxAttempts = 1 })
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	mustEqual(t, len(results), 1, "the main tool resumed")
	mustEqual(t, results[0].State, "failed", "state")
	if results[0].Error == "" {
		t.Fatal("a failed session carries its error")
	}
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "main went on")
}

// A session past its TTL is stopped, and the tool runs again with
// "timed_out", so it can finish its own work.
func TestSession_TimesOut(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{calls: []call{{"s1", "deploy", `{}`}}}, // the session waits for ever
		step{text: "it took too long"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) {
		c.HITLTTL = time.Hour
		c.ReclaimGrace = 0
	})
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{TTL: 30 * time.Millisecond}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]
	mustEqual(t, len(results), 0, "still waiting")

	time.Sleep(40 * time.Millisecond)
	// The main park's expiry job, queued again by the test as the queue
	// would deliver it after the delay.
	if _, err := h.rt.Worker.HandleJob(h.ctx, agentenkit.RunJob{
		ThreadID: ran.ThreadID, RunID: ran.RunID, Model: "gpt-4o", Agent: "chat", Kind: agentenkit.JobExpiry,
	}); err != nil {
		t.Fatal(err)
	}
	h.drain(t)
	mustEqual(t, len(results), 1, "the tool ran again")
	mustEqual(t, results[0].State, "timed_out", "state")
	mustEqual(t, h.thread(t, s.ThreadID).State, agentenkit.StateCancelled, "the session was stopped")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "main went on")
}

// A tool that starts a session and does not park still hears back: the
// session reports to the main thread with a message when it ends.
func TestSession_ReportsWhenTheToolDidNotPark(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "kickoff", `{}`}}}, // main starts the session
		step{text: "started it"},                     // main ends its run
		step{text: "background work done"},           // the session
		step{text: "noted the report"},               // main, on the report
	)
	h := makeRuntime(t, model)
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("kickoff", func(ctx context.Context, _ map[string]any) (string, error) {
			run, _ := agentenkit.ToolRunFromContext(ctx)
			hd, err := run.StartSession(ctx, agentenkit.SessionRequest{Name: "bg", Instructions: "do it"})
			if err != nil {
				return "", err
			}
			return `{"started":"` + hd.RunID + `"}`, nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)

	var report string
	for _, m := range h.storage.MessageRows(ran.ThreadID) {
		if m.Role == agentenkit.RoleUser && strings.Contains(string(m.Content), "[session report]") {
			report = string(m.Content)
		}
	}
	if report == "" || !strings.Contains(report, "background work done") {
		t.Fatalf("no session report on the main thread: %q", report)
	}
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "the report run completed")
}

// Once a run has sessions, the main agent gets manageSessions and a note
// listing them in its prompt.
func TestSession_MainAgentSeesItsSessions(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "ok"},
		step{text: "done"},
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)

	params := model.Params()
	last := params[len(params)-1]
	found := false
	for _, tl := range last.Tools {
		if tl.Name == "manageSessions" {
			found = true
		}
	}
	if !found {
		t.Fatal("the resumed main run has no manageSessions tool")
	}
	note := false
	for _, m := range last.Messages {
		for _, p := range m.Content {
			if strings.Contains(p.Text, "Your sessions") && strings.Contains(p.Text, "hero:design") {
				note = true
			}
		}
	}
	if !note {
		t.Fatal("the main agent's prompt has no session list")
	}
	first := params[0]
	for _, tl := range first.Tools {
		if tl.Name == "manageSessions" {
			t.Fatal("a run with no sessions gets no manageSessions")
		}
	}
}

// The main agent answers a session's approval with manageSessions.
func TestSession_MainAgentAnswersAnApproval(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{calls: []call{{"s1", "deploy", `{}`}}},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{Detachable: true}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]

	// The user talks to the main run; it steps aside and, with manageSessions,
	// approves the session's deploy.
	model.mu.Lock()
	model.steps = append(model.steps,
		step{calls: []call{{"m1", "manageSessions", `{"action":"answer","runId":"` + s.RunID + `","toolCallId":"s1","approved":true}`}}},
		step{text: "approved it"},
		step{text: "deployed"},     // the session after the approval
		step{text: "hero is done"}, // main, on the session's result
	)
	model.mu.Unlock()
	if r, err := chat.Steer(h.ctx, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "approve the deploy"}); err != nil || !r.Accepted {
		t.Fatalf("steer: %v %+v", err, r)
	}
	h.drain(t)
	mustEqual(t, h.thread(t, s.ThreadID).State, agentenkit.StateCompleted, "the session finished after the main agent's answer")
	answered := false
	for _, e := range h.events(s.ThreadID, "HITL_RESPONSE") {
		if payload(e)["toolCallId"] == "s1" && payload(e)["approved"] == true {
			answered = true
		}
	}
	if !answered {
		t.Fatal("the session's approval was not answered")
	}
}

// Detachable: the user sends a message; the main run steps aside; the
// session's result arrives later as a park result, and the tool runs again
// with it.
func TestSession_DetachableResultComesBackLater(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{calls: []call{{"s1", "deploy", `{}`}}}, // the session waits on an approval
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) {
		c.HITLTTL = time.Hour
		c.DetachedResults = agentenkit.DetachedResultsWake
	})
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{Detachable: true}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]

	model.mu.Lock()
	model.steps = append(model.steps, step{text: "the weather is fine"})
	model.mu.Unlock()
	if r, err := chat.Steer(h.ctx, agentenkit.SteerInput{ThreadID: ran.ThreadID, Prompt: "what's the weather?"}); err != nil || !r.Accepted {
		t.Fatalf("steer: %v %+v", err, r)
	}
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_DETACHED")), 1, "the park stepped aside")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "the main run answered and ended")

	model.mu.Lock()
	model.steps = append(model.steps, step{text: "hero deployed"}, step{text: "the hero is built"})
	model.mu.Unlock()
	if r, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: s.ThreadID, ToolCallID: "s1", Approved: true}); err != nil || !r.Delivered {
		t.Fatalf("respond: %v %+v", err, r)
	}
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "PARK_RESULT_QUEUED")), 1, "the result was queued for the main thread")
	var queued map[string]any
	_ = json.Unmarshal(h.events(ran.ThreadID, "PARK_RESULT_QUEUED")[0].Payload, &queued)
	mustEqual(t, queued["toolCallId"], "c1", "for the parked call")
	// "wake": the ended main run is woken by a new run, which takes the
	// result and runs the tool again with it.
	mustEqual(t, len(results), 1, "the tool ran again with the result")
	mustEqual(t, results[0].State, "completed", "state")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "the new run completed")
}

// toolRun.SpawnSubagent starts a nested subagent from a tool's code, the
// same way the built-in spawnSubagent tool does.
func TestToolRunSpawnSubagent(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "delegate", `{}`}}},
		step{text: "child answer"},
		step{text: "parent done"},
	)
	h := makeRuntime(t, model)
	var got string
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o", Subagents: &agentenkit.SubagentsConfig{},
		Tools: []agentenkit.Tool{tool("delegate", func(ctx context.Context, _ map[string]any) (string, error) {
			run, _ := agentenkit.ToolRunFromContext(ctx)
			out, err := run.SpawnSubagent(ctx, agentenkit.SubagentRequest{Name: "helper", Instructions: "answer"})
			got = out
			return out, err
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
	var out map[string]any
	_ = json.Unmarshal([]byte(got), &out)
	mustEqual(t, out["result"], "child answer", "the subagent's result")
	subs := subagentsOf(t, h, ran.ThreadID)
	mustEqual(t, len(subs.started), 1, "the same events as the built-in tool")
	mustEqual(t, len(subs.completed), 1, "and it finished")
}

// kickoffAgent starts a session and does not wait for it.
func kickoffAgent(h *harness, extra ...agentenkit.Tool) *agentenkit.AgentHandle {
	tools := append([]agentenkit.Tool{tool("kickoff", func(ctx context.Context, _ map[string]any) (string, error) {
		run, _ := agentenkit.ToolRunFromContext(ctx)
		hd, err := run.StartSession(ctx, agentenkit.SessionRequest{Name: "bg", Instructions: "do it"})
		if err != nil {
			return "", err
		}
		return `{"started":"` + hd.RunID + `"}`, nil
	})}, extra...)
	return h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o", Tools: tools})
}

// A main run the user stopped is not started again by a session's report.
func TestSession_NoReportToAStoppedMainRun(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "kickoff", `{}`}}},
		step{calls: []call{{"c2", "deploy", `{}`}}}, // the main run waits on an approval
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := kickoffAgent(h, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t) // the main run, up to its park; the session is queued
	if stop, err := chat.Stop(h.ctx, ran.ThreadID, nil); err != nil || !stop.Accepted {
		t.Fatalf("stop: %v %+v", err, stop)
	}
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCancelled, "the main thread stays stopped")
	for _, m := range h.storage.MessageRows(ran.ThreadID) {
		if strings.Contains(string(m.Content), "[session report]") {
			t.Fatal("a stopped main run got a session report")
		}
	}
}

// A session started earlier in a segment shows in the main agent's prompt
// from the next step.
func TestSession_NoteShowsInTheSameSegment(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "kickoff", `{}`}}},
		step{text: "started it"},
		step{text: "bg done"},
		step{text: "noted"},
	)
	h := makeRuntime(t, model)
	chat := kickoffAgent(h)
	h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.handleNext(t)
	second := model.Params()[1]
	found := false
	for _, m := range second.Messages {
		for _, p := range m.Content {
			if strings.Contains(p.Text, "Your sessions") {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("the next step of the same segment does not list the new session")
	}
}
