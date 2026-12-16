package agentenkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/memory"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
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

// A session still reports to a main thread the user stopped, and wakes it.
func TestSession_ReportsToAStoppedMainThread(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "kickoff", `{}`}}},
		step{calls: []call{{"c2", "deploy", `{}`}}}, // the main run waits on an approval
		step{text: "noted"},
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
	if !hasUserMessage(h, ran.ThreadID, "ended: cancelled") {
		t.Fatal("the stopped session reported")
	}
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "the report woke the main thread")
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

func toolNames(p []string) map[string]bool {
	out := map[string]bool{}
	for _, n := range p {
		out[n] = true
	}
	return out
}

// userMessages counts the main thread's user turns that hold sub.
func userMessages(h *harness, threadID, sub string) int {
	n := 0
	for _, m := range h.storage.MessageRows(threadID) {
		if m.Role == agentenkit.RoleUser && strings.Contains(string(m.Content), sub) {
			n++
		}
	}
	return n
}

func hasUserMessage(h *harness, threadID, sub string) bool { return userMessages(h, threadID, sub) > 0 }

// The tool gets a placeholder at once and the main run goes on. The session
// works on its own sub-thread and reports once, as a chat message, when its
// task is done.
func TestSession_StartsAndReportsOnce(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started the hero"},         // the main run goes on
		step{text: "hero built: big headline"}, // the session
		step{text: "noted the hero"},           // the main thread, woken by the report
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "build the page", Model: "team-model"})
	h.drain(t)

	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "main thread completed")
	mustEqual(t, starts, 1, "one session started")
	mustEqual(t, len(results), 0, "nothing waits on the session: the tool never runs again")
	mustEqual(t, len(h.events(ran.ThreadID, "INPUT_REQUIRED")), 0, "no park on the main thread")
	placeholder := false
	for _, m := range h.storage.MessageRows(ran.ThreadID) {
		if m.Role == agentenkit.RoleTool && strings.Contains(string(m.Content), "works on its own") {
			placeholder = true
		}
	}
	if !placeholder {
		t.Fatal("the tool call has no placeholder result")
	}

	s := sessionsOf(t, h, ran.ThreadID)[0]
	mustEqual(t, s.State, "completed", "listed state")
	mustEqual(t, h.thread(t, s.ThreadID).State, agentenkit.StateCompleted, "session completed")
	threads, err := h.rt.ListThreads(h.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, len(threads), 1, "only the main thread is listed")
	for _, id := range []string{s.ThreadID, ran.ThreadID} {
		main, err := h.rt.MainThreadOf(h.ctx, id, nil)
		if err != nil {
			t.Fatal(err)
		}
		mustEqual(t, main, ran.ThreadID, "main thread of "+id)
	}
	rec, err := h.rt.Admin.GetRun(h.ctx, s.RunID)
	if err != nil || rec == nil {
		t.Fatalf("session run record: %v", err)
	}
	mustEqual(t, rec.Run.ParentRunID, ran.RunID, "parent run")
	mustEqual(t, rec.Run.Depth, 1, "depth")
	mustEqual(t, rec.Run.Model, "team-model", "the main run's model")
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_STARTED")), 1, "SESSION_STARTED")
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_COMPLETED")), 1, "SESSION_COMPLETED")

	mustEqual(t, userMessages(h, ran.ThreadID, "[session report]"), 1, "one report")
	if !hasUserMessage(h, ran.ThreadID, "hero built: big headline") {
		t.Fatal("the report holds the session's answer")
	}

	sessionRows := 0
	for _, r := range h.storage.UsageRows() {
		if r.AgentID == s.RunID {
			sessionRows++
			mustEqual(t, r.ThreadID, ran.ThreadID, "session usage on the main thread")
			mustEqual(t, r.RunID, ran.RunID, "session usage on the main run")
		}
		if r.ThreadID == s.ThreadID {
			t.Fatal("no usage row may be on the session thread")
		}
	}
	mustEqual(t, sessionRows, 1, "the session's one call is billed")
}

// One tool call starts at most one session: a second start in the same call
// gives back the first.
func TestSession_OneSessionPerToolCall(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "done"},
		step{text: "ok"},
		step{text: "noted"},
	)
	h := makeRuntime(t, model)
	var handles []agentenkit.SessionHandle
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("design", func(ctx context.Context, _ map[string]any) (string, error) {
			run, _ := agentenkit.ToolRunFromContext(ctx)
			for range 2 {
				hd, err := run.StartSession(ctx, agentenkit.SessionRequest{Name: "s", Instructions: "go"})
				if err != nil {
					return "", err
				}
				handles = append(handles, hd)
			}
			return "", agentenkit.ParkOnSession(handles[0], agentenkit.ParkOnSessionOptions{})
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	mustEqual(t, len(handles), 2, "started twice")
	mustEqual(t, handles[0].RunID, handles[1].RunID, "the same session both times")
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_STARTED")), 1, "started once")
}

// A session waits on its own approval; the main thread does not.
func TestSession_ApprovalOnItsOwnThread(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{calls: []call{{"s1", "deploy", `{}`}}}, // the session
		step{text: "deployed the hero"},             // the session, after its approval
		step{text: "noted"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "the main thread does not wait")
	s := sessionsOf(t, h, ran.ThreadID)[0]
	mustEqual(t, s.State, "waiting", "the session waits")
	mustEqual(t, len(s.Approvals), 1, "on one approval")

	r, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: s.ThreadID, ToolCallID: "s1", Approved: true})
	if err != nil || !r.Delivered {
		t.Fatalf("respond: %v %+v", err, r)
	}
	h.drain(t)
	if !hasUserMessage(h, ran.ThreadID, "deployed the hero") {
		t.Fatal("the report holds the session's answer")
	}
}

// A stopped session reports it was cancelled.
func TestSession_StopTheSession(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{calls: []call{{"s1", "deploy", `{}`}}},
		step{text: "noted"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]
	if stop, err := chat.Stop(h.ctx, s.ThreadID, nil); err != nil || !stop.Accepted {
		t.Fatalf("stop: %v %+v", err, stop)
	}
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_FAILED")), 1, "SESSION_FAILED")
	if !hasUserMessage(h, ran.ThreadID, "ended: cancelled") {
		t.Fatal("the report says it was cancelled")
	}
}

// mainWaitsAgent starts a session, then the main run parks on its own
// approval while the session parks on one.
func mainWaitsAgent(t *testing.T) (*harness, *agentenkit.AgentHandle, agentenkit.RunResult, agentenkit.SessionInfo) {
	t.Helper()
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{calls: []call{{"m2", "deploy", `{}`}}},
		step{calls: []call{{"s1", "deploy", `{}`}}},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "the main run waits on its own approval")
	s := sessionsOf(t, h, ran.ThreadID)[0]
	if stop, err := chat.Stop(h.ctx, ran.ThreadID, nil); err != nil || !stop.Accepted {
		t.Fatalf("stop: %v %+v", err, stop)
	}
	h.drain(t)
	return h, chat, ran, s
}

// Stopping the main run stops its sessions.
func TestSession_StopTheMainRunStopsItsSessions(t *testing.T) {
	h, _, _, s := mainWaitsAgent(t)
	mustEqual(t, h.thread(t, s.ThreadID).State, agentenkit.StateCancelled, "the session stopped too")
}

// A failed session reports it failed.
func TestSession_FailedSessionReports(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{err: errors.New("boom")},
		step{text: "noted"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.RunMaxAttempts = 1 })
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_FAILED")), 1, "SESSION_FAILED")
	if !hasUserMessage(h, ran.ThreadID, "ended: failed") {
		t.Fatal("the report says it failed")
	}
}

// The main agent gets manageSessions and a session note, in later runs too:
// the run a report wakes is not the one that started the session.
func TestSession_MainAgentSeesItsSessions(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "ok"},
		step{text: "done"},
		step{text: "noted"},
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)

	params := model.Params()
	has := func(i int, name string) bool {
		for _, tl := range params[i].Tools {
			if tl.Name == name {
				return true
			}
		}
		return false
	}
	if has(0, "manageSessions") {
		t.Fatal("a run with no sessions gets no manageSessions")
	}
	last := len(params) - 1
	if !has(last, "manageSessions") {
		t.Fatal("the run the report woke has no manageSessions")
	}
	raw, _ := json.Marshal(params[last].Messages)
	if !strings.Contains(string(raw), "Your sessions") || !strings.Contains(string(raw), "hero:design") {
		t.Fatal("the main agent's prompt has no session list")
	}
}

// The main agent answers a session's approval with manageSessions, in a
// later run of the main thread.
func TestSession_MainAgentAnswersAnApproval(t *testing.T) {
	var sessionRun func() string
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{calls: []call{{"s1", "deploy", `{}`}}}, // the session waits
		step{build: func() step {
			return step{calls: []call{{"m1", "manageSessions", `{"action":"answer","runId":"` + sessionRun() + `","toolCallId":"s1","approved":true}`}}}
		}},
		step{text: "approved it"},
		step{text: "deployed"}, // the session after the approval
		step{text: "noted"},    // the main thread, on the report
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]
	sessionRun = func() string { return s.RunID }

	h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "approve the deploy"})
	h.drain(t)
	mustEqual(t, h.thread(t, s.ThreadID).State, agentenkit.StateCompleted, "the session finished after the main agent's answer")
	if !hasUserMessage(h, ran.ThreadID, "deployed") {
		t.Fatal("the session reported")
	}
}

// A new run on an ended session's thread carries it on as the session:
// linked to the main run, billed to the main thread, and with no report of
// its own (only the first task reports by itself).
func TestSession_CarryOnAfterItEnds(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{text: "v1: long headline"},
		step{text: "noted v1"},
		step{text: "v2: short headline"}, // the session, carried on
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]
	mustEqual(t, s.State, "completed", "first task")

	again := h.run(t, chat, agentenkit.RunInput{ThreadID: s.ThreadID, Prompt: "make the headline shorter"})
	if again.RunID == s.RunID {
		t.Fatal("carrying on gets a new run id")
	}
	h.drain(t)

	resumed := h.events(ran.ThreadID, "SESSION_RESUMED")
	mustEqual(t, len(resumed), 1, "SESSION_RESUMED")
	s2 := sessionsOf(t, h, ran.ThreadID)[0]
	mustEqual(t, s2.RunID, again.RunID, "the list follows the new run")
	mustEqual(t, s2.State, "completed", "second task")
	rec, err := h.rt.Admin.GetRun(h.ctx, again.RunID)
	if err != nil || rec == nil {
		t.Fatalf("run record: %v", err)
	}
	mustEqual(t, rec.Run.ParentRunID, ran.RunID, "still a session of the main run")
	mustEqual(t, userMessages(h, ran.ThreadID, "[session report]"), 1, "only the first task reported")
	billed := false
	for _, r := range h.storage.UsageRows() {
		if r.AgentID == again.RunID && r.ThreadID == ran.ThreadID {
			billed = true
		}
		if r.ThreadID == s.ThreadID {
			t.Fatal("no usage row may be on the session thread")
		}
	}
	if !billed {
		t.Fatal("the session is billed to the main thread")
	}
}

// A session whose main run was stopped is not carried on.
func TestSession_CarryOnRefusedAfterTheMainRunStopped(t *testing.T) {
	h, chat, _, s := mainWaitsAgent(t)
	again, err := chat.Run(h.ctx, agentenkit.RunInput{ThreadID: s.ThreadID, Prompt: "carry on"})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, again.Accepted, false, "refused")
	mustEqual(t, again.Reason, "session_closed", "reason")
}

// A session has reportToMain and the session prompt; the main thread has
// neither. A status update reaches the main thread.
func TestSession_ReportToMain(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{calls: []call{{"r1", "reportToMain", `{"status":"working","text":"halfway there"}`}}},
		step{text: "v1"},
		step{text: "extra"},
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)

	params := model.Params()
	names := func(i int) map[string]bool {
		var n []string
		for _, tl := range params[i].Tools {
			n = append(n, tl.Name)
		}
		return toolNames(n)
	}
	if names(0)["reportToMain"] {
		t.Fatal("the main thread must not get reportToMain")
	}
	if !names(2)["reportToMain"] {
		t.Fatal("a session gets reportToMain")
	}
	// With prompt caching on, the system prompt rides the messages.
	promptOf := func(i int) string {
		raw, _ := json.Marshal(params[i].Messages)
		return params[i].System + string(raw)
	}
	if strings.Contains(promptOf(0), "You are a session") {
		t.Fatal("the main thread must not get the session prompt")
	}
	if !strings.Contains(promptOf(2), "You are a session") {
		t.Fatal("a session gets the session prompt")
	}
	sent := h.events(ran.ThreadID, "SESSION_STATUS")
	mustEqual(t, len(sent), 1, "SESSION_STATUS")
	mustEqual(t, payload(sent[0])["status"], "working", "status")
	mustEqual(t, payload(sent[0])["text"], "halfway there", "text")
	if !hasUserMessage(h, ran.ThreadID, "[session status]") {
		t.Fatal("the update is on the main thread")
	}
}

// The main agent carries an ended session on with manageSessions resume.
func TestSession_ManageSessionsResume(t *testing.T) {
	var started func() string
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{text: "v1"},
		step{build: func() step { // the run the report woke
			return step{calls: []call{{"m1", "manageSessions", `{"action":"resume","runId":"` + started() + `","message":"again please"}`}}}
		}},
		step{text: "main done"},
		step{text: "v2"},
		step{text: "extra"},
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	started = func() string { return payload(h.events(ran.ThreadID, "SESSION_STARTED")[0])["runId"].(string) }
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_RESUMED")), 1, "SESSION_RESUMED")
	if sessionsOf(t, h, ran.ThreadID)[0].RunID == started() {
		t.Fatal("the session runs again on a new run")
	}
}

// manageSessions resume on a session still going queues the message into
// its run.
func TestSession_ManageSessionsResumeRunning(t *testing.T) {
	var started func() string
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{calls: []call{{"s1", "deploy", `{}`}}}, // the session waits
		step{build: func() step {
			return step{calls: []call{{"m1", "manageSessions", `{"action":"resume","runId":"` + started() + `","message":"go on"}`}}}
		}},
		step{text: "sent"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	started = func() string { return payload(h.events(ran.ThreadID, "SESSION_STARTED")[0])["runId"].(string) }
	h.drain(t)
	h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "tell it to go on"})
	h.drain(t)
	steered := false
	for _, m := range h.storage.MessageRows(ran.ThreadID) {
		if m.Role == agentenkit.RoleTool && strings.Contains(string(m.Content), "manageSessions") && strings.Contains(string(m.Content), "steered") {
			steered = true
		}
	}
	if !steered {
		t.Fatal("the message was queued into the running session")
	}
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_RESUMED")), 0, "no new run")
}

// A report is stored as the session agent's, and the model reads its text.
func TestSession_ReportIsTheSessionAgents(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{text: "built it"},
		step{text: "noted"},
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	found := false
	for _, m := range h.storage.MessageRows(ran.ThreadID) {
		if strings.Contains(string(m.Content), `"type":"session-report"`) {
			found = true
			mustEqual(t, m.Role, agentenkit.RoleUser, "a user turn for the model")
			if !strings.Contains(string(m.Content), `"session":"hero:design"`) || !strings.Contains(string(m.Content), `"status":"completed"`) {
				t.Fatalf("the part names the session and how it ended: %s", m.Content)
			}
		}
	}
	if !found {
		t.Fatal("the report is a session-report part")
	}
	raw, _ := json.Marshal(model.Params()[3].Messages)
	if !strings.Contains(string(raw), "[session report]") {
		t.Fatal("the model reads the report's text")
	}
}

// A carried-on session keeps its own model and bills its own run.
func TestSession_CarryOnKeepsItsModelAndBillsItself(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{text: "v1"},
		step{text: "noted"},
		step{text: "v2"},
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]
	first, err := h.rt.Admin.GetRun(h.ctx, s.RunID)
	if err != nil {
		t.Fatal(err)
	}
	// The caller names another model, as a UI's model picker would.
	again, err := chat.Run(h.ctx, agentenkit.RunInput{ThreadID: s.ThreadID, Prompt: "again", Model: "gpt-4o-mini"})
	if err != nil || !again.Accepted {
		t.Fatalf("carry on: %v %+v", err, again)
	}
	h.drain(t)
	second, err := h.rt.Admin.GetRun(h.ctx, again.RunID)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, second.Run.Model, first.Run.Model, "its own model")
	links := h.events(s.ThreadID, "SESSION_LINK")
	mustEqual(t, payload(links[len(links)-1])["billingRunId"], again.RunID, "the carried-on run bills itself")
	mustEqual(t, payload(links[0])["billingRunId"], ran.RunID, "the first run bills the main run")
}

// A session the user stopped by itself can carry on.
func TestSession_StoppedByItselfCanCarryOn(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{calls: []call{{"s1", "deploy", `{}`}}}, // the session waits
		step{text: "noted"},
		step{text: "back"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]
	if stop, err := chat.Stop(h.ctx, s.ThreadID, nil); err != nil || !stop.Accepted {
		t.Fatalf("stop: %v %+v", err, stop)
	}
	h.drain(t)
	again, err := chat.Run(h.ctx, agentenkit.RunInput{ThreadID: s.ThreadID, Prompt: "carry on"})
	if err != nil || !again.Accepted {
		t.Fatalf("a session stopped by itself carries on: %v %+v", err, again)
	}
}

// A tool behind an approval can start a session: after the approval, the
// call gets the placeholder and the session reports.
func TestSession_ApprovedToolStartsASession(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "designAfterOk", `{}`}}},
		step{text: "started it"},
		step{text: "built it"},
		step{text: "noted"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	designAfterOk := agentenkit.MarkRequiresConfirmation(tool("designAfterOk", func(ctx context.Context, _ map[string]any) (string, error) {
		run, _ := agentenkit.ToolRunFromContext(ctx)
		hd, err := run.StartSession(ctx, agentenkit.SessionRequest{Name: "ok:design", Instructions: "Build it."})
		if err != nil {
			return "", err
		}
		return "", agentenkit.ParkOnSession(hd, agentenkit.ParkOnSessionOptions{})
	}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o", Tools: []agentenkit.Tool{designAfterOk}})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "waits on the approval")
	if r, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true}); err != nil || !r.Delivered {
		t.Fatalf("respond: %v %+v", err, r)
	}
	h.drain(t)
	placeholder := false
	for _, m := range h.storage.MessageRows(ran.ThreadID) {
		if m.Role == agentenkit.RoleTool && strings.Contains(string(m.Content), "works on its own") {
			placeholder = true
		}
		if strings.Contains(string(m.Content), "__agentenkit_session_park__") {
			t.Fatal("the model must never see the session park box")
		}
	}
	if !placeholder {
		t.Fatal("the approved call has the placeholder")
	}
	if !hasUserMessage(h, ran.ThreadID, "built it") {
		t.Fatal("the session reported")
	}
}

// flakyQueue fails Enqueue while fail is set.
type flakyQueue struct {
	*memory.Queue
	fail *bool
}

func (q flakyQueue) Enqueue(ctx context.Context, job ports.RunJob, opts *ports.EnqueueOptions) error {
	if *q.fail {
		return errors.New("queue down")
	}
	return q.Queue.Enqueue(ctx, job, opts)
}

// A carry-on run that is never queued ends the session; it does not stay
// "running".
func TestSession_CarryOnNeverQueuedEndsTheSession(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{text: "v1"},
		step{text: "noted"},
	)
	fail := false
	h := makeRuntimeOpts(t, model, func(o *agentenkit.RuntimeOptions) {
		o.Queue = flakyQueue{Queue: o.Queue.(*memory.Queue), fail: &fail}
	})
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]
	fail = true
	again, _ := chat.Run(h.ctx, agentenkit.RunInput{ThreadID: s.ThreadID, Prompt: "carry on"})
	fail = false
	mustEqual(t, again.Accepted, false, "not queued")
	mustEqual(t, sessionsOf(t, h, ran.ThreadID)[0].State, "failed", "the session ended")
}

// Stopping the main thread stops sessions an earlier run started.
func TestSession_StopTheMainThreadStopsEarlierSessions(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{calls: []call{{"s1", "deploy", `{}`}}}, // the session waits
		step{calls: []call{{"m2", "deploy", `{}`}}}, // a later main run waits too
		step{text: "noted"},                         // the main thread, woken by the report
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	s := sessionsOf(t, h, ran.ThreadID)[0]
	h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "deploy too"})
	h.drain(t)
	if stop, err := chat.Stop(h.ctx, ran.ThreadID, nil); err != nil || !stop.Accepted {
		t.Fatalf("stop: %v %+v", err, stop)
	}
	h.drain(t)
	mustEqual(t, h.thread(t, s.ThreadID).State, agentenkit.StateCancelled, "the earlier run's session stopped")
	// The stopped session still reports, and wakes the main thread.
	if !hasUserMessage(h, ran.ThreadID, "ended: cancelled") {
		t.Fatal("the stopped session reported")
	}
}

// SessionMaxConcurrent counts the whole thread.
func TestSession_MaxConcurrentCountsTheThread(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{calls: []call{{"s1", "deploy", `{}`}}}, // the session waits
		step{calls: []call{{"c2", "design", `{}`}}}, // a later main run
		step{text: "could not start another"},
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) {
		c.HITLTTL = time.Hour
		c.SessionMaxConcurrent = 1
	})
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "one more section"})
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_STARTED")), 1, "only one session started")
	raw, _ := json.Marshal(model.Params()[4].Messages)
	if !strings.Contains(string(raw), "SessionMaxConcurrent") {
		t.Fatal("the second start is refused with a reason the model reads")
	}
}

// A session keeps its agent's own system prompt after the session prompt.
func TestSession_KeepsItsOwnSystemPrompt(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{text: "v1"},
		step{text: "noted"},
	)
	h := makeRuntime(t, model)
	starts := 0
	design := tool("design", func(ctx context.Context, _ map[string]any) (string, error) {
		run, _ := agentenkit.ToolRunFromContext(ctx)
		hd, err := run.StartSession(ctx, agentenkit.SessionRequest{Name: "hero:design", Instructions: "Build it."})
		if err != nil {
			return "", err
		}
		starts++
		return "", agentenkit.ParkOnSession(hd, agentenkit.ParkOnSessionOptions{})
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o", System: "You write tidy HTML.", Tools: []agentenkit.Tool{design}})
	h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	p := model.Params()[2]
	raw, _ := json.Marshal(p.Messages)
	prompt := p.System + string(raw)
	if !strings.Contains(prompt, "You are a session") || !strings.Contains(prompt, "You write tidy HTML.") {
		t.Fatal("a session has the session prompt and its own")
	}
}

// reportToMain refuses an empty text or an unknown status, and sends nothing.
func TestSession_ReportToMainRefusesBadInput(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{calls: []call{{"r1", "reportToMain", `{"text":"   "}`}}},
		step{calls: []call{{"r2", "reportToMain", `{"status":"nope","text":"x"}`}}},
		step{text: "v1"},
		step{text: "noted"},
	)
	h := makeRuntime(t, model)
	var results []agentenkit.SessionResult
	starts := 0
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	mustEqual(t, len(h.events(ran.ThreadID, "SESSION_STATUS")), 0, "nothing sent")
	raw, _ := json.Marshal(model.Params()[3].Messages)
	if !strings.Contains(string(raw), "text is empty") {
		t.Fatal("the model reads why an empty text was refused")
	}
	raw, _ = json.Marshal(model.Params()[4].Messages)
	if !strings.Contains(string(raw), "status must be one of") {
		t.Fatal("the model reads why an unknown status was refused")
	}
}

// Carrying a session on is refused past SessionMaxConcurrent.
func TestSession_CarryOnRefusedPastTheLimit(t *testing.T) {
	model := scripted(
		step{calls: []call{{"c1", "design", `{}`}}},
		step{text: "started it"},
		step{text: "v1"},                            // session A ends
		step{calls: []call{{"c2", "design", `{}`}}}, // the report wakes main: it starts B
		step{text: "noted"},
		step{calls: []call{{"s1", "deploy", `{}`}}}, // session B waits
	)
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) {
		c.HITLTTL = time.Hour
		c.SessionMaxConcurrent = 1
	})
	var results []agentenkit.SessionResult
	starts := 0
	deploy := agentenkit.MarkRequiresConfirmation(tool("deploy", func(context.Context, map[string]any) (string, error) { return "ok", nil }))
	chat := sessionAgent(h, agentenkit.ParkOnSessionOptions{}, &results, &starts, deploy)
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go"})
	h.drain(t)
	list := sessionsOf(t, h, ran.ThreadID)
	mustEqual(t, len(list), 2, "two sessions")
	mustEqual(t, list[0].State, "completed", "A ended")
	mustEqual(t, list[1].State, "waiting", "B waits")
	again, err := chat.Run(h.ctx, agentenkit.RunInput{ThreadID: list[0].ThreadID, Prompt: "carry on"})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, again.Accepted, false, "refused")
	mustEqual(t, again.Reason, ports.RefusedSessionLimit, "session_limit")
}
