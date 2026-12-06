package agentenkit_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/core"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// delayRefusingQueue cannot schedule delayed jobs, like a queue whose delay
// support is broken.
type delayRefusingQueue struct{ ports.Queue }

func (q delayRefusingQueue) Enqueue(ctx context.Context, job ports.RunJob, opts *ports.EnqueueOptions) error {
	if opts != nil && opts.Delay > 0 {
		return errors.New("no delays here")
	}
	return q.Queue.Enqueue(ctx, job, opts)
}

func TestDispatch_AQueueThatCannotScheduleTheExpiryStillParks(t *testing.T) {
	h := hitlSetup(t)
	deps := h.rt.Ports(nil)
	deps.Queue = delayRefusingQueue{h.queue}
	ran := h.run(t, h.chat, agentenkit.RunInput{Prompt: "delete"})
	job, _ := h.queue.Shift()
	outcome, err := core.Execute(h.ctx, deps, h.chat.Agent(), agentenkit.ExecuteInput{ThreadID: job.ThreadID, RunID: job.RunID, Model: job.Model})
	if err != nil {
		t.Fatalf("the failure must never reach the run: %v", err)
	}
	mustEqual(t, outcome, agentenkit.OutcomeExecuted, "outcome")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "parked")
	mustEqual(t, h.queue.Len(), 0, "no expiry scheduled")
}

func TestDispatch_TheFailureRetryCarriesTheRunID(t *testing.T) {
	h := makeRuntime(t, scripted(step{err: errBoom}, step{text: "recovered"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi", State: agentenkit.AgentRunState{"orgId": "acme"}})
	h.handleNext(t)
	mustEqual(t, h.queue.Len(), 1, "retry queued")
	retry := h.queue.Items()[0]
	mustEqual(t, retry.RunID, ran.RunID, "the retry is the same run")
	mustEqual(t, retry.State["orgId"], "acme", "the retry keeps the state")
	mustEqual(t, retry.Kind, agentenkit.JobRetry, "the retry says what it is")
	if h.queue.Delays()[0] <= 0 {
		t.Fatal("a retry waits before it goes again")
	}
	mustEqual(t, h.kvGet(agentenkit.StateKey(ran.ThreadID)), "QUEUED", "waiting to retry, not running")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateQueued, "durable state says so too")
	h.handleNext(t)
	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "recovered")
	mustEqual(t, h.kvGet("agent:attempts:"+ran.ThreadID), "", "attempt counter reset")
}

func TestDispatch_ExhaustedAttemptsFinalizeFailed(t *testing.T) {
	h := makeRuntime(t, scripted(step{err: errBoom}), func(c *agentenkit.AgentConfig) { c.RunMaxAttempts = 2 })
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	h.handleNext(t)
	mustEqual(t, h.queue.Len(), 1, "one retry")
	h.handleNext(t)
	mustEqual(t, h.queue.Len(), 0, "no more retries")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateFailed, "FAILED")
	mustEqual(t, h.model.Calls(), 2, "two attempts")
	// The thread accepts a new run afterwards
	h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "again"})
}

func TestDispatch_AJobBlockedByAnOlderRunsLockIsRedriven(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	// An older run still holds the lock
	_, _ = h.kv.Set(h.ctx, agentenkit.RunLockKey(ran.ThreadID), "older-run", agentenkit.SetOptions{})
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 0, "nothing ran")
	mustEqual(t, h.queue.Len(), 1, "redriven")
	mustEqual(t, h.queue.Delays()[0], 2*time.Second, "after the redrive delay")
	mustEqual(t, h.queue.Items()[0].RunID, ran.RunID, "same run")
	// The lock clears and the redriven job runs
	_ = h.kv.Del(h.ctx, agentenkit.RunLockKey(ran.ThreadID))
	h.handleNext(t)
	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "state")
}

func TestDispatch_ADuplicateOfTheRunningJobIsDropped(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	_, _ = h.kv.Set(h.ctx, agentenkit.RunLockKey(ran.ThreadID), ran.RunID, agentenkit.SetOptions{})
	h.handleNext(t)
	mustEqual(t, h.queue.Len(), 0, "own duplicate: dropped")
}

func TestDispatch_ALockThatNeverClearsFailsTheRun(t *testing.T) {
	// A held lock is waited out for at least one lease: a one-second lease
	// and a two-second first redrive means the second arrival gives up.
	h := makeRuntime(t, scripted(step{text: "ok"}), func(c *agentenkit.AgentConfig) { c.RunMaxAttempts = 1; c.RunLockLease = time.Second })
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	_, _ = h.kv.Set(h.ctx, agentenkit.RunLockKey(ran.ThreadID), "older-run", agentenkit.SetOptions{})
	h.handleNext(t) // redrive 1
	h.handleNext(t) // attempts exhausted
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateFailed, "FAILED")
	rec, _ := h.admin.Runs().Get(h.ctx, ran.RunID)
	mustEqual(t, rec.Error, "the run lock never cleared", "reason")
}

func TestDispatch_AStaleJobIsANoOp(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	job, _ := h.queue.Shift()
	job.RunID = "replaced"
	outcome, err := chat.Execute(h.ctx, agentenkit.ExecuteInput{ThreadID: job.ThreadID, RunID: job.RunID, Model: job.Model})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, outcome, agentenkit.OutcomeStale, "stale")
	mustEqual(t, h.model.Calls(), 0, "nothing ran")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateQueued, "state untouched")
}

func TestDispatch_UnknownAgentIsRefusedAndTheDefaultIsTheFirstStreamHandle(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	one := h.rt.CreateGenerateTextAgent(agentenkit.GenerateTextAgentSpec{Name: "one"})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	_ = one
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	job, _ := h.queue.Shift()
	job.Agent = ""
	res, err := h.rt.Worker.HandleJob(h.ctx, job)
	if err != nil || !res.Accepted {
		t.Fatalf("default handle: %+v %v", res, err)
	}
	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "ran on the default")
	// An unknown name falls back to the default too, like the TypeScript package
	res, _ = h.rt.Worker.HandleJob(h.ctx, agentenkit.RunJob{ThreadID: "x", Agent: "nope"})
	if !res.Accepted {
		t.Fatal("with a default handle registered, an unknown agent still dispatches")
	}
	mustEqual(t, h.rt.GetAgent("chat").Name(), "chat", "registry")
	if h.rt.GetAgent("nope") != nil {
		t.Fatal("unknown agent must be nil")
	}
	// Without a stream-text handle there is no default, and the job is refused
	bare := makeRuntime(t, scripted(step{text: "ok"}))
	bare.rt.CreateGenerateTextAgent(agentenkit.GenerateTextAgentSpec{Name: "one"})
	res, _ = bare.rt.Worker.HandleJob(bare.ctx, agentenkit.RunJob{ThreadID: "x", Agent: "nope"})
	mustEqual(t, res.Reason, "unknown-agent", "unknown")
}

// The lock names the delivery that holds it, so a conflict can tell the
// queue's duplicate of a job apart from another delivery of the same run.
func TestDispatch_TheQueuesDuplicateOfTheRunningJobIsDropped(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	job, _ := h.queue.Shift()
	if job.DispatchID == "" {
		t.Fatal("every enqueue is stamped with a dispatch id")
	}
	_, _ = h.kv.Set(h.ctx, agentenkit.RunLockKey(ran.ThreadID), ran.RunID+"/"+job.DispatchID+"/other-worker", agentenkit.SetOptions{})
	if _, err := h.rt.Worker.HandleJob(h.ctx, job); err != nil {
		t.Fatal(err)
	}
	mustEqual(t, h.model.Calls(), 0, "nothing ran")
	mustEqual(t, h.queue.Len(), 0, "the same job, delivered twice: dropped")
}

func TestDispatch_AnotherDeliveryOfTheRunningRunWaitsForTheLock(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	job, _ := h.queue.Shift()
	// The holder is this run, but another delivery of it: say the failed
	// segment that queued this retry and has not let go yet. Dropping the
	// retry would leave the thread RUNNING with nobody working on it.
	_, _ = h.kv.Set(h.ctx, agentenkit.RunLockKey(ran.ThreadID), ran.RunID+"/earlier-delivery/w1", agentenkit.SetOptions{})
	if _, err := h.rt.Worker.HandleJob(h.ctx, job); err != nil {
		t.Fatal(err)
	}
	mustEqual(t, h.queue.Len(), 1, "redriven, not dropped")
	mustEqual(t, h.queue.Items()[0].Kind, agentenkit.JobRedrive, "as a redrive")
	if h.queue.Items()[0].DispatchID == job.DispatchID {
		t.Fatal("the redrive is a delivery of its own")
	}
	_ = h.kv.Del(h.ctx, agentenkit.RunLockKey(ran.ThreadID))
	h.handleNext(t)
	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "it runs once the lock clears")
}

func TestDispatch_ARedriveWaitsLongerEachTimeUpToTheLease(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}), func(c *agentenkit.AgentConfig) {
		c.RunRedriveDelay = time.Second
		c.RunLockLease = 5 * time.Second
		c.RunMaxAttempts = 1
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	_, _ = h.kv.Set(h.ctx, agentenkit.RunLockKey(ran.ThreadID), "older-run/d/n", agentenkit.SetOptions{})
	var delays []time.Duration
	for range 5 {
		h.handleNext(t)
		if h.queue.Len() == 0 {
			break
		}
		delays = append(delays, h.queue.Delays()[0])
	}
	// 1s, 2s, 4s, then capped at the 5s lease; having waited 7s (more than
	// one lease) and spent its attempts, the fourth arrival gives up.
	mustEqual(t, len(delays), 3, "three redrives")
	mustEqual(t, delays[0], time.Second, "first")
	mustEqual(t, delays[1], 2*time.Second, "doubled")
	mustEqual(t, delays[2], 4*time.Second, "doubled again")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateFailed, "then FAILED")
}

func TestDispatch_AJobForAnEndedThreadIsNotRedriven(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}), func(c *agentenkit.AgentConfig) { c.RunMaxAttempts = 1; c.RunLockLease = time.Second })
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	_, _ = h.kv.Set(h.ctx, agentenkit.RunLockKey(ran.ThreadID), "older-run/d/n", agentenkit.SetOptions{})
	h.handleNext(t) // redrive 1
	h.handleNext(t) // gives up: FAILED
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateFailed, "FAILED")
	// A stray copy of the job arrives afterwards.
	job := agentenkit.RunJob{ThreadID: ran.ThreadID, RunID: ran.RunID, Model: "gpt-4o", Agent: "chat"}
	if _, err := h.rt.Worker.HandleJob(h.ctx, job); err != nil {
		t.Fatal(err)
	}
	mustEqual(t, h.queue.Len(), 0, "an ended thread is not redriven")
}

// twinResumes parks a run on two calls at once and answers both, so two
// resume jobs sit on the queue together, like two images that finish at the
// same moment. The resumed run then calls "build", which blocks until the
// test lets it go, so the run keeps working (and keeps its lock) for as long
// as the test needs. settle, when set, holds the first answer's tool while
// the resume applies it, with the thread still WAITING.
type twinResumes struct {
	h                *harness
	ran              agentenkit.RunResult
	first, second    agentenkit.RunJob
	settling, letSet chan struct{}
	building, letBld chan struct{}
}

func newTwinResumes(t *testing.T, holdSettle bool) *twinResumes {
	t.Helper()
	model := scripted(
		step{calls: []call{{"c1", "render", `{}`}, {"c2", "render", `{}`}}},
		step{calls: []call{{"c3", "build", `{}`}}},
		step{text: "built"},
	)
	// A short lease and redrive delay, so the second resume runs through
	// its whole redrive window while the first one is still working.
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) {
		c.HITLTTL = time.Hour
		c.RunLockLease = time.Second
		c.RunRedriveDelay = 100 * time.Millisecond
		c.RunMaxAttempts = 2
	})
	tw := &twinResumes{
		h:        h,
		settling: make(chan struct{}), letSet: make(chan struct{}),
		building: make(chan struct{}), letBld: make(chan struct{}),
	}
	if !holdSettle {
		close(tw.letSet)
	}
	var once sync.Once
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{
			tool("render", func(ctx context.Context, _ map[string]any) (string, error) {
				if agentenkit.ApprovalFromContext(ctx) == nil {
					return "", agentenkit.ParkForInput(agentenkit.ParkRequest{Reason: "job"})
				}
				once.Do(func() { close(tw.settling); <-tw.letSet })
				return `{"url":"https://cdn/x.png"}`, nil
			}),
			tool("build", func(context.Context, map[string]any) (string, error) {
				close(tw.building)
				<-tw.letBld
				return "ok", nil
			}),
		},
	})
	tw.ran = h.run(t, chat, agentenkit.RunInput{Prompt: "two images, then the page"})
	h.handleNext(t)
	mustEqual(t, h.thread(t, tw.ran.ThreadID).State, agentenkit.StateWaitingForInput, "parked on both calls")
	for h.queue.Len() > 0 {
		h.queue.Shift() // the parks' own expiry jobs
	}
	for _, id := range []string{"c1", "c2"} {
		res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: tw.ran.ThreadID, ToolCallID: id, Approved: true})
		if err != nil || !res.Delivered {
			t.Fatalf("respond %s: %v %+v", id, err, res)
		}
	}
	mustEqual(t, h.queue.Len(), 2, "one resume per answer")
	tw.first, _ = h.queue.Shift()
	tw.second, _ = h.queue.Shift()
	mustEqual(t, tw.first.Kind, agentenkit.JobResume, "first is a resume")
	mustEqual(t, tw.second.Kind, agentenkit.JobResume, "second is a resume")
	return tw
}

func waitChan(t *testing.T, ch chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting: %s", what)
	}
}

// The run's end: completed by the first resume, with no failure on record.
func (tw *twinResumes) finish(t *testing.T, done chan error) {
	t.Helper()
	h := tw.h
	mustEqual(t, h.thread(t, tw.ran.ThreadID).State, agentenkit.StateRunning, "the run is still working")
	close(tw.letBld)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	mustEqual(t, h.thread(t, tw.ran.ThreadID).State, agentenkit.StateCompleted, "the run finished normally")
	rec, _ := h.admin.Runs().Get(h.ctx, tw.ran.RunID)
	mustEqual(t, rec.Error, "", "no failure on the run")
	mustEqual(t, h.lastTerminal(tw.ran.ThreadID)["state"], "COMPLETED", "the wire says so too")
}

// Two answers land at the same moment. The first resume takes the lock and
// carries the run on; the second meets the lock while the thread still reads
// WAITING. It used to be redriven, and once the run worked past the redrive
// window it failed the run with "the run lock never cleared". Now it is
// dropped (the first one used every answer), and the run, working on past a
// real lease, finishes normally.
func TestDispatch_ATwinResumeNeverFailsTheRunItsTwinResumed(t *testing.T) {
	tw := newTwinResumes(t, true)
	h := tw.h
	done := make(chan error, 1)
	go func() {
		_, err := h.rt.Worker.HandleJob(h.ctx, tw.first)
		done <- err
	}()
	waitChan(t, tw.settling, "the first resume applies the answers")
	if _, err := h.rt.Worker.HandleJob(h.ctx, tw.second); err != nil {
		t.Fatal(err)
	}
	// Still parked when it looked: dropped, with one delayed check left a
	// lease later, in case the holder dies before it looks again.
	mustEqual(t, h.queue.Len(), 1, "one delayed check")
	mustEqual(t, h.queue.Items()[0].Kind, agentenkit.JobResume, "the check is a resume")
	mustEqual(t, h.queue.Delays()[0], 2*time.Second, "a second after the flag lapses")
	close(tw.letSet)
	waitChan(t, tw.building, "the resumed run works on")
	// Past one whole lease in real time: the lock is still there only
	// because the working run keeps renewing it.
	time.Sleep(1200 * time.Millisecond)
	mustEqual(t, h.kvGet(agentenkit.RunLockKey(tw.ran.ThreadID)) != "", true, "the working run still holds its lock")
	for i := 0; h.queue.Len() > 0; i++ {
		if i > 20 {
			t.Fatal("the twin never stopped coming back")
		}
		h.handleNext(t)
	}
	tw.finish(t, done)
}

// The same race, where the second resume first looks after the first one
// has already moved the thread back to RUNNING: the park is used up, so the
// second resume is dropped, not redriven.
func TestDispatch_AResumeForAnAlreadyResumedRunIsDropped(t *testing.T) {
	tw := newTwinResumes(t, false)
	h := tw.h
	done := make(chan error, 1)
	go func() {
		_, err := h.rt.Worker.HandleJob(h.ctx, tw.first)
		done <- err
	}()
	waitChan(t, tw.building, "the resumed run works on")
	if _, err := h.rt.Worker.HandleJob(h.ctx, tw.second); err != nil {
		t.Fatal(err)
	}
	// Dropped, not redriven, and on a RUNNING thread it leaves nothing behind:
	// there is no park left to pick up.
	mustEqual(t, h.queue.Len(), 0, "dropped, nothing queued")
	tw.finish(t, done)
}

// An answer that lands while the parking segment still holds the lock: its
// resume is dropped, and the parking segment, once it has let go of the
// lock, sees the park answered and queues the resume itself, at once rather
// than a lease later.
func TestDispatch_AnAnswerThatMeetsTheParkingSegmentIsResumedByItsLook(t *testing.T) {
	model := scripted(step{calls: []call{{"c1", "render", `{}`}}}, step{text: "rendered"})
	h := makeRuntime(t, model, func(c *agentenkit.AgentConfig) { c.HITLTTL = time.Hour })
	resumed := 0
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("render", func(ctx context.Context, _ map[string]any) (string, error) {
			if agentenkit.ApprovalFromContext(ctx) == nil {
				return "", agentenkit.ParkForInput(agentenkit.ParkRequest{Reason: "job"})
			}
			resumed++
			return `{"url":"https://cdn/x.png"}`, nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "render"})
	job, _ := h.queue.Shift()

	// The moment the park is announced, the parking segment still holds the
	// lock: the job finishes right then, and its resume is handled at once.
	var once sync.Once
	unsub, err := h.bus.Subscribe(h.ctx, ran.ThreadID, func(e agentenkit.AgentEvent) {
		if e.Type != "STATE_CHANGE" || payload(e)["state"] != string(agentenkit.StateWaitingForInput) {
			return
		}
		once.Do(func() {
			if h.kvGet(agentenkit.RunLockKey(ran.ThreadID)) == "" {
				t.Error("the parking segment should still hold the lock")
			}
			res, err := h.rt.HITL.Respond(h.ctx, agentenkit.RespondInput{ThreadID: ran.ThreadID, ToolCallID: "c1", Approved: true})
			if err != nil || !res.Delivered {
				t.Errorf("respond: %v %+v", err, res)
				return
			}
			resume, _ := h.queue.Shift()
			if resume.Kind != agentenkit.JobResume {
				t.Errorf("expected the resume, got %q", resume.Kind)
			}
			if _, err := h.rt.Worker.HandleJob(h.ctx, resume); err != nil {
				t.Error(err)
			}
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unsub() }()
	if _, err := h.rt.Worker.HandleJob(h.ctx, job); err != nil {
		t.Fatal(err)
	}
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateWaitingForInput, "still parked: the resume was dropped")
	mustEqual(t, resumed, 0, "nothing resumed yet")
	look := -1
	for i, it := range h.queue.Items() {
		if it.Kind == agentenkit.JobResume && h.queue.Delays()[i] == 0 {
			look = i
		}
	}
	if look < 0 {
		t.Fatalf("the parking segment's look queued no resume: %+v", h.queue.Items())
	}
	h.drain(t)
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "completed")
	mustEqual(t, resumed, 1, "the tool got its answer once")
}

// Only a park's answer or expiry skips the redrive. Any other delivery that
// meets its own run's lock keeps today's rule: it is redriven, and it fails
// the run if the lock never clears.
func TestDispatch_OnlyAParksAnswerSkipsTheRedrive(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "ok"}), func(c *agentenkit.AgentConfig) { c.RunMaxAttempts = 1; c.RunLockLease = time.Second })
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	if ok, err := h.storage.Threads().ClaimState(h.ctx, ran.ThreadID, agentenkit.StateQueued, agentenkit.StateWaitingForInput, ports.StorageContext{}); err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	_, _ = h.kv.Set(h.ctx, agentenkit.RunLockKey(ran.ThreadID), ran.RunID+"/earlier-delivery/w1", agentenkit.SetOptions{})
	h.handleNext(t) // redrive 1
	h.handleNext(t) // tries spent
	mustEqual(t, h.queue.Len(), 0, "no more redrives")
	rec, _ := h.admin.Runs().Get(h.ctx, ran.RunID)
	mustEqual(t, rec.Error, "the run lock never cleared", "the old give-up")
}
