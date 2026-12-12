package agentenkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/memory"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/core"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// A run stream store has a limit on items per stream (Flow: 20,000). An
// append past it is refused, but the end item from Close never is. The TS
// package runs the same cases under the same names
// (test/stream-limit.test.ts).

// fullStreams refuses appends that would take a stream past limit items,
// the way Flow answers 413 StreamFull. Close is never refused.
type fullStreams struct {
	*memory.RunStreams
	limit int

	mu       sync.Mutex
	count    map[string]int
	refused  int
	afterCut int // appends tried after the first refusal
}

func newFullStreams(limit int) *fullStreams {
	return &fullStreams{RunStreams: memory.NewRunStreams(), limit: limit, count: map[string]int{}}
}

func (f *fullStreams) Append(ctx context.Context, streamID string, events []ports.StreamEvent) ([]string, error) {
	f.mu.Lock()
	if f.refused > 0 {
		f.afterCut++
	}
	if f.count[streamID]+len(events) > f.limit {
		f.refused++
		f.mu.Unlock()
		return nil, errors.New("413 StreamFull")
	}
	f.count[streamID] += len(events)
	f.mu.Unlock()
	return f.RunStreams.Append(ctx, streamID, events)
}

func limitRuntime(t *testing.T, model *scriptedModel, limit int) (*harness, *fullStreams) {
	t.Helper()
	streams := newFullStreams(limit)
	h := makeRuntimeOpts(t, model, func(o *agentenkit.RuntimeOptions) { o.Streams = streams }, func(c *agentenkit.AgentConfig) {
		c.StreamFlush = 0
		c.RunMaxAttempts = 1
	})
	return h, streams
}

// lookupAgent calls lookup once, then answers "the final answer".
func lookupAgent(h *harness) *agentenkit.AgentHandle {
	return h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("lookup", func(context.Context, map[string]any) (string, error) {
			return "ok", nil
		})},
	})
}

func lookupScript() *scriptedModel {
	return scripted(step{calls: []call{{"c1", "lookup", `{"q":"x"}`}}}, step{text: "the final answer"})
}

func TestStreamLimit(t *testing.T) {
	t.Run("a refused append stops the stream, and its end says it is incomplete", func(t *testing.T) {
		// RUN_STARTED, TOOL_CALL_START + TOOL_CALL_END, TOOL_CALL_RESULT fit;
		// the step's STEP_FINISHED is refused.
		h, streams := limitRuntime(t, lookupScript(), 4)
		ran := h.run(t, lookupAgent(h), agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)

		got := streamItems(t, streams.RunStreams, ran.RunID+":1")
		mustStrings(t, itemTypes(got), []string{
			"RUN_STARTED", "TOOL_CALL_START", "TOOL_CALL_END", "TOOL_CALL_RESULT", "RUN_FINISHED",
		}, "no gap: nothing after the refusal")
		mustEqual(t, streams.afterCut, 0, "no append is tried after the refusal")
		end := got[len(got)-1].Event.(*ports.RunFinishedEvent)
		mustEqual(t, end.Status, "finished", "status")
		mustEqual(t, end.Incomplete, true, "the end says the stream is incomplete")

		logged, err := h.rt.Events.Since(h.ctx, ran.ThreadID, -1, nil)
		must(t, err)
		var p map[string]any
		for _, e := range logged {
			if e.Type == "RUN_ENDED" {
				must(t, json.Unmarshal(e.Payload, &p))
			}
		}
		mustEqual(t, p["incomplete"], true, "RUN_ENDED says so too")
	})

	t.Run("a stream with no refusal ends without the incomplete flag", func(t *testing.T) {
		h, streams := limitRuntime(t, lookupScript(), 1000)
		ran := h.run(t, lookupAgent(h), agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)
		got := streamItems(t, streams.RunStreams, ran.RunID+":1")
		raw, err := ports.EncodeStreamEvent(got[len(got)-1].Event)
		must(t, err)
		mustEqual(t, strings.Contains(string(raw), "incomplete"), false, "no incomplete field")
	})

	t.Run("a client following a run past the limit still gets its final message", func(t *testing.T) {
		h, _ := limitRuntime(t, lookupScript(), 4)
		ran := h.run(t, lookupAgent(h), agentenkit.RunInput{Prompt: "hi"})
		snap, err := h.rt.GetThreadSnapshot(h.ctx, ran.ThreadID, nil)
		must(t, err)
		had := snap.Messages[len(snap.Messages)-1].ID // the user's turn

		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{LastMessageID: had})
		must(t, err)
		time.Sleep(10 * time.Millisecond)
		h.handleNext(t)

		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			return len(f) > 0 && f[len(f)-1].Kind == core.FrameKindSnapshot
		})
		mustEqual(t, strings.Contains(strings.Join(frameTexts(frames), ""), "the final answer"), false,
			"the final text never reached the stream")
		var end *ports.RunFinishedEvent
		for _, f := range frames {
			if f.Kind == core.FrameKindStream {
				if e, ok := f.Item.Event.(*ports.RunFinishedEvent); ok {
					end = e
				}
			}
		}
		if end == nil || !end.Incomplete {
			t.Fatal("the incomplete end comes before the SNAPSHOT")
		}
		got := frames[len(frames)-1].Snapshot
		mustEqual(t, string(got.Thread.State), "COMPLETED", "the snapshot has the run's end state")
		last := got.Messages[len(got.Messages)-1]
		mustEqual(t, string(last.Role), "assistant", "last message")
		raw, _ := json.Marshal(last.Content)
		mustEqual(t, strings.Contains(string(raw), "the final answer"), true, "the SNAPSHOT has the final message")
		mustEqual(t, got.Messages[0].ID != had, true, "only messages after the client's last")
		mustStrings(t, itemTypes(got.Stream.Items), []string{"RUN_FINISHED"}, "a cut stream's snapshot keeps only its end")
	})

	t.Run("a client that reconnects after the cut end gets the SNAPSHOT too", func(t *testing.T) {
		h, streams := limitRuntime(t, lookupScript(), 4)
		ran := h.run(t, lookupAgent(h), agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)
		items := streamItems(t, streams.RunStreams, ran.RunID+":1")

		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{
			Cursor: "0 " + ran.RunID + ":1 " + items[1].Offset,
		})
		must(t, err)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			return len(f) > 0 && f[len(f)-1].Kind == core.FrameKindSnapshot
		})
		raw, _ := json.Marshal(frames[len(frames)-1].Snapshot.Messages)
		mustEqual(t, strings.Contains(string(raw), "the final answer"), true, "the SNAPSHOT has the final message")
	})

	t.Run("a client that dropped right after the cut end gets the SNAPSHOT on reconnect", func(t *testing.T) {
		h, streams := limitRuntime(t, lookupScript(), 4)
		ran := h.run(t, lookupAgent(h), agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)
		items := streamItems(t, streams.RunStreams, ran.RunID+":1")

		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{
			Cursor: "0 " + ran.RunID + ":1 " + items[len(items)-1].Offset, // the end item
		})
		must(t, err)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			return len(f) > 0 && f[len(f)-1].Kind == core.FrameKindSnapshot
		})
		raw, _ := json.Marshal(frames[len(frames)-1].Snapshot.Messages)
		mustEqual(t, strings.Contains(string(raw), "the final answer"), true, "the SNAPSHOT has the final message")
	})

	t.Run("a stream the sweep closes for a dead worker ends incomplete", func(t *testing.T) {
		h, streams := limitRuntime(t, lookupScript(), 1000)
		deps := h.rt.Ports(nil)
		seg := core.OpenSegment(h.ctx, deps, "t1", "run1")
		seg.Push(h.ctx, &ports.TextMessageStartEvent{MessageID: "m1", Role: "assistant"})
		core.CloseLostSegment(h.ctx, deps, "t1", "run1", "worker died")
		got := streamItems(t, streams.RunStreams, "run1:1")
		end := got[len(got)-1].Event.(*ports.RunErrorEvent)
		mustEqual(t, end.Status+"/"+end.Error, "lost/worker died", "the sweep's end")
		mustEqual(t, end.Incomplete, true, "it may have lost events, so it says it is incomplete")
	})
}
