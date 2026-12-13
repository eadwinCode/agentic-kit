package agentenkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"strconv"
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

// nextFrame is the next frame, or a failure after a second.
func nextFrame(t *testing.T, stream *core.FrameStream) core.FollowFrame {
	t.Helper()
	select {
	case f, ok := <-stream.Frames():
		if !ok {
			t.Fatal("the follow ended")
		}
		return f
	case <-time.After(time.Second):
		t.Fatal("no frame within a second")
	}
	return core.FollowFrame{}
}

// fullStreams refuses appends that would take a stream past limit items
// with ports.ErrStreamFull, the way the Flow adapter reports Flow's 413
// StreamFull. Close is never refused. With failAt set, that append (1 is
// the first) fails once with some other error.
type fullStreams struct {
	*memory.RunStreams
	limit  int
	failAt int

	mu       sync.Mutex
	count    map[string]int
	calls    int
	refused  int
	afterCut int // appends tried after the first refusal
	dropped  int // items in the append that failAt failed
	// holdEndOf is a stream whose end item a reader does not get until it
	// stops: the end is in the store, but not read yet.
	holdEndOf string
}

func (f *fullStreams) Read(ctx context.Context, streamID, after string) iter.Seq2[ports.StreamItem, error] {
	return func(yield func(ports.StreamItem, error) bool) {
		for item, err := range f.RunStreams.Read(ctx, streamID, after) {
			f.mu.Lock()
			hold := streamID == f.holdEndOf && err == nil && ports.IsStreamEnd(item.Event)
			f.mu.Unlock()
			if hold {
				<-ctx.Done()
				return
			}
			if !yield(item, err) {
				return
			}
		}
	}
}

// slowBus takes a while to publish APP_SLOW, like a remote bus, and
// closes started when it begins.
type slowBus struct {
	*memory.Bus
	started chan struct{}
}

func (b slowBus) Publish(ctx context.Context, threadID string, event ports.AgentEvent) error {
	if event.Type == "APP_SLOW" {
		close(b.started)
		time.Sleep(30 * time.Millisecond)
	}
	return b.Bus.Publish(ctx, threadID, event)
}

func newFullStreams(limit int) *fullStreams {
	return &fullStreams{RunStreams: memory.NewRunStreams(), limit: limit, count: map[string]int{}}
}

func (f *fullStreams) Append(ctx context.Context, streamID string, events []ports.StreamEvent) ([]string, error) {
	f.mu.Lock()
	f.calls++
	if f.calls == f.failAt {
		f.dropped = len(events)
		f.mu.Unlock()
		return nil, errors.New("503 Service Unavailable")
	}
	if f.refused > 0 {
		f.afterCut++
	}
	if f.count[streamID]+len(events) > f.limit {
		f.refused++
		f.mu.Unlock()
		return nil, fmt.Errorf("%w: 413 StreamFull", ports.ErrStreamFull)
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

	t.Run("another append error drops that batch only, and the stream goes on whole at its end", func(t *testing.T) {
		clean, cleanStreams := limitRuntime(t, lookupScript(), 1000)
		cleanRan := clean.run(t, lookupAgent(clean), agentenkit.RunInput{Prompt: "hi"})
		clean.handleNext(t)
		want := len(streamItems(t, cleanStreams.RunStreams, cleanRan.RunID+":1"))

		h, streams := limitRuntime(t, lookupScript(), 1000)
		streams.failAt = 2 // the append after RUN_STARTED
		ran := h.run(t, lookupAgent(h), agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)

		got := streamItems(t, streams.RunStreams, ran.RunID+":1")
		mustEqual(t, streams.dropped > 0, true, "an append failed")
		mustEqual(t, len(got), want-streams.dropped, "only the failed batch is missing")
		raw, _ := json.Marshal(got)
		mustEqual(t, strings.Contains(string(raw), "the final answer"), true, "later appends went on")
		end := got[len(got)-1].Event.(*ports.RunFinishedEvent)
		mustEqual(t, end.Incomplete, false, "the stream is not cut, so its end is not marked")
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
		// Follow is listening once it returns, so the run is read live.
		h.handleNext(t)

		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			return len(f) > 0 && f[len(f)-1].Kind == core.FrameKindSnapshot
		})
		var streamed []string
		for _, f := range frames {
			if f.Kind == core.FrameKindStream {
				streamed = append(streamed, f.Item.Event.StreamEventType())
			}
		}
		mustEqual(t, len(streamed) > 0 && streamed[0] == "RUN_STARTED", true, "it read the stream live, from its start")
		mustEqual(t, strings.Contains(strings.Join(streamed, " "), "TOOL_CALL_START"), true, "it read the tool call live")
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
		first := nextFrame(t, stream)
		if first.Kind != core.FrameKindSnapshot {
			t.Fatalf("the SNAPSHOT is the first frame; got %s", first.Kind)
		}
		raw, _ := json.Marshal(first.Snapshot.Messages)
		mustEqual(t, strings.Contains(string(raw), "the final answer"), true, "the SNAPSHOT has the final message")
		// The thread events the snapshot holds are not sent again: the next
		// frame is the next segment's start, after the snapshot's last seq.
		core.OpenSegment(h.ctx, h.rt.Ports(nil), ran.ThreadID, "run2")
		next := nextFrame(t, stream)
		if next.Kind != core.FrameKindThread {
			t.Fatalf("want a thread frame, got %s", next.Kind)
		}
		mustEqual(t, next.Event.Type, "RUN_STARTED", "the next frame")
		mustEqual(t, next.Event.Seq > first.Snapshot.LastEventSeq, true, "it is after the snapshot's last seq")
	})

	t.Run("a reconnect at the cut end reads on from the next segment the SNAPSHOT names", func(t *testing.T) {
		h, streams := limitRuntime(t, lookupScript(), 4)
		ran := h.run(t, lookupAgent(h), agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)
		items := streamItems(t, streams.RunStreams, ran.RunID+":1")
		// The next segment starts. The client saw its start notice, so its
		// seq is past it, then dropped before any item of the new stream.
		seg := core.OpenSegment(h.ctx, h.rt.Ports(nil), ran.ThreadID, "run2")
		seg.Push(h.ctx, &ports.TextMessageStartEvent{MessageID: "m2", Role: "assistant"})
		seg.Flush(h.ctx)
		logged, err := h.rt.Events.Since(h.ctx, ran.ThreadID, -1, nil)
		must(t, err)
		seq := logged[len(logged)-1].Seq

		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{
			Cursor: strconv.FormatInt(seq, 10) + " " + ran.RunID + ":1 " + items[len(items)-1].Offset,
		})
		must(t, err)
		first := nextFrame(t, stream)
		if first.Kind != core.FrameKindSnapshot {
			t.Fatalf("the SNAPSHOT is the first frame; got %s", first.Kind)
		}
		raw, _ := json.Marshal(first.Snapshot.Messages)
		mustEqual(t, strings.Contains(string(raw), "the final answer"), true, "the SNAPSHOT has the final message")
		mustEqual(t, first.Snapshot.Stream != nil && first.Snapshot.Stream.StreamID == "run2:1", true, "it names the next segment's stream")
		// New items of the next segment come live.
		seg.Push(h.ctx, &ports.TextMessageContentEvent{MessageID: "m2", Delta: "live"})
		seg.Flush(h.ctx)
		next := nextFrame(t, stream)
		c, ok := next.Item.Event.(*ports.TextMessageContentEvent)
		mustEqual(t, next.Kind == core.FrameKindStream && next.StreamID == "run2:1" && ok && c.Delta == "live", true,
			"the next segment's new item comes live")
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

func TestAfterCut(t *testing.T) {
	t.Run("a client reading the cut stream follows the next segment live, when it started before the SNAPSHOT", func(t *testing.T) {
		h, streams := limitRuntime(t, lookupScript(), 4)
		ran := h.run(t, lookupAgent(h), agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)
		items := streamItems(t, streams.RunStreams, ran.RunID+":1")
		// The next segment (a queued message, say) starts before the client
		// reaches the cut end, so the SNAPSHOT names its stream.
		seg := core.OpenSegment(h.ctx, h.rt.Ports(nil), ran.ThreadID, "run2")
		seg.Push(h.ctx, &ports.TextMessageStartEvent{MessageID: "m2", Role: "assistant"})
		seg.Flush(h.ctx)
		logged, err := h.rt.Events.Since(h.ctx, ran.ThreadID, -1, nil)
		must(t, err)
		seq := logged[len(logged)-1].Seq

		// The client is still reading the cut stream, before its end.
		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{
			Cursor: strconv.FormatInt(seq, 10) + " " + ran.RunID + ":1 " + items[1].Offset,
		})
		must(t, err)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			return len(f) > 0 && f[len(f)-1].Kind == core.FrameKindSnapshot
		})
		snap := frames[len(frames)-1].Snapshot
		mustEqual(t, snap.Stream != nil && snap.Stream.StreamID == "run2:1", true, "the SNAPSHOT names the next segment's stream")
		// The next segment's new items come live.
		seg.Push(h.ctx, &ports.TextMessageContentEvent{MessageID: "m2", Delta: "live"})
		seg.Flush(h.ctx)
		next := nextFrame(t, stream)
		c, ok := next.Item.Event.(*ports.TextMessageContentEvent)
		mustEqual(t, next.Kind == core.FrameKindStream && next.StreamID == "run2:1" && ok && c.Delta == "live", true,
			"the next segment's new item comes live")
	})

	t.Run("an app's events after a cut go on the bus", func(t *testing.T) {
		h, streams := limitRuntime(t, lookupScript(), 2)
		deps := h.rt.Ports(nil)
		var mu sync.Mutex
		var seen []string
		unsubscribe, err := deps.Bus.Subscribe(h.ctx, "t1", func(e ports.AgentEvent) {
			if strings.HasPrefix(e.Type, "APP_") {
				mu.Lock()
				seen = append(seen, e.Type)
				mu.Unlock()
			}
		})
		must(t, err)
		defer func() { _ = unsubscribe() }()
		seg := core.OpenSegment(h.ctx, deps, "t1", "run1") // RUN_STARTED: 1 item
		_, err = h.rt.Events.PublishEvent(h.ctx, "t1", "APP_BEFORE", map[string]int{"n": 1}, agentenkit.PublishStateOptions{})
		must(t, err) // 2 items: on the stream
		seg.Push(h.ctx,
			&ports.TextMessageStartEvent{MessageID: "m1", Role: "assistant"},
			&ports.CustomEvent{Name: "APP_IN_REFUSED_BATCH", Value: json.RawMessage(`{"n":2}`)},
		) // refused: the stream is cut
		mustEqual(t, seg.Cut(), true, "the stream is cut")
		_, err = h.rt.Events.PublishEvent(h.ctx, "t1", "APP_AFTER", map[string]int{"n": 3}, agentenkit.PublishStateOptions{})
		must(t, err)
		seg.Flush(h.ctx)

		mu.Lock()
		mustStrings(t, seen, []string{"APP_IN_REFUSED_BATCH", "APP_AFTER"}, "the app's events the stream could not take")
		mu.Unlock()
		mustStrings(t, itemTypes(streamItems(t, streams.RunStreams, "run1:1")), []string{"RUN_STARTED", "CUSTOM"}, "APP_BEFORE only")
	})

	t.Run("a bus handler that publishes again after a cut does not hang, and the order holds", func(t *testing.T) {
		h, _ := limitRuntime(t, lookupScript(), 1)
		deps := h.rt.Ports(nil)
		var mu sync.Mutex
		var seen []string
		unsubscribe, err := deps.Bus.Subscribe(h.ctx, "t1", func(e ports.AgentEvent) {
			if !strings.HasPrefix(e.Type, "APP_") {
				return
			}
			mu.Lock()
			seen = append(seen, e.Type)
			mu.Unlock()
			// An app that answers one event with another, from its handler.
			if e.Type == "APP_X" {
				_, _ = h.rt.Events.PublishEvent(h.ctx, "t1", "APP_REPLY", map[string]any{}, agentenkit.PublishStateOptions{})
			}
		})
		must(t, err)
		defer func() { _ = unsubscribe() }()
		seg := core.OpenSegment(h.ctx, deps, "t1", "run1")                                // RUN_STARTED: the 1 item
		seg.Push(h.ctx, &ports.TextMessageStartEvent{MessageID: "m1", Role: "assistant"}) // refused: cut
		mustEqual(t, seg.Cut(), true, "the stream is cut")

		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = h.rt.Events.PublishEvent(h.ctx, "t1", "APP_X", map[string]any{}, agentenkit.PublishStateOptions{})
			_, _ = h.rt.Events.PublishEvent(h.ctx, "t1", "APP_Y", map[string]any{}, agentenkit.PublishStateOptions{})
			seg.Flush(h.ctx)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("hung")
		}
		mu.Lock()
		defer mu.Unlock()
		mustStrings(t, seen, []string{"APP_X", "APP_REPLY", "APP_Y"}, "in order, the reply right after what it answers")
	})

	t.Run("a client gets the SNAPSHOT when the next segment starts before the cut end item is read", func(t *testing.T) {
		h, streams := limitRuntime(t, lookupScript(), 4)
		ran := h.run(t, lookupAgent(h), agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)
		items := streamItems(t, streams.RunStreams, ran.RunID+":1")
		streams.mu.Lock()
		streams.holdEndOf = ran.RunID + ":1" // its end is stored, but the reader has not got it
		streams.mu.Unlock()
		logged, err := h.rt.Events.Since(h.ctx, ran.ThreadID, -1, nil)
		must(t, err)
		var ended int64
		for _, e := range logged {
			if e.Type == "RUN_ENDED" {
				ended = e.Seq
			}
		}
		seg := core.OpenSegment(h.ctx, h.rt.Ports(nil), ran.ThreadID, "run2") // the next segment starts

		// The client is reading the cut stream; the record follow is before its RUN_ENDED.
		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{
			Cursor: strconv.FormatInt(ended-1, 10) + " " + ran.RunID + ":1 " + items[1].Offset,
		})
		must(t, err)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			return len(f) > 0 && f[len(f)-1].Kind == core.FrameKindSnapshot
		})
		snap := frames[len(frames)-1].Snapshot
		raw, _ := json.Marshal(snap.Messages)
		mustEqual(t, strings.Contains(string(raw), "the final answer"), true, "the SNAPSHOT has the final message")
		mustEqual(t, snap.Stream != nil && snap.Stream.StreamID == "run2:1", true, "it names the next segment's stream")
		// Then the next segment, live.
		seg.Push(h.ctx, &ports.TextMessageContentEvent{MessageID: "m2", Delta: "live"})
		seg.Flush(h.ctx)
		next := nextFrame(t, stream)
		c, ok := next.Item.Event.(*ports.TextMessageContentEvent)
		mustEqual(t, next.Kind == core.FrameKindStream && next.StreamID == "run2:1" && ok && c.Delta == "live", true,
			"the next segment's new item comes live")
	})

	t.Run("a cut segment's app events go on the bus before its RUN_ENDED, even when the bus is slow", func(t *testing.T) {
		streams := newFullStreams(1)
		bus := slowBus{memory.NewBus(), make(chan struct{})}
		h := makeRuntimeOpts(t, lookupScript(), func(o *agentenkit.RuntimeOptions) {
			o.Streams, o.Bus = streams, bus
		}, func(c *agentenkit.AgentConfig) { c.StreamFlush = 0 })
		var mu sync.Mutex
		var seen []string
		unsubscribe, err := bus.Subscribe(h.ctx, "t1", func(e ports.AgentEvent) {
			if e.Type == "APP_SLOW" || e.Type == "RUN_ENDED" {
				mu.Lock()
				seen = append(seen, e.Type)
				mu.Unlock()
			}
		})
		must(t, err)
		defer func() { _ = unsubscribe() }()
		seg := core.OpenSegment(h.ctx, h.rt.Ports(nil), "t1", "run1")                     // RUN_STARTED: the 1 item
		seg.Push(h.ctx, &ports.TextMessageStartEvent{MessageID: "m1", Role: "assistant"}) // refused: cut
		mustEqual(t, seg.Cut(), true, "the stream is cut")
		sending := make(chan struct{})
		go func() {
			defer close(sending)
			_, _ = h.rt.Events.PublishEvent(h.ctx, "t1", "APP_SLOW", map[string]any{}, agentenkit.PublishStateOptions{})
		}()
		<-bus.started // the send is under way
		seg.Close(h.ctx, &ports.RunFinishedEvent{Status: "finished"})
		<-sending
		mu.Lock()
		defer mu.Unlock()
		mustStrings(t, seen, []string{"APP_SLOW", "RUN_ENDED"}, "the app event goes before RUN_ENDED")
	})

	t.Run("a run's OnSettle event after a cut reaches the client", func(t *testing.T) {
		h, streams := limitRuntime(t, lookupScript(), 4)
		settler := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
			Name: "settler", Model: "gpt-4o",
			Tools: []agentenkit.Tool{tool("lookup", func(context.Context, map[string]any) (string, error) {
				return "ok", nil
			})},
			OnSettle: func(ctx context.Context, info agentenkit.RunFinishInfo) error {
				_, err := h.rt.Events.PublishEvent(ctx, info.ThreadID, "APP_RUN_SETTLED",
					map[string]string{"state": string(info.State)}, agentenkit.PublishStateOptions{})
				return err
			},
		})
		ran := h.run(t, settler, agentenkit.RunInput{Prompt: "hi"})
		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{})
		must(t, err)
		h.handleNext(t)

		got := streamItems(t, streams.RunStreams, ran.RunID+":1")
		mustEqual(t, ports.IsIncompleteEnd(got[len(got)-1].Event), true, "the stream was cut")
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			return len(f) > 0 && f[len(f)-1].Kind == core.FrameKindThread && f[len(f)-1].Event.Type == "APP_RUN_SETTLED"
		})
		mustEqual(t, string(frames[len(frames)-1].Event.Payload), `{"state":"COMPLETED"}`, "the event reaches the client")
	})
}
