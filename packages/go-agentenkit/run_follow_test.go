package agentenkit_test

import (
	"context"
	"iter"
	"slices"
	"strings"
	"testing"
	"time"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/memory"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/core"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// Workstream S6: a follow reads the thread record and its run streams as
// one sequence. The TS package runs the same cases under the same names
// (test/run-follow.test.ts).

// readUntil reads frames until done holds, or fails after a second.
func readUntil(t *testing.T, stream *core.FrameStream, done func([]core.FollowFrame) bool) []core.FollowFrame {
	t.Helper()
	var frames []core.FollowFrame
	timeout := time.After(time.Second)
	for !done(frames) {
		select {
		case f, ok := <-stream.Frames():
			if !ok {
				t.Fatal("follow closed")
			}
			frames = append(frames, f)
		case <-timeout:
			t.Fatalf("timed out; got %d frames", len(frames))
		}
	}
	return frames
}

func frameTexts(frames []core.FollowFrame) []string {
	var out []string
	for _, f := range frames {
		if f.Kind == core.FrameKindStream {
			if c, ok := f.Item.Event.(*ports.TextMessageContentEvent); ok {
				out = append(out, c.Delta)
			}
		}
	}
	return out
}

func frameEnds(frames []core.FollowFrame) int {
	n := 0
	for _, f := range frames {
		if f.Kind == core.FrameKindStream {
			if _, ok := f.Item.Event.(*ports.RunFinishedEvent); ok {
				n++
			}
		}
	}
	return n
}

// stalledStreams holds up the read of one stream: it gives `gives` items,
// then nothing until the read is stopped, as a slow store does.
type stalledStreams struct {
	*memory.RunStreams
	streamID string
	gives    int
}

func (s stalledStreams) Read(ctx context.Context, streamID, after string) iter.Seq2[ports.StreamItem, error] {
	read := s.RunStreams.Read(ctx, streamID, after)
	if streamID != s.streamID {
		return read
	}
	return func(yield func(ports.StreamItem, error) bool) {
		n := 0
		for item, err := range read {
			if n == s.gives {
				<-ctx.Done()
				return
			}
			n++
			if !yield(item, err) {
				return
			}
		}
	}
}

func TestRunFollow(t *testing.T) {
	// The client dropped inside a segment, and came back after the next one
	// ran: the rest of the first is still being read when the second starts.
	for _, gives := range []int{0, 1} {
		t.Run("the next segment's start waits for the rest of the last one", func(t *testing.T) {
			streams := memory.NewRunStreams()
			h := makeRuntimeOpts(t, scripted(step{text: "x"}), func(o *agentenkit.RuntimeOptions) {
				o.Streams = stalledStreams{RunStreams: streams, streamID: "run1:1", gives: gives}
			}, func(c *agentenkit.AgentConfig) { c.StreamFlush = 0 })
			seg := core.OpenSegment(h.ctx, h.rt.Ports(nil), "t1", "run1")
			seg.Push(h.ctx, &ports.TextMessageContentEvent{MessageID: "m1", Delta: "seen "})
			seen := streamItems(t, streams, "run1:1")[1]
			seg.Push(h.ctx,
				&ports.TextMessageContentEvent{MessageID: "m1", Delta: "a "},
				&ports.TextMessageContentEvent{MessageID: "m1", Delta: "b "})
			seg.Close(h.ctx, &ports.RunFinishedEvent{Status: "parked"})
			next := core.OpenSegment(h.ctx, h.rt.Ports(nil), "t1", "run1")
			next.Push(h.ctx, &ports.TextMessageContentEvent{MessageID: "m2", Delta: "c"})
			next.Close(h.ctx, &ports.RunFinishedEvent{Status: "finished"})

			ctx, cancel := context.WithCancel(h.ctx)
			defer cancel()
			stream, err := h.rt.Events.Follow(ctx, "t1", agentenkit.FollowStateOptions{Cursor: "1 run1:1 " + seen.Offset})
			must(t, err)
			frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
				return len(f) > 0 && f[len(f)-1].StreamID == "run1:2" && ports.IsStreamEnd(f[len(f)-1].Item.Event)
			})
			mustStrings(t, frameTexts(frames), []string{"a ", "b ", "c"}, "nothing lost, nothing twice")
			mustEqual(t, frameEnds(frames), 2, "both ends")
			end := slices.IndexFunc(frames, func(f core.FollowFrame) bool {
				return f.StreamID == "run1:1" && ports.IsStreamEnd(f.Item.Event)
			})
			start := slices.IndexFunc(frames, func(f core.FollowFrame) bool {
				return f.Kind == core.FrameKindThread && f.Event.Type == "RUN_STARTED"
			})
			mustEqual(t, end < start, true, "the start comes after the last segment's end")
		})
	}

	t.Run("the rest of an incomplete segment ends in a SNAPSHOT", func(t *testing.T) {
		streams := memory.NewRunStreams()
		h := makeRuntimeOpts(t, scripted(step{text: "x"}), func(o *agentenkit.RuntimeOptions) {
			o.Streams = stalledStreams{RunStreams: streams, streamID: "lost:1"}
		}, func(c *agentenkit.AgentConfig) { c.StreamFlush = 0 })
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
		h.handleNext(t)
		core.OpenSegment(h.ctx, h.rt.Ports(nil), ran.ThreadID, "lost")
		core.CloseLostSegment(h.ctx, h.rt.Ports(nil), ran.ThreadID, "lost", "worker died")
		logged, err := h.rt.Events.Since(h.ctx, ran.ThreadID, -1, nil)
		must(t, err)
		// The client has the record up to RUN_ENDED, so it is not told
		// again that the stream is incomplete.
		cursor := core.FormatCursor(core.ThreadCursor{Seq: logged[len(logged)-1].Seq, StreamID: "lost:1"})
		core.OpenSegment(h.ctx, h.rt.Ports(nil), ran.ThreadID, "run2")

		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{Cursor: cursor})
		must(t, err)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			return len(f) > 0 && f[len(f)-1].Kind == core.FrameKindSnapshot
		})
		for _, f := range frames {
			mustEqual(t, f.Kind == core.FrameKindThread && f.Event.Type == "RUN_STARTED", false, "the SNAPSHOT holds the start")
		}
	})

	t.Run("the rest of a segment comes before what the record holds after its end", func(t *testing.T) {
		streams := memory.NewRunStreams()
		h := makeRuntimeOpts(t, scripted(step{text: "x"}), func(o *agentenkit.RuntimeOptions) {
			o.Streams = stalledStreams{RunStreams: streams, streamID: "run1:1"}
		}, func(c *agentenkit.AgentConfig) { c.StreamFlush = 0 })
		deps := h.rt.Ports(nil)
		seg := core.OpenSegment(h.ctx, deps, "t1", "run1")
		seen := streamItems(t, streams, "run1:1")[0]
		_, err := core.Publish(h.ctx, deps, "t1", "INPUT_REQUIRED", map[string]any{"toolCallId": "c1", "toolName": "send", "arguments": map[string]any{}})
		must(t, err)
		seg.Close(h.ctx, &ports.RunFinishedEvent{Status: "parked"})
		_, err = core.Publish(h.ctx, deps, "t1", "HITL_RESPONSE", map[string]any{"toolCallId": "c1", "approved": true})
		must(t, err)
		core.OpenSegment(h.ctx, deps, "t1", "run1")

		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, "t1", agentenkit.FollowStateOptions{Cursor: "1 run1:1 " + seen.Offset})
		must(t, err)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool { return len(f) > 0 && f[len(f)-1].StreamID == "run1:2" })
		asked := slices.IndexFunc(frames, func(f core.FollowFrame) bool {
			return f.StreamID == "run1:1" && f.Item.Event.StreamEventType() == "INPUT_REQUIRED"
		})
		answered := slices.IndexFunc(frames, func(f core.FollowFrame) bool {
			return f.Kind == core.FrameKindThread && f.Event.Type == "HITL_RESPONSE"
		})
		mustEqual(t, asked >= 0 && asked < answered, true, "the question comes before its answer")
	})

	t.Run("a client with no stream gets each segment it missed once, in order", func(t *testing.T) {
		h, _ := streamRuntime(t, scripted(step{text: "x"}))
		deps := h.rt.Ports(nil)
		for _, run := range []string{"a", "b"} {
			seg := core.OpenSegment(h.ctx, deps, "t1", run)
			seg.Push(h.ctx, &ports.TextMessageContentEvent{MessageID: run, Delta: run})
			seg.Close(h.ctx, &ports.RunFinishedEvent{Status: "finished"})
		}

		// The client's page had no stream: its last one was long over.
		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, "t1", agentenkit.FollowStateOptions{Cursor: "0 - -"})
		must(t, err)
		// b's end and the record's last entry come in either order.
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			ended := slices.ContainsFunc(f, func(f core.FollowFrame) bool {
				return f.Kind == core.FrameKindThread && f.Event.Type == "RUN_ENDED" && f.Event.RunID == "b"
			})
			return ended && len(frameTexts(f)) >= 2 && frameEnds(f) >= 2
		})
		mustStrings(t, frameTexts(frames), []string{"a", "b"}, "each segment's text once")
		mustEqual(t, frameEnds(frames), 2, "each segment's end once")
	})

	t.Run("follow moves to the next run's stream on its start notice", func(t *testing.T) {
		h, _ := streamRuntime(t, scripted(step{text: "first"}, step{text: "second"}))
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "a"})
		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{})
		must(t, err)
		time.Sleep(10 * time.Millisecond)
		h.handleNext(t)
		h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "b"})
		h.handleNext(t)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool { return frameEnds(f) == 2 })
		mustStrings(t, frameTexts(frames), []string{"first", "second"}, "both runs' text")
		streams := map[string]bool{}
		for _, f := range frames {
			if f.Kind == core.FrameKindStream {
				streams[f.StreamID] = true
			}
		}
		mustEqual(t, len(streams), 2, "one stream per run")
	})

	t.Run("a reconnect with Last-Event-ID resumes inside the stream", func(t *testing.T) {
		h, streams := streamRuntime(t, scripted(step{text: "x"}))
		seg := core.OpenSegment(h.ctx, h.rt.Ports(nil), "t1", "run1")
		seg.Push(h.ctx,
			&ports.TextMessageStartEvent{MessageID: "m1", Role: "assistant"},
			&ports.TextMessageContentEvent{MessageID: "m1", Delta: "seen "})
		seen := streamItems(t, streams, "run1:1")[2]
		seg.Push(h.ctx, &ports.TextMessageContentEvent{MessageID: "m1", Delta: "new"})
		seg.Close(h.ctx, &ports.RunFinishedEvent{Status: "finished"})

		// The browser sends back the id of the last frame it got.
		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, "t1", agentenkit.FollowStateOptions{Cursor: "-1 run1:1 " + seen.Offset})
		must(t, err)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool { return frameEnds(f) == 1 })
		mustStrings(t, frameTexts(frames), []string{"new"}, "only what came after")
	})

	t.Run("a reconnect to a gone stream gets one SNAPSHOT with only the newer messages, on the same connection", func(t *testing.T) {
		h, streams := streamRuntime(t, scripted(step{text: "one"}, step{text: "two"}))
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "a"})
		h.handleNext(t)
		snap, err := h.rt.GetThreadSnapshot(h.ctx, ran.ThreadID, nil)
		must(t, err)
		had := snap.Messages[len(snap.Messages)-1].ID
		second := h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: "b"})
		h.handleNext(t)
		must(t, streams.Delete(h.ctx, ran.RunID+":1")) // past its grace window

		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, ran.ThreadID, agentenkit.FollowStateOptions{
			Cursor: "0 " + ran.RunID + ":1 1", LastMessageID: had,
		})
		must(t, err)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			for _, x := range f {
				if x.Kind == core.FrameKindSnapshot {
					return true
				}
			}
			return false
		})
		var got *ports.ThreadSnapshot
		for _, f := range frames {
			if f.Kind == core.FrameKindSnapshot {
				got = f.Snapshot
			}
		}
		var roles []string
		for _, m := range got.Messages {
			roles = append(roles, string(m.Role))
		}
		mustStrings(t, roles, []string{"user", "assistant"}, "run b's messages only")
		mustEqual(t, got.Stream.StreamID, second.RunID+":1", "and run b's stream")
	})

	t.Run("a cursor naming another thread's stream is never read", func(t *testing.T) {
		h, _ := streamRuntime(t, scripted(step{text: "secret"}, step{text: "mine"}))
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
		other := h.run(t, chat, agentenkit.RunInput{Prompt: "a"})
		h.handleNext(t)
		own := h.run(t, chat, agentenkit.RunInput{Prompt: "b"}) // a thread of its own
		h.handleNext(t)

		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		stream, err := h.rt.Events.Follow(ctx, own.ThreadID, agentenkit.FollowStateOptions{Cursor: "0 " + other.RunID + ":1 1"})
		must(t, err)
		frames := readUntil(t, stream, func(f []core.FollowFrame) bool {
			for _, x := range f {
				if x.Kind == core.FrameKindSnapshot {
					return true
				}
			}
			return false
		})
		for _, d := range frameTexts(frames) {
			if d == "secret" {
				t.Fatal("another thread's stream was read")
			}
		}
		for _, f := range frames {
			if f.Kind == core.FrameKindSnapshot {
				mustEqual(t, f.Snapshot.Thread.ID, own.ThreadID, "its own thread instead")
			}
		}
	})

	t.Run("the sse id carries the record seq and the stream position", func(t *testing.T) {
		at := core.ThreadCursor{Seq: 4}
		thread := core.FollowFrameSSE(core.FollowFrame{Kind: core.FrameKindThread, Event: &ports.AgentEvent{ThreadID: "t", Seq: 5, Type: "X"}}, &at)
		if !strings.HasPrefix(thread, "id: 5 - -\n") {
			t.Fatalf("thread frame: %q", thread)
		}
		item := core.FollowFrameSSE(core.FollowFrame{Kind: core.FrameKindStream, StreamID: "r1:2", Item: &ports.StreamItem{
			Offset: "9", Event: &ports.TextMessageContentEvent{MessageID: "m", Delta: "d"},
		}}, &at)
		if !strings.HasPrefix(item, "id: 5 r1:2 9\n") {
			t.Fatalf("stream frame: %q", item)
		}
		notice := core.FollowFrameSSE(core.FollowFrame{Kind: core.FrameKindThread, Event: &ports.AgentEvent{ThreadID: "t", Type: "HEARTBEAT"}}, &at)
		if strings.Contains(notice, "id:") {
			t.Fatalf("a notice leaves the browser's cursor as it was: %q", notice)
		}
	})

	t.Run("a cursor reads its wire form and a bare seq", func(t *testing.T) {
		c, ok := core.ParseCursor("5 r1:2 9")
		mustEqual(t, ok && c == core.ThreadCursor{Seq: 5, StreamID: "r1:2", Offset: "9"}, true, "full")
		c, ok = core.ParseCursor("5 - -")
		mustEqual(t, ok && c == core.ThreadCursor{Seq: 5}, true, "record only")
		c, ok = core.ParseCursor("12")
		mustEqual(t, ok && c == core.ThreadCursor{Seq: 12}, true, "bare seq")
		_, ok = core.ParseCursor("junk")
		mustEqual(t, ok, false, "junk")
		mustEqual(t, core.FormatCursor(core.ThreadCursor{Seq: 3, StreamID: "r:1", Offset: "1-0"}), "3 r:1 1-0", "format")
	})

	t.Run("stream content does not go on the bus while a segment is open", func(t *testing.T) {
		h, _ := streamRuntime(t, scripted(step{text: "hello"}))
		chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
		ran := h.run(t, chat, agentenkit.RunInput{Prompt: "a"})
		h.handleNext(t)
		var onBus []string
		for _, e := range h.events(ran.ThreadID, "") {
			onBus = append(onBus, e.Type)
		}
		joined := strings.Join(onBus, " ")
		if strings.Contains(joined, "CHUNK") || strings.Contains(joined, "STEP_COMMITTED") {
			t.Fatalf("stream content on the bus: %v", onBus)
		}
		if !strings.Contains(joined, "STATE_CHANGE") || !strings.Contains(joined, "RUN_STARTED") {
			t.Fatalf("thread notices missing: %v", onBus)
		}
	})
}
