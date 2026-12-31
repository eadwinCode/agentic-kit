package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// ThreadCursor is where a client is: the thread record's last seq, and its
// place in a run stream. On the wire (an SSE id:, or a cursor query) it is
// one string, "<seq> <streamId> <offset>", with "-" for a part it does not
// have. The TS runtime reads and writes the same form.
type ThreadCursor struct {
	Seq      int64
	StreamID string
	Offset   string
}

// FormatCursor is a cursor's wire form.
func FormatCursor(c ThreadCursor) string {
	dash := func(s string) string {
		if s == "" {
			return "-"
		}
		return s
	}
	return strconv.FormatInt(c.Seq, 10) + " " + dash(c.StreamID) + " " + dash(c.Offset)
}

// ParseCursor reads a cursor. A bare number is a record seq (what older
// clients send); anything unreadable is no cursor.
func ParseCursor(raw string) (ThreadCursor, bool) {
	parts := strings.Fields(raw)
	if len(parts) == 0 {
		return ThreadCursor{}, false
	}
	seq, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return ThreadCursor{}, false
	}
	c := ThreadCursor{Seq: seq}
	if len(parts) > 1 && parts[1] != "-" {
		c.StreamID = parts[1]
	}
	if len(parts) > 2 && parts[2] != "-" {
		c.Offset = parts[2]
	}
	return c, true
}

// Frame kinds.
const (
	FrameKindThread   = "thread"
	FrameKindStream   = "stream"
	FrameKindSnapshot = "snapshot"
)

// FollowFrame is one frame of a thread's follow: a thread event (a record
// entry, or a notice), an item from its run stream, or a SNAPSHOT when the
// stream the client was reading is gone. Its JSON is the TS runtime's.
type FollowFrame struct {
	Kind     string
	Event    *ports.AgentEvent
	StreamID string
	Item     *ports.StreamItem
	Snapshot *ports.ThreadSnapshot
}

// MarshalJSON writes the frame as {"kind": ..., ...}.
func (f FollowFrame) MarshalJSON() ([]byte, error) {
	switch f.Kind {
	case FrameKindThread:
		return json.Marshal(struct {
			Kind  string            `json:"kind"`
			Event *ports.AgentEvent `json:"event"`
		}{f.Kind, f.Event})
	case FrameKindStream:
		return json.Marshal(struct {
			Kind     string            `json:"kind"`
			StreamID string            `json:"streamId"`
			Item     *ports.StreamItem `json:"item"`
		}{f.Kind, f.StreamID, f.Item})
	case FrameKindSnapshot:
		return json.Marshal(struct {
			Kind     string                `json:"kind"`
			Snapshot *ports.ThreadSnapshot `json:"snapshot"`
		}{f.Kind, f.Snapshot})
	}
	return nil, fmt.Errorf("unknown frame kind %q", f.Kind)
}

// FollowThreadOptions tunes FollowThread.
type FollowThreadOptions struct {
	// Cursor is where the client is. Nil follows from now: the record from
	// the start, and the run stream in flight from what the messages lack.
	Cursor *ThreadCursor
	// LastMessageID is the last message the client has, so a SNAPSHOT
	// carries only newer ones.
	LastMessageID string
}

// FrameStream is a thread's follow. Read Frames() until it closes, then
// check Err().
type FrameStream struct {
	ch  chan FollowFrame
	mu  sync.Mutex
	err error
}

// Frames is the channel of frames. It closes when the context is cancelled
// or the follow failed.
func (s *FrameStream) Frames() <-chan FollowFrame { return s.ch }

// Err reports why the follow stopped, once Frames() is closed. Nil for a
// plain cancellation.
func (s *FrameStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// FollowThread is a thread live, as one sequence of frames (§2.2): its
// record entries and notices (subscribe first, replay after the cursor,
// never skip a seq; see FollowEvents), and its run streams. The stream the
// cursor names is read on from its offset; a RUN_STARTED moves the read to
// the new segment's stream. What is left of a segment's stream goes out
// before its RUN_ENDED. A stream that is gone becomes one SNAPSHOT frame,
// after which the follow carries on from the snapshot's stream. A
// stream whose end says it is incomplete (it was full, so events are
// missing) is followed by a SNAPSHOT too, so the client gets the
// segment's saved messages. Cancel ctx, or the follow outlives the client.
func FollowThread(ctx context.Context, deps ports.RuntimePorts, threadID string, opts FollowThreadOptions) (*FrameStream, error) {
	ctx, cancel := context.WithCancel(ctx)
	out := &FrameStream{ch: make(chan FollowFrame, 64)}
	var senders sync.WaitGroup
	fail := func(err error) {
		out.mu.Lock()
		if out.err == nil {
			out.err = err
		}
		out.mu.Unlock()
		cancel()
	}
	// sendMu keeps the frames in order around a cut stream's SNAPSHOT (see
	// sendItem): no other frame goes between the end item and its snapshot.
	var sendMu sync.Mutex
	// snapshotSeq is the LastEventSeq of the latest SNAPSHOT sent. A thread
	// event at or below it is in the snapshot already, so it is not sent
	// again: the client's cursor never moves back, and nothing shows twice.
	// sendMu guards it.
	var snapshotSeq int64 = -1
	// snapshotStreams are the open streams the SNAPSHOTs sent named. A
	// RUN_STARTED of one of them is in a snapshot already, even when it
	// was logged after the snapshot read the record: the snapshot reads the
	// record first and the stream after. sendMu guards it.
	snapshotStreams := map[string]bool{}
	// coveredLocked says a SNAPSHOT sent holds the event already.
	coveredLocked := func(e *ports.AgentEvent) bool {
		return (e.Seq > 0 && e.Seq <= snapshotSeq) ||
			(e.Type == "RUN_STARTED" && snapshotStreams[startedStream(e)])
	}
	sendLocked := func(f FollowFrame) bool {
		switch {
		case f.Kind == FrameKindSnapshot:
			snapshotSeq = max(snapshotSeq, f.Snapshot.LastEventSeq)
			if s := f.Snapshot.Stream; s != nil && s.End == nil {
				snapshotStreams[s.StreamID] = true
			}
		case f.Kind == FrameKindThread && coveredLocked(f.Event):
			return true
		}
		select {
		case out.ch <- f:
			return true
		case <-ctx.Done():
			return false
		}
	}
	send := func(f FollowFrame) bool {
		sendMu.Lock()
		defer sendMu.Unlock()
		return sendLocked(f)
	}
	// readStream reads a run stream on from `after`; replace restarts a
	// read of the same stream (see below).
	var readStream func(streamID, after string, fromCursor, replace bool)
	// cutSnapshotLocked sends the SNAPSHOT that follows an incomplete end:
	// the stream is missing events, and the saved messages have them all.
	// The worker closes the stream only after the segment's messages and
	// state are saved, so the snapshot has them. sendMu is held, so a frame
	// of the next segment can not land between the snapshot being taken and
	// sent, where the snapshot would wipe it from the client's view. When
	// the next segment has started already, the snapshot names its stream,
	// and the follow reads on from there: its RUN_STARTED is in the
	// snapshot, so the thread follow does not start that read.
	cutSnapshotLocked := func() bool {
		snap, err := ThreadSnapshotOf(ctx, deps, threadID, opts.LastMessageID)
		if err != nil {
			fail(err)
			return false
		}
		if snap == nil {
			return true
		}
		if !sendLocked(FollowFrame{Kind: FrameKindSnapshot, Snapshot: snap}) {
			return false
		}
		if snap.Stream != nil && snap.Stream.End == nil {
			// From the snapshot's offset, even if that stream is read
			// already: a read from its start would send again what the
			// snapshot holds.
			readStream(snap.Stream.StreamID, snap.Stream.Offset, false, true)
		}
		return true
	}

	// The stream being read, the offset of its last item sent, whether its
	// end item was sent, and the read's own stop. readMu guards them; take
	// it after sendMu.
	var readMu sync.Mutex
	var readingID, readingAt string
	var readingEnded bool
	var stopRead context.CancelFunc
	// stopReadLocked stops the read in flight. readMu is held.
	stopReadLocked := func() {
		if stopRead != nil {
			stopRead()
		}
		readingID, readingAt, readingEnded, stopRead = "", "", false, nil
	}

	// sendItem sends a stream item, and after an incomplete end, a SNAPSHOT
	// of the thread. An item of a read that was stopped meanwhile is not
	// sent: another stream is read now.
	sendItem := func(rctx context.Context, streamID string, item *ports.StreamItem) bool {
		sendMu.Lock()
		defer sendMu.Unlock()
		if rctx.Err() != nil {
			return false
		}
		if !sendLocked(FollowFrame{Kind: FrameKindStream, StreamID: streamID, Item: item}) {
			return false
		}
		readMu.Lock()
		if readingID == streamID {
			readingAt, readingEnded = item.Offset, ports.IsStreamEnd(item.Event)
		}
		readMu.Unlock()
		return !ports.IsIncompleteEnd(item.Event) || cutSnapshotLocked()
	}

	readStream = func(streamID, after string, fromCursor, replace bool) {
		readMu.Lock()
		if readingID == streamID && !replace {
			readMu.Unlock()
			return
		}
		stopReadLocked()
		rctx, stop := context.WithCancel(ctx)
		readingID, readingAt, stopRead = streamID, after, stop
		readMu.Unlock()
		senders.Add(1)
		go func() {
			defer senders.Done()
			for item, err := range deps.Streams.Read(rctx, streamID, after) {
				if err != nil {
					if !errors.Is(err, ports.ErrStreamGone) {
						fail(err)
						return
					}
					// Only a stream the client was already reading needs a
					// catch-up: one a RUN_STARTED named was never on its screen.
					if fromCursor && rctx.Err() == nil {
						snap, err := ThreadSnapshotOf(ctx, deps, threadID, opts.LastMessageID)
						if err != nil {
							fail(err)
							return
						}
						if snap != nil && send(FollowFrame{Kind: FrameKindSnapshot, Snapshot: snap}) &&
							snap.Stream != nil && snap.Stream.End == nil {
							readStream(snap.Stream.StreamID, snap.Stream.Offset, false, true)
						}
					}
					return
				}
				if !sendItem(rctx, streamID, &item) {
					return // another stream is read now, or the follow ended
				}
			}
		}()
	}

	// sendRestLocked ends the read in flight when e says its segment is
	// over: its own RUN_ENDED, or the RUN_STARTED of the next one. It stops
	// the read and sends the items it had not come to, up to the end item,
	// so they come before what the record holds next (the answer to a
	// question the segment asked, say). It takes what the stream holds now
	// and never waits, so a stream its worker did not close holds nothing
	// up. sendMu is held.
	sendRestLocked := func(e *ports.AgentEvent) bool {
		if e.Seq <= 0 || (e.Type != "RUN_ENDED" && e.Type != "RUN_STARTED") {
			return true
		}
		readMu.Lock()
		streamID, at := readingID, readingAt
		over := (startedStream(e) == streamID) == (e.Type == "RUN_ENDED")
		if streamID == "" || readingEnded || !over {
			readMu.Unlock()
			return true
		}
		stopReadLocked()
		readMu.Unlock()
		rest, err := deps.Streams.Snapshot(ctx, streamID, at)
		if err != nil {
			fail(err)
			return false
		}
		if rest == nil {
			return true
		}
		for i := range rest.Items {
			if !sendLocked(FollowFrame{Kind: FrameKindStream, StreamID: streamID, Item: &rest.Items[i]}) {
				return false
			}
		}
		return !ports.IsIncompleteEnd(rest.End) || cutSnapshotLocked()
	}

	// cutEnded are the streams whose RUN_ENDED says incomplete. sendMu
	// guards it.
	cutEnded := map[string]bool{}
	// sendThread sends a thread event, and on a RUN_STARTED moves the read
	// to the new stream. All under sendMu, so a SNAPSHOT can not go out
	// between the check that it holds the event and the read starting.
	sendThread := func(e *ports.AgentEvent) bool {
		sendMu.Lock()
		defer sendMu.Unlock()
		if e.Type == "RUN_ENDED" && endedIncomplete(e) {
			cutEnded[startedStream(e)] = true
		}
		// An event a SNAPSHOT holds is not sent, and its RUN_STARTED starts
		// no read: that stream is in the snapshot, or over.
		if coveredLocked(e) {
			return true
		}
		id := ""
		if e.Type == "RUN_STARTED" && e.Seq > 0 && deps.Streams != nil {
			id = startedStream(e)
		}
		// The next segment started before the cut stream's end item was
		// read. That end item and its SNAPSHOT would be lost with the read,
		// so the SNAPSHOT goes now: it holds this start, and names the new
		// stream, which is read on from its offset.
		readMu.Lock()
		cutUnread := id != "" && readingID != "" && !readingEnded && cutEnded[readingID]
		if cutUnread {
			stopReadLocked()
		}
		readMu.Unlock()
		if cutUnread {
			return cutSnapshotLocked()
		}
		if !sendRestLocked(e) {
			return false
		}
		if coveredLocked(e) {
			return true // the rest ended in a SNAPSHOT, which holds it
		}
		if !sendLocked(FollowFrame{Kind: FrameKindThread, Event: e}) {
			return false
		}
		if id != "" {
			readStream(id, "", false, false)
		}
		return true
	}

	var since int64 = -1
	if opts.Cursor != nil {
		since = opts.Cursor.Seq
	}
	if deps.Streams != nil {
		// A cursor comes from the client: its stream is read only when it is
		// this thread's. Any other is treated as gone, so the client gets a
		// SNAPSHOT of its own thread and never another thread's events.
		own, sawCutEnd := false, false
		if opts.Cursor != nil && opts.Cursor.StreamID != "" {
			if snap, err := deps.Streams.Snapshot(ctx, opts.Cursor.StreamID, ""); err == nil && snap != nil {
				own = snap.Meta.ThreadID == threadID
				// The client is at a cut stream's end item already: it may
				// have dropped before the SNAPSHOT that follows it. It gets
				// that SNAPSHOT now, the same way as for a stream that is gone.
				n := len(snap.Items)
				sawCutEnd = ports.IsIncompleteEnd(snap.End) && n > 0 && snap.Items[n-1].Offset == opts.Cursor.Offset
			}
		}
		if own && !sawCutEnd {
			readStream(opts.Cursor.StreamID, opts.Cursor.Offset, true, false)
		} else if opts.Cursor != nil && opts.Cursor.StreamID != "" {
			snap, err := ThreadSnapshotOf(ctx, deps, threadID, opts.LastMessageID)
			if err != nil {
				cancel()
				return nil, err
			}
			if snap != nil {
				// sendMu is taken here, before the thread follow starts, so
				// the SNAPSHOT is the first frame out: a thread or stream
				// frame sent before it would be wiped by it.
				sendMu.Lock()
				senders.Add(1)
				go func() {
					defer senders.Done()
					defer sendMu.Unlock()
					if sendLocked(FollowFrame{Kind: FrameKindSnapshot, Snapshot: snap}) && snap.Stream != nil && snap.Stream.End == nil {
						readStream(snap.Stream.StreamID, snap.Stream.Offset, false, true)
					}
				}()
			}
		} else {
			// No stream cursor: start from what the messages lack, as a
			// snapshot would. A segment that started after the cursor is left
			// to the record, which has its RUN_STARTED: sent here too, it
			// would come twice, and before the segments it follows.
			current, err := SnapshotStreamOf(ctx, deps, threadID)
			if err != nil {
				cancel()
				return nil, err
			}
			if opts.Cursor != nil && current != nil {
				started, err := deps.Storage.Events.Latest(ctx, threadID, "RUN_STARTED")
				if err != nil {
					cancel()
					return nil, err
				}
				if started != nil && started.Seq > since {
					current = nil
				}
			}
			if current != nil {
				senders.Add(1)
				go func() {
					defer senders.Done()
					for i := range current.Items {
						if !sendItem(ctx, current.StreamID, &current.Items[i]) {
							return
						}
					}
					if current.End == nil {
						readStream(current.StreamID, current.Offset, false, false)
					}
				}()
			}
		}
	}

	thread, err := FollowEvents(ctx, deps, threadID, FollowOptions{Since: since})
	if err != nil {
		cancel()
		return nil, err
	}
	senders.Add(1)
	go func() {
		defer senders.Done()
		for e := range thread.Events() {
			if !sendThread(&e) {
				return
			}
		}
		if err := thread.Err(); err != nil {
			fail(err)
		}
	}()

	go func() {
		<-ctx.Done()
		senders.Wait()
		close(out.ch)
	}()
	return out, nil
}

// FollowFrameSSE is the SSE frame for a follow frame. A frame that moves the
// client's cursor carries it as its id:, so a browser that reconnects sends
// it back as Last-Event-ID; a notice carries none, and leaves it as it was.
func FollowFrameSSE(f FollowFrame, cursor *ThreadCursor) string {
	moved := false
	switch f.Kind {
	case FrameKindThread:
		if f.Event.Seq > 0 {
			cursor.Seq, moved = f.Event.Seq, true
		}
	case FrameKindStream:
		cursor.StreamID, cursor.Offset, moved = f.StreamID, f.Item.Offset, true
	case FrameKindSnapshot:
		cursor.Seq, cursor.StreamID, cursor.Offset = f.Snapshot.LastEventSeq, "", ""
		if s := f.Snapshot.Stream; s != nil {
			cursor.StreamID, cursor.Offset = s.StreamID, s.Offset
		}
		moved = true
	}
	data, _ := json.Marshal(f)
	if !moved {
		return fmt.Sprintf("data: %s\n\n", data)
	}
	return fmt.Sprintf("id: %s\ndata: %s\n\n", FormatCursor(*cursor), data)
}

// FollowSSE is a thread's follow, encoded as Server-Sent Events. It is a
// WriterTo and an http.Handler rather than a Response, because half the
// ecosystem has its own response type.
type FollowSSE struct {
	Headers map[string]string
	frames  *FrameStream
	cursor  ThreadCursor
	retryMs int
	// agUI, when set, sends AG-UI events instead of our frames.
	agUI *AgUIState
}

// ToFollowSSE wraps a FrameStream for SSE; cursor is where the client was.
func ToFollowSSE(frames *FrameStream, cursor *ThreadCursor, retryMs int) *FollowSSE {
	at := ThreadCursor{Seq: -1}
	if cursor != nil {
		at = *cursor
	}
	return &FollowSSE{Headers: SSEHeaders, frames: frames, cursor: at, retryMs: retryMs}
}

// AsAgUI sends the follow as AG-UI events (opt-in) for a thread.
func (s *FollowSSE) AsAgUI(threadID string) *FollowSSE {
	s.agUI = NewAgUIState(threadID)
	return s
}

// Err reports why the underlying follow stopped.
func (s *FollowSSE) Err() error { return s.frames.Err() }

// WriteTo writes frames until the follow ends, flushing after each one when
// w is an http.Flusher.
func (s *FollowSSE) WriteTo(w io.Writer) (int64, error) {
	flusher, _ := w.(http.Flusher)
	var total int64
	write := func(frame string) error {
		n, err := io.WriteString(w, frame)
		total += int64(n)
		if err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	}
	if s.retryMs > 0 {
		if err := write(fmt.Sprintf("retry: %d\n\n", s.retryMs)); err != nil {
			return total, err
		}
	}
	for f := range s.frames.Frames() {
		frame := ""
		if s.agUI != nil {
			var err error
			if frame, err = AgUIFrameSSE(f, &s.cursor, s.agUI); err != nil {
				return total, err
			}
		} else {
			frame = FollowFrameSSE(f, &s.cursor)
		}
		if err := write(frame); err != nil {
			return total, err
		}
	}
	return total, s.frames.Err()
}

// ServeHTTP sets the SSE headers and writes the stream. Create the follow
// with the request's context so a hang-up stops it.
func (s *FollowSSE) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	for k, v := range s.Headers {
		w.Header().Set(k, v)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = s.WriteTo(w)
}

// startedStream is the stream a RUN_STARTED names.
func startedStream(e *ports.AgentEvent) string {
	var p struct {
		StreamID string `json:"streamId"`
	}
	_ = json.Unmarshal(e.Payload, &p)
	return p.StreamID
}

// endedIncomplete says a RUN_ENDED's stream is missing events.
func endedIncomplete(e *ports.AgentEvent) bool {
	var p struct {
		Incomplete bool `json:"incomplete"`
	}
	_ = json.Unmarshal(e.Payload, &p)
	return p.Incomplete
}
