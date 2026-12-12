package core

import (
	"reflect"
	"sync"
	"testing"
)

// The TS runtime runs the same cases (test/stream-limit.test.ts).

func batch(chunks ...map[string]any) []map[string]any {
	var mu sync.Mutex
	var out []map[string]any
	b := newChunkBatcher(func(p map[string]any) {
		mu.Lock()
		defer mu.Unlock()
		out = append(out, p)
	})
	for _, c := range chunks {
		b.push(c)
	}
	b.flush()
	mu.Lock()
	defer mu.Unlock()
	return out
}

func argsDelta(id, delta string) map[string]any {
	return map[string]any{"type": "tool-call-delta", "toolCallId": id, "toolName": "write", "argsTextDelta": delta}
}

func TestChunkBatcher_MergesToolCallDeltasOfOneCall(t *testing.T) {
	got := batch(
		map[string]any{"type": "tool-call-streaming-start", "toolCallId": "c1", "toolName": "write"},
		argsDelta("c1", `{"pa`), argsDelta("c1", `th":"a`), argsDelta("c1", `.txt"}`),
		argsDelta("c2", `{}`),
		map[string]any{"type": "text-delta", "textDelta": "Do"}, map[string]any{"type": "text-delta", "textDelta": "ne"},
	)
	want := []map[string]any{
		{"type": "tool-call-streaming-start", "toolCallId": "c1", "toolName": "write"},
		argsDelta("c1", `{"path":"a.txt"}`),
		argsDelta("c2", `{}`),
		{"type": "text-delta", "textDelta": "Done"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}

func TestChunkBatcher_AnotherChunkSendsTheHeldDeltaFirst(t *testing.T) {
	got := batch(
		argsDelta("c1", `{"a":`), argsDelta("c1", `1}`),
		map[string]any{"type": "tool-call", "toolCallId": "c1", "toolName": "write", "args": map[string]any{"a": 1}},
		argsDelta("c1", `x`),
	)
	if len(got) != 3 || got[0]["argsTextDelta"] != `{"a":1}` || got[1]["type"] != "tool-call" || got[2]["argsTextDelta"] != "x" {
		t.Fatalf("got %v", got)
	}
}
