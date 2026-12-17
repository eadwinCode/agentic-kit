package core

import (
	"strings"
	"testing"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// A host note is stored on a user row, but the user did not write it: a
// compaction must never keep it as the user's latest request.
func TestHostNote_IsNotAUserTurn(t *testing.T) {
	user := ports.MessageDTO{ID: "m1", Role: ports.RoleUser, Content: TextContent("build the page")}
	answer := ports.MessageDTO{ID: "m2", Role: ports.RoleAssistant, Content: TextContent("done")}
	note := ports.MessageDTO{ID: "m3", Role: ports.RoleUser, Content: hostNoteContent("mark your items done", FinishCheckSource, "r1")}

	if !isHostNote(note) || isHostNote(user) {
		t.Fatal("isHostNote")
	}
	if isUserTurn(note) {
		t.Fatal("a host note is not a person's turn")
	}
	if hasUserTurn([]ports.MessageDTO{answer, note}) {
		t.Fatal("hasUserTurn counted a host note")
	}
	if got := string(latestUserTurn([]ports.MessageDTO{user, answer, note})); got != string(user.Content) {
		t.Fatalf("latestUserTurn = %s, want the user's own turn", got)
	}
	// The model reads the note as plain user text.
	m := MessageFromDTO(note)
	if m.Role != "user" || len(m.Content) != 1 || m.Content[0].Text != "mark your items done" {
		t.Fatalf("model message = %+v", m)
	}
}

// A summary followed by a host note still goes as a user turn with the
// request it keeps: a host note does not count as the user's turn.
func TestHostNote_ASummaryBeforeANoteKeepsTheUserTurn(t *testing.T) {
	summary := ports.MessageDTO{ID: "s1", Role: ports.RoleSystem, Content: contextSummary("earlier work", "m1", TextContent("build the page"))}
	note := ports.MessageDTO{ID: "m3", Role: ports.RoleUser, Content: hostNoteContent("mark your items done", FinishCheckSource, "r1")}
	out := MessagesFromDTOs([]ports.MessageDTO{summary, note})
	if out[0].Role != "user" {
		t.Fatalf("summary role = %s, want user", out[0].Role)
	}
	text := ""
	for _, p := range out[0].Content {
		text += p.Text
	}
	if !strings.Contains(text, "build the page") {
		t.Fatalf("the kept request is lost: %q", text)
	}
}
