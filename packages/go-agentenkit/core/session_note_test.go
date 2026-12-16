package core

import (
	"fmt"
	"strings"
	"testing"
)

// The note lists live sessions and only the last few ended ones.
func TestSessionNote_CapsEndedSessions(t *testing.T) {
	var list []SessionInfo
	for i := range 8 {
		list = append(list, SessionInfo{Name: fmt.Sprintf("s%d", i), RunID: fmt.Sprintf("r%d", i), State: "completed"})
	}
	list = append(list, SessionInfo{Name: "s8", RunID: "r8", State: "running"})
	note := sessionNote(list)
	if !strings.Contains(note, "s8") || !strings.Contains(note, "s7") {
		t.Fatalf("live and newest ended sessions are listed: %q", note)
	}
	if strings.Contains(note, "- s0:") {
		t.Fatalf("the oldest ended session is not listed: %q", note)
	}
	if !strings.Contains(note, "3 older ended sessions not shown") {
		t.Fatalf("the note says how many it left out: %q", note)
	}
}
