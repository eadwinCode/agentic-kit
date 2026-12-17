package core

import (
	"strings"
	"testing"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// With no parent model known, InheritModel fails the spawn: it never falls
// back to another model.
func TestNestedModelName_InheritWithNoParentModelFails(t *testing.T) {
	profile := &ports.SubagentProfile{Model: ports.InheritModel}

	// A nested spawner with no model of its own: the dispatch ticket's model
	// is the main run's, not this parent's, so it must not be used.
	nested := &SubagentCtx{Depth: 1, Descriptor: &ports.NestedDescriptor{AgentID: "a1"}, Resume: ports.ResumeInfo{Model: "main-model"}}
	if _, err := nestedModelName(nested, profile, ""); err == nil || !strings.Contains(err.Error(), "parent's model is not known") {
		t.Fatalf("err = %v", err)
	}

	// The main run with no model at all.
	if _, err := nestedModelName(&SubagentCtx{}, profile, ""); err == nil {
		t.Fatal("no parent model must fail")
	}

	// The main run falls back to its dispatch ticket, which is its own model.
	got, err := nestedModelName(&SubagentCtx{Resume: ports.ResumeInfo{Model: "main-model"}}, profile, "")
	if err != nil || got != "main-model" {
		t.Fatalf("got %q, %v", got, err)
	}
}
