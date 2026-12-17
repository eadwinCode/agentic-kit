package core

import (
	"context"
	"errors"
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

// An inherited key that does not resolve fails the spawn. It must not fall
// back to the main run's model, which below depth 1 is not the parent's.
func TestSpawnSubagent_InheritedKeyThatDoesNotResolveFails(t *testing.T) {
	sctx := &SubagentCtx{
		Depth: 1, Model: "parent-model",
		Descriptor: &ports.NestedDescriptor{AgentID: "a1", Model: "parent-model", Depth: 1},
		Resume:     ports.ResumeInfo{Model: "main-model"},
		Sub: ports.SubagentsConfig{Profiles: map[string]ports.SubagentProfile{
			"builder": {Model: ports.InheritModel},
		}},
		Ports: ports.RuntimePorts{
			Config: ports.AgentConfig{SubagentMaxDepth: 3},
			ResolveModel: func(name string) (ports.ResolvedModel, error) {
				return ports.ResolvedModel{}, errors.New("no such key")
			},
		},
	}
	out, err := spawnSubagent(context.Background(), sctx, spawnInput{Name: "builder", Instructions: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, `parent's model \"parent-model\" did not resolve`) {
		t.Fatalf("out = %s", out)
	}
}
