package agentenkit_test

import (
	"context"
	"sync"
	"testing"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
)

// inheritRuntime is a runtime that keeps every key ResolveModel was given.
func inheritRuntime(t *testing.T, model *scriptedModel, tune ...func(*agentenkit.AgentConfig)) (*harness, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var keys []string
	h := makeRuntimeOpts(t, model, func(o *agentenkit.RuntimeOptions) {
		inner := o.ResolveModel
		o.ResolveModel = func(name string) (agentenkit.ResolvedModel, error) {
			mu.Lock()
			keys = append(keys, name)
			mu.Unlock()
			return inner(name)
		}
	}, tune...)
	return h, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), keys...)
	}
}

// mustNotResolveInherit fails when ResolveModel was ever given InheritModel.
func mustNotResolveInherit(t *testing.T, keys []string) {
	t.Helper()
	for _, k := range keys {
		if k == agentenkit.InheritModel {
			t.Fatalf("ResolveModel was given %q: %v", k, keys)
		}
	}
}

// The child's model, by its run record.
func childModels(t *testing.T, h *harness, threadID string) []string {
	t.Helper()
	var out []string
	for _, s := range subagentsOf(t, h, threadID).started {
		rec, _ := h.admin.Runs().Get(h.ctx, s.SubagentID)
		out = append(out, rec.Model)
	}
	return out
}

func TestSubagents_AProfileWithInheritModelRunsOnTheParentsModel(t *testing.T) {
	h, resolved := inheritRuntime(t, scripted(
		// The call asks for a model anyway: a profile ignores it.
		step{calls: []call{{"s1", "spawnSubagent", `{"name":"builder","instructions":"build","model":"picked-model"}`}}},
		step{text: "child: built"},
		step{text: "parent: done"},
	))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Subagents: &agentenkit.SubagentsConfig{AllowUnnamed: true, Profiles: map[string]agentenkit.SubagentProfile{
			"builder": {System: "You build.", Model: agentenkit.InheritModel},
		}},
	})
	// The run's own model, as an app would pick it per run.
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go", Model: "byok:team-1"})
	h.handleNext(t)

	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "state")
	mustStrings(t, childModels(t, h, ran.ThreadID), []string{"byok:team-1"}, "the child runs on the parent's model")
	for _, k := range resolved() {
		mustEqual(t, k, "byok:team-1", "every key ResolveModel was given")
	}
}

func TestSubagents_InheritModelChainsTwoDeep(t *testing.T) {
	h, resolved := inheritRuntime(t, scripted(
		step{calls: []call{{"s1", "spawnSubagent", `{"name":"planner","instructions":"plan"}`}}},
		// The planner (on its own model) spawns a builder, which inherits it.
		step{calls: []call{{"s2", "spawnSubagent", `{"name":"builder","instructions":"build"}`}}},
		// The builder spawns another builder, which inherits the same key.
		step{calls: []call{{"s3", "spawnSubagent", `{"name":"builder","instructions":"build more"}`}}},
		step{text: "inner builder: done"},
		step{text: "builder: done"},
		step{text: "planner: done"},
		step{text: "parent: done"},
	), func(c *agentenkit.AgentConfig) { c.SubagentMaxDepth = 3 })
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Subagents: &agentenkit.SubagentsConfig{Profiles: map[string]agentenkit.SubagentProfile{
			"planner": {System: "You plan.", Model: "planner-model"},
			"builder": {System: "You build.", Model: agentenkit.InheritModel},
		}},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go", Model: "byok:team-1"})
	h.handleNext(t)

	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "state")
	mustStrings(t, childModels(t, h, ran.ThreadID), []string{"planner-model", "planner-model", "planner-model"},
		"each builder takes the model of the run that spawned it")
	mustNotResolveInherit(t, resolved())
}

func TestSubagents_ConfigInheritModelForPlainSubagents(t *testing.T) {
	h, resolved := inheritRuntime(t, scripted(
		step{calls: []call{{"s1", "spawnSubagent", `{"name":"helper","instructions":"help"}`}}},
		step{text: "child: ok"},
		// A plain subagent may still name its own model.
		step{calls: []call{{"s2", "spawnSubagent", `{"name":"helper","instructions":"help","model":"gpt-4o-mini"}`}}},
		step{text: "child: ok"},
		step{text: "parent: done"},
	))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o", Subagents: &agentenkit.SubagentsConfig{Model: agentenkit.InheritModel},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go", Model: "auto:pick-1"})
	h.handleNext(t)

	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "state")
	mustStrings(t, childModels(t, h, ran.ThreadID), []string{"auto:pick-1", "gpt-4o-mini"}, "children's models")
	mustNotResolveInherit(t, resolved())
}

func TestSubagents_ToolRunSpawnSubagentInheritsTheParentsModel(t *testing.T) {
	h, resolved := inheritRuntime(t, scripted(
		step{calls: []call{{"c1", "delegate", `{}`}}},
		step{text: "child answer"},
		step{text: "parent done"},
	))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Subagents: &agentenkit.SubagentsConfig{Profiles: map[string]agentenkit.SubagentProfile{
			"builder": {System: "You build.", Model: agentenkit.InheritModel},
		}},
		Tools: []agentenkit.Tool{tool("delegate", func(ctx context.Context, _ map[string]any) (string, error) {
			run, _ := agentenkit.ToolRunFromContext(ctx)
			return run.SpawnSubagent(ctx, agentenkit.SubagentRequest{Name: "builder", Instructions: "build", Model: "picked-model"})
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "go", Model: "byok:team-1"})
	h.handleNext(t)

	mustEqual(t, h.lastTerminal(ran.ThreadID)["state"], "COMPLETED", "state")
	mustStrings(t, childModels(t, h, ran.ThreadID), []string{"byok:team-1"}, "the child runs on the parent's model")
	mustNotResolveInherit(t, resolved())
}
