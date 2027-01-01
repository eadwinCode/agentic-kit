package agentenkit_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zendev-sh/goai/provider"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/memory"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/core"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/pricing"
)

// $10 per million input, $30 per million output. A step of 10 input + 5
// output is therefore 100 + 150 = 250 micros, a quarter of a cent.
var testTable = pricing.Table{
	"gpt-4o": {InputPerMillion: 10, OutputPerMillion: 30},
}

func withPricer(p agentenkit.Pricer) func(*agentenkit.RuntimeOptions) {
	return func(o *agentenkit.RuntimeOptions) { o.Pricer = p }
}

func TestCost_EveryCallIsPricedOnTheRowThatStoresIt(t *testing.T) {
	h := makeRuntimeOpts(t, scripted(
		step{calls: []call{{"c1", "probe", `{}`}}},
		step{text: "done"},
	), withPricer(testTable))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
			return `{"ok":true}`, nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	h.handleNext(t)

	rows := h.storage.UsageRows()
	mustEqual(t, len(rows), 2, "usage rows")
	for _, r := range rows {
		if r.Cost == nil {
			t.Fatal("row stored unpriced")
		}
		mustEqual(t, r.Cost.Micros, int64(250), "row cost")
		mustEqual(t, r.Cost.Currency, "USD", "currency")
		mustEqual(t, r.Cost.Source, "table", "source")
		mustEqual(t, r.Model, "gpt-4o", "registry key on the row")
	}

	// The read side sums money as well as tokens.
	u, err := h.rt.GetThreadUsage(h.ctx, ran.ThreadID, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, u.Tokens.CostMicros, int64(500), "thread cost")
	mustEqual(t, u.Tokens.Currency, "USD", "thread currency")
	mustEqual(t, u.Tokens.Unpriced, 0, "nothing unpriced")
	mustEqual(t, u.Tokens.TotalTokens, 30, "thread tokens")

	// And so does the admin run view, from the same rows.
	detail, err := h.rt.Admin.GetRun(h.ctx, ran.RunID)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, detail.Usage.CostMicros, int64(500), "run cost")
	mustEqual(t, len(detail.Usage.Lines), 1, "one agent on one model, one line")
	mustEqual(t, detail.Usage.Lines[0].Calls, 2, "calls on the line")
	mustEqual(t, detail.Usage.Lines[0].AgentName, "chat", "line agent")
}

func TestCost_WithoutAPricerRowsAreStoredUnpriced(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "done"}))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	h.handleNext(t)

	if h.storage.UsageRows()[0].Cost != nil {
		t.Fatal("priced with no pricer configured")
	}
	u, _ := h.rt.GetThreadUsage(h.ctx, ran.ThreadID, nil)
	mustEqual(t, u.Tokens.CostMicros, int64(0), "no money")
	// Unpriced above zero is how a reader tells "spent nothing" apart from
	// "nobody priced it".
	mustEqual(t, u.Tokens.Unpriced, 1, "unpriced calls counted")
}

func TestCost_AModelTheTableDoesNotKnowIsLeftUnpriced(t *testing.T) {
	h := makeRuntimeOpts(t, scripted(step{text: "done"}), withPricer(testTable))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "some-other-model"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	h.handleNext(t)

	u, _ := h.rt.GetThreadUsage(h.ctx, ran.ThreadID, nil)
	mustEqual(t, u.Tokens.Unpriced, 1, "missing price shows as a gap")
	mustEqual(t, u.Tokens.CostMicros, int64(0), "and never as a silent zero")
	// This resolver declares no wire id for the key, so the key is the id.
	mustEqual(t, h.storage.UsageRows()[0].ModelID, "some-other-model", "modelId falls back to the key")
}

func TestCost_OnFinishGetsTheWholeRunsBill(t *testing.T) {
	var got agentenkit.RunFinishInfo
	h := makeRuntimeOpts(t, scripted(
		step{calls: []call{{"c1", "probe", `{}`}}},
		step{text: "done"},
	), withPricer(testTable))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
			return `{}`, nil
		})},
		OnFinish: func(i agentenkit.RunFinishInfo) { got = i },
	})
	h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	h.handleNext(t)

	mustEqual(t, got.Usage.CostMicros, int64(500), "billed cost")
	mustEqual(t, got.Usage.Currency, "USD", "billed currency")
	mustEqual(t, got.Usage.Unpriced, 0, "nothing unpriced")
	// The bill is the lines: one per agent and model, ready to charge.
	mustEqual(t, len(got.Usage.Lines), 1, "bill lines")
	line := got.Usage.Lines[0]
	mustEqual(t, line.AgentName, "chat", "line names the agent")
	mustEqual(t, line.ModelID, "gpt-4o-2024-11-20", "line carries the wire id from resolveModel")
	mustEqual(t, line.Model, "gpt-4o", "line carries the registry key")
	mustEqual(t, line.Calls, 2, "calls")
	mustEqual(t, line.Estimated, 0, "no estimates")
	mustEqual(t, line.CostMicros, int64(500), "line cost")
}

func TestCost_BudgetStopsTheRunBetweenSteps(t *testing.T) {
	h := makeRuntimeOpts(t, scripted(
		step{calls: []call{{"c1", "probe", `{}`}}},
		step{calls: []call{{"c2", "probe", `{}`}}},
		step{text: "never reached"},
	), withPricer(testTable))
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
			return `{}`, nil
		})},
	})
	// 400 micros: the first step (250) stays under, the second crosses it.
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi", CostBudgetMicros: 400})
	mustEqual(t, h.queue.Items()[0].CostBudgetMicros, int64(400), "cap rides on the job")
	h.handleNext(t)

	// The step that crossed the line is kept in full; the next never starts.
	mustEqual(t, h.model.Calls(), 2, "model calls")
	ev := h.events(ran.ThreadID, "COST_BUDGET_EXHAUSTED")
	mustEqual(t, len(ev), 1, "COST_BUDGET_EXHAUSTED")
	p := payload(ev[0])
	mustEqual(t, p["costMicros"], float64(500), "spent")
	mustEqual(t, p["costBudgetMicros"], float64(400), "cap")
	mustEqual(t, p["currency"], "USD", "currency")
	// A money break is not a stop: the run completes, and says why.
	mustEqual(t, h.lastTerminal(ran.ThreadID)["stopReason"], "cost_budget", "stopReason")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "state")
}

// A host can replace the cost check, here with a live balance that other
// runs spend down between this run's steps. It is told the run, the step
// and whether another step follows, and stops the run the same clean way
// the money cap does.
func TestCost_AReplacedCostCheckStopsTheRunBetweenSteps(t *testing.T) {
	var mu sync.Mutex
	var asked []agentenkit.CostBudgetCheck
	left := int64(1_000)
	h := makeRuntimeOpts(t, scripted(
		step{calls: []call{{"c1", "probe", `{}`}}},
		step{calls: []call{{"c2", "probe", `{}`}}},
		step{text: "never reached"},
	), func(o *agentenkit.RuntimeOptions) {
		o.Pricer = testTable
		o.CheckCostBudgetExhausted = func(ctx context.Context, c agentenkit.CostBudgetCheck) (bool, error) {
			mu.Lock()
			defer mu.Unlock()
			asked = append(asked, c)
			if !c.WillContinue {
				return false, nil
			}
			left -= 600
			if left > 0 {
				return false, nil
			}
			return true, c.Publish(ctx, "COST_BUDGET_EXHAUSTED", map[string]any{"balanceMicros": left})
		}
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
			return `{}`, nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi", State: agentenkit.AgentRunState{"team": "t1"}})
	h.handleNext(t)

	// 400 left after the first step, -200 after the second: no third step.
	mustEqual(t, h.model.Calls(), 2, "model calls")
	mustEqual(t, len(asked), 2, "asked after each step")
	mustEqual(t, asked[0].RunID, ran.RunID, "asked about the run")
	mustEqual(t, asked[0].ThreadID, ran.ThreadID, "with its thread")
	mustEqual(t, asked[0].State["team"], "t1", "and its state")
	mustEqual(t, asked[0].WillContinue, true, "a step follows")
	mustEqual(t, asked[0].CostMicros > 0, true, "spend so far")
	mustEqual(t, asked[0].Step.Index, 1, "step index")
	mustEqual(t, asked[0].Step.FinishReason, "tool-calls", "step finish")
	mustEqual(t, len(asked[0].Step.Tools), 1, "step tools")
	mustEqual(t, asked[1].Step.Index, 2, "second step index")
	ev := h.events(ran.ThreadID, "COST_BUDGET_EXHAUSTED")
	mustEqual(t, len(ev), 1, "COST_BUDGET_EXHAUSTED")
	mustEqual(t, payload(ev[0])["balanceMicros"], float64(-200), "balance")
	mustEqual(t, h.lastTerminal(ran.ThreadID)["stopReason"], "cost_budget", "stopReason")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "state")
}

// The check is told when no step follows.
func TestCost_TheCostCheckIsToldWhenNoStepFollows(t *testing.T) {
	var mu sync.Mutex
	var willContinue []bool
	h := makeRuntimeOpts(t, scripted(
		step{calls: []call{{"c1", "probe", `{}`}}},
		step{text: "done"},
	), func(o *agentenkit.RuntimeOptions) {
		o.Pricer = testTable
		o.CheckCostBudgetExhausted = func(_ context.Context, c agentenkit.CostBudgetCheck) (bool, error) {
			mu.Lock()
			defer mu.Unlock()
			willContinue = append(willContinue, c.WillContinue)
			return false, nil
		}
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
			return `{}`, nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	h.handleNext(t)
	mustEqual(t, fmt.Sprint(willContinue), "[true false]", "willContinue")
	mustEqual(t, len(h.events(ran.ThreadID, "COST_BUDGET_EXHAUSTED")), 0, "no stop")
}

// A replaced token check decides alone: it can stop a run with no budget.
func TestCost_AReplacedTokenCheckDecidesAlone(t *testing.T) {
	h := makeRuntimeOpts(t, scripted(
		step{calls: []call{{"c1", "probe", `{}`}}},
		step{text: "done"},
	), func(o *agentenkit.RuntimeOptions) {
		o.CheckTokenBudgetExhausted = func(_ context.Context, c agentenkit.TokenBudgetCheck) (bool, error) {
			return c.Step.Index >= 1, nil
		}
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
			return `{}`, nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 1, "model calls")
	mustEqual(t, len(h.events(ran.ThreadID, "TOKEN_BUDGET_EXHAUSTED")), 0, "no event, this check sends none")
	mustEqual(t, h.lastTerminal(ran.ThreadID)["stopReason"], "token_budget", "stopReason")
	mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "state")
}

// Each check is handed the default as Super, so a host can keep the cap and
// add its own rule on top.
func TestCost_EachCheckIsHandedTheDefaultAsSuper(t *testing.T) {
	var mu sync.Mutex
	var tokenSuper, extra int
	h := makeRuntimeOpts(t, scripted(
		step{calls: []call{{"c1", "probe", `{}`}}},
		step{calls: []call{{"c2", "probe", `{}`}}},
		step{text: "never reached"},
	), func(o *agentenkit.RuntimeOptions) {
		o.Pricer = testTable
		o.CheckTokenBudgetExhausted = func(ctx context.Context, c agentenkit.TokenBudgetCheck) (bool, error) {
			if c.Super == nil {
				t.Error("token check got no Super")
				return false, nil
			}
			mu.Lock()
			tokenSuper++
			mu.Unlock()
			return c.Super(ctx, c)
		}
		o.CheckCostBudgetExhausted = func(ctx context.Context, c agentenkit.CostBudgetCheck) (bool, error) {
			if c.Super == nil {
				t.Error("cost check got no Super")
				return false, nil
			}
			if stop, err := c.Super(ctx, c); stop || err != nil {
				return stop, err
			}
			mu.Lock()
			extra++ // the host's own rule, which never stops the run here
			mu.Unlock()
			return false, nil
		}
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
			return `{}`, nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi", CostBudgetMicros: 400})
	h.handleNext(t)

	mustEqual(t, h.model.Calls(), 2, "model calls")
	mustEqual(t, tokenSuper, 2, "token check got Super each step")
	mustEqual(t, extra, 1, "own rule ran once, under the cap")
	ev := h.events(ran.ThreadID, "COST_BUDGET_EXHAUSTED")
	mustEqual(t, len(ev), 1, "COST_BUDGET_EXHAUSTED")
	mustEqual(t, payload(ev[0])["costBudgetMicros"], float64(400), "from the default")
	mustEqual(t, h.lastTerminal(ran.ThreadID)["stopReason"], "cost_budget", "stopReason")
}

// failingBus fails to publish one event type.
type failingBus struct {
	ports.EventBus
	typ string
}

func (b failingBus) Publish(ctx context.Context, threadID string, event ports.AgentEvent) error {
	if event.Type == b.typ {
		return errors.New("bus down")
	}
	return b.EventBus.Publish(ctx, threadID, event)
}

// A budget event that fails to publish still stops the run at its cap, as
// in TS.
func TestCost_TheCapStopsTheRunWhenItsEventFailsToPublish(t *testing.T) {
	h := makeRuntimeOpts(t, scripted(
		step{calls: []call{{"c1", "probe", `{}`}}},
		step{calls: []call{{"c2", "probe", `{}`}}},
		step{text: "never reached"},
	), func(o *agentenkit.RuntimeOptions) {
		o.Pricer = testTable
		o.Bus = failingBus{EventBus: o.Bus, typ: "COST_BUDGET_EXHAUSTED"}
	})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
			return `{}`, nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi", CostBudgetMicros: 400})
	h.handleNext(t)
	mustEqual(t, h.model.Calls(), 2, "model calls")
	mustEqual(t, h.lastTerminal(ran.ThreadID)["stopReason"], "cost_budget", "stopReason")
}

// A check that errors or panics is read as false, as a throw is in TS.
func TestCost_ACheckThatFailsIsReadAsFalse(t *testing.T) {
	for name, check := range map[string]agentenkit.CheckCostBudgetExhaustedFunc{
		"error": func(context.Context, agentenkit.CostBudgetCheck) (bool, error) {
			return true, errors.New("balance store down")
		},
		"panic": func(context.Context, agentenkit.CostBudgetCheck) (bool, error) {
			panic("balance store down")
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := makeRuntimeOpts(t, scripted(
				step{calls: []call{{"c1", "probe", `{}`}}},
				step{text: "done"},
			), func(o *agentenkit.RuntimeOptions) {
				o.Pricer = testTable
				o.CheckCostBudgetExhausted = check
			})
			chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
				Name: "chat", Model: "gpt-4o",
				Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
					return `{}`, nil
				})},
			})
			ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
			h.handleNext(t)
			mustEqual(t, h.model.Calls(), 2, "model calls")
			mustEqual(t, len(h.events(ran.ThreadID, "COST_BUDGET_EXHAUSTED")), 0, "no stop")
			mustEqual(t, h.thread(t, ran.ThreadID).State, agentenkit.StateCompleted, "state")
		})
	}
}

func TestCost_AStoppedCallIsStillBilled(t *testing.T) {
	h := makeRuntimeOpts(t, scripted(
		step{calls: []call{{"c1", "probe", `{}`}}},
		step{text: "cut off", delay: 500 * time.Millisecond},
	), withPricer(testTable), func(c *agentenkit.AgentConfig) { c.StopPoll = 5 * time.Millisecond })
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o",
		Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) {
			return `{}`, nil
		})},
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	job, _ := h.queue.Shift()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _, _ = h.rt.Worker.HandleJob(h.ctx, job) }()
	// Stop once the second call is actually in flight, rather than after a
	// guessed sleep: a loaded machine must not turn this into a flake.
	waitFor(t, func() bool { return h.model.Calls() == 2 })
	if _, err := chat.Stop(h.ctx, ran.ThreadID, nil); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	rows := h.storage.UsageRows()
	mustEqual(t, len(rows), 2, "the cut-off call is recorded too")
	cut := rows[1]
	mustEqual(t, string(cut.Outcome), "aborted", "outcome")
	mustEqual(t, cut.Estimated, true, "marked as an estimate")
	// The prompt was certainly sent, so the previous call's input count is
	// the floor to bill.
	mustEqual(t, cut.InputTokens, 10, "input estimated from the last finish")
}

// A first call that is stopped has no earlier count to go by, so its prompt
// is estimated, the system prompt with it.
func TestCost_AStoppedFirstCallCountsTheSystemPrompt(t *testing.T) {
	h := makeRuntimeOpts(t, scripted(step{text: "cut off", delay: 500 * time.Millisecond}), withPricer(testTable),
		func(c *agentenkit.AgentConfig) { c.StopPoll = 5 * time.Millisecond })
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name: "chat", Model: "gpt-4o", System: strings.Repeat("rule ", 800), // about 1,000 tokens
	})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
	job, _ := h.queue.Shift()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _, _ = h.rt.Worker.HandleJob(h.ctx, job) }()
	waitFor(t, func() bool { return h.model.Calls() == 1 })
	if _, err := chat.Stop(h.ctx, ran.ThreadID, nil); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	rows := h.storage.UsageRows()
	mustEqual(t, len(rows), 1, "one usage row")
	mustEqual(t, string(rows[0].Outcome), "aborted", "outcome")
	mustEqual(t, rows[0].InputTokens > 1_000, true, "the system prompt is counted")
}

// A call the provider refused before it answered cost nothing, so no usage is
// recorded, on the first step or a later one. One that failed part way through
// its answer is still billed, and so is one that ran past its time.
func TestCost_ARefusedCallIsNotBilled(t *testing.T) {
	probe := step{calls: []call{{"c1", "probe", `{}`}}, usage: &[2]int{60_000, 5}}
	for name, tc := range map[string]struct {
		steps []step
		want  []string
	}{
		"refused at once":               {[]step{{err: errors.New("overloaded")}}, nil},
		"refused on step two":           {[]step{probe, {err: errors.New("overloaded")}}, []string{"finished"}},
		"failed while writing":          {[]step{probe, {failAfter: &provider.StreamChunk{Type: provider.ChunkText, Text: "half an ans"}, err: errors.New("connection lost")}}, []string{"finished", "error"}},
		"failed during hidden thinking": {[]step{probe, {failAfter: &provider.StreamChunk{Type: provider.ChunkReasoning}, err: errors.New("connection lost")}}, []string{"finished", "error"}},
		"failed as a tool call began":   {[]step{probe, {failAfter: &provider.StreamChunk{Type: provider.ChunkToolCallStreamStart, ToolCallID: "c2", ToolName: "probe"}, err: errors.New("connection lost")}}, []string{"finished", "error"}},
		"ran past its time":             {[]step{probe, {text: "late", delay: time.Second}}, []string{"finished", "error"}},
	} {
		t.Run(name, func(t *testing.T) {
			h := makeRuntimeOpts(t, scripted(tc.steps...), withPricer(testTable),
				func(c *agentenkit.AgentConfig) { c.StepTimeout = 100 * time.Millisecond })
			chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
				Name: "chat", Model: "gpt-4o",
				Tools: []agentenkit.Tool{tool("probe", func(context.Context, map[string]any) (string, error) { return `{}`, nil })},
			})
			h.run(t, chat, agentenkit.RunInput{Prompt: "hi"})
			job, _ := h.queue.Shift()
			_, _ = h.rt.Worker.HandleJob(h.ctx, job)
			var got []string
			for _, r := range h.storage.UsageRows() {
				got = append(got, string(r.Outcome))
			}
			mustEqual(t, strings.Join(got, ","), strings.Join(tc.want, ","), "usage rows")
		})
	}
}

func TestCost_CompactionIsBilledUnderItsOwnKind(t *testing.T) {
	long := strings.Repeat("word ", 4_000)
	h := makeRuntimeOpts(t, scripted(step{text: "done"}), withPricer(testTable),
		func(c *agentenkit.AgentConfig) {
			c.ContextCeilingTokens = 2_000
			c.ContextOutputReserveTokens = 200
			c.CompactionModel = "gpt-4o"
		})
	chat := h.rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	ran := h.run(t, chat, agentenkit.RunInput{Prompt: long})
	h.handleNext(t)
	ran2 := h.run(t, chat, agentenkit.RunInput{ThreadID: ran.ThreadID, Prompt: long})
	_ = ran2
	h.handleNext(t)

	var compactions int
	for _, r := range h.storage.UsageRows() {
		if r.Kind == agentenkit.KindCompaction {
			compactions++
			if r.Cost == nil {
				t.Fatal("the platform's own call went unpriced")
			}
		}
	}
	if compactions == 0 {
		t.Fatal("no compaction call recorded")
	}
}

// A storage that opens a tenant's own database needs the tenant on every
// read. The admin views read a run's and a thread's spend from Storage, so
// WithState carries the tenant there; without it the read fails and the
// view shows no spend.
type tenantUsage struct{ ports.UsageStore }

func (u tenantUsage) Total(ctx context.Context, threadID string, f ports.UsageFilter, sc ports.StorageContext) (ports.UsageTotals, error) {
	if sc.State["tenant"] != "acme" {
		return ports.UsageTotals{}, errors.New("no tenant")
	}
	return u.UsageStore.Total(ctx, threadID, f, sc)
}

type tenantStorage struct{ *memory.Storage }

func (s tenantStorage) Usage() ports.UsageStore { return tenantUsage{s.Storage.Usage()} }

func TestCost_AdminReadsSpendWithTheCallersState(t *testing.T) {
	h := makeRuntime(t, scripted(step{text: "done"}))
	rt, err := agentenkit.SetupAgentCore(h.ctx, agentenkit.RuntimeOptions{
		Storage: tenantStorage{h.storage}, Admin: h.admin, Bus: h.bus, Kv: h.kv, Queue: h.queue,
		Streams: h.rt.Ports(nil).Streams, ResolveModel: h.rt.Ports(nil).ResolveModel,
		Pricer: testTable,
	})
	if err != nil {
		t.Fatal(err)
	}
	chat := rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{Name: "chat", Model: "gpt-4o"})
	state := agentenkit.AgentRunState{"tenant": "acme"}
	ran, err := chat.Run(h.ctx, agentenkit.RunInput{Prompt: "hi", State: state})
	if err != nil || !ran.Accepted {
		t.Fatalf("run: %v %+v", err, ran)
	}
	job, _ := h.queue.Shift()
	if _, err := rt.Worker.HandleJob(h.ctx, job); err != nil {
		t.Fatal(err)
	}

	bare, err := rt.Admin.GetRun(h.ctx, ran.RunID)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, bare.Usage.CostMicros, int64(0), "no tenant, no spend")

	run, err := rt.Admin.WithState(state).GetRun(h.ctx, ran.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Usage.CostMicros == 0 {
		t.Fatal("the run's spend must be read with the tenant")
	}
	thread, err := rt.Admin.WithState(state).GetThread(h.ctx, ran.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, thread.Thread.Tokens.CostMicros, run.Usage.CostMicros, "the thread's spend too")
}

// A bill reads each line as a model call or as one use of a paid tool
// service. A tool's own model call (reading a page with a question) is a
// model call, even though its row's kind is "tool".
func TestCost_IsToolUseTellsAServiceFromAModelCall(t *testing.T) {
	mustEqual(t, agentenkit.IsToolUse(core.ToolUseRow("web_search", "brave", 1).Model), true, "a search")
	mustEqual(t, agentenkit.IsToolUse(core.ToolUseRow("bash", "docker", 1, 2.5).Model), true, "sandbox time")
	mustEqual(t, agentenkit.IsToolUse("gpt-4o-mini"), false, "a model call")
	mustEqual(t, agentenkit.IsToolUse(""), false, "no model")
}

// A stop can land after the provider answered and before the call is priced.
// The call was still paid for, so it is priced and billed like any other:
// the pricer never sees the stop, the same way the write never does.
func TestCost_AStoppedCallIsStillPriced(t *testing.T) {
	storage := memory.NewStorage()
	deps := ports.RuntimePorts{
		Storage: ports.BindStorage(storage, ports.StorageContext{}),
		Pricer:  cancelAwarePricer{},
	}
	stopped, stop := context.WithCancel(context.Background())
	stop()
	call := ports.NewUsage{Kind: ports.KindStep, RunID: "r1", Model: "gpt-4o", InputTokens: 10, OutputTokens: 5}

	// Outside a run's ledger, and on it.
	core.RecordCall(stopped, deps, "t1", call)
	ledger := core.SeedRunLedger(stopped, deps, "t1", "")
	core.RecordToolUsage(stopped, core.ToolRun{Deps: deps, ThreadID: "t1", RunID: "r1", Ledger: ledger}, call)

	totals, err := storage.Usage().Total(context.Background(), "t1", ports.UsageFilter{RunID: "r1"}, ports.StorageContext{})
	if err != nil {
		t.Fatal(err)
	}
	mustEqual(t, totals.Unpriced, 0, "no call left unpriced")
	mustEqual(t, totals.CostMicros, int64(84), "both calls priced")
	spent, _ := ledger.Spent()
	mustEqual(t, spent, int64(42), "the run's cap counts it")
}

// cancelAwarePricer fails on a cancelled context, as a price list read over
// the network would.
type cancelAwarePricer struct{}

func (cancelAwarePricer) Price(ctx context.Context, _ ports.NewUsage) (*ports.Cost, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &ports.Cost{Micros: 42, Currency: "USD", Source: "table"}, nil
}
