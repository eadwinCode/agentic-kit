package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/zendev-sh/goai"
	"github.com/zendev-sh/goai/provider"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// A model stops in the middle of its reply when it reaches its output limit
// (finish reason "length"). If it was writing a tool call, that call is only
// half there: it must not run, and the model has to hear that it did not.
// The loop then lets the model go on in smaller parts, maxOutputRetries
// times in a run. A run still cut off after that ends with stop reason
// 'output_limit'.

// maxOutputRetries is how many times one run goes on after a cut-off reply.
const maxOutputRetries = 2

// outputLimitNote is what the model reads after a cut-off reply.
const outputLimitNote = "Your last reply reached the output limit and was cut off; a tool call you were still writing did not run. " +
	"Go on from where it stopped, in smaller parts: write a long file in several tool calls, not in one."

// errCallCutOff is the result of a tool call the reply was cut off in.
var errCallCutOff = errors.New("this call did not run: the reply reached its output limit before the call was complete")

// outputCut records that one model reply hit its output limit. goai reports
// a reply that holds a tool call as "tool-calls" whatever the provider said,
// so the provider's own reason is read before goai changes it: from the
// stream's chunks and from OnStepFinish, which goai calls before it runs the
// reply's tools.
type outputCut struct {
	hit atomic.Bool
	// lastCall is the call the reply ends on. A provider may close the call
	// it was cut off in, so its input can be valid and still miss a part.
	lastCall atomic.Value
}

func (c *outputCut) saw(reason provider.FinishReason) {
	if reason == provider.FinishLength {
		c.hit.Store(true)
	}
}

// finished reads a reply before its tools run.
func (c *outputCut) finished(s goai.StepResult) {
	c.saw(s.FinishReason)
	if len(s.ToolCalls) == 0 {
		return
	}
	last := s.ToolCalls[len(s.ToolCalls)-1]
	// goai's OpenAI client says "tool-calls" for a cut-off reply too: the
	// half-written input is the only sign.
	if endsHalfWay(last.Input) {
		c.hit.Store(true)
	}
	if n := len(s.Content); n == 0 {
		c.lastCall.Store(last.ID)
	} else if end := s.Content[n-1]; end.Type == provider.PartToolCall {
		c.lastCall.Store(end.ToolCallID)
	}
}

// endsHalfWay says whether JSON stops before its end, unlike JSON that is
// wrong in some other way.
func endsHalfWay(input json.RawMessage) bool {
	if len(bytes.TrimSpace(input)) == 0 {
		return false
	}
	var v json.RawMessage
	return errors.Is(json.NewDecoder(bytes.NewReader(input)).Decode(&v), io.ErrUnexpectedEOF)
}

// guard keeps a tool from running a call the reply was cut off in.
func (c *outputCut) guard(t goai.Tool) goai.Tool {
	if t.Execute == nil {
		return t
	}
	inner := t.Execute
	t.Execute = func(ctx context.Context, input json.RawMessage) (string, error) {
		if c.hit.Load() && (!json.Valid(input) || c.lastCall.Load() == goai.ToolCallIDFromContext(ctx)) {
			return "", errCallCutOff
		}
		return inner(ctx, input)
	}
	return t
}

// providerRan says whether the provider ran a call itself, such as a web
// search: its result is on the call, and no tool result follows it. The same
// three marks goai looks for.
func providerRan(call provider.Part) bool {
	ran, _ := call.ProviderOptions["providerExecuted"].(bool)
	return ran || call.ProviderOptions["resultBlock"] != nil || call.ProviderOptions["rawItem"] != nil
}

// closeCutStep marks a step that hit its output limit and gives a call that
// was left open its result, so the history never holds a call without one.
// Half-written input is replaced: a provider may refuse to read it back.
func closeCutStep(step *StepResult) {
	step.FinishReason = provider.FinishLength
	// A reply cut off while the model was still thinking has nothing to go
	// on from, and a provider may refuse a turn that ends on a thought.
	step.ResponseMessages = slices.DeleteFunc(step.ResponseMessages, func(m provider.Message) bool {
		return !slices.ContainsFunc(m.Content, func(p provider.Part) bool { return p.Type != provider.PartReasoning })
	})
	answered := map[string]bool{}
	for _, m := range step.ResponseMessages {
		for _, p := range m.Content {
			if p.Type == provider.PartToolResult {
				answered[p.ToolCallID] = true
			}
		}
	}
	var results []provider.Part
	for i, m := range step.ResponseMessages {
		m.Content = slices.Clone(m.Content)
		step.ResponseMessages[i] = m
		for j, p := range m.Content {
			if p.Type != provider.PartToolCall || providerRan(p) {
				continue
			}
			if !json.Valid(p.ToolInput) {
				m.Content[j].ToolInput = json.RawMessage(`{}`)
			}
			if answered[p.ToolCallID] {
				continue
			}
			output := "error: " + errCallCutOff.Error()
			results = append(results, provider.Part{Type: provider.PartToolResult, ToolCallID: p.ToolCallID, ToolName: p.ToolName, ToolOutput: output})
			step.ToolResults = append(step.ToolResults, provider.ToolResult{ToolCallID: p.ToolCallID, ToolName: p.ToolName, Output: output, Error: errCallCutOff})
		}
	}
	if len(results) == 0 {
		return
	}
	if last := len(step.ResponseMessages) - 1; step.ResponseMessages[last].Role == provider.RoleTool {
		m := step.ResponseMessages[last]
		m.Content = append(slices.Clone(m.Content), results...)
		step.ResponseMessages[last] = m
		return
	}
	step.ResponseMessages = append(step.ResponseMessages, provider.Message{Role: provider.RoleTool, Content: results})
}

// outputRetries counts how often a run went on after a cut-off reply. The
// notes are in the history, so the count holds across a park or a retry.
type outputRetries struct {
	done   int
	loaded bool
}

// left says whether the run may go on once more.
func (r *outputRetries) left(ctx context.Context, deps ports.RuntimePorts, threadID string, input LoopInput) bool {
	if !r.loaded {
		n, err := countHostNotes(ctx, deps, threadID, input.AgentID, input.RunID, OutputLimitSource)
		if err != nil {
			Logger(deps).Warn("cut-off reply not retried: could not count the run's notes", "run", input.RunID, "err", err)
			return false
		}
		r.done, r.loaded = n, true
	}
	return r.done < maxOutputRetries
}

// cutTextSoFar is the answer so far of a run that is taken up again after a
// cut-off reply (a retry): the text of the replies that end on a note. The
// history is read only when the prompt ends on one.
func cutTextSoFar(ctx context.Context, deps ports.RuntimePorts, threadID string, input LoopInput) string {
	noted := false
	for i := len(input.Messages) - 1; i >= 0 && input.Messages[i].Role == provider.RoleUser && !noted; i-- {
		noted = slices.ContainsFunc(input.Messages[i].Content, func(p provider.Part) bool { return p.Text == outputLimitNote })
	}
	if !noted || input.RunID == "" {
		return ""
	}
	rows, err := deps.Storage.Messages.List(ctx, threadID, ports.AgentScope(input.AgentID))
	if err != nil {
		Logger(deps).Warn("the first part of a cut-off answer is lost: could not read the history", "run", input.RunID, "err", err)
		return ""
	}
	text := ""
	noted = false
	for _, row := range slices.Backward(rows) {
		parts := ParseContent(row.Content)
		note := row.Role == ports.RoleUser && slices.ContainsFunc(parts, func(p ContentPart) bool {
			return p.Type == HostNoteType && p.Source == OutputLimitSource && p.RunID == input.RunID
		})
		switch {
		case note:
			noted = true
		case row.Role == ports.RoleUser && !noted:
			// Sent by the user after the note.
		case row.Role == ports.RoleAssistant && noted:
			var part strings.Builder
			for _, p := range parts {
				if p.Type == "text" {
					part.WriteString(p.Text)
				}
			}
			text, noted = part.String()+text, false
		default:
			return text
		}
	}
	return text
}
