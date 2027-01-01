package core

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/zendev-sh/goai/provider"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// This file has no TypeScript twin. The TypeScript package stores AI SDK
// messages as they are; Go stores JSON and converts to and from goai's
// provider.Message here. The stored shapes are the AI SDK ones, so both
// runtimes read the same rows:
//
//	"hi"                                                – plain text
//	{"type":"CONTEXT_SUMMARY","text":"..."}             – compaction summary (§2.6)
//	[{"type":"text","text":"..."},
//	 {"type":"reasoning","text":"...","signature":"..."},
//	 {"type":"redacted-reasoning","data":"..."},
//	 {"type":"tool-call","toolCallId":"c1","toolName":"lookup","args":{...},
//	  "providerOptions":{"google":{"thoughtSignature":"..."}}},
//	 {"type":"tool-result","toolCallId":"c1","toolName":"lookup","result":{...}},
//	 {"type":"image","image":"https://…","mimeType":"image/png"}]
//	[{"type":"host-note","text":"...","source":"finish-check","runId":"r1"}]
//	                                                    – a host note (user row)

// ContextSummaryType marks a compaction summary envelope (§2.6).
const ContextSummaryType = "CONTEXT_SUMMARY"

// HostNoteType is the part type of a host note: text the host added to the
// conversation, not something a person typed. It is stored on a user row so
// the model reads it as a short user turn, and a client hides it by its
// type. The finish check (BeforeFinish) writes one.
const HostNoteType = "host-note"

// FinishCheckSource is the Source of a host note the finish check wrote.
const FinishCheckSource = "finish-check"

// OutputLimitSource is the Source of the host note the loop writes after a
// reply that hit its output limit (cutoff.go).
const OutputLimitSource = "output-limit"

// ContentPart is one element of a stored parts array.
type ContentPart struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
	// Signature is a provider's proof over a reasoning part (Anthropic
	// extended thinking). Kept so the block can be replayed: within a tool
	// loop Anthropic requires the thinking block back, signed.
	Signature string `json:"signature,omitempty"`
	// Data is a redacted reasoning block's encrypted payload.
	Data       string          `json:"data,omitempty"`
	ToolCallID string          `json:"toolCallId,omitempty"`
	ToolName   string          `json:"toolName,omitempty"`
	Args       json.RawMessage `json:"args,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	// Image is an image part's URL (or data: URL), the AI SDK field name.
	Image    string `json:"image,omitempty"`
	MimeType string `json:"mimeType,omitempty"`
	// Session is a session-report part's session name.
	Session string `json:"session,omitempty"`
	// Status is a park-result part's outcome: "finished", "denied" or
	// "timed_out" (see parkResultContent).
	Status string `json:"status,omitempty"`
	// Source is what wrote a host-note part, such as "finish-check".
	Source string `json:"source,omitempty"`
	// RunID is the run a host-note part was written in.
	RunID string `json:"runId,omitempty"`
	// ProviderOptions is a provider's own data on a text, reasoning or
	// tool-call part, keyed by provider: the AI SDK field, so both runtimes
	// read the same rows. It goes back to the provider on the next call.
	// Gemini needs this most: it rejects a tool call from the current turn
	// that comes back without its {"google":{"thoughtSignature":...}}.
	// OpenRouter keeps its reasoning_details here the same way.
	ProviderOptions map[string]any `json:"providerOptions,omitempty"`
}

// goaiOwnOptions are keys goai puts on a part for itself, not for a
// provider: the inline result of a web search the provider ran ("resultBlock"
// from Anthropic, "rawItem" from OpenAI Responses). goai reads them to know
// that no tool result follows the call. They are not stored: the AI SDK
// would read them as provider names, and a search result can be large.
var goaiOwnOptions = map[string]bool{"resultBlock": true, "rawItem": true}

// storedOptions picks the entries of a goai part's ProviderOptions that are
// keyed by provider (an object value, such as "google" or "openrouter").
// The plain top-level values goai uses for Anthropic ("signature",
// "redactedData") have their own stored fields, and the AI SDK reads
// providerOptions as provider name -> object, so they are left out here. An
// entry that cannot be written as JSON is left out too, so it can never
// cost the whole row.
func storedOptions(opts map[string]any) map[string]any {
	var out map[string]any
	for k, v := range opts {
		if _, ok := v.(map[string]any); !ok || goaiOwnOptions[k] {
			continue
		}
		if _, err := json.Marshal(v); err != nil {
			continue
		}
		if out == nil {
			out = map[string]any{}
		}
		out[k] = v
	}
	return out
}

// loadedOptions is a stored part's provider options as goai reads them, with
// extra top-level values laid on top. It is nil when there is nothing.
func loadedOptions(stored map[string]any, extra map[string]any) map[string]any {
	if len(stored) == 0 && len(extra) == 0 {
		return nil
	}
	out := make(map[string]any, len(stored)+len(extra))
	for k, v := range stored {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

// UserContent encodes a user turn: plain text alone, or text plus the
// images attached to it (§5.1).
// sessionReportCtxKey carries a session's report part on a Run or Steer
// context, so its prompt is stored as the report, not as text the user typed.
type sessionReportCtxKey struct{}

// withSessionReport marks a Run as a session's report to its main thread.
// The model reads it as a user turn, but the session agent sent it: the
// stored part says so, and a UI shows it as the session speaking.
func withSessionReport(ctx context.Context, session, status, text string) context.Context {
	return context.WithValue(ctx, sessionReportCtxKey{}, ContentPart{Type: "session-report", Session: session, Status: status, Text: text})
}

// inputContent is a run or steer input's stored content: the session report
// part the context carries, else the user's text and images.
func inputContent(ctx context.Context, text string, attachments []ports.Attachment) json.RawMessage {
	if p, ok := ctx.Value(sessionReportCtxKey{}).(ContentPart); ok {
		return PartsContent([]ContentPart{p})
	}
	return UserContent(text, attachments)
}

func UserContent(text string, attachments []ports.Attachment) json.RawMessage {
	if len(attachments) == 0 {
		return TextContent(text)
	}
	parts := make([]ContentPart, 0, 1+len(attachments))
	if text != "" {
		parts = append(parts, ContentPart{Type: "text", Text: text})
	}
	for _, a := range attachments {
		if a.URL == "" {
			continue
		}
		parts = append(parts, ContentPart{Type: "image", Image: a.URL, MimeType: a.MediaType})
	}
	return PartsContent(parts)
}

// TextContent encodes plain text as stored content.
func TextContent(s string) json.RawMessage {
	b, _ := json.Marshal(s)
	return b
}

// PartsContent encodes a parts array as stored content.
func PartsContent(parts []ContentPart) json.RawMessage {
	b, _ := json.Marshal(parts)
	return b
}

// ContextSummaryContent encodes a compaction summary envelope. coversUpTo is
// the id of the last message it summarizes: the prompt carries the summary
// and only what came after that message (see PromptHistory).
func ContextSummaryContent(text, coversUpTo string) json.RawMessage {
	return contextSummary(text, coversUpTo, nil)
}

// contextSummary is ContextSummaryContent with the latest user turn kept
// word for word (as it was stored), when the summary covers it.
func contextSummary(text, coversUpTo string, userTurn json.RawMessage) json.RawMessage {
	env := map[string]any{"type": ContextSummaryType, "text": text, "coversUpTo": coversUpTo}
	if len(userTurn) > 0 {
		env["userTurn"] = userTurn
	}
	b, _ := json.Marshal(env)
	return b
}

// summaryUserTurnContent is the user turn a summary keeps word for word, or
// nil when it is not a summary or keeps none.
func summaryUserTurnContent(m ports.MessageDTO) json.RawMessage {
	if _, ok := summaryOf(m); !ok {
		return nil
	}
	var env struct {
		UserTurn json.RawMessage `json:"userTurn"`
	}
	if json.Unmarshal(bytes.TrimSpace(m.Content), &env) != nil || len(env.UserTurn) == 0 || string(env.UserTurn) == "null" {
		return nil
	}
	return env.UserTurn
}

// summaryOf reads a stored message as a compaction summary: whether it is
// one, and the last message it covers ("" on one written before the mark).
func summaryOf(m ports.MessageDTO) (coversUpTo string, ok bool) {
	var env struct {
		Type       string `json:"type"`
		CoversUpTo string `json:"coversUpTo"`
	}
	trimmed := bytes.TrimSpace(m.Content)
	if len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, &env) != nil || env.Type != ContextSummaryType {
		return "", false
	}
	return env.CoversUpTo, true
}

// PromptHistory is the part of a stored history that goes to the model
// (§2.6): the latest compaction summary, then only the messages after the
// last one it covers. Everything before is in the summary already, and
// sending it again would undo the compaction. A summary written before the
// cover mark existed covers nothing known, so every summary is left out and
// the whole history goes; the next compaction writes a proper one.
func PromptHistory(history []ports.MessageDTO) []ports.MessageDTO {
	latest, covers := -1, ""
	for i := range history {
		if c, ok := summaryOf(history[i]); ok {
			latest, covers = i, c
		}
	}
	if latest < 0 {
		return history
	}
	from := -1
	if covers != "" {
		for i := range history {
			if history[i].ID == covers {
				from = i + 1
				break
			}
		}
	}
	out := make([]ports.MessageDTO, 0, len(history))
	if from >= 0 {
		out = append(out, history[latest])
	} else {
		from = 0
	}
	for _, m := range history[from:] {
		if _, isSummary := summaryOf(m); !isSummary {
			out = append(out, m)
		}
	}
	return out
}

// ToolResultContent is a tool message carrying one result, the shape the
// resumed segment appends after an approval (§2.5).
func ToolResultContent(toolCallID, toolName string, result any) json.RawMessage {
	return PartsContent([]ContentPart{{
		Type: "tool-result", ToolCallID: toolCallID, ToolName: toolName,
		Result: MarshalPayload(result),
	}})
}

// jsonOrString stores a tool's output as JSON when it is JSON, else as text.
func jsonOrString(output string) json.RawMessage {
	trimmed := strings.TrimSpace(output)
	if trimmed != "" && json.Valid([]byte(trimmed)) {
		return json.RawMessage(trimmed)
	}
	return TextContent(output)
}

// ContentFromMessage converts a goai message into stored content.
func ContentFromMessage(m provider.Message) json.RawMessage {
	if (m.Role == provider.RoleUser || m.Role == provider.RoleSystem) &&
		len(m.Content) == 1 && m.Content[0].Type == provider.PartText {
		return TextContent(m.Content[0].Text)
	}
	parts := make([]ContentPart, 0, len(m.Content))
	for _, p := range m.Content {
		switch p.Type {
		case provider.PartText:
			parts = append(parts, ContentPart{Type: "text", Text: p.Text, ProviderOptions: storedOptions(p.ProviderOptions)})
		case provider.PartReasoning:
			sig, _ := p.ProviderOptions["signature"].(string)
			opts := storedOptions(p.ProviderOptions)
			if data, _ := p.ProviderOptions["redactedData"].(string); data != "" && p.Text == "" {
				parts = append(parts, ContentPart{Type: "redacted-reasoning", Data: data, ProviderOptions: opts})
				continue
			}
			parts = append(parts, ContentPart{Type: "reasoning", Text: p.Text, Signature: sig, ProviderOptions: opts})
		case provider.PartToolCall:
			args := p.ToolInput
			if len(bytes.TrimSpace(args)) == 0 || !json.Valid(args) {
				args = json.RawMessage("{}")
			}
			parts = append(parts, ContentPart{
				Type: "tool-call", ToolCallID: p.ToolCallID, ToolName: p.ToolName, Args: args,
				ProviderOptions: storedOptions(p.ProviderOptions),
			})
		case provider.PartToolResult:
			parts = append(parts, ContentPart{
				Type: "tool-result", ToolCallID: p.ToolCallID, ToolName: p.ToolName,
				Result: jsonOrString(p.ToolOutput),
			})
		case provider.PartImage:
			parts = append(parts, ContentPart{Type: "image", Image: p.URL, MimeType: p.MediaType})
		default:
			// Files are not something a run's text loop produces; keep the
			// text so the row is never empty.
			if p.Text != "" {
				parts = append(parts, ContentPart{Type: "text", Text: p.Text})
			}
		}
	}
	return PartsContent(parts)
}

// ParseContent decodes stored content into parts. Plain text and the summary
// envelope come back as one text part.
func ParseContent(content json.RawMessage) []ContentPart {
	trimmed := bytes.TrimSpace(content)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	switch trimmed[0] {
	case '"':
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil
		}
		return []ContentPart{{Type: "text", Text: s}}
	case '[':
		var parts []ContentPart
		if err := json.Unmarshal(trimmed, &parts); err != nil {
			return nil
		}
		return parts
	case '{':
		var env struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(trimmed, &env); err != nil {
			return nil
		}
		return []ContentPart{{Type: "text", Text: env.Text}}
	}
	return nil
}

// toolOutputString renders a stored tool result as the string goai sends
// back to the model.
func toolOutputString(result json.RawMessage) string {
	trimmed := bytes.TrimSpace(result)
	if len(trimmed) == 0 {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(trimmed, &s) == nil {
			return s
		}
	}
	return string(trimmed)
}

// MessageFromDTO converts a stored turn into a goai message.
func MessageFromDTO(m ports.MessageDTO) provider.Message {
	out := provider.Message{Role: provider.Role(m.Role)}
	for _, p := range ParseContent(m.Content) {
		switch p.Type {
		case "text":
			out.Content = append(out.Content, provider.Part{
				Type: provider.PartText, Text: p.Text, ProviderOptions: loadedOptions(p.ProviderOptions, nil),
			})
		case "reasoning":
			out.Content = append(out.Content, provider.Part{
				Type: provider.PartReasoning, Text: p.Text,
				ProviderOptions: loadedOptions(p.ProviderOptions, anthropicReasoning(p.Signature, "", p.ProviderOptions)),
			})
		case "redacted-reasoning":
			out.Content = append(out.Content, provider.Part{
				Type:            provider.PartReasoning,
				ProviderOptions: loadedOptions(p.ProviderOptions, anthropicReasoning("", p.Data, p.ProviderOptions)),
			})
		case "tool-call":
			args := p.Args
			if len(bytes.TrimSpace(args)) == 0 {
				args = json.RawMessage("{}")
			}
			out.Content = append(out.Content, provider.Part{
				Type: provider.PartToolCall, ToolCallID: p.ToolCallID, ToolName: p.ToolName, ToolInput: args,
				ProviderOptions: loadedOptions(p.ProviderOptions, nil),
			})
		case "tool-result":
			out.Content = append(out.Content, provider.Part{
				Type: provider.PartToolResult, ToolCallID: p.ToolCallID, ToolName: p.ToolName,
				ToolOutput: toolOutputString(p.Result),
			})
		case "image":
			if p.Image != "" {
				out.Content = append(out.Content, provider.Part{Type: provider.PartImage, URL: p.Image, MediaType: p.MimeType})
			}
		case "park-result":
			out.Content = append(out.Content, provider.Part{Type: provider.PartText, Text: parkResultText(p)})
		case "session-report", HostNoteType:
			// A session's report, or a host note: the model reads its text.
			out.Content = append(out.Content, provider.Part{Type: provider.PartText, Text: p.Text})
		}
	}
	return out
}

// hostNoteContent is a host note's stored content: one host-note part.
func hostNoteContent(text, source, runID string) json.RawMessage {
	return PartsContent([]ContentPart{{Type: HostNoteType, Text: text, Source: source, RunID: runID}})
}

// isHostNote reports whether a stored message is a host note.
func isHostNote(m ports.MessageDTO) bool {
	if m.Role != ports.RoleUser {
		return false
	}
	parts := ParseContent(m.Content)
	return len(parts) > 0 && parts[0].Type == HostNoteType
}

// Park result statuses: how a detached park's job ended.
const (
	parkFinished = "finished"
	parkDenied   = "denied"
	parkTimedOut = "timed_out"
)

// parkResultContent is the user turn that carries a detached park's result
// back to the model: one park-result part.
func parkResultContent(toolCallID, toolName, status string, result json.RawMessage) json.RawMessage {
	return PartsContent([]ContentPart{{
		Type: "park-result", ToolCallID: toolCallID, ToolName: toolName, Status: status,
		Result: MarshalPayload(result),
	}})
}

// parkResultText is what the model sees for a park-result part: one line
// that names the job and how it ended, then its result. The TS runtime
// writes exactly the same text (see parity/park-result-notices.json).
func parkResultText(p ContentPart) string {
	// A status this runtime does not know reads as timed out.
	words := "timed out"
	switch p.Status {
	case parkFinished:
		words = "finished"
	case parkDenied:
		words = "was denied"
	}
	result := toolOutputString(p.Result)
	// Compact, so a store that spaces its JSON out reads the same.
	var compact bytes.Buffer
	if trimmed := bytes.TrimSpace(p.Result); len(trimmed) > 0 && trimmed[0] != '"' && json.Compact(&compact, trimmed) == nil {
		result = compact.String()
	}
	return "[Background job " + p.ToolCallID + " (" + p.ToolName + ") " + words + "] " + result
}

// anthropicReasoning is the top-level "signature" / "redactedData" goai's
// Anthropic adapter reads on a reasoning part. Go stores them in their own
// fields; the TypeScript package stores them as the AI SDK does, under
// providerOptions.anthropic. Either one is read, so a thread written by one
// runtime replays signed in the other.
func anthropicReasoning(signature, data string, stored map[string]any) map[string]any {
	if a, ok := stored["anthropic"].(map[string]any); ok {
		if s, _ := a["signature"].(string); signature == "" && s != "" {
			signature = s
		}
		if d, _ := a["redactedData"].(string); data == "" && d != "" {
			data = d
		}
	}
	out := map[string]any{}
	if signature != "" {
		out["signature"] = signature
	}
	if data != "" {
		out["redactedData"] = data
	}
	return out
}

// MessagesFromDTOs converts a stored history into goai messages.
//
// A compaction summary goes as a system message when a user turn follows
// it. When the kept tail opens on an assistant turn instead (a cut in the
// middle of a run), the summary goes as a user turn: Anthropic and Google
// take system text out of the message list, and both refuse a list that
// opens on the model's own turn.
func MessagesFromDTOs(rows []ports.MessageDTO) []provider.Message {
	out := make([]provider.Message, 0, len(rows))
	for i, r := range rows {
		if _, isSummary := summaryOf(r); isSummary {
			// The kept user turn is the latest request only while no newer
			// one follows; after that it is history, and the summary has it.
			out = append(out, summaryMessage(r, !hasUserTurn(rows[i+1:])))
			continue
		}
		out = append(out, MessageFromDTO(r))
	}
	return out
}

// summaryMessage renders a stored summary as a user turn, marked so the model
// reads it as a record of the past, not a new request. It is never a system
// message: goai's Anthropic and Google providers skip those without an error.
// keep adds the user turn the summary keeps word for word, every part of
// it, after the summary text.
func summaryMessage(r ports.MessageDTO, keep bool) provider.Message {
	summary := MessageFromDTO(r)
	text := ""
	for _, p := range summary.Content {
		if p.Type == provider.PartText {
			text += p.Text
		}
	}
	var kept []provider.Part
	if turn := summaryUserTurnContent(r); keep && turn != nil {
		kept = MessageFromDTO(ports.MessageDTO{Role: ports.RoleUser, Content: turn}).Content
	}
	parts := []provider.Part{{Type: provider.PartText, Text: summaryTurnPrefix + text}}
	if len(kept) > 0 {
		parts = append(parts, provider.Part{Type: provider.PartText, Text: userTurnHeading})
		parts = append(parts, kept...)
	}
	return provider.Message{Role: provider.RoleUser, Content: parts}
}

// summaryTurnPrefix opens a summary sent as a user turn, and userTurnHeading
// introduces the user turn it keeps word for word. The TS package uses the
// same words.
const (
	summaryTurnPrefix = "Summary of the conversation so far (earlier turns were compacted into it):\n\n"
	userTurnHeading   = "\n\nThe user's latest request, word for word:\n\n"
)

// appNote opens a system message that is sent as a user message, so the model
// does not take it for the user's words.
// The TS package uses the same words.
const appNote = "(A note from the app, not from the user.)"

// systemAsUser turns each system message in a prompt into a user message, in
// its place. goai's Anthropic and Google providers skip system messages
// without an error, so one left here never reaches the model. They do not
// join the system prompt: the app may have set that one through Options,
// where the kit cannot see it, and adding to it would change the cached
// prefix.
func systemAsUser(messages []provider.Message) []provider.Message {
	out := slices.Clone(messages)
	for i, m := range out {
		if m.Role == provider.RoleSystem {
			out[i].Role = provider.RoleUser
			out[i].Content = append([]provider.Part{{Type: provider.PartText, Text: appNote}}, m.Content...)
		}
	}
	return out
}

// RepairDanglingToolCalls closes every assistant tool call that has no tool
// result before the next turn, with a synthetic result saying so. It also
// drops every tool result whose call is not in the history before it (an
// orphan: its call was cut away, or the result was written first).
//
// History can carry such a call legitimately: a run that was stopped while
// parked for approval persisted the call and never its result, or a worker
// died between the two. Strict providers (OpenAI, Anthropic) reject a prompt
// with a dangling call outright, which would wedge the thread on every later
// run. The repair is prompt-side only; nothing is written back.
func RepairDanglingToolCalls(msgs []provider.Message) []provider.Message {
	msgs = dropOrphanResults(msgs)
	out := make([]provider.Message, 0, len(msgs)+2)
	for i := 0; i < len(msgs); i++ {
		m := msgs[i]
		out = append(out, m)
		if m.Role != provider.RoleAssistant {
			continue
		}
		var calls []provider.Part
		for _, p := range m.Content {
			if p.Type == provider.PartToolCall {
				calls = append(calls, p)
			}
		}
		if len(calls) == 0 {
			continue
		}
		answered := map[string]bool{}
		j := i + 1
		for ; j < len(msgs) && msgs[j].Role == provider.RoleTool; j++ {
			for _, p := range msgs[j].Content {
				if p.Type == provider.PartToolResult {
					answered[p.ToolCallID] = true
				}
			}
		}
		var missing []provider.Part
		for _, c := range calls {
			if !answered[c.ToolCallID] {
				missing = append(missing, provider.Part{
					Type: provider.PartToolResult, ToolCallID: c.ToolCallID, ToolName: c.ToolName,
					ToolOutput: `{"cancelled":true,"reason":"no result was recorded for this call"}`,
				})
			}
		}
		if len(missing) == 0 {
			continue
		}
		// Keep the results together, right after the call, before any later turn.
		out = append(out, msgs[i+1:j]...)
		out = append(out, provider.Message{Role: provider.RoleTool, Content: missing})
		i = j - 1
	}
	return out
}

// dropOrphanResults drops tool results whose call has not appeared yet; a
// tool message left with no parts goes with them.
func dropOrphanResults(msgs []provider.Message) []provider.Message {
	called := map[string]bool{}
	out := make([]provider.Message, 0, len(msgs))
	for _, m := range msgs {
		if m.Role == provider.RoleAssistant {
			for _, p := range m.Content {
				if p.Type == provider.PartToolCall && p.ToolCallID != "" {
					called[p.ToolCallID] = true
				}
			}
		}
		if m.Role != provider.RoleTool {
			out = append(out, m)
			continue
		}
		kept := make([]provider.Part, 0, len(m.Content))
		for _, p := range m.Content {
			if p.Type != provider.PartToolResult || p.ToolCallID == "" || called[p.ToolCallID] {
				kept = append(kept, p)
			}
		}
		if len(kept) == len(m.Content) {
			out = append(out, m)
		} else if len(kept) > 0 {
			m.Content = kept
			out = append(out, m)
		}
	}
	return out
}

// ToolCallIDsIn lists the tool-call ids a stored tool message answers.
func ToolCallIDsIn(content json.RawMessage) []string {
	var ids []string
	for _, p := range ParseContent(content) {
		if p.ToolCallID != "" {
			ids = append(ids, p.ToolCallID)
		}
	}
	return ids
}
