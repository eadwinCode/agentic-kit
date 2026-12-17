package core

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/zendev-sh/goai/provider"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// ImageTokenEstimate is what one image is counted as in the token estimate
// (§2.6), whatever its URL or data. Providers bill an image by its pixels,
// not by its link: about 1,600 tokens at most for Claude, fewer for OpenAI
// and Gemini. The TypeScript package uses the same figure.
const ImageTokenEstimate = 1_600

// TrimOldImages is the history with every image before the latest
// keepTurns user turns replaced by one line of text (§2.6). An image the
// user shared turns ago is paid for again on every step it stays in the
// prompt; the line keeps its link, so the model can still name it. Zero or
// less keeps every image. Only the prompt changes: the stored turns keep
// their images, and the caller's history is not touched.
func TrimOldImages(history []ports.MessageDTO, keepTurns int) []ports.MessageDTO {
	if keepTurns <= 0 {
		return history
	}
	cut, seen := -1, 0
	for i := len(history) - 1; i >= 0; i-- {
		if !isUserTurn(history[i]) {
			continue
		}
		if seen++; seen == keepTurns {
			cut = i
			break
		}
	}
	var out []ports.MessageDTO
	for i := 0; i < cut; i++ {
		content, ok := withoutImages(history[i].Content)
		if !ok {
			continue
		}
		if out == nil {
			out = append([]ports.MessageDTO(nil), history...)
		}
		out[i].Content = content
	}
	if out == nil {
		return history
	}
	return out
}

// isUserTurn reports whether a stored message is something a person sent.
// A summary is not, and neither is a detached park's result or a host note,
// which are stored on a user row but come from the platform or the host.
func isUserTurn(m ports.MessageDTO) bool {
	if _, isSummary := summaryOf(m); isSummary || m.Role != ports.RoleUser {
		return false
	}
	parts := ParseContent(m.Content)
	for _, p := range parts {
		if p.Type != "park-result" && p.Type != "session-report" && p.Type != HostNoteType {
			return true
		}
	}
	return len(parts) == 0
}

// ImagePlaceholder is the line an image left out of the prompt becomes. A
// data: URL is the image itself, so it is not repeated.
func ImagePlaceholder(url string) string {
	if url == "" || strings.HasPrefix(url, "data:") {
		return "[An image from an earlier turn, not shown again.]"
	}
	return "[An image from an earlier turn, not shown again: " + url + "]"
}

// withoutImages rewrites a stored parts array with each image part as a
// placeholder text part. Every other part goes back byte for byte. ok is
// false when there is no image to replace.
func withoutImages(content json.RawMessage) (json.RawMessage, bool) {
	if !bytes.Contains(content, []byte(`"image"`)) {
		return nil, false
	}
	var parts []json.RawMessage
	if json.Unmarshal(content, &parts) != nil {
		return nil, false
	}
	changed := false
	for i, raw := range parts {
		var part struct {
			Type  string `json:"type"`
			Image any    `json:"image"`
		}
		if json.Unmarshal(raw, &part) != nil || part.Type != "image" {
			continue
		}
		url, _ := part.Image.(string)
		text, err := json.Marshal(ContentPart{Type: "text", Text: ImagePlaceholder(url)})
		if err != nil {
			continue
		}
		parts[i], changed = text, true
	}
	if !changed {
		return nil, false
	}
	out, err := json.Marshal(parts)
	if err != nil {
		return nil, false
	}
	return out, true
}

// contentTokens is the estimate for one stored turn: its JSON as text,
// except that each image counts ImageTokenEstimate rather than the length
// of its URL or data. A summary's kept user turn is counted the same way.
func contentTokens(content json.RawMessage) int {
	if !bytes.Contains(content, []byte(`"image"`)) {
		return estimateTokens(content)
	}
	if turn := summaryUserTurnContent(ports.MessageDTO{Content: content}); turn != nil && hasImagePart(turn) {
		rest := max(utf16Units(string(content))-utf16Units(string(turn)), 0)
		return (rest+3)/4 + contentTokens(turn)
	}
	images, imageUnits := 0, 0
	for _, p := range ParseContent(content) {
		if p.Type == "image" {
			images++
			imageUnits += utf16Units(p.Image)
		}
	}
	return withImages(utf16Units(string(content)), images, imageUnits)
}

// hasImagePart reports whether stored content holds an image part.
func hasImagePart(content json.RawMessage) bool {
	for _, p := range ParseContent(content) {
		if p.Type == "image" {
			return true
		}
	}
	return false
}

// promptImages counts the image parts of a prompt and their URLs' length.
func promptImages(messages []provider.Message) (images, units int) {
	for _, m := range messages {
		for _, p := range m.Content {
			if p.Type == provider.PartImage {
				images++
				units += utf16Units(p.URL)
			}
		}
	}
	return images, units
}

// withImages turns a JSON length in UTF-16 units into tokens, with the
// images' own text taken out and their fixed estimate put in.
func withImages(units, images, imageUnits int) int {
	return (max(units-imageUnits, 0)+3)/4 + images*ImageTokenEstimate
}
