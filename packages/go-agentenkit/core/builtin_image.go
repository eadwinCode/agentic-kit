package core

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/zendev-sh/goai/provider"

	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/ports"
)

// ViewImageOptions are the app's settings for view_image.
type ViewImageOptions struct {
	// Allow, when set, is asked about a link that is not an image the user
	// attached in the thread: an image the app made, say. True opens it.
	Allow func(ctx context.Context, run ToolRun, url string) (bool, error)
}

// viewImageTool is view_image's name. The loop shows the images its
// results name on the next step.
const viewImageTool = "view_image"

// maxListedImages is how many attached images a refusal names, the latest
// ones, so a long thread does not make a long result.
const maxListedImages = 10

// viewImageNote opens the message that shows the images view_image opened.
// The TypeScript package uses the same words.
const viewImageNote = "Opened with view_image, shown for this step only:"

// RunViewImage opens one image for the model's next step. Its result names
// the image; the loop puts the image itself in the next prompt (see
// WithViewedImages), since a tool result carries only text.
func RunViewImage(ctx context.Context, opts ViewImageOptions, args map[string]any, run ToolRun) (string, error) {
	u, _ := args["url"].(string)
	u = strings.TrimSpace(u)
	if u == "" {
		return failed("view_image needs the image's url")
	}
	if !reHTTP.MatchString(u) {
		return failed("view_image: " + u + " is not an http or https address")
	}
	shared, err := sharedImages(ctx, run)
	if err != nil {
		return "", err
	}
	allowed := false
	for _, s := range shared {
		if s == u {
			allowed = true
			break
		}
	}
	if !allowed && opts.Allow != nil {
		if allowed, err = opts.Allow(ctx, run, u); err != nil {
			return "", err
		}
	}
	if !allowed {
		msg := "view_image can only open an image the user attached in this conversation, by its exact link; " + u + " is not one."
		if len(shared) > maxListedImages {
			msg += fmt.Sprintf(" The latest %d the user attached: ", maxListedImages) + strings.Join(shared[len(shared)-maxListedImages:], ", ")
		} else if len(shared) > 0 {
			msg += " The user attached: " + strings.Join(shared, ", ")
		} else {
			msg += " The user has attached none."
		}
		return failed(msg)
	}
	return resultJSON(map[string]any{"ok": true, "viewing": u})
}

// sharedImages are the http(s) image links the user attached on the
// thread's main stream, oldest first, each once.
func sharedImages(ctx context.Context, run ToolRun) ([]string, error) {
	history, err := run.Deps.Storage.Messages.List(ctx, run.ThreadID, ports.MainAgent)
	if err != nil {
		return nil, err
	}
	var out []string
	seen := map[string]bool{}
	for _, m := range history {
		if m.Role != ports.RoleUser {
			continue
		}
		for _, p := range ParseContent(m.Content) {
			if p.Type == "image" && reHTTP.MatchString(p.Image) && !seen[p.Image] {
				seen[p.Image] = true
				out = append(out, p.Image)
			}
		}
	}
	return out, nil
}

// WithViewedImages is the prompt with the images view_image opened in the
// latest step added as one user turn at the end. Only the results after the
// last assistant turn count, so each image shows on one model call and is
// gone from the next. A run that stopped before that call shows it on the
// first call of the next run. The added turn is never stored.
func WithViewedImages(messages []provider.Message) []provider.Message {
	start := len(messages)
	for start > 0 && messages[start-1].Role != provider.RoleAssistant {
		start--
	}
	var urls []string
	for _, m := range messages[start:] {
		if m.Role != provider.RoleTool {
			continue
		}
		for _, p := range m.Content {
			if p.Type != provider.PartToolResult || p.ToolName != viewImageTool {
				continue
			}
			var result struct {
				OK      bool   `json:"ok"`
				Viewing string `json:"viewing"`
			}
			if json.Unmarshal([]byte(p.ToolOutput), &result) == nil && result.OK && result.Viewing != "" {
				urls = append(urls, result.Viewing)
			}
		}
	}
	if len(urls) == 0 {
		return messages
	}
	parts := []provider.Part{{Type: provider.PartText, Text: viewImageNote}}
	for _, u := range urls {
		parts = append(parts, provider.Part{Type: provider.PartImage, URL: u})
	}
	out := make([]provider.Message, 0, len(messages)+1)
	out = append(out, messages...)
	return append(out, provider.Message{Role: provider.RoleUser, Content: parts})
}
