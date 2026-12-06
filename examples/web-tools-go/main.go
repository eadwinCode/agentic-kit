// web_search and web_fetch, and nothing else: the smallest app that shows
// the built-in web tools. Nothing to stand up: SQLite on disk, a queue in
// this process, and the shared page from ../tools-ui. One more tool,
// render_report, is a fake slow job, to try run steering.
//
// The same app in TypeScript is ../web-tools-ts.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zendev-sh/goai/provider"
	"github.com/zendev-sh/goai/provider/openai"
	_ "modernc.org/sqlite"

	agentenkit "github.com/eadwinCode/agentic-kit/packages/go-agentenkit"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/brave"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/inline"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/jina"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/memory"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/pagereader"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/adapters/sqlite"
	sqliteadmin "github.com/eadwinCode/agentic-kit/packages/go-agentenkit/admin/sqlite"
	"github.com/eadwinCode/agentic-kit/packages/go-agentenkit/pricing"
)

func main() {
	// Keys come from this folder's .env, then the repo's root .env.
	loadDotEnv(".env")
	loadDotEnv("../../.env")
	// This machine only: the agent spends your keys and, in the sandbox app,
	// runs commands. ADDR=:3102 opens it to your network.
	addr := envOr("ADDR", "127.0.0.1:3102")
	apiKey := os.Getenv("OPENAI_API_KEY")
	if apiKey == "" {
		log.Fatal("Set OPENAI_API_KEY in examples/web-tools-go/.env (or the repo root .env).")
	}
	model := envOr("MODEL", "gpt-4o-mini")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The web tools' adapters. Each key is passed in here, at setup; nothing
	// reads it later. Brave when its key is set, else Jina. With neither,
	// the agent can still read pages (our page reader is free) but not
	// search.
	var tools agentenkit.BuiltinToolPorts
	braveKey, jinaKey := os.Getenv("BRAVE_API_KEY"), os.Getenv("JINA_API_KEY")
	if braveKey != "" {
		tools.Search, _ = brave.New(braveKey)
	} else if jinaKey != "" {
		tools.Search, _ = jina.NewWebSearch(jinaKey)
	}
	// Our own reader by default. WEB_READER=jina reads through Jina Reader,
	// which handles pages built with JavaScript, and PDFs.
	if os.Getenv("WEB_READER") == "jina" && jinaKey != "" {
		tools.Fetcher, _ = jina.NewReader(jinaKey)
	} else {
		tools.Fetcher = pagereader.New(pagereader.Options{})
	}

	db, err := sqlite.Open(envOr("DB_FILE", "web-tools.sqlite"))
	if err != nil {
		log.Fatal(err)
	}
	storage, err := sqlite.New(db)
	if err != nil {
		log.Fatal(err)
	}
	admin, err := sqliteadmin.New(db)
	if err != nil {
		log.Fatal(err)
	}
	kv, err := sqlite.NewKv(db)
	if err != nil {
		log.Fatal(err)
	}
	streams, err := sqlite.NewRunStreams(ctx, db, 0)
	if err != nil {
		log.Fatal(err)
	}
	queue := inline.New(ctx)

	cfg := agentenkit.DefaultConfig()
	// web_fetch with a prompt has a small model read the page; this is it.
	cfg.CompactionModel = "gpt-4o-mini"
	rt, err := agentenkit.SetupAgentCore(ctx, agentenkit.RuntimeOptions{
		Storage: storage, Admin: admin, Bus: memory.NewBus(), Kv: kv, Streams: streams, Queue: queue,
		Config: &cfg,
		Tools:  tools,
		// Money on every usage row: the model calls, each search, and each
		// page read through Jina. Our own reader is free, so it is priced at
		// nothing rather than left unpriced.
		Pricer: pricing.Chain(
			modelPrices,
			pricing.Tools{"brave": {PerUse: 0.005}, "jina-search": {PerUse: 0.0005}, "jina-reader": {PerUse: 0.0005}, "page-reader": {}},
		),
		// Only the models this app prices, and MODEL. A subagent model the
		// agent names itself (gpt-3.5-turbo, say) is refused here, and the
		// child falls back to the parent's model, so no call goes out
		// unpriced.
		ResolveModel: func(name string) (agentenkit.ResolvedModel, error) {
			if _, priced := modelPrices[name]; !priced && name != model {
				return agentenkit.ResolvedModel{}, fmt.Errorf("unknown model %q", name)
			}
			return agentenkit.ResolvedModel{
				Instance:      func() provider.LanguageModel { return openai.Chat(name, openai.WithAPIKey(apiKey)) },
				ContextWindow: 128_000,
			}, nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer rt.Close()
	queue.Bind(rt.Worker.Handler())

	// The built-in tools: one name and one input shape in every runtime, so
	// any model can use them. A search result's id (s1r2) opens the page in
	// web_fetch, and a prompt has a small model read the page and answer, so
	// the page never fills the main context.
	names := []string{"web_fetch"}
	if tools.Search != nil {
		names = []string{"web_search", "web_fetch"}
	}
	web, err := rt.BuiltinTools(names, agentenkit.BuiltinToolOptions{
		WebSearch: agentenkit.WebSearchOptions{MaxUses: 10},
		WebFetch:  agentenkit.WebFetchOptions{MaxUses: 20},
	})
	if err != nil {
		log.Fatal(err)
	}
	chat := rt.CreateStreamTextAgent(agentenkit.StreamTextAgentSpec{
		Name:  "researcher",
		Model: model,
		System: "You answer questions from the web. Search with web_search, then open the most useful results with " +
			"web_fetch, passing the result id and a prompt that says what you need from the page. Cite the pages " +
			"you used. For a question with several parts, hand each part to a subagent with spawnSubagent. " +
			"render_report starts a slow report job. Start it once; while it runs, keep helping the user. Its " +
			"result comes back later as a message.",
		// render_report is for the main agent only: a subagent's park
		// cannot step aside.
		Tools: append(append([]agentenkit.Tool{}, web...), renderReport(ctx, rt)),
		// Subagents get the web tools too, and are billed to the same run.
		// Without Model they would run on the library default, gpt-4o.
		Subagents: &agentenkit.SubagentsConfig{Model: model, Tools: web},
	})

	searchNote := "No BRAVE_API_KEY or JINA_API_KEY: web_fetch only, no search"
	if tools.Search != nil {
		searchNote = "search: " + tools.Search.Name()
	}
	s := &server{rt: rt, chat: chat, info: map[string]any{
		"title":    "Web tools",
		"subtitle": "web_search and web_fetch: search the web and read pages, on any model.",
		"runtime":  "go",
		"tools":    append(append([]string{}, names...), "render_report"),
		"prompts": []string{
			"What is the latest version of the MCP spec? Cite the page.",
			"Summarise https://en.wikipedia.org/wiki/Ada_Lovelace in three sentences.",
			"Compare the three biggest vector databases, one subagent each.",
			"Render a report on solar power, then tell me a joke while it runs.",
		},
		"notes": []string{
			searchNote, "reader: " + tools.Fetcher.Name(), "model: " + model,
			"render_report takes 20 seconds: send a message while it runs",
		},
	}}

	ui := envOr("UI_DIR", "../tools-ui/dist")
	if _, err := os.Stat(ui + "/index.html"); err != nil {
		log.Fatal("Build the page first: bun run --cwd examples/tools-ui build")
	}
	srv := &http.Server{Addr: addr, Handler: s.routes(ui)}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	log.Printf("Web tools (Go) on http://%s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// renderReport is a fake slow job, to try run steering. The first call
// starts a timer in this process and parks the run on it; the worker is free
// at once. When the timer fires, we answer the park with the report, and the
// same tool call runs again with it on tc.Approval. The park is detachable:
// if the user sends a message while it waits, the run goes on, and the
// report comes back later as a notice. The same tool is in ../web-tools-ts.
func renderReport(serverCtx context.Context, rt *agentenkit.AgentCore) agentenkit.Tool {
	return agentenkit.AgentTool("render_report",
		"Render a report on a topic. It is a slow job that runs in the background (20 seconds unless you "+
			"say otherwise). Start it once; its result comes back later.",
		func(_ context.Context, in struct {
			Topic   string   `json:"topic" jsonschema:"description=What the report is about"`
			Seconds *float64 `json:"seconds,omitempty" jsonschema:"description=How long the job takes, 5 to 120 (default 20)"`
		}, tc agentenkit.ToolContext) (string, error) {
			// Second call: the job is done, and its result is the tool's result.
			if tc.Approval != nil {
				return string(tc.Approval.Payload), nil
			}
			// First call: start the job, then park on it.
			secs := 20
			if in.Seconds != nil {
				secs = min(120, max(5, int(math.Round(*in.Seconds))))
			}
			jobID := newJobID()
			threadID, toolCallID := tc.ThreadID, tc.ToolCallID
			// Fields in this order so the JSON matches the TS app's.
			type report struct {
				Status string `json:"status"`
				Report string `json:"report"`
				JobID  string `json:"jobId"`
			}
			time.AfterFunc(time.Duration(secs)*time.Second, func() {
				res, err := rt.HITL.Respond(serverCtx, agentenkit.RespondInput{
					ThreadID: threadID, ToolCallID: toolCallID, Approved: true,
					Payload: report{Status: "done", Report: "The report on " + in.Topic + " is done: " + in.Topic + " is covered in 3 pages.", JobID: jobID},
				})
				switch {
				case err != nil:
					log.Printf("render_report %s: respond failed: %v", jobID, err)
				case res.Error != "":
					log.Printf("render_report %s finished: delivered=%v (%s)", jobID, res.Delivered, res.Error)
				default:
					log.Printf("render_report %s finished: delivered=%v", jobID, res.Delivered)
				}
			})
			type started struct {
				JobID   string `json:"jobId"`
				Topic   string `json:"topic"`
				Seconds int    `json:"seconds"`
			}
			return "", agentenkit.ParkForInput(agentenkit.ParkRequest{
				Reason:     "job",
				Payload:    started{JobID: jobID, Topic: in.Topic, Seconds: secs},
				TTL:        time.Duration(secs+60) * time.Second,
				Detachable: true,
			})
		})
}

// newJobID is job_ and 8 random hex digits.
func newJobID() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return "job_" + hex.EncodeToString(b)
}

// modelPrices are the models this app prices, per million tokens.
var modelPrices = pricing.Table{
	"gpt-4o-mini": {InputPerMillion: 0.15, CacheReadPerMillion: 0.075, OutputPerMillion: 0.6},
	"gpt-4o":      {InputPerMillion: 2.5, CacheReadPerMillion: 1.25, OutputPerMillion: 10},
}
