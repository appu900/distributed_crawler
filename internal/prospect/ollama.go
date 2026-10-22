package prospect

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/appu/leadgraph/internal/config"
	"github.com/appu/leadgraph/internal/metrics"
)

// Ollama is a Profiler backed by a local model served by Ollama. It sends
// the same prompt and schema as Claude; the schema constrains the output
// through Ollama's structured outputs.
type Ollama struct {
	cfg  config.Ollama
	http *http.Client
}

func NewOllama(cfg config.Ollama) *Ollama {
	return &Ollama{cfg: cfg, http: &http.Client{Timeout: cfg.Timeout}}
}

// ollamaMaxTokens caps generation; a profile is well under 1000 tokens, and
// small models can otherwise repeat array items until the context is full.
const ollamaMaxTokens = 2048

// ollamaSchema is profileSchema with item limits on every list. Ollama
// enforces them in its grammar; they stop small models from looping.
var ollamaSchema = func() map[string]any {
	var schema map[string]any
	data, _ := json.Marshal(profileSchema)
	_ = json.Unmarshal(data, &schema)
	limits := map[string]int{
		"target_industries": 5, "target_keywords": 15, "target_locations": 5, "places_queries": 5, "web_queries": 5,
	}
	props := schema["properties"].(map[string]any)
	for name, n := range limits {
		props[name].(map[string]any)["maxItems"] = n
	}
	loc := props["target_locations"].(map[string]any)["items"].(map[string]any)["properties"].(map[string]any)
	loc["city_names"].(map[string]any)["maxItems"] = 5
	return schema
}()

func (o *Ollama) Profile(ctx context.Context, in ProfileInput) (*Profile, error) {
	body, _ := json.Marshal(map[string]any{
		"model":  o.cfg.Model,
		"stream": false,
		"format": ollamaSchema,
		"messages": []map[string]string{
			{"role": "system", "content": profileSystem},
			{"role": "user", "content": profilePrompt(in)},
		},
		"options": map[string]any{"num_ctx": o.cfg.NumCtx, "num_predict": ollamaMaxTokens, "temperature": 0},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(o.cfg.URL, "/")+"/api/chat", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	var res struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
		DoneReason      string `json:"done_reason"`
		PromptEvalCount int    `json:"prompt_eval_count"`
	}
	if err := doJSON(o.http, req, &res); err != nil {
		metrics.ProspectLLM.WithLabelValues("error").Inc()
		return nil, fmt.Errorf("ollama %s: %w", o.cfg.Model, err)
	}
	if res.DoneReason == "length" {
		metrics.ProspectLLM.WithLabelValues("truncated").Inc()
		return nil, errors.New("ollama: the profile was cut off; raise prospect.ollama.num_ctx")
	}
	var p Profile
	if err := json.Unmarshal([]byte(res.Message.Content), &p); err != nil {
		metrics.ProspectLLM.WithLabelValues("bad_output").Inc()
		return nil, fmt.Errorf("ollama: decoding profile: %w", err)
	}
	metrics.ProspectLLM.WithLabelValues("ok").Inc()
	return &p, nil
}
