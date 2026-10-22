package prospect

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/redis/go-redis/v9"

	"github.com/appu/leadgraph/internal/config"
	"github.com/appu/leadgraph/internal/graph"
)

func TestPlacesSearch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("X-Goog-Api-Key") != "k" || !strings.Contains(r.Header.Get("X-Goog-FieldMask"), "places.websiteUri") {
			http.Error(w, "bad request shape", http.StatusBadRequest)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["textQuery"] != "pg in indiranagar" || body["regionCode"] != "IN" {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, `{"places":[
			{"id":"a","displayName":{"text":"Sunrise PG"},"formattedAddress":"12 Main Rd","websiteUri":"https://sunrisepg.in/",
			 "internationalPhoneNumber":"+91 80 1111 2222","googleMapsUri":"https://maps.google.com/?cid=1","rating":4.2},
			{"id":"b","displayName":{"text":"No Site PG"}},
			{"displayName":{"text":"no id, dropped"}}]}`)
	}))
	defer srv.Close()
	p := NewPlaces(config.Places{APIKey: "k", RegionCode: "IN", MaxQueries: 1})
	p.Endpoint = srv.URL
	got, err := p.Search(context.Background(), Query{Text: "pg in indiranagar"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Website != "https://sunrisepg.in/" || got[0].Place.Phone != "+91 80 1111 2222" ||
		got[0].Place.Rating != 4.2 || got[1].Website != "" || got[1].Place.PlaceID != "b" {
		t.Errorf("candidates = %+v", got)
	}
	if q := p.Queries(&Profile{PlacesQueries: []string{"a", "b"}}); len(q) != 1 {
		t.Errorf("queries = %v, want capped at 1", q)
	}

	p.Cfg.APIKey = "wrong"
	if _, err := p.Search(context.Background(), Query{Text: "pg in indiranagar"}); err == nil || !strings.Contains(err.Error(), "HTTP 400") {
		t.Errorf("error = %v, want the HTTP status", err)
	}
}

func TestBraveSearch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Subscription-Token") != "k" || r.URL.Query().Get("q") != "co-living operators" || r.URL.Query().Get("country") != "IN" {
			http.Error(w, "bad request shape", http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, `{"web":{"results":[{"title":"Stay Co","url":"https://stayco.in/about"},{"title":"empty"}]}}`)
	}))
	defer srv.Close()
	b := NewBrave(config.Brave{APIKey: "k", Country: "IN", MaxQueries: 3})
	b.Endpoint = srv.URL
	got, err := b.Search(context.Background(), Query{Text: "co-living operators"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Website != "https://stayco.in/about" || got[0].Name != "Stay Co" {
		t.Errorf("candidates = %+v", got)
	}
}

func claudeServer(t *testing.T, stopReason, text string, seen *map[string]any, headers *http.Header) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" {
			http.NotFound(w, r)
			return
		}
		*headers = r.Header.Clone()
		_ = json.NewDecoder(r.Body).Decode(seen)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-5",
			"content":     []map[string]any{{"type": "text", "text": text}},
			"stop_reason": stopReason, "usage": map[string]any{"input_tokens": 10, "output_tokens": 10},
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestClaudeProfile(t *testing.T) {
	var body map[string]any
	var hdr http.Header
	out := `{"company_name":"Acme","summary":"s","offering":"o","customer_type":"b2b","target_summary":"t",
		"target_industries":["hospitality"],"target_keywords":["paying guest"],
		"target_locations":[{"city_names":["bengaluru"],"region":"Karnataka","country_code":"IN"}],
		"places_queries":["pg in bengaluru"],"web_queries":["pg operators bengaluru"]}`
	srv := claudeServer(t, "end_turn", out, &body, &hdr)
	c := NewClaude(config.Default().Prospect.Claude, option.WithBaseURL(srv.URL), option.WithAPIKey("test"), option.WithMaxRetries(0))
	p, err := c.Profile(context.Background(), ProfileInput{
		Domain: "acme.com", TargetHint: "PG owners", Pages: []PageText{{URL: "https://acme.com/", Type: "home", Text: "We sell beds."}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.CompanyName != "Acme" || p.TargetLocations[0].CountryCode != "IN" || p.PlacesQueries[0] != "pg in bengaluru" {
		t.Errorf("profile = %+v", p)
	}
	if body["model"] != "claude-opus-5-5" || body["fallbacks"] != "default" {
		t.Errorf("model/fallbacks = %v / %v", body["model"], body["fallbacks"])
	}
	oc, _ := body["output_config"].(map[string]any)
	format, _ := oc["format"].(map[string]any)
	if oc["effort"] != "medium" || format["type"] != "json_schema" || format["schema"] == nil {
		t.Errorf("output_config = %v", oc)
	}
	if _, ok := body["thinking"]; ok {
		t.Error("thinking must be left unset on this model")
	}
	if !strings.Contains(strings.Join(hdr.Values("anthropic-beta"), ","), "server-side-fallback-2026-07-01") {
		t.Errorf("anthropic-beta = %v", hdr.Values("anthropic-beta"))
	}
	msgs, _ := body["messages"].([]any)
	raw, _ := json.Marshal(msgs)
	if !strings.Contains(string(raw), "PG owners") || !strings.Contains(string(raw), "We sell beds.") {
		t.Errorf("prompt lacks the hint or the page text: %s", raw)
	}
}

func TestClaudeRefusal(t *testing.T) {
	var body map[string]any
	var hdr http.Header
	srv := claudeServer(t, "refusal", "", &body, &hdr)
	c := NewClaude(config.Default().Prospect.Claude, option.WithBaseURL(srv.URL), option.WithAPIKey("test"), option.WithMaxRetries(0))
	if _, err := c.Profile(context.Background(), ProfileInput{Domain: "acme.com"}); err == nil || !strings.Contains(err.Error(), "declined") {
		t.Errorf("error = %v, want a refusal", err)
	}
}

func TestHandler(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	s := &Service{Cfg: config.Default().Prospect, RDB: rdb, Prefix: "t", Dir: &MemoryDirectory{G: graph.NewMemory(0)}}
	srv := httptest.NewServer(Handler(s, "secret", nil))
	defer srv.Close()

	do := func(method, path, body, key string) (int, map[string]any) {
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}

	if code, _ := do("GET", "/healthz", "", ""); code != 200 {
		t.Errorf("healthz = %d", code)
	}
	if code, _ := do("POST", "/v1/prospects", `{"domain":"acme.com"}`, ""); code != 401 {
		t.Errorf("no key = %d, want 401", code)
	}
	if code, _ := do("POST", "/v1/prospects", `{"domain":"acme.com"}`, "wrong"); code != 401 {
		t.Errorf("wrong key = %d, want 401", code)
	}
	if code, out := do("POST", "/v1/prospects", `{"domain":"nope"}`, "secret"); code != 400 || !strings.Contains(out["error"].(string), "not a domain") {
		t.Errorf("bad domain = %d %v", code, out)
	}
	if code, _ := do("POST", "/v1/prospects", `{"domain":"acme.com","extra":1}`, "secret"); code != 400 {
		t.Errorf("unknown field = %d, want 400", code)
	}
	code, job := do("POST", "/v1/prospects", `{"domain":"https://acme.com","target":"PG owners","location":"Bengaluru"}`, "secret")
	if code != 202 || job["status"] != JobQueued || job["domain"] != "acme.com" {
		t.Fatalf("submit = %d %v", code, job)
	}
	if code, got := do("GET", "/v1/prospects/"+job["id"].(string), "", "secret"); code != 200 || got["id"] != job["id"] {
		t.Errorf("get = %d %v", code, got)
	}
	if code, _ := do("GET", "/v1/prospects/missing", "", "secret"); code != 404 {
		t.Errorf("missing job = %d, want 404", code)
	}
	if code, _ := do("GET", "/v1/companies/acme.com", "", "secret"); code != 404 {
		t.Errorf("unknown company = %d, want 404", code)
	}
}

func TestOllamaProfile(t *testing.T) {
	var body map[string]any
	reply := `{"company_name":"Acme","summary":"s","offering":"o","customer_type":"b2b","target_summary":"t",
		"target_industries":[],"target_keywords":["hostel"],"target_locations":[],"places_queries":["hostels in pune"],"web_queries":[]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/chat" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		done := "stop"
		if body["model"] == "tiny" {
			done = "length"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"message": map[string]any{"role": "assistant", "content": reply}, "done": true, "done_reason": done})
	}))
	defer srv.Close()
	cfg := config.Default().Prospect.Ollama
	cfg.URL, cfg.Model = srv.URL+"/", "qwen2.5:1.5b-instruct"
	p, err := NewOllama(cfg).Profile(context.Background(), ProfileInput{Domain: "acme.com", Pages: []PageText{{URL: "https://acme.com/", Text: "We sell beds."}}})
	if err != nil {
		t.Fatal(err)
	}
	if p.TargetKeywords[0] != "hostel" || p.PlacesQueries[0] != "hostels in pune" {
		t.Errorf("profile = %+v", p)
	}
	opts, _ := body["options"].(map[string]any)
	format, _ := body["format"].(map[string]any)
	msgs, _ := body["messages"].([]any)
	if body["stream"] != false || opts["num_ctx"] != float64(16384) || format["type"] != "object" || len(msgs) != 2 {
		t.Errorf("request = %v", body)
	}
	if raw, _ := json.Marshal(msgs); !strings.Contains(string(raw), "We sell beds.") {
		t.Errorf("prompt lacks the page text: %s", raw)
	}

	cfg.Model = "tiny"
	if _, err := NewOllama(cfg).Profile(context.Background(), ProfileInput{Domain: "acme.com"}); err == nil || !strings.Contains(err.Error(), "num_ctx") {
		t.Errorf("error = %v, want a truncation error", err)
	}
	cfg.URL = "http://127.0.0.1:1"
	if _, err := NewOllama(cfg).Profile(context.Background(), ProfileInput{Domain: "acme.com"}); err == nil {
		t.Error("want an error when Ollama is not running")
	}
}
