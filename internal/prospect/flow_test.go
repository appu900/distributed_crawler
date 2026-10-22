package prospect

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/xuri/excelize/v2"

	"github.com/appu/leadgraph/internal/config"
	"github.com/appu/leadgraph/internal/graph"
	"github.com/appu/leadgraph/internal/testsite"
)

// waitStatus polls a job until it reaches one of the states.
func (w *world) waitStatus(t *testing.T, id string, states ...string) *Job {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		job, err := w.svc.Get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range states {
			if job.Status == s {
				return job
			}
		}
		if job.Status == JobFailed {
			t.Fatalf("job failed: %s", job.Error)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("job %s never reached %v", id, states)
	return nil
}

// The job stops after profiling with a plan; confirmed with edits, it runs
// the edited searches, applies the exclude list and requirements, and
// delivers no more leads than asked for.
func TestConfirmFlow(t *testing.T) {
	w := newWorld(t)
	w.prof.profile = Profile{TargetKeywords: []string{"logistics"}, PlacesQueries: []string{"model query"}}
	w.src.results["edited query"] = []Candidate{
		{Name: "Globex", Website: "http://" + testsite.Globex + "/"},
		{Name: "Excluded PG", Place: &PlaceInfo{PlaceID: "x", Name: "Excluded PG", Phone: "+91 98765 43210"}},
		{Name: "Phone-only PG", Place: &PlaceInfo{PlaceID: "y", Name: "Phone-only PG", Phone: "+91 80 1111 2222"}},
		{Name: "Silent PG", Place: &PlaceInfo{PlaceID: "z", Name: "Silent PG"}},
	}
	job, err := w.svc.Submit(context.Background(), Request{
		Domain: "http://" + testsite.Acme, MaxLeads: 2, Require: []string{"Phone"}, Exclude: []string{"098765 43210"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if job.Request.Require[0] != RequirePhone {
		t.Errorf("require not normalized: %v", job.Request.Require)
	}
	waiting := w.waitStatus(t, job.ID, JobAwaitingConfirm)
	if waiting.Confirmed || waiting.Plan == nil || waiting.Plan.Searches[SourcePlaces] != 1 || waiting.Plan.MaxLeads != 2 {
		t.Fatalf("plan = %+v", waiting.Plan)
	}
	if len(waiting.Targets) != 0 || len(w.src.queries) != 0 {
		t.Fatal("the job searched before it was confirmed")
	}

	if _, err := w.svc.Confirm(context.Background(), job.ID, Edits{PlacesQueries: []string{" edited query ", ""}, MaxLeads: 9999}); !errors.Is(err, ErrBadRequest) {
		t.Errorf("confirm with too many leads = %v, want a bad request", err)
	}
	if _, err := w.svc.Confirm(context.Background(), job.ID, Edits{PlacesQueries: []string{" edited query ", ""}}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.svc.Confirm(context.Background(), job.ID, Edits{}); !errors.Is(err, ErrConflict) {
		t.Errorf("second confirm = %v, want a conflict", err)
	}
	done := w.waitStatus(t, job.ID, JobDone)
	if strings.Join(w.src.queries, ",") != "edited query" {
		t.Errorf("searches run = %v, want only the edited one", w.src.queries)
	}
	if !done.Confirmed {
		t.Error("job not marked confirmed")
	}
	if target(done, "") == nil {
		t.Fatal("places-only targets missing")
	}
	for _, tg := range done.Targets {
		if tg.Name == "Excluded PG" {
			t.Error("a business on the exclude list was returned")
		}
		if tg.Name == "Silent PG" && (tg.Qualified || strings.Join(tg.Missing, ",") != "phone") {
			t.Errorf("lead without a phone = %+v, want unqualified, missing phone", tg)
		}
	}
	if done.Counts["qualified"] != 2 || !done.Targets[0].Qualified || !done.Targets[1].Qualified {
		t.Errorf("counts %v; qualified leads must sort first", done.Counts)
	}
	if done.Targets[0].Domain != testsite.Globex {
		t.Errorf("best lead = %+v, want globex (website, emails, people)", done.Targets[0])
	}
	if len(done.Warnings) == 0 || !strings.Contains(strings.Join(done.Warnings, " "), "exclude list") {
		t.Errorf("warnings = %v, want the exclusion reported", done.Warnings)
	}

	// Exports: without Google data only crawled leads are in the file.
	data, name, err := w.svc.Export(context.Background(), job.ID, FormatXLSX)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(name, "leads-acme.test-") || !strings.HasSuffix(name, ".xlsx") {
		t.Errorf("file name = %s", name)
	}
	rows := sheetRows(t, data, "Leads")
	if len(rows) != 2 || rows[0][0] != "Score" || strings.Contains(strings.Join(rows[0], "|"), "Google") {
		t.Fatalf("xlsx rows = %v, want a header without Google columns and one crawled lead", rows)
	}
	if rows[1][2] != "Globex Industries" || !strings.Contains(rows[1][5], "@globex.test") || rows[1][6] == "" {
		t.Errorf("lead row = %v", rows[1])
	}
	if about := sheetRows(t, data, "Search"); len(about) < 10 || about[0][1] != testsite.Acme {
		t.Errorf("search sheet = %v", about)
	}

	w.svc.Cfg.ExportPlacesData = true
	csvData, _, err := w.svc.Export(context.Background(), job.ID, FormatCSV)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(csvData, []byte("\xef\xbb\xbf")) {
		t.Error("csv lacks the UTF-8 byte-order mark Excel needs")
	}
	text := string(csvData)
	if !strings.Contains(text, "Phone (Google)") || !strings.Contains(text, "Phone-only PG") || strings.Contains(text, "Silent PG") {
		t.Errorf("csv with Google data = %s", text)
	}
	if n := strings.Count(strings.TrimSpace(text), "\n"); n != 2 {
		t.Errorf("csv has %d lead rows, want max_leads = 2", n)
	}
	if _, _, err := w.svc.Export(context.Background(), job.ID, "pdf"); !errors.Is(err, ErrBadRequest) {
		t.Errorf("unknown format = %v", err)
	}
}

func sheetRows(t *testing.T, data []byte, sheet string) [][]string {
	t.Helper()
	f, err := excelize.OpenReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := f.GetRows(sheet)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// The event stream sends the job as it changes and closes when it waits
// for confirmation and again when it is done.
func TestEventStream(t *testing.T) {
	old := eventInterval
	eventInterval = 50 * time.Millisecond
	t.Cleanup(func() { eventInterval = old })
	w := newWorld(t)
	w.prof.profile = Profile{TargetKeywords: []string{"logistics"}}
	srv := httptest.NewServer(Handler(w.svc, "k", nil))
	defer srv.Close()

	job, err := w.svc.Submit(context.Background(), Request{Domain: "http://" + testsite.Acme})
	if err != nil {
		t.Fatal(err)
	}
	stream := func() []string {
		resp, err := http.Get(srv.URL + "/v1/prospects/" + job.ID + "/events?key=k")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatalf("events = %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
		}
		var states []string
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			if data, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
				var j Job
				if err := json.Unmarshal([]byte(data), &j); err != nil {
					t.Fatal(err)
				}
				if len(states) == 0 || states[len(states)-1] != j.Status {
					states = append(states, j.Status)
				}
			}
		}
		return states
	}
	first := stream()
	if first[len(first)-1] != JobAwaitingConfirm {
		t.Fatalf("first stream states = %v, want it to end awaiting confirmation", first)
	}
	resp, err := http.Post(srv.URL+"/v1/prospects/"+job.ID+"/confirm?key=k", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("confirm without a body = %d", resp.StatusCode)
	}
	second := stream()
	if second[len(second)-1] != JobDone {
		t.Errorf("second stream states = %v, want it to end done", second)
	}

	dl, err := http.Get(srv.URL + "/v1/prospects/" + job.ID + "/leads.xlsx?key=k")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(dl.Body)
	dl.Body.Close()
	if dl.StatusCode != 200 || !strings.Contains(dl.Header.Get("Content-Disposition"), "leads-acme.test") || len(body) == 0 {
		t.Errorf("download = %d %q (%d bytes)", dl.StatusCode, dl.Header.Get("Content-Disposition"), len(body))
	}
	for path, want := range map[string]int{
		"/v1/prospects/" + job.ID + "/leads.pdf?key=k": 404,
		"/v1/prospects/" + job.ID + "/leads.xlsx":      401,
		"/": 200,
	} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("GET %s = %d, want %d", path, resp.StatusCode, want)
		}
	}
}

func TestDiscoverDropsResultsOutsideArea(t *testing.T) {
	w := newWorld(t)
	w.prof.profile = Profile{TargetKeywords: []string{"pg"}, PlacesQueries: []string{"pg"}}
	w.src.results["pg"] = []Candidate{
		{Name: "Near PG", Place: &PlaceInfo{PlaceID: "n", Name: "Near PG", Lat: 12.9200, Lng: 77.6390}},
		{Name: "Far PG", Place: &PlaceInfo{PlaceID: "f", Name: "Far PG", Lat: 13.0500, Lng: 77.5000}},
	}
	job := w.run(t, Request{Domain: "http://" + testsite.Acme, Target: "pg owners", AutoConfirm: true,
		Area: &Area{Lat: 12.9116, Lng: 77.6389, RadiusKm: 2}})
	if len(job.Targets) != 1 || job.Targets[0].Name != "Near PG" || job.Targets[0].DistanceKm != 0.9 {
		t.Fatalf("targets = %+v, want only the place inside the circle", job.Targets)
	}
	if !strings.Contains(strings.Join(job.Targets[0].Why, ";"), "km away") {
		t.Errorf("why = %v", job.Targets[0].Why)
	}
}

func TestRequestValidation(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	s := &Service{Cfg: config.Default().Prospect, RDB: rdb, Prefix: "t", Dir: &MemoryDirectory{G: graph.NewMemory(0)}}
	bad := []Request{
		{Domain: "a.com", Area: &Area{Lat: 0, Lng: 0, RadiusKm: 5}},
		{Domain: "a.com", Area: &Area{Lat: 12.9, Lng: 77.6, RadiusKm: 0}},
		{Domain: "a.com", Area: &Area{Lat: 12.9, Lng: 77.6, RadiusKm: 51}},
		{Domain: "a.com", Area: &Area{Lat: 95, Lng: 77.6, RadiusKm: 5}},
		{Domain: "a.com", MaxLeads: -1},
		{Domain: "a.com", MaxLeads: 501},
		{Domain: "a.com", Require: []string{"fax"}},
		{Domain: "a.com", Exclude: make([]string, maxExclude+1)},
	}
	for _, req := range bad {
		if _, err := s.Submit(context.Background(), req); !errors.Is(err, ErrBadRequest) {
			t.Errorf("Submit(%+v) = %v, want a bad request", req, err)
		}
	}
	job, err := s.Submit(context.Background(), Request{Domain: "a.com"})
	if err != nil || job.Request.MaxLeads != 100 {
		t.Errorf("default max_leads: %+v %v", job, err)
	}
	if _, err := s.Confirm(context.Background(), job.ID, Edits{}); !errors.Is(err, ErrConflict) {
		t.Errorf("confirming a queued job = %v, want a conflict", err)
	}
	if _, err := s.Confirm(context.Background(), "nope", Edits{}); !errors.Is(err, ErrNotFound) {
		t.Errorf("confirming a missing job = %v", err)
	}
}

func TestScoreTargets(t *testing.T) {
	job := &Job{
		Request: Request{Require: []string{RequirePhone}, Area: &Area{Lat: 1, Lng: 1, RadiusKm: 5}},
		Profile: &Profile{TargetKeywords: []string{"hostel", "pg"}},
		Targets: []*Target{
			{Name: "Quiet Hostel", Place: &PlaceInfo{Name: "Quiet Hostel"}},
			{Name: "Zolo Stays Koramangala", Domain: "zolo.in", DistanceKm: 1.2,
				Place: &PlaceInfo{Name: "Zolo Stays Koramangala", Phone: "+91 80 1", Reviews: 240, Rating: 4.1},
				Company: &Company{Name: "Zolo Stays Koramangala", Description: "PG and hostel rooms", Emails: []Email{{Address: "hi@zolo.in"}},
					People: []Person{{Name: "Asha Rao", Title: "Founder"}}}},
			{Name: "Zolo Stays HSR", Place: &PlaceInfo{Name: "Zolo Stays HSR", Phone: "+91 80 2222 3333"}},
		},
	}
	scoreTargets(job)
	best := job.Targets[0]
	if best.Domain != "zolo.in" || best.Score != 100 || !best.Qualified {
		t.Errorf("best = %+v", best)
	}
	why := strings.Join(best.Why, "; ")
	for _, want := range []string{"“hostel”", "phone available", "1 email", "Asha Rao (Founder)", "2 branches", "240 Google reviews", "1.2 km away"} {
		if !strings.Contains(why, want) {
			t.Errorf("why %q lacks %q", why, want)
		}
	}
	last := job.Targets[2]
	if last.Name != "Quiet Hostel" || last.Qualified || strings.Join(last.Missing, ",") != "phone" {
		t.Errorf("unqualified lead must sort last: %+v", last)
	}
	if got := phoneKey("+91 (80) 1111-2222"); got != "8011112222" {
		t.Errorf("phoneKey = %s", got)
	}
	d, p := exclusions([]string{"https://www.Acme.com/x", "080 1111 2222", "junk", ""})
	if !d["acme.com"] || !p["8011112222"] || len(d)+len(p) != 2 {
		t.Errorf("exclusions = %v %v", d, p)
	}
}

func TestPlacesPagesAndArea(t *testing.T) {
	var bodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		bodies = append(bodies, body)
		if !strings.Contains(r.Header.Get("X-Goog-FieldMask"), "nextPageToken") {
			http.Error(w, "field mask lacks nextPageToken", 400)
			return
		}
		if body["pageToken"] == nil {
			_, _ = io.WriteString(w, `{"places":[{"id":"a","displayName":{"text":"A"},"userRatingCount":120,"location":{"latitude":12.9,"longitude":77.6}}],"nextPageToken":"p2"}`)
			return
		}
		_, _ = io.WriteString(w, `{"places":[{"id":"b","displayName":{"text":"B"}}],"nextPageToken":"p3"}`)
	}))
	defer srv.Close()
	p := NewPlaces(config.Places{APIKey: "k", MaxQueries: 1, PagesPerQuery: 2})
	p.Endpoint = srv.URL
	got, err := p.Search(context.Background(), Query{Text: "pg", Area: &Area{Lat: 12.9, Lng: 77.6, RadiusKm: 80}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || len(bodies) != 2 || got[0].Place.Reviews != 120 || got[0].Place.Lat != 12.9 {
		t.Fatalf("candidates = %+v after %d requests, want two pages and no third", got, len(bodies))
	}
	bias := bodies[0]["locationBias"].(map[string]any)["circle"].(map[string]any)
	if bias["radius"] != float64(50000) || bodies[1]["pageToken"] != "p2" {
		t.Errorf("first body %v, second body %v; want the radius capped at 50 km and the page token sent", bodies[0], bodies[1])
	}
	bodies = nil
	if got, _ := p.Search(context.Background(), Query{Text: "pg", Want: 1}); len(got) != 1 || len(bodies) != 1 {
		t.Errorf("Want=1 fetched %d pages", len(bodies))
	}
}
