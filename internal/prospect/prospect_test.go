package prospect

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/appu/leadgraph/internal/config"
	"github.com/appu/leadgraph/internal/graph"
	"github.com/appu/leadgraph/internal/pipeline"
	"github.com/appu/leadgraph/internal/pipeline/pipelinetest"
	"github.com/appu/leadgraph/internal/store"
	"github.com/appu/leadgraph/internal/testsite"
)

type fakeProfiler struct {
	mu      sync.Mutex
	calls   []ProfileInput
	profile Profile
	err     error
}

func (f *fakeProfiler) Profile(_ context.Context, in ProfileInput) (*Profile, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, in)
	if f.err != nil {
		return nil, f.err
	}
	p := f.profile
	return &p, nil
}

func (f *fakeProfiler) Calls() []ProfileInput {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ProfileInput{}, f.calls...)
}

type fakeSource struct {
	mu      sync.Mutex
	results map[string][]Candidate
	queries []string
}

func (f *fakeSource) Name() string                { return SourcePlaces }
func (f *fakeSource) Queries(p *Profile) []string { return p.PlacesQueries }
func (f *fakeSource) Requests() int               { return 1 }
func (f *fakeSource) Search(_ context.Context, q Query) ([]Candidate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, q.Text)
	return f.results[q.Text], nil
}

type world struct {
	site *testsite.Site
	svc  *Service
	prof *fakeProfiler
	src  *fakeSource
	mem  *graph.Memory
}

func newWorld(t *testing.T) *world {
	t.Helper()
	site, addr := pipelinetest.StartSite(t)
	cfg := pipelinetest.Config(addr)
	cfg.Prospect.SettleTime = 400 * time.Millisecond
	cfg.Prospect.CrawlTimeout = 60 * time.Second
	cfg.Prospect.Workers = 2
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	blob, mem := store.NewMem(), graph.NewMemory(cfg.Graph.MaxFacts)
	p := pipeline.New(pipeline.Deps{Cfg: cfg, RDB: rdb, Blob: blob, Graph: mem, Log: pipelinetest.Logger()})
	pipelinetest.Start(t, p)

	w := &world{site: site, mem: mem, prof: &fakeProfiler{}, src: &fakeSource{results: map[string][]Candidate{}}}
	w.svc = &Service{
		Cfg: cfg.Prospect, RDB: rdb, Prefix: cfg.Redis.KeyPrefix, Dir: &MemoryDirectory{G: mem},
		Crawler: p.Frontier, Blob: blob, Profiler: w.prof, Sources: []Source{w.src},
		Blocked: p.Suppress.DomainBlocked, Log: pipelinetest.Logger(), poll: 50 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = w.svc.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return w
}

// run submits a job and waits for it to finish.
func (w *world) run(t *testing.T, req Request) *Job {
	t.Helper()
	job, err := w.svc.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		got, err := w.svc.Get(context.Background(), job.ID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if got.Status == JobDone || got.Status == JobFailed {
			return got
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("job %s did not finish", job.ID)
	return nil
}

func target(job *Job, domain string) *Target {
	for _, t := range job.Targets {
		if t.Domain == domain {
			return t
		}
	}
	return nil
}

// The first job crawls the customer and the discovered target; an identical
// job is then answered from the cached profile and the graph without a
// single request to either site, and a job with a different target finds
// the company already in the graph.
func TestJobCrawlsOnceThenServesFromGraph(t *testing.T) {
	w := newWorld(t)
	w.prof.profile = Profile{
		CompanyName: "Acme Robotics", TargetKeywords: []string{"Logistics", "warehouse"},
		PlacesQueries: []string{"logistics companies"},
	}
	w.src.results["logistics companies"] = []Candidate{
		{Name: "Globex (listing)", Website: "http://" + testsite.Globex + "/team"},
		{Name: "Corner PG", Place: &PlaceInfo{PlaceID: "place-1", Name: "Corner PG", Phone: "+91 80 1234 5678"}},
		{Name: "Directory entry", Website: "https://www.facebook.com/globex"},
		{Name: "The customer itself", Website: "http://" + testsite.Acme + "/"},
	}

	job := w.run(t, Request{Domain: "http://" + testsite.Acme, AutoConfirm: true})
	if job.Status != JobDone {
		t.Fatalf("job failed: %s", job.Error)
	}
	calls := w.prof.Calls()
	if len(calls) != 1 {
		t.Fatalf("profiler called %d times, want 1", len(calls))
	}
	var texts []string
	for _, p := range calls[0].Pages {
		texts = append(texts, p.Text)
	}
	if all := strings.Join(texts, "\n"); !strings.Contains(all, "Acme Robotics") {
		t.Errorf("profiler did not get the customer's site text; pages: %+v", calls[0].Pages)
	}
	if calls[0].Pages[0].Type != "home" {
		t.Errorf("first page sent is %q, want the homepage", calls[0].Pages[0].Type)
	}
	if job.Profile == nil || job.Profile.Domain != testsite.Acme || job.Profile.TargetKeywords[0] != "logistics" {
		t.Errorf("profile not stored or not normalized: %+v", job.Profile)
	}

	if len(job.Targets) != 2 {
		t.Fatalf("targets = %+v, want globex and the place without a website", job.Targets)
	}
	g := target(job, testsite.Globex)
	if g == nil || g.Status != TargetCrawled || g.Sources[0] != SourcePlaces {
		t.Fatalf("globex target = %+v, want crawled from places", g)
	}
	if g.Company == nil || g.Company.Pages == 0 || len(g.Company.People) == 0 {
		t.Errorf("globex company data missing: %+v", g.Company)
	}
	if g.Name != g.Company.Name || g.Name == "" {
		t.Errorf("target name %q, want the graph's company name %q", g.Name, g.Company.Name)
	}
	if nw := target(job, ""); nw == nil || nw.Status != TargetNoWebsite || nw.Place.Phone == "" {
		t.Errorf("place without website = %+v", nw)
	}

	before := w.site.Total()
	again := w.run(t, Request{Domain: testsite.Acme, AutoConfirm: true})
	if again.Status != JobDone {
		t.Fatalf("second job failed: %s", again.Error)
	}
	if n := len(w.prof.Calls()); n != 1 {
		t.Errorf("profiler called again (%d calls); the profile should come from cache", n)
	}
	if g := target(again, testsite.Globex); g == nil || g.Status != TargetCached || g.Company == nil {
		t.Errorf("second job's globex target = %+v, want cached with data", g)
	}
	if after := w.site.Total(); after != before {
		t.Errorf("second job made %d requests to the sites, want none", after-before)
	}

	w.prof.profile.PlacesQueries = nil
	known := w.run(t, Request{Domain: testsite.Acme, Target: "warehouse operators", AutoConfirm: true})
	if known.Status != JobDone {
		t.Fatalf("third job failed: %s", known.Error)
	}
	if g := target(known, testsite.Globex); g == nil || g.Sources[0] != SourceGraph || g.Status != TargetCached {
		t.Errorf("third job's globex target = %+v, want found in the graph and cached", g)
	}
	if target(known, testsite.Acme) != nil {
		t.Error("the customer was returned as its own target")
	}
}

func TestJobFailsWithoutSiteOrTarget(t *testing.T) {
	w := newWorld(t)
	job := w.run(t, Request{Domain: "unknown.test", AutoConfirm: true})
	if job.Status != JobFailed || !strings.Contains(job.Error, "target description") {
		t.Fatalf("job = %s %q, want failure asking for a target", job.Status, job.Error)
	}
	if len(w.prof.Calls()) != 0 {
		t.Error("profiler called without anything to profile")
	}

	w.prof.profile = Profile{TargetKeywords: []string{"robot"}}
	job = w.run(t, Request{Domain: "unknown.test", Target: "factories", AutoConfirm: true})
	if job.Status != JobDone || len(job.Warnings) == 0 {
		t.Fatalf("job = %s %q warnings %v, want done with a warning", job.Status, job.Error, job.Warnings)
	}
	if c := w.prof.Calls(); len(c) != 1 || c[0].TargetHint != "factories" || len(c[0].Pages) != 0 {
		t.Errorf("profiler input = %+v", c)
	}
}

func TestProfilerErrorFailsJob(t *testing.T) {
	w := newWorld(t)
	w.prof.err = errors.New("claude: HTTP 529: overloaded")
	job := w.run(t, Request{Domain: "http://" + testsite.Acme, AutoConfirm: true})
	if job.Status != JobFailed || !strings.Contains(job.Error, "overloaded") {
		t.Fatalf("job = %s %q", job.Status, job.Error)
	}
}

func TestSubmitValidates(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	s := &Service{Cfg: config.Default().Prospect, RDB: rdb, Prefix: "t", Dir: &MemoryDirectory{G: graph.NewMemory(0)},
		Blocked: func(_ context.Context, d string) bool { return d == "blocked.com" }}
	for _, bad := range []string{"", "not a domain", "localhost", "blocked.com"} {
		if _, err := s.Submit(context.Background(), Request{Domain: bad}); !errors.Is(err, ErrBadRequest) {
			t.Errorf("Submit(%q) = %v, want a bad-request error", bad, err)
		}
	}
	job, err := s.Submit(context.Background(), Request{Domain: "https://www.Example.co.uk/about?x=1"})
	if err != nil || job.Domain != "example.co.uk" || job.Status != JobQueued {
		t.Fatalf("Submit = %+v, %v", job, err)
	}
	if n, _ := rdb.LLen(context.Background(), "t:prospect:jobs").Result(); n != 1 {
		t.Errorf("queue length %d, want 1", n)
	}
}

func TestScore(t *testing.T) {
	blr := TargetLocation{CityNames: []string{"bengaluru", "bangalore"}, CountryCode: "IN"}
	cases := []struct {
		name string
		c    candidate
		q    MatchQuery
		ok   bool
	}{
		{"keyword, no area", candidate{text: "cozy paying guest rooms"}, MatchQuery{Keywords: []string{"paying guest"}}, true},
		{"no keyword", candidate{text: "software consultancy"}, MatchQuery{Keywords: []string{"paying guest"}}, false},
		{"address in area", candidate{text: "pg for women", places: []Location{{City: "Bangalore", Country: "IN"}}},
			MatchQuery{Keywords: []string{"pg"}, Locations: []TargetLocation{blr}}, true},
		{"address elsewhere", candidate{text: "pg for women", places: []Location{{City: "Pune", Country: "IN"}}},
			MatchQuery{Keywords: []string{"pg"}, Locations: []TargetLocation{blr}}, false},
		{"area named in text", candidate{text: "pg in koramangala, bengaluru"},
			MatchQuery{Keywords: []string{"pg"}, Locations: []TargetLocation{blr}}, true},
		{"address abroad, area named in text", candidate{text: "pg bangalore road", places: []Location{{City: "Bangalore", Country: "US"}}},
			MatchQuery{Keywords: []string{"pg"}, Locations: []TargetLocation{{CityNames: []string{"bangalore"}, CountryCode: "IN"}}}, true},
		{"country only, unknown", candidate{text: "hostel"}, MatchQuery{Keywords: []string{"hostel"}, Locations: []TargetLocation{{CountryCode: "IN"}}}, true},
		{"country only, other", candidate{text: "hostel", country: "DE"}, MatchQuery{Keywords: []string{"hostel"}, Locations: []TargetLocation{{CountryCode: "IN"}}}, false},
	}
	for _, tc := range cases {
		if _, ok := score(tc.c, tc.q); ok != tc.ok {
			t.Errorf("%s: ok = %v, want %v", tc.name, ok, tc.ok)
		}
	}

	ranked := rank([]candidate{
		{domain: "one.com", text: "pg"},
		{domain: "two.com", text: "pg hostel near bangalore"},
		{domain: "me.com", text: "pg hostel"},
		{domain: "three.com", text: "pg", places: []Location{{City: "Bengaluru"}}},
	}, MatchQuery{Keywords: []string{"pg", "hostel"}, Locations: []TargetLocation{blr}, Exclude: "me.com"}, 2)
	if strings.Join(ranked, ",") != "two.com,three.com" {
		t.Errorf("rank = %v", ranked)
	}
}

func TestGroundLocations(t *testing.T) {
	p := &Profile{TargetLocations: []TargetLocation{
		{CityNames: []string{"bengaluru", "bangalore"}, CountryCode: "IN"},
		{CityNames: []string{"pune"}},
		{Region: "Bavaria"},
		{CountryCode: "IN"},
	}}
	pages := []PageText{{Text: "Serving PG owners across Bangalore."}}
	dropped := groundLocations(p, Request{Location: "and Munich, Bavaria"}, pages)
	if len(p.TargetLocations) != 3 || strings.Join(dropped, ",") != "pune" {
		t.Errorf("kept %+v, dropped %v; want pune dropped only", p.TargetLocations, dropped)
	}
}

func TestHosts(t *testing.T) {
	got := strings.Join(hosts("globex.com", "https://shop.globex.com/x"), ",")
	if got != "globex.com,www.globex.com,shop.globex.com" {
		t.Errorf("hosts = %s", got)
	}
	if got := strings.Join(hosts("globex.com", "globex.com"), ","); got != "globex.com,www.globex.com" {
		t.Errorf("hosts = %s", got)
	}
}
