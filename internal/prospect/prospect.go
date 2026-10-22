// Package prospect finds leads for a customer. A job profiles the customer's
// company from its website (crawling it first if the graph has nothing
// fresh) and asks a model which businesses would buy from it. The customer
// then confirms or edits that plan, and the job discovers such businesses in
// the graph and through search APIs, crawls the ones the graph does not
// already know, and scores them. Results are read from the graph, so data
// collected for one customer serves every later one without a recrawl.
//
// Jobs live in Redis:
//
//	{p}:prospect:jobs              list of job IDs waiting for a worker
//	{p}:prospect:job:{id}          job JSON, expires after prospect.job_ttl
//	{p}:prospect:job:{id}:confirm  set once the plan is confirmed
//	{p}:prospect:profile:{h}       cached customer profile, expires after prospect.max_age
package prospect

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/appu/leadgraph/internal/config"
	"github.com/appu/leadgraph/internal/extract"
	"github.com/appu/leadgraph/internal/metrics"
	"github.com/appu/leadgraph/internal/store"
	"github.com/appu/leadgraph/internal/urlx"
)

// Job states.
const (
	JobQueued          = "queued"
	JobProfiling       = "profiling"
	JobAwaitingConfirm = "awaiting_confirmation"
	JobDiscovering     = "discovering"
	JobCrawling        = "crawling"
	JobDone            = "done"
	JobFailed          = "failed"
)

// Target states.
const (
	TargetCached    = "cached"     // fresh data was already in the graph
	TargetCrawling  = "crawling"   // a crawl is running
	TargetCrawled   = "crawled"    // crawled for this job
	TargetPartial   = "partial"    // the crawl outlasted prospect.crawl_timeout
	TargetFailed    = "failed"     // the crawl produced no readable page
	TargetBlocked   = "blocked"    // suppressed or outside the country policy
	TargetNoWebsite = "no_website" // known only from a places listing
)

// Discovery sources a target can come from.
const (
	SourceGraph  = "graph"
	SourcePlaces = "google_places"
	SourceWeb    = "web_search"
)

// Requirements a lead can be filtered on.
const (
	RequirePhone   = "phone"
	RequireEmail   = "email"
	RequireWebsite = "website"
)

// maxExclude bounds the exclusion list of one request.
const maxExclude = 10000

// Area is a circle targets should be in.
type Area struct {
	Lat      float64 `json:"lat"`
	Lng      float64 `json:"lng"`
	RadiusKm float64 `json:"radius_km"`
}

// Request starts a job.
type Request struct {
	// Domain is the customer's own website.
	Domain string `json:"domain"`
	// Target optionally says who the customer sells to ("PG accommodation
	// owners"); it overrides what the website suggests.
	Target string `json:"target,omitempty"`
	// Location optionally names the area targets should be in ("Bengaluru").
	Location string `json:"location,omitempty"`
	// Area optionally pins the area on a map.
	Area *Area `json:"area,omitempty"`
	// MaxLeads is how many leads to deliver; prospect.default_leads if 0.
	MaxLeads int `json:"max_leads,omitempty"`
	// Require keeps only leads with these: phone, email, website.
	Require []string `json:"require,omitempty"`
	// Exclude lists domains and phone numbers never to return, such as
	// existing customers.
	Exclude []string `json:"exclude,omitempty"`
	// AutoConfirm skips the confirmation step.
	AutoConfirm bool `json:"auto_confirm,omitempty"`
}

// Edits change a plan when it is confirmed. A nil list keeps the plan's.
type Edits struct {
	TargetKeywords []string `json:"target_keywords,omitempty"`
	PlacesQueries  []string `json:"places_queries,omitempty"`
	WebQueries     []string `json:"web_queries,omitempty"`
	MaxLeads       int      `json:"max_leads,omitempty"`
}

// TargetLocation is an area target companies should be in.
type TargetLocation struct {
	// CityNames are lower-case names of the city or region, with common
	// alternate spellings.
	CityNames []string `json:"city_names"`
	Region    string   `json:"region"`
	// CountryCode is ISO 3166-1 alpha-2, upper case.
	CountryCode string `json:"country_code"`
}

// Profile is what the model concluded about a customer.
type Profile struct {
	Domain           string           `json:"domain"`
	CompanyName      string           `json:"company_name"`
	Summary          string           `json:"summary"`
	Offering         string           `json:"offering"`
	CustomerType     string           `json:"customer_type"`
	TargetSummary    string           `json:"target_summary"`
	TargetIndustries []string         `json:"target_industries"`
	TargetKeywords   []string         `json:"target_keywords"`
	TargetLocations  []TargetLocation `json:"target_locations"`
	PlacesQueries    []string         `json:"places_queries"`
	WebQueries       []string         `json:"web_queries"`
	// Pages are the URLs the profile was built from.
	Pages      []string  `json:"pages,omitempty"`
	ProfiledAt time.Time `json:"profiled_at"`
}

// Plan is what a confirmed job will do, shown before it runs.
type Plan struct {
	MaxLeads int `json:"max_leads"`
	// KnownMatches are companies already in the graph that fit.
	KnownMatches int `json:"known_matches"`
	// Searches is the most billed search requests the job makes, by source.
	Searches map[string]int `json:"searches"`
	// NewLeadsUpTo is the most candidates the searches can return.
	NewLeadsUpTo int `json:"new_leads_up_to"`
}

// PlaceInfo is what a places listing says about a business. It is kept only
// inside the job, never written to the graph.
type PlaceInfo struct {
	PlaceID string  `json:"place_id"`
	Name    string  `json:"name"`
	Address string  `json:"address,omitempty"`
	Phone   string  `json:"phone,omitempty"`
	Website string  `json:"website,omitempty"`
	MapsURL string  `json:"maps_url,omitempty"`
	Rating  float64 `json:"rating,omitempty"`
	Reviews int     `json:"reviews,omitempty"`
	Lat     float64 `json:"lat,omitempty"`
	Lng     float64 `json:"lng,omitempty"`
}

// Target is one company found for a job.
type Target struct {
	// Domain is the registrable domain; empty for a business without a
	// website.
	Domain  string     `json:"domain,omitempty"`
	Name    string     `json:"name,omitempty"`
	Sources []string   `json:"sources"`
	Status  string     `json:"status"`
	Place   *PlaceInfo `json:"place,omitempty"`
	// Listings counts the places listings merged into this target: several
	// listings sharing one website are branches of one business.
	Listings int `json:"listings,omitempty"`
	// DistanceKm is the distance from the request's area centre, if known.
	DistanceKm float64 `json:"distance_km,omitempty"`

	// Filled when the job is read.
	Company   *Company `json:"company,omitempty"`
	Score     int      `json:"score"`
	Why       []string `json:"why,omitempty"`
	Qualified bool     `json:"qualified"`
	Missing   []string `json:"missing,omitempty"`

	// seed is the URL a crawl starts from: the site's root as discovery
	// found it, so its scheme and host are kept.
	seed string
}

// Job is one prospecting run.
type Job struct {
	ID        string    `json:"id"`
	Request   Request   `json:"request"`
	Domain    string    `json:"domain"`
	Status    string    `json:"status"`
	Error     string    `json:"error,omitempty"`
	Warnings  []string  `json:"warnings,omitempty"`
	Profile   *Profile  `json:"profile,omitempty"`
	Plan      *Plan     `json:"plan,omitempty"`
	Confirmed bool      `json:"confirmed"`
	Targets   []*Target `json:"targets,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	// Counts summarises Targets by status, plus "qualified"; filled when
	// the job is read.
	Counts map[string]int `json:"counts,omitempty"`
}

// Finished reports whether the job will change no more.
func (j *Job) Finished() bool { return j.Status == JobDone || j.Status == JobFailed }

// Crawler is the part of the frontier a job drives.
type Crawler interface {
	Seed(ctx context.Context, seed string) (int, error)
	Recrawl(ctx context.Context, seed string) (int, error)
	Pending(ctx context.Context, hosts ...string) (bool, error)
	LastActivity(ctx context.Context, domain string) (time.Time, error)
}

// Service runs prospecting jobs.
type Service struct {
	Cfg      config.Prospect
	RDB      redis.UniversalClient
	Prefix   string
	Dir      Directory
	Crawler  Crawler
	Blob     store.Blob
	Profiler Profiler
	Sources  []Source
	// Blocked, if set, vetoes domains (suppression list, country policy).
	Blocked func(ctx context.Context, domain string) bool
	Log     *slog.Logger

	now  func() time.Time
	poll time.Duration
	skip map[string]bool
	once sync.Once
}

func (s *Service) init() {
	s.once.Do(func() {
		if s.Log == nil {
			s.Log = slog.Default()
		}
		if s.now == nil {
			s.now = time.Now
		}
		if s.poll == 0 {
			s.poll = time.Second
		}
		s.skip = map[string]bool{}
		for _, d := range s.Cfg.SkipDomains {
			s.skip[strings.ToLower(d)] = true
		}
	})
}

func (s *Service) queueKey() string           { return s.Prefix + ":prospect:jobs" }
func (s *Service) jobKey(id string) string    { return s.Prefix + ":prospect:job:" + id }
func (s *Service) profileKey(h string) string { return s.Prefix + ":prospect:profile:" + h }

var (
	// ErrNotFound is returned for an unknown or expired job.
	ErrNotFound = errors.New("prospect: not found")
	// ErrBadRequest wraps errors in what the caller sent.
	ErrBadRequest = errors.New("prospect: bad request")
	// ErrConflict is returned for an action the job's state does not allow.
	ErrConflict = errors.New("prospect: conflict")
)

// NormalizeDomain turns a domain or URL into its registrable domain.
func NormalizeDomain(raw string) (string, error) {
	home, err := urlx.SeedURL(raw)
	if err != nil {
		return "", fmt.Errorf("%w: %q is not a domain or URL", ErrBadRequest, raw)
	}
	u, _ := url.Parse(home)
	d := urlx.Registrable(u.Hostname())
	if d == "" || !strings.Contains(d, ".") {
		return "", fmt.Errorf("%w: %q is not a domain or URL", ErrBadRequest, raw)
	}
	return d, nil
}

// phoneKey reduces a phone number to its last ten digits, which identify it
// across national and international formats; empty if it has fewer than 7.
func phoneKey(raw string) string {
	var digits []byte
	for i := 0; i < len(raw); i++ {
		if raw[i] >= '0' && raw[i] <= '9' {
			digits = append(digits, raw[i])
		}
	}
	if len(digits) < 7 {
		return ""
	}
	if len(digits) > 10 {
		digits = digits[len(digits)-10:]
	}
	return string(digits)
}

// exclusions splits an exclusion list into domains and phone keys.
func exclusions(list []string) (domains, phones map[string]bool) {
	domains, phones = map[string]bool{}, map[string]bool{}
	for _, e := range list {
		e = strings.TrimSpace(e)
		if strings.ContainsAny(e, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ") {
			if d, err := NormalizeDomain(e); err == nil {
				domains[d] = true
			}
		} else if k := phoneKey(e); k != "" {
			phones[k] = true
		}
	}
	return domains, phones
}

func (s *Service) normalizeRequest(req *Request) error {
	req.Target = clip(strings.TrimSpace(req.Target), 500)
	req.Location = clip(strings.TrimSpace(req.Location), 200)
	if a := req.Area; a != nil {
		if a.Lat < -90 || a.Lat > 90 || a.Lng < -180 || a.Lng > 180 || (a.Lat == 0 && a.Lng == 0) {
			return fmt.Errorf("%w: area needs a valid lat and lng", ErrBadRequest)
		}
		if a.RadiusKm <= 0 || a.RadiusKm > 50 {
			return fmt.Errorf("%w: area radius_km must be more than 0 and at most 50", ErrBadRequest)
		}
	}
	if req.MaxLeads == 0 {
		req.MaxLeads = s.Cfg.DefaultLeads
	}
	if req.MaxLeads < 0 || req.MaxLeads > s.Cfg.MaxTargets {
		return fmt.Errorf("%w: max_leads must be in 1..%d", ErrBadRequest, s.Cfg.MaxTargets)
	}
	var require []string
	for _, r := range req.Require {
		r = strings.ToLower(strings.TrimSpace(r))
		switch r {
		case RequirePhone, RequireEmail, RequireWebsite:
			require = appendUnique(require, r)
		default:
			return fmt.Errorf("%w: require accepts phone, email and website, not %q", ErrBadRequest, r)
		}
	}
	req.Require = require
	if len(req.Exclude) > maxExclude {
		return fmt.Errorf("%w: exclude takes at most %d entries", ErrBadRequest, maxExclude)
	}
	return nil
}

// Submit validates a request, stores the job and queues it for a worker.
func (s *Service) Submit(ctx context.Context, req Request) (*Job, error) {
	s.init()
	domain, err := NormalizeDomain(req.Domain)
	if err != nil {
		return nil, err
	}
	if err := s.normalizeRequest(&req); err != nil {
		return nil, err
	}
	if s.Blocked != nil && s.Blocked(ctx, domain) {
		return nil, fmt.Errorf("%w: %s is suppressed", ErrBadRequest, domain)
	}
	id := make([]byte, 12)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	now := s.now().UTC()
	job := &Job{ID: hex.EncodeToString(id), Request: req, Domain: domain, Status: JobQueued, CreatedAt: now, UpdatedAt: now}
	if err := s.save(ctx, job); err != nil {
		return nil, err
	}
	if err := s.RDB.RPush(ctx, s.queueKey(), job.ID).Err(); err != nil {
		return nil, fmt.Errorf("prospect: queueing job: %w", err)
	}
	return job, nil
}

// Confirm applies edits to a job waiting for confirmation and queues it to
// run. A job is confirmed at most once.
func (s *Service) Confirm(ctx context.Context, id string, e Edits) (*Job, error) {
	s.init()
	job, err := s.load(ctx, id)
	if err != nil {
		return nil, err
	}
	if job.Status != JobAwaitingConfirm {
		return nil, fmt.Errorf("%w: the job is %s, not awaiting confirmation", ErrConflict, job.Status)
	}
	if e.MaxLeads < 0 || e.MaxLeads > s.Cfg.MaxTargets {
		return nil, fmt.Errorf("%w: max_leads must be in 1..%d", ErrBadRequest, s.Cfg.MaxTargets)
	}
	ok, err := s.RDB.SetNX(ctx, s.jobKey(id)+":confirm", 1, s.Cfg.JobTTL).Result()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: the job was already confirmed", ErrConflict)
	}
	p := job.Profile
	if e.TargetKeywords != nil {
		p.TargetKeywords = cleanList(e.TargetKeywords, 30, 100)
	}
	if e.PlacesQueries != nil {
		p.PlacesQueries = cleanList(e.PlacesQueries, 10, 200)
	}
	if e.WebQueries != nil {
		p.WebQueries = cleanList(e.WebQueries, 10, 200)
	}
	if e.MaxLeads > 0 {
		job.Request.MaxLeads = e.MaxLeads
	}
	normalizeProfile(p)
	if job.Plan, err = s.plan(ctx, job); err != nil {
		return nil, err
	}
	job.Confirmed, job.Status = true, JobQueued
	if err := s.save(ctx, job); err != nil {
		return nil, err
	}
	if err := s.RDB.RPush(ctx, s.queueKey(), job.ID).Err(); err != nil {
		return nil, fmt.Errorf("prospect: queueing job: %w", err)
	}
	return job, nil
}

func cleanList(in []string, n, size int) []string {
	out := []string{}
	for _, v := range in {
		if v = clip(strings.TrimSpace(v), size); v != "" && len(out) < n {
			out = appendUnique(out, v)
		}
	}
	return out
}

func (s *Service) save(ctx context.Context, job *Job) error {
	job.UpdatedAt = s.now().UTC()
	data, err := json.Marshal(job)
	if err != nil {
		return err
	}
	if err := s.RDB.Set(ctx, s.jobKey(job.ID), data, s.Cfg.JobTTL).Err(); err != nil {
		return fmt.Errorf("prospect: saving job: %w", err)
	}
	return nil
}

func (s *Service) load(ctx context.Context, id string) (*Job, error) {
	data, err := s.RDB.Get(ctx, s.jobKey(id)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var job Job
	if err := json.Unmarshal(data, &job); err != nil {
		return nil, fmt.Errorf("prospect: decoding job %s: %w", id, err)
	}
	return &job, nil
}

// Get returns a job with each target's current data from the graph, scored
// and sorted best first.
func (s *Service) Get(ctx context.Context, id string) (*Job, error) {
	s.init()
	job, err := s.load(ctx, id)
	if err != nil {
		return nil, err
	}
	var domains []string
	for _, t := range job.Targets {
		if t.Domain != "" && t.Status != TargetBlocked {
			domains = append(domains, t.Domain)
		}
	}
	companies, err := s.Dir.Companies(ctx, domains)
	if err != nil {
		return nil, err
	}
	for _, t := range job.Targets {
		if c := companies[t.Domain]; c != nil && t.Domain != "" {
			t.Company = c
			if c.Name != "" {
				t.Name = c.Name
			}
		}
	}
	scoreTargets(job)
	job.Counts = map[string]int{}
	for _, t := range job.Targets {
		job.Counts[t.Status]++
		if t.Qualified {
			job.Counts["qualified"]++
		}
	}
	return job, nil
}

// Company returns what the graph holds for a domain, or ErrNotFound.
func (s *Service) Company(ctx context.Context, raw string) (*Company, bool, error) {
	s.init()
	domain, err := NormalizeDomain(raw)
	if err != nil {
		return nil, false, err
	}
	cs, err := s.Dir.Companies(ctx, []string{domain})
	if err != nil {
		return nil, false, err
	}
	c := cs[domain]
	if c == nil {
		return nil, false, ErrNotFound
	}
	return c, s.fresh(c), nil
}

// Run takes jobs off the queue with prospect.workers workers until ctx is
// cancelled. A job interrupted by shutdown is marked failed.
func (s *Service) Run(ctx context.Context) error {
	s.init()
	var wg sync.WaitGroup
	for range s.Cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.work(ctx)
		}()
	}
	wg.Wait()
	return nil
}

func (s *Service) work(ctx context.Context) {
	for ctx.Err() == nil {
		res, err := s.RDB.BLPop(ctx, 2*time.Second, s.queueKey()).Result()
		if errors.Is(err, redis.Nil) || ctx.Err() != nil {
			continue
		}
		if err != nil {
			s.Log.Error("reading prospect queue failed", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
			continue
		}
		job, err := s.load(ctx, res[1])
		if err != nil {
			s.Log.Warn("dropping queued prospect job", "id", res[1], "error", err)
			continue
		}
		s.process(ctx, job)
	}
}

func (s *Service) process(ctx context.Context, job *Job) {
	log := s.Log.With("job", job.ID, "domain", job.Domain)
	start := s.now()
	finished, err := s.runJob(ctx, job, log)
	// The job record must be written even when ctx is the reason it ended.
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	switch {
	case err == nil && !finished:
		job.Status = JobAwaitingConfirm
	case err == nil:
		job.Status = JobDone
	case ctx.Err() != nil:
		job.Status, job.Error = JobFailed, "interrupted by shutdown; submit the job again"
	default:
		job.Status, job.Error = JobFailed, err.Error()
	}
	if job.Finished() {
		metrics.ProspectJobs.WithLabelValues(job.Status).Inc()
	}
	if serr := s.save(wctx, job); serr != nil {
		log.Error("saving job failed", "error", serr)
	}
	log.Info("prospect job step finished", "status", job.Status, "targets", len(job.Targets), "took", s.now().Sub(start).Round(time.Millisecond), "error", job.Error)
}

// runJob profiles the customer and plans the job, stopping there until the
// plan is confirmed; a confirmed job discovers and crawls. finished is false
// while the job waits for confirmation.
func (s *Service) runJob(ctx context.Context, job *Job, log *slog.Logger) (finished bool, err error) {
	if job.Profile == nil {
		job.Status = JobProfiling
		if err := s.save(ctx, job); err != nil {
			return false, err
		}
		if job.Profile, err = s.profile(ctx, job, log); err != nil {
			return false, err
		}
		if job.Plan, err = s.plan(ctx, job); err != nil {
			return false, err
		}
		if !job.Request.AutoConfirm {
			return false, nil
		}
		job.Confirmed = true
	}

	job.Status = JobDiscovering
	if err := s.save(ctx, job); err != nil {
		return false, err
	}
	if err := s.discover(ctx, job, log); err != nil {
		return false, err
	}

	job.Status = JobCrawling
	var crawl []*Target
	for _, t := range job.Targets {
		if t.Domain == "" {
			continue
		}
		status, err := s.startCrawl(ctx, t.Domain, t.seed)
		if err != nil {
			return false, err
		}
		t.Status = status
		if status == TargetCrawling {
			crawl = append(crawl, t)
		}
	}
	if err := s.save(ctx, job); err != nil {
		return false, err
	}
	return true, s.waitTargets(ctx, job, crawl)
}

// collectLimit is how many candidates a job gathers: twice the leads asked
// for, as filters and failed crawls drop some.
func (s *Service) collectLimit(job *Job) int {
	return min(s.Cfg.MaxTargets, 2*job.Request.MaxLeads)
}

// plan estimates what a job will do with its current profile.
func (s *Service) plan(ctx context.Context, job *Job) (*Plan, error) {
	known, err := s.Dir.Match(ctx, s.matchQuery(job), s.collectLimit(job))
	if err != nil {
		return nil, err
	}
	p := &Plan{MaxLeads: job.Request.MaxLeads, KnownMatches: len(known), Searches: map[string]int{}}
	for _, src := range s.Sources {
		n := len(src.Queries(job.Profile)) * src.Requests()
		if n > 0 {
			p.Searches[src.Name()] += n
			p.NewLeadsUpTo += n * placesPageSize
		}
	}
	return p, nil
}

func (s *Service) matchQuery(job *Job) MatchQuery {
	return MatchQuery{Keywords: job.Profile.TargetKeywords, Locations: job.Profile.TargetLocations, Exclude: job.Domain}
}

// profile returns the customer's profile, from cache when possible.
func (s *Service) profile(ctx context.Context, job *Job, log *slog.Logger) (*Profile, error) {
	area := ""
	if a := job.Request.Area; a != nil {
		area = fmt.Sprintf("%.4f,%.4f,%.1f", a.Lat, a.Lng, a.RadiusKm)
	}
	h := sha256.Sum256([]byte(job.Domain + "\x00" + strings.ToLower(job.Request.Target) + "\x00" +
		strings.ToLower(job.Request.Location) + "\x00" + area))
	key := s.profileKey(hex.EncodeToString(h[:12]))
	if data, err := s.RDB.Get(ctx, key).Bytes(); err == nil {
		var p Profile
		if json.Unmarshal(data, &p) == nil {
			metrics.ProspectCache.WithLabelValues("profile", "hit").Inc()
			return &p, nil
		}
	}
	metrics.ProspectCache.WithLabelValues("profile", "miss").Inc()

	seed := siteRoot(job.Request.Domain)
	status, err := s.startCrawl(ctx, job.Domain, seed)
	if err != nil {
		return nil, err
	}
	if status == TargetCrawling {
		t := &Target{Domain: job.Domain, Status: status, seed: seed}
		if err := s.waitTargets(ctx, job, []*Target{t}); err != nil {
			return nil, err
		}
	}
	pages, err := s.readPages(ctx, job.Domain)
	if err != nil {
		return nil, err
	}
	if len(pages) == 0 {
		if job.Request.Target == "" {
			return nil, fmt.Errorf("could not read any page of %s; submit again with a target description", job.Domain)
		}
		job.Warnings = append(job.Warnings, "could not read "+job.Domain+"; the profile is based on the target description only")
	}
	log.Info("profiling customer", "pages", len(pages))
	p, err := s.Profiler.Profile(ctx, ProfileInput{
		Domain: job.Domain, TargetHint: job.Request.Target, LocationHint: job.Request.Location, Area: job.Request.Area, Pages: pages,
	})
	if err != nil {
		return nil, err
	}
	p.Domain = job.Domain
	p.ProfiledAt = s.now().UTC()
	for _, pg := range pages {
		p.Pages = append(p.Pages, pg.URL)
	}
	normalizeProfile(p)
	if dropped := groundLocations(p, job.Request, pages); len(dropped) > 0 {
		log.Info("dropped target locations not named in the request or on the site", "locations", dropped)
	}
	if data, err := json.Marshal(p); err == nil {
		if err := s.RDB.Set(ctx, key, data, s.Cfg.MaxAge).Err(); err != nil {
			log.Warn("caching profile failed", "error", err)
		}
	}
	return p, nil
}

func normalizeProfile(p *Profile) {
	p.TargetKeywords = lowerUnique(p.TargetKeywords)
	for i := range p.TargetLocations {
		l := &p.TargetLocations[i]
		l.CityNames = lowerUnique(l.CityNames)
		l.CountryCode = strings.ToUpper(strings.TrimSpace(l.CountryCode))
	}
}

// groundLocations removes target areas that neither the request nor the
// customer's pages mention: a model must not restrict targets to a place it
// made up. Country-only areas are kept, as they rarely appear by name. It
// returns the names of the areas removed.
func groundLocations(p *Profile, req Request, pages []PageText) []string {
	var sb strings.Builder
	sb.WriteString(strings.ToLower(req.Target + " " + req.Location))
	for _, pg := range pages {
		sb.WriteString(" ")
		sb.WriteString(strings.ToLower(pg.Title + " " + pg.Text))
	}
	evidence := sb.String()
	var kept []TargetLocation
	var dropped []string
	for _, l := range p.TargetLocations {
		names := append([]string{}, l.CityNames...)
		if l.Region != "" {
			names = append(names, strings.ToLower(l.Region))
		}
		found := len(names) == 0
		for _, n := range names {
			if n != "" && strings.Contains(evidence, n) {
				found = true
				break
			}
		}
		if found {
			kept = append(kept, l)
		} else {
			dropped = append(dropped, strings.Join(names, "/"))
		}
	}
	p.TargetLocations = kept
	return dropped
}

func lowerUnique(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		s = strings.ToLower(strings.TrimSpace(s))
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// readPages loads the stored text of the customer's most telling pages.
func (s *Service) readPages(ctx context.Context, domain string) ([]PageText, error) {
	refs, err := s.Dir.Pages(ctx, domain, s.Cfg.Claude.MaxPages)
	if err != nil {
		return nil, err
	}
	var out []PageText
	for _, ref := range refs {
		rec, err := store.ReadRecord(ctx, s.Blob, store.Ref{Key: ref.RawKey, Offset: ref.RawOffset, Length: ref.RawLength})
		if err != nil {
			s.Log.Warn("reading stored page failed", "url", ref.URL, "error", err)
			continue
		}
		if rec.Tombstone {
			continue
		}
		text := extract.VisibleText(rec.Body, ref.URL, s.Cfg.Claude.MaxPageChars)
		if strings.TrimSpace(text) == "" {
			continue
		}
		out = append(out, PageText{URL: ref.URL, Type: ref.Type, Title: ref.Title, Text: text})
	}
	return out, nil
}

// distanceKm is the great-circle distance between two points.
func distanceKm(lat1, lng1, lat2, lng2 float64) float64 {
	const r = 6371.0
	rad := math.Pi / 180
	dLat, dLng := (lat2-lat1)*rad, (lng2-lng1)*rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLng/2)*math.Sin(dLng/2)
	return 2 * r * math.Asin(math.Sqrt(a))
}

// discover fills job.Targets from the graph and the search sources, saving
// after every search so watchers see leads as they are found.
func (s *Service) discover(ctx context.Context, job *Job, log *slog.Logger) error {
	limit := s.collectLimit(job)
	exDomains, exPhones := exclusions(job.Request.Exclude)
	area := job.Request.Area
	byDomain := map[string]*Target{}
	byPlace := map[string]*Target{}
	full := func() bool { return len(job.Targets) >= limit }
	excluded := 0
	add := func(source, domain, seed, name string, place *PlaceInfo) {
		if exDomains[domain] || (place != nil && exPhones[phoneKey(place.Phone)]) {
			excluded++
			return
		}
		if domain != "" {
			if t := byDomain[domain]; t != nil {
				t.Sources = appendUnique(t.Sources, source)
				if place != nil && (t.Place == nil || t.Place.PlaceID != place.PlaceID) {
					t.Listings++
				}
				if t.Place == nil {
					t.Place = place
				}
				return
			}
		} else if place != nil {
			if t := byPlace[place.PlaceID]; t != nil {
				t.Sources = appendUnique(t.Sources, source)
				return
			}
		}
		if full() {
			return
		}
		t := &Target{Domain: domain, Name: name, Sources: []string{source}, Place: place, seed: seed}
		if place != nil {
			t.Listings = 1
			if area != nil && place.Lat != 0 {
				t.DistanceKm = math.Round(distanceKm(area.Lat, area.Lng, place.Lat, place.Lng)*10) / 10
			}
		}
		if domain == "" {
			t.Status = TargetNoWebsite
		}
		job.Targets = append(job.Targets, t)
		if domain != "" {
			byDomain[domain] = t
		} else if place != nil {
			byPlace[place.PlaceID] = t
		}
	}

	known, err := s.Dir.Match(ctx, s.matchQuery(job), limit)
	if err != nil {
		return err
	}
	for _, d := range known {
		add(SourceGraph, d, d, "", nil)
	}
	log.Info("graph matches", "companies", len(known))
	if err := s.save(ctx, job); err != nil {
		return err
	}

	outside := 0
	for _, src := range s.Sources {
		for _, q := range src.Queries(job.Profile) {
			if full() {
				break
			}
			found, err := src.Search(ctx, Query{Text: q, Area: area, Want: limit - len(job.Targets)})
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				log.Warn("discovery search failed", "source", src.Name(), "query", q, "error", err)
				job.Warnings = appendUnique(job.Warnings, src.Name()+" search failed: "+err.Error())
				continue
			}
			metrics.ProspectDiscovered.WithLabelValues(src.Name()).Add(float64(len(found)))
			for _, c := range found {
				// A location bias only prefers the area; results outside
				// it are dropped here.
				if area != nil && c.Place != nil && c.Place.Lat != 0 &&
					distanceKm(area.Lat, area.Lng, c.Place.Lat, c.Place.Lng) > area.RadiusKm {
					outside++
					continue
				}
				domain := s.targetDomain(c.Website, job.Domain)
				if domain == "" && c.Place == nil {
					continue
				}
				seed := ""
				if domain != "" {
					seed = siteRoot(c.Website)
				}
				add(src.Name(), domain, seed, c.Name, c.Place)
			}
			if err := s.save(ctx, job); err != nil {
				return err
			}
		}
	}
	if excluded > 0 {
		job.Warnings = appendUnique(job.Warnings, fmt.Sprintf("%d results were on your exclude list", excluded))
	}
	if outside > 0 {
		log.Info("results outside the area dropped", "count", outside)
	}
	return nil
}

// targetDomain is the registrable domain of a candidate's website, or empty
// when it has none or it is a directory, social network or the customer.
func (s *Service) targetDomain(website, customer string) string {
	if website == "" {
		return ""
	}
	d, err := NormalizeDomain(website)
	if err != nil || d == customer || s.skip[d] {
		return ""
	}
	return d
}

func appendUnique(list []string, v string) []string {
	for _, x := range list {
		if x == v {
			return list
		}
	}
	return append(list, v)
}

// fresh reports whether stored data is recent enough to serve as is.
func (s *Service) fresh(c *Company) bool {
	return c != nil && c.Pages > 0 && !c.LastSeen.IsZero() && s.now().Sub(c.LastSeen) < s.Cfg.MaxAge
}

// siteRoot reduces a domain or URL to the root of its site, keeping an
// explicit scheme and host; a bare domain is returned as is.
func siteRoot(raw string) string {
	raw = strings.TrimSpace(raw)
	if !strings.Contains(raw, "://") {
		return raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw
	}
	return u.Scheme + "://" + u.Host + "/"
}

// startCrawl returns TargetCached when the graph has fresh data for domain,
// TargetBlocked when it may not be crawled, and otherwise queues a crawl
// from seed and returns TargetCrawling.
func (s *Service) startCrawl(ctx context.Context, domain, seed string) (string, error) {
	if s.Blocked != nil && s.Blocked(ctx, domain) {
		metrics.ProspectCache.WithLabelValues("company", "blocked").Inc()
		return TargetBlocked, nil
	}
	cs, err := s.Dir.Companies(ctx, []string{domain})
	if err != nil {
		return "", err
	}
	c := cs[domain]
	if s.fresh(c) {
		metrics.ProspectCache.WithLabelValues("company", "hit").Inc()
		return TargetCached, nil
	}
	metrics.ProspectCache.WithLabelValues("company", "miss").Inc()
	if seed == "" {
		seed = domain
	}
	if c == nil {
		_, err = s.Crawler.Seed(ctx, seed)
	} else {
		_, err = s.Crawler.Recrawl(ctx, seed)
	}
	if err != nil {
		// The frontier refuses seeds it may not crawl; a Redis failure
		// surfaces on the next call.
		s.Log.Info("target not crawled", "domain", domain, "error", err)
		return TargetBlocked, nil
	}
	return TargetCrawling, nil
}

// hosts are the hostnames a crawl of domain from seed queues URLs under.
func hosts(domain, seed string) []string {
	hs := []string{domain, "www." + domain}
	if u, err := url.Parse(siteRoot(seed)); err == nil && u.Host != "" && !strings.EqualFold(u.Host, domain) && !strings.EqualFold(u.Host, "www."+domain) {
		hs = append(hs, u.Host)
	}
	return hs
}

// waitTargets polls until every target's crawl has settled or
// prospect.crawl_timeout passes, saving progress as targets finish.
func (s *Service) waitTargets(ctx context.Context, job *Job, targets []*Target) error {
	if len(targets) == 0 {
		return nil
	}
	started := s.now()
	deadline := started.Add(s.Cfg.CrawlTimeout)
	t := time.NewTicker(s.poll)
	defer t.Stop()
	for {
		left := 0
		changed := false
		for _, tg := range targets {
			if tg.Status != TargetCrawling {
				continue
			}
			done, err := s.settled(ctx, tg.Domain, tg.seed, started)
			if err != nil {
				return err
			}
			if !done {
				left++
				continue
			}
			tg.Status = TargetFailed
			if cs, err := s.Dir.Companies(ctx, []string{tg.Domain}); err == nil && cs[tg.Domain] != nil && cs[tg.Domain].Pages > 0 {
				tg.Status = TargetCrawled
			}
			metrics.ProspectTargets.WithLabelValues(tg.Status).Inc()
			changed = true
		}
		if left == 0 {
			return nil
		}
		if !s.now().Before(deadline) {
			for _, tg := range targets {
				if tg.Status == TargetCrawling {
					tg.Status = TargetPartial
					metrics.ProspectTargets.WithLabelValues(tg.Status).Inc()
				}
			}
			job.Warnings = appendUnique(job.Warnings, fmt.Sprintf("%d crawls were still running after %s; their data keeps arriving in the graph", left, s.Cfg.CrawlTimeout))
			return nil
		}
		if changed {
			if err := s.save(ctx, job); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

// settled reports whether a domain's crawl has finished: nothing queued or
// in flight for its hosts and no activity for prospect.settle_time.
func (s *Service) settled(ctx context.Context, domain, seed string, started time.Time) (bool, error) {
	if s.now().Sub(started) < s.Cfg.SettleTime {
		return false, nil
	}
	pending, err := s.Crawler.Pending(ctx, hosts(domain, seed)...)
	if err != nil || pending {
		return false, err
	}
	last, err := s.Crawler.LastActivity(ctx, domain)
	if err != nil {
		return false, err
	}
	return s.now().Sub(last) >= s.Cfg.SettleTime, nil
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && (s[n]&0xC0) == 0x80 {
		n--
	}
	return s[:n]
}
