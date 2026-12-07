package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/appu/leadgraph/internal/prospect"
)

// area is one locality to search, optionally pinned on the map.
type area struct {
	Name string
	Pin  *prospect.Area
}

// parseAreas reads localities, one per line: "Patia" or
// "Patia|20.3540|85.8197|3" (name|lat|lng|radius_km). Blank lines and lines
// starting with # are skipped.
func parseAreas(r io.Reader) ([]area, error) {
	var out []area
	sc := bufio.NewScanner(r)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Split(line, "|")
		a := area{Name: strings.TrimSpace(parts[0])}
		switch len(parts) {
		case 1:
		case 4:
			var v [3]float64
			for i, p := range parts[1:] {
				f, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
				if err != nil {
					return nil, fmt.Errorf("line %d: %q is not a number", n, p)
				}
				v[i] = f
			}
			a.Pin = &prospect.Area{Lat: v[0], Lng: v[1], RadiusKm: v[2]}
		default:
			return nil, fmt.Errorf("line %d: want name or name|lat|lng|radius_km", n)
		}
		if a.Name == "" {
			return nil, fmt.Errorf("line %d: empty area name", n)
		}
		out = append(out, a)
	}
	return out, sc.Err()
}

// apiClient talks to a running `leadgraph serve`.
type apiClient struct {
	base string
	key  string
	http *http.Client
}

func (c *apiClient) do(ctx context.Context, method, path string, body, out any) error {
	var rd io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.key != "" {
		req.Header.Set("Authorization", "Bearer "+c.key)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(data, out)
}

// wait polls a job until it waits for confirmation or finishes.
func (c *apiClient) wait(ctx context.Context, id string, every time.Duration) (*prospect.Job, error) {
	for {
		var job prospect.Job
		if err := c.do(ctx, http.MethodGet, "/v1/prospects/"+id, nil, &job); err != nil {
			return nil, err
		}
		if job.Finished() || job.Status == prospect.JobAwaitingConfirm {
			return &job, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("job %s still %s: %w", id, job.Status, ctx.Err())
		case <-time.After(every):
		}
	}
}

// leadKey identifies a lead across jobs: its listing, else its website.
func leadKey(t *prospect.Target) string {
	if t.Place != nil && t.Place.PlaceID != "" {
		return "place:" + t.Place.PlaceID
	}
	return "domain:" + t.Domain
}

func readLines(file string) ([]string, error) {
	if file == "" {
		return nil, nil
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, l := range strings.Split(string(data), "\n") {
		if l = strings.TrimSpace(l); l != "" && !strings.HasPrefix(l, "#") {
			out = append(out, l)
		}
	}
	return out, nil
}

func (a *app) prospectAreasCmd() *cobra.Command {
	var (
		apiURL, apiKey, domain, city, target, areasFile, excludeFile, out string
		areaArgs, terms, keywords, require                                []string
		maxLeads                                                          int
		includeGoogle                                                     bool
		timeout, poll                                                     time.Duration
	)
	cmd := &cobra.Command{
		Use:   "prospect-areas",
		Short: "Search a city locality by locality and write one operator list",
		Long: `Run one prospecting job per locality against a running ` + "`leadgraph serve`" + `,
with Google Places queries built from search terms × locality, then merge every
job's qualified leads, group them by operator (shared phone number or website),
and write one file, largest operators first.

Each places query is billed. With the default 4 terms, set
prospect.places.max_queries to at least 4 on the server, or the last terms are
dropped.`,
		Example: `  leadgraph prospect-areas --city Bhubaneswar --areas-file areas.bbsr.example.txt --out bbsr-operators.xlsx`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			if city == "" {
				return errors.New("--city is required")
			}
			var areas []area
			for _, n := range areaArgs {
				areas = append(areas, area{Name: strings.TrimSpace(n)})
			}
			if areasFile != "" {
				f, err := os.Open(areasFile)
				if err != nil {
					return err
				}
				more, err := parseAreas(f)
				f.Close()
				if err != nil {
					return fmt.Errorf("%s: %w", areasFile, err)
				}
				areas = append(areas, more...)
			}
			if len(areas) == 0 {
				return errors.New("give localities with --area or --areas-file")
			}
			exclude, err := readLines(excludeFile)
			if err != nil {
				return err
			}
			format := strings.TrimPrefix(strings.ToLower(filepath.Ext(out)), ".")
			if format != prospect.FormatCSV && format != prospect.FormatXLSX {
				return errors.New("--out must end in .csv or .xlsx")
			}
			if n := a.cfg.Prospect.Places.MaxQueries; n < len(terms) {
				fmt.Fprintf(os.Stderr, "warning: prospect.places.max_queries is %d here but there are %d terms; "+
					"the server must allow at least %d or the last terms are not searched\n", n, len(terms), len(terms))
			}
			if includeGoogle {
				fmt.Fprintln(os.Stderr, "warning: --include-google puts Google Places fields in the file; "+
					"Google's terms restrict storing and exporting them")
			}
			if apiKey == "" {
				apiKey = a.cfg.Prospect.APIKey
			}
			if apiURL == "" {
				addr := a.cfg.Prospect.ListenAddr
				if strings.HasPrefix(addr, ":") {
					addr = "localhost" + addr
				}
				apiURL = "http://" + addr
			}
			c := &apiClient{base: strings.TrimRight(apiURL, "/"), key: apiKey, http: &http.Client{Timeout: 60 * time.Second}}

			leads := map[string]*prospect.Target{}
			var order []string
			for _, ar := range areas {
				loc := ar.Name + ", " + city
				jobCtx, cancel := context.WithTimeout(ctx, timeout)
				job, err := a.runArea(jobCtx, c, prospect.Request{
					Domain: domain, Target: target, Location: loc, Area: ar.Pin,
					MaxLeads: maxLeads, Require: require, Exclude: exclude,
				}, prospect.Edits{
					TargetKeywords: keywords,
					PlacesQueries:  queriesFor(terms, loc),
					MaxLeads:       maxLeads,
				}, poll)
				cancel()
				if err != nil {
					fmt.Fprintf(os.Stderr, "%s: %v\n", loc, err)
					if ctx.Err() != nil {
						return ctx.Err()
					}
					continue
				}
				qualified, added := 0, 0
				for _, t := range job.Targets {
					if !t.Qualified {
						continue
					}
					qualified++
					k := leadKey(t)
					if prev, ok := leads[k]; ok {
						if t.Score > prev.Score {
							leads[k] = t
						}
						continue
					}
					leads[k] = t
					order = append(order, k)
					added++
				}
				fmt.Fprintf(os.Stderr, "%s: job %s %s, %d leads, %d qualified, %d new\n",
					loc, job.ID, job.Status, len(job.Targets), qualified, added)
			}
			all := make([]*prospect.Target, 0, len(order))
			for _, k := range order {
				all = append(all, leads[k])
			}
			ops := prospect.Operators(all, includeGoogle)
			header, rows := prospect.OperatorTable(ops, includeGoogle)
			data, err := prospect.WriteTable(format, "Operators", header, rows)
			if err != nil {
				return err
			}
			if err := os.WriteFile(out, data, 0o644); err != nil {
				return err
			}
			multi := 0
			for _, op := range ops {
				if op.Properties >= 2 {
					multi++
				}
			}
			fmt.Printf("%d leads → %d operators (%d with 2+ properties) written to %s\n", len(all), len(ops), multi, out)
			if !includeGoogle && len(all) > 0 && len(ops) == 0 {
				fmt.Println("every lead was known only from Google listings; see the leads in the web app or pass --include-google")
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&apiURL, "api", "", "base URL of `leadgraph serve` (default http://localhost<prospect.listen_addr>)")
	f.StringVar(&apiKey, "key", "", "API key (default prospect.api_key)")
	f.StringVar(&domain, "domain", "pgmaster.in", "your own website, used to profile what you sell")
	f.StringVar(&city, "city", "", "city the localities are in (required)")
	f.StringVar(&target, "target", "PG, hostel and co-living operators", "who you sell to")
	f.StringSliceVar(&areaArgs, "area", nil, "a locality (repeatable)")
	f.StringVar(&areasFile, "areas-file", "", "file of localities: name, or name|lat|lng|radius_km, one per line")
	f.StringSliceVar(&terms, "terms", []string{"PG", "boys hostel", "girls hostel", "co-living"}, "search terms, each searched in every locality")
	f.StringSliceVar(&keywords, "keywords", []string{"pg", "paying guest", "hostel", "co-living", "coliving"}, "words that mark a lead as a fit")
	f.StringSliceVar(&require, "require", []string{prospect.RequirePhone}, "fields a lead must have: phone, email, website")
	f.IntVar(&maxLeads, "max-leads", 200, "leads per locality")
	f.StringVar(&excludeFile, "exclude-file", "", "file of phone numbers or domains to leave out (existing customers), one per line")
	f.BoolVar(&includeGoogle, "include-google", false, "include Google Places fields (check Google's terms first)")
	f.StringVar(&out, "out", "operators.csv", "output file, .csv or .xlsx")
	f.DurationVar(&timeout, "timeout", 45*time.Minute, "longest one locality's job may take")
	f.DurationVar(&poll, "poll", 3*time.Second, "how often to check a job")
	return cmd
}

// queriesFor builds one places query per term for a locality.
func queriesFor(terms []string, loc string) []string {
	out := make([]string, 0, len(terms))
	for _, t := range terms {
		if t = strings.TrimSpace(t); t != "" {
			out = append(out, t+" in "+loc)
		}
	}
	return out
}

// runArea submits one job, confirms it with the locality's queries, and
// waits for it to finish.
func (a *app) runArea(ctx context.Context, c *apiClient, req prospect.Request, e prospect.Edits, poll time.Duration) (*prospect.Job, error) {
	var job prospect.Job
	if err := c.do(ctx, http.MethodPost, "/v1/prospects", req, &job); err != nil {
		return nil, err
	}
	got, err := c.wait(ctx, job.ID, poll)
	if err != nil {
		return nil, err
	}
	if got.Status == prospect.JobFailed {
		return nil, fmt.Errorf("job %s failed: %s", got.ID, got.Error)
	}
	if got.Status == prospect.JobAwaitingConfirm {
		if err := c.do(ctx, http.MethodPost, "/v1/prospects/"+job.ID+"/confirm", e, nil); err != nil {
			return nil, err
		}
		if got, err = c.wait(ctx, job.ID, poll); err != nil {
			return nil, err
		}
		if got.Status == prospect.JobFailed {
			return nil, fmt.Errorf("job %s failed: %s", got.ID, got.Error)
		}
	}
	return got, nil
}
