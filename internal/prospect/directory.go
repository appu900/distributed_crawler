package prospect

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/appu/leadgraph/pkg/model"
)

// Company is what the graph knows about one company.
type Company struct {
	ID           string     `json:"id"`
	Domain       string     `json:"domain"`
	Name         string     `json:"name,omitempty"`
	Description  string     `json:"description,omitempty"`
	Industry     string     `json:"industry,omitempty"`
	SizeHint     string     `json:"size_hint,omitempty"`
	Founded      any        `json:"founded,omitempty"`
	Country      string     `json:"country,omitempty"`
	LastSeen     time.Time  `json:"last_seen"`
	Pages        int        `json:"pages"`
	Emails       []Email    `json:"emails,omitempty"`
	Phones       []string   `json:"phones,omitempty"`
	Socials      []Social   `json:"socials,omitempty"`
	People       []Person   `json:"people,omitempty"`
	Locations    []Location `json:"locations,omitempty"`
	Technologies []string   `json:"technologies,omitempty"`
}

type Email struct {
	Address string `json:"address"`
	Kind    string `json:"kind,omitempty"`
}

type Social struct {
	Network string `json:"network"`
	URL     string `json:"url"`
}

type Person struct {
	Name      string   `json:"name"`
	Title     string   `json:"title,omitempty"`
	Seniority string   `json:"seniority,omitempty"`
	Emails    []string `json:"emails,omitempty"`
	Phones    []string `json:"phones,omitempty"`
}

type Location struct {
	Street  string `json:"street,omitempty"`
	City    string `json:"city,omitempty"`
	Region  string `json:"region,omitempty"`
	Postal  string `json:"postal,omitempty"`
	Country string `json:"country,omitempty"`
}

// PageRef points at a stored page of a company.
type PageRef struct {
	URL       string
	Type      string
	Title     string
	RawKey    string
	RawOffset int64
	RawLength int64
}

// MatchQuery describes target companies to look for in the graph.
type MatchQuery struct {
	Keywords  []string
	Locations []TargetLocation
	// Exclude is a domain never returned (the customer itself).
	Exclude string
}

// Directory is the read side of the graph a job needs.
type Directory interface {
	// Companies returns the stored companies among the domains, keyed by
	// domain; unknown domains are absent.
	Companies(ctx context.Context, domains []string) (map[string]*Company, error)
	// Match returns domains of stored companies that fit the query, best
	// first.
	Match(ctx context.Context, q MatchQuery, limit int) ([]string, error)
	// Pages returns a company's successfully fetched pages, the ones that
	// best describe it first.
	Pages(ctx context.Context, domain string, limit int) ([]PageRef, error)
}

// pageRank orders page types by how well they describe what a company does.
var pageRank = map[string]int{
	string(model.PageHome): 0, string(model.PageAbout): 1, string(model.PageOther): 2,
	string(model.PageCareers): 3, string(model.PageTeam): 4, string(model.PageContact): 5,
}

func sortPages(refs []PageRef) {
	rank := func(t string) int {
		if r, ok := pageRank[t]; ok {
			return r
		}
		return 2
	}
	sort.SliceStable(refs, func(i, j int) bool {
		if ri, rj := rank(refs[i].Type), rank(refs[j].Type); ri != rj {
			return ri < rj
		}
		return len(refs[i].URL) < len(refs[j].URL)
	})
}

// candidate is a stored company considered by Match.
type candidate struct {
	domain   string
	text     string // lower-cased name, description and industry
	country  string
	places   []Location
	lastSeen time.Time
}

// score ranks a candidate against the query; ok is false when it does not
// fit at all. Keyword hits count most. When the query names areas, a
// candidate must be in one of them by a stored address or by naming it in
// its description; a candidate of unknown country passes a country-only area.
func score(c candidate, q MatchQuery) (int, bool) {
	hits := 0
	for _, k := range q.Keywords {
		if k != "" && strings.Contains(c.text, k) {
			hits++
		}
	}
	if hits == 0 {
		return 0, false
	}
	if len(q.Locations) == 0 {
		return hits * 10, true
	}
	best := -1
	for _, want := range q.Locations {
		if len(want.CityNames) == 0 && want.Region == "" {
			if want.CountryCode == "" || c.country == "" || strings.EqualFold(c.country, want.CountryCode) {
				best = max(best, 1)
			}
			continue
		}
		names := append([]string{}, want.CityNames...)
		if want.Region != "" {
			names = append(names, strings.ToLower(want.Region))
		}
		for _, l := range c.places {
			if want.CountryCode != "" && l.Country != "" && !strings.EqualFold(l.Country, want.CountryCode) {
				continue
			}
			area := strings.ToLower(l.City + " " + l.Region + " " + l.Street)
			for _, n := range names {
				if n != "" && strings.Contains(area, n) {
					best = max(best, 5)
				}
			}
		}
		for _, n := range names {
			if n != "" && strings.Contains(c.text, n) {
				best = max(best, 3)
			}
		}
	}
	if best < 0 {
		return 0, false
	}
	return hits*10 + best, true
}

// rank scores candidates and returns the best domains.
func rank(cands []candidate, q MatchQuery, limit int) []string {
	type scored struct {
		c candidate
		s int
	}
	var out []scored
	for _, c := range cands {
		if c.domain == "" || c.domain == q.Exclude {
			continue
		}
		if s, ok := score(c, q); ok {
			out = append(out, scored{c, s})
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].s != out[j].s {
			return out[i].s > out[j].s
		}
		if !out[i].c.lastSeen.Equal(out[j].c.lastSeen) {
			return out[i].c.lastSeen.After(out[j].c.lastSeen)
		}
		return out[i].c.domain < out[j].c.domain
	})
	var domains []string
	for _, s := range out {
		if len(domains) >= limit {
			break
		}
		domains = append(domains, s.c.domain)
	}
	return domains
}
