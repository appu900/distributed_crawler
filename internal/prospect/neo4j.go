package prospect

import (
	"context"
	"fmt"
	"time"

	"github.com/appu/leadgraph/pkg/model"
)

// Querier runs a read query; graph.Neo4j implements it.
type Querier interface {
	Query(ctx context.Context, cypher string, params map[string]any) ([]map[string]any, error)
}

// Neo4jDirectory reads companies from Neo4j.
type Neo4jDirectory struct{ Q Querier }

const companiesCypher = `
UNWIND $ids AS id
MATCH (c:Company {id: id})
RETURN c{.id, .domain, .name, .description, .industry, .size_hint, .founded, .country, .last_seen} AS c,
  COUNT { (c)-[:HAS_DOMAIN]->(:Domain)-[:HAS_PAGE]->(pg:Page) WHERE pg.status >= 200 AND pg.status < 300 } AS pages,
  [(c)-[:HAS_EMAIL]->(e:Email) | e{.address, .kind}] AS emails,
  [(c)-[:HAS_PHONE]->(p:Phone) | p.e164] AS phones,
  [(c)-[:HAS_SOCIAL]->(s:SocialProfile) | s{.network, .url}] AS socials,
  [(c)-[:EMPLOYS]->(p:Person) | p{.full_name, .title, .seniority,
      emails: [(p)-[:HAS_EMAIL]->(e:Email) | e.address],
      phones: [(p)-[:HAS_PHONE]->(ph:Phone) | ph.e164]}] AS people,
  [(c)-[:LOCATED_AT]->(l:Location) | l{.street, .city, .region, .postal, .country}] AS locations,
  [(c)-[:USES]->(t:Technology) | t.name] AS tech`

func (d *Neo4jDirectory) Companies(ctx context.Context, domains []string) (map[string]*Company, error) {
	out := map[string]*Company{}
	if len(domains) == 0 {
		return out, nil
	}
	ids := make([]string, len(domains))
	for i, dom := range domains {
		ids[i] = model.CompanyID(dom)
	}
	rows, err := d.Q.Query(ctx, companiesCypher, map[string]any{"ids": ids})
	if err != nil {
		return nil, fmt.Errorf("prospect: reading companies: %w", err)
	}
	for _, r := range rows {
		cm, _ := r["c"].(map[string]any)
		c := &Company{
			ID: str(cm["id"]), Domain: str(cm["domain"]), Name: str(cm["name"]), Description: str(cm["description"]),
			Industry: str(cm["industry"]), SizeHint: str(cm["size_hint"]), Founded: cm["founded"], Country: str(cm["country"]),
			LastSeen: tm(cm["last_seen"]), Pages: int(num(r["pages"])), Phones: strs(r["phones"]), Technologies: strs(r["tech"]),
		}
		for _, e := range maps(r["emails"]) {
			c.Emails = append(c.Emails, Email{Address: str(e["address"]), Kind: str(e["kind"])})
		}
		for _, s := range maps(r["socials"]) {
			c.Socials = append(c.Socials, Social{Network: str(s["network"]), URL: str(s["url"])})
		}
		for _, p := range maps(r["people"]) {
			c.People = append(c.People, Person{Name: str(p["full_name"]), Title: str(p["title"]), Seniority: str(p["seniority"]),
				Emails: strs(p["emails"]), Phones: strs(p["phones"])})
		}
		for _, l := range maps(r["locations"]) {
			c.Locations = append(c.Locations, Location{Street: str(l["street"]), City: str(l["city"]), Region: str(l["region"]),
				Postal: str(l["postal"]), Country: str(l["country"])})
		}
		out[c.Domain] = c
	}
	return out, nil
}

// matchCypher pre-filters by keyword in the database; rank does the scoring.
const matchCypher = `
MATCH (c:Company)
WHERE c.domain IS NOT NULL AND c.domain <> $exclude
WITH c, toLower(coalesce(c.name, '') + ' ' + coalesce(c.description, '') + ' ' + coalesce(c.industry, '')) AS text
WHERE any(k IN $keywords WHERE text CONTAINS k)
RETURN c.domain AS domain, text, c.country AS country, c.last_seen AS last_seen,
  [(c)-[:LOCATED_AT]->(l:Location) | l{.street, .city, .region, .country}] AS locations
ORDER BY c.last_seen DESC
LIMIT $scan`

// matchScan bounds how many keyword matches are scored per query.
const matchScan = 2000

func (d *Neo4jDirectory) Match(ctx context.Context, q MatchQuery, limit int) ([]string, error) {
	if len(q.Keywords) == 0 {
		return nil, nil
	}
	rows, err := d.Q.Query(ctx, matchCypher, map[string]any{"keywords": q.Keywords, "exclude": q.Exclude, "scan": matchScan})
	if err != nil {
		return nil, fmt.Errorf("prospect: matching companies: %w", err)
	}
	cands := make([]candidate, 0, len(rows))
	for _, r := range rows {
		c := candidate{domain: str(r["domain"]), text: str(r["text"]), country: str(r["country"]), lastSeen: tm(r["last_seen"])}
		for _, l := range maps(r["locations"]) {
			c.places = append(c.places, Location{Street: str(l["street"]), City: str(l["city"]), Region: str(l["region"]), Country: str(l["country"])})
		}
		cands = append(cands, c)
	}
	return rank(cands, q, limit), nil
}

const pagesCypher = `
MATCH (:Company {id: $id})-[:HAS_DOMAIN]->(:Domain)-[:HAS_PAGE]->(pg:Page)
WHERE pg.status >= 200 AND pg.status < 300 AND pg.raw_key IS NOT NULL AND pg.raw_key <> ''
  AND coalesce(pg.redacted, false) = false
RETURN pg.url AS url, pg.type AS type, pg.title AS title, pg.raw_key AS raw_key,
  pg.raw_offset AS raw_offset, pg.raw_length AS raw_length`

func (d *Neo4jDirectory) Pages(ctx context.Context, domain string, limit int) ([]PageRef, error) {
	rows, err := d.Q.Query(ctx, pagesCypher, map[string]any{"id": model.CompanyID(domain)})
	if err != nil {
		return nil, fmt.Errorf("prospect: reading pages: %w", err)
	}
	refs := make([]PageRef, 0, len(rows))
	for _, r := range rows {
		refs = append(refs, PageRef{URL: str(r["url"]), Type: str(r["type"]), Title: str(r["title"]), RawKey: str(r["raw_key"]),
			RawOffset: num(r["raw_offset"]), RawLength: num(r["raw_length"])})
	}
	sortPages(refs)
	if len(refs) > limit {
		refs = refs[:limit]
	}
	return refs, nil
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func num(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	}
	return 0
}

func tm(v any) time.Time {
	t, _ := v.(time.Time)
	return t
}

func strs(v any) []string {
	list, _ := v.([]any)
	out := make([]string, 0, len(list))
	for _, x := range list {
		if s, ok := x.(string); ok && s != "" {
			out = append(out, s)
		}
	}
	return out
}

func maps(v any) []map[string]any {
	list, _ := v.([]any)
	out := make([]map[string]any, 0, len(list))
	for _, x := range list {
		if m, ok := x.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}
