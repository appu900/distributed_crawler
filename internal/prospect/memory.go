package prospect

import (
	"context"
	"strings"

	"github.com/appu/leadgraph/internal/graph"
	"github.com/appu/leadgraph/pkg/model"
)

// MemoryDirectory reads companies from an in-memory graph, for tests.
type MemoryDirectory struct{ G *graph.Memory }

func prop(n *graph.MemNode, field string) any {
	if n == nil {
		return nil
	}
	if v := n.Value(field); v != nil {
		return v
	}
	return n.Props[field]
}

// targets lists the nodes a relationship of type typ leads to from a node.
func (d *MemoryDirectory) targets(typ, fromLabel, fromKey, toLabel string) []*graph.MemNode {
	var out []*graph.MemNode
	for _, e := range d.G.Edges(typ) {
		if e.FromLabel == fromLabel && e.FromKey == fromKey && e.ToLabel == toLabel {
			if n := d.G.Node(toLabel, e.ToKey); n != nil {
				out = append(out, n)
			}
		}
	}
	return out
}

func (d *MemoryDirectory) pages(companyID string) []*graph.MemNode {
	var out []*graph.MemNode
	for _, dom := range d.targets(model.RelHasDomain, model.LabelCompany, companyID, model.LabelDomain) {
		for _, pg := range d.targets(model.RelHasPage, model.LabelDomain, dom.Key, model.LabelPage) {
			if st := num(prop(pg, "status")); st >= 200 && st < 300 {
				out = append(out, pg)
			}
		}
	}
	return out
}

func (d *MemoryDirectory) company(n *graph.MemNode) *Company {
	c := &Company{
		ID: n.Key, Domain: str(prop(n, "domain")), Name: str(prop(n, "name")), Description: str(prop(n, "description")),
		Industry: str(prop(n, "industry")), SizeHint: str(prop(n, "size_hint")), Founded: prop(n, "founded"),
		Country: str(prop(n, "country")), LastSeen: n.LastSeen, Pages: len(d.pages(n.Key)),
	}
	for _, e := range d.targets(model.RelHasEmail, model.LabelCompany, n.Key, model.LabelEmail) {
		c.Emails = append(c.Emails, Email{Address: e.Key, Kind: str(prop(e, "kind"))})
	}
	for _, p := range d.targets(model.RelHasPhone, model.LabelCompany, n.Key, model.LabelPhone) {
		c.Phones = append(c.Phones, p.Key)
	}
	for _, s := range d.targets(model.RelHasSocial, model.LabelCompany, n.Key, model.LabelSocial) {
		c.Socials = append(c.Socials, Social{Network: str(prop(s, "network")), URL: s.Key})
	}
	for _, p := range d.targets(model.RelEmploys, model.LabelCompany, n.Key, model.LabelPerson) {
		person := Person{Name: str(prop(p, "full_name")), Title: str(prop(p, "title")), Seniority: str(prop(p, "seniority"))}
		for _, e := range d.targets(model.RelHasEmail, model.LabelPerson, p.Key, model.LabelEmail) {
			person.Emails = append(person.Emails, e.Key)
		}
		for _, ph := range d.targets(model.RelHasPhone, model.LabelPerson, p.Key, model.LabelPhone) {
			person.Phones = append(person.Phones, ph.Key)
		}
		c.People = append(c.People, person)
	}
	for _, l := range d.targets(model.RelLocatedAt, model.LabelCompany, n.Key, model.LabelLocation) {
		c.Locations = append(c.Locations, Location{Street: str(prop(l, "street")), City: str(prop(l, "city")),
			Region: str(prop(l, "region")), Postal: str(prop(l, "postal")), Country: str(prop(l, "country"))})
	}
	for _, t := range d.targets(model.RelUses, model.LabelCompany, n.Key, model.LabelTechnology) {
		c.Technologies = append(c.Technologies, t.Key)
	}
	return c
}

func (d *MemoryDirectory) Companies(_ context.Context, domains []string) (map[string]*Company, error) {
	out := map[string]*Company{}
	for _, dom := range domains {
		if n := d.G.Node(model.LabelCompany, model.CompanyID(dom)); n != nil {
			out[dom] = d.company(n)
		}
	}
	return out, nil
}

func (d *MemoryDirectory) Match(_ context.Context, q MatchQuery, limit int) ([]string, error) {
	var cands []candidate
	for _, n := range d.G.Nodes(model.LabelCompany) {
		c := d.company(n)
		cands = append(cands, candidate{
			domain: c.Domain, text: strings.ToLower(c.Name + " " + c.Description + " " + c.Industry),
			country: c.Country, places: c.Locations, lastSeen: c.LastSeen,
		})
	}
	return rank(cands, q, limit), nil
}

func (d *MemoryDirectory) Pages(_ context.Context, domain string, limit int) ([]PageRef, error) {
	var refs []PageRef
	for _, pg := range d.pages(model.CompanyID(domain)) {
		if str(prop(pg, "raw_key")) == "" || prop(pg, "redacted") == true {
			continue
		}
		refs = append(refs, PageRef{URL: pg.Key, Type: str(prop(pg, "type")), Title: str(prop(pg, "title")),
			RawKey: str(prop(pg, "raw_key")), RawOffset: num(prop(pg, "raw_offset")), RawLength: num(prop(pg, "raw_length"))})
	}
	sortPages(refs)
	if len(refs) > limit {
		refs = refs[:limit]
	}
	return refs, nil
}
