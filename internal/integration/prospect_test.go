//go:build integration

package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/appu/leadgraph/internal/extract"
	"github.com/appu/leadgraph/internal/pipeline/pipelinetest"
	"github.com/appu/leadgraph/internal/prospect"
	"github.com/appu/leadgraph/internal/store"
	"github.com/appu/leadgraph/internal/testsite"
)

// The prospecting queries run against a crawled graph in real Neo4j.
func TestProspectDirectoryCypher(t *testing.T) {
	w := newWorld(t, nil)
	pipelinetest.Crawl(t, w.p, pipelinetest.Seeds...)
	ctx := context.Background()
	dir := &prospect.Neo4jDirectory{Q: w.neo}

	cs, err := dir.Companies(ctx, []string{testsite.Acme, testsite.Globex, "unknown.test"})
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) != 2 {
		t.Fatalf("companies = %v, want acme and globex only", cs)
	}
	acme := cs[testsite.Acme]
	if acme.Name == "" || acme.Pages == 0 || acme.LastSeen.IsZero() || len(acme.People) == 0 || len(acme.Emails) == 0 {
		t.Errorf("acme = %+v", acme)
	}
	for _, p := range acme.People {
		if p.Name == "" {
			t.Errorf("person without a name: %+v", p)
		}
	}

	got, err := dir.Match(ctx, prospect.MatchQuery{Keywords: []string{"logistics"}, Exclude: testsite.Acme}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != testsite.Globex {
		t.Errorf("match = %v, want globex", got)
	}
	if got, _ := dir.Match(ctx, prospect.MatchQuery{Keywords: []string{"logistics"}, Exclude: testsite.Globex}, 10); len(got) != 0 {
		t.Errorf("excluded domain returned: %v", got)
	}

	pages, err := dir.Pages(ctx, testsite.Acme, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) != 3 || pages[0].Type != "home" {
		t.Fatalf("pages = %+v, want three with the homepage first", pages)
	}
	rec, err := store.ReadRecord(ctx, w.blob, store.Ref{Key: pages[0].RawKey, Offset: pages[0].RawOffset, Length: pages[0].RawLength})
	if err != nil {
		t.Fatal(err)
	}
	if text := extract.VisibleText(rec.Body, pages[0].URL, 0); !strings.Contains(text, "Acme") {
		t.Errorf("homepage text = %q", text)
	}
}
