package prospect

import (
	"bytes"
	"encoding/csv"
	"testing"
)

func listing(id, name, phone string, reviews int) *Target {
	return &Target{
		Name: name, Status: TargetNoWebsite, Listings: 1, Qualified: true,
		Place: &PlaceInfo{PlaceID: id, Name: name, Phone: phone, Reviews: reviews, Address: name + " address"},
	}
}

func TestBrandKey(t *testing.T) {
	cases := map[string]string{
		"Urbanite Corporate PG":    "urbanite",
		"Urbanite Castle":          "urbanite",
		"Ezyliv PG (Boys & Girls)": "ezyliv",
		"Sri Sai PG":               "",
		"Royal Stay":               "",
		"Boys Hostel Patia":        "",
		"Yostel":                   "yostel",
		"SVR PG":                   "",
	}
	for name, want := range cases {
		if got := brandKey(name); got != want {
			t.Errorf("brandKey(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestBranchesCountsSharedPhoneAndBrand(t *testing.T) {
	a := listing("a", "Sai Krupa PG", "+91 90400 40027", 10)
	b := listing("b", "Celesty Girls PG", "090400 40027", 5) // same number, national format
	c := listing("c", "Urbanite Corporate PG", "+91 78739 40400", 93)
	d := listing("d", "Urbanite Castle", "+91 73269 24535", 68)
	e := listing("e", "Lucky Hostel", "+91 98610 64234", 91)
	job := &Job{Targets: []*Target{a, b, c, d, e}}
	idx := newBranchIndex(job.Targets)
	for _, tc := range []struct {
		t    *Target
		want int
	}{{a, 2}, {b, 2}, {c, 2}, {d, 2}, {e, 1}} {
		if got := branches(tc.t, idx); got != tc.want {
			t.Errorf("branches(%s) = %d, want %d", tc.t.Name, got, tc.want)
		}
	}
	scoreTargets(job)
	for _, x := range []*Target{a, b} {
		found := false
		for _, w := range x.Why {
			if w == "2 branches" {
				found = true
			}
		}
		if !found {
			t.Errorf("%s: why = %v, want 2 branches", x.Name, x.Why)
		}
	}
}

func TestOperatorsGroupByPhoneAndWebsite(t *testing.T) {
	a := listing("a", "Sai Krupa PG", "+91 90400 40027", 10)
	b := listing("b", "Celesty Girls PG", "090400 40027", 50)
	c := listing("c", "Lucky Hostel", "+91 98610 64234", 91)
	site := &Target{Domain: "ezyliv.in", Name: "Ezyliv", Qualified: true, Score: 70,
		Company: &Company{Name: "Ezyliv PGs", Phones: []string{"9040040027"}}}
	ops := Operators([]*Target{a, b, c, site}, true)
	if len(ops) != 2 {
		t.Fatalf("got %d operators, want 2: %+v", len(ops), ops)
	}
	big := ops[0]
	if big.Properties != 3 || big.Reviews != 60 {
		t.Errorf("largest operator: %d properties, %d reviews; want 3, 60", big.Properties, big.Reviews)
	}
	if big.Name != "Ezyliv PGs" {
		t.Errorf("name = %q, want the website's name", big.Name)
	}
	if len(big.Websites) != 1 || big.Websites[0] != "https://ezyliv.in" {
		t.Errorf("websites = %v", big.Websites)
	}
}

func TestOperatorsWithoutGoogleData(t *testing.T) {
	a := listing("a", "Sai Krupa PG", "+91 90400 40027", 10)
	site := &Target{Domain: "ezyliv.in", Qualified: true,
		Company: &Company{Name: "Ezyliv PGs", Phones: []string{"9040040027"}}}
	ops := Operators([]*Target{a, site}, false)
	if len(ops) != 1 || ops[0].Properties != 1 {
		t.Fatalf("listing-only targets must be left out without Google data: %+v", ops)
	}
	header, rows := OperatorTable(ops, false)
	for _, h := range header {
		if h == "Total reviews (Google)" || h == "Addresses (Google)" {
			t.Errorf("Google column %q in a download without Google data", h)
		}
	}
	data, err := WriteTable(FormatCSV, "Operators", header, rows)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := csv.NewReader(bytes.NewReader(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")))).ReadAll()
	if err != nil || len(recs) != 2 || recs[1][0] != "Ezyliv PGs" {
		t.Errorf("csv = %q, %v", recs, err)
	}
	if _, err := WriteTable(FormatXLSX, "Operators", header, rows); err != nil {
		t.Errorf("xlsx: %v", err)
	}
}
