package main

import (
	"strings"
	"testing"
)

func TestParseAreas(t *testing.T) {
	in := "# Bhubaneswar\nPatia\n\nSaheed Nagar|20.2900|85.8500|2.5\n"
	got, err := parseAreas(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Name != "Patia" || got[0].Pin != nil {
		t.Fatalf("got %+v", got)
	}
	if p := got[1].Pin; p == nil || p.Lat != 20.29 || p.Lng != 85.85 || p.RadiusKm != 2.5 {
		t.Fatalf("pin = %+v", got[1].Pin)
	}
	if _, err := parseAreas(strings.NewReader("Patia|20.3\n")); err == nil {
		t.Error("want an error for a partial pin")
	}
}

func TestQueriesFor(t *testing.T) {
	got := queriesFor([]string{"PG", " girls hostel ", ""}, "Patia, Bhubaneswar")
	want := []string{"PG in Patia, Bhubaneswar", "girls hostel in Patia, Bhubaneswar"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("got %q, want %q", got, want)
	}
}
