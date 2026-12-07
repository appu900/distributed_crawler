package prospect

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"sort"
	"strings"
	"unicode"

	"github.com/xuri/excelize/v2"
)

// genericWords are first words of business names that say nothing about who
// runs the business, so they never identify a brand on their own.
var genericWords = map[string]bool{
	"boys": true, "girls": true, "gents": true, "ladies": true, "womens": true, "mens": true,
	"hostel": true, "hostels": true, "paying": true, "guest": true, "guests": true, "house": true,
	"home": true, "homes": true, "stay": true, "stays": true, "living": true, "coliving": true,
	"rooms": true, "residency": true, "residence": true, "villa": true, "nest": true,
	"shree": true, "shri": true, "sree": true, "sri": true, "maa": true, "jai": true,
	"royal": true, "green": true, "grand": true, "happy": true, "sweet": true, "golden": true,
	"urban": true, "comfort": true, "luxury": true, "premium": true, "smart": true, "corporate": true,
	"student": true, "students": true, "working": true, "executive": true, "family": true,
	"best": true, "classic": true, "elite": true, "prime": true, "super": true, "modern": true,
	"krishna": true, "ganesh": true, "laxmi": true, "lakshmi": true, "durga": true, "shiva": true,
	"balaji": true, "vinayak": true, "siddhi": true, "sidhi": true, "radha": true,
}

// brandKey is the first word of a business name when it is distinctive
// enough to name a brand on its own: five or more letters and not a generic
// word. "Urbanite Corporate PG" and "Urbanite Castle" share "urbanite";
// "Sri Sai PG" and "Royal Stay" have none.
func brandKey(name string) string {
	words := strings.FieldsFunc(strings.ToLower(name), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	if len(words) == 0 {
		return ""
	}
	w := words[0]
	if len([]rune(w)) < 5 || genericWords[w] {
		return ""
	}
	return w
}

// phoneKeys are the keys of a target's phone numbers: from its website, and
// from its places listing when withListing is set.
func (t *Target) phoneKeys(withListing bool) []string {
	site, listing := t.phones()
	var out []string
	for _, p := range site {
		if k := phoneKey(p); k != "" {
			out = appendUnique(out, k)
		}
	}
	if withListing {
		for _, p := range listing {
			if k := phoneKey(p); k != "" {
				out = appendUnique(out, k)
			}
		}
	}
	return out
}

// Operator is one business behind one or more leads: the targets that share
// a phone number or a website. For PGs and hostels this is the owner who
// runs several properties, which is who a sales call should reach.
type Operator struct {
	Name       string
	Brand      string
	Properties int
	Phones     []string
	Websites   []string
	Emails     []string
	// Reviews and Addresses come from places listings: filled only when
	// Google data may be used.
	Reviews   int
	Addresses []string
	BestScore int
	Listings  []string
	Targets   []*Target
}

// Operators groups targets into operators. Targets that share a phone
// number (from their website, and from their places listing when
// withPlaces is set) or a website are one operator. Without Google data, a
// target known only from a places listing has nothing to show and is left
// out. Operators come back largest first: most properties, then most
// reviews, then best lead score.
func Operators(targets []*Target, withPlaces bool) []*Operator {
	var kept []*Target
	for _, t := range targets {
		if !withPlaces && t.Company == nil {
			continue
		}
		kept = append(kept, t)
	}
	parent := make([]int, len(kept))
	for i := range parent {
		parent[i] = i
	}
	var find func(int) int
	find = func(i int) int {
		for parent[i] != i {
			parent[i] = parent[parent[i]]
			i = parent[i]
		}
		return i
	}
	owner := map[string]int{}
	join := func(key string, i int) {
		if j, ok := owner[key]; ok {
			parent[find(i)] = find(j)
			return
		}
		owner[key] = i
	}
	for i, t := range kept {
		for _, k := range t.phoneKeys(withPlaces) {
			join("phone:"+k, i)
		}
		if t.Domain != "" {
			join("domain:"+t.Domain, i)
		}
	}
	groups := map[int]*Operator{}
	var order []int
	for i, t := range kept {
		root := find(i)
		op := groups[root]
		if op == nil {
			op = &Operator{}
			groups[root] = op
			order = append(order, root)
		}
		op.add(t, withPlaces)
	}
	out := make([]*Operator, 0, len(order))
	for _, r := range order {
		op := groups[r]
		op.finish(withPlaces)
		out = append(out, op)
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Properties != b.Properties {
			return a.Properties > b.Properties
		}
		if a.Reviews != b.Reviews {
			return a.Reviews > b.Reviews
		}
		return a.BestScore > b.BestScore
	})
	return out
}

func (op *Operator) add(t *Target, withPlaces bool) {
	op.Targets = append(op.Targets, t)
	op.Properties += max(t.Listings, 1)
	op.BestScore = max(op.BestScore, t.Score)
	site, listing := t.phones()
	for _, p := range site {
		op.Phones = appendUnique(op.Phones, p)
	}
	if withPlaces {
		for _, p := range listing {
			op.Phones = appendUnique(op.Phones, p)
		}
	}
	if t.Domain != "" {
		op.Websites = appendUnique(op.Websites, "https://"+t.Domain)
	}
	for _, e := range t.emails() {
		op.Emails = appendUnique(op.Emails, e)
	}
	if name := exportName(t, withPlaces); name != "" {
		op.Listings = appendUnique(op.Listings, name)
	}
	if withPlaces && t.Place != nil {
		op.Reviews += t.Place.Reviews
		if t.Place.Address != "" {
			op.Addresses = appendUnique(op.Addresses, t.Place.Address)
		}
	}
}

// finish names the operator, preferring the name on its own website, then
// its best-reviewed (or best-scored) listing, and picks the brand most of
// its listings share.
func (op *Operator) finish(withPlaces bool) {
	best := op.Targets[0]
	for _, t := range op.Targets[1:] {
		if size(t) > size(best) {
			best = t
		}
	}
	op.Name = exportName(best, withPlaces)
	for _, t := range op.Targets {
		if t.Company != nil && t.Company.Name != "" {
			op.Name = t.Company.Name
			break
		}
	}
	brands := map[string]int{}
	for _, t := range op.Targets {
		if k := brandKey(exportName(t, withPlaces)); k != "" {
			brands[k]++
		}
	}
	for k, n := range brands {
		if n > brands[op.Brand] || (n == brands[op.Brand] && k < op.Brand) {
			op.Brand = k
		}
	}
}

// size orders a group's targets to pick its name: reviews, then score.
func size(t *Target) int {
	n := t.Score
	if t.Place != nil {
		n += t.Place.Reviews * 1000
	}
	return n
}

// exportName is the name a download may show for a target: the name on its
// own website, or its listing's name when Google data may be used.
func exportName(t *Target, withPlaces bool) string {
	if t.Company != nil && t.Company.Name != "" {
		return t.Company.Name
	}
	if withPlaces {
		if t.Place != nil && t.Place.Name != "" {
			return t.Place.Name
		}
		return t.Name
	}
	return ""
}

// OperatorTable renders operators as a header and rows. Google columns are
// included only when withPlaces is set.
func OperatorTable(ops []*Operator, withPlaces bool) ([]string, [][]string) {
	header := []string{"Operator", "Brand", "Properties", "Phones", "Websites", "Emails", "Best lead score", "Listings"}
	if withPlaces {
		header = append(header, "Total reviews (Google)", "Addresses (Google)")
	}
	rows := make([][]string, 0, len(ops))
	for _, op := range ops {
		row := []string{
			op.Name, op.Brand, fmt.Sprint(op.Properties), strings.Join(op.Phones, ", "),
			strings.Join(op.Websites, ", "), strings.Join(op.Emails, ", "), fmt.Sprint(op.BestScore),
			strings.Join(op.Listings, "; "),
		}
		if withPlaces {
			row = append(row, fmt.Sprint(op.Reviews), strings.Join(op.Addresses, " | "))
		}
		rows = append(rows, row)
	}
	return header, rows
}

// WriteTable renders a header and rows as CSV or XLSX.
func WriteTable(format, sheet string, header []string, rows [][]string) ([]byte, error) {
	switch format {
	case FormatCSV:
		var buf bytes.Buffer
		buf.WriteString("\xef\xbb\xbf") // byte-order mark: Excel reads UTF-8
		w := csv.NewWriter(&buf)
		_ = w.Write(header)
		for _, r := range rows {
			_ = w.Write(r)
		}
		w.Flush()
		return buf.Bytes(), w.Error()
	case FormatXLSX:
		f := excelize.NewFile()
		defer f.Close()
		if err := f.SetSheetName("Sheet1", sheet); err != nil {
			return nil, err
		}
		h := make([]any, len(header))
		for i, v := range header {
			h[i] = v
			col, _ := excelize.ColumnNumberToName(i + 1)
			_ = f.SetColWidth(sheet, col, col, 24)
		}
		_ = f.SetSheetRow(sheet, "A1", &h)
		bold, _ := f.NewStyle(&excelize.Style{
			Font: &excelize.Font{Bold: true, Color: "FFFFFF"},
			Fill: excelize.Fill{Type: "pattern", Pattern: 1, Color: []string{"1F4E79"}},
		})
		last, _ := excelize.ColumnNumberToName(len(header))
		_ = f.SetCellStyle(sheet, "A1", last+"1", bold)
		for i, r := range rows {
			row := make([]any, len(r))
			for j, v := range r {
				row[j] = v
			}
			cell, _ := excelize.CoordinatesToCellName(1, i+2)
			_ = f.SetSheetRow(sheet, cell, &row)
		}
		_ = f.SetPanes(sheet, &excelize.Panes{Freeze: true, YSplit: 1, TopLeftCell: "A2", ActivePane: "bottomLeft"})
		_ = f.AutoFilter(sheet, fmt.Sprintf("A1:%s%d", last, len(rows)+1), nil)
		buf, err := f.WriteToBuffer()
		if err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}
	return nil, fmt.Errorf("%w: format must be xlsx or csv", ErrBadRequest)
}

// ExportOperators renders a job's qualified leads grouped by operator. It
// returns the file and a suggested file name.
func (s *Service) ExportOperators(ctx context.Context, id, format string) ([]byte, string, error) {
	job, err := s.Get(ctx, id)
	if err != nil {
		return nil, "", err
	}
	if job.Profile == nil {
		return nil, "", fmt.Errorf("%w: the job has no results yet", ErrConflict)
	}
	var qualified []*Target
	for _, t := range job.Targets {
		if t.Qualified {
			qualified = append(qualified, t)
		}
	}
	header, rows := OperatorTable(Operators(qualified, s.Cfg.ExportPlacesData), s.Cfg.ExportPlacesData)
	data, err := WriteTable(format, "Operators", header, rows)
	name := fmt.Sprintf("operators-%s-%s.%s", job.Domain, job.CreatedAt.Format("2006-01-02"), format)
	return data, name, err
}
