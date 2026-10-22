package prospect

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"strings"

	"github.com/xuri/excelize/v2"
)

// Export formats.
const (
	FormatXLSX = "xlsx"
	FormatCSV  = "csv"
)

// column is one field of an exported lead. Headers name where the data comes
// from: the business's own website (collected by the crawler) or Google.
type column struct {
	header string
	width  float64
	google bool
	value  func(t *Target) string
}

var columns = []column{
	{"Score", 7, false, func(t *Target) string { return fmt.Sprint(t.Score) }},
	{"Why this lead", 50, false, func(t *Target) string { return strings.Join(t.Why, "; ") }},
	{"Name", 30, false, func(t *Target) string {
		if t.Company != nil && t.Company.Name != "" {
			return t.Company.Name
		}
		return ""
	}},
	{"Website", 28, false, func(t *Target) string {
		if t.Domain == "" {
			return ""
		}
		return "https://" + t.Domain
	}},
	{"Phone (website)", 22, false, func(t *Target) string { site, _ := t.phones(); return strings.Join(site, ", ") }},
	{"Email (website)", 32, false, func(t *Target) string { return strings.Join(t.emails(), ", ") }},
	{"People (website)", 40, false, func(t *Target) string {
		if t.Company == nil {
			return ""
		}
		var out []string
		for _, p := range t.Company.People {
			s := p.Name
			if p.Title != "" {
				s += " – " + p.Title
			}
			out = append(out, s)
		}
		return strings.Join(out, "; ")
	}},
	{"Address (website)", 40, false, func(t *Target) string {
		if t.Company == nil || len(t.Company.Locations) == 0 {
			return ""
		}
		l := t.Company.Locations[0]
		return joinNonEmpty(", ", l.Street, l.City, l.Region, l.Postal, l.Country)
	}},
	{"Name (Google)", 30, true, func(t *Target) string { return placeField(t, func(p *PlaceInfo) string { return p.Name }) }},
	{"Phone (Google)", 20, true, func(t *Target) string { _, l := t.phones(); return strings.Join(l, ", ") }},
	{"Address (Google)", 40, true, func(t *Target) string { return placeField(t, func(p *PlaceInfo) string { return p.Address }) }},
	{"Rating (Google)", 10, true, func(t *Target) string {
		return placeField(t, func(p *PlaceInfo) string {
			if p.Rating == 0 {
				return ""
			}
			return fmt.Sprintf("%.1f", p.Rating)
		})
	}},
	{"Reviews (Google)", 10, true, func(t *Target) string {
		return placeField(t, func(p *PlaceInfo) string {
			if p.Reviews == 0 {
				return ""
			}
			return fmt.Sprint(p.Reviews)
		})
	}},
	{"Google Maps", 30, true, func(t *Target) string { return placeField(t, func(p *PlaceInfo) string { return p.MapsURL }) }},
	{"Distance km", 10, true, func(t *Target) string {
		if t.DistanceKm == 0 {
			return ""
		}
		return fmt.Sprintf("%.1f", t.DistanceKm)
	}},
	{"Found via", 22, false, func(t *Target) string { return strings.Join(t.Sources, ", ") }},
	{"Website crawl", 12, false, func(t *Target) string { return t.Status }},
}

func placeField(t *Target, f func(*PlaceInfo) string) string {
	if t.Place == nil {
		return ""
	}
	return f(t.Place)
}

func joinNonEmpty(sep string, parts ...string) string {
	var out []string
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return strings.Join(out, sep)
}

// exportColumns are the columns a download carries: Google fields only when
// prospect.export_places_data allows them.
func (s *Service) exportColumns() []column {
	var out []column
	for _, c := range columns {
		if !c.google || s.Cfg.ExportPlacesData {
			out = append(out, c)
		}
	}
	return out
}

// exportLeads are the qualified leads of a job, best first, up to the
// number asked for. Without Google fields, a lead known only from a places
// listing has nothing to export and is left out.
func (s *Service) exportLeads(job *Job) []*Target {
	var out []*Target
	for _, t := range job.Targets {
		if len(out) >= job.Request.MaxLeads {
			break
		}
		if !t.Qualified || (!s.Cfg.ExportPlacesData && t.Company == nil) {
			continue
		}
		out = append(out, t)
	}
	return out
}

// Export renders a job's leads as a spreadsheet. It returns the file and a
// suggested file name.
func (s *Service) Export(ctx context.Context, id, format string) ([]byte, string, error) {
	job, err := s.Get(ctx, id)
	if err != nil {
		return nil, "", err
	}
	if job.Profile == nil {
		return nil, "", fmt.Errorf("%w: the job has no results yet", ErrConflict)
	}
	cols, leads := s.exportColumns(), s.exportLeads(job)
	name := fmt.Sprintf("leads-%s-%s.%s", job.Domain, job.CreatedAt.Format("2006-01-02"), format)
	switch format {
	case FormatCSV:
		data, err := exportCSV(cols, leads)
		return data, name, err
	case FormatXLSX:
		data, err := s.exportXLSX(job, cols, leads)
		return data, name, err
	}
	return nil, "", fmt.Errorf("%w: format must be xlsx or csv", ErrBadRequest)
}

func exportCSV(cols []column, leads []*Target) ([]byte, error) {
	var buf bytes.Buffer
	// A byte-order mark makes Excel read the file as UTF-8.
	buf.WriteString("\xef\xbb\xbf")
	w := csv.NewWriter(&buf)
	header := make([]string, len(cols))
	for i, c := range cols {
		header[i] = c.header
	}
	_ = w.Write(header)
	for _, t := range leads {
		row := make([]string, len(cols))
		for i, c := range cols {
			row[i] = c.value(t)
		}
		_ = w.Write(row)
	}
	w.Flush()
	return buf.Bytes(), w.Error()
}

func (s *Service) exportXLSX(job *Job, cols []column, leads []*Target) ([]byte, error) {
	f := excelize.NewFile()
	defer f.Close()
	const sheet = "Leads"
	if err := f.SetSheetName("Sheet1", sheet); err != nil {
		return nil, err
	}
	header := make([]any, len(cols))
	for i, c := range cols {
		header[i] = c.header
		col, _ := excelize.ColumnNumberToName(i + 1)
		_ = f.SetColWidth(sheet, col, col, c.width)
	}
	_ = f.SetSheetRow(sheet, "A1", &header)
	bold, _ := f.NewStyle(&excelize.Style{
		Font: &excelize.Font{Bold: true, Color: "FFFFFF"},
		Fill: excelize.Fill{Type: "pattern", Pattern: 1, Color: []string{"1F4E79"}},
	})
	last, _ := excelize.ColumnNumberToName(len(cols))
	_ = f.SetCellStyle(sheet, "A1", last+"1", bold)
	for r, t := range leads {
		row := make([]any, len(cols))
		for i, c := range cols {
			v := c.value(t)
			if i == 0 {
				row[i] = t.Score
			} else {
				row[i] = v
			}
		}
		cell, _ := excelize.CoordinatesToCellName(1, r+2)
		_ = f.SetSheetRow(sheet, cell, &row)
	}
	_ = f.SetPanes(sheet, &excelize.Panes{Freeze: true, YSplit: 1, TopLeftCell: "A2", ActivePane: "bottomLeft"})
	_ = f.AutoFilter(sheet, fmt.Sprintf("A1:%s%d", last, len(leads)+1), nil)

	const about = "Search"
	if _, err := f.NewSheet(about); err != nil {
		return nil, err
	}
	_ = f.SetColWidth(about, "A", "A", 24)
	_ = f.SetColWidth(about, "B", "B", 90)
	p := job.Profile
	area := ""
	if a := job.Request.Area; a != nil {
		area = fmt.Sprintf("%.1f km around %.5f, %.5f", a.RadiusKm, a.Lat, a.Lng)
	}
	google := "Not included in downloads (Google's terms restrict exporting Places data); shown in the app."
	if s.Cfg.ExportPlacesData {
		google = "Columns marked (Google) come from Google Places; check Google's terms before storing or sharing them."
	}
	rows := [][2]string{
		{"Your website", job.Domain},
		{"Target asked for", job.Request.Target},
		{"Location", job.Request.Location},
		{"Area", area},
		{"Leads asked for", fmt.Sprint(job.Request.MaxLeads)},
		{"Must have", strings.Join(job.Request.Require, ", ")},
		{"What you sell", p.Summary},
		{"Who we looked for", p.TargetSummary},
		{"Keywords", strings.Join(p.TargetKeywords, ", ")},
		{"Searches", strings.Join(append(append([]string{}, p.PlacesQueries...), p.WebQueries...), "; ")},
		{"Leads in this file", fmt.Sprint(len(leads))},
		{"Generated", job.UpdatedAt.Format("2006-01-02 15:04 MST")},
		{"(website) columns", "Collected from each business's own public website."},
		{"Google data", google},
		{"Score", "0–100: target keywords matched, phone, email, website, named contacts, branches, reviews, distance."},
	}
	for i, r := range rows {
		_ = f.SetSheetRow(about, fmt.Sprintf("A%d", i+1), &[]any{r[0], r[1]})
	}
	_ = f.SetCellStyle(about, "A1", fmt.Sprintf("A%d", len(rows)), bold)
	f.SetActiveSheet(0)
	buf, err := f.WriteToBuffer()
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
