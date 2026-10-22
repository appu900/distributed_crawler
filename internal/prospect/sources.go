package prospect

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/appu/leadgraph/internal/config"
)

// Candidate is a business a search turned up.
type Candidate struct {
	Name    string
	Website string
	// Place is set for results from a places listing.
	Place *PlaceInfo
}

// Query is one discovery search.
type Query struct {
	Text string
	// Area, if set, is where results should be.
	Area *Area
	// Want bounds how many results are worth fetching.
	Want int
}

// Source discovers candidate target companies.
type Source interface {
	Name() string
	// Queries picks the searches this source runs for a profile.
	Queries(p *Profile) []string
	// Requests is how many billed requests one query may take.
	Requests() int
	Search(ctx context.Context, q Query) ([]Candidate, error)
}

func httpClient() *http.Client { return &http.Client{Timeout: 20 * time.Second} }

// maxErrorBody bounds how much of an error response is quoted.
const maxErrorBody = 300

func doJSON(c *http.Client, req *http.Request, out any) error {
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, clip(string(bytes.TrimSpace(body)), maxErrorBody))
	}
	return json.Unmarshal(body, out)
}

func firstN(qs []string, n int) []string {
	if len(qs) > n {
		return qs[:n]
	}
	return qs
}

// Places searches the Google Places API (Text Search, New).
type Places struct {
	Cfg      config.Places
	Endpoint string
	HTTP     *http.Client
}

func NewPlaces(cfg config.Places) *Places {
	return &Places{Cfg: cfg, Endpoint: "https://places.googleapis.com/v1/places:searchText", HTTP: httpClient()}
}

func (p *Places) Name() string { return SourcePlaces }

func (p *Places) Queries(prof *Profile) []string { return firstN(prof.PlacesQueries, p.Cfg.MaxQueries) }

func (p *Places) Requests() int { return max(p.Cfg.PagesPerQuery, 1) }

const placesFieldMask = "places.id,places.displayName,places.formattedAddress,places.websiteUri," +
	"places.internationalPhoneNumber,places.googleMapsUri,places.rating,places.userRatingCount,places.location,nextPageToken"

// placesPageSize is the most results Text Search returns per page.
const placesPageSize = 20

func (p *Places) Search(ctx context.Context, q Query) ([]Candidate, error) {
	var out []Candidate
	token := ""
	for page := 0; page < p.Requests(); page++ {
		found, next, err := p.page(ctx, q, token)
		if err != nil {
			if len(out) > 0 {
				return out, nil
			}
			return nil, err
		}
		out = append(out, found...)
		if next == "" || (q.Want > 0 && len(out) >= q.Want) {
			break
		}
		token = next
	}
	return out, nil
}

func (p *Places) page(ctx context.Context, q Query, token string) ([]Candidate, string, error) {
	body := map[string]any{"textQuery": q.Text, "pageSize": placesPageSize}
	if p.Cfg.RegionCode != "" {
		body["regionCode"] = p.Cfg.RegionCode
	}
	if q.Area != nil {
		body["locationBias"] = map[string]any{"circle": map[string]any{
			"center": map[string]any{"latitude": q.Area.Lat, "longitude": q.Area.Lng},
			"radius": min(q.Area.RadiusKm*1000, 50000),
		}}
	}
	if token != "" {
		body["pageToken"] = token
	}
	data, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Goog-Api-Key", p.Cfg.APIKey)
	req.Header.Set("X-Goog-FieldMask", placesFieldMask)
	var res struct {
		Places []struct {
			ID          string `json:"id"`
			DisplayName struct {
				Text string `json:"text"`
			} `json:"displayName"`
			FormattedAddress         string  `json:"formattedAddress"`
			WebsiteURI               string  `json:"websiteUri"`
			InternationalPhoneNumber string  `json:"internationalPhoneNumber"`
			GoogleMapsURI            string  `json:"googleMapsUri"`
			Rating                   float64 `json:"rating"`
			UserRatingCount          int     `json:"userRatingCount"`
			Location                 *struct {
				Latitude  float64 `json:"latitude"`
				Longitude float64 `json:"longitude"`
			} `json:"location"`
		} `json:"places"`
		NextPageToken string `json:"nextPageToken"`
	}
	if err := doJSON(p.HTTP, req, &res); err != nil {
		return nil, "", fmt.Errorf("google places: %w", err)
	}
	out := make([]Candidate, 0, len(res.Places))
	for _, pl := range res.Places {
		if pl.ID == "" {
			continue
		}
		info := &PlaceInfo{
			PlaceID: pl.ID, Name: pl.DisplayName.Text, Address: pl.FormattedAddress, Phone: pl.InternationalPhoneNumber,
			Website: pl.WebsiteURI, MapsURL: pl.GoogleMapsURI, Rating: pl.Rating, Reviews: pl.UserRatingCount,
		}
		if pl.Location != nil {
			info.Lat, info.Lng = pl.Location.Latitude, pl.Location.Longitude
		}
		out = append(out, Candidate{Name: pl.DisplayName.Text, Website: pl.WebsiteURI, Place: info})
	}
	return out, res.NextPageToken, nil
}

// Brave searches the web with the Brave Search API.
type Brave struct {
	Cfg      config.Brave
	Endpoint string
	HTTP     *http.Client
}

func NewBrave(cfg config.Brave) *Brave {
	return &Brave{Cfg: cfg, Endpoint: "https://api.search.brave.com/res/v1/web/search", HTTP: httpClient()}
}

func (b *Brave) Name() string { return SourceWeb }

func (b *Brave) Queries(prof *Profile) []string { return firstN(prof.WebQueries, b.Cfg.MaxQueries) }

func (b *Brave) Requests() int { return 1 }

func (b *Brave) Search(ctx context.Context, query Query) ([]Candidate, error) {
	q := url.Values{"q": {query.Text}, "count": {strconv.Itoa(20)}, "result_filter": {"web"}}
	if b.Cfg.Country != "" {
		q.Set("country", b.Cfg.Country)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.Endpoint+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Subscription-Token", b.Cfg.APIKey)
	var res struct {
		Web struct {
			Results []struct {
				Title string `json:"title"`
				URL   string `json:"url"`
			} `json:"results"`
		} `json:"web"`
	}
	if err := doJSON(b.HTTP, req, &res); err != nil {
		return nil, fmt.Errorf("brave search: %w", err)
	}
	out := make([]Candidate, 0, len(res.Web.Results))
	for _, r := range res.Web.Results {
		if r.URL != "" {
			out = append(out, Candidate{Name: r.Title, Website: r.URL})
		}
	}
	return out, nil
}
