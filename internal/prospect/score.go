package prospect

import (
	"fmt"
	"sort"
	"strings"
	"unicode"
)

// Lead score points. A score is the sum of the signals a lead shows, capped
// at 100: how well it fits the customer's target, how reachable it is, and
// how large it looks.
const (
	pointsStrongFit = 20 // two or more target keywords
	pointsFit       = 12 // one target keyword
	pointsPhone     = 20
	pointsEmail     = 15
	pointsWebsite   = 10
	pointsPeople    = 10
	pointsBranches  = 15
	pointsReviews   = 10 // 100 or more reviews
	pointsSomeRevs  = 5  // 20 or more reviews
	pointsNearby    = 5  // inside the requested area
)

// phones returns a target's phone numbers: from its website first, then from
// its places listing.
func (t *Target) phones() (site, listing []string) {
	seen := map[string]bool{}
	if t.Company != nil {
		for _, p := range t.Company.Phones {
			if k := phoneKey(p); k != "" && !seen[k] {
				seen[k] = true
				site = append(site, p)
			}
		}
	}
	if t.Place != nil && t.Place.Phone != "" && !seen[phoneKey(t.Place.Phone)] {
		listing = append(listing, t.Place.Phone)
	}
	return site, listing
}

func (t *Target) emails() []string {
	if t.Company == nil {
		return nil
	}
	var out []string
	for _, e := range t.Company.Emails {
		out = append(out, e.Address)
	}
	for _, p := range t.Company.People {
		for _, e := range p.Emails {
			out = appendUnique(out, e)
		}
	}
	return out
}

// nameKey identifies a business name across its branches: lower-case
// letters and digits of its first two words ("Zolo Stays Koramangala" and
// "Zolo Stays HSR" share "zolostays").
func nameKey(name string) string {
	words := strings.FieldsFunc(strings.ToLower(name), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	if len(words) < 2 {
		return ""
	}
	return words[0] + words[1]
}

// branchIndex counts, across a job's targets, how many share each name key,
// phone number and brand word.
type branchIndex struct {
	name, phone, brand map[string]int
}

func newBranchIndex(targets []*Target) branchIndex {
	idx := branchIndex{name: map[string]int{}, phone: map[string]int{}, brand: map[string]int{}}
	for _, t := range targets {
		if k := nameKey(t.Name); k != "" {
			idx.name[k]++
		}
		if k := brandKey(t.Name); k != "" {
			idx.brand[k]++
		}
		for _, k := range t.phoneKeys(true) {
			idx.phone[k]++
		}
	}
	return idx
}

// branches counts the listings that look like one business: places sharing
// its website, other targets sharing its name or its distinctive brand word
// ("Urbanite Corporate PG" and "Urbanite Castle"), or other targets sharing
// a phone number. One owner answering the phone for several PGs is the
// strongest sign of a multi-property operator.
func branches(t *Target, idx branchIndex) int {
	n := max(t.Listings, 1)
	if k := nameKey(t.Name); k != "" {
		n = max(n, idx.name[k])
	}
	if k := brandKey(t.Name); k != "" {
		n = max(n, idx.brand[k])
	}
	for _, k := range t.phoneKeys(true) {
		n = max(n, idx.phone[k])
	}
	return n
}

// scoreTargets scores every target, marks those meeting the request's
// requirements, and sorts qualified targets first, best first.
func scoreTargets(job *Job) {
	idx := newBranchIndex(job.Targets)
	for _, t := range job.Targets {
		t.Score, t.Why = scoreTarget(t, job, branches(t, idx))
		t.Missing = nil
		site, listing := t.phones()
		for _, r := range job.Request.Require {
			switch {
			case r == RequirePhone && len(site)+len(listing) == 0,
				r == RequireEmail && len(t.emails()) == 0,
				r == RequireWebsite && t.Domain == "":
				t.Missing = append(t.Missing, r)
			}
		}
		t.Qualified = len(t.Missing) == 0 && t.Status != TargetBlocked
	}
	sort.SliceStable(job.Targets, func(i, j int) bool {
		a, b := job.Targets[i], job.Targets[j]
		if a.Qualified != b.Qualified {
			return a.Qualified
		}
		if a.Score != b.Score {
			return a.Score > b.Score
		}
		return a.Name < b.Name
	})
}

func scoreTarget(t *Target, job *Job, branchCount int) (int, []string) {
	score := 0
	var why []string
	text := strings.ToLower(t.Name)
	if t.Place != nil {
		text += " " + strings.ToLower(t.Place.Name)
	}
	if c := t.Company; c != nil {
		text += " " + strings.ToLower(c.Name+" "+c.Description+" "+c.Industry)
	}
	var hits []string
	if job.Profile != nil {
		for _, k := range job.Profile.TargetKeywords {
			if k != "" && strings.Contains(text, k) {
				hits = append(hits, k)
			}
		}
	}
	switch {
	case len(hits) >= 2:
		score += pointsStrongFit
		why = append(why, "matches "+quoteList(hits, 3))
	case len(hits) == 1:
		score += pointsFit
		why = append(why, "matches "+quoteList(hits, 1))
	}
	if site, listing := t.phones(); len(site)+len(listing) > 0 {
		score += pointsPhone
		why = append(why, "phone available")
	}
	if emails := t.emails(); len(emails) > 0 {
		score += pointsEmail
		why = append(why, fmt.Sprintf("%d email%s", len(emails), plural(len(emails))))
	}
	if t.Domain != "" {
		score += pointsWebsite
		why = append(why, "has a website")
	}
	if t.Company != nil && len(t.Company.People) > 0 {
		score += pointsPeople
		p := t.Company.People[0]
		who := p.Name
		if p.Title != "" {
			who += " (" + p.Title + ")"
		}
		why = append(why, fmt.Sprintf("%d named contact%s, e.g. %s", len(t.Company.People), plural(len(t.Company.People)), who))
	}
	if branchCount >= 2 {
		score += pointsBranches
		why = append(why, fmt.Sprintf("%d branches", branchCount))
	}
	if t.Place != nil {
		switch {
		case t.Place.Reviews >= 100:
			score += pointsReviews
			why = append(why, fmt.Sprintf("%d Google reviews, %.1f★", t.Place.Reviews, t.Place.Rating))
		case t.Place.Reviews >= 20:
			score += pointsSomeRevs
			why = append(why, fmt.Sprintf("%d Google reviews, %.1f★", t.Place.Reviews, t.Place.Rating))
		}
	}
	if a := job.Request.Area; a != nil && t.DistanceKm > 0 && t.DistanceKm <= a.RadiusKm {
		score += pointsNearby
		why = append(why, fmt.Sprintf("%.1f km away", t.DistanceKm))
	}
	return min(score, 100), why
}

func quoteList(list []string, n int) string {
	if len(list) > n {
		list = list[:n]
	}
	q := make([]string, len(list))
	for i, s := range list {
		q[i] = "“" + s + "”"
	}
	return strings.Join(q, ", ")
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}
