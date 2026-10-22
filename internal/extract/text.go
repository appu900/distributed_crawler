package extract

import (
	"bytes"
	"net/url"
	"unicode/utf8"

	"golang.org/x/net/html"
)

// VisibleText returns a page's visible text, block elements separated by
// newlines, cut to at most limit bytes on a rune boundary (no limit if
// limit <= 0). It is what a reader of the page sees, for summarising it.
func VisibleText(body []byte, pageURL string, limit int) string {
	u, err := url.Parse(pageURL)
	if err != nil {
		u = &url.URL{}
	}
	root, err := html.Parse(bytes.NewReader(body))
	if err != nil {
		return ""
	}
	text := walk(body, root, u).text
	if limit > 0 && len(text) > limit {
		cut := limit
		for cut > 0 && !utf8.RuneStart(text[cut]) {
			cut--
		}
		text = text[:cut]
	}
	return text
}
