package pipeline

import (
	"encoding/json"
	"encoding/xml"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/PuerkitoBio/goquery"
	"gorelay/internal/acquisition"
	"gorelay/internal/probe"
)

// RenderCaptureBody is shared by immediate fetch and evidence indexing. It
// leaves the archived response intact and derives the visible representation.
func RenderCaptureBody(body string, event CaptureEvent) (string, string) {
	body = CaptureText(body, event)
	if json.Valid([]byte(body)) {
		return body, "json"
	}
	if md, ok := renderFeedMarkdown(body, event); ok {
		return md, "markdown"
	}
	if !strings.Contains(strings.ToLower(event.ContentType), "html") {
		return body, "text"
	}
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(body))
	if err != nil {
		return SanitizeText(body), "text"
	}
	doc.Find("script, style, iframe, object, embed, noscript, nav, aside, footer, [hidden], [aria-hidden=true], [role=navigation], #toc, .toc").Remove()
	root := doc.Find("main, [role=main]").First()
	if root.Length() == 0 {
		root = doc.Find("article").First()
	}
	if root.Length() == 0 {
		root = doc.Find("body")
	}

	baseURL := resolveBaseURL(event)
	// Preserve meaningful links as Markdown [label](abs_url) before flattening text.
	root.Find("a[href]").Each(func(_ int, a *goquery.Selection) {
		href, _ := a.Attr("href")
		abs := resolveHTTPURL(baseURL, href)
		if abs == "" {
			return
		}
		label := cleanInlineLinkText(a.Text())
		if label == "" || label == abs {
			return
		}
		if a.Find("h1, h2, h3, h4, h5, h6, p, div, article, section, ul, ol, li, table").Length() == 0 {
			a.SetText("[" + label + "](" + abs + ")")
			return
		}
		// Block-wrapping link card: preserve block structure and append a clean link reference.
		short := label
		if utf8.RuneCountInString(short) > 80 {
			runes := []rune(short)
			short = string(runes[:80])
		}
		a.AppendHtml("\n[" + escapeHTMLText(short) + "](" + escapeHTMLText(abs) + ")\n")
	})

	root.Find("br").ReplaceWithHtml("\n")
	root.Find("h1, h2, h3, h4, h5, h6").Each(func(_ int, h *goquery.Selection) {
		level := int(goquery.NodeName(h)[1] - '0')
		h.PrependHtml("\n\n" + strings.Repeat("#", level) + " ")
		h.AppendHtml("\n\n")
	})
	root.Find("li").PrependHtml("\n- ")
	root.Find("td, th").AppendHtml(" | ")
	root.Find("address, blockquote, div, p, pre, section, article, tr, ul, ol").AppendHtml("\n\n")
	var lines []string
	for line := range strings.SplitSeq(root.Text(), "\n") {
		if line = strings.Join(strings.Fields(line), " "); line != "" {
			lines = append(lines, line)
		}
	}
	if len(lines) == 0 {
		if candidates := probe.ExtractEmbeddedJSON(body, event.FinalURL); len(candidates) > 0 {
			var withRows []probe.CandidateAPI
			for _, cand := range candidates {
				if cand.ItemCount > 0 {
					withRows = append(withRows, cand)
				}
			}
			if len(withRows) > 0 {
				data, err := json.Marshal(withRows)
				if err == nil {
					return string(data), "json"
				}
			}
		}
	}
	return strings.Join(lines, "\n\n"), "markdown"
}

func resolveBaseURL(event CaptureEvent) *url.URL {
	for _, raw := range []string{event.FinalURL, event.URL} {
		if u, err := url.Parse(strings.TrimSpace(raw)); err == nil && u.Hostname() != "" {
			return u
		}
	}
	return nil
}

func resolveHTTPURL(base *url.URL, rawHref string) string {
	rawHref = strings.TrimSpace(rawHref)
	if rawHref == "" || strings.HasPrefix(rawHref, "#") {
		return ""
	}
	lower := strings.ToLower(rawHref)
	if strings.HasPrefix(lower, "javascript:") || strings.HasPrefix(lower, "mailto:") || strings.HasPrefix(lower, "tel:") || strings.HasPrefix(lower, "data:") {
		return ""
	}
	var target *url.URL
	var err error
	if base != nil {
		target, err = base.Parse(rawHref)
	} else {
		target, err = url.Parse(rawHref)
	}
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Hostname() == "" || target.User != nil {
		return ""
	}
	s := target.String()
	if len(s) > 512 {
		return ""
	}
	return s
}

func cleanInlineLinkText(raw string) string {
	text := strings.Join(strings.Fields(raw), " ")
	text = strings.NewReplacer("[", "(", "]", ")").Replace(text)
	return strings.TrimSpace(text)
}

func escapeHTMLText(s string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(s)
}

type rssDocument struct {
	Channel struct {
		Title string    `xml:"title"`
		Link  string    `xml:"link"`
		Items []rssItem `xml:"item"`
	} `xml:"channel"`
}

type rssItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	PubDate     string `xml:"pubDate"`
	Description string `xml:"description"`
}

type atomDocument struct {
	Title   string      `xml:"title"`
	Entries []atomEntry `xml:"entry"`
}

type atomEntry struct {
	Title     string     `xml:"title"`
	Links     []atomLink `xml:"link"`
	Updated   string     `xml:"updated"`
	Published string     `xml:"published"`
	Summary   string     `xml:"summary"`
	Content   string     `xml:"content"`
}

type atomLink struct {
	Rel  string `xml:"rel,attr"`
	Href string `xml:"href,attr"`
}

func renderFeedMarkdown(body string, event CaptureEvent) (string, bool) {
	lowerCT := strings.ToLower(event.ContentType)
	trimmed := strings.TrimSpace(body)
	looksFeed := strings.Contains(lowerCT, "rss+xml") || strings.Contains(lowerCT, "atom+xml") ||
		strings.Contains(lowerCT, "xml") || strings.HasPrefix(trimmed, "<?xml") ||
		strings.HasPrefix(trimmed, "<rss") || strings.HasPrefix(trimmed, "<feed")
	if !looksFeed {
		return "", false
	}
	baseURL := resolveBaseURL(event)

	var rss rssDocument
	if err := xml.Unmarshal([]byte(trimmed), &rss); err == nil && len(rss.Channel.Items) > 0 {
		var b strings.Builder
		if title := strings.Join(strings.Fields(rss.Channel.Title), " "); title != "" {
			b.WriteString("# " + title + "\n\n")
		}
		for _, item := range rss.Channel.Items {
			writeFeedEntry(&b, baseURL, item.Title, item.Link, item.PubDate, item.Description)
		}
		return strings.TrimSpace(b.String()), true
	}

	var atom atomDocument
	if err := xml.Unmarshal([]byte(trimmed), &atom); err == nil && len(atom.Entries) > 0 {
		var b strings.Builder
		if title := strings.Join(strings.Fields(atom.Title), " "); title != "" {
			b.WriteString("# " + title + "\n\n")
		}
		for _, entry := range atom.Entries {
			href := ""
			for _, lk := range entry.Links {
				if lk.Href != "" && (lk.Rel == "" || lk.Rel == "alternate") {
					href = lk.Href
					break
				}
			}
			if href == "" && len(entry.Links) > 0 {
				href = entry.Links[0].Href
			}
			date := strings.TrimSpace(entry.Published)
			if date == "" {
				date = strings.TrimSpace(entry.Updated)
			}
			summary := entry.Summary
			if strings.TrimSpace(summary) == "" {
				summary = entry.Content
			}
			writeFeedEntry(&b, baseURL, entry.Title, href, date, summary)
		}
		return strings.TrimSpace(b.String()), true
	}
	return "", false
}

func writeFeedEntry(b *strings.Builder, base *url.URL, rawTitle, rawLink, rawDate, rawSummary string) {
	title := cleanInlineLinkText(rawTitle)
	link := resolveHTTPURL(base, rawLink)
	date := strings.Join(strings.Fields(rawDate), " ")
	if title == "" && link == "" {
		return
	}
	b.WriteString("- ")
	if title != "" && link != "" {
		b.WriteString("[" + title + "](" + link + ")")
	} else if title != "" {
		b.WriteString(title)
	} else {
		b.WriteString(link)
	}
	if date != "" {
		b.WriteString(" (" + date + ")")
	}
	if summary := compactFeedSummary(rawSummary); summary != "" {
		b.WriteString("\n  " + summary)
	}
	b.WriteString("\n\n")
}

func compactFeedSummary(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	text := raw
	if strings.Contains(raw, "<") {
		if doc, err := goquery.NewDocumentFromReader(strings.NewReader(raw)); err == nil {
			doc.Find("script, style").Remove()
			text = doc.Text()
		}
	}
	text = strings.Join(strings.Fields(text), " ")
	if utf8.RuneCountInString(text) > 220 {
		runes := []rune(text)
		text = string(runes[:220]) + "..."
	}
	return text
}

func CaptureText(body string, event CaptureEvent) string {
	if event.CharsetDecode {
		return acquisition.DecodeResponseText([]byte(body), event.ContentType)
	}
	return strings.ToValidUTF8(body, "")
}
