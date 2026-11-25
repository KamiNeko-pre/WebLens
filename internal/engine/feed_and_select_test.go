package engine

import (
	"context"
	"testing"
)

func TestFeedParseAndHTMLSelectHelpers(t *testing.T) {
	rssCode := `
		local rss = [[
			<rss version="2.0"><channel><title>Tech</title>
			<item><title>Post One</title><link>https://example.org/1</link><pubDate>2026-11-25</pubDate><description>Hello RSS</description><category>go</category></item>
			</channel></rss>
		]]
		local atom = [[
			<feed xmlns="http://www.w3.org/2005/Atom"><title>Atom</title>
			<entry><id>id-2</id><title>Post Two</title><link rel="alternate" href="https://example.org/2"/><published>2026-11-24</published><summary>Hello Atom</summary></entry>
			</feed>
		]]
		local r1 = feed_parse(rss)
		local r2 = feed_parse(atom)
		local items = {
			{title = r1[1].title, link = r1[1].link, kind = "rss"},
			{title = r2[1].title, link = r2[1].link, kind = "atom"},
		}
		return true, {items = items}
	`
	res, err := RunProgram(context.Background(), ProgramRequest{Code: rssCode, TargetURL: "https://example.org"}, ProgramLimits{}, nil)
	if err != nil {
		t.Fatalf("feed_parse program failed: %v", err)
	}
	items, ok := res.Collection["items"].([]any)
	if !ok || len(items) != 2 {
		t.Fatalf("expected 2 parsed feed items, got %+v", res.Collection)
	}
	first := items[0].(map[string]any)
	second := items[1].(map[string]any)
	if first["title"] != "Post One" || first["link"] != "https://example.org/1" || second["title"] != "Post Two" || second["link"] != "https://example.org/2" {
		t.Fatalf("unexpected feed_parse results: %+v", items)
	}

	// html_select keeps optional fields aligned per container card!
	htmlCode := `
		local doc = [[
			<div class="card" data-id="1"><h3>Alpha</h3><a href="/a">link</a><span class="badge">NEW</span></div>
			<div class="card" data-id="2"><h3>Beta</h3><a href="/b">link</a></div>
			<div class="card" data-id="3"><h3>Gamma</h3><a href="/c">link</a><span class="badge">HOT</span></div>
		]]
		local rows = html_select(doc, "div.card", {
			id = "@data-id",
			title = "h3",
			href = "a@href",
			badge = "span.badge",
		})
		return true, {items = rows}
	`
	resHTML, err := RunProgram(context.Background(), ProgramRequest{Code: htmlCode, TargetURL: "https://example.org"}, ProgramLimits{}, nil)
	if err != nil {
		t.Fatalf("html_select program failed: %v", err)
	}
	rows := resHTML.Collection["items"].([]any)
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %+v", rows)
	}
	r2 := rows[1].(map[string]any)
	r3 := rows[2].(map[string]any)
	if r2["id"] != "2" || r2["badge"] != "" || r3["id"] != "3" || r3["badge"] != "HOT" {
		t.Fatalf("html_select misaligned optional badge field: %+v", rows)
	}
}
