package pipeline

import (
	"context"
	"strings"
	"testing"
	"time"

	"gorelay/internal/testdb"
)

func TestRenderCaptureBodyPreservesLinksAndRendersFeeds(t *testing.T) {
	// 1. HTML list page keeps clickable Markdown links resolved against FinalURL.
	html := `<html><body><main><h1>Engineering Blog</h1><ul><li><a href="/blog/go1.26">Go 1.26 Released</a> — Feb 2026</li><li><a href="https://example.org/notes">Release Notes</a></li><li><a href="javascript:void(0)">Ignore JS</a></li></ul></main></body></html>`
	md, format := RenderCaptureBody(html, CaptureEvent{
		URL:         "https://blog.example.com/blog/",
		FinalURL:    "https://blog.example.com/blog/",
		ContentType: "text/html; charset=utf-8",
	})
	if format != "markdown" {
		t.Fatalf("expected markdown format, got %q", format)
	}
	if !strings.Contains(md, "[Go 1.26 Released](https://blog.example.com/blog/go1.26)") ||
		!strings.Contains(md, "[Release Notes](https://example.org/notes)") ||
		strings.Contains(md, "javascript:") {
		t.Fatalf("expected resolved Markdown links without javascript URLs, got:\n%s", md)
	}

	// 2. Standard Atom feed renders natively into Markdown entries with links & dates.
	atom := `<?xml version="1.0" encoding="utf-8"?><feed xmlns="http://www.w3.org/2005/Atom"><title>Lang Blog</title><entry><title>Atom Post One</title><link rel="alternate" href="/posts/one"/><published>2026-10-01T00:00:00Z</published><summary>&lt;p&gt;Summary &lt;b&gt;body&lt;/b&gt;.&lt;/p&gt;</summary></entry></feed>`
	atomMD, atomFmt := RenderCaptureBody(atom, CaptureEvent{
		FinalURL:    "https://lang.example.com/feed.atom",
		ContentType: "application/atom+xml",
	})
	if atomFmt != "markdown" || !strings.Contains(atomMD, "# Lang Blog") ||
		!strings.Contains(atomMD, "[Atom Post One](https://lang.example.com/posts/one) (2026-10-01T00:00:00Z)") ||
		!strings.Contains(atomMD, "Summary body.") {
		t.Fatalf("unexpected Atom markdown render: fmt=%q md=\n%s", atomFmt, atomMD)
	}

	// 3. Standard RSS 2.0 feed renders natively into Markdown entries.
	rss := `<?xml version="1.0"?><rss version="2.0"><channel><title>News RSS</title><item><title>RSS Item A</title><link>https://news.example.com/a</link><pubDate>Mon, 12 Oct 2026 08:00:00 GMT</pubDate><description>Plain description.</description></item></channel></rss>`
	rssMD, rssFmt := RenderCaptureBody(rss, CaptureEvent{
		FinalURL:    "https://news.example.com/rss.xml",
		ContentType: "application/octet-stream",
	})
	if rssFmt != "markdown" || !strings.Contains(rssMD, "[RSS Item A](https://news.example.com/a)") {
		t.Fatalf("unexpected RSS markdown render: fmt=%q md=\n%s", rssFmt, rssMD)
	}
}

func TestProjectJobViewPerRowCaptureRefAndPostLimitCaptureRefs(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	store := NewStore(db, t.TempDir())
	ctx := context.Background()

	// Page 1 rows (cap_page1) + Page 2 rows (cap_page2).
	for i := 1; i <= 4; i++ {
		ref := "cap_page1"
		if i > 2 {
			ref = "cap_page2"
		}
		rec := SourceRecord{
			SourceID:    "multi_page_src",
			EntityKey:   string(rune('a' + i)),
			PayloadJSON: `{"idx":` + string(rune('0'+i)) + `,"name":"row"}`,
			SnapshotRef: ref,
			JobID:       99,
			FetchedAt:   time.Now().UTC(),
		}
		if err := db.Create(&rec).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&JobRecordHit{JobID: 99, RecordID: rec.ID, Seq: i, SnapshotRef: ref}).Error; err != nil {
			t.Fatal(err)
		}
	}

	view, err := store.ProjectJobView(ctx, "multi_page_src", 99, RecordQuery{OrderBy: "idx asc", Limit: 2}, []string{"idx", "name"})
	if err != nil {
		t.Fatal(err)
	}
	// Limit=2 only touches Page 1 rows, so top-level CaptureRefs must NOT include cap_page2.
	if len(view.CaptureRefs) != 1 || view.CaptureRefs[0] != "cap_page1" {
		t.Fatalf("expected post-limit capture_refs=[cap_page1], got %v", view.CaptureRefs)
	}
	preview := view.Preview(0, len(view.Rows), 200)
	if len(preview) != 2 || preview[0]["_capture_ref"] != "cap_page1" || preview[1]["_capture_ref"] != "cap_page1" {
		t.Fatalf("expected per-row _capture_ref on preview rows, got %+v", preview)
	}
	// CSV export must stay strictly aligned to declared Columns (no _capture_ref column leak).
	csvBody, err := view.CSV()
	if err != nil || strings.Contains(csvBody, "_capture_ref") {
		t.Fatalf("CSV export leaked internal column: err=%v body=%q", err, csvBody)
	}
}
