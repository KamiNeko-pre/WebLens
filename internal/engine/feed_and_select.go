package engine

import (
	"encoding/xml"
	"strings"

	"github.com/PuerkitoBio/goquery"
	lua "github.com/yuin/gopher-lua"
)

type luaRSSDocument struct {
	Channel struct {
		Items []luaRSSItem `xml:"item"`
	} `xml:"channel"`
}

type luaRSSItem struct {
	Title       string   `xml:"title"`
	Link        string   `xml:"link"`
	GUID        string   `xml:"guid"`
	PubDate     string   `xml:"pubDate"`
	Updated     string   `xml:"updated"`
	Description string   `xml:"description"`
	Author      string   `xml:"author"`
	Creator     string   `xml:"creator"`
	Categories  []string `xml:"category"`
}

type luaAtomDocument struct {
	Entries []luaAtomEntry `xml:"entry"`
}

type luaAtomEntry struct {
	ID        string `xml:"id"`
	Title     string `xml:"title"`
	Links     []struct {
		Rel  string `xml:"rel,attr"`
		Href string `xml:"href,attr"`
	} `xml:"link"`
	Published string `xml:"published"`
	Updated   string `xml:"updated"`
	Summary   string `xml:"summary"`
	Content   string `xml:"content"`
	Author    struct {
		Name string `xml:"name"`
	} `xml:"author"`
	Categories []struct {
		Term  string `xml:"term,attr"`
		Label string `xml:"label,attr"`
	} `xml:"category"`
}

// FeedParse parses RSS 2.0 or Atom 1.0 XML into a Lua array of normalized entry tables
// ({id, title, link, published, summary, author, categories}) so Lua connectors
// never need fragile regexes to extract feeds.
func FeedParse(L *lua.LState) int {
	return (*domCache)(nil).feedParse(L)
}

func (d *domCache) feedParse(L *lua.LState) int {
	orig := L.CheckString(1)
	raw := strings.TrimSpace(orig)
	if raw == "" {
		L.Push(L.NewTable())
		return 1
	}
	srcURL := d.sourceURL(orig)
	if srcURL == "" && raw != orig {
		srcURL = d.sourceURL(raw)
	}

	out := L.NewTable()
	var rss luaRSSDocument
	if err := xml.Unmarshal([]byte(raw), &rss); err == nil && len(rss.Channel.Items) > 0 {
		for _, item := range rss.Channel.Items {
			row := L.NewTable()
			id := strings.TrimSpace(item.GUID)
			if id == "" {
				id = strings.TrimSpace(item.Link)
			}
			pub := strings.TrimSpace(item.PubDate)
			if pub == "" {
				pub = strings.TrimSpace(item.Updated)
			}
			author := strings.TrimSpace(item.Creator)
			if author == "" {
				author = strings.TrimSpace(item.Author)
			}
			row.RawSetString("id", lua.LString(id))
			row.RawSetString("title", lua.LString(strings.Join(strings.Fields(item.Title), " ")))
			row.RawSetString("link", lua.LString(strings.TrimSpace(item.Link)))
			row.RawSetString("published", lua.LString(pub))
			row.RawSetString("summary", lua.LString(strings.TrimSpace(item.Description)))
			row.RawSetString("author", lua.LString(author))
			cats := L.NewTable()
			for _, c := range item.Categories {
				if trimmed := strings.TrimSpace(c); trimmed != "" {
					cats.Append(lua.LString(trimmed))
				}
			}
			row.RawSetString("categories", cats)
			if srcURL != "" {
				row.RawSetString("_evidence_url", lua.LString(srcURL))
			}
			out.Append(row)
		}
		L.Push(out)
		return 1
	}

	var atom luaAtomDocument
	if err := xml.Unmarshal([]byte(raw), &atom); err == nil && len(atom.Entries) > 0 {
		for _, entry := range atom.Entries {
			row := L.NewTable()
			link := ""
			for _, lk := range entry.Links {
				if lk.Href != "" && (lk.Rel == "" || lk.Rel == "alternate") {
					link = strings.TrimSpace(lk.Href)
					break
				}
			}
			if link == "" && len(entry.Links) > 0 {
				link = strings.TrimSpace(entry.Links[0].Href)
			}
			pub := strings.TrimSpace(entry.Published)
			if pub == "" {
				pub = strings.TrimSpace(entry.Updated)
			}
			summary := strings.TrimSpace(entry.Summary)
			if summary == "" {
				summary = strings.TrimSpace(entry.Content)
			}
			row.RawSetString("id", lua.LString(strings.TrimSpace(entry.ID)))
			row.RawSetString("title", lua.LString(strings.Join(strings.Fields(entry.Title), " ")))
			row.RawSetString("link", lua.LString(link))
			row.RawSetString("published", lua.LString(pub))
			row.RawSetString("summary", lua.LString(summary))
			row.RawSetString("author", lua.LString(strings.TrimSpace(entry.Author.Name)))
			cats := L.NewTable()
			for _, c := range entry.Categories {
				val := strings.TrimSpace(c.Term)
				if val == "" {
					val = strings.TrimSpace(c.Label)
				}
				if val != "" {
					cats.Append(lua.LString(val))
				}
			}
			row.RawSetString("categories", cats)
			if srcURL != "" {
				row.RawSetString("_evidence_url", lua.LString(srcURL))
			}
			out.Append(row)
		}
		L.Push(out)
		return 1
	}

	L.Push(lua.LNil)
	L.Push(lua.LString("input is not a valid RSS 2.0 or Atom 1.0 feed"))
	return 2
}

// htmlSelect extracts structured per-container rows scoped inside each element
// matched by itemCSS, eliminating parallel-array misalignment when optional fields
// are missing on some cards or table rows.
// Field spec format: "css" (trimmed text), "css@attr" (attribute on sub-node),
// "@attr" (attribute on container), or "" (trimmed text of container).
func (d *domCache) htmlSelect(L *lua.LState) int {
	rawHTML := L.CheckString(1)
	itemCSS := strings.TrimSpace(L.CheckString(2))
	specTbl := L.CheckTable(3)
	if itemCSS == "" {
		L.Push(lua.LNil)
		L.Push(lua.LString("item selector is required"))
		return 2
	}
	doc, err := d.document(rawHTML)
	if err != nil {
		return pushLuaError(L, err)
	}
	type fieldRule struct {
		name string
		sel  string
		attr string
	}
	var rules []fieldRule
	specTbl.ForEach(func(k, v lua.LValue) {
		ks, ok := k.(lua.LString)
		if !ok || strings.TrimSpace(string(ks)) == "" {
			return
		}
		spec := strings.TrimSpace(v.String())
		sel, attr := spec, ""
		if idx := strings.LastIndex(spec, "@"); idx >= 0 {
			sel = strings.TrimSpace(spec[:idx])
			attr = strings.TrimSpace(spec[idx+1:])
		}
		rules = append(rules, fieldRule{name: string(ks), sel: sel, attr: attr})
	})

	srcURL := d.sourceURL(rawHTML)
	out := L.NewTable()
	doc.Find(itemCSS).Each(func(_ int, item *goquery.Selection) {
		row := L.NewTable()
		for _, r := range rules {
			target := item
			if r.sel != "" {
				target = item.Find(r.sel).First()
			}
			if target.Length() == 0 {
				row.RawSetString(r.name, lua.LString(""))
				continue
			}
			if r.attr != "" {
				val, _ := target.Attr(r.attr)
				row.RawSetString(r.name, lua.LString(strings.TrimSpace(val)))
			} else {
				row.RawSetString(r.name, lua.LString(strings.Join(strings.Fields(target.Text()), " ")))
			}
		}
		if srcURL != "" {
			row.RawSetString("_evidence_url", lua.LString(srcURL))
		}
		out.Append(row)
	})
	L.Push(out)
	return 1
}
