package pipeline

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"gorelay/internal/contract"
	"gorelay/internal/evalfixtures"
	"gorelay/internal/knowledge"
)

func buildRealEtcdBenchmarkData() ([]SourceRecord, map[string]*RecordQuery, []SnapshotBlob, *knowledge.LexicalIndex) {
	pages := evalfixtures.EtcdReleasesPages()
	_, schema, _ := contract.NormalizeOutputSchema([]byte(`{
		"entity_keys": ["tag_name"],
		"fields": [
			{"name":"tag_name","type":"string","required":true},
			{"name":"published_at","type":"string","required":true},
			{"name":"prerelease","type":"boolean"},
			{"name":"body","type":"source_text"}
		]
	}`))

	var rows []SourceRecord
	var blobs []SnapshotBlob
	var docs []knowledge.LexicalDocument
	idSeq := uint64(1)
	for pIdx, rawPage := range pages {
		var items []map[string]any
		_ = json.Unmarshal([]byte(rawPage), &items)
		for _, item := range items {
			tag, _ := item["tag_name"].(string)
			pub, _ := item["published_at"].(string)
			body, _ := item["body"].(string)
			pre, _ := item["prerelease"].(bool)
			rec := SanitizeAndProject(map[string]any{
				"tag_name":     tag,
				"published_at": pub,
				"prerelease":   pre,
				"body":         body,
			}, schema)
			snapRef := fmt.Sprintf("snap_%02d_%s", pIdx+1, tag)
			rows = append(rows, SourceRecord{
				ID:          idSeq,
				SourceID:    "etcd_releases",
				SnapshotRef: snapRef,
				PayloadJSON: rec.PayloadJSON,
			})
			idSeq++
		}
	}

	// Expand recorded release bodies cleanly to 200 snapshots for BM25 benchmark scale.
	for round := 0; round < 5; round++ {
		for idx, r := range rows {
			m := decodePayloadMap(r.PayloadJSON)
			tag, _ := m["tag_name"].(string)
			body, _ := m["body"].(string)
			ref := fmt.Sprintf("snap_r%d_%02d", round, idx)
			title := fmt.Sprintf("Release %s snapshot r%d", tag, round)
			text := title + "\n" + body
			blobs = append(blobs, SnapshotBlob{
				SnapshotRef:  ref,
				SourceID:     "etcd_releases",
				Title:        title,
				PlainExcerpt: text,
			})
			docs = append(docs, knowledge.LexicalDocument{
				ID:   ref,
				Text: text,
			})
		}
	}
	// Strip HTML/script noise just once while keeping full realistic length.
	for i := range docs {
		docs[i].Text = strings.TrimSpace(docs[i].Text)
	}

	queries := map[string]*RecordQuery{
		"by_series": {GroupBy: "tag_name", GroupPrefix: 4},
		"latest3":   {Where: []FilterCondition{{Field: "prerelease", Op: "eq", Value: false}}, OrderBy: "-published_at", Limit: 3, Fields: []string{"tag_name", "published_at"}},
		"v374_urls": {Where: []FilterCondition{{Field: "tag_name", Op: "eq", Value: "v3.7.4"}}, ExtractURLs: &URLExtractSpec{Field: "body"}},
	}
	return rows, queries, blobs, knowledge.BuildLexicalIndex(docs)
}

func BenchmarkApplyRecordQueries_DecodePerCall(b *testing.B) {
	rows, queries, _, _ := buildRealEtcdBenchmarkData()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page, err := ApplyRecordQueries(rows, int64(len(rows)), "etcd_releases", 0, DefaultMCPSafetyMaxBytes, DefaultMCPPageSize, "", queries)
		if err != nil || page.Total == 0 {
			b.Fatalf("ApplyRecordQueries failed: %v", err)
		}
	}
}

func BenchmarkApplyRecordQueries_PreDecodedCache(b *testing.B) {
	rows, queries, _, _ := buildRealEtcdBenchmarkData()
	preDecoded := decodeSourceRecords(rows)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page, err := applyDecodedRecordQueries(preDecoded, int64(len(preDecoded)), "etcd_releases", 0, DefaultMCPSafetyMaxBytes, DefaultMCPPageSize, "", queries)
		if err != nil || page.Total == 0 {
			b.Fatalf("applyDecodedRecordQueries failed: %v", err)
		}
	}
}

func BenchmarkBM25_Rebuild200Docs(b *testing.B) {
	_, _, blobs, _ := buildRealEtcdBenchmarkData()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page := RankEvidenceBlobs(blobs, "v3.7.4 CHANGELOG-3.7.md", "", 5, "")
		if page.Total == 0 {
			b.Fatal("expected BM25 hits")
		}
	}
}

func BenchmarkBM25_CachedInverted200Docs(b *testing.B) {
	_, _, blobs, idx := buildRealEtcdBenchmarkData()
	entry := &cachedEvidenceIndex{
		blobs: blobs,
		byRef: func() map[string]SnapshotBlob {
			m := make(map[string]SnapshotBlob, len(blobs))
			for _, bl := range blobs {
				m[bl.SnapshotRef] = bl
			}
			return m
		}(),
		index: idx,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page := rankCachedEvidence(entry, "v3.7.4 CHANGELOG-3.7.md", "", 5, "")
		if page.Total == 0 {
			b.Fatal("expected BM25 hits")
		}
	}
}

func buildRealistic5000BM25Data() ([]SnapshotBlob, *cachedEvidenceIndex, []evalfixtures.EvidenceRecallQuery) {
	docs, queries := evalfixtures.RealisticEvidenceCorpus(5000)
	blobs := make([]SnapshotBlob, 0, len(docs))
	lexDocs := make([]knowledge.LexicalDocument, 0, len(docs))
	byRef := make(map[string]SnapshotBlob, len(docs))
	for _, d := range docs {
		clean := SanitizeText(d.Body)
		if len(clean) > 64*1024 {
			clean = clean[:64*1024]
		}
		bl := SnapshotBlob{
			SnapshotRef:  d.SnapshotRef,
			SourceID:     d.SourceID,
			SourceURL:    d.SourceURL,
			Title:        d.Title,
			PlainExcerpt: clean,
			ByteSize:     int64(d.ByteSize),
		}
		blobs = append(blobs, bl)
		byRef[d.SnapshotRef] = bl
		lexDocs = append(lexDocs, knowledge.LexicalDocument{
			ID:   d.SnapshotRef,
			Text: d.Title + "\n" + clean,
		})
	}
	entry := &cachedEvidenceIndex{
		blobs: blobs,
		byRef: byRef,
		index: knowledge.BuildLexicalIndex(lexDocs),
	}
	return blobs, entry, queries
}

func BenchmarkBM25_Rebuild5000Docs(b *testing.B) {
	blobs, _, queries := buildRealistic5000BM25Data()
	q := queries[0].Query
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page := RankEvidenceBlobs(blobs, q, "", 5, "")
		if page.Total == 0 {
			b.Fatal("expected BM25 hits across 5000 docs")
		}
	}
}

func BenchmarkBM25_ColdBuild5000Docs(b *testing.B) {
	blobs, _, queries := buildRealistic5000BM25Data()
	q := queries[0].Query
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lexDocs := make([]knowledge.LexicalDocument, len(blobs))
		byRef := make(map[string]SnapshotBlob, len(blobs))
		for j, bl := range blobs {
			byRef[bl.SnapshotRef] = bl
			lexDocs[j] = knowledge.LexicalDocument{ID: bl.SnapshotRef, Text: bl.Title + "\n" + bl.PlainExcerpt}
		}
		entry := &cachedEvidenceIndex{blobs: blobs, byRef: byRef, index: knowledge.BuildLexicalIndex(lexDocs)}
		page := rankCachedEvidence(entry, q, "", 5, "")
		if page.Total == 0 {
			b.Fatal("expected BM25 hits on cold 5000 build")
		}
	}
}

func BenchmarkBM25_CachedInverted5000Docs(b *testing.B) {
	_, entry, queries := buildRealistic5000BM25Data()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := queries[i%len(queries)].Query
		page := rankCachedEvidence(entry, q, "", 5, "")
		if page.Total == 0 {
			b.Fatalf("expected cached BM25 hits across 5000 docs for query %q", q)
		}
	}
}

func TestBM25_5000InvertedMatchesLinearExactRank(t *testing.T) {
	blobs, entry, queries := buildRealistic5000BM25Data()
	for _, q := range queries {
		got := rankCachedEvidence(entry, q.Query, "", 5, "")
		want := RankEvidenceBlobs(blobs, q.Query, "", 5, "")
		if got.Total == 0 || len(got.Entries) == 0 {
			t.Fatalf("query %q returned 0 hits", q.Query)
		}
		if len(got.Entries) != len(want.Entries) {
			t.Fatalf("query %q len mismatch: got=%d want=%d", q.Query, len(got.Entries), len(want.Entries))
		}
		for i := range got.Entries {
			if got.Entries[i].SnapshotRef != want.Entries[i].SnapshotRef {
				t.Fatalf("query %q rank[%d] mismatch: got=%s want=%s", q.Query, i, got.Entries[i].SnapshotRef, want.Entries[i].SnapshotRef)
			}
		}
	}
}
