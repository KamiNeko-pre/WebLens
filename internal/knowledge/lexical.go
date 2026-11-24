package knowledge

import (
	"math"
	"sort"
	"strings"
	"unicode"
)

const LexicalTokenizerVersion = "unicode-identifier-components-v1"

// Evidence represents an attributed factual excerpt backed by an archived snapshot.
type Evidence struct {
	ID          string `json:"id"`
	DocID       string `json:"doc_id"`
	Title       string `json:"title"`
	URL         string `json:"url"`
	Text        string `json:"text"`
	SourceID    string `json:"source_id"`
	SnapshotRef string `json:"snapshot_ref,omitempty"`
}

type EvidenceSnapshot struct {
	Evidence
	Current      bool `json:"current"`
	SourceActive bool `json:"source_active"`
}

type LexicalDocument struct {
	ID   string
	Text string
}

type LexicalHit struct {
	ID    string
	Score float64
}

type indexedDoc struct {
	id     string
	length int
}

type docPosting struct {
	docIdx int
	tf     int
}

// LexicalIndex is an immutable in-memory BM25 inverted index over archived text passages.
type LexicalIndex struct {
	docs     []indexedDoc
	df       map[string]int
	postings map[string][]docPosting
	average  float64
}

func LexicalTerms(text string) []string {
	var out []string
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("._-/@", r)
	})
	for _, word := range words {
		word = strings.Trim(word, "._-/@")
		if word == "" {
			continue
		}
		out = append(out, word)
		parts := strings.FieldsFunc(word, func(r rune) bool { return strings.ContainsRune("._-/@", r) })
		if len(parts) > 1 {
			out = append(out, parts...)
		}
		var han []rune
		for _, r := range word {
			if unicode.Is(unicode.Han, r) {
				han = append(han, r)
			} else {
				han = nil
			}
			if len(han) >= 2 {
				out = append(out, string(han[len(han)-2:]))
			}
		}
	}
	return out
}

func BuildLexicalIndex(docs []LexicalDocument) *LexicalIndex {
	index := &LexicalIndex{
		docs:     make([]indexedDoc, 0, len(docs)),
		df:       map[string]int{},
		postings: map[string][]docPosting{},
	}
	for _, input := range docs {
		terms := LexicalTerms(input.Text)
		tfMap := make(map[string]int, len(terms))
		for _, term := range terms {
			tfMap[term]++
		}
		docIdx := len(index.docs)
		for term, tf := range tfMap {
			index.df[term]++
			index.postings[term] = append(index.postings[term], docPosting{docIdx: docIdx, tf: tf})
		}
		index.average += float64(len(terms))
		index.docs = append(index.docs, indexedDoc{id: input.ID, length: len(terms)})
	}
	if len(index.docs) > 0 {
		index.average /= float64(len(index.docs))
	}
	return index
}

func (index *LexicalIndex) Search(query string, limit int) []LexicalHit {
	if index == nil || index.average == 0 || len(index.docs) == 0 || limit <= 0 {
		return nil
	}
	queryTerms := map[string]struct{}{}
	for _, term := range LexicalTerms(query) {
		queryTerms[term] = struct{}{}
	}
	if len(queryTerms) == 0 {
		return nil
	}
	const k1, b = 1.2, 0.75
	n := float64(len(index.docs))
	scores := make(map[int]float64)
	for term := range queryTerms {
		list := index.postings[term]
		if len(list) == 0 {
			continue
		}
		df := float64(index.df[term])
		idf := math.Log(1 + (n-df+0.5)/(df+0.5))
		for _, p := range list {
			docLen := float64(index.docs[p.docIdx].length)
			tf := float64(p.tf)
			scores[p.docIdx] += idf * tf * (k1 + 1) / (tf + k1*(1-b+b*docLen/index.average))
		}
	}
	if len(scores) == 0 {
		return nil
	}
	hits := make([]LexicalHit, 0, len(scores))
	for docIdx, score := range scores {
		hits = append(hits, LexicalHit{ID: index.docs[docIdx].id, Score: score})
	}
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Score == hits[j].Score {
			return hits[i].ID < hits[j].ID
		}
		return hits[i].Score > hits[j].Score
	})
	if len(hits) > limit {
		return hits[:limit]
	}
	return hits
}
