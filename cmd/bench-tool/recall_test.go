package main

import (
	"testing"
)

// TestComputeDenseRecall_PerfectAndBrokenHits pins the recall wiring:
// fabricated perfect hits must score exactly 1.0, and fabricated wrong hits
// must score below 1.0. Uses BenchScale inside the regeneration cap and a
// small dim so the test stays fast.
func TestComputeDenseRecall_PerfectAndBrokenHits(t *testing.T) {
	const (
		n    = 2_000
		dim  = 16
		seed = int64(42)
	)
	BenchScale = n
	defer func() { BenchScale = 0 }()

	corpus := regenerateFloat32Corpus(n, dim, seed)
	if corpus == nil {
		t.Fatal("float32 corpus regeneration returned nil")
	}
	// Determinism: regeneration must be exact, or recall compares against the
	// wrong corpus (the chunk-RNG derivation is the contract).
	again := regenerateFloat32Corpus(n, dim, seed)
	for i := range corpus {
		if corpus[i] != again[i] {
			t.Fatalf("regeneration not deterministic at element %d", i)
		}
	}

	state := NewReusableSearchState(dim)
	const queries = 5
	perfect := make([][]searchHit, queries)
	broken := make([][]searchHit, queries)
	for qi := 0; qi < queries; qi++ {
		state.fillQueryVector(dim, "float32", "Dense", qi)
		truth := bruteForceTopK(corpus, n, dim, state.vector[:dim], recallAtK)
		for id := range truth {
			perfect[qi] = append(perfect[qi], searchHit{ID: id})
		}
		// Wrong hits: ids guaranteed outside the truth set.
		for id := uint64(0); len(broken[qi]) < recallAtK; id++ {
			if !truth[id] {
				broken[qi] = append(broken[qi], searchHit{ID: id})
			}
		}
	}

	recall, ok := computeDenseRecallAt10("float32", dim, queries, seed, perfect)
	if !ok {
		t.Fatal("recall not computed for perfect hits")
	}
	if recall != 1.0 {
		t.Fatalf("perfect hits recall = %v, want 1.0", recall)
	}

	recall, ok = computeDenseRecallAt10("float32", dim, queries, seed, broken)
	if !ok {
		t.Fatal("recall not computed for broken hits")
	}
	if recall >= 1.0 {
		t.Fatalf("broken hits recall = %v, want < 1.0", recall)
	}

	// Non-float32 must skip (return ok=false), never fabricate a number.
	if _, ok := computeDenseRecallAt10("int8", dim, queries, seed, perfect); ok {
		t.Fatal("recall computed for non-float32 dtype")
	}
}
