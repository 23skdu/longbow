package main

import (
	"log"
	"math/rand"
	"sort"

	"github.com/apache/arrow-go/v18/arrow/array"
)

// Roadmap P1 (recall gate): bench-tool historically reported QPS only, so a
// fast-but-wrong index (e.g. the TurboQuant dim-0 encoder bug, 8.2% graph
// reachability reporting inflated QPS) passed every perf gate. With -recall,
// the Dense mode also reports brute-force Recall@10, which the Python harness
// gates on (scripts/benchmark/checkpoint.py).
//
// Recall is float32-only for now: the corpus and queries are regenerated
// deterministically (chunk RNG stream seeded per chunk index, query RNG per
// (mode, queryIdx) — the same derivations ingest/search use), so ground truth
// can be recomputed exactly without retaining the ingested corpus. The cost
// is one extra corpus generation plus brute force over at most
// recallMaxQueries queries.

// RecallEnabled is set from -recall (package-level like RunSeed).
var RecallEnabled bool

// BenchScale is the corpus size (-scale), set in main for recall regeneration.
var BenchScale int

const (
	recallMaxQueries  = 50
	recallAtK         = 10
	recallMaxElements = 64_000_000 // corpus elements cap (~256 MB float32)
)

// computeDenseRecallAt10 returns brute-force Recall@10 for the Dense mode, or
// (0, false) when recall does not apply (non-float32 dtype, corpus too large,
// or no usable hits).
func computeDenseRecallAt10(dtype string, dim, queries int, seed int64, hitsByQuery [][]searchHit) (float64, bool) {
	if dtype != "float32" {
		log.Printf("[RECALL] skipping: only float32 supported (dtype=%s)", dtype)
		return 0, false
	}
	n := BenchScale
	if n <= 0 || dim <= 0 || int64(n)*int64(dim) > recallMaxElements {
		log.Printf("[RECALL] skipping: corpus %dx%d exceeds cap or invalid scale", n, dim)
		return 0, false
	}
	corpus := regenerateFloat32Corpus(n, dim, seed)
	if corpus == nil {
		log.Printf("[RECALL] skipping: corpus regeneration failed")
		return 0, false
	}

	// The Dense ticket carries no metric, so the server default (Euclidean)
	// applies; L2-squared ranking is identical to Euclidean ranking.
	state := NewReusableSearchState(dim)
	totalHits, totalSlots := 0, 0
	limit := queries
	if limit > recallMaxQueries {
		limit = recallMaxQueries
	}
	if limit > len(hitsByQuery) {
		limit = len(hitsByQuery)
	}
	for qi := 0; qi < limit; qi++ {
		hits := hitsByQuery[qi]
		if len(hits) == 0 {
			continue
		}
		state.fillQueryVector(dim, "float32", "Dense", qi)
		truth := bruteForceTopK(corpus, n, dim, state.vector[:dim], recallAtK)
		for _, h := range hits {
			if truth[h.ID] {
				totalHits++
			}
		}
		totalSlots += recallAtK
	}
	if totalSlots == 0 {
		return 0, false
	}
	return float64(totalHits) / float64(totalSlots), true
}

// regenerateFloat32Corpus rebuilds the exact ingested corpus by replaying
// ingestGeneratedCorpus's chunk derivations: chunk i uses
// rng(seed + i*10007) over chunkSize=10000 rows. Returns nil on any error or
// shape mismatch (a mismatch means generation drifted from ingest and recall
// would be computed against the wrong corpus — better to skip than lie).
func regenerateFloat32Corpus(n, dim int, seed int64) []float32 {
	chunkSize := 10000
	if n < chunkSize {
		chunkSize = n
	}
	numChunks := (n + chunkSize - 1) / chunkSize
	out := make([]float32, n*dim)
	for idx := 0; idx < numChunks; idx++ {
		offset := idx * chunkSize
		count := chunkSize
		if offset+count > n {
			count = n - offset
		}
		rng := rand.New(rand.NewSource(seed + int64(idx)*10007)) // #nosec G404 -- benchmark data
		rec, _, err := generateRecordBatch(rng, offset, count, dim, "float32", 0)
		if err != nil {
			log.Printf("[RECALL] regeneration chunk %d failed: %v", idx, err)
			return nil
		}
		fsl, ok := rec.Column(1).(*array.FixedSizeList)
		if !ok {
			rec.Release()
			log.Printf("[RECALL] regeneration chunk %d: vector column is %T, want FixedSizeList", idx, rec.Column(1))
			return nil
		}
		vals, ok := fsl.ListValues().(*array.Float32)
		if !ok {
			rec.Release()
			log.Printf("[RECALL] regeneration chunk %d: values are %T, want Float32", idx, fsl.ListValues())
			return nil
		}
		flat := vals.Float32Values()
		if len(flat) != count*dim {
			rec.Release()
			log.Printf("[RECALL] regeneration chunk %d: got %d values, want %d", idx, len(flat), count*dim)
			return nil
		}
		copy(out[offset*dim:], flat)
		rec.Release()
	}
	return out
}

// bruteForceTopK returns the set of corpus ids with smallest L2-squared
// distance to q.
func bruteForceTopK(corpus []float32, n, dim int, q []float32, k int) map[uint64]bool {
	type pair struct {
		id   uint64
		dist float32
	}
	all := make([]pair, n)
	for i := 0; i < n; i++ {
		base := i * dim
		var s float32
		for j := 0; j < dim; j++ {
			d := q[j] - corpus[base+j]
			s += d * d
		}
		all[i] = pair{id: uint64(i), dist: s}
	}
	sort.Slice(all, func(a, b int) bool { return all[a].dist < all[b].dist })
	truth := make(map[uint64]bool, k)
	for i := 0; i < k && i < n; i++ {
		truth[all[i].id] = true
	}
	return truth
}
