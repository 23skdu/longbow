package bm25

import (
	"math"
	"sort"
	"sync"
	"unsafe"

	"github.com/23skdu/longbow/internal/memory"
	"github.com/23skdu/longbow/internal/metrics"
	"github.com/23skdu/longbow/internal/simd"
)

// PostingsStore abstracts chunked posting-list storage (e.g., index.PackedAdjacency).
type PostingsStore interface {
	EnsureCapacity(nodeID uint32)
	SetNeighbors(id uint32, neighbors []uint32) error
	GetNeighbors(id uint32) ([]uint32, bool)
}

type slicePostingsStore struct {
	lists [][]uint32
}

func newSlicePostingsStore(initialCapacity int) *slicePostingsStore {
	if initialCapacity < 0 {
		initialCapacity = 0
	}
	return &slicePostingsStore{lists: make([][]uint32, initialCapacity)}
}

// EnsureCapacity runs the ensure capacity operation.
func (s *slicePostingsStore) EnsureCapacity(nodeID uint32) {
	if int(nodeID) >= len(s.lists) {
		grow := make([][]uint32, int(nodeID)+1-len(s.lists))
		s.lists = append(s.lists, grow...)
	}
}

// SetNeighbors sets the neighbors.
func (s *slicePostingsStore) SetNeighbors(id uint32, neighbors []uint32) error {
	s.EnsureCapacity(id)
	s.lists[id] = neighbors
	return nil
}

// GetNeighbors returns the neighbors.
func (s *slicePostingsStore) GetNeighbors(id uint32) ([]uint32, bool) {
	if int(id) >= len(s.lists) || len(s.lists[id]) == 0 {
		return nil, false
	}
	return s.lists[id], true
}

// BM25ArenaIndex implements BM25 text indexing using arena-based storage
// for improved cache locality and reduced GC pressure.
type BM25ArenaIndex struct {
	mu sync.RWMutex

	arena        *memory.SlabArena
	tokenArena   *memory.TypedArena[byte]
	postingArena *memory.TypedArena[uint32]

	// Token dictionary: token string -> tokenID
	tokenDict   map[string]uint32
	nextTokenID uint32

	// Inverted index: tokenID -> sorted posting list (docIDs)
	postings PostingsStore
	// Parallel arena-backed term frequency slices per tokenID (aligned with postings)
	postingTFs []memory.SliceRef

	// Fallback term frequencies map when arena is full: (docID << 32 | tokenID) -> frequency
	termFreqs map[uint64]uint32

	// Document frequencies: tokenID -> DF
	docFreqs []uint32

	// Document lengths for normalization
	docLengths   []uint32
	totalDocs    uint32
	avgDocLength float64

	// BM25 parameters
	k1 float64
	b  float64
}

// NewBM25ArenaIndex creates a new arena-based BM25 index.
func NewBM25ArenaIndex(arena *memory.SlabArena, initialCapacity int) *BM25ArenaIndex {
	return NewBM25ArenaIndexWithStore(arena, initialCapacity, newSlicePostingsStore(initialCapacity))
}

// NewBM25ArenaIndexWithStore creates a BM25ArenaIndex backed by a caller-supplied PostingsStore.
func NewBM25ArenaIndexWithStore(arena *memory.SlabArena, initialCapacity int, store PostingsStore) *BM25ArenaIndex {
	if store == nil {
		store = newSlicePostingsStore(initialCapacity)
	}
	return &BM25ArenaIndex{
		arena:        arena,
		tokenArena:   memory.NewTypedArena[byte](arena),
		postingArena: memory.NewTypedArena[uint32](arena),
		tokenDict:    make(map[string]uint32),
		nextTokenID:  1, // Start from 1, 0 is reserved
		postings:     store,
		postingTFs:   make([]memory.SliceRef, 0, 1000),
		termFreqs:    make(map[uint64]uint32),
		docFreqs:     make([]uint32, 0, 1000),
		docLengths:   make([]uint32, 0, initialCapacity),
		k1:           1.2,
		b:            0.75,
	}
}

// SetBM25Params updates k1/b for subsequent searches (TuneBM25 path).
// Previously the arena kept construction-time k1=1.2/b=0.75 forever and
// tuning only reached the advanced-text engine. Invalid values (k1<0,
// b outside [0,1]) are ignored defensively; callers validate first.
func (idx *BM25ArenaIndex) SetBM25Params(k1, b float64) {
	if k1 < 0 || b < 0 || b > 1 {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.k1 = k1
	idx.b = b
}

// BM25ArenaDocument is a pre-tokenised document ready for bulk insertion.
type BM25ArenaDocument struct {
	ID     uint32
	Tokens []string
}

// IndexDocument indexes a document with its tokens
func (idx *BM25ArenaIndex) IndexDocument(docID uint32, tokens []string) error {
	return idx.IndexDocuments([]BM25ArenaDocument{{ID: docID, Tokens: tokens}})
}

// IndexDocuments indexes a group of documents under a single lock acquisition.
//
// IndexDocument takes idx.mu and re-enters the global write lock for every
// document, so a batch of D documents serialised D times against every reader
// of the index. Batching collapses that to one acquisition, and the posting
// list updates for the whole group are then visible together - which also
// means a reader can never observe a half-applied batch.
func (idx *BM25ArenaIndex) IndexDocuments(docs []BM25ArenaDocument) error {
	if len(docs) == 0 {
		return nil
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	var tokenTotal float64

	for _, doc := range docs {
		if len(doc.Tokens) == 0 {
			continue
		}

		// Ensure docLengths array is large enough
		for uint32(len(idx.docLengths)) <= doc.ID { // #nosec G115
			idx.docLengths = append(idx.docLengths, 0)
		}

		// Count term frequencies for this document
		localTF := make(map[uint32]uint32, len(doc.Tokens))
		for _, token := range doc.Tokens {
			tokenID := idx.getOrCreateTokenID(token)
			localTF[tokenID]++
		}

		// Update document length
		idx.docLengths[doc.ID] = uint32(len(doc.Tokens)) // #nosec G115
		idx.totalDocs++
		idx.avgDocLength = (idx.avgDocLength*float64(idx.totalDocs-1) + float64(len(doc.Tokens))) / float64(idx.totalDocs)

		// Update term frequencies and sorted posting lists in arena
		for tokenID, freq := range localTF {
			key := (uint64(doc.ID) << 32) | uint64(tokenID)
			idx.termFreqs[key] = freq

			idx.ensureDocFreqCapacity(tokenID)
			postings, exists := idx.postings.GetNeighbors(tokenID)
			if !exists {
				postings = nil
			}
			var existingTFs []uint32
			if int(tokenID) < len(idx.postingTFs) && idx.postingTFs[tokenID].Len > 0 {
				existingTFs = idx.postingArena.Get(idx.postingTFs[tokenID])
			}

			pos := sort.Search(len(postings), func(i int) bool { return postings[i] >= doc.ID })
			if pos < len(postings) && postings[pos] == doc.ID {
				if pos < len(existingTFs) {
					existingTFs[pos] = freq
				}
				continue
			}

			newLen := len(postings) + 1
			newPostings := make([]uint32, newLen)
			copy(newPostings[:pos], postings[:pos])
			newPostings[pos] = doc.ID
			copy(newPostings[pos+1:], postings[pos:])

			idx.postings.EnsureCapacity(tokenID)
			_ = idx.postings.SetNeighbors(tokenID, newPostings)

			if tfRef, err := idx.postingArena.AllocSlice(newLen); err == nil {
				newTFs := idx.postingArena.Get(tfRef)
				if len(existingTFs) == len(postings) {
					copy(newTFs[:pos], existingTFs[:pos])
					copy(newTFs[pos+1:], existingTFs[pos:])
				} else {
					for i, pid := range newPostings {
						if i == pos {
							continue
						}
						newTFs[i] = idx.termFreqs[(uint64(pid)<<32)|uint64(tokenID)]
					}
				}
				newTFs[pos] = freq
				idx.postingTFs[tokenID] = tfRef
			}

			idx.docFreqs[tokenID]++
		}

		tokenTotal += float64(len(doc.Tokens))
	}

	// Update metrics
	metrics.HybridBM25TokensTotal.WithLabelValues("default").Add(tokenTotal)
	// Note: arena size tracking would need arena.Size() method

	return nil
}

// getOrCreateTokenID gets or creates a token ID
func (idx *BM25ArenaIndex) getOrCreateTokenID(token string) uint32 {
	if tokenID, exists := idx.tokenDict[token]; exists {
		return tokenID
	}

	var strKey string
	ref, err := idx.tokenArena.AllocSlice(len(token))
	if err == nil {
		bytes := idx.tokenArena.Get(ref)
		copy(bytes, token)
		if len(bytes) > 0 {
			// #nosec G103
			strKey = unsafe.String(&bytes[0], len(bytes))
		}
	} else {
		strKey = token
	}

	tokenID := idx.nextTokenID
	idx.nextTokenID++
	idx.tokenDict[strKey] = tokenID
	return tokenID
}

// ensureDocFreqCapacity ensures docFreqs and postingTFs arrays are large enough
func (idx *BM25ArenaIndex) ensureDocFreqCapacity(tokenID uint32) {
	for uint32(len(idx.docFreqs)) <= tokenID { // #nosec G115
		idx.docFreqs = append(idx.docFreqs, 0)
	}
	for uint32(len(idx.postingTFs)) <= tokenID { // #nosec G115
		idx.postingTFs = append(idx.postingTFs, memory.SliceRef{})
	}
}

// GetTokenID returns the token ID for a given token
func (idx *BM25ArenaIndex) GetTokenID(token string) (uint32, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	tokenID, exists := idx.tokenDict[token]
	return tokenID, exists
}

// GetPostingList returns the posting list for a token ID
func (idx *BM25ArenaIndex) GetPostingList(tokenID uint32) ([]uint32, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	return idx.postings.GetNeighbors(tokenID)
}

// GetTermFrequency returns the term frequency for a document and token
func (idx *BM25ArenaIndex) GetTermFrequency(docID, tokenID uint32) uint32 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	return idx.getTermFrequencyLocked(docID, tokenID)
}

func (idx *BM25ArenaIndex) getTermFrequencyLocked(docID, tokenID uint32) uint32 {
	if int(tokenID) < len(idx.postingTFs) && idx.postingTFs[tokenID].Len > 0 {
		if postings, ok := idx.postings.GetNeighbors(tokenID); ok {
			pos := sort.Search(len(postings), func(i int) bool { return postings[i] >= docID })
			if pos < len(postings) && postings[pos] == docID {
				tfs := idx.postingArena.Get(idx.postingTFs[tokenID])
				if pos < len(tfs) {
					return tfs[pos]
				}
			}
		}
	}
	key := (uint64(docID) << 32) | uint64(tokenID)
	return idx.termFreqs[key]
}

// GetDocumentFrequency returns the document frequency for a token
func (idx *BM25ArenaIndex) GetDocumentFrequency(tokenID uint32) uint32 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if int(tokenID) >= len(idx.docFreqs) {
		return 0
	}
	return idx.docFreqs[tokenID]
}

// Score computes BM25 scores for documents given a query
func (idx *BM25ArenaIndex) Score(query []string, docIDs []uint32) map[uint32]float32 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if len(docIDs) == 0 || len(query) == 0 {
		return nil
	}

	// 1. Pre-calculate IDFs for each query token
	type tokenStats struct {
		id  uint32
		idf float64
	}
	queryStats := make([]tokenStats, 0, len(query))
	for _, token := range query {
		if tokenID, exists := idx.tokenDict[token]; exists {
			df := float64(idx.docFreqs[tokenID])
			if df > 0 {
				// BM25 IDF formula: log((N - df + 0.5) / (df + 0.5) + 1.0)
				idf := math.Log((float64(idx.totalDocs)-df+0.5)/(df+0.5) + 1.0)
				queryStats = append(queryStats, tokenStats{id: tokenID, idf: idf})
			}
		}
	}

	if len(queryStats) == 0 {
		return nil
	}

	scores := make(map[uint32]float32, len(docIDs))
	avgDL := idx.avgDocLength
	if avgDL == 0 {
		avgDL = 1.0
	}

	// 2. Compute BM25 score across documents using SIMD BM25ScoreBatch per query token
	validDocs := make([]uint32, 0, len(docIDs))
	for _, docID := range docIDs {
		if int(docID) < len(idx.docLengths) {
			validDocs = append(validDocs, docID)
		}
	}
	if len(validDocs) == 0 {
		return scores
	}

	batchTFs := make([]int, 0, len(validDocs))
	batchLens := make([]int, 0, len(validDocs))
	matchedDocs := make([]uint32, 0, len(validDocs))
	avgDL32 := float32(avgDL)
	k132 := float32(idx.k1)
	b32 := float32(idx.b)

	for _, ts := range queryStats {
		batchTFs = batchTFs[:0]
		batchLens = batchLens[:0]
		matchedDocs = matchedDocs[:0]
		for _, docID := range validDocs {
			tf := idx.getTermFrequencyLocked(docID, ts.id)
			if tf > 0 {
				matchedDocs = append(matchedDocs, docID)
				batchTFs = append(batchTFs, int(tf))
				batchLens = append(batchLens, int(idx.docLengths[docID]))
			}
		}
		if len(matchedDocs) == 0 {
			continue
		}
		termScores := simd.BM25ScoreBatch(batchTFs, batchLens, avgDL32, float32(ts.idf), k132, b32)
		for i, docID := range matchedDocs {
			if i < len(termScores) && termScores[i] > 0 {
				scores[docID] += termScores[i]
			}
		}
	}

	return scores
}

// TokenCount returns the number of unique tokens
func (idx *BM25ArenaIndex) TokenCount() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	return len(idx.tokenDict)
}

// DocumentCount returns the number of indexed documents
func (idx *BM25ArenaIndex) DocumentCount() uint32 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	return idx.totalDocs
}

// Close releases resources associated with the index
func (idx *BM25ArenaIndex) Close() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if rel, ok := idx.postings.(interface{ Release() }); ok {
		rel.Release()
	}
	idx.postings = nil

	if idx.arena != nil {
		idx.arena.Release()
		idx.arena = nil
	}
	idx.tokenDict = nil
	idx.termFreqs = nil
	idx.docFreqs = nil
	idx.docLengths = nil
	return nil
}
