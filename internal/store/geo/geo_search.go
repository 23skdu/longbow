package geo

import (
	"container/heap"
	"container/list"
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"

	"time"

	lbcore "github.com/23skdu/longbow/internal/core"
	gputypes "github.com/23skdu/longbow/internal/gpu/types"
	"github.com/23skdu/longbow/internal/metrics"
	"github.com/23skdu/longbow/internal/simd"
	internalcore "github.com/23skdu/longbow/internal/store/index"
	lbtypes "github.com/23skdu/longbow/internal/store/types"
	"github.com/RoaringBitmap/roaring/v2"
)

// GeoPoint represents a geographic location with latitude and longitude.
type GeoPoint = lbcore.GeoPoint

var (
	geoFloat32Pool = sync.Pool{
		New: func() any {
			return make([]float32, 0, 1024)
		},
	}
	geoPointPool = sync.Pool{
		New: func() any {
			return make([]lbcore.GeoPoint, 0, 1024)
		},
	}
	geoScoredResultPool = sync.Pool{
		New: func() any {
			return make([]scoredResult, 0, 1024)
		},
	}
	geoCandidatePool = sync.Pool{
		New: func() any {
			s := make([]*GeoIndexedVector, 0, 512)
			return &s
		},
	}
)

// GeoBoundingBox defines a rectangular geographic area.
type GeoBoundingBox = lbtypes.GeoBoundingBox

// GeoPolygon represents a sequence of GeoPoints forming a closed area.
type GeoPolygon []GeoPoint

// scoredResult is the pooled intermediate of HybridSearch.
type scoredResult struct {
	id    uint64
	score float64
}

// GeoDistanceType defines the method used for distance calculations.
type GeoDistanceType string

const (
	// GeoDistanceHaversine uses the spherical law of cosines for great-circle distance.
	GeoDistanceHaversine GeoDistanceType = "haversine"
	// GeoDistanceEuclidean uses planar distance (suitable for small areas).
	GeoDistanceEuclidean GeoDistanceType = "euclidean"
	// GeoDistanceApproximate uses a faster, less accurate distance calculation.
	GeoDistanceApproximate GeoDistanceType = "approximate"
)

// GeoSearchConfig holds configuration for geospatial indexing and search.
type GeoSearchConfig struct {
	DistanceType GeoDistanceType
	EarthRadius  float64
	IndexType    string
}

const (
	// GeoIndexTypeMorton selects the linear Morton-coded spatial grid. It is
	// opt-in: inserts are ~2.3x faster and allocation-free, but its fixed
	// resolution is non-adaptive, so measured queries are 17% (selective box)
	// to 40% (global box) slower than the quadtree. Select it where the write
	// path dominates; see NewMortonGridWithResolution to tune cell size.
	GeoIndexTypeMorton = "morton"
	// GeoIndexTypeQuadtree selects the recursive quadtree, the default index
	// type, because it currently wins on query latency.
	GeoIndexTypeQuadtree = "quadtree"
	// defaultQuadtreeCapacity is the bucket size of the root quadtree node.
	defaultQuadtreeCapacity = 4
)

// GeoPointIndex is the spatial index contract shared by Quadtree and MortonGrid.
type GeoPointIndex interface {
	Insert(vec *GeoIndexedVector) bool
	Contains(point GeoPoint) bool
	QueryBox(box GeoBoundingBox) []*GeoIndexedVector
	QueryBoxAppend(box GeoBoundingBox, results *[]*GeoIndexedVector)
	QueryBoxBitmap(box GeoBoundingBox, bm *roaring.Bitmap)
	QueryRadius(center GeoPoint, radiusKm float64, results *[]*GeoIndexedVector)
	QueryRadiusPruned(center GeoPoint, radiusKm float64, results *[]*GeoIndexedVector)
}

// geoIndexHandle boxes a spatial index so it can be published through an
// atomic.Pointer. The wrapped index is immutable once the handle is stored.
type geoIndexHandle struct {
	index GeoPointIndex
}

// newGeoIndexHandle boxes a spatial index for atomic publication.
func newGeoIndexHandle(index GeoPointIndex) *geoIndexHandle {
	return &geoIndexHandle{index: index}
}

// geoWorldBounds returns the bounds covering the whole globe.
func geoWorldBounds() GeoBoundingBox {
	return GeoBoundingBox{MinLat: -90, MaxLat: 90, MinLon: -180, MaxLon: 180}
}

// newGeoPointIndex builds the spatial index selected by indexType. The default
// is the quadtree; the Morton grid is opt-in via GeoIndexTypeMorton. capacity is
// the root node capacity of the quadtree; the Morton grid is sized from it only
// as an entry-count hint.
func newGeoPointIndex(indexType, datasetName string, capacity int) GeoPointIndex {
	if indexType == GeoIndexTypeMorton {
		if capacity <= 0 {
			capacity = mortonDefaultCapacity
		}
		return NewMortonGrid(geoWorldBounds(), capacity, datasetName)
	}
	return NewQuadtree(geoWorldBounds(), capacity, datasetName)
}

// GeoIndexedVector pairs a vector with its geographic location.
type GeoIndexedVector struct {
	ID        uint64
	Vector    []float32
	GeoPoint  GeoPoint
	Timestamp int64
	Metadata  []byte
}

// geoResultCache is a small LRU cache of SearchRadius results keyed by the
// query (center, radius, k). It is invalidated (replaced) whenever the index
// mutates, so stale results can never be served.
type geoResultCache struct {
	mu    sync.Mutex
	cap   int
	list  *list.List
	items map[string]*list.Element
}

type geoCacheEntry struct {
	key     string
	results []lbtypes.SearchResult
}

func newGeoResultCache(capacity int) *geoResultCache {
	if capacity < 1 {
		capacity = 1
	}
	return &geoResultCache{
		cap:   capacity,
		list:  list.New(),
		items: make(map[string]*list.Element),
	}
}

func (c *geoResultCache) get(key string) ([]lbtypes.SearchResult, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ent, ok := c.items[key]; ok {
		c.list.MoveToFront(ent)
		src := ent.Value.(*geoCacheEntry).results
		out := make([]lbtypes.SearchResult, len(src))
		copy(out, src)
		return out, true
	}
	return nil, false
}

func (c *geoResultCache) put(key string, results []lbtypes.SearchResult) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ent, ok := c.items[key]; ok {
		c.list.MoveToFront(ent)
		ent.Value.(*geoCacheEntry).results = cloneSearchResults(results)
		return
	}
	ent := c.list.PushFront(&geoCacheEntry{key: key, results: cloneSearchResults(results)})
	c.items[key] = ent
	for len(c.items) > c.cap {
		oldest := c.list.Back()
		if oldest == nil {
			break
		}
		c.list.Remove(oldest)
		delete(c.items, oldest.Value.(*geoCacheEntry).key)
	}
}

func cloneSearchResults(in []lbtypes.SearchResult) []lbtypes.SearchResult {
	out := make([]lbtypes.SearchResult, len(in))
	copy(out, in)
	return out
}

func geoCacheKey(center GeoPoint, radiusKm float64, k int) string {
	return fmt.Sprintf("%.6f,%.6f,%.6f,%d", center.Lat, center.Lon, radiusKm, k)
}

// GeoIndex provides efficient spatial indexing for vectors.
type GeoIndex struct {
	dimension     int
	vectors       sync.Map
	pointIndex    atomic.Pointer[geoIndexHandle]
	nearestCache  atomic.Pointer[sync.Map]
	config        *GeoSearchConfig
	datasetName   string // For metrics
	pointCount    atomic.Int64
	gpuIndex      atomic.Value // holds gputypes.Index
	vectorIndexFn func() lbtypes.VectorIndexer

	// spatialGrid is a coarse lat/lon hash grid for fast radius candidate
	// lookup. Keyed by grid cell; values are lists of vectors in that cell.
	// Populated alongside pointIndex in Add/AddBatch.
	gridMu       sync.RWMutex
	spatialGrid  map[string]*geoGridCell
	gridCellSize float64

	// resultCache caches SearchRadius results for repeated geo queries (P1-5).
	resultCache atomic.Pointer[geoResultCache]
}

// GeoPredicate implements types.HNSWPredicate for geospatial filtering.
type GeoPredicate struct {
	center   GeoPoint
	radiusKm float64
	vectors  *sync.Map
	allowed  *roaring.Bitmap
}

// IsMatch reports whether the condition holds.
func (gp *GeoPredicate) IsMatch(id uint32) bool {
	if gp.allowed != nil {
		return gp.allowed.Contains(id)
	}
	val, ok := gp.vectors.Load(uint64(id))
	if !ok {
		return false
	}
	geoVec := val.(*GeoIndexedVector)
	dist := HaversineDistance(gp.center, geoVec.GeoPoint, 6371.0)
	return dist <= gp.radiusKm
}

// MatchBatch runs the match batch operation.
func (gp *GeoPredicate) MatchBatch(ids []uint32, dst []byte) {
	if gp.allowed != nil {
		for i, id := range ids {
			if gp.allowed.Contains(id) {
				dst[i] = 1
			} else {
				dst[i] = 0
			}
		}
		return
	}
	for i, id := range ids {
		if gp.IsMatch(id) {
			dst[i] = 1
		} else {
			dst[i] = 0
		}
	}
}

// SetVectorIndexProvider registers a callback returning the parent dataset vector index.
func (gi *GeoIndex) SetVectorIndexProvider(fn func() lbtypes.VectorIndexer) {
	gi.vectorIndexFn = fn
}

// GetVectorIndex returns the vector index.
func (gi *GeoIndex) GetVectorIndex() lbtypes.VectorIndexer {
	if gi.vectorIndexFn == nil {
		return nil
	}
	return gi.vectorIndexFn()
}

// GetBounds computes and returns the centroid and max radius (in km) covering the index vectors.
func (gi *GeoIndex) GetBounds() (GeoPoint, float64) {
	var latSum, lonSum float64
	var count int
	gi.vectors.Range(func(key, value any) bool {
		v := value.(*GeoIndexedVector)
		latSum += v.GeoPoint.Lat
		lonSum += v.GeoPoint.Lon
		count++
		return true
	})
	if count == 0 {
		return GeoPoint{}, 0
	}
	centroid := GeoPoint{Lat: latSum / float64(count), Lon: lonSum / float64(count)}
	var maxDist float64
	gi.vectors.Range(func(key, value any) bool {
		v := value.(*GeoIndexedVector)
		dist := HaversineDistance(centroid, v.GeoPoint, 6371.0)
		if dist > maxDist {
			maxDist = dist
		}
		return true
	})
	return centroid, maxDist
}

// NewGeoIndex creates a new GeoIndex with the specified configuration.
func NewGeoIndex(datasetName string, dimension int, config *GeoSearchConfig) *GeoIndex {
	if config == nil {
		config = &GeoSearchConfig{
			DistanceType: GeoDistanceHaversine,
			EarthRadius:  6371.0,
			IndexType:    GeoIndexTypeQuadtree,
		}
	}

	gi := &GeoIndex{
		datasetName: datasetName,
		dimension:   dimension,
		config:      config,
		spatialGrid: make(map[string]*geoGridCell),
		// Finer-grained spatial hash grid (P1-4b) reduces false-positive
		// candidates for radius queries compared to the previous 0.5 deg cells.
		gridCellSize: defaultGridCellSize,
	}
	gi.nearestCache.Store(&sync.Map{})
	gi.resultCache.Store(newGeoResultCache(256))
	gi.pointIndex.Store(newGeoIndexHandle(newGeoPointIndex(config.IndexType, datasetName, defaultQuadtreeCapacity)))
	return gi
}

// pointIndexRef returns the currently published spatial index, or nil.
func (gi *GeoIndex) pointIndexRef() GeoPointIndex {
	handle := gi.pointIndex.Load()
	if handle == nil {
		return nil
	}
	return handle.index
}

// SetGPUIndex sets the GPU acceleration index for this GeoIndex.
func (gi *GeoIndex) SetGPUIndex(idx gputypes.Index) {
	gi.gpuIndex.Store(idx)
}

// Add inserts a vector and its location into the index.
func (gi *GeoIndex) Add(id uint64, vector []float32, point GeoPoint, metadata []byte) error {
	geoVec := &GeoIndexedVector{
		ID:        id,
		Vector:    vector,
		GeoPoint:  point,
		Timestamp: 0,
		Metadata:  metadata,
	}

	gi.vectors.Store(id, geoVec)
	index := gi.pointIndexRef()
	if index != nil {
		index.Insert(geoVec)
	}
	gi.addToSpatialGrid(geoVec)
	gi.pointCount.Add(1)

	// Reset caches by creating fresh instances.
	gi.nearestCache.Store(&sync.Map{})
	gi.resultCache.Store(newGeoResultCache(256))

	return nil
}

// AddBatch inserts multiple vectors into the GeoIndex.
func (gi *GeoIndex) AddBatch(ids []uint64, vectors [][]float32, points []GeoPoint, metadata [][]byte) error {
	index := gi.pointIndexRef()
	for i := range ids {
		var m []byte
		if i < len(metadata) {
			m = metadata[i]
		}
		var v []float32
		if i < len(vectors) {
			v = vectors[i]
		}
		geoVec := &GeoIndexedVector{
			ID:        ids[i],
			Vector:    v,
			GeoPoint:  points[i],
			Timestamp: 0,
			Metadata:  m,
		}

		gi.vectors.Store(ids[i], geoVec)
		if index != nil {
			index.Insert(geoVec)
		}
		gi.addToSpatialGrid(geoVec)
	}
	gi.pointCount.Add(int64(len(ids)))

	// Reset caches
	gi.nearestCache.Store(&sync.Map{})
	gi.resultCache.Store(newGeoResultCache(256))

	return nil
}

// SearchRadius finds the k-nearest neighbors within a radius.

// SearchRadius runs the search radius operation.
func (gi *GeoIndex) SearchRadius(ctx context.Context, center GeoPoint, radiusKm float64, k int) ([]lbtypes.SearchResult, error) {
	start := time.Now()
	defer func() {
		metrics.GeoSearchOpsTotal.WithLabelValues(gi.datasetName, "radius").Inc()
		metrics.GeoSearchDurationSeconds.WithLabelValues(gi.datasetName, "radius").Observe(time.Since(start).Seconds())
	}()

	key := geoCacheKey(center, radiusKm, k)
	if c := gi.resultCache.Load(); c != nil {
		if cached, ok := c.get(key); ok {
			return cached, nil
		}
	}

	// P1: the spatial hash grid answers the radius query in a single pass
	// over the cells overlapping the search circle.
	if results, ok := gi.searchRadiusGrid(center, radiusKm, k); ok {
		if c := gi.resultCache.Load(); c != nil {
			c.put(key, results)
		}
		return results, nil
	}

	index := gi.pointIndexRef()
	if index == nil {
		empty := []lbtypes.SearchResult{}
		if c := gi.resultCache.Load(); c != nil {
			c.put(key, empty)
		}
		return empty, nil
	}

	// Fallback for an index without a populated grid: take the candidates
	// from the point index and keep the k nearest ones.
	candidatesPtr := geoCandidatePool.Get().(*[]*GeoIndexedVector)
	candidatesSlice := (*candidatesPtr)[:0]
	index.QueryRadiusPruned(center, radiusKm, &candidatesSlice)
	defer func() {
		if cap(candidatesSlice) <= 8192 {
			*candidatesPtr = candidatesSlice[:0]
			geoCandidatePool.Put(candidatesPtr)
		}
	}()
	candidates := candidatesSlice
	if len(candidates) == 0 {
		return []lbtypes.SearchResult{}, nil
	}

	earthRadius := gi.config.EarthRadius
	if earthRadius <= 0 {
		earthRadius = 6371.0
	}

	h := &geoRadiusHeap{}
	for _, c := range candidates {
		var dist float64
		switch gi.config.DistanceType {
		case GeoDistanceEuclidean:
			dist = EuclideanDistanceGeo(center, c.GeoPoint)
		default:
			dist = HaversineDistance(center, c.GeoPoint, earthRadius)
		}
		if dist > radiusKm {
			continue
		}
		if k <= 0 {
			h.items = append(h.items, geoRadiusHit{id: c.ID, dist: dist})
			continue
		}
		if h.Len() < k {
			heap.Push(h, geoRadiusHit{id: c.ID, dist: dist})
			continue
		}
		if dist < h.items[0].dist {
			h.items[0] = geoRadiusHit{id: c.ID, dist: dist}
			heap.Fix(h, 0)
		}
	}

	res := geoRadiusResults(h)
	if c := gi.resultCache.Load(); c != nil {
		c.put(key, res)
	}
	return res, nil
}

// SearchBox finds all vectors within a rectangular area.
func (gi *GeoIndex) SearchBox(ctx context.Context, box GeoBoundingBox, k int) ([]lbtypes.SearchResult, error) {
	start := time.Now()
	defer func() {
		metrics.GeoSearchOpsTotal.WithLabelValues(gi.datasetName, "box").Inc()
		metrics.GeoSearchDurationSeconds.WithLabelValues(gi.datasetName, "box").Observe(time.Since(start).Seconds())
	}()

	index := gi.pointIndexRef()
	if index == nil {
		return []lbtypes.SearchResult{}, nil
	}

	candidatesPtr := geoCandidatePool.Get().(*[]*GeoIndexedVector)
	candidatesSlice := (*candidatesPtr)[:0]
	index.QueryBoxAppend(box, &candidatesSlice)
	defer func() {
		if cap(candidatesSlice) <= 8192 {
			*candidatesPtr = candidatesSlice[:0]
			geoCandidatePool.Put(candidatesPtr)
		}
	}()
	candidates := candidatesSlice

	// Rank by distance to the box centre with real distances/scores. The
	// previous implementation returned the first k candidates in index order
	// with Distance 0 / Score 1.0 — an arbitrary subset, not the nearest-centre
	// results callers expect from a k-limited box search.
	center := GeoPoint{
		Lat: (box.MinLat + box.MaxLat) / 2,
		Lon: (box.MinLon + box.MaxLon) / 2,
	}
	type boxHit struct {
		id   uint64
		dist float64
	}
	hits := make([]boxHit, len(candidates))
	for i, c := range candidates {
		hits[i] = boxHit{id: c.ID, dist: HaversineDistance(center, c.GeoPoint, gi.config.EarthRadius)}
	}
	sort.Slice(hits, func(i, j int) bool { return hits[i].dist < hits[j].dist })

	limit := min(k, len(hits))
	if limit < 0 {
		limit = 0
	}
	searchResults := make([]lbtypes.SearchResult, 0, limit)
	for i := 0; i < limit; i++ {
		searchResults = append(searchResults, lbtypes.SearchResult{
			ID:       lbtypes.VectorID(hits[i].id), // #nosec G115
			Distance: float32(hits[i].dist),
			Score:    float32(1.0 / (1.0 + hits[i].dist)),
		})
	}

	return searchResults, nil
}

// PrecomputeGeoCandidateBitmap pre-computes a Roaring Bitmap of valid candidates via Quadtree bounding boxes.
func (gi *GeoIndex) PrecomputeGeoCandidateBitmap(center GeoPoint, radiusKm float64) *roaring.Bitmap {
	bm := roaring.New()
	index := gi.pointIndexRef()
	if index == nil {
		return bm
	}
	box := BoundingBox(center, radiusKm)
	index.QueryBoxBitmap(box, bm)
	return bm
}

// HybridSearch combines vector similarity and geographic proximity.
func (gi *GeoIndex) HybridSearch(ctx context.Context, queryVector []float32, center GeoPoint, radiusKm float64, k int) ([]lbtypes.SearchResult, error) {
	return gi.HybridSearchWithAlpha(ctx, queryVector, center, radiusKm, k, 0.5)
}

// HybridSearchWithAlpha is HybridSearch with an explicit geo-weight alpha in
// [0,1] (score = alpha*geoScore + (1-alpha)*vectorScore; out-of-range clamps).
// The vector index is oversampled 4k before blending so geo reweighting can
// promote candidates the pure-vector top-k would have cut.
func (gi *GeoIndex) HybridSearchWithAlpha(ctx context.Context, queryVector []float32, center GeoPoint, radiusKm float64, k int, geoAlpha float64) ([]lbtypes.SearchResult, error) {
	if geoAlpha < 0 {
		geoAlpha = 0
	}
	if geoAlpha > 1 {
		geoAlpha = 1
	}
	start := time.Now()
	defer func() {
		metrics.GeoSearchOpsTotal.WithLabelValues(gi.datasetName, "hybrid").Inc()
		metrics.GeoSearchDurationSeconds.WithLabelValues(gi.datasetName, "hybrid").Observe(time.Since(start).Seconds())
	}()

	vIdx := gi.GetVectorIndex()
	if vIdx != nil {
		allowed := gi.PrecomputeGeoCandidateBitmap(center, radiusKm)
		pred := &GeoPredicate{
			center:   center,
			radiusKm: radiusKm,
			vectors:  &gi.vectors,
			allowed:  allowed,
		}
		// Query HNSW with bitmap pre-filter (shortcut: avoids per-node
		// HaversineDistance and sync.Map lookups during HNSW traversal).
		// Oversample 4k before blending (was exactly k: geo reweighting could
		// only reorder the pure-vector top-k, never promote beyond it).
		options := lbtypes.SearchOptions{
			Predicate: pred,
		}
		fetchK := k * 4
		if card := allowed.GetCardinality(); card > 0 && card < uint64(fetchK) { // #nosec G115 -- fetchK is k*4 from a validated request
			fetchK = int(card) // #nosec G115 -- card < fetchK (an int) on this branch
		}
		results, err := vIdx.SearchVectorsWithBitmap(ctx, queryVector, fetchK, allowed, options)
		if err == nil {
			// Compute hybrid score: alpha * geoScore + (1-alpha) * vectorScore
			for i, r := range results {
				val, ok := gi.vectors.Load(uint64(r.ID))
				if ok {
					geoVec := val.(*GeoIndexedVector)
					geoDist := HaversineDistance(center, geoVec.GeoPoint, gi.config.EarthRadius)
					geoScore := 1.0 / (1.0 + geoDist)
					results[i].Score = float32(geoAlpha*geoScore + (1-geoAlpha)*float64(r.Score))
				}
			}
			sort.Slice(results, func(i, j int) bool {
				return results[i].Score > results[j].Score
			})
			if len(results) > k {
				results = results[:k]
			}
			return results, nil
		}
	}

	index := gi.pointIndexRef()
	if index == nil {
		return []lbtypes.SearchResult{}, nil
	}

	box := BoundingBox(center, radiusKm)
	candidatesPtr := geoCandidatePool.Get().(*[]*GeoIndexedVector)
	candidatesSlice := (*candidatesPtr)[:0]
	index.QueryBoxAppend(box, &candidatesSlice)
	defer func() {
		if cap(candidatesSlice) <= 8192 {
			*candidatesPtr = candidatesSlice[:0]
			geoCandidatePool.Put(candidatesPtr)
		}
	}()
	candidates := candidatesSlice
	if len(candidates) == 0 {
		return []lbtypes.SearchResult{}, nil
	}

	// Batch compute geo distances
	geoDistances := geoFloat32Pool.Get().([]float32)
	if cap(geoDistances) < len(candidates) {
		geoDistances = make([]float32, len(candidates))
	} else {
		geoDistances = geoDistances[:len(candidates)]
	}
	defer geoFloat32Pool.Put(geoDistances) //nolint:staticcheck

	points := geoFloat32Pool.Get().([]float32)
	if cap(points) < len(candidates)*2 {
		points = make([]float32, len(candidates)*2)
	} else {
		points = points[:len(candidates)*2]
	}
	defer geoFloat32Pool.Put(points) //nolint:staticcheck

	pool := internalcore.GetSharedPool()

	pool.ParallelFor(len(candidates), 2048, func(start, end int) {
		for i := start; i < end; i++ {
			points[i*2] = float32(candidates[i].GeoPoint.Lat)
			points[i*2+1] = float32(candidates[i].GeoPoint.Lon)
		}
	})

	var gpuIdx gputypes.Index
	if val := gi.gpuIndex.Load(); val != nil {
		gpuIdx = val.(gputypes.Index)
	}

	if gpuIdx != nil {
		gpuRes, err := gpuIdx.HaversineSearch(float32(center.Lat), float32(center.Lon), points, float32(gi.config.EarthRadius))
		if err == nil {
			copy(geoDistances, gpuRes)
		} else {
			pts := geoPointPool.Get().([]lbcore.GeoPoint)
			if cap(pts) < len(candidates) {
				pts = make([]lbcore.GeoPoint, len(candidates))
			} else {
				pts = pts[:len(candidates)]
			}
			defer geoPointPool.Put(pts) //nolint:staticcheck

			pool.ParallelFor(len(candidates), 2048, func(start, end int) {
				for i := start; i < end; i++ {
					pts[i] = candidates[i].GeoPoint
				}
			})
			pool.ParallelFor(len(candidates), 1024, func(start, end int) {
				simd.HaversineBatch(center.Lat, center.Lon, pts[start:end], gi.config.EarthRadius, geoDistances[start:end])
			})
		}
	} else {
		pts := geoPointPool.Get().([]lbcore.GeoPoint)
		if cap(pts) < len(candidates) {
			pts = make([]lbcore.GeoPoint, len(candidates))
		} else {
			pts = pts[:len(candidates)]
		}
		defer geoPointPool.Put(pts) //nolint:staticcheck

		pool.ParallelFor(len(candidates), 2048, func(start, end int) {
			for i := start; i < end; i++ {
				pts[i] = candidates[i].GeoPoint
			}
		})
		pool.ParallelFor(len(candidates), 1024, func(start, end int) {
			simd.HaversineBatch(center.Lat, center.Lon, pts[start:end], gi.config.EarthRadius, geoDistances[start:end])
		})
	}

	results := geoScoredResultPool.Get().([]scoredResult)
	if cap(results) < len(candidates) {
		results = make([]scoredResult, len(candidates))
	} else {
		results = results[:len(candidates)]
	}
	defer geoScoredResultPool.Put(results) //nolint:staticcheck

	pool = internalcore.GetSharedPool()

	pool.ParallelFor(len(candidates), 512, func(start, end int) {
		for i := start; i < end; i++ {
			c := candidates[i]
			geoDist := float64(geoDistances[i])
			if geoDist < 0 {
				continue
			}
			geoScore := 1.0 / (1.0 + geoDist)

			combinedScore := 0.0
			if c.Vector != nil {
				vectorDist := VectorDistance(queryVector, c.Vector)
				if vectorDist >= 0 {
					vectorScore := 1.0 / (1.0 + vectorDist)
					combinedScore = geoAlpha*geoScore + (1-geoAlpha)*vectorScore
				} else {
					combinedScore = geoAlpha * geoScore
				}
			} else {
				combinedScore = geoAlpha * geoScore
			}

			results[i] = scoredResult{
				id:    c.ID,
				score: combinedScore,
			}
		}
	})

	// Use a min-heap to keep top-k highest scores
	h := &geoResultHeap{}
	for _, res := range results {
		if h.Len() < k {
			heap.Push(h, lbtypes.SearchResult{
				ID:    lbtypes.VectorID(res.id), // #nosec G115
				Score: float32(res.score),
			})
		} else if float32(res.score) > (*h)[0].Score {
			heap.Pop(h)
			heap.Push(h, lbtypes.SearchResult{
				ID:    lbtypes.VectorID(res.id), // #nosec G115
				Score: float32(res.score),
			})
		}
	}

	searchResults := make([]lbtypes.SearchResult, h.Len())
	for i := h.Len() - 1; i >= 0; i-- {
		searchResults[i] = heap.Pop(h).(lbtypes.SearchResult)
	}

	return searchResults, nil
}

// Size returns the total number of vectors in the geo index.
func (gi *GeoIndex) Size() int {
	return int(gi.pointCount.Load())
}

// Get retrieves a vector by its ID.
func (gi *GeoIndex) Get(id uint64) (*GeoIndexedVector, bool) {
	val, ok := gi.vectors.Load(id)
	if !ok {
		return nil, false
	}
	return val.(*GeoIndexedVector), true
}

// Delete removes a vector from the geo index by its ID.
func (gi *GeoIndex) Delete(id uint64) {

	if _, ok := gi.vectors.Load(id); ok {
		gi.vectors.Delete(id)
		gi.pointCount.Add(-1)
	}
	// Note: We don't remove from pointIndex (spatial index) for performance.
	// It will be filtered out during Search if not in gi.vectors or marked.
	// Neither the Quadtree nor the MortonGrid supports easy deletion.

	gi.nearestCache.Store(&sync.Map{})
	gi.resultCache.Store(newGeoResultCache(256))
}
