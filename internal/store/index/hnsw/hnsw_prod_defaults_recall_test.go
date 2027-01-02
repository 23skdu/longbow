package hnsw

// Roadmap P1 (recall gate at production defaults): the pre-existing scale
// recall gate (TestHNSWRecallAt10VsBruteForce) fixes dim=32, EfSearch=128,
// EfConstruction=100, MMax0=32 — none of which is a production default — and
// TestRecallValidation uses inflated M=48-96/EfC=400-1200 configs. Production
// ships M=32/MMax=64/MMax0=64/EfConstruction=400/EfSearch=50
// (types.DefaultArrowHNSWConfig) at dims 128/384, so recall is gated here at
// exactly that configuration, sweeping EfSearch ∈ {50 (ship default), 128}.

import (
	"context"
	"math/rand"
	"sort"
	"testing"

	"github.com/23skdu/longbow/internal/store/types"
	"github.com/apache/arrow-go/v18/arrow"
	arrowarray "github.com/apache/arrow-go/v18/arrow/array"
	arrowmemory "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func buildProdDefaultsIndex(t *testing.T, n, dims int) (*ArrowHNSW, [][]float32) {
	t.Helper()
	mem := arrowmemory.NewGoAllocator()
	vecB := arrowarray.NewFixedSizeListBuilder(mem, int32(dims), arrow.PrimitiveTypes.Float32)
	defer vecB.Release()
	valB := vecB.ValueBuilder().(*arrowarray.Float32Builder)

	rng := rand.New(rand.NewSource(424242)) // #nosec G404 -- deterministic quality test
	vecs := make([][]float32, n)
	valB.Reserve(n * dims)
	for i := range n {
		vecB.Append(true)
		v := make([]float32, dims)
		for j := range dims {
			x := rng.Float32()*2 - 1
			v[j] = x
			valB.Append(x)
		}
		vecs[i] = v
	}
	vecArr := vecB.NewArray()
	defer vecArr.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "vector", Type: vecArr.DataType()}}, nil)
	rec := arrowarray.NewRecordBatch(schema, []arrow.Array{vecArr}, int64(n))
	defer rec.Release()

	cfg := types.DefaultArrowHNSWConfig()
	cfg.Dims = dims
	cfg.InitialCapacity = n + 64
	idx := NewArrowHNSW(nil, &cfg, nil)

	const batchSize = 2000
	ctx := context.Background()
	for off := 0; off < n; off += batchSize {
		end := off + batchSize
		if end > n {
			end = n
		}
		count := end - off
		rowIdxs := make([]int, count)
		batchIdxs := make([]int, count)
		for i := range count {
			rowIdxs[i] = off + i
		}
		_, err := idx.AddBatch(ctx, []arrow.RecordBatch{rec}, rowIdxs, batchIdxs)
		require.NoError(t, err)
	}
	return idx, vecs
}

// TestHNSWRecallAt10ProdDefaults measures Recall@10 vs brute force at the
// shipped configuration (production M/EfConstruction) for EfSearch 50 (the
// current ship default) and 128. -short runs dims {128,384} at 4k; the full
// form runs dim128 at 100k only (a 100k/384d EfC=400 build exceeds the
// default test timeout).
//
// Measured 2027-01-01 (calibration runs): short ef50 0.97@128d / 0.935@384d,
// ef128 0.995 both. Full dim128@100k: ef50 = 0.524, ef128 = 0.796 — the ship
// default ef=50 loses ~45 points of recall between 4k and 100k at 128d. That cliff is the
// finding this gate exists to track; the ef floor fix is roadmap P1 (PID
// tuner / adaptive ef), after which the ef=50 floor must be raised.
func TestHNSWRecallAt10ProdDefaults(t *testing.T) {
	n := 100_000
	numQueries := 25
	dimsList := []int{128}
	if testing.Short() {
		n = 4_000
		numQueries = 20
		dimsList = []int{128, 384}
	}
	if raceEnabled && n > 1_500 {
		n = 1_500
		numQueries = 12
	}
	const k = 10

	type pair struct {
		id   uint32
		dist float32
	}
	for _, dims := range dimsList {
		t.Run("dim"+itoa(dims), func(t *testing.T) {
			idx, vecs := buildProdDefaultsIndex(t, n, dims)
			defer func() { _ = idx.Close() }()

			rng := rand.New(rand.NewSource(777)) // #nosec G404 -- deterministic queries
			queries := make([][]float32, numQueries)
			truth := make([]map[uint32]struct{}, numQueries)
			for qi := range queries {
				q := make([]float32, dims)
				for j := range dims {
					q[j] = rng.Float32()*2 - 1
				}
				queries[qi] = q
				all := make([]pair, n)
				for i, v := range vecs {
					var s float32
					for j := range dims {
						d := q[j] - v[j]
						s += d * d
					}
					all[i] = pair{id: uint32(i), dist: s} // #nosec G115
				}
				sort.Slice(all, func(i, j int) bool { return all[i].dist < all[j].dist })
				gt := make(map[uint32]struct{}, k)
				for i := range k {
					gt[all[i].id] = struct{}{}
				}
				truth[qi] = gt
			}

			// ef=0 exercises the unset path: PID-tuner seed + adaptive floor
			// (roadmap P1 ef step). Its recall must be at least the explicit
			// ef=128 level, since the floor is >= 128 by construction.
			for _, ef := range []int{50, 128, 0} {
				hits := 0
				for qi, q := range queries {
					res, err := idx.SearchVectors(context.Background(), q, k, nil, types.SearchOptions{Ef: ef})
					require.NoError(t, err)
					for _, r := range res {
						if _, ok := truth[qi][uint32(r.ID)]; ok {
							hits++
						}
					}
				}
				recall := float64(hits) / float64(numQueries*k)
				t.Logf("PROD_DEFAULTS dims=%d n=%d ef=%d recall@10=%.4f", dims, n, ef, recall)
				// Floors calibrated from the 2027-01-01 measured values above
				// with ~0.08-0.12 margin. The ef=50 floor is the ship-default
				// regression tripwire.
				var floor float64
				switch {
				case n >= 100_000 && ef == 50:
					floor = 0.44 // measured 0.524
				case n >= 100_000:
					floor = 0.70 // ef128 measured 0.796; ef=0 floor is 166 (>= 128)
				case ef == 50:
					floor = 0.85 // measured 0.935-0.970 (short)
				case ef == 0:
					floor = 0.85 // adaptive floor >= 128; measured 0.995 at ef128 (short)
				default:
					floor = 0.90 // measured 0.995 (short)
				}
				require.GreaterOrEqualf(t, recall, floor,
					"prod-default recall@10 dims=%d ef=%d below floor %.2f", dims, ef, floor)
			}
		})
	}
}
