package hnsw

import (
	"context"
	"math"
	"time"

	"github.com/23skdu/longbow/internal/metrics"
	"github.com/23skdu/longbow/internal/store/types"
)

func (h *ArrowHNSW) searchLayerFloat32(goCtx context.Context, computer *float32ToFloat32Computer, entryPoint uint32, ef, layer int, ctx *ArrowSearchContext, data *types.GraphData) ([]types.Candidate, error) {
	meta := h.GetMetadataSnapshot()

	if entryPoint == math.MaxUint32 {
		return nil, nil
	}

	if layer == int(meta.MaxLevel) && h.multiCentroids != nil {
		allow := func(id uint32) bool {
			if fm := ctx.filterMask; fm != nil && !fm.allows(id) {
				return false
			}
			if p := ctx.predicate; p != nil && !p.IsMatch(id) {
				return false
			}
			return true
		}
		entryPoint = h.multiCentroids.SelectBestEntryPoint(entryPoint, computer, allow)
	}

	start := time.Now()
	defer func() {
		if ctx != nil {
			ctx.distComputeTime += time.Since(start)
		}
	}()

	if computer.sctx == nil && ctx != nil {
		computer.sctx = ctx
	}

	// Compute entry point distance and prefetch neighbors.
	// No type assertion needed — computer is *float32ToFloat32Computer.
	var epDist float32
	{
		var err error
		if ctx != nil {
			ctx.distComputeCount++
		}
		maxCommitted := meta.NodeCount
		if ctx != nil && ctx.MaxNodeCount > 0 {
			maxCommitted = ctx.MaxNodeCount
		}

		if !ctx.AllowUncommitted && int64(entryPoint) >= maxCommitted {
			oldVer := data.LockNode(0, entryPoint)
			epDist, err = computer.ComputeSingle(entryPoint)
			data.UnlockNode(0, entryPoint, oldVer)
		} else {
			epDist, err = computer.ComputeSingle(entryPoint)
		}
		if err != nil {
			return nil, err
		}
		computer.Prefetch(entryPoint)
	}

	// 1. Reset Frontier for this layer
	ctx.candidates = ctx.candidates[:0]
	ctx.resultSet = ctx.resultSet[:0]
	ctx.visited.Clear()

	// Hoist the filter probe out of the traversal loop: a nil mask means the
	// search is unfiltered.
	fm := ctx.filterMask

	minHeap := ctx.CandidatesMinHeap()
	resultSetAdapter := ctx.ResultSetMaxHeap()

	epCand := types.Candidate{ID: entryPoint, Dist: epDist}
	minHeap.PushCandidate(epCand)

	passes := fm == nil || fm.allows(entryPoint)

	if passes && h.IsDeleted(entryPoint) {
		passes = false
	}
	if passes && ctx.predicate != nil && !ctx.predicate.IsMatch(entryPoint) {
		passes = false
	}
	if passes {
		resultSetAdapter.PushCandidate(epCand)
	}
	ctx.visited.Set(int(entryPoint))

	const traversalBlockSize = 64

	for minHeap.Len() > 0 {
		if err := goCtx.Err(); err != nil {
			return nil, err
		}

		if ctx.visitedNodesBudget > 0 && ctx.nodesVisitedCount >= ctx.visitedNodesBudget {
			hotpathEarlyTerminationBudget.Inc()
			break
		}

		maxCommitted := meta.NodeCount
		if ctx != nil && ctx.MaxNodeCount > 0 {
			maxCommitted = ctx.MaxNodeCount
		}

		curr := minHeap.PopCandidate()
		ctx.nodesVisitedCount++

		// Active prefetch of the next best candidate on the heap to hide traversal latency
		if minHeap.Len() > 0 {
			nextBest := (*minHeap)[0]
			if int64(nextBest.ID) < maxCommitted {
				computer.Prefetch(nextBest.ID)
			}
		}

		if len(ctx.resultSet) > 0 {
			furthest := ctx.resultSet[0]
			threshold := furthest.Dist
			if h.config.SQ8Enabled {
				threshold *= 1.05
			}
			if curr.Dist > threshold && ctx.resultSet.Len() >= ef {
				break
			}
		}

		neighbors := h.GetNeighborsCombinedManual(data, layer, curr.ID, ctx.neighborBatch, ctx.MaxGeneration)

		// No prefetch here: the previous touch loop resolved every neighbour's
		// chunk and discarded it, and the i+2/i+4 double-prefetch ran before
		// visited-filtering (mostly warming already-visited vectors) — while
		// each Prefetch re-resolves the slab (the GetWithGeneration hotspot).
		// Prefetching now happens once per branch below, over the unvisited
		// batch only (first tile + next-tile inside the compute loops).

		if ctx.predicate != nil {
			batch := ctx.visited.FilterAndMarkUnvisited(neighbors, maxCommitted, ctx.AllowUncommitted, ctx.neighborBatch[:0])

			if len(batch) > 0 {
				matches := ctx.EvaluatePredicateBatch(batch)

				rejected := 0
				for _, m := range matches {
					if m != 1 {
						rejected++
					}
				}
				h.hotpath.NodesSkippedCounter(h.name).AddInt(int64(rejected))

				// Prefetch the first tile (next-tile prefetch runs in the loop).
				for _, nextN := range batch[:min(traversalBlockSize, len(batch))] {
					if int64(nextN) < maxCommitted {
						computer.Prefetch(nextN)
					}
				}

				// Cache-blocked candidate evaluation in 64-vector chunks
				for chunkStart := 0; chunkStart < len(batch); chunkStart += traversalBlockSize {
					chunkEnd := chunkStart + traversalBlockSize
					if chunkEnd > len(batch) {
						chunkEnd = len(batch)
					}
					block := batch[chunkStart:chunkEnd]
					metrics.CacheBlockedTraversalChunksSharded.Inc()

					// Prefetch candidate vectors in next tile
					if chunkEnd < len(batch) {
						nextEnd := chunkEnd + traversalBlockSize
						if nextEnd > len(batch) {
							nextEnd = len(batch)
						}
						for _, nextN := range batch[chunkEnd:nextEnd] {
							if int64(nextN) < maxCommitted {
								computer.Prefetch(nextN)
							}
						}
					}

					ctx.distComputeCount += len(block)
					if cap(ctx.distsTemp) < len(block) {
						ctx.distsTemp = make([]float32, len(block))
					}
					dists, err := computer.ComputeBatch(block, ctx.distsTemp[:len(block)])
					if err == nil {
						for i, n := range block {
							d := dists[i]
							cand := types.Candidate{ID: n, Dist: d}

							// Add to candidates for traversal regardless of the
							// predicate: a matching node is only reachable through
							// the non-matching nodes that connect it to the entry
							// point.
							minHeap.PushCandidate(cand)

							if matches[chunkStart+i] != 1 {
								continue
							}
							if fm != nil && !fm.allows(n) {
								continue
							}
							if h.IsDeleted(n) {
								continue
							}

							resultSetAdapter.InsertOrReplace(cand, ef)
						}
					}

				}
			}
		} else {
			batch := ctx.visited.FilterAndMarkUnvisited(neighbors, maxCommitted, ctx.AllowUncommitted, ctx.neighborBatch[:0])

			if len(batch) > 0 {
				// Prefetch the first tile (next-tile prefetch runs in the loop).
				for _, nextN := range batch[:min(traversalBlockSize, len(batch))] {
					if int64(nextN) < maxCommitted {
						computer.Prefetch(nextN)
					}
				}

				// Cache-blocked candidate evaluation in 64-vector chunks
				for chunkStart := 0; chunkStart < len(batch); chunkStart += traversalBlockSize {
					chunkEnd := chunkStart + traversalBlockSize
					if chunkEnd > len(batch) {
						chunkEnd = len(batch)
					}
					block := batch[chunkStart:chunkEnd]
					metrics.CacheBlockedTraversalChunksSharded.Inc()

					// Prefetch candidate vectors in next tile
					if chunkEnd < len(batch) {
						nextEnd := chunkEnd + traversalBlockSize
						if nextEnd > len(batch) {
							nextEnd = len(batch)
						}
						for _, nextN := range batch[chunkEnd:nextEnd] {
							if int64(nextN) < maxCommitted {
								computer.Prefetch(nextN)
							}
						}
					}

					ctx.distComputeCount += len(block)
					if cap(ctx.distsTemp) < len(block) {
						ctx.distsTemp = make([]float32, len(block))
					}
					dists, err := computer.ComputeBatch(block, ctx.distsTemp[:len(block)])
					if err == nil {
						for i, n := range block {
							d := dists[i]
							cand := types.Candidate{ID: n, Dist: d}

							// Bound the frontier heap (plain dense search only):
							// a candidate worse than the worst kept result can
							// never enter the result set (InsertOrReplace would
							// reject it) and the loop breaks as soon as it is
							// popped — pushing it only grows the heap to every
							// visited node. With a bitmap/predicate the frontier
							// must stay open (admitted nodes may sit behind
							// rejected ones), so this skip applies only when
							// no filter mask is present.
							if fm == nil && ctx.resultSet.Len() >= ef && len(ctx.resultSet) > 0 {
								threshold := ctx.resultSet[0].Dist
								if h.config.SQ8Enabled {
									threshold *= 1.05
								}
								if cand.Dist > threshold {
									continue
								}
							}

							minHeap.PushCandidate(cand)

							if fm != nil && !fm.allows(n) {
								continue
							}
							if h.deleted != nil && h.deleted.Contains(n) {
								continue
							}

							resultSetAdapter.InsertOrReplace(cand, ef)
						}
					}
				}
			}
		}
	}

	count := len(ctx.resultSet)
	var res []types.Candidate
	if ctx != nil {
		if cap(ctx.layerCandidates) >= count {
			res = ctx.layerCandidates[:count]
		} else {
			res = make([]types.Candidate, count)
			ctx.layerCandidates = res
		}
	} else {
		res = make([]types.Candidate, count)
	}

	for i := count - 1; i >= 0; i-- {
		res[i] = resultSetAdapter.PopCandidate()
	}
	return res, nil
}
