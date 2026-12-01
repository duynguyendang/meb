package vector

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"iter"
	"log/slog"
	"runtime"
	"sort"

	"github.com/dgraph-io/badger/v4"
	"github.com/duynguyendang/meb/keys"
)

type SearchResult struct {
	ID    uint64
	Score float32
}

type scoreIndex struct {
	score float32
	id    uint64
}

type scoreHeap []scoreIndex

func (h scoreHeap) Len() int           { return len(h) }
func (h scoreHeap) Less(i, j int) bool { return h[i].score < h[j].score }
func (h scoreHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *scoreHeap) Push(x any)        { *h = append(*h, x.(scoreIndex)) }
func (h *scoreHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]
	return x
}

const TopicIDMask = uint64(0xFFFFFF) << 40

// Search returns an iterator of top-k most similar vectors.
// Fast path: parallel mmap scan if vectors are loaded in RAM.
// Fallback: streams from BadgerDB for cold start.
func (r *VectorRegistry) Search(ctx context.Context, queryVec []float32, k int) iter.Seq2[SearchResult, error] {
	return r.SearchWithFilter(ctx, queryVec, k, 0)
}

// trySearchPromotedANN checks whether the topic is in StateANN and returns
// its active IVF-PQ or HNSW index.
func (r *VectorRegistry) trySearchPromotedANN(topicID uint32) (*IVFPQIndex, *HNSWIndex, bool) {
	r.adaptiveMu.RLock()
	ts := r.topicStates[topicID]
	r.adaptiveMu.RUnlock()
	if ts == nil || IndexState(ts.state.Load()) != StateANN {
		return nil, nil, false
	}
	if ivf := ts.ivfpq.Load(); ivf != nil {
		return ivf, nil, true
	}
	if hnsw := ts.hnsw.Load(); hnsw != nil {
		return nil, hnsw, true
	}
	return nil, nil, false
}

// singleTopicInANN returns the topicID if exactly one topic is registered and
// its adaptive state has promoted to StateANN.
func (r *VectorRegistry) singleTopicInANN() (uint32, *IVFPQIndex, *HNSWIndex, bool) {
	r.adaptiveMu.RLock()
	defer r.adaptiveMu.RUnlock()
	if len(r.topicStates) != 1 {
		return 0, nil, nil, false
	}
	for topicID, ts := range r.topicStates {
		if IndexState(ts.state.Load()) != StateANN {
			return 0, nil, nil, false
		}
		return topicID, ts.ivfpq.Load(), ts.hnsw.Load(), true
	}
	return 0, nil, nil, false
}

// SearchWithFilter returns an iterator of top-k most similar vectors matching a semantic hash.
// Fast path: promoted ANN index (when single topic is StateANN and filterHash == 0),
// otherwise parallel mmap scan when all segments are resident in RAM.
// Fallback: streams compressed 0x11 vectors from BadgerDB on cold start or when mmap segments have been LRU-evicted.
//
// The RLock is held for the entire duration of the parallel mmap scan. This prevents
// concurrent Delete/Add/evict from modifying or unmapping slot data while readers scan it.
func (r *VectorRegistry) SearchWithFilter(ctx context.Context, queryVec []float32, k int, filterHash uint8) iter.Seq2[SearchResult, error] {
	return func(yield func(SearchResult, error) bool) {
		if k <= 0 {
			return
		}

		select {
		case <-ctx.Done():
			yield(SearchResult{}, ctx.Err())
			return
		default:
		}

		if filterHash == 0 {
			if topicID, ivf, hnsw, ok := r.singleTopicInANN(); ok {
				if ivf != nil {
					txn := r.db.NewTransaction(false)
					defer txn.Discard()
					for sr, err := range ivf.SearchInTopic(ctx, txn, topicID, queryVec, k) {
						if !yield(sr, err) {
							return
						}
					}
					return
				}
				if hnsw != nil {
					for sr, err := range hnsw.SearchInTopic(ctx, topicID, queryVec, k) {
						if !yield(sr, err) {
							return
						}
					}
					return
				}
			}
		}

		if r.searchFromMmap(ctx, queryVec, k, filterHash, 0, yield) {
			return
		}
		// Cold start or partially evicted mmap: stream from Badger (0x11)
		r.mu.RLock()
		hybridCfg, fullDim := r.hybridCfg, r.config.FullDim
		r.mu.RUnlock()
		r.searchFromBadger(ctx, queryVec, k, filterHash, hybridCfg, fullDim, yield)
	}
}

// searchFromMmap runs the parallel in-RAM scan over mmap slots. filterTopic == 0
// means all topics; otherwise only IDs packed into that topic are scored.
// It returns false without yielding anything when the mmap cache cannot serve
// the query (no vectors, or evicted segments), so the caller can fall back to
// the Badger streaming path.
func (r *VectorRegistry) searchFromMmap(ctx context.Context, queryVec []float32, k int, filterHash uint8, filterTopic uint32, yield func(SearchResult, error) bool) bool {
	r.mu.RLock()
	numVectors := int(r.totalVectors.Load())
	evicted := r.evictedSegments.Load() > 0
	vectorSize := r.vectorSize
	hybridCfg := r.hybridCfg
	fullDim := r.config.FullDim
	configuredWorkers := r.config.NumWorkers
	revMap := *r.revMap.Load()

	if numVectors == 0 || evicted {
		r.mu.RUnlock()
		return false
	}

	numSegs := len(*r.segments.Load())
	for sIdx := 0; sIdx < numSegs; sIdx++ {
		r.TouchSegment(sIdx)
	}

	slog.Debug("mmap-fast vector search",
		"vectorCount", numVectors,
		"k", k,
		"topicID", filterTopic,
	)

	hybridQuery := QuantizeHybrid(queryVec, hybridCfg)
	queryBlockNorms := ComputeQueryBlockNorms(hybridQuery, fullDim, hybridCfg)

	// Adaptive worker count: scale with CPU cores, cap by vector count
	numWorkers := configuredWorkers
	if numWorkers <= 0 {
		numWorkers = 4
	}
	if ncpu := runtime.NumCPU(); ncpu > numWorkers {
		numWorkers = ncpu
	}
	// Each worker should process at least 500 vectors to amortize goroutine overhead
	if vectorsPerWorker := numVectors / numWorkers; vectorsPerWorker < 500 {
		numWorkers = numVectors / 500
		if numWorkers < 1 {
			numWorkers = 1
		}
	}

	vectorsPerWorker := (numVectors + numWorkers - 1) / numWorkers

	resultCh := make(chan []SearchResult, numWorkers)
	actualWorkers := 0

	for i := 0; i < numWorkers; i++ {
		startIdx := i * vectorsPerWorker
		endIdx := startIdx + vectorsPerWorker
		if endIdx > numVectors {
			endIdx = numVectors
		}
		if startIdx >= endIdx {
			break
		}

		select {
		case <-ctx.Done():
			r.mu.RUnlock()
			yield(SearchResult{}, ctx.Err())
			return true
		default:
		}

		actualWorkers++
		go func(start, end int) {
			defer func() {
				if rec := recover(); rec != nil {
					slog.Error("search worker panicked", "start", start, "end", end, "panic", rec)
					resultCh <- nil
				}
			}()
			topK := scanChunkHybrid(r.slotBytes, hybridQuery, queryBlockNorms, start, end, k,
				vectorSize, revMap, filterHash, filterTopic, fullDim, hybridCfg)
			resultCh <- topK
		}(startIdx, endIdx)
	}

	allResults := make([]SearchResult, 0, k*actualWorkers)
	for i := 0; i < actualWorkers; i++ {
		results := <-resultCh
		allResults = append(allResults, results...)
	}
	close(resultCh)

	r.mu.RUnlock()

	final := getTopK(allResults, k)
	for _, sr := range final {
		if !yield(sr, nil) {
			return true
		}
	}
	return true
}

// SearchInTopic returns an iterator of top-k most similar vectors within a specific topic.
// Uses the parallel mmap scan when the cache holds all segments; otherwise falls
// back to a Badger prefix scan over the topic's 0x11 keys.
func (r *VectorRegistry) SearchInTopic(ctx context.Context, topicID uint32, queryVec []float32, k int) iter.Seq2[SearchResult, error] {
	return func(yield func(SearchResult, error) bool) {
		if k <= 0 {
			return
		}

		select {
		case <-ctx.Done():
			yield(SearchResult{}, ctx.Err())
			return
		default:
		}

		if ivf, hnsw, ok := r.trySearchPromotedANN(topicID); ok {
			if ivf != nil {
				txn := r.db.NewTransaction(false)
				defer txn.Discard()
				for sr, err := range ivf.SearchInTopic(ctx, txn, topicID, queryVec, k) {
					if !yield(sr, err) {
						return
					}
				}
				return
			}
			if hnsw != nil {
				for sr, err := range hnsw.SearchInTopic(ctx, topicID, queryVec, k) {
					if !yield(sr, err) {
						return
					}
				}
				return
			}
		}

		// Warm cache: score the mmap slots directly (topic bits in the packed
		// ID) instead of streaming every topic vector out of the LSM tree.
		if r.searchFromMmap(ctx, queryVec, k, 0, topicID, yield) {
			return
		}

		slog.Debug("Badger-streaming topic-aware vector search started",
			"topicID", topicID,
			"vectorCount", r.Count(),
			"k", k,
		)

		r.mu.RLock()
		hybridCfg := r.hybridCfg
		fullDim := r.config.FullDim
		r.mu.RUnlock()

		hybridQuery := QuantizeHybrid(queryVec, hybridCfg)
		queryBlockNorms := ComputeQueryBlockNorms(hybridQuery, fullDim, hybridCfg)

		txn := r.db.NewTransaction(false)
		defer txn.Discard()

		itOpts := badger.DefaultIteratorOptions
		itOpts.PrefetchValues = true
		it := txn.NewIterator(itOpts)
		defer it.Close()

		// Topic prefix: [0x11][topicID << 40] — Badger LSM-tree prunes unrelated topics
		topicPrefix := buildTopicVectorPrefix(topicID)
		topicEnd := buildTopicVectorEnd(topicID)
		h := make(scoreHeap, 0, k)

		var count int
		for it.Seek(topicPrefix); it.Valid(); it.Next() {
			// Check ctx every 4096 vectors (same cadence as mmap fast path)
			if count&4095 == 0 {
				select {
				case <-ctx.Done():
					yield(SearchResult{}, ctx.Err())
					return
				default:
				}
			}
			count++

			key := it.Item().Key()
			if bytes.Compare(key, topicEnd) >= 0 {
				break
			}
			if len(key) != keys.ChunkKeySize || key[0] != keys.VectorFullPrefix {
				continue
			}

			// Extract ID from key: [0x11][id:8]
			id := binary.BigEndian.Uint64(key[1:])

			var score float32
			err := it.Item().Value(func(val []byte) error {
				if len(val) < 1 {
					return nil
				}
				vecData := val[1:]
				var threshold float32
				if len(h) >= k {
					threshold = h[0].score
				}
				score = DotProductHybridWithPruning(vecData, hybridQuery, fullDim, hybridCfg, threshold, queryBlockNorms)
				return nil
			})
			if err != nil {
				yield(SearchResult{}, err)
				return
			}

			// Maintain top-k heap
			if len(h) < k {
				heap.Push(&h, scoreIndex{score: score, id: id})
			} else if score > h[0].score {
				h[0] = scoreIndex{score: score, id: id}
				heap.Fix(&h, 0)
			}
		}

		// Sort by descending score and yield
		results := extractResults(h)
		for _, sr := range results {
			if !yield(sr, nil) {
				return
			}
		}
	}
}

// searchFromBadger streams all vectors from Badger and maintains a top-k heap.
// Used as fallback when mmap cache is empty (cold start).
func (r *VectorRegistry) searchFromBadger(ctx context.Context, queryVec []float32, k int, filterHash uint8, hybridCfg *HybridConfig, fullDim int, yield func(SearchResult, error) bool) {
	slog.Debug("Badger-streaming vector search (cold start)",
		"k", k,
	)

	hybridQuery := QuantizeHybrid(queryVec, hybridCfg)
	queryBlockNorms := ComputeQueryBlockNorms(hybridQuery, fullDim, hybridCfg)

	txn := r.db.NewTransaction(false)
	defer txn.Discard()

	itOpts := badger.DefaultIteratorOptions
	itOpts.PrefetchValues = true
	// Batch value fetches for full-corpus streaming (load-on-demand path).
	// Default PrefetchSize (100) forces excessive I/O round-trips on large corpora.
	itOpts.PrefetchSize = 1000
	it := txn.NewIterator(itOpts)
	defer it.Close()

	// Prefix: [0x11] — all vectors
	prefix := []byte{keys.VectorFullPrefix}
	h := make(scoreHeap, 0, k)

	var count int
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		// Check ctx every 4096 vectors (same cadence as mmap fast path)
		if count&4095 == 0 {
			select {
			case <-ctx.Done():
				yield(SearchResult{}, ctx.Err())
				return
			default:
			}
		}
		count++

		item := it.Item()
		vecKey := item.Key()
		if len(vecKey) != keys.ChunkKeySize {
			continue
		}

		// Extract ID from key: [0x11][id:8]
		id := binary.BigEndian.Uint64(vecKey[1:])

		var score float32
		err := item.Value(func(val []byte) error {
			if len(val) < 1 {
				return nil
			}
			hashByte := val[0]
			if filterHash != 0 && hashByte != filterHash {
				return nil
			}
			vecData := val[1:]
			var threshold float32
			if len(h) >= k {
				threshold = h[0].score
			}
			score = DotProductHybridWithPruning(vecData, hybridQuery, fullDim, hybridCfg, threshold, queryBlockNorms)
			return nil
		})
		if err != nil {
			yield(SearchResult{}, err)
			return
		}

		// Maintain top-k heap
		if len(h) < k {
			heap.Push(&h, scoreIndex{score: score, id: id})
		} else if score > h[0].score {
			h[0] = scoreIndex{score: score, id: id}
			heap.Fix(&h, 0)
		}
	}

	// Sort by descending score and yield
	results := extractResults(h)
	for _, sr := range results {
		if !yield(sr, nil) {
			return
		}
	}
}

// buildTopicVectorPrefix builds a Badger prefix for streaming vectors of a specific topic.
// Key format: [0x11][TopicID:24][LocalID:40] — topic occupies the upper 24 bits (3 bytes)
// of the packed ID. The prefix is 4 bytes: [0x11][topicID:3].
func buildTopicVectorPrefix(topicID uint32) []byte {
	prefix := make([]byte, 4)
	prefix[0] = keys.VectorFullPrefix
	prefix[1] = byte(topicID >> 16)
	prefix[2] = byte(topicID >> 8)
	prefix[3] = byte(topicID)
	return prefix
}

// buildTopicVectorEnd builds the exclusive upper bound for a topic's vector range.
// Returns the prefix for topicID+1, which is the first key beyond this topic.
func buildTopicVectorEnd(topicID uint32) []byte {
	return buildTopicVectorPrefix(topicID + 1)
}

func extractResults(h scoreHeap) []SearchResult {
	results := make([]SearchResult, len(h))
	for i := len(h) - 1; i >= 0; i-- {
		si := heap.Pop(&h).(scoreIndex)
		results[i] = SearchResult{
			ID:    si.id,
			Score: si.score,
		}
	}
	return results
}

// scanChunkHybrid scans a chunk of Hybrid vectors using a slot accessor function.
func scanChunkHybrid(getSlot func(int) []byte, query []byte, queryBlockNorms []float32, startIdx, endIdx, k int, vectorSize int, revMap []uint64, filterHash uint8, filterTopic uint32, fullDim int, hybridCfg *HybridConfig) []SearchResult {
	h := make(scoreHeap, 0, k)

	for idx := startIdx; idx < endIdx; idx++ {
		id := revMap[idx]
		if filterTopic != 0 && keys.UnpackTopicID(id) != filterTopic {
			continue
		}
		slot := getSlot(idx)
		if len(slot) < vectorSize {
			continue
		}

		hashByte := slot[0]
		if filterHash != 0 && hashByte != filterHash {
			continue
		}

		vecData := slot[hashSize:vectorSize]

		var score float32
		if len(h) >= k {
			score = DotProductHybridWithPruning(vecData, query, fullDim, hybridCfg, h[0].score, queryBlockNorms)
		} else {
			score = DotProductHybridWithPruning(vecData, query, fullDim, hybridCfg, 0, queryBlockNorms)
		}

		if len(h) < k {
			h = append(h, scoreIndex{score: score, id: id})
			if len(h) == k {
				heap.Init(&h)
			}
		} else if score > h[0].score {
			h[0] = scoreIndex{score: score, id: id}
			heap.Fix(&h, 0)
		}
	}

	results := make([]SearchResult, len(h))
	for i, si := range h {
		results[i] = SearchResult{
			ID:    si.id,
			Score: si.score,
		}
	}
	return results
}

func getTopK(results []SearchResult, k int) []SearchResult {
	if len(results) == 0 {
		return results
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].Score > results[j].Score
	})

	if len(results) > k {
		return results[:k]
	}
	return results
}
