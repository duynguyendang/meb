package dict

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"

	"github.com/dgraph-io/badger/v4"
	"github.com/duynguyendang/meb/utils"
	"github.com/hashicorp/golang-lru/v2/expirable"
)

var (
	ErrNotFound = errors.New("key not found in dictionary")
)

const (
	dictForwardPrefix = byte(0x80)
	dictReversePrefix = byte(0x81)
)

type Encoder struct {
	db *badger.DB

	forwardCache *lruCache[string, uint64]
	reverseCache *lruCache[uint64, string]

	// createMu serialises the check-then-create phase of GetIDs. Badger's
	// conflict detection is disabled in the Ingest-Heavy profile, so relying
	// on it alone would let two concurrent callers mint different IDs for the
	// same string. Reads (cache / db.View) stay outside the lock.
	createMu sync.Mutex

	allocator *ShardedAllocator
	cacheSize int
}

type lruCache[K comparable, V any] struct {
	cache *expirable.LRU[K, V]
	mu    sync.RWMutex
}

func newLRUCache[K comparable, V any](size int) *lruCache[K, V] {
	return &lruCache[K, V]{
		cache: expirable.NewLRU[K, V](size, nil, 0),
	}
}

func (c *lruCache[K, V]) Get(key K) (V, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cache.Get(key)
}

func (c *lruCache[K, V]) Add(key K, value V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cache.Add(key, value)
}

func (c *lruCache[K, V]) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cache.Len()
}

func (c *lruCache[K, V]) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cache.Purge()
}

func NewEncoder(db *badger.DB, cacheSize int, numShards int) (*Encoder, error) {
	allocator, err := NewShardedAllocator(db, DefaultBlockSize, numShards)
	if err != nil {
		return nil, fmt.Errorf("failed to create range allocator: %w", err)
	}

	enc := &Encoder{
		db:           db,
		forwardCache: newLRUCache[string, uint64](cacheSize),
		reverseCache: newLRUCache[uint64, string](cacheSize),
		allocator:    allocator,
		cacheSize:    cacheSize,
	}

	return enc, nil
}

func (e *Encoder) GetOrCreateID(s string) (uint64, error) {
	if id, ok := e.forwardCache.Get(s); ok && id != 0 {
		return id, nil
	}

	key := makeDictForwardKey(s)

	// Single read-write txn to check-then-act atomically. createMu also covers
	// the GetIDs create phase: with conflict detection disabled (Ingest-Heavy),
	// the single-string and bulk paths must not mint different IDs for the
	// same string. In-txn creation (GetOrCreateIDInTxn) cannot take this lock —
	// it would have to hold it for the caller's whole transaction — and still
	// relies on Badger conflict detection.
	e.createMu.Lock()
	defer e.createMu.Unlock()

	var id uint64
	err := e.db.Update(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err == nil {
			return item.Value(func(val []byte) error {
				id = binary.BigEndian.Uint64(val)
				return nil
			})
		}
		if err != badger.ErrKeyNotFound {
			return err
		}

		newID, err := e.allocator.Allocate()
		if err != nil {
			return fmt.Errorf("failed to allocate ID: %w", err)
		}

		idBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(idBytes, newID)
		if err := txn.Set(key, idBytes); err != nil {
			return err
		}

		reverseKey := makeDictReverseKey(newID)
		if err := txn.Set(reverseKey, []byte(s)); err != nil {
			return err
		}

		id = newID
		return nil
	})
	if err != nil {
		return 0, err
	}

	e.forwardCache.Add(s, id)
	e.reverseCache.Add(id, s)
	return id, nil
}

// GetIDs resolves a batch of strings to dictionary IDs, allocating new IDs for
// strings that are not yet present.
//
// Concurrency: the authoritative check-then-create runs in bounded db.Update
// transactions, serialised by createMu (also taken by GetOrCreateID) so two
// concurrent callers can never mint different IDs for the same string —
// including when conflict detection is disabled in the Ingest-Heavy profile.
// ErrConflict from a writer on another path is retried within the lock; on
// retry the competitor's committed ID is adopted. (The previous implementation
// did a db.View followed by a separate WriteBatch, which raced and produced a
// split-brain dictionary — see TestRegression_GetIDsConcurrent.)
func (e *Encoder) GetIDs(keys []string) ([]uint64, error) {
	results := make([]uint64, len(keys))
	if len(keys) == 0 {
		return results, nil
	}

	// Deduplicate the input so each distinct string is resolved once.
	uniqueIndex := make(map[string]int, len(keys))
	unique := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, ok := uniqueIndex[k]; !ok {
			uniqueIndex[k] = len(unique)
			unique = append(unique, k)
		}
	}

	uniqueIDs := make([]uint64, len(unique))
	var misses []int

	// Phase 1: in-memory cache.
	for i, k := range unique {
		if id, ok := e.forwardCache.Get(k); ok && id != 0 {
			uniqueIDs[i] = id
		} else {
			misses = append(misses, i)
		}
	}

	if len(misses) > 0 {
		// Phase 2: read existing entries (optimization only — the authoritative
		// check-then-create happens in Phase 3 under a write transaction).
		var toCreate []int
		if err := e.db.View(func(txn *badger.Txn) error {
			for _, i := range misses {
				key := makeDictForwardKey(unique[i])
				item, err := txn.Get(key)
				if err == badger.ErrKeyNotFound {
					toCreate = append(toCreate, i)
					continue
				}
				if err != nil {
					return err
				}
				var id uint64
				if err := item.Value(func(val []byte) error {
					id = binary.BigEndian.Uint64(val)
					return nil
				}); err != nil {
					return err
				}
				uniqueIDs[i] = id
			}
			return nil
		}); err != nil {
			return nil, err
		}

		if len(toCreate) > 0 {
			slog.Debug("dictionary allocating new IDs", "count", len(toCreate))

			startID, err := e.allocator.AllocateBatch(uint64(len(toCreate)))
			if err != nil {
				return nil, fmt.Errorf("failed to allocate batch: %w", err)
			}

			// Phase 3: authoritative check-then-create in bounded write
			// transactions (see createIDsInChunks for why this is chunked).
			if err := e.createIDsInChunks(unique, toCreate, uniqueIDs, startID); err != nil {
				return nil, err
			}
		}

		// Phase 4: populate caches only after the write transaction committed.
		for _, i := range misses {
			if id := uniqueIDs[i]; id != 0 {
				e.forwardCache.Add(unique[i], id)
				e.reverseCache.Add(id, unique[i])
			}
		}
	}

	for i, k := range keys {
		results[i] = uniqueIDs[uniqueIndex[k]]
	}

	return results, nil
}

const (
	// createChunkSize bounds the number of strings written in one Badger
	// transaction. An unbounded db.Update fails with ErrTxnTooBig on large
	// batches; the old WriteBatch path split itself automatically.
	createChunkSize  = 1000
	maxCreateRetries = 16
)

// createIDsInChunks performs the authoritative check-then-create in bounded
// write transactions. Each string is independent, so chunking is safe: a
// string already committed by another writer is adopted, and the remaining
// slots keep their reserved IDs. createMu is held (with defer) across all
// chunks so concurrent GetIDs/GetOrCreateID callers cannot split the
// dictionary, even with Badger conflict detection disabled.
func (e *Encoder) createIDsInChunks(unique []string, slots []int, ids []uint64, startID uint64) error {
	e.createMu.Lock()
	defer e.createMu.Unlock()

	for start := 0; start < len(slots); start += createChunkSize {
		end := min(start+createChunkSize, len(slots))
		chunk := slots[start:end]
		var err error
		for attempt := 0; attempt < maxCreateRetries; attempt++ {
			err = e.db.Update(func(txn *badger.Txn) error {
				for slot, i := range chunk {
					k := unique[i]
					key := makeDictForwardKey(k)
					item, err := txn.Get(key)
					if err == nil {
						var id uint64
						if err := item.Value(func(val []byte) error {
							id = binary.BigEndian.Uint64(val)
							return nil
						}); err != nil {
							return err
						}
						ids[i] = id
						continue
					}
					if err != badger.ErrKeyNotFound {
						return err
					}

					newID := startID + uint64(start+slot)
					idBytes := make([]byte, 8)
					binary.BigEndian.PutUint64(idBytes, newID)
					if err := txn.Set(key, idBytes); err != nil {
						return err
					}
					if err := txn.Set(makeDictReverseKey(newID), []byte(k)); err != nil {
						return err
					}
					ids[i] = newID
				}
				return nil
			})
			if err == nil || !errors.Is(err, badger.ErrConflict) {
				break
			}
		}
		if err != nil {
			return fmt.Errorf("failed to create dictionary IDs: %w", err)
		}
	}
	return nil
}

func (e *Encoder) GetString(id uint64) (string, error) {
	if s, ok := e.reverseCache.Get(id); ok && s != "" {
		return s, nil
	}

	key := makeDictReverseKey(id)
	var s string
	err := e.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err == badger.ErrKeyNotFound {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			s = string(val)
			return nil
		})
	})

	if err != nil {
		return "", err
	}

	e.reverseCache.Add(id, s)

	return s, nil
}

func (e *Encoder) GetID(s string) (uint64, error) {
	if id, ok := e.forwardCache.Get(s); ok && id != 0 {
		return id, nil
	}

	key := makeDictForwardKey(s)
	var id uint64
	err := e.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err == badger.ErrKeyNotFound {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			id = binary.BigEndian.Uint64(val)
			return nil
		})
	})

	if err != nil {
		return 0, err
	}

	e.forwardCache.Add(s, id)

	return id, nil
}

// DeleteID removes a string↔ID mapping atomically. The lookup and the deletes
// run in a single write transaction so a concurrent re-create cannot interleave
// between the lookup and the delete.
func (e *Encoder) DeleteID(s string) error {
	var deletedID uint64

	err := e.db.Update(func(txn *badger.Txn) error {
		item, err := txn.Get(makeDictForwardKey(s))
		if err == badger.ErrKeyNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		var id uint64
		if err := item.Value(func(val []byte) error {
			id = binary.BigEndian.Uint64(val)
			return nil
		}); err != nil {
			return err
		}
		if err := txn.Delete(makeDictForwardKey(s)); err != nil {
			return err
		}
		if err := txn.Delete(makeDictReverseKey(id)); err != nil {
			return err
		}
		deletedID = id
		return nil
	})
	if err != nil {
		return err
	}

	if deletedID != 0 {
		e.RemoveFromCaches(s, deletedID)
	}
	return nil
}

func makeDictForwardKey(s string) []byte {
	if len(s) > 255 {
		hash := sha256.Sum256([]byte(s))
		key := make([]byte, 3+len(hash))
		key[0] = dictForwardPrefix
		binary.BigEndian.PutUint16(key[1:3], 0xFFFF)
		copy(key[3:], hash[:])
		return key
	}

	key := make([]byte, 3+len(s))
	key[0] = dictForwardPrefix
	binary.BigEndian.PutUint16(key[1:3], uint16(len(s)))
	copy(key[3:], s)
	return key
}

func makeDictReverseKey(id uint64) []byte {
	key := make([]byte, 9)
	key[0] = dictReversePrefix
	binary.BigEndian.PutUint64(key[1:9], id)
	return key
}

func (e *Encoder) Close() error {
	stats := e.Stats()
	slog.Info("dictionary closed",
		"forwardCacheLen", stats["forward_cache_len"],
		"reverseCacheLen", stats["reverse_cache_len"],
	)

	return nil
}

// Reset clears all dictionary data including caches and allocator state.
// This is used by MEBStore.Reset() to ensure a clean state.
func (e *Encoder) Reset() error {
	slog.Info("resetting dictionary encoder",
		"forwardCacheLen", e.forwardCache.Len(),
		"reverseCacheLen", e.reverseCache.Len(),
	)

	// Clear caches in place under their own locks. Swapping the pointers would
	// race with concurrent readers (e.g. a GetString running in parallel).
	e.forwardCache.Clear()
	e.reverseCache.Clear()

	// Reset allocator
	if err := e.allocator.Reset(); err != nil {
		return fmt.Errorf("failed to reset allocator: %w", err)
	}

	slog.Info("dictionary encoder reset complete")
	return nil
}

func (e *Encoder) Stats() map[string]interface{} {
	return map[string]interface{}{
		"forward_cache_len": e.forwardCache.Len(),
		"reverse_cache_len": e.reverseCache.Len(),
		"next_id":           e.allocator.CurrentID() + 1,
	}
}

// --- Transaction-aware methods ---

// GetOrCreateIDInTxn gets or creates a dictionary ID within an existing transaction.
func (e *Encoder) GetOrCreateIDInTxn(txn *badger.Txn, s string) (uint64, error) {
	if id, ok := e.forwardCache.Get(s); ok && id != 0 {
		return id, nil
	}

	key := makeDictForwardKey(s)
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		// Allocate new ID and write within the same transaction
		return e.allocateNewIDInTxn(txn, s)
	}
	if err != nil {
		return 0, err
	}

	var id uint64
	if err := item.Value(func(val []byte) error {
		id = binary.BigEndian.Uint64(val)
		return nil
	}); err != nil {
		return 0, err
	}

	// Do not cache here: txn.Get also returns pending writes from this
	// uncommitted transaction. Caching such an ID would leave a dangling
	// string→ID mapping in the LRU if the transaction rolls back. The
	// StoreTxn post-commit hook (CacheID) or a later non-txn lookup finalises
	// the cache instead.
	return id, nil
}

func (e *Encoder) allocateNewIDInTxn(txn *badger.Txn, s string) (uint64, error) {
	newID, err := e.allocator.Allocate()
	if err != nil {
		return 0, fmt.Errorf("failed to allocate ID: %w", err)
	}

	key := makeDictForwardKey(s)
	idBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(idBytes, newID)
	if err := txn.Set(key, idBytes); err != nil {
		return 0, err
	}

	reverseKey := makeDictReverseKey(newID)
	if err := txn.Set(reverseKey, []byte(s)); err != nil {
		return 0, err
	}

	// NOTE: deliberately do NOT populate the caches here. This ID belongs to an
	// uncommitted transaction; if the caller rolls back, a cached mapping would
	// permanently point at a non-existent dictionary entry. The owning
	// StoreTxn registers a post-commit hook (CacheID) that finalizes the cache
	// only after the commit succeeds.

	return newID, nil
}

// CacheID records a string↔ID mapping in the in-memory caches. It is intended
// to be called from post-commit hooks, never before a transaction commits.
func (e *Encoder) CacheID(s string, id uint64) {
	if id == 0 {
		return
	}
	e.forwardCache.Add(s, id)
	e.reverseCache.Add(id, s)
}

// GetIDInTxn gets a dictionary ID within an existing transaction.
func (e *Encoder) GetIDInTxn(txn *badger.Txn, s string) (uint64, error) {
	if id, ok := e.forwardCache.Get(s); ok && id != 0 {
		return id, nil
	}

	key := makeDictForwardKey(s)
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}

	var id uint64
	if err := item.Value(func(val []byte) error {
		id = binary.BigEndian.Uint64(val)
		return nil
	}); err != nil {
		return 0, err
	}

	// See GetOrCreateIDInTxn: txn.Get can see uncommitted writes, so only a
	// post-commit hook may populate the cache with this ID.
	return id, nil
}

// GetStringInTxn resolves a dictionary ID to its string within an existing transaction.
func (e *Encoder) GetStringInTxn(txn *badger.Txn, id uint64) (string, error) {
	if s, ok := e.reverseCache.Get(id); ok && s != "" {
		return s, nil
	}

	key := makeDictReverseKey(id)
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}

	var s string
	if err := item.Value(func(val []byte) error {
		s = string(val)
		return nil
	}); err != nil {
		return "", err
	}

	// txn.Get can return a reverse key written by this uncommitted txn; only a
	// post-commit hook may cache an ID→string pair (see CacheID).
	return s, nil
}

// GetStrings resolves multiple IDs to strings in a single operation.
// Missing IDs return empty strings at their position in the result slice.
// The returned slice has the same length as input ids.
// Phase 1 checks the in-memory reverse cache; Phase 2 batch-fetches
// missing IDs from BadgerDB in a single View transaction.
func (e *Encoder) GetStrings(ids []uint64) ([]string, error) {
	results := make([]string, len(ids))

	// Fast path: empty input
	if len(ids) == 0 {
		return results, nil
	}

	// Phase 1: Check reverse cache for each ID
	type missingEntry struct {
		resultIdx int
		id        uint64
	}
	var missing []missingEntry

	e.reverseCache.mu.RLock()
	for i, id := range ids {
		if s, ok := e.reverseCache.cache.Get(id); ok && s != "" {
			results[i] = s
		} else {
			missing = append(missing, missingEntry{resultIdx: i, id: id})
		}
	}
	e.reverseCache.mu.RUnlock()

	// Fast path: all IDs were in cache
	if len(missing) == 0 {
		return results, nil
	}

	// Phase 2: fetch missing IDs from Badger. A cold scan of 1M facts can miss
	// millions of reverse entries; spread those point lookups over parallel
	// read transactions. Each worker writes disjoint result indices.
	workers := 1
	if len(missing) >= 512 {
		workers = min(runtime.GOMAXPROCS(0), len(missing)/256)
		if workers < 1 {
			workers = 1
		}
	}

	fetch := func(entries []missingEntry) error {
		return e.db.View(func(txn *badger.Txn) error {
			key := make([]byte, 1+8)
			key[0] = dictReversePrefix
			for _, m := range entries {
				binary.BigEndian.PutUint64(key[1:], m.id)
				item, err := txn.Get(key)
				if err == badger.ErrKeyNotFound {
					results[m.resultIdx] = "" // missing ID → empty string
					continue
				}
				if err != nil {
					return err
				}
				val, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				// ValueCopy returns a fresh immutable allocation, so the string
				// can safely alias it (saves one copy per resolved ID).
				results[m.resultIdx] = utils.BytesToStringZeroCopy(val)
			}
			return nil
		})
	}

	if workers == 1 {
		if err := fetch(missing); err != nil {
			return nil, err
		}
	} else {
		errs := make([]error, workers)
		perWorker := (len(missing) + workers - 1) / workers
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			start := w * perWorker
			end := min(start+perWorker, len(missing))
			if start >= end {
				break
			}
			wg.Add(1)
			go func(start, end, slot int) {
				defer wg.Done()
				errs[slot] = fetch(missing[start:end])
			}(start, end, w)
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return nil, err
			}
		}
	}

	// Phase 3: Populate cache with fetched values
	e.reverseCache.mu.Lock()
	for _, m := range missing {
		if results[m.resultIdx] != "" {
			e.reverseCache.cache.Add(m.id, results[m.resultIdx])
		}
	}
	e.reverseCache.mu.Unlock()

	return results, nil
}

// DeleteIDInTxnDiskOnly deletes dict entries from Badger only, leaving caches intact.
// The idHint parameter avoids a second lookup when the caller already knows the ID.
// Returns any badger error, or discards the error if the entry was not found.
func (e *Encoder) DeleteIDInTxnDiskOnly(txn *badger.Txn, idHint uint64, s string) error {
	id := idHint
	if id == 0 {
		var err error
		id, err = e.GetIDInTxn(txn, s)
		if err != nil {
			if err == ErrNotFound {
				return nil
			}
			return err
		}
	}

	if err := txn.Delete(makeDictForwardKey(s)); err != nil {
		return err
	}
	return txn.Delete(makeDictReverseKey(id))
}

// RemoveFromCaches removes a string→ID and ID→string mapping from the in-memory caches.
// Used from post-commit hooks to finalize deletions.
func (e *Encoder) RemoveFromCaches(s string, id uint64) {
	e.forwardCache.mu.Lock()
	e.forwardCache.cache.Remove(s)
	e.forwardCache.mu.Unlock()

	e.reverseCache.mu.Lock()
	e.reverseCache.cache.Remove(id)
	e.reverseCache.mu.Unlock()
}
