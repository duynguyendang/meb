package meb

import (
	"context"
	"encoding/binary"
	"fmt"
	"iter"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/duynguyendang/meb/circuit"
	"github.com/duynguyendang/meb/dict"
	"github.com/duynguyendang/meb/keys"
	"github.com/duynguyendang/meb/query"
	"github.com/duynguyendang/meb/store"
	"github.com/duynguyendang/meb/vector"

	"github.com/dgraph-io/badger/v4"
)

type MEBStore struct {
	db   *badger.DB
	dict dict.Dictionary

	config *store.Config
	mu     sync.RWMutex

	numFacts              atomic.Uint64
	factsSinceLastPersist atomic.Uint64
	factsSinceGC          atomic.Uint64

	vectors *vector.VectorRegistry
	breaker atomic.Pointer[circuit.Breaker]

	ivfpq *vector.IVFPQIndex
	hnsw  *vector.HNSWIndex

	// TopicID for symmetric bit-packing (24-bit, supports 16M topics)
	topicID atomic.Uint32

	// Default semantic hints applied to facts (can be overridden per fact)
	defaultEntityType uint16
	defaultFlags      uint16

	lastGCTimeNano atomic.Int64

	cleanupStop chan struct{}
	cleanupDone chan struct{}
	cleanupMu   sync.Mutex
	shutdownMu  sync.Mutex
	cleanupGen  atomic.Uint64

	lftjEngine *query.LFTJEngine

	telemetry telemetryManager
	wal       *WAL
}

func (m *MEBStore) loadStats() error {
	return m.withReadTxn(func(txn *badger.Txn) error {
		item, err := txn.Get(keys.KeyFactCount)
		if err == badger.ErrKeyNotFound {
			m.numFacts.Store(0)
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			if len(val) >= 8 {
				count := binary.BigEndian.Uint64(val)
				m.numFacts.Store(count)
			}
			return nil
		})
	})
}

func (m *MEBStore) saveStats() error {
	if m.config.ReadOnly {
		return nil
	}
	return m.withWriteTxn(func(txn *badger.Txn) error {
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, m.numFacts.Load())
		return txn.Set(keys.KeyFactCount, buf)
	})
}

func (m *MEBStore) ensureSchemaVersion() error {
	var storedVersion uint64
	err := m.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(keys.KeySchemaVersion)
		if err == badger.ErrKeyNotFound {
			storedVersion = 0
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			storedVersion = binary.BigEndian.Uint64(val)
			return nil
		})
	})
	if err != nil {
		return err
	}

	if storedVersion == 0 {
		return m.withWriteTxn(func(txn *badger.Txn) error {
			buf := make([]byte, 8)
			binary.BigEndian.PutUint64(buf, keys.CurrentSchemaVersion)
			return txn.Set(keys.KeySchemaVersion, buf)
		})
	}

	if storedVersion != keys.CurrentSchemaVersion {
		return fmt.Errorf("schema version mismatch: stored=%d, current=%d", storedVersion, keys.CurrentSchemaVersion)
	}

	return nil
}

// replayObject reconstructs the original Go type from a WAL entry's
// object string and persisted objType tag. This is lossless — unlike
// the prior heuristic approach, "123" stays "123" when objType is
// walObjString, and reconstructs as int32(123) when objType is walObjInt32.
func replayObject(e walEntry) any {
	switch e.objType {
	case walObjBool:
		return e.object == "true"
	case walObjInt32:
		if v, err := strconv.ParseInt(e.object, 10, 32); err == nil {
			return int32(v)
		}
		return e.object
	case walObjFloat32:
		if v, err := strconv.ParseFloat(e.object, 32); err == nil {
			return float32(v)
		}
		return e.object
	default:
		return e.object
	}
}

func (m *MEBStore) replayWAL() error {
	entries, err := m.wal.ReadAll()
	if err != nil {
		return fmt.Errorf("failed to read WAL: %w", err)
	}
	if len(entries) == 0 {
		return nil
	}

	slog.Info("replaying WAL", "entries", len(entries))

	// Dedup threshold: beyond this, skip the in-memory fact set and
	// replay all WAL entries (AddFactBatch is idempotent at the KV
	// level since BadgerDB keys encode the full triple, so overwrites
	// are harmless). This avoids hoarding a multi-GB map when the
	// database or WAL is very large.
	const dedupMaxEntries = 100000
	skipDedup := len(entries) > dedupMaxEntries

	var facts []Fact
	duplicatesSkipped := 0

	if skipDedup {
		slog.Info("WAL replay skipping dedup (exceeded threshold)", "threshold", dedupMaxEntries)
		facts = make([]Fact, 0, len(entries))
		for _, e := range entries {
			facts = append(facts, Fact{
				Subject:   e.subject,
				Predicate: e.pred,
				Object:    replayObject(e),
			})
		}
	} else {
		// Build set of existing facts to prevent duplicates on replay
		existingFacts, err := m.buildExistingFactSet()
		if err != nil {
			return fmt.Errorf("failed to build existing fact set: %w", err)
		}

		facts = make([]Fact, 0, len(entries))
		for _, e := range entries {
			fact := Fact{
				Subject:   e.subject,
				Predicate: e.pred,
				Object:    replayObject(e),
			}

			factKey := factKeyString(fact)
			if existingFacts[factKey] {
				duplicatesSkipped++
				continue
			}
			facts = append(facts, fact)
		}
	}

	if len(facts) > 0 {
		if err := m.addFactBatchInternal(facts); err != nil {
			return fmt.Errorf("WAL replay addFactBatchInternal failed: %w", err)
		}
	}

	if err := m.wal.Clear(); err != nil {
		return fmt.Errorf("failed to clear WAL after replay: %w", err)
	}

	slog.Info("WAL replay complete",
		"factsReplayed", len(facts),
		"duplicatesSkipped", duplicatesSkipped,
	)
	return nil
}

// buildExistingFactSet scans the SPO index and returns a set of all existing facts.
// Used for WAL replay deduplication.
func (m *MEBStore) buildExistingFactSet() (map[string]bool, error) {
	existing := make(map[string]bool)

	txn := m.db.NewTransaction(false)
	defer txn.Discard()

	itOpts := badger.DefaultIteratorOptions
	itOpts.PrefetchValues = true
	it := txn.NewIterator(itOpts)
	defer it.Close()

	spoPrefix := []byte{keys.TripleSPOPrefix}
	for it.Seek(spoPrefix); it.ValidForPrefix(spoPrefix); it.Next() {
		item := it.Item()
		key := item.KeyCopy(nil)

		if len(key) != keys.TripleKeySize {
			continue
		}

		s, p, o := keys.DecodeTripleKey(key)
		localSID := keys.UnpackLocalID(s)
		localPID := keys.UnpackLocalID(p)

		subject, err := m.dict.GetString(localSID)
		if err != nil {
			continue
		}
		predicate, err := m.dict.GetString(localPID)
		if err != nil {
			continue
		}

		var objectStr string
		if keys.IsInline(o) {
			obj := decodeInlineID(o)
			objectStr = fmt.Sprintf("%v", obj)
		} else {
			localOID := keys.UnpackLocalID(o)
			objectStr, err = m.dict.GetString(localOID)
			if err != nil {
				continue
			}
		}

		factKey := subject + "|" + predicate + "|" + objectStr
		existing[factKey] = true
	}

	return existing, nil
}

// factKeyString generates a unique key for a fact for deduplication.
func factKeyString(f Fact) string {
	objStr := fmt.Sprintf("%v", f.Object)
	return f.Subject + "|" + f.Predicate + "|" + objStr
}

// OpenDefault opens a persistent MEBStore at dataDir with recommended production defaults.
func OpenDefault(dataDir string) (*MEBStore, error) {
	return NewMEBStore(store.DefaultConfig(dataDir))
}

// OpenSafeServing opens a persistent MEBStore optimized for low-memory serving workloads.
func OpenSafeServing(dataDir string) (*MEBStore, error) {
	return NewMEBStore(store.SafeServingConfig(dataDir))
}

// OpenInMemory opens an ephemeral, RAM-only MEBStore ideal for unit testing and scratch environments.
func OpenInMemory() (*MEBStore, error) {
	cfg := store.DefaultConfig("")
	cfg.InMemory = true
	return NewMEBStore(cfg)
}

func NewMEBStore(cfg *store.Config) (*MEBStore, error) {
	if cfg.Verbose {
		slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})))
	}

	slog.Info("initializing MEB store",
		"dataDir", cfg.DataDir,
		"inMemory", cfg.InMemory,
	)

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	db, err := store.OpenBadgerDB(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to open BadgerDB: %w", err)
	}

	slog.Info("BadgerDB opened successfully")

	// Auto-detect GOMEMLIMIT / cgroup RAM ceiling to bound mmap vector cache and dict LRU.
	maxMmapBytes, adaptiveLRU := store.ComputeMemoryBudget(cfg.MemoryLimitBytes, cfg.LRUCacheSize)
	if cfg.MaxMmapBytes > 0 {
		maxMmapBytes = cfg.MaxMmapBytes
	}
	lruSize := cfg.LRUCacheSize
	if lruSize <= 0 || (adaptiveLRU > 0 && adaptiveLRU < lruSize) {
		if adaptiveLRU > 0 {
			lruSize = adaptiveLRU
		}
	}

	dictEncoder, err := dict.NewEncoder(db, lruSize, cfg.NumDictShards)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create dictionary encoder: %w", err)
	}

	vCfg := vector.DefaultConfig()
	vCfg.SegmentDir = cfg.SegmentDir
	vCfg.MaxMmapBytes = maxMmapBytes
	if cfg.VectorSegmentSize > 0 {
		vCfg.SegmentSize = cfg.VectorSegmentSize
	}
	if cfg.AutoPromoteThreshold != 0 {
		vCfg.AutoPromoteThreshold = cfg.AutoPromoteThreshold
	}
	if cfg.VectorFullDim > 0 {
		vCfg.FullDim = cfg.VectorFullDim
	}

	wal, err := NewWAL(cfg.DataDir)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create WAL: %w", err)
	}

	m := &MEBStore{
		db:                db,
		dict:              dictEncoder,
		config:            cfg,
		vectors:           vector.NewRegistry(db, vCfg),
		defaultEntityType: keys.EntityUnknown,
		cleanupStop:       make(chan struct{}),
		cleanupDone:       make(chan struct{}),
		lftjEngine:        query.NewLFTJEngine(db),
		wal:               wal,
	}
	vCfg.OnAutoPromote = func(topicID uint32, annType vector.ANNIndexType, count int64, deltaReplayed int) {
		m.telemetry.Emit("vector_index_promoted", map[string]any{
			"topicID":       topicID,
			"annType":       annType,
			"vectorCount":   count,
			"deltaReplayed": deltaReplayed,
		})
	}
	m.breaker.Store(circuit.NewBreaker(nil))
	m.breaker.Load().OnStateChange(func(oldState, newState circuit.State, err error) {
		m.telemetry.Emit("circuit_state_change", map[string]any{
			"oldState": oldState.String(),
			"newState": newState.String(),
			"error":    err,
		})
	})
	m.topicID.Store(1) // default topic

	if err := m.vectors.LoadSnapshot(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to load vector snapshot: %w", err)
	}

	if err := m.loadStats(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to load stats: %w", err)
	}

	if err := m.ensureSchemaVersion(); err != nil {
		db.Close()
		return nil, fmt.Errorf("schema version check failed: %w", err)
	}

	if err := m.replayWAL(); err != nil {
		db.Close()
		return nil, fmt.Errorf("WAL replay failed: %w", err)
	}

	slog.Info("MEB store initialized successfully", "factCount", m.numFacts.Load())
	go m.runCleanupLoop()
	return m, nil
}

func (m *MEBStore) Reset() error {
	m.shutdownMu.Lock()
	defer m.shutdownMu.Unlock()

	slog.Info("resetting store", "factCount", m.numFacts.Load())

	// Stage 1: resetStop — stop the cleanup loop without holding m.mu for long
	if err := m.resetStop(); err != nil {
		return err
	}

	// Stage 2: resetExecute — expensive operations (DropAll, dict/vector/WAL reset).
	// m.mu is held here but released during the actual DropAll to avoid blocking reads.
	m.mu.Lock()

	// Release m.mu during DropAll so concurrent Scan/Search callers are not blocked for seconds.
	m.mu.Unlock()
	err := m.db.DropAll()
	m.mu.Lock()
	if err != nil {
		m.mu.Unlock()
		return fmt.Errorf("failed to reset database: %w", err)
	}

	// Reset dictionary encoder caches and allocator
	if err := m.dict.Reset(); err != nil {
		m.mu.Unlock()
		return fmt.Errorf("failed to reset dictionary: %w", err)
	}

	// Reset vector registry (defers file IO with tombstone barrier)
	if m.vectors != nil {
		if err := m.vectors.Reset(); err != nil {
			m.mu.Unlock()
			return fmt.Errorf("failed to reset vector registry: %w", err)
		}
	}

	// Clear WAL
	if m.wal != nil {
		if err := m.wal.Clear(); err != nil {
			slog.Warn("failed to clear WAL during reset", "error", err)
		}
	}

	// Reset all atomic counters and state
	m.numFacts.Store(0)
	m.factsSinceLastPersist.Store(0)
	m.factsSinceGC.Store(0)
	m.lastGCTimeNano.Store(0)
	m.topicID.Store(1)
	m.defaultEntityType = 0
	m.defaultFlags = 0

	m.mu.Unlock()

	// Stage 3: resetRestart — recreate channels and spawn new cleanup goroutine
	m.resetRestart()

	slog.Info("store reset complete",
		"dbDropped", true,
		"dictReseted", true,
		"vectorsReseted", true,
		"walCleared", true,
	)
	return nil
}

// resetStop stops the cleanup loop. Must be called without holding m.mu.
func (m *MEBStore) resetStop() error {
	m.cleanupMu.Lock()
	defer m.cleanupMu.Unlock()

	m.cleanupGen.Add(1)

	select {
	case <-m.cleanupStop:
		// already closed
	default:
		close(m.cleanupStop)
	}
	<-m.cleanupDone
	return nil
}

// resetRestart recreates cleanup channels and starts a new cleanup goroutine.
func (m *MEBStore) resetRestart() {
	m.cleanupStop = make(chan struct{})
	m.cleanupDone = make(chan struct{})
	go m.runCleanupLoop()
}

func (m *MEBStore) Close() error {
	m.shutdownMu.Lock()
	defer m.shutdownMu.Unlock()

	slog.Info("closing store", "factCount", m.numFacts.Load())

	// Use cleanupMu to serialize close-and-wait with concurrent Reset() calls.
	m.cleanupMu.Lock()
	m.cleanupGen.Add(1)
	select {
	case <-m.cleanupStop:
		// already closed
	default:
		close(m.cleanupStop)
	}
	<-m.cleanupDone
	m.cleanupMu.Unlock()

	var errs []error

	if !m.config.ReadOnly && m.config.EnableAutoGC {
		gcRatio := m.config.GCRatio
		if gcRatio <= 0 {
			gcRatio = 0.5
		}
		slog.Info("running GC before shutdown", "ratio", gcRatio)
		if err := m.db.RunValueLogGC(gcRatio); err != nil && err != badger.ErrNoRewrite {
			slog.Warn("GC failed", "error", err)
		}
	}

	if !m.config.ReadOnly {
		if err := m.vectors.SaveSnapshot(); err != nil {
			slog.Error("failed to save vector snapshot", "error", err)
			errs = append(errs, fmt.Errorf("save vector snapshot: %w", err))
		}
		if err := m.saveStats(); err != nil {
			slog.Error("failed to save stats", "error", err)
			errs = append(errs, fmt.Errorf("save stats: %w", err))
		}
	}

	if err := m.vectors.Close(); err != nil {
		slog.Error("failed to close vectors", "error", err)
		errs = append(errs, fmt.Errorf("close vectors: %w", err))
	}

	if err := m.dict.Close(); err != nil {
		slog.Error("failed to close dictionary", "error", err)
		errs = append(errs, fmt.Errorf("close dictionary: %w", err))
	}

	if err := m.wal.Close(); err != nil {
		slog.Error("failed to close WAL", "error", err)
		errs = append(errs, fmt.Errorf("close WAL: %w", err))
	}

	if err := m.db.Close(); err != nil {
		slog.Error("failed to close database", "error", err)
		errs = append(errs, fmt.Errorf("close database: %w", err))
	}

	if len(errs) > 0 {
		slog.Warn("store closed with errors", "errorCount", len(errs))
		return fmt.Errorf("close completed with %d errors: %v", len(errs), errs)
	}

	slog.Info("store closed successfully")
	return nil
}

func (m *MEBStore) Count() uint64 {
	return m.numFacts.Load()
}

// decrementFacts subtracts n from the fact counter without underflowing. The
// counter is only a cached statistic (RecalculateStats can rebuild it), so a
// saturating decrement is safer than wrapping around to ~2^64 on a transient
// inconsistency (e.g. cleanup racing with a concurrent delete).
func (m *MEBStore) decrementFacts(n uint64) {
	if n == 0 {
		return
	}
	for {
		cur := m.numFacts.Load()
		var next uint64
		if cur <= n {
			next = 0
		} else {
			next = cur - n
		}
		if m.numFacts.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (m *MEBStore) RecalculateStats() (uint64, error) {
	slog.Info("recalculating stats", "currentCount", m.numFacts.Load())

	var count uint64

	err := m.withReadTxn(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		prefix := []byte{keys.TripleSPOPrefix}
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			if len(item.Key()) == keys.TripleKeySize {
				count++
			}
		}
		return nil
	})

	if err != nil {
		return 0, fmt.Errorf("failed to recalculate stats: %w", err)
	}

	m.numFacts.Store(count)

	if err := m.saveStats(); err != nil {
		return 0, fmt.Errorf("failed to save recalculated stats: %w", err)
	}

	slog.Info("stats recalculated successfully", "newCount", count)
	return count, nil
}

func (m *MEBStore) Vectors() *vector.VectorRegistry {
	return m.vectors
}

func (st *MEBStore) EnableIVFPQ(cfg *vector.IVFPQConfig) error {
	st.ivfpq = vector.NewIVFPQIndex(st.db, cfg, st.vectors.FullDim())
	return nil
}

func (st *MEBStore) EnableHNSW(cfg *vector.HNSWConfig) error {
	st.hnsw = vector.NewHNSWIndex(st.db, cfg, st.vectors.FullDim())
	return nil
}

func (st *MEBStore) TrainIVFPQ(topicID uint32) error {
	if st.ivfpq == nil {
		return fmt.Errorf("IVF-PQ not configured")
	}
	return st.ivfpq.Train(topicID, 0)
}

func (st *MEBStore) IVFPQIndex() *vector.IVFPQIndex {
	return st.ivfpq
}

func (st *MEBStore) HNSWIndex() *vector.HNSWIndex {
	return st.hnsw
}

func (m *MEBStore) LFTJEngine() *query.LFTJEngine {
	return m.lftjEngine
}

func (m *MEBStore) Dict() dict.Dictionary {
	return m.dict
}

func (m *MEBStore) Find() *Builder {
	return NewBuilder(m)
}

// SetTopicID sets the 24-bit topic ID for symmetric bit-packing.
// All facts added after this call will use the new topic ID.
// Supports up to 16M isolated namespaces (topics).
// Panics if topicID is 0 (reserved as invalid).
func (m *MEBStore) SetTopicID(topicID uint32) {
	topicID = topicID & 0xFFFFFF // clamp to 24 bits
	if topicID == 0 {
		panic("SetTopicID: topicID must be non-zero")
	}
	m.topicID.Store(topicID)
}

// TopicID returns the current topic ID.
func (m *MEBStore) TopicID() uint32 {
	return m.topicID.Load()
}

// SetDefaultEntityType sets the default entity type for semantic hints.
// Use keys.EntityFunc, EntityVar, EntityClass, etc.
func (m *MEBStore) SetDefaultEntityType(entityType uint16) {
	m.defaultEntityType = entityType & 0xF
}

// SetDefaultFlags sets the default flags for semantic hints.
// Use keys.FlagIsPublic, FlagIsDeprecated, FlagIsTest, FlagIsGenerated.
func (m *MEBStore) SetDefaultFlags(flags uint16) {
	m.defaultFlags = flags & 0xF
}

func (m *MEBStore) RunValueLogGC(ratio float64) error {
	if ratio <= 0 || ratio > 1 {
		ratio = 0.5
	}

	if err := m.db.RunValueLogGC(ratio); err != nil && err != badger.ErrNoRewrite {
		return fmt.Errorf("failed to run GC on database: %w", err)
	}

	return nil
}

func (m *MEBStore) CircuitBreaker() *circuit.Breaker {
	return m.breaker.Load()
}

func (m *MEBStore) SetCircuitBreakerConfig(config *circuit.Config) {
	m.breaker.Store(circuit.NewBreaker(config))
}

func (m *MEBStore) CircuitBreakerMetrics() circuit.Metrics {
	return m.breaker.Load().Metrics()
}

func (m *MEBStore) CircuitBreakerMetricsSnapshot() circuit.MetricsSnapshot {
	return m.breaker.Load().MetricsSnapshot()
}

func (m *MEBStore) RegisterTelemetrySink(sink TelemetrySink) {
	m.telemetry.Register(sink)
}

func (m *MEBStore) UnregisterTelemetrySink(sink TelemetrySink) {
	m.telemetry.Unregister(sink)
}

// ResolveID maps a store ID back to its string form. It accepts either a raw
// dictionary local ID or a topic-packed ID (as returned by vector search), since
// local IDs are globally unique. Inline primitive IDs are decoded directly.
func (m *MEBStore) ResolveID(id uint64) (string, error) {
	if keys.IsInline(id) {
		return fmt.Sprint(decodeInlineID(id)), nil
	}
	return m.dict.GetString(keys.UnpackLocalID(id))
}

const (
	autoGCThreshold       = 10000
	minGCInterval         = 60 * time.Second
	statsPersistThreshold = 5000
)

func (m *MEBStore) persistStatsIfNeeded(writesAdded uint64) {
	if m.config.ReadOnly {
		return
	}
	total := m.factsSinceLastPersist.Add(writesAdded)
	if total >= statsPersistThreshold {
		if m.factsSinceLastPersist.CompareAndSwap(total, 0) {
			if err := m.saveStats(); err != nil {
				slog.Debug("periodic stats persist failed", "error", err)
			}
		}
	}
}

func (m *MEBStore) triggerAutoGC() {
	if !m.config.EnableAutoGC {
		return
	}

	if m.factsSinceGC.Load() < autoGCThreshold {
		return
	}

	now := time.Now()
	lastNano := m.lastGCTimeNano.Load()
	if lastNano != 0 && now.Sub(time.Unix(0, lastNano)) < minGCInterval {
		return
	}

	gcRatio := m.config.GCRatio
	if gcRatio <= 0 {
		gcRatio = 0.5
	}

	slog.Info("triggering auto-GC", "factsSinceGC", m.factsSinceGC.Load(), "ratio", gcRatio)

	if err := m.db.RunValueLogGC(gcRatio); err != nil && err != badger.ErrNoRewrite {
		slog.Warn("auto-GC failed for facts DB", "error", err)
		m.telemetry.Emit("gc_failure", map[string]any{
			"db":    "facts",
			"error": err.Error(),
		})
	} else if err == nil {
		slog.Debug("auto-GC completed for facts DB")
	}

	m.factsSinceGC.Store(0)
	m.lastGCTimeNano.Store(now.UnixNano())
}

const cleanupInterval = 5 * time.Minute

const (
	defaultMaxFacts = 0 // 0 = unlimited
)

func (m *MEBStore) SetRetention(maxFacts uint64) error {
	if maxFacts == 0 {
		return nil
	}
	current := m.numFacts.Load()
	if current <= maxFacts {
		return nil
	}

	slog.Info("retention policy triggered",
		"currentFacts", current,
		"maxFacts", maxFacts,
		"excess", current-maxFacts,
	)

	// Single-pass incremental deletion: scan SPO index and delete facts
	// until numFacts <= maxFacts. SPO keys are sorted by subject ID,
	// so deletion order is deterministic (FIFO by subject insertion order).
	totalDeleted := uint64(0)

	err := m.withWriteTxn(func(txn *badger.Txn) error {
		itOpts := badger.DefaultIteratorOptions
		itOpts.PrefetchValues = true
		it := txn.NewIterator(itOpts)
		defer it.Close()

		spoPrefix := []byte{keys.TripleSPOPrefix}
		var batchKeys [][]byte

		for it.Seek(spoPrefix); it.ValidForPrefix(spoPrefix) && m.numFacts.Load()-totalDeleted-uint64(len(batchKeys)/2) > maxFacts; it.Next() {
			item := it.Item()
			key := item.Key()

			if len(key) != keys.TripleKeySize {
				continue
			}

			s, p, o := keys.DecodeTripleKey(key)
			spoKey := make([]byte, len(key))
			copy(spoKey, key)
			opsKey := keys.EncodeTripleKey(keys.TripleOPSPrefix, s, p, o)

			batchKeys = append(batchKeys, spoKey, opsKey)

			// Flush in batches to avoid large transactions
			if len(batchKeys) >= 200 {
				for _, k := range batchKeys {
					if err := txn.Delete(k); err != nil {
						return fmt.Errorf("failed to delete key: %w", err)
					}
				}
				totalDeleted += uint64(len(batchKeys) / 2)
				batchKeys = batchKeys[:0]
			}
		}

		// Flush remaining
		for _, k := range batchKeys {
			if err := txn.Delete(k); err != nil {
				return fmt.Errorf("failed to delete key: %w", err)
			}
		}
		totalDeleted += uint64(len(batchKeys) / 2)

		return nil
	})

	if err != nil {
		slog.Warn("retention cleanup failed", "error", err)
		return err
	}

	// Update fact count to match actual deletions
	if totalDeleted > 0 {
		m.decrementFacts(totalDeleted)
	}

	m.telemetry.Emit("retention", map[string]any{
		"currentFacts": m.numFacts.Load(),
		"maxFacts":     maxFacts,
		"factsDeleted": totalDeleted,
	})

	slog.Info("retention cleanup complete",
		"currentFacts", m.numFacts.Load(),
		"factsDeleted", totalDeleted,
	)

	return nil
}

func (m *MEBStore) runCleanupLoop() {
	myGen := m.cleanupGen.Load()
	defer close(m.cleanupDone)

	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.cleanupStop:
			return
		case <-ticker.C:
			// If cleanupGen has changed since we started, another Reset() is
			// running — exit so the new goroutine can take over.
			if m.cleanupGen.Load() != myGen {
				return
			}
			m.runCleanup()
			// Check generation again after runCleanup completes — a Reset()
			// that started during runCleanup() increments cleanupGen, and
			// without this check we'd continue with stale state.
			if m.cleanupGen.Load() != myGen {
				return
			}
		}
	}
}

func (m *MEBStore) runCleanup() {
	if m.config.ReadOnly {
		return
	}

	slog.Debug("running periodic cleanup")

	// Phase 1: Delete deprecated triples from disk
	deleted := m.cleanupDeprecatedTriples()
	if deleted > 0 {
		slog.Info("deprecated triples cleaned up", "count", deleted)
		m.telemetry.Emit("deprecated_cleanup", map[string]any{
			"count": deleted,
		})
	}

	// Phase 2: Clean up orphaned dictionary entries
	dictCleaned, err := m.cleanupOrphanedDictEntries(nil)
	if err != nil {
		slog.Warn("orphaned dict cleanup skipped", "error", err)
	} else if dictCleaned > 0 {
		slog.Info("orphaned dictionary entries cleaned up", "count", dictCleaned)
		m.telemetry.Emit("dict_orphan_cleanup", map[string]any{
			"count": dictCleaned,
		})
	}

	// Phase 3: Clean up orphaned vectors (in BadgerDB, not in-memory cache)
	vecCleaned := m.cleanupOrphanedVectors()
	if vecCleaned > 0 {
		slog.Info("orphaned vectors cleaned up", "count", vecCleaned)
		m.telemetry.Emit("vector_orphan_cleanup", map[string]any{
			"count": vecCleaned,
		})
	}

	// Phase 3b: Run one incremental HNSW compaction batch for any topic crossing tombstone threshold
	if m.hnsw != nil {
		for _, tid := range m.hnsw.ActiveTopics() {
			if m.hnsw.ShouldCompact(tid) {
				if processed, done, err := m.hnsw.CompactIncremental(context.Background(), tid, 0); err != nil {
					slog.Warn("incremental HNSW compaction failed", "topicID", tid, "error", err)
				} else if processed > 0 {
					slog.Info("incremental HNSW compaction tick",
						"topicID", tid,
						"processed", processed,
						"passDone", done,
					)
				}
			}
		}
	}

	// Phase 4: Run GC on unified DB
	if err := m.db.RunValueLogGC(0.5); err != nil && err != badger.ErrNoRewrite {
		slog.Debug("periodic GC failed", "error", err)
		m.telemetry.Emit("gc_failure", map[string]any{
			"error": err.Error(),
		})
	} else if err == nil {
		slog.Debug("periodic GC completed")
	}
}

func (m *MEBStore) cleanupDeprecatedTriples() int {
	const batchSize = 500
	totalDeleted := 0

	err := m.withWriteTxn(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = true
		it := txn.NewIterator(opts)
		defer it.Close()

		prefix := []byte{keys.TripleSPOPrefix}
		var keysToDelete [][]byte
		deletedInBatch := 0

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			key := item.Key()

			if len(key) < keys.TripleKeySize {
				continue
			}

			val, err := item.ValueCopy(nil)
			if err != nil {
				return fmt.Errorf("failed to read value: %w", err)
			}

			if len(val) < 16 {
				continue
			}

			packed := binary.BigEndian.Uint64(val[8:16])
			hints := uint16(packed >> 48)
			_, _, flags := keys.DecodeSemanticHints(hints)

			if flags&keys.FlagIsDeprecated == 0 {
				continue
			}

			keysToDelete = append(keysToDelete, item.KeyCopy(nil))

			s, p, o := keys.DecodeTripleKey(key)
			opsKey := keys.EncodeTripleKey(keys.TripleOPSPrefix, s, p, o)
			keysToDelete = append(keysToDelete, opsKey)

			deletedInBatch++
			totalDeleted++

			if deletedInBatch >= batchSize {
				for _, k := range keysToDelete {
					if err := txn.Delete(k); err != nil {
						return fmt.Errorf("failed to delete key: %w", err)
					}
				}
				keysToDelete = keysToDelete[:0]
				deletedInBatch = 0
			}
		}

		if len(keysToDelete) > 0 {
			for _, k := range keysToDelete {
				if err := txn.Delete(k); err != nil {
					return fmt.Errorf("failed to delete key: %w", err)
				}
			}
		}

		return nil
	})

	if err != nil {
		slog.Warn("deprecated cleanup failed", "error", err)
		m.telemetry.Emit("deprecated_cleanup_failed", map[string]any{
			"error": err.Error(),
		})
	}

	if totalDeleted > 0 {
		m.decrementFacts(uint64(totalDeleted))
	}

	return totalDeleted
}

// subjectScanBatchSize bounds how many subject IDs are buffered before a
// batched dictionary resolution in ScanSubjects/ScanSubjectsByPrefix.
// 4096 IDs ≈ 32KB of scratch — bounded even on memory-constrained deployments.
const subjectScanBatchSize = 4096

// ScanSubjectsByPrefix returns all subjects starting with the given prefix string.
// Uses SPO index with LSM-tree prefix scan - O(log N + k) where k is number of results.
// The prefix is matched against the full subject string (e.g., "project/pkg/" matches
// all subjects under that path like "project/pkg/server/server.go:NewServer").
// Returns empty iterator if no matches found (never returns error for "not found").
// ScanSubjects returns all subjects in the store by scanning the SPO index.
// Warning: This performs a full table scan.
func (m *MEBStore) ScanSubjects(ctx context.Context) iter.Seq[string] {
	return func(yield func(string) bool) {
		txn := m.db.NewTransaction(false)
		defer txn.Discard()

		itOpts := badger.DefaultIteratorOptions
		itOpts.PrefetchValues = false
		it := txn.NewIterator(itOpts)
		defer it.Close()

		spoPrefix := []byte{keys.TripleSPOPrefix}
		var lastSubjectID uint64
		first := true

		// Batched dictionary resolution: buffer unique subject IDs in chunks,
		// then resolve each chunk with a single GetStrings call instead of a
		// point lookup per subject. 4096 IDs ≈ 32KB — bounded even on
		// memory-constrained deployments.
		var localIDs []uint64
		flush := func() bool {
			if len(localIDs) == 0 {
				return true
			}
			subjects, err := m.dict.GetStrings(localIDs)
			localIDs = localIDs[:0]
			if err != nil {
				// A failed batch aborts the chunk (matches per-item skip-on-error)
				return true
			}
			for _, subjectStr := range subjects {
				if subjectStr == "" {
					continue // missing dictionary entry
				}
				if !yield(subjectStr) {
					return false
				}
			}
			return true
		}

		for it.Seek(spoPrefix); it.ValidForPrefix(spoPrefix); it.Next() {
			select {
			case <-ctx.Done():
				return
			default:
			}

			item := it.Item()
			key := item.Key()

			if len(key) != keys.TripleKeySize {
				continue
			}

			s, _, _ := keys.DecodeTripleKey(key)
			localID := keys.UnpackLocalID(s)

			// SPO keys are sorted by subject ID — deduplicate consecutive entries
			if !first && localID == lastSubjectID {
				continue
			}
			lastSubjectID = localID
			first = false

			localIDs = append(localIDs, localID)
			if len(localIDs) >= subjectScanBatchSize {
				if !flush() {
					return
				}
			}
		}
		flush()
	}
}

func (m *MEBStore) ScanSubjectsByPrefix(ctx context.Context, prefix string) iter.Seq[string] {
	return func(yield func(string) bool) {
		if prefix == "" {
			return
		}

		txn := m.db.NewTransaction(false)
		defer txn.Discard()

		itOpts := badger.DefaultIteratorOptions
		itOpts.PrefetchValues = false
		it := txn.NewIterator(itOpts)
		defer it.Close()

		spoPrefix := []byte{keys.TripleSPOPrefix}

		// Batched dictionary resolution (same pattern as ScanSubjects).
		var localIDs []uint64
		flush := func() bool {
			if len(localIDs) == 0 {
				return true
			}
			subjects, err := m.dict.GetStrings(localIDs)
			localIDs = localIDs[:0]
			if err != nil {
				return true // skip chunk on error (matches per-item skip-on-error)
			}
			for _, subjectStr := range subjects {
				if subjectStr == "" || !hasPrefix(subjectStr, prefix) {
					continue
				}
				if !yield(subjectStr) {
					return false
				}
			}
			return true
		}

		for it.Seek(spoPrefix); it.ValidForPrefix(spoPrefix); it.Next() {
			select {
			case <-ctx.Done():
				return
			default:
			}

			item := it.Item()
			key := item.Key()

			if len(key) != keys.TripleKeySize {
				continue
			}

			s, _, _ := keys.DecodeTripleKey(key)
			localID := keys.UnpackLocalID(s)

			localIDs = append(localIDs, localID)
			if len(localIDs) >= subjectScanBatchSize {
				if !flush() {
					return
				}
			}
		}
		flush()
	}
}

// FindSubjectsByObject returns all subjects matching exact predicate and object.
// Uses SPO index scan across ALL topics - does not filter by current topicID.
// Returns empty iterator if no matches found (never returns error for "not found").
func (m *MEBStore) FindSubjectsByObject(ctx context.Context, predicate, object string) iter.Seq[string] {
	return func(yield func(string) bool) {
		if predicate == "" || object == "" {
			return
		}

		// Scan SPO index with predicate only (works across all topics)
		// Then filter by object value manually
		for fact, err := range m.ScanContext(ctx, "", predicate, "") {
			if err != nil {
				continue
			}

			// Check if object matches — handle both string and inline-encoded types.
			var matches bool
			if objStr, ok := fact.Object.(string); ok {
				matches = objStr == object
			} else {
				matches = fmt.Sprintf("%v", fact.Object) == object
			}
			if matches {
				if !yield(fact.Subject) {
					return
				}
			}
		}
	}
}

// FilterOpt is a filter option for hybrid search.
type FilterOpt struct {
	Predicate string
	Object    interface{}
}

func estimateSelectivity(filters []FilterOpt) float64 {
	if len(filters) == 0 {
		return 1.0
	}
	return 0.1
}

// hasPrefix checks if s starts with prefix.
// Unlike strings.HasPrefix, returns false for empty prefix (used to skip
// full-table scans in ScanSubjectsByPrefix).
func hasPrefix(s, prefix string) bool {
	if prefix == "" {
		return false
	}
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// StoreHealth provides operational metrics for debugging and monitoring.
// All values are atomically or lock-protected reads; safe to call concurrently.
type StoreHealth struct {
	NumFacts              uint64                  `json:"num_facts"`
	NumVectors            int64                   `json:"num_vectors"`
	VectorFullDim         int                     `json:"vector_full_dim"`
	VectorCapacity        int                     `json:"vector_capacity"`
	WALSizeBytes          int64                   `json:"wal_size_bytes,omitempty"`
	ReadOnly              bool                    `json:"read_only"`
	CircuitBreakerState   string                  `json:"circuit_breaker_state"`
	CircuitBreakerMetrics circuit.MetricsSnapshot `json:"circuit_breaker_metrics,omitempty"`
	LastGCTimeNano        int64                   `json:"last_gc_time_nano"`
	StoreOpen             bool                    `json:"store_open"`
	LSMSize               int64                   `json:"lsm_size_bytes,omitempty"`
	ValueLogSize          int64                   `json:"value_log_size_bytes,omitempty"`
	DiskUsage             int64                   `json:"disk_usage_bytes,omitempty"`
	MemoryInUse           uint64                  `json:"memory_in_use_bytes,omitempty"`
}

// DebugInfo returns a snapshot of store health metrics.
// Safe to call concurrently; all reads are atomic or lock-protected.
func (m *MEBStore) DebugInfo() StoreHealth {
	health := StoreHealth{
		NumFacts:       m.numFacts.Load(),
		ReadOnly:       m.config.ReadOnly,
		LastGCTimeNano: m.lastGCTimeNano.Load(),
		StoreOpen:      m.db != nil && !m.db.IsClosed(),
	}

	if m.db != nil {
		health.LSMSize, health.ValueLogSize = m.db.Size()
		health.DiskUsage = health.LSMSize + health.ValueLogSize
	}

	if m.vectors != nil {
		health.NumVectors = int64(m.vectors.Count())
		health.VectorFullDim = m.vectors.FullDim()
		health.VectorCapacity = m.vectors.VectorCapacity()
	}

	// Circuit breaker state (best-effort)
	if b := m.breaker.Load(); b != nil {
		health.CircuitBreakerState = b.State().String()
		health.CircuitBreakerMetrics = b.MetricsSnapshot()
	}

	// WAL size (best-effort, may fail for in-memory mode)
	if m.wal != nil && m.wal.WALPath() != "" {
		if info, err := os.Stat(m.wal.WALPath()); err == nil {
			health.WALSizeBytes = info.Size()
		}
	}

	// Go heap currently in use (best-effort; the read is STW-pauseless)
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	health.MemoryInUse = ms.Alloc

	return health
}

// Health returns a snapshot of store health metrics. It is a convenience alias
// for DebugInfo, suited to monitoring/health endpoints. Safe to call at any
// time (including after Close); values simply reflect the closed state.
func (m *MEBStore) Health() StoreHealth {
	return m.DebugInfo()
}
