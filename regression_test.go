package meb

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/duynguyendang/meb/dict"
	"github.com/duynguyendang/meb/keys"
	"github.com/duynguyendang/meb/store"
)

// --- 0.1 Dictionary atomicity ---

// TestRegression_GetIDsConcurrent verifies that concurrent resolutions of the
// same brand-new string never mint two different dictionary IDs. Before the
// fix this failed ~271/300 rounds.
func TestRegression_GetIDsConcurrent(t *testing.T) {
	s, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	bad := 0
	for round := 0; round < 100; round++ {
		key := fmt.Sprintf("race:key:%d", round)
		var wg sync.WaitGroup
		start := make(chan struct{})
		ids := make([]uint64, 2)
		errs := make([]error, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				got, err := s.dict.GetIDs([]string{key})
				errs[i] = err
				if err == nil && len(got) == 1 {
					ids[i] = got[0]
				}
			}(i)
		}
		close(start)
		wg.Wait()

		if errs[0] != nil || errs[1] != nil {
			t.Fatalf("round %d: %v / %v", round, errs[0], errs[1])
		}
		if ids[0] != ids[1] {
			bad++
		}
	}
	if bad > 0 {
		t.Errorf("%d/100 rounds produced two IDs for the same string", bad)
	}
}

// TestRegression_TxnRollbackDictCache verifies that rolling back a transaction
// does not leave a string→ID mapping in the dictionary cache.
func TestRegression_TxnRollbackDictCache(t *testing.T) {
	s, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var allocated uint64
	_ = s.Update(func(txn *StoreTxn) error {
		var err error
		allocated, err = txn.GetOrCreateID("ghost:Entity")
		if err != nil {
			return err
		}
		// Resolve the same string again through the pending write of this
		// uncommitted txn — this is the addDocumentWithTopic → metadata-facts
		// path. Neither lookup may leave a cached mapping behind on rollback.
		if _, err := txn.GetOrCreateID("ghost:Entity"); err != nil {
			return err
		}
		if _, err := txn.GetID("ghost:Entity"); err != nil {
			return err
		}
		return context.Canceled // roll back
	})

	if id, err := s.dict.GetID("ghost:Entity"); err == nil {
		t.Errorf("after rollback GetID returned id=%d, err=nil (want not-found)", id)
	}
	if str, err := s.dict.GetString(allocated); err == nil {
		t.Errorf("after rollback GetString(%d) returned %q, err=nil (want not-found)", allocated, str)
	}
}

// --- 0.2 Counter integrity ---

// TestRegression_DuplicateAddCount verifies that re-adding an existing fact does
// not inflate the fact counter.
func TestRegression_DuplicateAddCount(t *testing.T) {
	s, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	f := NewFact("Alice", "knows", "Bob")
	if err := s.AddFact(f); err != nil {
		t.Fatal(err)
	}
	if err := s.AddFact(f); err != nil {
		t.Fatal(err)
	}

	actual := 0
	for range s.Scan("", "", "") {
		actual++
	}
	if got := s.Count(); got != uint64(actual) {
		t.Errorf("Count()=%d but actual triples=%d", got, actual)
	}
}

// TestRegression_DeprecatedCleanupKeyCopy verifies that cleanupDeprecatedTriples
// actually deletes the triples it counts (the old code appended a recycled
// Badger key buffer and deleted the wrong keys).
func TestRegression_DeprecatedCleanupKeyCopy(t *testing.T) {
	s, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	s.SetDefaultFlags(keys.FlagIsDeprecated)
	const n = 1200
	facts := make([]Fact, 0, n)
	for i := 0; i < n; i++ {
		facts = append(facts, NewFact(fmt.Sprintf("dep%04d", i), "p", "o"))
	}
	if err := s.AddFactBatch(facts); err != nil {
		t.Fatal(err)
	}

	deleted := s.cleanupDeprecatedTriples()
	remaining := 0
	for range s.Scan("", "", "") {
		remaining++
	}
	if remaining != 0 {
		t.Errorf("cleanup reported %d deleted but %d/%d triples remain", deleted, remaining, n)
	}
	if got := s.Count(); got != 0 {
		t.Errorf("Count()=%d after cleanup, want 0", got)
	}
}

// --- 0.3 Vector/triple ID space ---

// TestRegression_VectorSearchInTopic verifies the flagship query path:
// a document added to a topic is findable via InTopic + SimilarTo.
func TestRegression_VectorSearchInTopic(t *testing.T) {
	// newTestStore configures a temp SegmentDir; OpenInMemory() does not, and
	// the vector registry needs one even for in-memory stores.
	s := newTestStore(t)

	const topic = 101
	vec := make([]float32, s.vectors.FullDim())
	for i := range vec {
		vec[i] = float32(i%7) / 7
	}
	if err := s.AddDocumentWithTopic(topic, "doc:alpha", []byte("hello"), vec, map[string]any{"kind": "note"}); err != nil {
		t.Fatal(err)
	}

	results, err := s.Find().InTopic(topic).SimilarTo(vec).Limit(5).Execute(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(results) == 0 {
		t.Fatal("InTopic + SimilarTo returned no results (vector key not topic-packed?)")
	}
	if results[0].Key != "doc:alpha" {
		t.Errorf("top result key = %q, want doc:alpha", results[0].Key)
	}
}

// --- 0.5 Memory baseline ---

// TestRegression_MemoryBaseline verifies that opening a store does not eagerly
// reserve hundreds of MB of vector capacity.
func TestRegression_MemoryBaseline(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping memory measurement in short mode")
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	// Small memtables are an explicit test choice, not a store default: the
	// default 64 MiB arenas are Badger's, and shrinking them caps txn size.
	cfg := store.DefaultConfig("")
	cfg.InMemory = true
	cfg.MemTableSize = 8 << 20
	cfg.NumMemtables = 2
	s, err := NewMEBStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	runtime.GC()
	runtime.ReadMemStats(&after)

	deltaMB := int64(after.HeapAlloc-before.HeapAlloc) >> 20
	t.Logf("HeapAlloc delta after OpenInMemory: %d MB", deltaMB)
	if deltaMB > 64 {
		t.Errorf("OpenInMemory allocated %d MB at baseline, want < 64 MB", deltaMB)
	}
}

// TestRegression_TxnFactBatchWarmsDictCache verifies that IDs resolved inside
// a transaction reach the LRU only after commit — a pure-Update ingest path
// must not re-read the dictionary from the LSM forever.
func TestRegression_TxnFactBatchWarmsDictCache(t *testing.T) {
	s := newTestStore(t)
	enc := s.dict.(*dict.Encoder)
	before := enc.Stats()["forward_cache_len"].(int)

	if err := s.Update(func(txn *StoreTxn) error {
		return txn.AddFact(NewFact("cache:s", "cache:p", "cache:o"))
	}); err != nil {
		t.Fatal(err)
	}
	after := enc.Stats()["forward_cache_len"].(int)
	if after < before+3 {
		t.Errorf("forward cache len %d → %d, want at least +3 after commit", before, after)
	}

	_ = s.Update(func(txn *StoreTxn) error {
		if err := txn.AddFact(NewFact("ghost:s", "ghost:p", "ghost:o")); err != nil {
			return err
		}
		return context.Canceled // roll back
	})
	if got := enc.Stats()["forward_cache_len"].(int); got != after {
		t.Errorf("forward cache len changed %d → %d after rollback", after, got)
	}
}
