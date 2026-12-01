package dict

import (
	"fmt"
	"sync"
	"testing"

	"github.com/dgraph-io/badger/v4"
)

// newTestEncoder creates an in-memory Encoder for testing.
func newTestEncoder(t *testing.T) *Encoder {
	t.Helper()

	opts := badger.DefaultOptions("")
	opts.InMemory = true
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatalf("failed to open in-memory BadgerDB: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	enc, err := NewEncoder(db, 100, 0)
	if err != nil {
		t.Fatalf("NewEncoder failed: %v", err)
	}

	return enc
}

// seedEncoder inserts string→ID pairs into the encoder via GetOrCreateID.
// Returns the IDs in the order the strings were provided.
func seedEncoder(t *testing.T, enc *Encoder, strings ...string) []uint64 {
	t.Helper()
	ids := make([]uint64, len(strings))
	for i, s := range strings {
		id, err := enc.GetOrCreateID(s)
		if err != nil {
			t.Fatalf("GetOrCreateID(%q) failed: %v", s, err)
		}
		ids[i] = id
	}
	return ids
}

func TestGetStrings_Empty(t *testing.T) {
	enc := newTestEncoder(t)

	results, err := enc.GetStrings(nil)
	if err != nil {
		t.Fatalf("GetStrings(nil) returned error: %v", err)
	}
	if len(results) != 0 {
		t.Fatalf("GetStrings(nil) returned %d results, want 0", len(results))
	}

	results, err = enc.GetStrings([]uint64{})
	if err != nil {
		t.Fatalf("GetStrings(empty) returned error: %v", err)
	}
	if len(results) != 0 {
		t.Fatalf("GetStrings(empty) returned %d results, want 0", len(results))
	}
}

func TestGetStrings_AllCached(t *testing.T) {
	enc := newTestEncoder(t)
	ids := seedEncoder(t, enc, "alice", "bob", "charlie")

	// First call populates cache
	results, err := enc.GetStrings(ids)
	if err != nil {
		t.Fatalf("GetStrings failed: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}
	if results[0] != "alice" {
		t.Errorf("results[0] = %q, want %q", results[0], "alice")
	}
	if results[1] != "bob" {
		t.Errorf("results[1] = %q, want %q", results[1], "bob")
	}
	if results[2] != "charlie" {
		t.Errorf("results[2] = %q, want %q", results[2], "charlie")
	}
}

func TestGetStrings_AllCached_PreservesOrder(t *testing.T) {
	enc := newTestEncoder(t)
	ids := seedEncoder(t, enc, "x", "y", "z")

	// All from cache
	results, err := enc.GetStrings(ids)
	if err != nil {
		t.Fatalf("GetStrings failed: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}
	if results[0] != "x" || results[1] != "y" || results[2] != "z" {
		t.Errorf("order mismatch: got %v, want [x y z]", results)
	}

	// Reverse order
	reversed := []uint64{ids[2], ids[1], ids[0]}
	results, err = enc.GetStrings(reversed)
	if err != nil {
		t.Fatalf("GetStrings failed: %v", err)
	}
	if results[0] != "z" || results[1] != "y" || results[2] != "x" {
		t.Errorf("order mismatch: got %v, want [z y x]", results)
	}
}

func TestGetStrings_MixedCache(t *testing.T) {
	enc := newTestEncoder(t)
	ids := seedEncoder(t, enc, "alice", "bob", "charlie")

	// Populate cache with first two IDs only
	_, _ = enc.GetStrings([]uint64{ids[0], ids[1]})

	// Now request all three — first two from cache, third from DB
	results, err := enc.GetStrings(ids)
	if err != nil {
		t.Fatalf("GetStrings failed: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}
	if results[0] != "alice" || results[1] != "bob" || results[2] != "charlie" {
		t.Errorf("mismatch: got %v, want [alice bob charlie]", results)
	}
}

func TestGetStrings_MissingIDs(t *testing.T) {
	enc := newTestEncoder(t)

	// Request IDs that don't exist
	results, err := enc.GetStrings([]uint64{1, 2, 3})
	if err != nil {
		t.Fatalf("GetStrings failed: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}
	for i, r := range results {
		if r != "" {
			t.Errorf("results[%d] = %q, want empty string for missing ID", i, r)
		}
	}
}

func TestGetStrings_MixedMissingAndCached(t *testing.T) {
	enc := newTestEncoder(t)
	ids := seedEncoder(t, enc, "alice")

	// Request mix of existing and non-existing IDs
	query := []uint64{ids[0], 9999, ids[0], 8888}
	results, err := enc.GetStrings(query)
	if err != nil {
		t.Fatalf("GetStrings failed: %v", err)
	}
	if len(results) != 4 {
		t.Fatalf("got %d results, want 4", len(results))
	}
	if results[0] != "alice" {
		t.Errorf("results[0] = %q, want %q", results[0], "alice")
	}
	if results[1] != "" {
		t.Errorf("results[1] = %q, want empty string for missing ID 9999", results[1])
	}
	if results[2] != "alice" {
		t.Errorf("results[2] = %q, want %q (duplicate lookup)", results[2], "alice")
	}
	if results[3] != "" {
		t.Errorf("results[3] = %q, want empty string for missing ID 8888", results[3])
	}
}

// TestGetIDsConcurrentNoConflictDetection covers the Ingest-Heavy profile
// (DetectConflicts=false): GetIDs must still mint exactly one ID per string.
func TestGetIDsConcurrentNoConflictDetection(t *testing.T) {
	opts := badger.DefaultOptions("")
	opts.InMemory = true
	opts.DetectConflicts = false
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatalf("failed to open in-memory BadgerDB: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	enc, err := NewEncoder(db, 1000, 4)
	if err != nil {
		t.Fatalf("NewEncoder failed: %v", err)
	}

	const (
		goroutines = 8
		rounds     = 32
		hotKeys    = 4
		batchSize  = hotKeys + 1
	)
	ids := make([][]uint64, goroutines)
	errs := make([]error, goroutines)
	start := make(chan struct{})
	var wg sync.WaitGroup

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for round := 0; round < rounds; round++ {
				batch := make([]string, batchSize)
				for i := 0; i < hotKeys; i++ {
					batch[i] = fmt.Sprintf("hot:%d", i)
				}
				batch[hotKeys] = fmt.Sprintf("unique:%d:%d", g, round)
				got, err := enc.GetIDs(batch)
				if err != nil {
					errs[g] = err
					return
				}
				ids[g] = append(ids[g], got...)
			}
		}(g)
	}
	close(start)
	wg.Wait()

	for g, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d: GetIDs failed: %v", g, err)
		}
	}

	for i := 0; i < hotKeys; i++ {
		want := ids[0][i]
		for g := range ids {
			for r := 0; r < rounds; r++ {
				if got := ids[g][r*batchSize+i]; got != want {
					t.Fatalf("hot key %d: goroutine %d round %d got id=%d, want %d",
						i, g, r, got, want)
				}
			}
		}
	}

	for g := range ids {
		for r := 0; r < rounds; r++ {
			key := fmt.Sprintf("unique:%d:%d", g, r)
			id := ids[g][r*batchSize+hotKeys]
			got, err := enc.GetString(id)
			if err != nil || got != key {
				t.Fatalf("id %d resolves to %q (err=%v), want %q", id, got, err, key)
			}
		}
	}
}

func TestGetIDsLargeBatch(t *testing.T) {
	enc := newTestEncoder(t)
	const n = 100_000
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("bulk:key:%d", i)
	}

	ids, err := enc.GetIDs(keys)
	if err != nil {
		t.Fatalf("GetIDs(%d strings) failed: %v", n, err)
	}
	seen := make(map[uint64]struct{}, n)
	for i, id := range ids {
		if id == 0 {
			t.Fatalf("keys[%d]=%q resolved to id=0", i, keys[i])
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate id %d at index %d", id, i)
		}
		seen[id] = struct{}{}
	}
	for _, i := range []int{0, n / 2, n - 1} {
		got, err := enc.GetString(ids[i])
		if err != nil || got != keys[i] {
			t.Errorf("GetString(%d) = %q (err=%v), want %q", ids[i], got, err, keys[i])
		}
	}
}

func TestGetOrCreateIDConcurrentWithGetIDs(t *testing.T) {
	opts := badger.DefaultOptions("")
	opts.InMemory = true
	opts.DetectConflicts = false
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatalf("failed to open in-memory BadgerDB: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	enc, err := NewEncoder(db, 1000, 4)
	if err != nil {
		t.Fatalf("NewEncoder failed: %v", err)
	}

	for round := 0; round < 50; round++ {
		key := fmt.Sprintf("mixed:%d", round)
		var singleID, bulkID uint64
		var singleErr, bulkErr error
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			singleID, singleErr = enc.GetOrCreateID(key)
		}()
		go func() {
			defer wg.Done()
			<-start
			ids, err := enc.GetIDs([]string{key})
			bulkErr = err
			if err == nil {
				bulkID = ids[0]
			}
		}()
		close(start)
		wg.Wait()

		if singleErr != nil || bulkErr != nil {
			t.Fatalf("round %d: GetOrCreateID err=%v, GetIDs err=%v", round, singleErr, bulkErr)
		}
		if singleID != bulkID {
			t.Fatalf("round %d: GetOrCreateID id=%d, GetIDs id=%d (split-brain)", round, singleID, bulkID)
		}
	}
}
