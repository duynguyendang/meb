package meb

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/duynguyendang/meb/dict"
	"github.com/duynguyendang/meb/keys"
	"github.com/duynguyendang/meb/query"
	"github.com/duynguyendang/meb/vector"

	"github.com/dgraph-io/badger/v4"
	"github.com/klauspost/compress/s2"
)

// StoreTxn wraps a BadgerDB transaction with store-specific helpers.
// Created via MEBStore.View() or MEBStore.Update().
type StoreTxn struct {
	txn   *badger.Txn
	store *MEBStore

	// factDelta tracks net additions (positive) or deletions (negative) made within
	// this transaction. Applied only on commit — never touches m.numFacts mid-txn.
	factDelta int64

	// Post-commit side effects: applied only after txn.Commit() succeeds.
	postCommitFns []func() error
}

// BadgerTxn returns the underlying Badger transaction (for debugging).
func (t *StoreTxn) BadgerTxn() *badger.Txn {
	return t.txn
}

// addPostCommit registers a function to run after the transaction commits successfully.
// Returning an error marks the post-commit phase as failed, which is reported
// to the caller as a committed-but-inconsistent state.
func (t *StoreTxn) addPostCommit(fn func() error) {
	t.postCommitFns = append(t.postCommitFns, fn)
}

// --- Internal helpers (kept for existing code) ---

func (m *MEBStore) withReadTxn(fn func(*badger.Txn) error) error {
	txn := m.db.NewTransaction(false)
	defer txn.Discard()
	return fn(txn)
}

func (m *MEBStore) withWriteTxn(fn func(*badger.Txn) error) error {
	txn := m.db.NewTransaction(true)
	if err := fn(txn); err != nil {
		txn.Discard()
		return err
	}
	return txn.Commit()
}

// --- Public transaction API ---

// View executes a read-only transaction.
func (m *MEBStore) View(fn func(*StoreTxn) error) error {
	txn := m.db.NewTransaction(false)
	defer txn.Discard()
	return fn(&StoreTxn{txn: txn, store: m})
}

// Update executes a read-write transaction with automatic commit/rollback.
// In-memory side effects (counters, mmap caches, dict caches) are applied only
// after the Badger transaction commits successfully, using accumulated deltas.
// BadgerDB SyncWrites: true ensures durability for the transaction path.
// If a post-commit side effect fails the committed transaction is NOT rolled back;
// the error is returned so callers can detect the inconsistency.
func (m *MEBStore) Update(fn func(*StoreTxn) error) error {
	txn := m.db.NewTransaction(true)
	st := &StoreTxn{txn: txn, store: m}
	if err := fn(st); err != nil {
		txn.Discard()
		return err
	}
	if err := txn.Commit(); err != nil {
		return err
	}

	// Apply fact count delta
	if st.factDelta > 0 {
		m.numFacts.Add(uint64(st.factDelta))
	} else if st.factDelta < 0 {
		m.decrementFacts(uint64(-st.factDelta))
	}

	// Apply post-commit side effects (mmap cache updates, dict cache finalization, etc.)
	var postErr error
	for _, fn := range st.postCommitFns {
		if err := fn(); err != nil && postErr == nil {
			postErr = err
		}
	}
	if postErr != nil {
		return fmt.Errorf("commit succeeded but post-commit side effect failed: %w", postErr)
	}
	return nil
}

// --- StoreTxn methods wrapping existing store operations ---

// Scan iterates over facts matching the given subject, predicate, object.
// Uses the store's current topicID.
func (t *StoreTxn) Scan(ctx context.Context, s, p, o string) iterSeq2FactError {
	return t.store.scanWithTxn(ctx, t.txn, s, p, o, t.store.topicID.Load())
}

// ScanInTopic iterates over facts matching the given subject, predicate, object
// within the specified topic.
func (t *StoreTxn) ScanInTopic(ctx context.Context, topicID uint32, s, p, o string) iterSeq2FactError {
	return t.store.scanWithTxn(ctx, t.txn, s, p, o, topicID)
}

// AddFact adds a single fact within the transaction.
func (t *StoreTxn) AddFact(fact Fact) error {
	return t.AddFactBatch([]Fact{fact})
}

// dictCacheEntry is a string↔ID pair finalised only after the owning
// transaction commits (see cacheIDsPostCommit).
type dictCacheEntry struct {
	s  string
	id uint64
}

// cacheIDsPostCommit registers a single hook that warms the dictionary caches
// with IDs resolved inside this transaction. Doing it post-commit is required:
// the InTxn lookup paths deliberately do not cache pending writes.
func (t *StoreTxn) cacheIDsPostCommit(entries []dictCacheEntry) {
	enc, ok := t.store.dict.(*dict.Encoder)
	if !ok || len(entries) == 0 {
		return
	}
	t.addPostCommit(func() error {
		for _, e := range entries {
			enc.CacheID(e.s, e.id)
		}
		return nil
	})
}

// AddFactBatch adds multiple facts within the transaction.
// Uses the store's current topicID.
// Durability is provided by BadgerDB SyncWrites: true (no WAL needed for txn path).
func (t *StoreTxn) AddFactBatch(facts []Fact) error {
	if t.store.config.ReadOnly {
		return fmt.Errorf("cannot add facts in read-only mode")
	}
	var cache []dictCacheEntry
	added, err := t.store.addFactBatchInTxnCounted(t.txn, facts, t.store.topicID.Load(), &cache)
	t.factDelta += int64(added)
	if err == nil {
		t.cacheIDsPostCommit(cache)
	}
	return err
}

// AddFactBatchWithTopic adds multiple facts within the transaction using a specific topicID.
// Durability is provided by BadgerDB SyncWrites: true (no WAL needed for txn path).
func (t *StoreTxn) AddFactBatchWithTopic(facts []Fact, topicID uint32) error {
	var cache []dictCacheEntry
	added, err := t.store.addFactBatchInTxnCounted(t.txn, facts, topicID, &cache)
	t.factDelta += int64(added)
	if err == nil {
		t.cacheIDsPostCommit(cache)
	}
	return err
}

// DeleteFactsBySubject deletes all facts for the given subject within the transaction.
// Uses the store's current topicID.
func (t *StoreTxn) DeleteFactsBySubject(subject string) error {
	deleted, err := t.store.deleteFactsBySubjectInTxn(t.txn, subject, t.store.topicID.Load())
	t.factDelta -= int64(deleted)
	return err
}

// SetContent stores content by ID within the transaction.
func (t *StoreTxn) SetContent(id uint64, data []byte) error {
	return t.store.setContentInTxn(t.txn, id, data)
}

// GetContent retrieves content by ID within the transaction.
func (t *StoreTxn) GetContent(id uint64) ([]byte, error) {
	return t.store.getContentInTxn(t.txn, id)
}

// AddVector adds a vector within the transaction.
// The Badger write is done in-txn; the mmap cache update is deferred to post-commit.
// The vector is stored under a topic-packed key using the store's current topic.
func (t *StoreTxn) AddVector(id uint64, vec []float32) error {
	return t.AddVectorWithTopic(t.store.topicID.Load(), id, vec)
}

// AddVectorWithTopic adds a vector under an explicit topic. Use this when the
// surrounding operation targets a topic other than the store's current one
// (e.g. AddDocumentWithTopic), so the vector key and the metadata facts agree.
func (t *StoreTxn) AddVectorWithTopic(topicID uint32, id uint64, vec []float32) error {
	if err := t.store.addVectorInTxnWithTopic(t.txn, topicID, id, vec, 0); err != nil {
		return err
	}
	st := t.store
	v := make([]float32, len(vec))
	copy(v, vec)
	packedID := keys.PackID(topicID, keys.UnpackLocalID(id))
	t.addPostCommit(func() error {
		return st.vectors.AddToMmapCache(packedID, v, 0)
	})
	return nil
}

// AddVectorWithHash adds a vector with a semantic hash within the transaction.
func (t *StoreTxn) AddVectorWithHash(id uint64, vec []float32, semanticHash uint8) error {
	topicID := t.store.topicID.Load()
	if err := t.store.addVectorInTxnWithTopic(t.txn, topicID, id, vec, semanticHash); err != nil {
		return err
	}
	st := t.store
	v := make([]float32, len(vec))
	copy(v, vec)
	packedID := keys.PackID(topicID, keys.UnpackLocalID(id))
	t.addPostCommit(func() error {
		return st.vectors.AddToMmapCache(packedID, v, semanticHash)
	})
	return nil
}

// DeleteVector deletes a vector within the transaction.
// In-memory registry mutation is deferred to post-commit.
func (t *StoreTxn) DeleteVector(id uint64) bool {
	packedID := keys.PackID(t.store.topicID.Load(), keys.UnpackLocalID(id))
	hasVec := t.store.deleteVectorInTxnDiskOnly(t.txn, packedID)
	if hasVec {
		st := t.store
		vid := packedID
		t.addPostCommit(func() error { st.vectors.Delete(vid); return nil })
	}
	return hasVec
}

// HasVector checks if a vector exists within the transaction.
func (t *StoreTxn) HasVector(id uint64) bool {
	return t.store.vectors.HasVector(keys.PackID(t.store.topicID.Load(), keys.UnpackLocalID(id)))
}

// GetOrCreateID gets or creates a dictionary ID for the given string within the transaction.
// The in-memory cache is populated only after the transaction commits, so a
// rollback cannot leave a dangling string→ID mapping behind.
func (t *StoreTxn) GetOrCreateID(s string) (uint64, error) {
	id, err := t.store.dictGetOrCreateIDInTxn(t.txn, s)
	if err != nil {
		return 0, err
	}
	enc, ok := t.store.dict.(*dict.Encoder)
	if ok {
		key := s
		t.addPostCommit(func() error {
			enc.CacheID(key, id)
			return nil
		})
	}
	return id, nil
}

// GetID gets a dictionary ID for the given string within the transaction.
func (t *StoreTxn) GetID(s string) (uint64, error) {
	return t.store.dictGetIDInTxn(t.txn, s)
}

// GetString resolves a dictionary ID to its string within the transaction.
func (t *StoreTxn) GetString(id uint64) (string, error) {
	return t.store.dictGetStringInTxn(t.txn, id)
}

// DeleteDocument atomically deletes a document (content, vector, facts, dict entry)
// within the transaction. Uses the store's current topicID.
// In-memory vector/dict mutations are deferred to post-commit.
func (t *StoreTxn) DeleteDocument(docKey string) error {
	return t.deleteDocumentInTxnDeferred(docKey, t.store.topicID.Load())
}

// DeleteDocumentWithTopic atomically deletes a document using a specific topicID.
func (t *StoreTxn) DeleteDocumentWithTopic(docKey string, topicID uint32) error {
	return t.deleteDocumentInTxnDeferred(docKey, topicID)
}

func (t *StoreTxn) deleteDocumentInTxnDeferred(docKey string, topicID uint32) error {
	id, err := t.store.dict.GetID(docKey)
	if err != nil {
		if err == dict.ErrNotFound {
			return nil
		}
		return fmt.Errorf("failed to get document ID: %w", err)
	}

	// Delete content
	contentKey := keys.EncodeChunkKey(id)
	if err := t.txn.Delete(contentKey); err != nil {
		return fmt.Errorf("failed to delete content key: %w", err)
	}

	// Delete vector from BadgerDB (defer in-memory delete).
	// Vector keys are topic-packed, matching addVectorInTxnWithTopic.
	packedID := keys.PackID(topicID, keys.UnpackLocalID(id))
	vecKey := keys.EncodeVectorFullKey(packedID)
	if err := t.txn.Delete(vecKey); err != nil {
		return fmt.Errorf("failed to delete vector key: %w", err)
	}
	if t.store.vectors.HasVector(packedID) {
		st := t.store
		vid := packedID
		t.addPostCommit(func() error { st.vectors.Delete(vid); return nil })
	}

	// Delete metadata facts
	metadataPrefix := keys.EncodeTripleSPOPrefix(packedID, 0, 0)

	it := t.txn.NewIterator(badger.DefaultIteratorOptions)
	defer it.Close()

	var deletedCount uint64
	for it.Seek(metadataPrefix); it.ValidForPrefix(metadataPrefix); it.Next() {
		item := it.Item()
		key := item.KeyCopy(nil)
		s, p, o := keys.DecodeTripleKey(key)
		opsKey := keys.EncodeTripleKey(keys.TripleOPSPrefix, s, p, o)
		if err := t.txn.Delete(key); err != nil {
			return err
		}
		if err := t.txn.Delete(opsKey); err != nil {
			return err
		}
		deletedCount++
	}

	if deletedCount > 0 {
		t.factDelta -= int64(deletedCount)
	}

	// Delete dictionary entries (defer cache cleanup to post-commit)
	_ = t.store.dict.(*dict.Encoder).DeleteIDInTxnDiskOnly(t.txn, id, docKey)
	st := t.store
	dKey := docKey
	t.addPostCommit(func() error {
		st.dict.(*dict.Encoder).RemoveFromCaches(dKey, id)
		return nil
	})

	return nil
}

// AddIVFVector adds a vector to the IVF-PQ index.
func (t *StoreTxn) AddIVFVector(topicID uint32, localID uint64, fullVec []float32) error {
	if t.store.ivfpq == nil {
		return fmt.Errorf("IVF-PQ index not configured")
	}
	return t.store.ivfpq.AddVector(t.txn, topicID, localID, fullVec)
}

// AddHNSWVector adds a vector to the HNSW index.
func (t *StoreTxn) AddHNSWVector(topicID uint32, localID uint64, fullVec []float32) error {
	if t.store.hnsw == nil {
		return fmt.Errorf("HNSW index not configured")
	}
	return t.store.hnsw.Insert(context.Background(), topicID, localID, fullVec)
}

// SearchIVFPQ searches the IVF-PQ index directly (bypassing RBO).
func (t *StoreTxn) SearchIVFPQ(ctx context.Context, topicID uint32, queryVec []float32, k int) ([]Result, error) {
	if t.store.ivfpq == nil {
		return nil, fmt.Errorf("IVF-PQ index not configured")
	}
	var results []Result
	for sr, err := range t.store.ivfpq.SearchInTopic(ctx, t.txn, topicID, queryVec, k) {
		if err != nil {
			return nil, err
		}
		key, err := t.store.Dict().GetString(keys.UnpackLocalID(sr.ID))
		if err != nil {
			key = fmt.Sprintf("localID:%d", keys.UnpackLocalID(sr.ID))
		}
		results = append(results, Result{
			ID:    sr.ID,
			Key:   key,
			Score: sr.Score,
		})
	}
	return results, nil
}

// SearchHNSW searches the HNSW index directly (bypassing RBO).
func (t *StoreTxn) SearchHNSW(ctx context.Context, topicID uint32, queryVec []float32, k int) ([]Result, error) {
	if t.store.hnsw == nil {
		return nil, fmt.Errorf("HNSW index not configured")
	}
	var results []Result
	for sr, err := range t.store.hnsw.SearchInTopic(ctx, topicID, queryVec, k) {
		if err != nil {
			return nil, err
		}
		key, err := t.store.Dict().GetString(keys.UnpackLocalID(sr.ID))
		if err != nil {
			key = fmt.Sprintf("localID:%d", keys.UnpackLocalID(sr.ID))
		}
		results = append(results, Result{
			ID:    sr.ID,
			Key:   key,
			Score: sr.Score,
		})
	}
	return results, nil
}

// SearchHybrid uses the RBO to select the optimal search strategy.
func (t *StoreTxn) SearchHybrid(ctx context.Context, queryVec []float32, k int) ([]Result, error) {
	return t.SearchHybridWithFilters(ctx, queryVec, k, nil)
}

// SearchHybridWithFilters is like SearchHybrid but accepts optional FilterOpt filters.
func (t *StoreTxn) SearchHybridWithFilters(ctx context.Context, queryVec []float32, k int, filters []FilterOpt) ([]Result, error) {
	plan := query.Optimize(len(queryVec) > 0, len(filters), estimateSelectivity(filters))

	switch plan.Type {
	case query.PureVectorSearch:
		return t.executeVectorSearch(ctx, queryVec, k)
	case query.PureLFTJ:
		return t.executeLFTJSearch(ctx, filters, k)
	case query.GraphFirst, query.VectorFirst, query.IntersectionFirst:
		return t.executeHybridSearch(ctx, queryVec, k, filters, plan)
	default:
		return t.executeVectorSearch(ctx, queryVec, k)
	}
}

func (t *StoreTxn) executeVectorSearch(ctx context.Context, queryVec []float32, k int) ([]Result, error) {
	var results []Result
	for sr, err := range t.store.Vectors().Search(ctx, queryVec, k) {
		if err != nil {
			return nil, err
		}
		key, err := t.store.Dict().GetString(keys.UnpackLocalID(sr.ID))
		if err != nil {
			key = fmt.Sprintf("localID:%d", keys.UnpackLocalID(sr.ID))
		}
		results = append(results, Result{
			ID:    sr.ID,
			Key:   key,
			Score: sr.Score,
		})
	}
	return results, nil
}

func (t *StoreTxn) executeLFTJSearch(ctx context.Context, filters []FilterOpt, k int) ([]Result, error) {
	if len(filters) == 0 {
		return nil, nil
	}
	b := NewBuilder(t.store)
	for _, f := range filters {
		b = b.Where(f.Predicate, f.Object)
	}
	b.Limit(k)
	return b.Execute(ctx)
}

func (t *StoreTxn) executeHybridSearch(ctx context.Context, queryVec []float32, k int, filters []FilterOpt, plan query.ExecutionPlan) ([]Result, error) {
	if len(filters) == 0 {
		return t.executeVectorSearch(ctx, queryVec, k)
	}

	b := NewBuilder(t.store).
		SimilarTo(queryVec).
		Limit(k)
	for _, f := range filters {
		b = b.Where(f.Predicate, f.Object)
	}
	return b.Execute(ctx)
}

// Exists checks if a fact exists within the transaction.
func (t *StoreTxn) Exists(s, p, o string) bool {
	return t.store.existsInTxn(t.txn, s, p, o)
}

// --- Internal helpers that operate on a given badger.Txn ---

func (m *MEBStore) scanWithTxn(ctx context.Context, txn *badger.Txn, s, p, o string, topicID uint32) iterSeq2FactError {
	sID, pID, oID, sBound, pBound, oBound, err := m.resolveScanIDs(s, p, o)
	if err != nil {
		return func(yield func(Fact, error) bool) {
			yield(Fact{}, err)
		}
	}

	// Pack IDs with the specified topic
	if sBound {
		sID = keys.PackID(topicID, keys.UnpackLocalID(sID))
	}
	if oBound {
		oID = keys.PackID(topicID, keys.UnpackLocalID(oID))
	}

	strategy := selectScanStrategy(sBound, pBound, oBound, sID, pID, oID)
	if !sBound && !oBound && topicID != 0 {
		strategy.prefix = keys.EncodeSPOTopicPrefix(topicID)
		strategy.index = keys.TripleSPOPrefix
	}

	opts := &scanOptions{
		ctx:      ctx,
		s:        s,
		p:        p,
		o:        o,
		sID:      sID,
		pID:      pID,
		oID:      oID,
		sBound:   sBound,
		pBound:   pBound,
		oBound:   oBound,
		strategy: strategy,
		topicID:  topicID,
	}

	return m.scanImplWithTxn(txn, opts)
}

func (m *MEBStore) scanImplWithTxn(txn *badger.Txn, opts *scanOptions) iterSeq2FactError {
	return func(yield func(Fact, error) bool) {
		itOpts := badger.DefaultIteratorOptions
		itOpts.PrefetchValues = true
		it := txn.NewIterator(itOpts)
		defer it.Close()

		scanCtx := opts.ctx
		if scanCtx == nil {
			scanCtx = context.Background()
		}

		for it.Seek(opts.strategy.prefix); it.ValidForPrefix(opts.strategy.prefix); it.Next() {
			select {
			case <-scanCtx.Done():
				yield(Fact{}, scanCtx.Err())
				return
			default:
			}

			item := it.Item()
			key := item.Key()

			if len(key) != keys.TripleKeySize {
				continue
			}

			var result scanResult
			result.foundSID, result.foundPID, result.foundOID = keys.DecodeTripleKey(key)

			if opts.topicID != 0 && keys.UnpackTopicID(result.foundSID) != opts.topicID {
				continue
			}
			if opts.sBound && result.foundSID != opts.sID {
				continue
			}
			if opts.pBound && result.foundPID != opts.pID {
				continue
			}
			if opts.oBound && result.foundOID != opts.oID {
				continue
			}

			result.key = key
			fact, err := m.resolveFactStrings(opts, &result)
			if err != nil {
				yield(Fact{}, err)
				return
			}

			if !yield(fact, nil) {
				return
			}
		}
	}
}

type iterSeq2FactError = func(yield func(Fact, error) bool)

func (m *MEBStore) addFactBatchInTxn(txn *badger.Txn, facts []Fact, topicID uint32) error {
	_, err := m.addFactBatchInTxnCounted(txn, facts, topicID, nil)
	return err
}

// addFactBatchInTxnCounted writes facts into the given transaction and returns the
// count of successfully inserted facts. The caller is responsible for updating the
// store's numFacts counter. When cache is non-nil, resolved string↔ID pairs are
// collected so the caller can finalise them in a post-commit hook.
func (m *MEBStore) addFactBatchInTxnCounted(txn *badger.Txn, facts []Fact, topicID uint32, cache *[]dictCacheEntry) (int, error) {
	if err := validateFacts(facts); err != nil {
		return 0, fmt.Errorf("batch validation failed: %w", err)
	}

	// Deduplicate strings
	type stringRef struct {
		index int
		isObj bool
	}
	factStringRefs := make([][]stringRef, len(facts))
	uniqueStringsMap := make(map[string]int)
	var uniqueStrings []string

	for i, fact := range facts {
		if _, ok := uniqueStringsMap[fact.Subject]; !ok {
			uniqueStringsMap[fact.Subject] = len(uniqueStrings)
			uniqueStrings = append(uniqueStrings, fact.Subject)
		}
		factStringRefs[i] = append(factStringRefs[i], stringRef{index: uniqueStringsMap[fact.Subject], isObj: false})

		if _, ok := uniqueStringsMap[fact.Predicate]; !ok {
			uniqueStringsMap[fact.Predicate] = len(uniqueStrings)
			uniqueStrings = append(uniqueStrings, fact.Predicate)
		}
		factStringRefs[i] = append(factStringRefs[i], stringRef{index: uniqueStringsMap[fact.Predicate], isObj: false})

		if s, ok := fact.Object.(string); ok {
			if _, ok := uniqueStringsMap[s]; !ok {
				uniqueStringsMap[s] = len(uniqueStrings)
				uniqueStrings = append(uniqueStrings, s)
			}
			factStringRefs[i] = append(factStringRefs[i], stringRef{index: uniqueStringsMap[s], isObj: true})
		}
	}

	// Resolve IDs inside the caller's transaction so we get read-your-writes
	// semantics: a string created earlier in this same transaction (e.g. the
	// document key) must map to the same ID here. Using the bulk GetIDs path
	// would open a separate transaction that cannot see uncommitted writes and
	// would mint a second ID for the same string.
	ids := make([]uint64, len(uniqueStrings))
	for i, s := range uniqueStrings {
		id, err := m.dictGetOrCreateIDInTxn(txn, s)
		if err != nil {
			return 0, fmt.Errorf("failed to encode string %q: %w", s, err)
		}
		ids[i] = id
		if cache != nil {
			*cache = append(*cache, dictCacheEntry{s: s, id: id})
		}
	}

	var insertCount int
	var err error
	for i, fact := range facts {
		sID := ids[factStringRefs[i][0].index]
		pID := ids[factStringRefs[i][1].index]

		var oID uint64
		var isInline bool
		if len(factStringRefs[i]) > 2 && factStringRefs[i][2].isObj {
			oID = ids[factStringRefs[i][2].index]
		} else {
			_, oID, err = m.encodeObject(fact.Object)
			if err != nil {
				return 0, fmt.Errorf("failed to encode object for fact %d: %w", i, err)
			}
			isInline = keys.IsInline(oID)
		}

		sID = keys.PackID(topicID, keys.UnpackLocalID(sID))
		if !isInline {
			oID = keys.PackID(topicID, keys.UnpackLocalID(oID))
		}

		hints := keys.EncodeSemanticHints(m.defaultEntityType, uint16(keys.HashSemanticName(fact.Subject)), m.defaultFlags)
		value := encodeTripleValueWithHints(0, 0, hints)

		spoKey := keys.EncodeTripleKey(keys.TripleSPOPrefix, sID, pID, oID)
		opsKey := keys.EncodeTripleKey(keys.TripleOPSPrefix, sID, pID, oID)

		// Check if the fact already exists to avoid double-counting.
		// txn.Set is an upsert — without this check, overwrites would be
		// counted as new facts, inflating numFacts.
		_, spoErr := txn.Get(spoKey)
		if spoErr == badger.ErrKeyNotFound {
			insertCount++
		}

		if err := txn.Set(spoKey, value); err != nil {
			return 0, fmt.Errorf("failed to set SPO key for fact %d: %w", i, err)
		}

		if err := txn.Set(opsKey, value); err != nil {
			return 0, fmt.Errorf("failed to set OPS key for fact %d: %w", i, err)
		}
	}

	return insertCount, nil
}

func (m *MEBStore) deleteFactsBySubjectInTxn(txn *badger.Txn, subject string, topicID uint32) (int, error) {
	sID, err := m.dict.GetID(subject)
	if err != nil {
		return 0, nil
	}

	// Pack subject ID with topic ID — facts are stored with topic-packed IDs
	sID = keys.PackID(topicID, keys.UnpackLocalID(sID))
	if keys.UnpackLocalID(sID) == 0 {
		return 0, nil
	}

	prefix := keys.EncodeTripleSPOPrefix(sID, 0, 0)
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false

	it := txn.NewIterator(opts)

	const maxDeleteBatchSize = 1000
	var spoKeys [][]byte
	var opsKeys [][]byte
	totalDeleted := 0

	flushBatch := func() error {
		if len(spoKeys) == 0 {
			return nil
		}

		for i := 0; i < len(spoKeys); i++ {
			if err := txn.Delete(spoKeys[i]); err != nil {
				return fmt.Errorf("failed to delete SPO key: %w", err)
			}
			if err := txn.Delete(opsKeys[i]); err != nil {
				return fmt.Errorf("failed to delete OPS key: %w", err)
			}
		}

		totalDeleted += len(spoKeys)
		spoKeys = spoKeys[:0]
		opsKeys = opsKeys[:0]
		return nil
	}

	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		key := item.Key()

		s, p, o := keys.DecodeTripleKey(key)

		spoKey := make([]byte, len(key))
		copy(spoKey, key)

		opsKey := keys.EncodeTripleKey(keys.TripleOPSPrefix, s, p, o)

		spoKeys = append(spoKeys, spoKey)
		opsKeys = append(opsKeys, opsKey)

		if len(spoKeys) >= maxDeleteBatchSize {
			if err := flushBatch(); err != nil {
				it.Close()
				return 0, err
			}
		}
	}

	it.Close()

	if err := flushBatch(); err != nil {
		return 0, err
	}

	return totalDeleted, nil
}

func (m *MEBStore) setContentInTxn(txn *badger.Txn, id uint64, data []byte) error {
	compressed := s2.Encode(nil, data)
	key := keys.EncodeChunkKey(id)
	return txn.Set(key, compressed)
}

func (m *MEBStore) getContentInTxn(txn *badger.Txn, id uint64) ([]byte, error) {
	key := keys.EncodeChunkKey(id)
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	data, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	return s2.Decode(nil, data)
}

func (m *MEBStore) addVectorInTxn(txn *badger.Txn, id uint64, vec []float32) error {
	return m.addVectorInTxnWithTopic(txn, m.topicID.Load(), id, vec, 0)
}

func (m *MEBStore) addVectorInTxnWithHash(txn *badger.Txn, id uint64, vec []float32, semanticHash uint8) error {
	return m.addVectorInTxnWithTopic(txn, m.topicID.Load(), id, vec, semanticHash)
}

// addVectorInTxnWithTopic writes a vector under a topic-packed key.
//
// Every 0x11 key is topic-packed (keys.PackID(topicID, localID)) so that
// SearchInTopic can use an LSM prefix scan. Callers pass a raw dictionary ID;
// the topic is applied here. This is the single rule that keeps the vector ID
// space aligned with the triple ID space.
func (m *MEBStore) addVectorInTxnWithTopic(txn *badger.Txn, topicID uint32, id uint64, vec []float32, semanticHash uint8) error {
	if len(vec) != m.vectors.FullDim() {
		return fmt.Errorf("invalid vector dimension: expected %d, got %d", m.vectors.FullDim(), len(vec))
	}

	hybridCfg := m.vectors.HybridConfig()
	hybridData := vector.QuantizeHybrid(vec, hybridCfg)
	hybridSize := len(hybridData)

	valueBuf := make([]byte, 1+hybridSize)
	valueBuf[0] = semanticHash
	copy(valueBuf[1:], hybridData)

	vecKey := keys.EncodeVectorFullKey(keys.PackID(topicID, keys.UnpackLocalID(id)))
	return txn.Set(vecKey, valueBuf)
}

// deleteVectorInTxnDiskOnly deletes only from Badger, leaving in-memory registry intact.
// Used from StoreTxn.DeleteVector which defers registry mutation to post-commit.
func (m *MEBStore) deleteVectorInTxnDiskOnly(txn *badger.Txn, id uint64) bool {
	if !m.vectors.HasVector(id) {
		return false
	}

	vecKey := keys.EncodeVectorFullKey(id)
	if err := txn.Delete(vecKey); err != nil {
		return false
	}
	if err := m.vectors.MarkSnapshotDirty(txn); err != nil {
		slog.Warn("failed to mark snapshot dirty on vector delete", "error", err)
	}
	return true
}

func (m *MEBStore) dictGetOrCreateIDInTxn(txn *badger.Txn, s string) (uint64, error) {
	return m.dict.(*dict.Encoder).GetOrCreateIDInTxn(txn, s)
}

func (m *MEBStore) dictGetIDInTxn(txn *badger.Txn, s string) (uint64, error) {
	return m.dict.(*dict.Encoder).GetIDInTxn(txn, s)
}

func (m *MEBStore) dictGetStringInTxn(txn *badger.Txn, id uint64) (string, error) {
	return m.dict.(*dict.Encoder).GetStringInTxn(txn, id)
}

func (m *MEBStore) existsInTxn(txn *badger.Txn, s, p, o string) bool {
	sID, pID, oID, sBound, pBound, oBound, err := m.resolveScanIDs(s, p, o)
	if err != nil {
		return false
	}

	if sBound {
		sID = keys.PackID(m.topicID.Load(), keys.UnpackLocalID(sID))
	}
	if oBound {
		oID = keys.PackID(m.topicID.Load(), keys.UnpackLocalID(oID))
	}

	prefix := keys.EncodeTripleSPOPrefix(sID, pID, oID)

	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.PrefetchSize = 1
	it := txn.NewIterator(opts)
	defer it.Close()

	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		key := it.Item().Key()
		if len(key) != keys.TripleKeySize {
			continue
		}
		fs, fp, fo := keys.DecodeTripleKey(key)
		if sBound && fs != sID {
			continue
		}
		if pBound && fp != pID {
			continue
		}
		if oBound && fo != oID {
			continue
		}
		return true
	}

	return false
}
