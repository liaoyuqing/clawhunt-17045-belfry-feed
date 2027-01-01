package store

import (
	"sort"
	"sync"
	"sync/atomic"

	"belfry/model"
)

// Mem is the deterministic in-memory reference backend for the timeline tables.
// It is the grading backend: every table read is counted so tests can assert
// bounded recall without a real database.
//
// Physical layout mirrors the SQL schema: posts, follows, inbox (partitioned
// by user_id + bucket), outbox (author_outbox), archive (cold rows, 90 days),
// tombstones and a hot first-page cache. Reads are served from a sorted index
// per table, so a bounded recall costs O(log n + limit); InboxScan is the legacy
// unindexed full-table scan and costs O(total inbox rows).
type Mem struct {
	mu    sync.RWMutex
	posts map[int64]model.Post
	// following[user] = set of authors the user follows; followers[author] = set of users.
	following map[int64]map[int64]struct{}
	followers map[int64]map[int64]struct{}

	outbox  map[int64]map[int64]model.Entry
	inbox   map[int64]map[int64]model.Entry
	archive map[int64]map[int64]model.Entry
	tomb    map[int64]bool

	// lazily rebuilt sorted (newest first) indexes per table.
	idxInbox   map[int64][]model.Entry
	idxOutbox  map[int64][]model.Entry
	idxArchive map[int64][]model.Entry
	inboxAll   []UserEntry // global sorted view of every inbox row; nil = dirty

	cacheMu sync.Mutex
	cache   map[string][]byte

	maxBatch atomic.Int64
	stats    atomicStats
}

type atomicStats struct {
	inboxRowsWritten    atomic.Int64
	inboxRowsExamined   atomic.Int64
	outboxRowsWritten   atomic.Int64
	outboxRowsExamined  atomic.Int64
	archiveRowsWritten  atomic.Int64
	archiveRowsExamined atomic.Int64
	archiveRowsLoaded   atomic.Int64
	tableReads          atomic.Int64
	cacheGets           atomic.Int64
	cacheHits           atomic.Int64
	unboundedReads      atomic.Int64
}

// NewMem returns an empty in-memory store.
func NewMem() *Mem {
	return &Mem{
		posts:      make(map[int64]model.Post),
		following:  make(map[int64]map[int64]struct{}),
		followers:  make(map[int64]map[int64]struct{}),
		outbox:     make(map[int64]map[int64]model.Entry),
		inbox:      make(map[int64]map[int64]model.Entry),
		archive:    make(map[int64]map[int64]model.Entry),
		tomb:       make(map[int64]bool),
		idxInbox:   make(map[int64][]model.Entry),
		idxOutbox:  make(map[int64][]model.Entry),
		idxArchive: make(map[int64][]model.Entry),
		cache:      make(map[string][]byte),
	}
}

func (m *Mem) PutPost(p model.Post) error {
	m.mu.Lock()
	m.posts[p.ID] = p
	m.mu.Unlock()
	return nil
}

func (m *Mem) GetPost(id int64) (model.Post, bool) {
	m.mu.RLock()
	p, ok := m.posts[id]
	m.mu.RUnlock()
	return p, ok
}

func (m *Mem) Follow(userID, authorID int64) error {
	m.mu.Lock()
	if m.following[userID] == nil {
		m.following[userID] = make(map[int64]struct{})
	}
	if m.followers[authorID] == nil {
		m.followers[authorID] = make(map[int64]struct{})
	}
	m.following[userID][authorID] = struct{}{}
	m.followers[authorID][userID] = struct{}{}
	m.mu.Unlock()
	return nil
}

func (m *Mem) Unfollow(userID, authorID int64) error {
	m.mu.Lock()
	delete(m.following[userID], authorID)
	delete(m.followers[authorID], userID)
	m.mu.Unlock()
	return nil
}

func sortedMembers(inner map[int64]struct{}) []int64 {
	out := make([]int64, 0, len(inner))
	for id := range inner {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// FollowerCount returns len(followers) without materialising the list.
func (m *Mem) FollowerCount(authorID int64) int {
	m.mu.RLock()
	n := len(m.followers[authorID])
	m.mu.RUnlock()
	return n
}

func (m *Mem) Followers(authorID int64) []int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return sortedMembers(m.followers[authorID])
}

func (m *Mem) Following(userID int64) []int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return sortedMembers(m.following[userID])
}

func (m *Mem) Users() []int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	seen := make(map[int64]struct{}, len(m.following)+len(m.inbox)+len(m.followers))
	for u := range m.following {
		seen[u] = struct{}{}
	}
	for u := range m.inbox {
		seen[u] = struct{}{}
	}
	for u := range m.outbox {
		seen[u] = struct{}{}
	}
	return sortedMembers(seen)
}

// ---- per-table sorted indexes (newest first: bucket desc, post id desc) ----

func sortedEntries(box map[int64]model.Entry) []model.Entry {
	out := make([]model.Entry, 0, len(box))
	for _, e := range box {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return model.Before(out[i], out[j]) })
	return out
}

func (m *Mem) inboxIndex(userID int64) []model.Entry {
	if idx, ok := m.idxInbox[userID]; ok {
		return idx
	}
	idx := sortedEntries(m.inbox[userID])
	m.idxInbox[userID] = idx
	return idx
}

func (m *Mem) outboxIndex(authorID int64) []model.Entry {
	if idx, ok := m.idxOutbox[authorID]; ok {
		return idx
	}
	idx := sortedEntries(m.outbox[authorID])
	m.idxOutbox[authorID] = idx
	return idx
}

func (m *Mem) archiveIndex(userID int64) []model.Entry {
	if idx, ok := m.idxArchive[userID]; ok {
		return idx
	}
	idx := sortedEntries(m.archive[userID])
	m.idxArchive[userID] = idx
	return idx
}

// cut returns the index of the first entry that is strictly older than cursor
// (or everything when cursor is nil).
func cut(idx []model.Entry, cur *model.Triple) int {
	if cur == nil {
		return 0
	}
	ce := model.Entry{PostID: cur.PostID, Bucket: cur.Bucket}
	return sort.Search(len(idx), func(i int) bool {
		return !model.Before(idx[i], ce) && !(idx[i].PostID == ce.PostID && idx[i].Bucket == ce.Bucket)
	})
}

// readSlice returns up to limit entries strictly after cursor.
func readSlice(idx []model.Entry, cur *model.Triple, limit int) []model.Entry {
	k := cut(idx, cur)
	n := len(idx) - k
	if limit > 0 && n > limit {
		n = limit
	}
	out := make([]model.Entry, n)
	copy(out, idx[k:k+n])
	return out
}

func (m *Mem) OutboxAppend(e model.Entry) error {
	m.mu.Lock()
	if m.outbox[e.AuthorID] == nil {
		m.outbox[e.AuthorID] = make(map[int64]model.Entry)
	}
	if _, dup := m.outbox[e.AuthorID][e.PostID]; !dup {
		m.outbox[e.AuthorID][e.PostID] = e
		delete(m.idxOutbox, e.AuthorID)
		m.stats.outboxRowsWritten.Add(1)
	}
	m.mu.Unlock()
	return nil
}

func (m *Mem) OutboxCount(authorID int64) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.outbox[authorID])
}

func (m *Mem) OutboxRead(authorID int64, before *model.Triple, limit int) ([]model.Entry, error) {
	m.mu.Lock()
	idx := m.outboxIndex(authorID)
	out := readSlice(idx, before, limit)
	m.mu.Unlock()
	m.stats.tableReads.Add(1)
	if limit <= 0 {
		m.stats.unboundedReads.Add(1)
	}
	m.stats.outboxRowsExamined.Add(int64(len(out)))
	return out, nil
}

// InboxPut writes one follower's inbox rows in batches of model.BatchSize.
// Rows are idempotent on post_id: a post already present is not written again.
func (m *Mem) InboxPut(userID int64, entries []model.Entry) (int, error) {
	if len(entries) == 0 {
		return 0, nil
	}
	if int64(len(entries)) > m.maxBatch.Load() {
		m.maxBatch.Store(int64(len(entries)))
	}
	written := 0
	m.mu.Lock()
	if m.inbox[userID] == nil {
		m.inbox[userID] = make(map[int64]model.Entry)
	}
	box := m.inbox[userID]
	for _, e := range entries {
		if _, dup := box[e.PostID]; dup {
			continue
		}
		box[e.PostID] = e
		written++
	}
	if written > 0 {
		delete(m.idxInbox, userID)
		m.inboxAll = nil
	}
	m.mu.Unlock()
	if written > 0 {
		m.stats.inboxRowsWritten.Add(int64(written))
	}
	return written, nil
}

func (m *Mem) InboxRead(userID int64, before *model.Triple, limit int) ([]model.Entry, error) {
	m.mu.Lock()
	idx := m.inboxIndex(userID)
	out := readSlice(idx, before, limit)
	m.mu.Unlock()
	m.stats.tableReads.Add(1)
	if limit <= 0 {
		m.stats.unboundedReads.Add(1)
	}
	m.stats.inboxRowsExamined.Add(int64(len(out)))
	return out, nil
}

// InboxScan is the legacy unindexed full-table scan: the physical equivalent of
// "SELECT user_id, post_id, author_id, bucket FROM inbox WHERE bucket < ?" WITHOUT
// a LIMIT clause. Every call walks every row of every user's inbox partition
// (map iteration order = heap page order, unsorted) and materialises matching
// tuples into Go structs. It is kept for the v1 starter implementation and for
// migration audits; candidate recall paths must not call it.
func (m *Mem) InboxScan(before *model.Triple, limit int) ([]UserEntry, error) {
	m.mu.RLock()
	all := make([]UserEntry, 0, 256)
	for uid, box := range m.inbox {
		for _, e := range box {
			if afterCursorTriple(e, before) {
				all = append(all, UserEntry{UserID: uid, Entry: e})
			}
		}
	}
	m.mu.RUnlock()
	m.stats.tableReads.Add(1)
	m.stats.unboundedReads.Add(1)
	m.stats.inboxRowsExamined.Add(int64(len(all)))
	if limit > 0 && len(all) > limit {
		all = all[:limit]
	}
	return all, nil
}

func afterCursorTriple(e model.Entry, cur *model.Triple) bool {
	if cur == nil {
		return true
	}
	return e.Bucket < cur.Bucket || (e.Bucket == cur.Bucket && e.PostID < cur.PostID)
}


func (m *Mem) InboxCount(userID int64) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.inbox[userID])
}

func (m *Mem) InboxRows() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var n int64
	for _, box := range m.inbox {
		n += int64(len(box))
	}
	return n
}

// InboxKeys returns the users that own at least one inbox row.
func (m *Mem) InboxKeys() []int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	seen := make(map[int64]struct{}, len(m.inbox))
	for u, box := range m.inbox {
		if len(box) > 0 {
			seen[u] = struct{}{}
		}
	}
	return sortedMembers(seen)
}

// MaxBatchWrites reports the largest single InboxPut call seen so far.
func (m *Mem) MaxBatchWrites() int { return int(m.maxBatch.Load()) }

// ArchiveMove moves rows whose bucket <= cutoffBucket into the cold archive table.
func (m *Mem) ArchiveMove(userID int64, cutoffBucket int64) (int, error) {
	m.mu.Lock()
	if m.archive[userID] == nil {
		m.archive[userID] = make(map[int64]model.Entry)
	}
	moved := 0
	for id, e := range m.inbox[userID] {
		if e.Bucket <= cutoffBucket {
			if _, dup := m.archive[userID][id]; !dup {
				m.archive[userID][id] = e
				m.stats.archiveRowsWritten.Add(1)
			}
			delete(m.inbox[userID], id)
			moved++
		}
	}
	if moved > 0 {
		delete(m.idxInbox, userID)
		delete(m.idxArchive, userID)
		m.inboxAll = nil
	}
	m.mu.Unlock()
	return moved, nil
}

func (m *Mem) ArchiveRead(userID int64, before *model.Triple, limit int) ([]model.Entry, error) {
	m.mu.Lock()
	idx := m.archiveIndex(userID)
	out := readSlice(idx, before, limit)
	m.mu.Unlock()
	m.stats.tableReads.Add(1)
	if limit <= 0 {
		m.stats.unboundedReads.Add(1)
	}
	m.stats.archiveRowsExamined.Add(int64(len(out)))
	return out, nil
}

// ArchiveAll loads the whole archive table of one user (no limit). Every row
// returned counts as loaded so tests can detect full-table recall.
func (m *Mem) ArchiveAll(userID int64) ([]model.Entry, error) {
	m.mu.Lock()
	idx := m.archiveIndex(userID)
	out := make([]model.Entry, len(idx))
	copy(out, idx)
	m.mu.Unlock()
	m.stats.tableReads.Add(1)
	m.stats.unboundedReads.Add(1)
	m.stats.archiveRowsLoaded.Add(int64(len(out)))
	return out, nil
}

func (m *Mem) ArchiveCount(userID int64) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.archive[userID])
}

func (m *Mem) ArchiveRows() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var n int64
	for _, box := range m.archive {
		n += int64(len(box))
	}
	return n
}

func (m *Mem) PutTombstone(postID int64) error {
	m.mu.Lock()
	m.tomb[postID] = true
	m.mu.Unlock()
	return nil
}

func (m *Mem) IsTombstoned(postID int64) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.tomb[postID]
}

func (m *Mem) CacheGet(key string) ([]byte, bool) {
	m.cacheMu.Lock()
	v, ok := m.cache[key]
	var out []byte
	if ok {
		out = append([]byte(nil), v...)
	}
	m.cacheMu.Unlock()
	m.stats.cacheGets.Add(1)
	if ok {
		m.stats.cacheHits.Add(1)
	}
	return out, ok
}

func (m *Mem) CacheSet(key string, value []byte) {
	m.cacheMu.Lock()
	m.cache[key] = append([]byte(nil), value...)
	m.cacheMu.Unlock()
}

func (m *Mem) CacheDelete(key string) {
	m.cacheMu.Lock()
	delete(m.cache, key)
	m.cacheMu.Unlock()
}

func (m *Mem) Stats() Stats {
	return Stats{
		InboxRowsWritten:    m.stats.inboxRowsWritten.Load(),
		InboxRowsExamined:   m.stats.inboxRowsExamined.Load(),
		OutboxRowsWritten:   m.stats.outboxRowsWritten.Load(),
		OutboxRowsExamined:  m.stats.outboxRowsExamined.Load(),
		ArchiveRowsWritten:  m.stats.archiveRowsWritten.Load(),
		ArchiveRowsExamined: m.stats.archiveRowsExamined.Load(),
		ArchiveRowsLoaded:   m.stats.archiveRowsLoaded.Load(),
		TableReads:          m.stats.tableReads.Load(),
		CacheGets:           m.stats.cacheGets.Load(),
		CacheHits:           m.stats.cacheHits.Load(),
		UnboundedReads:      m.stats.unboundedReads.Load(),
	}
}

func (m *Mem) ResetStats() {
	m.stats = atomicStats{}
}
