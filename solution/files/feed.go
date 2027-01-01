// Package feed is the Belfry timeline service: publish, timeline recall,
// retraction and archival.
//
// Reference recall path:
//   - only the first page is looked up in the hot page cache; the cache key
//     carries (user_id, cursor) and the entry expires after five minutes;
//   - the page is built from the user's inbox, the user's cold archive and the
//     author_outbox of every head author the user follows;
//   - every source is read with an explicit limit; sources are merged in memory
//     with a k-way heap over (bucket, post_id);
//   - retracted posts (tombstones) and duplicate post ids are filtered;
//   - the emitted cursor is the sealed triple (bucket, post_id, rank) of the
//     last row of the whole page.
package feed

import (
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"belfry/cursor"
	"belfry/fanout"
	"belfry/model"
	"belfry/store"
)

// Page is one materialised timeline page.
type Page struct {
	Items      []model.Item `json:"items"`
	NextCursor string       `json:"next_cursor,omitempty"`
	HasMore    bool         `json:"has_more"`
}

// ErrReadBudget is returned when one recall would exceed the composite-table
// read budget (model.MaxReadsPerPage).
var ErrReadBudget = errors.New("feed: composite table read budget exceeded")

// sourceLimit is the number of rows fetched per source and per read. It is
// larger than a page so rarer sources (outbox of a head author, archive) can
// fill a page without a read per row.
const sourceLimit = 64

const (
	kindInbox = iota
	kindArchive
	kindOutbox
)

type source struct {
	kind      int
	userID    int64
	authorID  int64
	cur       *model.Triple // cursor of the next read from this source
	exhausted bool
	pending   int // rows fetched from this source that are still in the heap
}

type hItem struct {
	e   model.Entry
	src *source
}

type entryHeap []hItem

func (h entryHeap) Len() int           { return len(h) }
func (h entryHeap) Less(i, j int) bool { return model.Before(h[i].e, h[j].e) }
func (h entryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *entryHeap) Push(x any)        { *h = append(*h, x.(hItem)) }
func (h *entryHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

// Service serves timelines over a store.Store.
type Service struct {
	st    store.Store
	now   func() int64
	epoch atomic.Int64
}

// New creates a timeline service. now returns the current time in unix
// milliseconds; tests inject a deterministic clock.
func New(st store.Store, now func() int64) *Service {
	if now == nil {
		now = func() int64 { return 0 }
	}
	return &Service{st: st, now: now}
}

// Publish stores the post record, fans it out and invalidates cached pages.
func (s *Service) Publish(p model.Post) error {
	if err := s.st.PutPost(p); err != nil {
		return err
	}
	if err := fanout.Publish(s.st, p); err != nil {
		return err
	}
	s.epoch.Add(1)
	return nil
}

type cacheCell struct {
	Exp   int64 `json:"exp"`
	Epoch int64 `json:"epoch"`
	Page  Page  `json:"page"`
}

// cacheKey carries the user id and the cursor: a cached page is only valid
// for the exact (user, cursor) pair it was built for.
func cacheKey(userID int64, cursorStr string) string {
	return fmt.Sprintf("feed:page:%d:%s", userID, cursorStr)
}

// Timeline returns the page strictly after cursorStr ("" = first page).
func (s *Service) Timeline(userID int64, cursorStr string) (Page, error) {
	var before *model.Triple
	if cursorStr != "" {
		t, err := cursor.Decode(cursorStr)
		if err != nil {
			return Page{}, err
		}
		before = &t
	}

	// Hot page cache: first page only, key includes (user_id, cursor).
	if cursorStr == "" {
		if raw, ok := s.st.CacheGet(cacheKey(userID, cursorStr)); ok {
			var cell cacheCell
			if err := json.Unmarshal(raw, &cell); err == nil &&
				s.now() < cell.Exp && cell.Epoch == s.epoch.Load() {
				return cell.Page, nil
			}
		}
	}

	page, err := s.recall(userID, before)
	if err != nil {
		return Page{}, err
	}
	if cursorStr == "" {
		cell := cacheCell{Exp: s.now() + model.TTLMS, Epoch: s.epoch.Load(), Page: page}
		if raw, err := json.Marshal(cell); err == nil {
			s.st.CacheSet(cacheKey(userID, cursorStr), raw)
		}
	}
	return page, nil
}

// reads counts composite-table reads for ONE recall call. It lives on the
// stack, so concurrent recalls never share a budget or race.
type recallCtx struct{ reads int }

func (rc *recallCtx) refill(st store.Store, h *entryHeap, src *source) error {
	if src.exhausted {
		return nil
	}
	rc.reads++
	if rc.reads > model.MaxReadsPerPage {
		return ErrReadBudget
	}
	var rows []model.Entry
	var err error
	switch src.kind {
	case kindInbox:
		rows, err = st.InboxRead(src.userID, src.cur, sourceLimit)
	case kindArchive:
		rows, err = st.ArchiveRead(src.userID, src.cur, sourceLimit)
	default:
		rows, err = st.OutboxRead(src.authorID, src.cur, sourceLimit)
	}
	if err != nil {
		return err
	}
	if len(rows) < sourceLimit {
		src.exhausted = true
	}
	for _, e := range rows {
		heap.Push(h, hItem{e: e, src: src})
		src.pending++
	}
	if len(rows) > 0 {
		last := rows[len(rows)-1]
		src.cur = &model.Triple{Bucket: last.Bucket, PostID: last.PostID, Rank: 0}
	}
	return nil
}

func (s *Service) readOnce(st store.Store, src *source) ([]model.Entry, error) {
	switch src.kind {
	case kindInbox:
		return st.InboxRead(src.userID, src.cur, sourceLimit)
	case kindArchive:
		return st.ArchiveRead(src.userID, src.cur, sourceLimit)
	default:
		return st.OutboxRead(src.authorID, src.cur, sourceLimit)
	}
}

// recall merges inbox + archive + followed head outboxes with a k-way heap.
func (s *Service) recall(userID int64, before *model.Triple) (Page, error) {
	rc := &recallCtx{}
	sources := []*source{
		{kind: kindInbox, userID: userID, cur: before},
		{kind: kindArchive, userID: userID, cur: before},
	}
	for _, authorID := range s.st.Following(userID) {
		if fanout.IsHead(s.st, authorID) {
			sources = append(sources, &source{kind: kindOutbox, authorID: authorID, cur: before})
		}
	}

	// Fetch the independent initial source slices concurrently (inbox, cold
	// archive and followed head outboxes). Total source count is bounded well
	// below model.MaxReadsPerPage (200).
	rc.reads = len(sources)
	if rc.reads > model.MaxReadsPerPage {
		return Page{}, ErrReadBudget
	}
	fetched := make([][]model.Entry, len(sources))
	readErrs := make([]error, len(sources))
	var fwg sync.WaitGroup
	for i, src := range sources {
		fwg.Add(1)
		go func(idx int, srcPtr *source) {
			defer fwg.Done()
			fetched[idx], readErrs[idx] = s.readOnce(s.st, srcPtr)
		}(i, src)
	}
	fwg.Wait()
	h := &entryHeap{}
	heap.Init(h)
	for i, src := range sources {
		if readErrs[i] != nil {
			return Page{}, readErrs[i]
		}
		rows := fetched[i]
		if len(rows) < sourceLimit {
			src.exhausted = true
		}
		for _, e := range rows {
			heap.Push(h, hItem{e: e, src: src})
			src.pending++
		}
		if len(rows) > 0 {
			last := rows[len(rows)-1]
			src.cur = &model.Triple{Bucket: last.Bucket, PostID: last.PostID, Rank: 0}
		}
	}

	items := make([]model.Item, 0, model.PageSize+1)
	seen := make(map[int64]struct{}, model.PageSize+1)
	hasMore := false
	for h.Len() > 0 {
		it := heap.Pop(h).(hItem)
		it.src.pending--
		if it.src.pending == 0 && !it.src.exhausted {
			if err := rc.refill(s.st, h, it.src); err != nil {
				return Page{}, err
			}
		}
		e := it.e
		if s.st.IsTombstoned(e.PostID) {
			continue
		}
		if _, dup := seen[e.PostID]; dup {
			continue
		}
		seen[e.PostID] = struct{}{}
		if len(items) == model.PageSize {
			hasMore = true
			break
		}
		body := ""
		if p, ok := s.st.GetPost(e.PostID); ok {
			body = p.Body
		}
		items = append(items, model.Item{
			PostID: e.PostID, AuthorID: e.AuthorID, CreatedAt: e.CreatedAt, Bucket: e.Bucket, Body: body,
		})
	}
	page := Page{Items: items, HasMore: hasMore}
	if hasMore {
		page.NextCursor = cursor.Encode(cursor.TripleOf(items))
	}
	return page, nil
}

// Retract marks a post as withdrawn, invalidates cached pages and makes every
// later timeline recall (inbox or head outbox) filter it out.
func (s *Service) Retract(postID int64) error {
	if err := s.st.PutTombstone(postID); err != nil {
		return err
	}
	s.epoch.Add(1)
	return nil
}

// SweepArchive moves inbox rows older than the retention window (90 days) to
// the cold archive table. It is the periodic archival task: rows stay
// readable through ArchiveRead with an explicit limit.
func (s *Service) SweepArchive(nowMS int64) (int, error) {
	cutoffBucket := (nowMS - model.ArchiveAgeMS) / model.BucketMS
	total := 0
	if bulkArch, ok := s.st.(interface{ ArchiveBefore(int64) (int, error) }); ok {
		n, err := bulkArch.ArchiveBefore(cutoffBucket)
		return n, err
	}
	for _, u := range s.st.Users() {
		n, err := s.st.ArchiveMove(u, cutoffBucket)
		if err != nil {
			return total, err
		}
		total += n
	}
	s.epoch.Add(1)
	return total, nil
}
