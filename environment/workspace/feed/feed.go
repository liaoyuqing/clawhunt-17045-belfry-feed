// Package feed is the Belfry timeline service: publish, timeline recall,
// retraction and archival.
//
// This is the v1 (starter) implementation. It is correct but reads the whole
// composite tables on every recall: InboxScan walks every inbox row of every
// user, ArchiveAll loads the whole archive table of the user, and there is no
// hot page cache. Do not "fix" it by deleting the scan: bound the reads.
package feed

import (
	"errors"
	"sort"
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

// Publish stores the post record and fans it out.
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

func after(e model.Entry, before *model.Triple) bool {
	if before == nil {
		return true
	}
	ce := model.Entry{PostID: before.PostID, Bucket: before.Bucket}
	if model.Before(e, ce) {
		return true
	}
	return false
}

// Timeline returns the page strictly after cursorStr ("" = first page).
//
// v1 path: full scan of the inbox table (every user), full load of the user's
// archive table, merge in memory, sort, drop retracted rows and page. Correct
// result, but memory and latency grow with the whole table.
func (s *Service) Timeline(userID int64, cursorStr string) (Page, error) {
	var before *model.Triple
	if cursorStr != "" {
		t, err := cursor.Decode(cursorStr)
		if err != nil {
			return Page{}, err
		}
		before = &t
	}
	scanned, err := s.st.InboxScan(before, 0) // no limit: full table scan
	if err != nil {
		return Page{}, err
	}
	archived, err := s.st.ArchiveAll(userID) // no limit: whole archive table
	if err != nil {
		return Page{}, err
	}
	rows := make([]model.Entry, 0, len(archived)+16)
	for _, ue := range scanned {
		if ue.UserID == userID {
			rows = append(rows, ue.Entry)
		}
	}
	for _, e := range archived {
		if after(e, before) {
			rows = append(rows, e)
		}
	}
	sort.SliceStable(rows, func(i, j int) bool { return model.Before(rows[i], rows[j]) })

	items := make([]model.Item, 0, model.PageSize+1)
	seen := make(map[int64]struct{}, model.PageSize+1)
	hasMore := false
	for _, e := range rows {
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
		items = append(items, model.Item{PostID: e.PostID, AuthorID: e.AuthorID, CreatedAt: e.CreatedAt, Bucket: e.Bucket, Body: body})
	}
	page := Page{Items: items, HasMore: hasMore}
	if hasMore {
		page.NextCursor = cursor.Encode(cursor.TripleOf(items))
	}
	return page, nil
}

// Retract marks a post as withdrawn. Every later timeline recall must filter it.
func (s *Service) Retract(postID int64) error {
	if err := s.st.PutTombstone(postID); err != nil {
		return err
	}
	s.epoch.Add(1)
	return nil
}

// SweepArchive moves inbox rows older than the retention window to the archive.
func (s *Service) SweepArchive(nowMS int64) (int, error) {
	cutoffBucket := (nowMS - model.ArchiveAgeMS) / model.BucketMS
	total := 0
	for _, u := range s.st.Users() {
		n, err := s.st.ArchiveMove(u, cutoffBucket)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

// ErrNotImplemented is returned by incomplete paths.
var ErrNotImplemented = errors.New("feed: not implemented")
