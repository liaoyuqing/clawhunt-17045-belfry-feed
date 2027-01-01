package main

import (
	"belfry/feed"
	"belfry/model"
	"belfry/store"
)

// publishBatchWrite publishes a batch of posts with cross-user 500-row
// InboxPutMany batches when the backing store supports it (PostgreSQL), and
// falls back to svc.Publish otherwise.
func publishBatchWrite(st store.Store, svc *feed.Service, posts []model.Post) int {
	bm, ok := st.(interface {
		InboxPutMany(rows []store.UserEntry) (int, error)
	})
	if !ok {
		n := 0
		for _, p := range posts {
			if svc.Publish(p) == nil {
				n++
			}
		}
		return n
	}
	var inboxRows []store.UserEntry
	written := 0
	for _, p := range posts {
		if err := st.PutPost(p); err != nil {
			continue
		}
		if st.FollowerCount(p.AuthorID) >= model.HeadThreshold {
			if err := st.OutboxAppend(model.NewEntry(p)); err == nil {
				written++
			}
			continue
		}
		for _, uid := range st.Followers(p.AuthorID) {
			inboxRows = append(inboxRows, store.UserEntry{UserID: uid, Entry: model.NewEntry(p)})
		}
		written++
	}
	_, _ = bm.InboxPutMany(inboxRows)
	return written
}
