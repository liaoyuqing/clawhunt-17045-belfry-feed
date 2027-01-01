// Package fanout turns a published post into timeline rows.
//
// Write path:
//   - author with followers < HeadThreshold (normal writer): push the post into
//     the inbox of every follower, batched at 500 rows per batch, idempotent on
//     post_id. Nothing is written to author_outbox.
//   - author with followers >= HeadThreshold (head writer): write ONLY the
//     single author_outbox row, never the inbox of any follower.
package fanout

import (
	"belfry/model"
	"belfry/store"
)

// IsHead reports whether an author is a head account: an author with at least
// model.HeadThreshold followers.
func IsHead(st store.Store, authorID int64) bool {
	return st.FollowerCount(authorID) >= model.HeadThreshold
}

// Publish fans a single post out to the inbox of its followers (normal writer)
// or to author_outbox only (head writer).
func Publish(st store.Store, p model.Post) error {
	e := model.NewEntry(p)
	if IsHead(st, p.AuthorID) {
		return st.OutboxAppend(e)
	}
	followers := st.Followers(p.AuthorID)
	for start := 0; start < len(followers); start += model.BatchSize {
		end := start + model.BatchSize
		if end > len(followers) {
			end = len(followers)
		}
		for _, uid := range followers[start:end] {
			if _, err := st.InboxPut(uid, []model.Entry{e}); err != nil {
				return err
			}
		}
	}
	return nil
}

// PublishBatch fans a batch of posts out. Entries for the same follower are
// accumulated and written in batches of at most model.BatchSize (500) rows;
// the store keeps writing idempotent on post_id.
func PublishBatch(st store.Store, posts []model.Post) error {
	buffers := make(map[int64][]model.Entry)
	flush := func(uid int64) error {
		buf := buffers[uid]
		for start := 0; start < len(buf); start += model.BatchSize {
			end := start + model.BatchSize
			if end > len(buf) {
				end = len(buf)
			}
			if _, err := st.InboxPut(uid, buf[start:end]); err != nil {
				return err
			}
		}
		delete(buffers, uid)
		return nil
	}
	for _, p := range posts {
		e := model.NewEntry(p)
		if IsHead(st, p.AuthorID) {
			if err := st.OutboxAppend(e); err != nil {
				return err
			}
			continue
		}
		for _, uid := range st.Followers(p.AuthorID) {
			buffers[uid] = append(buffers[uid], e)
			if len(buffers[uid]) >= model.BatchSize {
				if err := flush(uid); err != nil {
					return err
				}
			}
		}
	}
	for uid := range buffers {
		if err := flush(uid); err != nil {
			return err
		}
	}
	return nil
}
