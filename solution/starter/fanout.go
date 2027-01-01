// Package fanout turns a published post into timeline rows.
//
// v1 (starter) write path: every post is pushed eagerly into the inbox of every
// follower of the author, including followers of head accounts.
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

// Publish is the v1 (starter) write path: every post is pushed eagerly into the
// inbox of every follower of the author, including followers of head accounts.
func Publish(st store.Store, p model.Post) error {
	e := model.NewEntry(p)
	for _, follower := range st.Followers(p.AuthorID) {
		if _, err := st.InboxPut(follower, []model.Entry{e}); err != nil {
			return err
		}
	}
	return nil
}

// PublishBatch is the batched flavour of Publish.
func PublishBatch(st store.Store, posts []model.Post) error {
	for _, p := range posts {
		if err := Publish(st, p); err != nil {
			return err
		}
	}
	return nil
}
