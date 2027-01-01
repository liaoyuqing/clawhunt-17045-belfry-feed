// Package store defines the storage contract shared by all Belfry packages.
// Candidate code (feed/, fanout/, cursor/) must use this contract; store/ itself
// is frozen and hash-checked by the grader.
package store

import "belfry/model"

// Stats are the instrumented counters of the composite timeline tables.
type Stats struct {
	InboxRowsWritten    int64 `json:"inbox_rows_written"`
	InboxRowsExamined   int64 `json:"inbox_rows_examined"`
	OutboxRowsWritten   int64 `json:"outbox_rows_written"`
	OutboxRowsExamined  int64 `json:"outbox_rows_examined"`
	ArchiveRowsWritten  int64 `json:"archive_rows_written"`
	ArchiveRowsExamined int64 `json:"archive_rows_examined"`
	ArchiveRowsLoaded   int64 `json:"archive_rows_loaded"`
	TableReads          int64 `json:"table_reads"`
	CacheGets           int64 `json:"cache_gets"`
	CacheHits           int64 `json:"cache_hits"`
	UnboundedReads      int64 `json:"unbounded_reads"`
}

// UserEntry is one inbox row with its owner. It is what a full table scan
// returns; recall paths must NOT use InboxScan.
type UserEntry struct {
	UserID int64
	Entry  model.Entry
}

// Store is the composite timeline table contract.
//
// Physical tables: posts, follows, inbox (partitioned by user_id + bucket),
// outbox (author_outbox), archive (cold rows moved out of inbox after 90 days),
// tombstones, pagecache (hot first page only, TTL 5 minutes).
//
// Every *Read method returns rows in timeline order and counts one TableRead,
// the examined rows and (for archive) loaded rows. limit <= 0 means "read
// everything / no database limit" and increments UnboundedReads; production
// recall must always pass a positive limit. InboxScan is the legacy unindexed
// full-table scan and always counts every inbox row as examined.
type Store interface {
	PutPost(p model.Post) error
	GetPost(id int64) (model.Post, bool)

	Follow(userID, authorID int64) error
	Unfollow(userID, authorID int64) error
	Followers(authorID int64) []int64
	FollowerCount(authorID int64) int
	Following(userID int64) []int64
	Users() []int64

	OutboxAppend(e model.Entry) error
	OutboxRead(authorID int64, before *model.Triple, limit int) ([]model.Entry, error)
	OutboxCount(authorID int64) int

	InboxPut(userID int64, entries []model.Entry) (written int, err error)
	InboxRead(userID int64, before *model.Triple, limit int) ([]model.Entry, error)
	InboxScan(before *model.Triple, limit int) ([]UserEntry, error)
	InboxCount(userID int64) int
	InboxRows() int64
	ArchiveMove(userID int64, cutoffBucket int64) (moved int, err error)

	ArchiveRead(userID int64, before *model.Triple, limit int) ([]model.Entry, error)
	ArchiveAll(userID int64) ([]model.Entry, error)
	ArchiveCount(userID int64) int
	ArchiveRows() int64

	PutTombstone(postID int64) error
	IsTombstoned(postID int64) bool

	CacheGet(key string) ([]byte, bool)
	CacheSet(key string, value []byte)
	CacheDelete(key string)

	Stats() Stats
	ResetStats()
}
