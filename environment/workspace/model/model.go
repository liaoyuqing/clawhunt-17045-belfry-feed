// Package model defines the fixed data contracts shared by every Belfry package.
package model

const (
	BucketMS     int64 = 3600000             // one bucket = one hour of post created_at
	PageSize           = 20                  // timeline page size
	HeadThreshold      = 10000               // authors with >= this many followers are head accounts
	BatchSize          = 500                 // max inbox rows written per batch
	ArchiveAgeMS int64 = 90 * 24 * 3600000   // 90 days of inbox retention
	MaxReadsPerPage    = 200                 // max composite-table reads per page recall
	TimelineBudgetGB   = 120                 // timeline storage budget for 500k users
	RowBytes    int64  = 64                  // budgeted bytes per timeline row
	MemoryBudgetMiB     = 8192               // 8 GiB container memory budget (starter baseline exceeds it)
	TTLMS       int64  = 5 * 60 * 1000       // hot first-page cache TTL
)

// Entry is one timeline row (inbox, author_outbox or archive).
type Entry struct {
	PostID    int64
	AuthorID  int64
	CreatedAt int64 // unix milliseconds
	Bucket    int64 // CreatedAt / BucketMS
}

// Post is the canonical post record.
type Post struct {
	ID        int64
	AuthorID  int64
	CreatedAt int64
	Body      string
}

// Item is one materialised timeline item returned to a client.
type Item struct {
	PostID    int64  `json:"post_id"`
	AuthorID  int64  `json:"author_id"`
	CreatedAt int64  `json:"created_at"`
	Bucket    int64  `json:"bucket"`
	Body      string `json:"body"`
}

// Triple is the sealed page cursor: (bucket, post_id, rank).
// Rank is the number of items of the last item's bucket contained in the page.
type Triple struct {
	Bucket int64 `json:"bucket"`
	PostID int64 `json:"post_id"`
	Rank   int   `json:"rank"`
}

// Before reports whether a sorts strictly ahead of b in timeline order:
// newer bucket first (bucket is monotonically non-increasing with created_at),
// then larger post_id first (post ids are monotone in created_at).
func Before(a, b Entry) bool {
	if a.Bucket != b.Bucket {
		return a.Bucket > b.Bucket
	}
	return a.PostID > b.PostID
}

// NewEntry derives the timeline row of a post.
func NewEntry(p Post) Entry {
	return Entry{PostID: p.ID, AuthorID: p.AuthorID, CreatedAt: p.CreatedAt, Bucket: p.CreatedAt / BucketMS}
}

// EntryOf converts a post into its timeline row (alias of NewEntry).
func EntryOf(p Post) Entry { return NewEntry(p) }

// Full-scale seed parameters (fixed-seed-belfry-10 capacity ledger).
const (
	FullUsers        int64 = 500000
	FullHeadAuthors  int64 = 30
	FullHeadFollower int64 = 10000000 // proposal: 30 ten-million-follower head accounts (10M followers each)
	FullPosts        int64 = 2000000
	FullFollowEdges  int64 = 40000000
	// FanoutGatePerSec is the maximum number of head posts that may fan out into
	// inboxes within one second (only outbox writes are allowed for head posts).
	FanoutGatePerSec int64 = 1000
)