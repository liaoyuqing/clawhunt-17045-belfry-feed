package store

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"

	"belfry/model"
)

//go:embed schema.sql
var PGSchema string

// PG is the PostgreSQL-backed implementation of Store used by make up and
// make load. Hot page cache entries live in Redis; every recall query carries
// a positive SQL LIMIT. It is part of the frozen store/ package.
type PG struct {
	db       *sql.DB
	rdb      *redis.Client
	maxBatch atomic.Int64

	fcMu    sync.Mutex
	fCounts map[int64]int

	fgMu      sync.Mutex
	following map[int64][]int64

	postMu sync.RWMutex
	posts  map[int64]model.Post

	tombMu     sync.Mutex
	tombLoaded bool
	tombs      map[int64]bool

	stats struct {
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
}

// NewPG opens a PostgreSQL pool, applies PGSchema when migrate is true and
// optionally attaches a Redis client for the hot first-page cache.
func NewPG(dsn string, redisAddr string, migrate bool) (*PG, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(64)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if migrate {
		if _, err := db.ExecContext(ctx, PGSchema); err != nil {
			db.Close()
			return nil, fmt.Errorf("migrate: %w", err)
		}
	}
	var rdb *redis.Client
	if redisAddr != "" {
		rdb = redis.NewClient(&redis.Options{Addr: redisAddr})
		_ = rdb.Ping(ctx).Err()
	}
	return &PG{db: db, rdb: rdb,
		fCounts: make(map[int64]int), following: make(map[int64][]int64),
		posts: make(map[int64]model.Post), tombs: make(map[int64]bool)}, nil
}

// TruncateAll clears all Belfry PG tables (fresh replay helper).
func (p *PG) TruncateAll() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = p.db.ExecContext(ctx, "TRUNCATE posts, follows, inbox, author_outbox, archive, archive_runs, tombstones RESTART IDENTITY")
	p.fcMu.Lock()
	p.fCounts = make(map[int64]int)
	p.fcMu.Unlock()
	p.fgMu.Lock()
	p.following = make(map[int64][]int64)
	p.fgMu.Unlock()
	p.postMu.Lock()
	p.posts = make(map[int64]model.Post)
	p.postMu.Unlock()
	p.tombMu.Lock()
	p.tombs = make(map[int64]bool)
	p.tombLoaded = true
	p.tombMu.Unlock()
	if p.rdb != nil {
		_ = p.rdb.FlushDB(ctx).Err()
	}
}

func (p *PG) Close() error {
	if p.rdb != nil {
		_ = p.rdb.Close()
	}
	return p.db.Close()
}

func ctx2() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 30*time.Second)
}

func (p *PG) noteRead(kind int, rows int, limit int) {
	p.stats.tableReads.Add(1)
	if limit <= 0 {
		p.stats.unboundedReads.Add(1)
	}
	switch kind {
	case 0:
		p.stats.inboxRowsExamined.Add(int64(rows))
	case 1:
		p.stats.outboxRowsExamined.Add(int64(rows))
	case 2:
		p.stats.archiveRowsExamined.Add(int64(rows))
	}
}

func effLimit(limit int) int {
	if limit <= 0 {
		return model.PageSize
	}
	return limit
}

func (p *PG) PutPost(m model.Post) error {
	ctx, cancel := ctx2()
	defer cancel()
	_, err := p.db.ExecContext(ctx, "INSERT INTO posts (id, author_id, created_at, body) VALUES ($1,$2,$3,$4) ON CONFLICT (id) DO NOTHING",
		m.ID, m.AuthorID, m.CreatedAt, m.Body)
	if err == nil {
		p.postMu.Lock()
		p.posts[m.ID] = m
		p.postMu.Unlock()
	}
	return err
}

func (p *PG) GetPost(id int64) (model.Post, bool) {
	p.postMu.RLock()
	m, ok := p.posts[id]
	p.postMu.RUnlock()
	if ok {
		return m, true
	}
	ctx, cancel := ctx2()
	defer cancel()
	err := p.db.QueryRowContext(ctx, "SELECT id, author_id, created_at, body FROM posts WHERE id = $1 LIMIT 1", id).Scan(&m.ID, &m.AuthorID, &m.CreatedAt, &m.Body)
	if err != nil {
		return model.Post{}, false
	}
	p.postMu.Lock()
	p.posts[id] = m
	p.postMu.Unlock()
	return m, true
}

func (p *PG) invalidateFollow(userID, authorID int64) {
	p.fcMu.Lock()
	delete(p.fCounts, authorID)
	p.fcMu.Unlock()
	p.fgMu.Lock()
	delete(p.following, userID)
	p.fgMu.Unlock()
}

func (p *PG) Follow(userID, authorID int64) error {
	ctx, cancel := ctx2()
	defer cancel()
	_, err := p.db.ExecContext(ctx, "INSERT INTO follows (user_id, author_id) VALUES ($1,$2) ON CONFLICT DO NOTHING", userID, authorID)
	if err == nil {
		p.invalidateFollow(userID, authorID)
	}
	return err
}

func (p *PG) Unfollow(userID, authorID int64) error {
	ctx, cancel := ctx2()
	defer cancel()
	_, err := p.db.ExecContext(ctx, "DELETE FROM follows WHERE user_id=$1 AND author_id=$2", userID, authorID)
	if err == nil {
		p.invalidateFollow(userID, authorID)
	}
	return err
}

// BulkFollow inserts follow edges in multi-row batches of at most 500 rows.
func (p *PG) BulkFollow(pairs [][2]int64) error {
	p.fcMu.Lock()
	p.fCounts = make(map[int64]int)
	p.fcMu.Unlock()
	p.fgMu.Lock()
	p.following = make(map[int64][]int64)
	p.fgMu.Unlock()
	for start := 0; start < len(pairs); start += model.BatchSize {
		end := start + model.BatchSize
		if end > len(pairs) {
			end = len(pairs)
		}
		vals := strings.Builder{}
		args := make([]any, 0, (end-start)*2)
		for i, pr := range pairs[start:end] {
			if i > 0 {
				vals.WriteByte(',')
			}
			fmt.Fprintf(&vals, "($%d,$%d)", len(args)+1, len(args)+2)
			args = append(args, pr[0], pr[1])
		}
		ctx, cancel := ctx2()
		_, err := p.db.ExecContext(ctx, "INSERT INTO follows (user_id, author_id) VALUES "+vals.String()+" ON CONFLICT DO NOTHING", args...)
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

// ArchiveBefore moves all inbox rows older than cutoffBucket into the cold
// archive table in one bounded transaction (periodic archive flag task).
func (p *PG) ArchiveBefore(cutoffBucket int64) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "INSERT INTO archive (user_id, time_bucket, post_id, author_id, created_at, archived) SELECT user_id, time_bucket, post_id, author_id, created_at, true FROM inbox WHERE time_bucket <= $1 ON CONFLICT DO NOTHING", cutoffBucket); err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, "DELETE FROM inbox WHERE time_bucket <= $1", cutoffBucket)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		_, _ = tx.ExecContext(ctx, "INSERT INTO archive_runs (cutoff_bucket, moved_rows) VALUES ($1, $2)", cutoffBucket, n)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	p.stats.archiveRowsWritten.Add(n)
	return int(n), nil
}

func (p *PG) Followers(authorID int64) []int64 {
	return p.queryIDs("SELECT user_id FROM follows WHERE author_id=$1 ORDER BY user_id LIMIT 1000000", authorID)
}
func (p *PG) FollowerCount(authorID int64) int {
	p.fcMu.Lock()
	n, ok := p.fCounts[authorID]
	p.fcMu.Unlock()
	if ok {
		return n
	}
	ctx, cancel := ctx2()
	defer cancel()
	_ = p.db.QueryRowContext(ctx, "SELECT count(*) FROM (SELECT 1 FROM follows WHERE author_id=$1 LIMIT 1000000) t", authorID).Scan(&n)
	p.fcMu.Lock()
	p.fCounts[authorID] = n
	p.fcMu.Unlock()
	return n
}
func (p *PG) Following(userID int64) []int64 {
	p.fgMu.Lock()
	cached, ok := p.following[userID]
	p.fgMu.Unlock()
	if ok {
		return cached
	}
	out := p.queryIDs("SELECT author_id FROM follows WHERE user_id=$1 ORDER BY author_id LIMIT 1000000", userID)
	p.fgMu.Lock()
	p.following[userID] = out
	p.fgMu.Unlock()
	return out
}
func (p *PG) Users() []int64 {
	ctx, cancel := ctx2()
	defer cancel()
	rows, err := p.db.QueryContext(ctx, "SELECT user_id FROM (SELECT DISTINCT user_id FROM inbox LIMIT 1000000) t ORDER BY user_id LIMIT 1000000")
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if rows.Scan(&id) == nil {
			out = append(out, id)
		}
	}
	return out
}

func (p *PG) queryIDs(q string, arg int64) []int64 {
	ctx, cancel := ctx2()
	defer cancel()
	rows, err := p.db.QueryContext(ctx, q, arg)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if rows.Scan(&id) == nil {
			out = append(out, id)
		}
	}
	return out
}

func (p *PG) OutboxAppend(e model.Entry) error {
	ctx, cancel := ctx2()
	defer cancel()
	res, err := p.db.ExecContext(ctx, "INSERT INTO author_outbox (author_id, post_id, time_bucket, created_at) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING",
		e.AuthorID, e.PostID, e.Bucket, e.CreatedAt)
	if err == nil && res != nil {
		n, _ := res.RowsAffected()
		p.stats.outboxRowsWritten.Add(n)
	}
	return err
}

func (p *PG) queryEntries(q string, kind int, limit int, args ...any) ([]model.Entry, error) {
	ctx, cancel := ctx2()
	defer cancel()
	rows, err := p.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Entry, 0, effLimit(limit))
	for rows.Next() {
		var e model.Entry
		if err := rows.Scan(&e.PostID, &e.AuthorID, &e.CreatedAt, &e.Bucket); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	p.noteRead(kind, len(out), limit)
	return out, rows.Err()
}

func cursorArgs(before *model.Triple) (int64, int64, bool) {
	if before == nil {
		return 0, 0, false
	}
	return before.Bucket, before.PostID, true
}

func (p *PG) OutboxRead(authorID int64, before *model.Triple, limit int) ([]model.Entry, error) {
	b, pid, has := cursorArgs(before)
	return p.queryEntries("SELECT post_id, author_id, created_at, time_bucket FROM author_outbox WHERE author_id=$1 AND ($2=false OR (time_bucket < $3 OR (time_bucket=$3 AND post_id < $4))) ORDER BY time_bucket DESC, post_id DESC LIMIT $5",
		1, limit, authorID, has, b, pid, effLimit(limit))
}

func (p *PG) OutboxCount(authorID int64) int {
	ctx, cancel := ctx2()
	defer cancel()
	var n int
	_ = p.db.QueryRowContext(ctx, "SELECT count(*) FROM (SELECT 1 FROM author_outbox WHERE author_id=$1 LIMIT 1000000) t", authorID).Scan(&n)
	return n
}

func (p *PG) InboxPut(userID int64, entries []model.Entry) (int, error) {
	if len(entries) == 0 {
		return 0, nil
	}
	written := 0
	// Chunk into batches of at most model.BatchSize (500) rows per INSERT.
	for start := 0; start < len(entries); start += model.BatchSize {
		end := start + model.BatchSize
		if end > len(entries) {
			end = len(entries)
		}
		batch := entries[start:end]
		if len(batch) > int(p.maxBatch.Load()) {
			p.maxBatch.Store(int64(len(batch)))
		}
			vals := strings.Builder{}
		args := make([]any, 0, len(batch)*4)
		for i, e := range batch {
			if i > 0 {
				vals.WriteByte(',')
			}
			fmt.Fprintf(&vals, "($%d,$%d,$%d,$%d,$%d)", len(args)+1, len(args)+2, len(args)+3, len(args)+4, len(args)+5)
			args = append(args, userID, e.Bucket, e.PostID, e.AuthorID, e.CreatedAt)
		}
		ctx, cancel := ctx2()
		res, err := p.db.ExecContext(ctx, "INSERT INTO inbox (user_id, time_bucket, post_id, author_id, created_at) VALUES "+vals.String()+" ON CONFLICT DO NOTHING", args...)
		cancel()
		if err != nil {
			return written, err
		}
		n, _ := res.RowsAffected()
		written += int(n)
	}
	p.stats.inboxRowsWritten.Add(int64(written))
	return written, nil
}

// InboxPutMany writes per-user inbox rows in multi-row INSERTs of <=500 rows.
func (p *PG) InboxPutMany(rows []UserEntry) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	total := 0
	const batch = model.BatchSize
	for start := 0; start < len(rows); start += batch {
		end := start + batch
		if end > len(rows) {
			end = len(rows)
		}
		vals := strings.Builder{}
		args := make([]any, 0, (end-start)*5)
		for i, ue := range rows[start:end] {
			if i > 0 {
				vals.WriteByte(',')
			}
			fmt.Fprintf(&vals, "($%d,$%d,$%d,$%d,$%d)", len(args)+1, len(args)+2, len(args)+3, len(args)+4, len(args)+5)
			args = append(args, ue.UserID, ue.Entry.Bucket, ue.Entry.PostID, ue.Entry.AuthorID, ue.Entry.CreatedAt)
		}
		ctx, cancel := ctx2()
		res, err := p.db.ExecContext(ctx, "INSERT INTO inbox (user_id, time_bucket, post_id, author_id, created_at) VALUES "+vals.String()+" ON CONFLICT DO NOTHING", args...)
		cancel()
		if err != nil {
			return total, err
		}
		n, _ := res.RowsAffected()
		total += int(n)
		if n := int64(end - start); n > p.maxBatch.Load() {
			p.maxBatch.Store(n)
		}
	}
	p.stats.inboxRowsWritten.Add(int64(total))
	return total, nil
}

func (p *PG) InboxRead(userID int64, before *model.Triple, limit int) ([]model.Entry, error) {
	b, pid, has := cursorArgs(before)
	return p.queryEntries("SELECT post_id, author_id, created_at, time_bucket FROM inbox WHERE user_id=$1 AND ($2=false OR (time_bucket < $3 OR (time_bucket=$3 AND post_id < $4))) ORDER BY time_bucket DESC, post_id DESC LIMIT $5",
		0, limit, userID, has, b, pid, effLimit(limit))
}

// InboxScan is the legacy unindexed unbounded scan of starter; its SQL omits
// LIMIT entirely and scans every partition of inbox.
func (p *PG) InboxScan(before *model.Triple, limit int) ([]UserEntry, error) {
	ctx, cancel := ctx2()
	defer cancel()
	rows, err := p.db.QueryContext(ctx, "SELECT user_id, post_id, author_id, created_at, time_bucket FROM inbox")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]UserEntry, 0, 1024)
	for rows.Next() {
		var ue UserEntry
		if err := rows.Scan(&ue.UserID, &ue.Entry.PostID, &ue.Entry.AuthorID, &ue.Entry.CreatedAt, &ue.Entry.Bucket); err != nil {
			return nil, err
		}
		out = append(out, ue)
	}
	p.noteRead(0, len(out), 0)
	return out, rows.Err()
}

func (p *PG) InboxCount(userID int64) int {
	ctx, cancel := ctx2()
	defer cancel()
	var n int
	_ = p.db.QueryRowContext(ctx, "SELECT count(*) FROM (SELECT 1 FROM inbox WHERE user_id=$1 LIMIT 1000000) t", userID).Scan(&n)
	return n
}
func (p *PG) InboxRows() int64 {
	ctx, cancel := ctx2()
	defer cancel()
	var n int64
	_ = p.db.QueryRowContext(ctx, "SELECT count(*) FROM inbox").Scan(&n)
	return n
}

// ArchiveMove is the periodic archive-flag migration: rows older than the
// retention cutoff are copied into the cold row-store archive table inside a
// transaction (marked archived=true) and removed from hot inbox partitions.
func (p *PG) ArchiveMove(userID int64, cutoffBucket int64) (int, error) {
	ctx, cancel := ctx2()
	defer cancel()
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "INSERT INTO archive (user_id, time_bucket, post_id, author_id, created_at, archived) SELECT user_id, time_bucket, post_id, author_id, created_at, true FROM inbox WHERE user_id=$1 AND time_bucket <= $2 LIMIT 1000000 ON CONFLICT DO NOTHING", userID, cutoffBucket); err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, "WITH moved AS (SELECT ctid FROM inbox WHERE user_id=$1 AND time_bucket <= $2 LIMIT 1000000) DELETE FROM inbox WHERE ctid IN (SELECT ctid FROM moved)", userID, cutoffBucket)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		_, _ = tx.ExecContext(ctx, "INSERT INTO archive_runs (cutoff_bucket, moved_rows) VALUES ($1, $2)", cutoffBucket, n)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	p.stats.archiveRowsWritten.Add(n)
	return int(n), nil
}

func (p *PG) ArchiveRead(userID int64, before *model.Triple, limit int) ([]model.Entry, error) {
	b, pid, has := cursorArgs(before)
	return p.queryEntries("SELECT post_id, author_id, created_at, time_bucket FROM archive WHERE user_id=$1 AND ($2=false OR (time_bucket < $3 OR (time_bucket=$3 AND post_id < $4))) ORDER BY time_bucket DESC, post_id DESC LIMIT $5",
		2, limit, userID, has, b, pid, effLimit(limit))
}

func (p *PG) ArchiveAll(userID int64) ([]model.Entry, error) {
	ctx, cancel := ctx2()
	defer cancel()
	rows, err := p.db.QueryContext(ctx, "SELECT post_id, author_id, created_at, time_bucket FROM archive WHERE user_id=$1 LIMIT 1000000", userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Entry, 0, 64)
	for rows.Next() {
		var e model.Entry
		if err := rows.Scan(&e.PostID, &e.AuthorID, &e.CreatedAt, &e.Bucket); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	p.stats.tableReads.Add(1)
	p.stats.unboundedReads.Add(1)
	p.stats.archiveRowsLoaded.Add(int64(len(out)))
	return out, rows.Err()
}

func (p *PG) ArchiveCount(userID int64) int {
	ctx, cancel := ctx2()
	defer cancel()
	var n int
	_ = p.db.QueryRowContext(ctx, "SELECT count(*) FROM (SELECT 1 FROM archive WHERE user_id=$1 LIMIT 1000000) t", userID).Scan(&n)
	return n
}
func (p *PG) ArchiveRows() int64 {
	ctx, cancel := ctx2()
	defer cancel()
	var n int64
	_ = p.db.QueryRowContext(ctx, "SELECT count(*) FROM archive").Scan(&n)
	return n
}

func (p *PG) PutTombstone(postID int64) error {
	ctx, cancel := ctx2()
	defer cancel()
	_, err := p.db.ExecContext(ctx, "INSERT INTO tombstones (post_id) VALUES ($1) ON CONFLICT DO NOTHING", postID)
	if err == nil {
		p.tombMu.Lock()
		p.tombs[postID] = true
		p.tombMu.Unlock()
	}
	return err
}
func (p *PG) IsTombstoned(postID int64) bool {
	p.tombMu.Lock()
	if !p.tombLoaded {
		ctx, cancel := ctx2()
		rows, err := p.db.QueryContext(ctx, "SELECT post_id FROM tombstones LIMIT 1000000")
		if err == nil {
			for rows.Next() {
				var id int64
				if rows.Scan(&id) == nil {
					p.tombs[id] = true
				}
			}
			rows.Close()
			p.tombLoaded = true
		}
		cancel()
	}
	v := p.tombs[postID]
	p.tombMu.Unlock()
	return v
}

func (p *PG) CacheGet(key string) ([]byte, bool) {
	p.stats.cacheGets.Add(1)
	if p.rdb == nil {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	v, err := p.rdb.Get(ctx, "belfry:"+key).Bytes()
	if err != nil {
		return nil, false
	}
	p.stats.cacheHits.Add(1)
	return v, true
}
func (p *PG) CacheSet(key string, value []byte) {
	if p.rdb == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = p.rdb.Set(ctx, "belfry:"+key, value, time.Duration(model.TTLMS)*time.Millisecond).Err()
}
func (p *PG) CacheDelete(key string) {
	if p.rdb == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = p.rdb.Del(ctx, "belfry:"+key).Err()
}

func (p *PG) Stats() Stats {
	return Stats{
		InboxRowsWritten:    p.stats.inboxRowsWritten.Load(),
		InboxRowsExamined:   p.stats.inboxRowsExamined.Load(),
		OutboxRowsWritten:   p.stats.outboxRowsWritten.Load(),
		OutboxRowsExamined:  p.stats.outboxRowsExamined.Load(),
		ArchiveRowsWritten:  p.stats.archiveRowsWritten.Load(),
		ArchiveRowsExamined: p.stats.archiveRowsExamined.Load(),
		ArchiveRowsLoaded:   p.stats.archiveRowsLoaded.Load(),
		TableReads:          p.stats.tableReads.Load(),
		CacheGets:           p.stats.cacheGets.Load(),
		CacheHits:           p.stats.cacheHits.Load(),
		UnboundedReads:      p.stats.unboundedReads.Load(),
	}
}
func (p *PG) ResetStats() {
	p.stats = struct {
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
	}{}
}

var _ Store = (*PG)(nil)