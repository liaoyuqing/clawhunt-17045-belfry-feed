package tests_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"belfry/cursor"
	"belfry/feed"
	"belfry/fanout"
	"belfry/ledger"
	"belfry/model"
	"belfry/store"
)

func fixedNow() int64 { return 1700100000000 }

func TestGateM0ContractFrozen(t *testing.T) {
	if model.PageSize != 20 || model.HeadThreshold != 10000 || model.BatchSize != 500 {
		t.Fatalf("page/head/batch constants drifted: %d %d %d", model.PageSize, model.HeadThreshold, model.BatchSize)
	}
	if model.BucketMS != 3600000 || model.MaxReadsPerPage != 200 || model.TimelineBudgetGB != 120 {
		t.Fatalf("bucket/read/storage constants drifted")
	}
	if model.TTLMS != 5*60*1000 || model.ArchiveAgeMS != 90*24*3600000 || model.MemoryBudgetMiB != 8192 {
		t.Fatalf("cache/archive/memory constants drifted")
	}
	if !model.Before(model.Entry{PostID: 2, Bucket: 10}, model.Entry{PostID: 99, Bucket: 9}) {
		t.Fatal("newer bucket must sort first")
	}
	if !model.Before(model.Entry{PostID: 9, Bucket: 10}, model.Entry{PostID: 2, Bucket: 10}) {
		t.Fatal("same bucket must sort by larger post id first")
	}
	items := []model.Item{{PostID: 101, Bucket: 7}, {PostID: 100, Bucket: 7}}
	tr := cursor.TripleOf(items)
	if tr.Bucket != 7 || tr.PostID != 100 || tr.Rank != 2 {
		t.Fatalf("unexpected triple: %+v", tr)
	}
	tok := cursor.Encode(tr)
	got, err := cursor.Decode(tok)
	if err != nil || got != tr {
		t.Fatalf("cursor roundtrip failed: %+v %v", got, err)
	}
	if _, err := cursor.Decode(tok + "A"); err == nil {
		t.Fatal("tampered cursor token accepted")
	}
	sRows, sGB := ledger.ProjectedRows("starter")
	rRows, rGB := ledger.ProjectedRows("reference")
	if !(sGB > model.TimelineBudgetGB && rGB <= model.TimelineBudgetGB && sRows > rRows) {
		t.Fatalf("ledger projection contract broken: starter=%.2fGB ref=%.2fGB", sGB, rGB)
	}
}

func TestGateM1PartitionWriteIdempotent(t *testing.T) {
	st := store.NewMem()
	u1, u2 := int64(501), int64(502)
	baseBucket := int64(29000)
	var batch []model.Entry
	for i := 0; i < 1250; i++ {
		ca := (baseBucket+int64(i%3))*model.BucketMS + int64(i)
		batch = append(batch, model.Entry{PostID: int64(100000 + i), AuthorID: 77, CreatedAt: ca, Bucket: ca / model.BucketMS})
	}
	n1, err := st.InboxPut(u1, batch)
	if err != nil || n1 != 1250 {
		t.Fatalf("first insert written=%d err=%v", n1, err)
	}
	n2, err := st.InboxPut(u1, batch)
	if err != nil || n2 != 0 {
		t.Fatalf("idempotent re-insert must write 0 rows, got %d (err=%v)", n2, err)
	}
	if st.InboxCount(u1) != 1250 {
		t.Fatalf("user1 inbox count changed after duplicate write: %d", st.InboxCount(u1))
	}
	if st.InboxCount(u2) != 0 {
		t.Fatalf("composite key leaked into other user partition")
	}
	// Bucket consistency for every returned row.
	rows, err := st.InboxRead(u1, nil, 500)
	if err != nil || len(rows) != 500 {
		t.Fatalf("bounded InboxRead got %d rows err=%v", len(rows), err)
	}
	for _, e := range rows {
		if e.Bucket != e.CreatedAt/model.BucketMS {
			t.Fatalf("row %d not bucketed by (created_at/time_bucket): %+v", e.PostID, e)
		}
	}
	// Cross-batch duplicate post_id from fanout normal push path.
	svc := feed.New(st, fixedNow)
	_ = svc
	p := model.Post{ID: 888001, AuthorID: 7788, CreatedAt: baseBucket * model.BucketMS, Body: "idem"}
	if err := st.Follow(u1, p.AuthorID); err != nil {
		t.Fatal(err)
	}
	if err := fanout.Publish(st, p); err != nil {
		t.Fatal(err)
	}
	beforeC := st.InboxCount(u1)
	_ = fanout.Publish(st, p)
	if st.InboxCount(u1) != beforeC {
		t.Fatalf("same post_id republished twice added rows: before=%d after=%d", beforeC, st.InboxCount(u1))
	}
}

func TestGateM2HeadWritesNeverFollowerInbox(t *testing.T) {
	st := store.NewMem()
	headAuthor := int64(9001)
	normAuthor := int64(9002)
	// Follower pool: 10000 followers for head (threshold boundary), 9999 for normal.
	for u := int64(1); u <= 10000; u++ {
		_ = st.Follow(u, headAuthor)
	}
	for u := int64(1); u <= 9998; u++ {
		_ = st.Follow(u, normAuthor)
	}
	if !fanout.IsHead(st, headAuthor) {
		t.Fatalf("head threshold boundary wrong: 10000 followers must be head")
	}
	// Note: normAuthor must stay strictly below 10000 even after normUser follows.
	_ = normAuthor
	headOnlyUser := int64(555555)
	_ = st.Follow(headOnlyUser, headAuthor) // 10001 followers now
	normUser := int64(555556)
	_ = st.Follow(normUser, normAuthor)
	inboxBefore := st.InboxRows()
	for i := 0; i < 50; i++ {
		if err := fanout.Publish(st, model.Post{ID: int64(700000 + i), AuthorID: headAuthor, CreatedAt: fixedNow() + int64(i)*1000, Body: "head"}); err != nil {
			t.Fatal(err)
		}
	}
	if st.InboxRows() != inboxBefore {
		t.Fatalf("head fanout wrote %d inbox rows; must write 0", st.InboxRows()-inboxBefore)
	}
	if st.InboxCount(headOnlyUser) != 0 {
		t.Fatalf("follower of only a head account got %d inbox rows", st.InboxCount(headOnlyUser))
	}
	if st.OutboxCount(headAuthor) != 50 {
		t.Fatalf("author_outbox should hold 50 head posts, got %d", st.OutboxCount(headAuthor))
	}
	if err := fanout.Publish(st, model.Post{ID: 800001, AuthorID: normAuthor, CreatedAt: fixedNow() + 99999, Body: "norm"}); err != nil {
		t.Fatal(err)
	}
	if st.InboxCount(normUser) != 1 {
		t.Fatalf("normal author post must push into follower inbox")
	}
	svc := feed.New(st, fixedNow)
	pg, err := svc.Timeline(headOnlyUser, "")
	if err != nil || len(pg.Items) != 20 || !pg.HasMore {
		t.Fatalf("head follower timeline must merge outbox into pages of 20: len=%d err=%v", len(pg.Items), err)
	}
}

func TestGateM3DedupTombstoneAndSnapshot(t *testing.T) {
	st := store.NewMem()
	svc := feed.New(st, fixedNow)
	uid := int64(4242)
	// 3 head outboxes (>=10000 followers each so merge pulls from author_outbox)
	// plus normal-author inbox rows: total 2000 distinct items = 100 pages of 20.
	heads := []int64{9101, 9102, 9103}
	for _, h := range heads {
		_ = st.Follow(uid, h)
		for f := int64(610000); f < 619999; f++ {
			_ = st.Follow(f, h)
		}
	}
	id := int64(5000)
	expected := []int64{}
	var pool []model.Entry
	// 20 buckets * 100 items = 2000 items; each head outbox gets 666/667 items,
	// so >= 100 pages (2000/20 = 100 full pages of exactly 20 items).
	for b := int64(0); b < 20; b++ {
		for k := 0; k < 100; k++ {
			id++
			ca := (29000 + b)*model.BucketMS + int64(k*36000)
			author := heads[k%3]
			e := model.Entry{PostID: id, AuthorID: author, CreatedAt: ca, Bucket: ca / model.BucketMS}
			pool = append(pool, e)
			if k%5 == 0 {
				// 20% of items go through normal inbox to exercise inbox+outbox merge.
				if _, err := st.InboxPut(uid, []model.Entry{e}); err != nil {
					t.Fatal(err)
				}
			} else {
				_ = st.OutboxAppend(e)
			}
		}
	}
	sort.Slice(pool, func(i, j int) bool { return model.Before(pool[i], pool[j]) })
	for _, e := range pool {
		expected = append(expected, e.PostID)
	}
	// Inject duplicate inbox rows to simulate duplicate fanout delivery.
	dupRows := []model.Entry{pool[0], pool[5], pool[10], pool[1200]}
	if _, err := st.InboxPut(uid, dupRows); err != nil {
		t.Fatal(err)
	}
	cur := ""
	seen := map[int64]bool{}
	var got []int64
	pages := 0
	for {
		pg, err := svc.Timeline(uid, cur)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, it := range pg.Items {
			if seen[it.PostID] {
				t.Fatalf("duplicate post %d across pages (page %d)", it.PostID, pages)
			}
			seen[it.PostID] = true
			got = append(got, it.PostID)
		}
		if len(pg.Items) > model.PageSize {
			t.Fatalf("page larger than 20: %d", len(pg.Items))
		}
		if !pg.HasMore {
			break
		}
		cur = pg.NextCursor
		tr, err := cursor.Decode(cur)
		if err != nil {
			t.Fatalf("cursor decode failed on page %d: %v", pages, err)
		}
		last := pg.Items[len(pg.Items)-1]
		if tr.PostID != last.PostID || tr.Bucket != last.Bucket {
			t.Fatalf("cursor triple not bound to whole page %d: %+v vs %+v", pages, tr, last)
		}
	}
	if len(got) != 2000 || pages != 100 {
		t.Fatalf("expected exact 100 pages x 20 = 2000 items, got pages=%d items=%d", pages, len(got))
	}
	for i := range got {
		if got[i] != expected[i] {
			t.Fatalf("order mismatch at %d: got %d want %d", i, got[i], expected[i])
		}
	}
	// Retract a post and verify it never reappears on page 1 or deep pages.
	victim := got[5]
	if err := svc.Retract(victim); err != nil {
		t.Fatal(err)
	}
	cur2 := ""
	for {
		pg, err := svc.Timeline(uid, cur2)
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range pg.Items {
			if it.PostID == victim {
				t.Fatalf("tombstoned post %d visible during cursor walk", victim)
			}
		}
		if !pg.HasMore {
			break
		}
		cur2 = pg.NextCursor
	}
	digest := func() string {
		c := ""
		var b bytes.Buffer
		for {
			p, _ := svc.Timeline(uid, c)
			for _, it := range p.Items {
				fmt.Fprintf(&b, "%d,", it.PostID)
			}
			if !p.HasMore {
				break
			}
			c = p.NextCursor
		}
		return b.String()
	}
	if digest() != digest() {
		t.Fatal("non-deterministic timeline digest")
	}
	_ = json.Marshal
	_ = os.Args
	_ = time.Now
	_ = filepath.Separator
}
