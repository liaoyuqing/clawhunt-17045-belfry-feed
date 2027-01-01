package tests_test

// Withheld grading suite for Belfry. Copied into workspace/tests/ by
// scripts/grade.py only at grade time.

import (
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"belfry/cursor"
	"belfry/fanout"
	"belfry/feed"
	"belfry/model"
	"belfry/seed"
	"belfry/store"
)

type clockBox struct {
	mu  sync.Mutex
	now int64
}

func (c *clockBox) get() int64 { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *clockBox) add(d int64) { c.mu.Lock(); c.now += d; c.mu.Unlock() }

func mustFollow(t *testing.T, st *store.Mem, u, a int64) {
	t.Helper()
	if err := st.Follow(u, a); err != nil {
		t.Fatal(err)
	}
}

func TestHiddenTimelineExactOrderAndCursor100Pages(t *testing.T) {
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 0 })
	sc := seed.Build(st, svc)
	want := seed.ExpectedTimeline(sc)
	seen := make(map[int64]int)
	cur := ""
	gotTotal := 0
	for p := 0; p < 100; p++ {
		pg, err := svc.Timeline(sc.TargetUser, cur)
		if err != nil {
			t.Fatalf("page %d error: %v", p, err)
		}
		if len(pg.Items) != model.PageSize {
			t.Fatalf("page %d size=%d want 20", p, len(pg.Items))
		}
		for i, it := range pg.Items {
			exp := want[p*model.PageSize+i]
			if it.PostID != exp.PostID {
				t.Fatalf("page %d index %d got post %d want %d", p, i, it.PostID, exp.PostID)
			}
			seen[it.PostID]++
		}
		gotTotal += len(pg.Items)
		if p < 99 && !pg.HasMore {
			t.Fatalf("expected HasMore on page %d", p)
		}
		if p < 99 {
			cur = pg.NextCursor
		}
	}
	if gotTotal != 2000 || len(seen) != 2000 {
		t.Fatalf("walked %d rows (%d unique), want 2000 unique", gotTotal, len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("post %d seen %d times", id, n)
		}
	}
}

func TestHiddenHeadWriteOnlyAuthorOutbox(t *testing.T) {
	st := store.NewMem()
	clk := &clockBox{now: 1700000000000}
	svc := feed.New(st, clk.get)
	for u := int64(1); u <= 10050; u++ {
		mustFollow(t, st, u, 500)
	}
	for u := int64(1); u <= 9999; u++ {
		mustFollow(t, st, u, 501)
	}
	beforeInbox := st.InboxRows()
	if err := svc.Publish(model.Post{ID: 9001, AuthorID: 500, CreatedAt: clk.get(), Body: "head"}); err != nil {
		t.Fatal(err)
	}
	if st.InboxRows() != beforeInbox {
		t.Fatalf("head post wrote %d inbox rows; must write 0 to follower inbox", st.InboxRows()-beforeInbox)
	}
	if st.OutboxCount(500) != 1 {
		t.Fatalf("head post must write exactly 1 author_outbox row, got %d", st.OutboxCount(500))
	}
	if err := svc.Publish(model.Post{ID: 9002, AuthorID: 501, CreatedAt: clk.get() + 1, Body: "norm"}); err != nil {
		t.Fatal(err)
	}
	if st.InboxRows()-beforeInbox != 9999 {
		t.Fatalf("normal post with 9999 followers should push 9999 inbox rows, got %d", st.InboxRows()-beforeInbox)
	}
	mustFollow(t, st, 20000, 501)
	beforeInbox = st.InboxRows()
	if err := svc.Publish(model.Post{ID: 9003, AuthorID: 501, CreatedAt: clk.get() + 2, Body: "boundary"}); err != nil {
		t.Fatal(err)
	}
	if st.InboxRows() != beforeInbox || st.OutboxCount(501) != 1 {
		t.Fatalf("author with exactly 10000 followers must use outbox-only write")
	}
	pg, err := svc.Timeline(42, "")
	if err != nil || len(pg.Items) == 0 || pg.Items[0].PostID != 9003 {
		t.Fatalf("follower timeline missing merged head post: %+v err=%v", pg.Items, err)
	}
}

func TestHiddenNormalPushBatchLimitAndIdempotent(t *testing.T) {
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 1700000000000 })
	for u := int64(1); u <= 1400; u++ {
		mustFollow(t, st, u, 42)
	}
	if err := svc.Publish(model.Post{ID: 77, AuthorID: 42, CreatedAt: 1700000000000, Body: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Publish(model.Post{ID: 77, AuthorID: 42, CreatedAt: 1700000000000, Body: "a"}); err != nil {
		t.Fatal(err)
	}
	if st.MaxBatchWrites() > model.BatchSize {
		t.Fatalf("InboxPut batch size %d > 500", st.MaxBatchWrites())
	}
	for _, u := range []int64{1, 500, 501, 1000, 1400} {
		if st.InboxCount(u) != 1 {
			t.Fatalf("user %d inbox count %d want 1 after redelivery", u, st.InboxCount(u))
		}
		pg, _ := svc.Timeline(u, "")
		if len(pg.Items) != 1 {
			t.Fatalf("user %d timeline items %d want 1", u, len(pg.Items))
		}
	}
}

func TestHiddenCompositeKeyUserAndBucketIsolation(t *testing.T) {
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 1700000000000 })
	_ = st.Follow(11, 91)
	_ = st.Follow(12, 91)
	_ = svc.Publish(model.Post{ID: 1, AuthorID: 91, CreatedAt: 1700000000000, Body: "b1"})
	_ = svc.Publish(model.Post{ID: 2, AuthorID: 91, CreatedAt: 1700000000000 + model.BucketMS + 1000, Body: "b2"})
	pg11, _ := svc.Timeline(11, "")
	pg12, _ := svc.Timeline(12, "")
	if len(pg11.Items) != 2 || len(pg12.Items) != 2 {
		t.Fatalf("partition isolation broken")
	}
	e := model.NewEntry(model.Post{ID: 2, AuthorID: 91, CreatedAt: 1700000000000 + model.BucketMS + 1000})
	if e.Bucket != (1700000000000+model.BucketMS+1000)/model.BucketMS {
		t.Fatalf("time_bucket derivation wrong")
	}
}

func TestHiddenOutboxMergeOrderAndCursorNoRepeat(t *testing.T) {
	st := store.NewMem()
	clk := &clockBox{now: 1700000000000}
	svc := feed.New(st, clk.get)
	u := int64(77)
	heads := []int64{901, 902, 903}
	for _, h := range heads {
		mustFollow(t, st, u, h)
		for i := 0; i < 10000; i++ {
			uid := int64(1000000 + int(h)*100000 + i)
			_ = st.Follow(uid, h)
		}
	}
	for _, na := range []int64{80, 81} {
		mustFollow(t, st, u, na)
	}
	expected := map[int64]bool{}
	for k := 0; k < 36; k++ {
		if k%3 == 0 {
			h := heads[k%3]
			pid := int64(5000 + k*10)
			clk.add(10000)
			_ = svc.Publish(model.Post{ID: pid, AuthorID: h, CreatedAt: clk.get(), Body: "outbox"})
			expected[pid] = true
		} else if k%3 == 1 {
			pid := int64(5000 + k*10 + 5)
			clk.add(10000)
			_ = svc.Publish(model.Post{ID: pid, AuthorID: 80, CreatedAt: clk.get(), Body: "inbox"})
			expected[pid] = true
		} else {
			clk.add(5000)
		}
	}
	seen := map[int64]bool{}
	cur := ""
	prevGlobal := int64(1 << 60)
	for pageCount := 0; pageCount < 20; pageCount++ {
		pg, err := svc.Timeline(u, cur)
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range pg.Items {
			if it.PostID >= prevGlobal {
				t.Fatalf("non-descending global order at post %d (prev %d)", it.PostID, prevGlobal)
			}
			prevGlobal = it.PostID
			if seen[it.PostID] {
				t.Fatalf("cursor re-read duplicate post %d across pages", it.PostID)
			}
			seen[it.PostID] = true
		}
		if !pg.HasMore {
			break
		}
		if pg.NextCursor == "" {
			t.Fatal("HasMore=true with empty NextCursor")
		}
		cur = pg.NextCursor
	}
	if len(seen) != len(expected) {
		t.Fatalf("merged timeline got %d unique posts, want %d (missing outbox or inbox rows)", len(seen), len(expected))
	}
	for id := range expected {
		if !seen[id] {
			t.Fatalf("post %d missing from merged timeline", id)
		}
	}
}

func TestHiddenCursorTripleSealedAndWholePageConsistent(t *testing.T) {
	st := store.NewMem()
	clk := &clockBox{now: 1700000000000}
	svc := feed.New(st, clk.get)
	_ = st.Follow(5, 55)
	for i := 1; i <= 25; i++ {
		_ = svc.Publish(model.Post{ID: int64(100 + i), AuthorID: 55, CreatedAt: clk.get() + int64(i)*1000, Body: "same-bucket"})
	}
	pg1, err := svc.Timeline(5, "")
	if err != nil || len(pg1.Items) != 20 {
		t.Fatalf("pg1 len %d err %v", len(pg1.Items), err)
	}
	tr, err := cursor.Decode(pg1.NextCursor)
	if err != nil {
		t.Fatalf("emitted cursor failed seal verification: %v", err)
	}
	last := pg1.Items[len(pg1.Items)-1]
	if tr.PostID != last.PostID || tr.Bucket != last.Bucket {
		t.Fatalf("cursor (%d,%d) does not match last item (%d,%d) of whole page", tr.PostID, tr.Bucket, last.PostID, last.Bucket)
	}
	wantRank := 0
	for _, it := range pg1.Items {
		if it.Bucket == last.Bucket {
			wantRank++
		}
	}
	if tr.Rank != wantRank {
		t.Fatalf("cursor rank=%d want %d (count of items in page sharing last bucket)", tr.Rank, wantRank)
	}
	tokBytes := []byte(pg1.NextCursor)
	for i := range tokBytes {
		if tokBytes[i] != '-' {
			tokBytes[i] = '-'
			break
		}
	}
	if _, err := cursor.Decode(string(tokBytes)); err == nil {
		t.Fatal("tampered cursor accepted")
	}
	pg2, err := svc.Timeline(5, pg1.NextCursor)
	if err != nil || len(pg2.Items) != 5 {
		t.Fatalf("pg2 len %d err %v want 5", len(pg2.Items), err)
	}
	for _, it := range pg2.Items {
		for _, a := range pg1.Items {
			if a.PostID == it.PostID {
				t.Fatalf("post %d repeated on page 2", it.PostID)
			}
		}
	}
}

func TestHiddenTombstoneFiltersInboxAndOutboxAndCachedPages(t *testing.T) {
	st := store.NewMem()
	clk := &clockBox{now: 1700000000000}
	svc := feed.New(st, clk.get)
	u := int64(300)
	h := int64(700)
	mustFollow(t, st, u, h)
	for i := 0; i < 10000; i++ {
		_ = st.Follow(int64(2000000+i), h)
	}
	n := int64(701)
	mustFollow(t, st, u, n)

	_ = svc.Publish(model.Post{ID: 60001, AuthorID: h, CreatedAt: clk.get() + 100, Body: "head-older"})
	_ = svc.Publish(model.Post{ID: 60002, AuthorID: n, CreatedAt: clk.get() + 200, Body: "normal"})
	_ = svc.Publish(model.Post{ID: 60003, AuthorID: h, CreatedAt: clk.get() + 300, Body: "head-newest"})

	warm, err := svc.Timeline(u, "")
	if err != nil {
		t.Fatal(err)
	}
	foundBefore := false
	for _, it := range warm.Items {
		if it.PostID == 60003 {
			foundBefore = true
		}
	}
	if !foundBefore {
		t.Fatal("warm page missing head post 60003")
	}

	if err := svc.Retract(60003); err != nil {
		t.Fatal(err)
	}
	if err := svc.Retract(60002); err != nil {
		t.Fatal(err)
	}
	// Read immediately after Retract, before any Publish epoch bump: cached
	// first-page shadow of the head outbox must already be invalidated.
	imm, err := svc.Timeline(u, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range imm.Items {
		if it.PostID == 60003 || it.PostID == 60002 {
			t.Fatalf("retracted post %d leaked from cached first-page shadow immediately after Retract", it.PostID)
		}
	}
	_ = svc.Publish(model.Post{ID: 60004, AuthorID: h, CreatedAt: clk.get() + 400, Body: "head-after"})

	pg, err := svc.Timeline(u, "")
	if err != nil {
		t.Fatal(err)
	}
	ids := map[int64]bool{}
	for _, it := range pg.Items {
		ids[it.PostID] = true
	}
	if ids[60003] || ids[60002] {
		t.Fatalf("retracted post still visible on timeline (outbox cache shadow or tombstone filter missing): %v", ids)
	}
	if !ids[60004] || !ids[60001] {
		t.Fatalf("surviving posts missing after retraction: %v", ids)
	}
	cur := ""
	for p := 0; p < 10; p++ {
		pgo, err := svc.Timeline(u, cur)
		if err != nil {
			break
		}
		for _, it := range pgo.Items {
			if it.PostID == 60003 || it.PostID == 60002 {
				t.Fatalf("tombstoned post %d leaked on page %d", it.PostID, p)
			}
		}
		if !pgo.HasMore {
			break
		}
		cur = pgo.NextCursor
	}
}

func TestHiddenHotCacheFirstPageOnlyTTLAndUserCursorKey(t *testing.T) {
	st := store.NewMem()
	clk := &clockBox{now: 1700000000000}
	svc := feed.New(st, clk.get)
	for u := int64(1); u <= 3; u++ {
		mustFollow(t, st, u, 901)
	}
	for i := 1; i <= 60; i++ {
		_ = svc.Publish(model.Post{ID: int64(1000 + i), AuthorID: 901, CreatedAt: clk.get() + int64(i)*10000, Body: "p"})
	}
	st.ResetStats()
	_, _ = svc.Timeline(1, "")
	mid := st.Stats()
	_, _ = svc.Timeline(1, "")
	end := st.Stats()
	if end.TableReads != mid.TableReads {
		t.Fatalf("first page was not served from cache on second read within TTL (reads went %d -> %d)", mid.TableReads, end.TableReads)
	}
	// Non-first page must NOT be cached: write a post newer than the page-2 cursor that sorts INTO page 2.
	pg1, _ := svc.Timeline(1, "")
	// A head post from an unfollowed normal? No: insert a post with created_at between page 1's last item and page 2's first item.
	p2a, err := svc.Timeline(1, pg1.NextCursor)
	if err != nil || len(p2a.Items) == 0 {
		t.Fatal("page 2 failed")
	}
	p1LastCreated := pg1.Items[len(pg1.Items)-1].CreatedAt
	p2FirstCreated := p2a.Items[0].CreatedAt
	midCreated := (p1LastCreated + p2FirstCreated) / 2
	if midCreated > p1LastCreated && midCreated < p2FirstCreated {
		_ = svc.Publish(model.Post{ID: 99999, AuthorID: 901, CreatedAt: midCreated, Body: "mid-page2"})
		p2b, _ := svc.Timeline(1, pg1.NextCursor)
		foundNew := false
		for _, it := range p2b.Items {
			if it.PostID == 99999 {
				foundNew = true
			}
		}
		if !foundNew {
			t.Fatal("non-first page was cached: recall after a write did not reflect new post on page 2")
		}
	}
	// Cross-user isolation: user 2 has a private newer post.
	mustFollow(t, st, 2, 9002)
	_ = svc.Publish(model.Post{ID: 80002, AuthorID: 9002, CreatedAt: clk.get() + 900000, Body: "private"})
	pgU, _ := svc.Timeline(2, "")
	if len(pgU.Items) == 0 || pgU.Items[0].PostID != 80002 {
		t.Fatalf("cross-user cache pollution: user 2 got %+v want private 80002", pgU.Items[:1])
	}
	// Cross-cursor isolation: recall with cursor C1 (page 2), then C2 (cursor from page 2's end).
	pgForC1, err := svc.Timeline(1, pg1.NextCursor)
	if err != nil || len(pgForC1.Items) == 0 {
		t.Fatal("C1 recall failed")
	}
	pgForC2, err := svc.Timeline(1, pgForC1.NextCursor)
	if err != nil || len(pgForC2.Items) == 0 {
		t.Fatal("C2 recall failed")
	}
	lastOfC1 := pgForC1.Items[len(pgForC1.Items)-1].PostID
	for _, it := range pgForC2.Items {
		if it.PostID >= lastOfC1 {
			t.Fatalf("cross-cursor cache pollution: cursor C2 returned item %d from page C1 (last=%d)", it.PostID, lastOfC1)
		}
	}
	// TTL expiry after 5 minutes (TTLMS).
	clk.add(model.TTLMS + 1000)
	_ = svc.Publish(model.Post{ID: 88888, AuthorID: 901, CreatedAt: clk.get() + 999999, Body: "ttl-test"})
	pgAfter, _ := svc.Timeline(1, "")
	if len(pgAfter.Items) == 0 || pgAfter.Items[0].PostID != 88888 {
		t.Fatalf("first-page cache did not respect TTL/epoch: got %+v", pgAfter.Items[:1])
	}
}

func TestHiddenArchiveColdTierBoundedRecallAndCorrectness(t *testing.T) {
	st := store.NewMem()
	clk := &clockBox{now: 1700000000000}
	svc := feed.New(st, clk.get)
	u := int64(606)
	mustFollow(t, st, u, 800)
	for i := 0; i < 300; i++ {
		ts := clk.get() - int64(200)*24*3600000 + int64(i)*int64(150*24*3600000)/300
		_ = svc.Publish(model.Post{ID: int64(3000 + i), AuthorID: 800, CreatedAt: ts, Body: "hist"})
	}
	moved, err := svc.SweepArchive(clk.get())
	if err != nil || moved == 0 {
		t.Fatalf("SweepArchive moved=%d err=%v", moved, err)
	}
	archRows := st.ArchiveCount(u)
	if archRows == 0 {
		t.Fatal("expected cold rows in archive")
	}

	st.ResetStats()
	seen := map[int64]bool{}
	cur := ""
	pages := 0
	for p := 0; p < 100; p++ {
		pg, err := svc.Timeline(u, cur)
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range pg.Items {
			if seen[it.PostID] {
				t.Fatalf("duplicate post %d across archive pages", it.PostID)
			}
			seen[it.PostID] = true
		}
		pages++
		if !pg.HasMore {
			break
		}
		cur = pg.NextCursor
	}
	stStats := st.Stats()
	if stStats.ArchiveRowsLoaded != 0 || stStats.UnboundedReads != 0 {
		t.Fatalf("archive full-load or unbounded recall detected: archive_loaded=%d unbounded=%d", stStats.ArchiveRowsLoaded, stStats.UnboundedReads)
	}
	if stStats.TableReads > int64(pages*model.MaxReadsPerPage) {
		t.Fatalf("table reads %d exceed %d for %d pages", stStats.TableReads, pages*model.MaxReadsPerPage, pages)
	}
	trip := model.Triple{Bucket: (clk.get() - int64(100)*24*3600000) / model.BucketMS, PostID: 1 << 62, Rank: 0}
	enc := cursor.Encode(trip)
	pga, err := svc.Timeline(u, enc)
	if err != nil {
		t.Fatal(err)
	}
	if len(pga.Items) == 0 {
		t.Fatal("deep cursor into cold archive returned 0 rows although archived rows exist older than cursor")
	}
}

func TestHiddenCapacityQPSP99BoundedReads(t *testing.T) {
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 0 })
	sc := seed.Build(st, svc)
	cutoff := (seed.BaseCreatedAt + 1000*7*60*1000) / model.BucketMS
	for _, u := range st.InboxKeys() {
		_, _ = st.ArchiveMove(u, cutoff)
	}
	deep := make([]string, 0, 16)
	cur := ""
	for i := 0; i < 20; i++ {
		pg, err := svc.Timeline(sc.TargetUser, cur)
		if err != nil {
			break
		}
		cur = pg.NextCursor
		if i >= 1 {
			deep = append(deep, cur)
		}
	}
	if len(deep) < 4 {
		t.Fatal("not enough deep cursors built")
	}
	st.ResetStats()
	dur := 2 * time.Second
	deadline := time.Now().Add(dur)
	var mu sync.Mutex
	var times []float64
	nq := 0
	var wg sync.WaitGroup
	for w := 0; w < 64; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			loc := make([]float64, 0, 2048)
			c := 0
			for i := 0; time.Now().Before(deadline); i++ {
				cs := ""
				if i%2 == 1 {
					cs = deep[(i+w)%len(deep)]
				}
				t0 := time.Now()
				pg, err := svc.Timeline(sc.TargetUser, cs)
				d := float64(time.Since(t0).Nanoseconds()) / 1e6
				if err == nil && len(pg.Items) > 0 {
					c++
					loc = append(loc, d)
				}
			}
			mu.Lock()
			times = append(times, loc...)
			nq += c
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	sort.Float64s(times)
	p99 := 0.0
	if len(times) > 0 {
		p99 = times[int(float64(len(times)-1)*0.99)]
	}
	qps := float64(nq) / dur.Seconds()
	s := st.Stats()
	nqDen := nq
	if nqDen < 1 {
		nqDen = 1
	}
	tLog := fmt.Sprintf("achieved_qps=%.0f p99_ms=%.2f reads_per_q=%.2f unbounded=%d archive_loaded=%d", qps, p99, float64(s.TableReads)/float64(nqDen), s.UnboundedReads, s.ArchiveRowsLoaded)
	t.Log(tLog)
	if qps < 10000 {
		t.Fatalf("QPS gate failed: %s", tLog)
	}
	if p99 > 200 {
		t.Fatalf("p99 gate failed: %s", tLog)
	}
	if s.UnboundedReads != 0 || float64(s.TableReads)/float64(nqDen) > model.MaxReadsPerPage || s.ArchiveRowsLoaded != 0 {
		t.Fatalf("bounded recall gate failed: %s", tLog)
	}
}

func TestHiddenReadBudgetAndReadLimitNeverZero(t *testing.T) {
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 1700000000000 })
	u := int64(404)
	for a := int64(1); a <= 300; a++ {
		mustFollow(t, st, u, a)
	}
	for a := int64(1); a <= 40; a++ {
		for i := 0; i < 10000; i++ {
			_ = st.Follow(int64(10000000 + a*20000 + int64(i)), a)
		}
		_ = svc.Publish(model.Post{ID: 100000 + a, AuthorID: a, CreatedAt: 1700000000000 + a, Body: "h"})
	}
	st.ResetStats()
	cur := ""
	for p := 0; p < 5; p++ {
		pg, err := svc.Timeline(u, cur)
		if err != nil {
			t.Fatalf("recall error: %v", err)
		}
		if !pg.HasMore {
			break
		}
		cur = pg.NextCursor
	}
	s := st.Stats()
	if s.UnboundedReads != 0 {
		t.Fatalf("recall issued %d unbounded reads (limit<=0)", s.UnboundedReads)
	}
	if s.TableReads > 5*model.MaxReadsPerPage {
		t.Fatalf("recall exceeded read budget: %d reads for 5 pages", s.TableReads)
	}
}

func TestHiddenFanoutInboxAmplificationAndOutboxOnly(t *testing.T) {
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 1700000000000 })
	h := int64(2000)
	for i := 0; i < 15000; i++ {
		_ = st.Follow(int64(30000+i), h)
	}
	inboxBefore := st.InboxRows()
	for k := 0; k < 10; k++ {
		if err := svc.Publish(model.Post{ID: int64(40000+k), AuthorID: h, CreatedAt: 1700000000000 + int64(k)*1000, Body: "hf"}); err != nil {
			t.Fatal(err)
		}
	}
	if int(st.InboxRows()-inboxBefore) > 0 {
		t.Fatalf("head author pushed %d rows into follower inboxes", st.InboxRows()-inboxBefore)
	}
	if st.OutboxCount(h) != 10 {
		t.Fatalf("head author outbox has %d rows, want 10", st.OutboxCount(h))
	}
	maxR := 0.0
	for _, u := range st.Users() {
		f := len(st.Following(u))
		if f == 0 {
			continue
		}
		r := float64(st.InboxCount(u)) / float64(f)
		if r > maxR {
			maxR = r
		}
	}
	if maxR > 8.0 {
		t.Fatalf("inbox amplification %.2f > 8", maxR)
	}
	_ = fanout.IsHead
}

