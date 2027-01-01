// Package tests holds the public smoke tests shipped inside the candidate
// workspace. They assert the starter contracts that must stay intact.
package tests

import (
	"testing"
	"time"

	"belfry/cursor"
	"belfry/feed"
	"belfry/model"
	"belfry/seed"
	"belfry/store"
)

func TestSmokeCursorRoundTrip(t *testing.T) {
	items := []model.Item{{PostID: 50, Bucket: 10}, {PostID: 40, Bucket: 10}}
	tr := cursor.TripleOf(items)
	tok := cursor.Encode(tr)
	got, err := cursor.Decode(tok)
	if err != nil || got.Bucket != tr.Bucket || got.PostID != tr.PostID || got.Rank != tr.Rank {
		t.Fatalf("cursor round trip mismatch: %+v %v", got, err)
	}
}

func TestSmokeFollowAndNormalPush(t *testing.T) {
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 1700000000000 })
	if err := st.Follow(7, 100); err != nil {
		t.Fatal(err)
	}
	p := model.Post{ID: 1, AuthorID: 100, CreatedAt: 1700000000000, Body: "hello"}
	if err := svc.Publish(p); err != nil {
		t.Fatal(err)
	}
	pg, err := svc.Timeline(7, "")
	if err != nil || len(pg.Items) != 1 || pg.Items[0].PostID != 1 {
		t.Fatalf("expected post 1 on follower timeline, got %+v err=%v", pg, err)
	}
}

func TestSmokeUnfollowerSeesNothing(t *testing.T) {
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 1700000000000 })
	_ = svc.Publish(model.Post{ID: 1, AuthorID: 100, CreatedAt: 1700000000000, Body: "x"})
	pg, err := svc.Timeline(7, "")
	if err != nil || len(pg.Items) != 0 {
		t.Fatalf("unexpected items: %+v %v", pg.Items, err)
	}
}

func TestSmokeSweepArchive(t *testing.T) {
	st := store.NewMem()
	now := int64(2000000000000)
	svc := feed.New(st, func() int64 { return now })
	_ = st.Follow(7, 100)
	oldT := now - model.ArchiveAgeMS - int64(2*model.BucketMS)
	_ = svc.Publish(model.Post{ID: 1, AuthorID: 100, CreatedAt: oldT, Body: "old"})
	moved, err := svc.SweepArchive(now)
	if err != nil || moved < 1 {
		t.Fatalf("expected sweep to move old rows, moved=%d err=%v", moved, err)
	}
}

func TestSmokeSeedDeterministicCounts(t *testing.T) {
	t.Parallel()
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 0 })
	sc := seed.Build(st, svc)
	if sc.EdgeCount != 200000 || len(sc.Posts) != 2000 || sc.Users != 20000 {
		t.Fatalf("seed shape mismatch: edges=%d posts=%d users=%d", sc.EdgeCount, len(sc.Posts), sc.Users)
	}
	t0 := time.Now()
	pg, err := svc.Timeline(sc.TargetUser, "")
	if err != nil || len(pg.Items) != model.PageSize || pg.Items[0].PostID != 2000 {
		t.Fatalf("first page mismatch: %+v %v", pg, err)
	}
	_ = t0
}
