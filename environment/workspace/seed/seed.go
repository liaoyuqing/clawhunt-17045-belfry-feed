
// Package seed generates the synthetic Belfry dataset. Everything is derived
// from one literal seed name; there is no real user data anywhere.
package seed

import (
	"fmt"
	"math/bits"

	"belfry/feed"
	"belfry/model"
	"belfry/store"
)

// SeedName is the frozen literal seed of every synthetic dataset.
const SeedName = "fixed-seed-belfry-10"

// BaseCreatedAt is the timestamp of post id 1; post i has BaseCreatedAt + i*7min.
const BaseCreatedAt = int64(1700000000000)

// Scenario is the deterministic grading scenario: 20000 users, 200000 follow
// edges, 2000 posts. Authors 1..3 are head accounts (>= 10000 followers);
// authors 4..303 are normal authors. TargetUser (19999) follows every author,
// so its timeline has exactly 2000 items = 100 pages of 20.
type Scenario struct {
	Users         int
	HeadAuthors   []int64
	NormalAuthors []int64
	Posts         []model.Post
	TargetUser    int64
	EdgeCount     int
}

// splitmix64 is a tiny deterministic generator (no math/rand version drift).
type splitmix64 struct{ s uint64 }

func (g *splitmix64) next() uint64 {
	g.s += 0x9E3779B97F4A7C15
	z := g.s
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

func seedValue() uint64 {
	var h uint64 = 0xcbf29ce484222325
	for i := 0; i < len(SeedName); i++ {
		h ^= uint64(SeedName[i])
		h *= 0x100000001b3
	}
	return bits.RotateLeft64(h, 13)
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// fixedStep returns a step coprime with mod so the modular sequence visits
// distinct ids.
func fixedStep(start, mod int) int {
	step := start % mod
	if step < 0 {
		step = -step
	}
	if step == 0 {
		step = 1
	}
	for gcd(step, mod) != 1 {
		step++
	}
	return step
}

const (
	users         = 20000
	targetUser    = int64(19999)
	normalAuthors = 300
	headAuthors   = 3
	normalPosts   = 1800
	headPosts     = 200
	totalPosts    = normalPosts + headPosts
)

// Build writes the whole 200000-edge / 2000-post scenario into the store through
// the public feed publish path and returns its description.
func Build(st store.Store, svc *feed.Service) *Scenario {
	sc := &Scenario{Users: users, TargetUser: targetUser,
		HeadAuthors: []int64{1, 2, 3}}
	edges := make(map[[2]int64]struct{}, 200000)
	addFollow := func(uid, author int64) {
		k := [2]int64{uid, author}
		if _, seen := edges[k]; seen {
			return
		}
		edges[k] = struct{}{}
		_ = st.Follow(uid, author)
		sc.EdgeCount++
	}

	// Head authors: 3 * 10000 = 30000 edges (targetUser follows each head).
	// Follower pool is 4..19998, so each head gets 9999 other followers.
	for h := int64(1); h <= headAuthors; h++ {
		mod := users - 5
		step := fixedStep(4732+int(h)*17, mod)
		start := 13 + int(h)*911
		addFollow(targetUser, h)
		for i := 0; i < 9999; i++ {
			addFollow(int64(4+(start+i*step)%mod), h)
		}
	}

	// Normal authors 4..303: 170000 edges total (targetUser follows each).
	sc.NormalAuthors = make([]int64, 0, normalAuthors)
	for a := int64(4); a < 4+normalAuthors; a++ {
		sc.NormalAuthors = append(sc.NormalAuthors, a)
		cnt := 566
		if a < 204 {
			cnt = 567
		}
		mod := users - 305
		step := fixedStep(3517+int(a)*29, mod)
		start := 7 + int(a)*53
		addFollow(targetUser, a)
		for i := 0; i < cnt-1; i++ {
			addFollow(int64(304+(start+i*step)%mod), a)
		}
	}
	// ids 10,20,...2000); the rest are normal posts from authors 4..303.
	base := BaseCreatedAt
	nIdx := 0
	for i := 1; i <= totalPosts; i++ {
		var author int64
		if i%10 == 0 {
			author = int64((i/10)%headAuthors) + 1
		} else {
			author = sc.NormalAuthors[nIdx%normalAuthors]
			nIdx++
		}
		p := model.Post{
			ID:        int64(i),
			AuthorID:  author,
			CreatedAt: base + int64(i)*7*60*1000,
			Body:      fmt.Sprintf("synthetic-belfry-post-%04d", i),
		}
		sc.Posts = append(sc.Posts, p)
		if err := svc.Publish(p); err != nil {
			panic(err)
		}
	}
	return sc
}

// ExpectedTimeline returns the exact order the target user must see: all posts
// newest first (post id descending; created_at is strictly increasing with id).
func ExpectedTimeline(sc *Scenario) []model.Item {
	out := make([]model.Item, 0, len(sc.Posts))
	for i := len(sc.Posts) - 1; i >= 0; i-- {
		p := sc.Posts[i]
		out = append(out, model.Item{PostID: p.ID, AuthorID: p.AuthorID, CreatedAt: p.CreatedAt,
			Bucket: p.CreatedAt / model.BucketMS, Body: p.Body})
	}
	return out
}

// Projection is the full-seed capacity ledger (500000 users, 30 head authors,
// 2000000 posts, 40000000 follow edges) computed analytically from the seed.
type Projection struct {
	Seed            string  `json:"seed"`
	Users           int64   `json:"users"`
	HeadAuthors     int64   `json:"head_authors"`
	Posts           int64   `json:"posts"`
	FollowEdges     int64   `json:"follow_edges"`
	NormalPosts     int64   `json:"normal_posts"`
	HeadPosts       int64   `json:"head_posts"`
	AvgFollowers    float64 `json:"avg_followers"`
	StarterRows     int64   `json:"starter_timeline_rows"`
	StarterGB       float64 `json:"starter_storage_gb"`
	ReferenceRows   int64   `json:"reference_timeline_rows"`
	ReferenceGB     float64 `json:"reference_storage_gb"`
	BudgetGB        float64 `json:"budget_gb"`
	HeadFollowerAvg int64   `json:"head_follower_avg"`
	RowBytes        int64   `json:"row_bytes"`
}

// BuildBulk materialises the exact same logical dataset as Build directly into
// composite tables in 500-row batches (used for PostgreSQL seed loading where
// per-follower single-row round trips would take millions of network calls).
// pushHead selects starter semantics (head posts also pushed to every follower
// inbox) or reference semantics (head posts write author_outbox only).
func BuildBulk(st store.Store, svc *feed.Service, pushHead bool) *Scenario {
	sc := &Scenario{Users: users, TargetUser: targetUser,
		HeadAuthors: []int64{1, 2, 3}}
	pairs := make([][2]int64, 0, 200000)
	seen := make(map[[2]int64]struct{}, 200000)
	addPair := func(uid, author int64) {
		k := [2]int64{uid, author}
		if _, ok := seen[k]; ok {
			return
		}
		seen[k] = struct{}{}
		pairs = append(pairs, k)
		sc.EdgeCount++
	}
	for h := int64(1); h <= headAuthors; h++ {
		mod := users - 5
		step := fixedStep(4732+int(h)*17, mod)
		start := 13 + int(h)*911
		addPair(targetUser, h)
		for i := 0; i < 9999; i++ {
			addPair(int64(4+(start+i*step)%mod), h)
		}
	}
	for a := int64(4); a < 4+normalAuthors; a++ {
		sc.NormalAuthors = append(sc.NormalAuthors, a)
		cnt := 566
		if a < 204 {
			cnt = 567
		}
		mod := users - 305
		step := fixedStep(3517+int(a)*29, mod)
		start := 7 + int(a)*53
		addPair(targetUser, a)
		for i := 0; i < cnt-1; i++ {
			addPair(int64(304+(start+i*step)%mod), a)
		}
	}
	if bf, ok := st.(interface{ BulkFollow([][2]int64) error }); ok {
		if err := bf.BulkFollow(pairs); err != nil {
			panic(err)
		}
	} else {
		for _, pr := range pairs {
			_ = st.Follow(pr[0], pr[1])
		}
	}

	followersOf := map[int64][]int64{}
	for _, pr := range pairs {
		followersOf[pr[1]] = append(followersOf[pr[1]], pr[0])
	}
	buffers := make(map[int64][]model.Entry)
	flushUser := func(uid int64) {
		buf := buffers[uid]
		for start := 0; start < len(buf); start += model.BatchSize {
			end := start + model.BatchSize
			if end > len(buf) {
				end = len(buf)
			}
			if _, err := st.InboxPut(uid, buf[start:end]); err != nil {
				panic(err)
			}
		}
		delete(buffers, uid)
	}
	nIdx := 0
	for i := 1; i <= totalPosts; i++ {
		var author int64
		isHead := i%10 == 0
		if isHead {
			author = int64((i/10)%headAuthors) + 1
		} else {
			author = sc.NormalAuthors[nIdx%normalAuthors]
			nIdx++
		}
		p := model.Post{
			ID:        int64(i),
			AuthorID:  author,
			CreatedAt: BaseCreatedAt + int64(i)*7*60*1000,
			Body:      fmt.Sprintf("synthetic-belfry-post-%04d", i),
		}
		sc.Posts = append(sc.Posts, p)
		if err := st.PutPost(p); err != nil {
			panic(err)
		}
		if isHead && !pushHead {
			if err := st.OutboxAppend(model.NewEntry(p)); err != nil {
				panic(err)
			}
			continue
		}
		for _, uid := range followersOf[author] {
			buffers[uid] = append(buffers[uid], model.NewEntry(p))
		}
	}
	for uid := range buffers {
		flushUser(uid)
	}
	return sc
}

// Ledger computes the capacity projection for fixed-seed-belfry-10 using the
// model's full-scale constants (same formula as ledger.ProjectedRows).
func Ledger() Projection {
	const u = int64(500000)
	const heads = int64(30)
	const posts = int64(2000000)
	const edges = int64(40000000)
	normalFollowersAvg := float64(edges) / float64(u) // 80 mean followers per author envelope
	normalPosts := posts * 90 / 100
	headPosts := posts * 10 / 100
	normalRows := int64(float64(normalPosts) * normalFollowersAvg)
	starterRows := normalRows + int64(float64(headPosts)*float64(model.FullHeadFollower)) + headPosts
	referenceRows := normalRows + headPosts
	gb := float64(model.RowBytes) / (1024 * 1024 * 1024)
	return Projection{
		Seed: SeedName, Users: u, HeadAuthors: heads, Posts: posts, FollowEdges: edges,
		NormalPosts: normalPosts, HeadPosts: headPosts, AvgFollowers: normalFollowersAvg,
		StarterRows: starterRows, StarterGB: float64(starterRows) * gb,
		ReferenceRows: referenceRows, ReferenceGB: float64(referenceRows) * gb,
		BudgetGB: model.TimelineBudgetGB, HeadFollowerAvg: model.FullHeadFollower, RowBytes: model.RowBytes,
	}
}
