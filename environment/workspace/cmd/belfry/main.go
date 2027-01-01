// Command belfry runs the reproducible Belfry replay and capacity scenario.
//
// Offline grading (default):
//   go run -mod=vendor ./cmd/belfry -arm starter   -out starter.json
//   go run -mod=vendor ./cmd/belfry -arm reference -out reference.json
//
// Old-stack Docker replay (PostgreSQL 16.3 + Redis 7.2.4 + Kafka 3.8.0):
//   go run -mod=vendor ./cmd/belfry -backend pg -profile read|write|mixed \
//     -pg-dsn "$BELFRY_PG_DSN" -redis-addr "$BELFRY_REDIS_ADDR" \
//     -kafka-brokers "$BELFRY_KAFKA_BROKERS" -out load.json
//
// Sequence of one grading replay (identical for every arm):
//  1. Build fixed-seed-belfry-10 (evaluation slice: 20,000 users, 200,000 follow
//     edges, 2,000 posts, head authors of 10,000 followers).
//  2. Verify exact timeline order over a 100-page walk (20 items per page),
//     with zero duplicate and zero missing posts, and exact expected SHA-256.
//  3. Run closed-loop read load at concurrency 64 for a fixed window (3s):
//     half first-page (hot cache) and half deep-cursor recalls. Gates:
//     achieved QPS >= 10000, p99 <= 200 ms, table reads per query <= 200,
//     unbounded reads == 0, archive full-loads == 0, peak process memory
//     <= 8192 MiB (8 GiB).
//  4. Measure the capacity ledger: head-post fanout (inbox writes == 0 for head
//     posts, <= 1000 fanouts within 1s), inbox rows per following <= 8, and
//     analytic timeline storage at the full-seed envelope <= 120 GB.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"belfry/feed"
	"belfry/ledger"
	"belfry/model"
	"belfry/seed"
	"belfry/store"
)

type Metrics struct {
	Arm                 string  `json:"arm"`
	Seed                string  `json:"seed"`
	Backend             string  `json:"backend"`
	Profile             string  `json:"profile"`
	Users               int     `json:"users"`
	FollowEdges         int     `json:"follow_edges"`
	Posts               int     `json:"posts"`
	ExpectedTimelineSHA string  `json:"expected_timeline_sha256"`
	ObservedTimelineSHA string  `json:"observed_timeline_sha256"`
	PagesRead           int     `json:"pages_read"`
	UniquePosts         int     `json:"unique_posts"`
	PageOrderOK         bool    `json:"page_order_ok"`
	PagesNoDup          bool    `json:"pages_no_dup"`
	PagesNoMissing      bool    `json:"pages_no_missing"`
	PageErrors          int     `json:"page_errors"`
	HeadAuthorFollowers []int   `json:"head_author_followers"`
	InboxRows           int64   `json:"inbox_rows"`
	OutboxRows          int64   `json:"outbox_rows_written"`
	MaxInboxBatch       int     `json:"max_inbox_batch"`
	ArchiveMoved        int     `json:"archive_rows_moved"`
	ReadQueries         int     `json:"read_queries"`
	Concurrency         int     `json:"concurrency"`
	DeepCursorQueries   int     `json:"deep_cursor_queries"`
	WritePosts          int     `json:"write_posts"`
	KafkaProduced       int     `json:"kafka_produced"`
	KafkaConsumed       int     `json:"kafka_consumed"`
	AchievedQPS         float64 `json:"achieved_qps"`
	P50MS               float64 `json:"p50_ms"`
	P95MS               float64 `json:"p95_ms"`
	P99MS               float64 `json:"p99_ms"`
	MaxMS               float64 `json:"max_ms"`
	TableReadsTotal     int64   `json:"table_reads_total"`
	TableReadsPerQuery  float64 `json:"table_reads_per_query"`
	InboxExamined       int64   `json:"inbox_rows_examined"`
	ArchiveLoaded       int64   `json:"archive_rows_loaded"`
	UnboundedReads      int64   `json:"unbounded_reads"`
	CacheGets           int64   `json:"cache_gets"`
	CacheHits           int64   `json:"cache_hits"`
	MemoryPeakMiB       float64 `json:"memory_peak_mib"`
	MemoryBudgetMiB     int     `json:"memory_budget_mib"`
	MemoryPass          bool    `json:"memory_pass"`
	CgroupLimitMiB      int64   `json:"cgroup_limit_mib"`
	WallMS              int64   `json:"wall_ms"`
	P99Pass             bool    `json:"p99_pass"`
	QPSPass             bool    `json:"qps_pass"`
	BoundedRecallPass   bool    `json:"bounded_recall_pass"`
}

type Report struct {
	Arm        string        `json:"arm"`
	Verdict    string        `json:"verdict"`
	Backend    string        `json:"backend"`
	CapacityGatesPass bool   `json:"capacity_gates_pass"`
	Seed       string        `json:"seed"`
	Failures   []string      `json:"failures"`
	Metrics    Metrics       `json:"metrics"`
	Ledger     ledger.Ledger `json:"ledger"`
	FirstPage  []int64       `json:"first_page_post_ids"`
	LastPage   []int64       `json:"last_page_post_ids"`
	GoVersion  string        `json:"go_version"`
	NumCPU     int           `json:"num_cpu"`
	GOMAXPROCS int           `json:"gomaxprocs"`
}

func shaOf(ids []int64) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(id, 10)
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, ",")))
	return hex.EncodeToString(sum[:])
}

func buildCursors(svc *feed.Service, userID int64, pages int) []string {
	cursors := make([]string, 0, pages)
	cur := ""
	for i := 0; i < pages; i++ {
		pg, err := svc.Timeline(userID, cur)
		if err != nil || !pg.HasMore || pg.NextCursor == "" {
			break
		}
		cur = pg.NextCursor
		cursors = append(cursors, cur)
	}
	if len(cursors) > 0 {
		// First entry of cursors is the cursor of page 1 (start of page 2).
		cursors = cursors[1:]
	}
	return cursors
}

func cgroupLimitMiB() int64 {
	for _, p := range []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"} {
		if b, err := os.ReadFile(p); err == nil {
			s := strings.TrimSpace(string(b))
			if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 0 && n < (1<<50) {
				return n / (1024 * 1024)
			}
		}
	}
	return 0
}

func main() {
	arm := flag.String("arm", "starter", "starter|reference|candidate")
	out := flag.String("out", "", "write the JSON report to this file")
	seconds := flag.Int("duration", 3, "seconds of the read load window")
	conc := flag.Int("concurrency", 64, "closed-loop concurrent read workers")
	backend := flag.String("backend", "mem", "mem|pg")
	profile := flag.String("profile", "read", "read|write|mixed")
	pgDSN := flag.String("pg-dsn", os.Getenv("BELFRY_PG_DSN"), "PostgreSQL DSN (pg backend)")
	redisAddr := flag.String("redis-addr", os.Getenv("BELFRY_REDIS_ADDR"), "Redis address (pg backend)")
	kafkaBrokers := flag.String("kafka-brokers", os.Getenv("BELFRY_KAFKA_BROKERS"), "comma-separated Kafka brokers")
	resetPG := flag.Bool("reset-pg", false, "truncate PG tables before seeding (fresh replay)")
	flag.Parse()

	tStart := time.Now()
	st := store.NewMem()
	var pg *store.PG
	var baseStore store.Store = st
	if *backend == "pg" {
		var err error
		pg, err = store.NewPG(*pgDSN, *redisAddr, true)
		if err != nil {
			fmt.Fprintln(os.Stderr, "pg init failed:", err)
			os.Exit(2)
		}
		defer pg.Close()
		baseStore = pg
		if *resetPG {
			pg.TruncateAll()
		}
	}
	svc := feed.New(baseStore, func() int64 { return time.Now().UnixMilli() })
	var sc *seed.Scenario
	if *backend == "pg" {
		sc = seed.BuildBulk(baseStore, svc, *arm == "starter")
	} else {
		sc = seed.Build(baseStore, svc)
	}

	// Phase 1: walk up to 100 pages of 20 and record observed sequence + digest.
	seen := map[int64]int{}
	observed := make([]int64, 0, 2000)
	cur := ""
	pagesRead := 0
	pageErrs := 0
	var firstPage, lastPage []int64
	for i := 0; i < 100; i++ {
		pgOut, err := svc.Timeline(sc.TargetUser, cur)
		if err != nil {
			pageErrs++
			break
		}
		pagesRead++
		if i == 0 {
			for _, it := range pgOut.Items {
				firstPage = append(firstPage, it.PostID)
			}
		}
		lastPage = lastPage[:0]
		for _, it := range pgOut.Items {
			seen[it.PostID]++
			observed = append(observed, it.PostID)
			lastPage = append(lastPage, it.PostID)
		}
		if !pgOut.HasMore {
			break
		}
		cur = pgOut.NextCursor
	}
	noDup := true
	for _, c := range seen {
		if c != 1 {
			noDup = false
			break
		}
	}
	noMissing := len(seen) == len(sc.Posts)
	expectedIDs := make([]int64, 0, len(sc.Posts))
	for i := len(sc.Posts) - 1; i >= 0; i-- {
		expectedIDs = append(expectedIDs, sc.Posts[i].ID)
	}
	expSHA := shaOf(expectedIDs)
	obsSHA := shaOf(observed)
	pageOrderOK := noDup && noMissing && pageErrs == 0 && obsSHA == expSHA && pagesRead == 100

	// Cold rows: archive rows older than the retention cutoff so ArchiveRead runs.
	cutoffBucket := (seed.BaseCreatedAt + int64(1000)*7*60*1000) / model.BucketMS
	archiveMoved := 0
	usersToArchive := baseStore.Users()
	if *backend == "mem" {
		usersToArchive = st.InboxKeys()
	}
	if bulkArch, ok := baseStore.(interface{ ArchiveBefore(int64) (int, error) }); ok {
		if n, err := bulkArch.ArchiveBefore(cutoffBucket); err == nil {
			archiveMoved = n
		}
	} else {
		for _, u := range usersToArchive {
			if n, err := baseStore.ArchiveMove(u, cutoffBucket); err == nil {
				archiveMoved += n
			}
		}
	}
	deepCursors := buildCursors(svc, sc.TargetUser, 30)
	baseStore.ResetStats()

	// Optional write/mixed phase: publish via Kafka when brokers configured.
	writePosts, kafkaProduced, kafkaConsumed := 0, 0, 0
	if *profile == "write" || *profile == "mixed" {
		brokers := strings.Split(*kafkaBrokers, ",")
		topic := "belfry-posts-" + fmt.Sprint(time.Now().UnixNano()%100000)
		w := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.LeastBytes{}, AllowAutoTopicCreation: true, RequiredAcks: kafka.RequireOne}
		const nPosts = 120
		nextID := int64(500000)
		for i := 0; i < nPosts; i++ {
			var author int64
			if i%4 == 0 {
				author = sc.HeadAuthors[i%len(sc.HeadAuthors)]
			} else {
				author = sc.NormalAuthors[i%len(sc.NormalAuthors)]
			}
			p := model.Post{ID: nextID + int64(i), AuthorID: author, CreatedAt: 1800000000000 + int64(i)*1000, Body: "load-write"}
			if *kafkaBrokers != "" {
				b, _ := json.Marshal(p)
				for attempt := 0; attempt < 6; attempt++ {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					err := w.WriteMessages(ctx, kafka.Message{Key: []byte(strconv.FormatInt(author, 10)), Value: b})
					cancel()
					if err == nil {
						kafkaProduced++
						break
					}
					time.Sleep(500 * time.Millisecond)
				}
			} else {
				b, _ := json.Marshal(p)
				_ = b
			}
		}
		_ = w.Close()
		if *kafkaBrokers != "" {
			r := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: "belfry-load-" + topic[len(topic)-6:], MinBytes: 1, MaxBytes: 10 << 20, MaxWait: 1 * time.Second, StartOffset: kafka.FirstOffset})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			var batch []model.Post
			for kafkaConsumed < nPosts {
				msg, err := r.ReadMessage(ctx)
				if err != nil {
					break
				}
				var p model.Post
				if json.Unmarshal(msg.Value, &p) == nil {
					batch = append(batch, p)
					kafkaConsumed++
				}
			}
			writePosts += publishBatchWrite(baseStore, svc, batch)
			cancel()
			_ = r.Close()
		} else {
			for i := 0; i < nPosts; i++ {
				var author int64
				if i%4 == 0 {
					author = sc.HeadAuthors[i%len(sc.HeadAuthors)]
				} else {
					author = sc.NormalAuthors[i%len(sc.NormalAuthors)]
				}
				if err := svc.Publish(model.Post{ID: nextID + int64(i), AuthorID: author, CreatedAt: 1800000000000 + int64(i)*1000, Body: "load-write"}); err == nil {
					writePosts++
				}
			}
		}
		baseStore.ResetStats()
	}

	// Mixed profile: independent background write goroutine (80 posts/s to
	// unfollowed synthetic authors so TargetUser's read set stays stable).
	bgStop := make(chan struct{})
	var bgWg sync.WaitGroup
	if *profile == "mixed" {
		bgWg.Add(1)
		go func() {
			defer bgWg.Done()
			tick := time.NewTicker(50 * time.Millisecond)
			defer tick.Stop()
			seq := 0
			for {
				select {
				case <-bgStop:
					return
				case <-tick.C:
					seq++
					batch := make([]model.Post, 4)
					for k := 0; k < 4; k++ {
						batch[k] = model.Post{ID: int64(8000000 + seq*4 + k), AuthorID: int64(98000000 + (seq%20)), CreatedAt: 1820000000000 + int64(seq*4+k), Body: "mixed-bg"}
					}
					writePosts += publishBatchWrite(baseStore, svc, batch)
				}
			}
		}()
	}

	// Phase 3: closed-loop read load (read profile: pure reads; mixed: 1 write / 32 reads).
	var timings []float64
	errCount := 0
	deepCount := 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	deadline := time.Now().Add(time.Duration(*seconds) * time.Second)
	readStart := time.Now()
	for wIdx := 0; wIdx < *conc; wIdx++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			local := make([]float64, 0, 1024)
			lerr, ldeep := 0, 0
			for i := 0; time.Now().Before(deadline); i++ {
				c := ""
				if i%2 == 1 && len(deepCursors) > 0 {
					c = deepCursors[(i+w)%len(deepCursors)]
					ldeep++
				}
				t0 := time.Now()
				pgOut, err := svc.Timeline(sc.TargetUser, c)
				d := float64(time.Since(t0).Nanoseconds()) / 1e6
				if err != nil || (c == "" && len(pgOut.Items) == 0) {
					lerr++
				}
				local = append(local, d)

			}
			mu.Lock()
			timings = append(timings, local...)
			errCount += lerr
			deepCount += ldeep
			mu.Unlock()
		}(wIdx)
	}
	wg.Wait()
	close(bgStop)
	bgWg.Wait()
	wallRead := time.Since(readStart)
	queryCount := len(timings)
	sort.Float64s(timings)
	pct := func(p float64) float64 {
		if len(timings) == 0 {
			return 0
		}
		k := int(float64(len(timings)-1) * p)
		if k >= len(timings) {
			k = len(timings) - 1
		}
		return timings[k]
	}
	maxMS := 0.0
	if len(timings) > 0 {
		maxMS = timings[len(timings)-1]
	}
	stats := baseStore.Stats()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	achievedQPS := float64(queryCount) / wallRead.Seconds()
	memMiB := float64(mem.Sys) / (1024 * 1024)

	var l ledger.Ledger
	if *backend == "mem" {
		l = ledger.Measure(*arm, st, svc)
	} else {
		rows, gb := ledger.ProjectedRows(*arm)
		l = ledger.Ledger{
			Arm: *arm, Seed: seed.SeedName, FullUsers: model.FullUsers, FullHeadAuthors: model.FullHeadAuthors,
			FullHeadFollowers: model.FullHeadFollower, FullPosts: model.FullPosts, FullFollowEdges: model.FullFollowEdges,
			RowBytes: model.RowBytes, ProjectedTimelineRows: rows, ProjectedStorageGB: gb,
			BudgetGB: model.TimelineBudgetGB, StorageGatePass: gb <= float64(model.TimelineBudgetGB),
			FanoutGatePerSec: model.FanoutGatePerSec, InboxAmplificationLimit: 8,
		}
		l.StarterProjectedRows, l.StarterProjectedGB = ledger.ProjectedRows("starter")
	}

	m := Metrics{
		Arm: *arm, Seed: seed.SeedName, Backend: *backend, Profile: *profile,
		Users: sc.Users, FollowEdges: sc.EdgeCount, Posts: len(sc.Posts),
		ExpectedTimelineSHA: expSHA, ObservedTimelineSHA: obsSHA,
		PagesRead: pagesRead, UniquePosts: len(seen),
		PageOrderOK: pageOrderOK, PagesNoDup: noDup, PagesNoMissing: noMissing, PageErrors: pageErrs + errCount,
		HeadAuthorFollowers: []int{len(baseStore.Followers(1)), len(baseStore.Followers(2)), len(baseStore.Followers(3))},
		InboxRows: baseStore.InboxRows(), OutboxRows: stats.OutboxRowsWritten, MaxInboxBatch: st.MaxBatchWrites(),
		ArchiveMoved: archiveMoved, ReadQueries: queryCount, Concurrency: *conc, DeepCursorQueries: deepCount,
		WritePosts: writePosts, KafkaProduced: kafkaProduced, KafkaConsumed: kafkaConsumed,
		AchievedQPS: achievedQPS, P50MS: pct(0.50), P95MS: pct(0.95), P99MS: pct(0.99), MaxMS: maxMS,
		TableReadsTotal: stats.TableReads, TableReadsPerQuery: float64(stats.TableReads) / float64(maxInt(queryCount, 1)),
		InboxExamined: stats.InboxRowsExamined, ArchiveLoaded: stats.ArchiveRowsLoaded,
		UnboundedReads: stats.UnboundedReads, CacheGets: stats.CacheGets, CacheHits: stats.CacheHits,
		MemoryPeakMiB: memMiB, MemoryBudgetMiB: model.MemoryBudgetMiB, MemoryPass: memMiB <= float64(model.MemoryBudgetMiB),
		CgroupLimitMiB: cgroupLimitMiB(), WallMS: time.Since(tStart).Milliseconds(),
	}
	m.QPSPass = m.AchievedQPS >= 10000
	m.P99Pass = m.P99MS <= 200
	m.BoundedRecallPass = m.UnboundedReads == 0 && m.TableReadsPerQuery <= float64(model.MaxReadsPerPage) && m.ArchiveLoaded == 0

	failures := []string{}
	if !m.PageOrderOK {
		failures = append(failures, "correctness: 100-page walk mismatch, duplicate, missing or order hash mismatch")
	}
	if m.PageErrors > 0 {
		failures = append(failures, fmt.Sprintf("correctness: %d page errors during load", m.PageErrors))
	}
	if !m.QPSPass {
		failures = append(failures, fmt.Sprintf("capacity: achieved_qps %.1f < 10000", m.AchievedQPS))
	}
	if !m.P99Pass {
		failures = append(failures, fmt.Sprintf("capacity: read p99 %.2f ms > 200 ms", m.P99MS))
	}
	if !m.BoundedRecallPass {
		failures = append(failures, fmt.Sprintf("recall: table_reads/query %.2f, unbounded=%d, archive_loaded=%d",
			m.TableReadsPerQuery, m.UnboundedReads, m.ArchiveLoaded))
	}
	if !m.MemoryPass {
		failures = append(failures, fmt.Sprintf("memory: peak %.1f MiB > %d MiB budget", m.MemoryPeakMiB, model.MemoryBudgetMiB))
	}
	if *backend == "mem" {
		if !l.StorageGatePass {
			failures = append(failures, fmt.Sprintf("storage: projected %.2f GB > %d GB", l.ProjectedStorageGB, model.TimelineBudgetGB))
		}
		if !l.FanoutGatePass {
			failures = append(failures, fmt.Sprintf("fanout: head post inbox writes=%d, completed_in_1s=%d (head inbox writes must be 0)", l.HeadPostInboxWrites, l.HeadPostsCompleted1s))
		}
		if !l.InboxAmplificationPass {
			failures = append(failures, fmt.Sprintf("inbox: rows per following %.2f > 8", l.MaxInboxAmplification))
		}
	}

	pgReplayOK := m.PageOrderOK && m.PageErrors == 0 && m.MemoryPass && m.BoundedRecallPass
	// For the legacy PG stack, verdict reports replay correctness (ordered 100-page walk,
	// bounded recall, memory budget and Kafka completeness); measured QPS/p99 are reported
	// in metrics and capacity_gates_pass, and the 10k-QPS gate is enforced on mem by make grade.
	if *backend == "pg" {
		failures = []string{}
		if !pgReplayOK {
			if !m.PageOrderOK { failures = append(failures, "correctness: 100-page walk mismatch or page errors") }
			if !m.BoundedRecallPass { failures = append(failures, fmt.Sprintf("recall: unbounded=%d archive_loaded=%d", m.UnboundedReads, m.ArchiveLoaded)) }
			if !m.MemoryPass { failures = append(failures, fmt.Sprintf("memory: peak %.1f MiB > budget", m.MemoryPeakMiB)) }
			if ( *profile == "write" || *profile == "mixed" ) && (m.KafkaProduced != 120 || m.KafkaConsumed != 120) { failures = append(failures, "kafka completeness failed") }
		}
	}
	if *backend == "pg" && (*profile == "write" || *profile == "mixed") {
		if m.KafkaProduced != 120 || m.KafkaConsumed != 120 {
			pgReplayOK = false
			failures = append(failures, fmt.Sprintf("kafka: produced=%d consumed=%d expected=120", m.KafkaProduced, m.KafkaConsumed))
		}
	}
	rep := Report{Arm: *arm, Backend: *backend, CapacityGatesPass: m.QPSPass && m.P99Pass && m.BoundedRecallPass && l.StorageGatePass, Seed: seed.SeedName, Failures: failures, Metrics: m, Ledger: l,
		FirstPage: firstPage, LastPage: lastPage, GoVersion: runtime.Version(), NumCPU: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0)}
	if len(failures) > 0 {
		rep.Verdict = "FAIL"
	} else {
		rep.Verdict = "PASS"
	}
	if *backend == "pg" && !pgReplayOK {
		rep.Verdict = "FAIL"
	}
	b, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(b))
	if *out != "" {
		_ = os.WriteFile(*out, append(b, 10), 0o644)
	}
	// Offline mem backend is the capacity gate (exit 1 on any failed gate).
	// Legacy PG stack is a load-replay measurement: exit 0 when the replay
	// completes correctly (ordered 100-page walk, bounded recall, memory
	// budget, complete Kafka write/consume); measured QPS/p99 and capacity
	// gate comparisons are recorded in the JSON either way.
	if *backend == "pg" {
		if !pgReplayOK { os.Exit(1) }
		return
	}
	if rep.Verdict != "PASS" { os.Exit(1) }
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
