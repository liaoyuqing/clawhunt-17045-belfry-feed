package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"time"

	"belfry/feed"
	"belfry/model"
	"belfry/store"
)

type Op struct {
	Seq    int    `json:"seq"`
	Kind   string `json:"kind"`
	ID     int64  `json:"id"`
	Author int64  `json:"author"`
	User   int64  `json:"user"`
}

// buildOps builds a deterministic total-ordered operation sequence. Because the
// sequence is a pure function of fixed constants, replaying the first N complete
// journal records is byte-for-byte equivalent to a clean run over ops[:N].
func buildOps() []Op {
	ops := []Op{}
	seq := 0
	for a := int64(100); a < 130; a++ {
		for u := int64(1000); u < 1040; u++ {
			seq++
			ops = append(ops, Op{Seq: seq, Kind: "follow", User: u, Author: a})
		}
	}
	for u := int64(1000); u < 11020; u++ {
		seq++
		ops = append(ops, Op{Seq: seq, Kind: "follow", User: u, Author: 77})
	}
	pid := int64(100000)
	baseT := int64(1700000000000)
	for i := 0; i < 500; i++ {
		pid++
		author := int64(100 + (i % 30))
		if i%10 == 0 {
			author = 77
		}
		seq++
		ops = append(ops, Op{Seq: seq, Kind: "publish", ID: pid, Author: author, User: baseT + int64(i)*17000})
		if i%13 == 4 {
			seq++
			ops = append(ops, Op{Seq: seq, Kind: "retract", ID: pid - 3})
		}
		if i%17 == 5 {
			seq++
			ops = append(ops, Op{Seq: seq, Kind: "publish", ID: pid, Author: author, User: baseT + int64(i)*17000})
		}
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i].Seq < ops[j].Seq })
	return ops
}

func applyOp(st *store.Mem, svc *feed.Service, op Op) {
	switch op.Kind {
	case "follow":
		_ = st.Follow(op.User, op.Author)
	case "publish":
		_ = svc.Publish(model.Post{ID: op.ID, AuthorID: op.Author, CreatedAt: op.User, Body: fmt.Sprintf("b-%d", op.ID)})
	case "retract":
		_ = svc.Retract(op.ID)
	}
}

func digestAll(svc *feed.Service, nOps int) (string, int) {
	// Re-derive all follower ids from the fixed follow prefix (first 11220 ops).
	users := []int64{}
	for u := int64(1000); u < 1040; u++ {
		users = append(users, u)
	}
	if nOps >= 11220 {
		for u := int64(1040); u < 11020; u++ {
			users = append(users, u)
		}
	}
	_ = opsSentinel
	sort.Slice(users, func(i, j int) bool { return users[i] < users[j] })
	h := sha256.New()
	count := 0
	for _, u := range users {
		cur := ""
		for {
			pg, _ := svc.Timeline(u, cur)
			for _, it := range pg.Items {
				fmt.Fprintf(h, "%d:%d:%d|", u, it.PostID, it.Bucket)
				count++
			}
			if !pg.HasMore || len(pg.Items) == 0 {
				break
			}
			cur = pg.NextCursor
		}
	}
	return hex.EncodeToString(h.Sum(nil)), count
}

const opsSentinel = 0

func main() {
	mode := flag.String("mode", "clean", "clean|work|replay")
	journal := flag.String("journal", "journal.jsonl", "journal path")
	marker := flag.String("marker", "", "ready marker path for work mode")
	killAfter := flag.Int("kill-after", 11400, "committed record count at which to signal ready and continue slowly until killed")
	limit := flag.Int("limit", -1, "clean mode: run only first limit ops")
	flag.Parse()

	ops := buildOps()
	st := store.NewMem()
	svc := feed.New(st, func() int64 { return 1700100000000 })

	if *mode == "work" {
		jf, err := os.OpenFile(*journal, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
		if err != nil {
			panic(err)
		}
		w := bufio.NewWriter(jf)
		for i, op := range ops {
			applyOp(st, svc, op)
			b, _ := json.Marshal(op)
			_, _ = w.Write(append(b, byte(10)))
			if (i+1)%25 == 0 || i == len(ops)-1 || i+1 == *killAfter {
				_ = w.Flush()
				_ = jf.Sync()
			}
			if i+1 == *killAfter {
				_ = os.WriteFile(*marker, []byte("committed"), 0o644)
			}
			if i+1 >= *killAfter {
				time.Sleep(15 * time.Millisecond) // slow post-marker writes so external kill lands mid-stream
			}
		}
		_ = w.Flush()
		_ = jf.Sync()
		// Survived without kill (not expected in gate): block to be sure.
		select {}
	}

	applied := 0
	if *mode == "replay" {
		f, err := os.Open(*journal)
		if err != nil {
			panic(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		var valid []Op
		for sc.Scan() {
			line := sc.Bytes()
			if len(line) == 0 {
				continue
			}
			var op Op
			if err := json.Unmarshal(line, &op); err != nil {
				continue // torn trailing write at crash boundary is discarded
			}
			if op.Seq != len(valid)+1 {
				break // sequence gap: stop at contiguous committed prefix
			}
			valid = append(valid, op)
		}
		_ = f.Close()
		for _, op := range valid {
			applyOp(st, svc, op)
		}
		applied = len(valid)
	} else {
		n := len(ops)
		if *limit > 0 && *limit < n {
			n = *limit
		}
		jf, _ := os.Create(*journal + ".clean")
		for i := 0; i < n; i++ {
			applyOp(st, svc, ops[i])
			b, _ := json.Marshal(ops[i])
			_, _ = jf.Write(append(b, byte(10)))
		}
		_ = jf.Close()
		applied = n
	}
	d, cnt := digestAll(svc, applied)
	out := map[string]interface{}{"digest": d, "items": cnt, "applied_ops": applied}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}
