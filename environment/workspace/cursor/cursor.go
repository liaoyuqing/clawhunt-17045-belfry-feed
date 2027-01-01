
// Package cursor encodes and decodes the sealed page cursor.
// A cursor is the sealed triple (bucket, post_id, rank): bucket and post_id
// identify the last item of the previous page, rank is the number of items of
// that bucket contained in the previous page (the whole page is consistent
// with the cursor it emits).
package cursor

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"belfry/model"
)

// ErrMalformed is returned when a cursor cannot be decoded or fails its seal.
var ErrMalformed = errors.New("cursor: malformed token")

type token struct {
	B int64  `json:"b"`
	P int64  `json:"p"`
	R int    `json:"r"`
	S string `json:"s"`
}

func seal(b int64, p int64, r int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("belfry|%d|%d|%d", b, p, r)))
	return hex.EncodeToString(sum[:8])
}

// Encode seals a triple into an opaque URL-safe token.
func Encode(t model.Triple) string {
	raw, _ := json.Marshal(token{B: t.Bucket, P: t.PostID, R: t.Rank, S: seal(t.Bucket, t.PostID, t.Rank)})
	return base64.RawURLEncoding.EncodeToString(raw)
}

// Decode opens and verifies a token. Tampering with bucket, post_id or rank fails.
func Decode(s string) (model.Triple, error) {
	if s == "" {
		return model.Triple{}, ErrMalformed
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return model.Triple{}, ErrMalformed
	}
	var t token
	if err := json.Unmarshal(raw, &t); err != nil {
		return model.Triple{}, ErrMalformed
	}
	if t.P <= 0 || t.R < 0 || t.B < 0 || t.S != seal(t.B, t.P, t.R) {
		return model.Triple{}, ErrMalformed
	}
	return model.Triple{Bucket: t.B, PostID: t.P, Rank: t.R}, nil
}

// RankOf returns the bucket-rank of the last item of a page: how many items of
// the page share the last item's bucket.
func RankOf(items []model.Item) int {
	if len(items) == 0 {
		return 0
	}
	last := items[len(items)-1].Bucket
	n := 0
	for _, it := range items {
		if it.Bucket == last {
			n++
		}
	}
	return n
}

// TripleOf builds the sealed triple of a non-empty page.
func TripleOf(items []model.Item) model.Triple {
	last := items[len(items)-1]
	return model.Triple{Bucket: last.Bucket, PostID: last.PostID, Rank: RankOf(items)}
}
