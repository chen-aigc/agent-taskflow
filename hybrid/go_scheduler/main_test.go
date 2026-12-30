package main

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

func TestHashKnownVector(t *testing.T) {
	out := goHash(1024, 3)
	var m map[string]any
	if err := json.Unmarshal([]byte(out), &m); err != nil {
		t.Fatalf("goHash output is not JSON: %v (%q)", err, out)
	}
	if got := m["mode"]; got != "hash" {
		t.Fatalf("mode=%v want hash", got)
	}
	if got := m["hash"]; got != "fc3a7d5677125325" {
		t.Fatalf("hash=%v want fc3a7d5677125325", got)
	}
	if got := m["bytes"]; got != float64(3072) {
		t.Fatalf("bytes=%v want 3072", got)
	}
}

func TestPrimesKnownValues(t *testing.T) {
	cases := []struct {
		n     int64
		count int64
		sum   uint64
	}{
		{2, 1, 2},
		{10, 4, 17},
		{1000, 168, 76127},
		{1000000, 78498, 37550402023},
	}
	for _, c := range cases {
		count, sum, err := primesCtx(context.Background(), c.n)
		if err != nil {
			t.Fatalf("primesCtx(%d): %v", c.n, err)
		}
		if count != c.count || sum != c.sum {
			t.Fatalf("primesCtx(%d)=(%d,%d) want (%d,%d)", c.n, count, sum, c.count, c.sum)
		}
	}
}

func TestRunJobValidation(t *testing.T) {
	good := []job{
		{ID: "p1", Kind: "primes", Spec: json.RawMessage(`{"n":1000,"timeout_ms":5000}`)},
		{ID: "h1", Kind: "hash", Spec: json.RawMessage(`{"size":64,"rounds":2,"timeout_ms":5000}`)},
		{ID: "s1", Kind: "sleep", Spec: json.RawMessage(`{"ms":0,"timeout_ms":5000}`)},
	}
	for _, j := range good {
		r := runJob(j)
		if !r.OK || r.Output == "" || r.ID != j.ID {
			t.Fatalf("runJob(%s) should succeed: %+v", j.ID, r)
		}
	}
	var p map[string]any
	if err := json.Unmarshal([]byte(runJob(good[0]).Output), &p); err != nil || p["count"] != float64(168) {
		t.Fatalf("primes output unexpected: %q err=%v", runJob(good[0]).Output, err)
	}
	bad := []job{
		{ID: "b1", Kind: "nope"},
		{ID: "b2", Kind: "primes", Spec: json.RawMessage(`{"n":1}`)},
		{ID: "b3", Kind: "primes", Spec: json.RawMessage(`{"n":200000001}`)},
		{ID: "b4", Kind: "hash", Spec: json.RawMessage(`{"size":-1,"rounds":1}`)},
		{ID: "b5", Kind: "hash", Spec: json.RawMessage(`{"size":1,"rounds":0}`)},
		{ID: "b6", Kind: "sleep", Spec: json.RawMessage(`{"ms":-1}`)},
		{ID: "b7", Kind: "primes", Spec: json.RawMessage(`not-json`)},
	}
	for _, j := range bad {
		r := runJob(j)
		if r.OK || r.Error == "" {
			t.Fatalf("runJob(%s) should fail with error: %+v", j.ID, r)
		}
	}
}

func TestRunJobTimeouts(t *testing.T) {
	r := runJob(job{ID: "s", Kind: "sleep", Spec: json.RawMessage(`{"ms":500,"timeout_ms":30}`)})
	if r.OK || !strings.Contains(r.Error, "sleep 超时（30ms）") {
		t.Fatalf("sleep timeout: ok=%v err=%q", r.OK, r.Error)
	}
	r = runJob(job{ID: "h", Kind: "hash", Spec: json.RawMessage(`{"size":50000000,"rounds":100000,"timeout_ms":20}`)})
	if r.OK || !strings.Contains(r.Error, "hash 超时（20ms）") {
		t.Fatalf("hash timeout: ok=%v err=%q", r.OK, r.Error)
	}
	r = runJob(job{ID: "p", Kind: "primes", Spec: json.RawMessage(`{"n":200000000,"timeout_ms":20}`)})
	if r.OK || !strings.Contains(r.Error, "primes 超时（20ms）") {
		t.Fatalf("primes timeout: ok=%v err=%q", r.OK, r.Error)
	}
}

// 在 -race 下并发调用 runJob，覆盖潜在共享状态。
func TestRunJobConcurrent(t *testing.T) {
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				r := runJob(job{ID: "x", Kind: "hash", Spec: json.RawMessage(`{"size":256,"rounds":2,"timeout_ms":5000}`)})
				if !r.OK || !strings.Contains(r.Output, `"hash"`) {
					t.Errorf("concurrent runJob failed: %+v", r)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func FuzzHash(f *testing.F) {
	f.Add(int64(16), int64(2))
	f.Add(int64(1), int64(1))
	f.Fuzz(func(t *testing.T, size, rounds int64) {
		s := int64(uint64(size)%1024) + 1
		r := int64(uint64(rounds)%8) + 1
		out, err := hashCtx(context.Background(), s, r)
		if err != nil {
			t.Fatalf("hashCtx: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(out), &m); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if got, ok := m["bytes"].(float64); !ok || got != float64(s*r) {
			t.Fatalf("bytes=%v want %d", m["bytes"], s*r)
		}
		h, _ := m["hash"].(string)
		if len(h) != 16 {
			t.Fatalf("hash length=%d want 16", len(h))
		}
	})
}

func FuzzPrimes(f *testing.F) {
	f.Add(int64(2))
	f.Add(int64(1000))
	f.Fuzz(func(t *testing.T, n int64) {
		n = int64(uint64(n)%10001) + 2
		count, sum, err := primesCtx(context.Background(), n)
		if err != nil {
			t.Fatalf("primesCtx: %v", err)
		}
		if count < 1 || sum < 2 {
			t.Fatalf("primesCtx(%d)=(%d,%d) invalid", n, count, sum)
		}
		if count > n {
			t.Fatalf("primesCtx(%d) count=%d > n", n, count)
		}
	})
}
