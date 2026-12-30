package main

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

func TestGoHashKnownVector(t *testing.T) {
	out := goHash(1024, 3)
	var m map[string]any
	if err := json.Unmarshal([]byte(out), &m); err != nil {
		t.Fatalf("goHash output is not JSON: %v (%q)", err, out)
	}
	if got := m["hash"]; got != "fc3a7d5677125325" {
		t.Fatalf("hash=%v want fc3a7d5677125325", got)
	}
	if got := m["bytes"]; got != float64(3072) {
		t.Fatalf("bytes=%v want 3072", got)
	}
}

func TestLimitedBuffer(t *testing.T) {
	b := &limitedBuffer{limit: 16}
	n, err := b.Write([]byte("0123456789"))
	if err != nil || n != 10 {
		t.Fatalf("first Write=(%d,%v) want (10,nil)", n, err)
	}
	if b.truncated || b.String() != "0123456789" {
		t.Fatalf("unexpected state after first write: truncated=%v str=%q", b.truncated, b.String())
	}
	n, err = b.Write([]byte("abcdefghij"))
	if err != nil || n != 10 {
		t.Fatalf("second Write=(%d,%v) want (10,nil)", n, err)
	}
	if !b.truncated || b.String() != "0123456789abcdef" {
		t.Fatalf("limit not enforced: truncated=%v str=%q", b.truncated, b.String())
	}
	// 超出上限后仍必须读走/返回 len(p)，不能阻塞子进程或继续增长
	n, err = b.Write([]byte("more"))
	if err != nil || n != 4 || b.String() != "0123456789abcdef" {
		t.Fatalf("post-limit Write=(%d,%v) str=%q", n, err, b.String())
	}
	empty := &limitedBuffer{limit: 0}
	if n, err := empty.Write([]byte("x")); err != nil || n != 1 || !empty.truncated || empty.String() != "" {
		t.Fatalf("zero-limit buffer state: n=%d err=%v truncated=%v str=%q", n, err, empty.truncated, empty.String())
	}
}

func TestRunJobValidation(t *testing.T) {
	good := []job{
		{ID: "g1", Kind: "go", Spec: json.RawMessage(`{"op":"hash","size":64,"rounds":2}`)},
		{ID: "s1", Kind: "sleep", Spec: json.RawMessage(`{"ms":0}`)},
	}
	for _, j := range good {
		r := runJob(j)
		if !r.OK || r.Output == "" || r.ID != j.ID {
			t.Fatalf("runJob(%s) should succeed: %+v", j.ID, r)
		}
	}
	bad := []job{
		{ID: "b1", Kind: "nope"},
		{ID: "b2", Kind: "go", Spec: json.RawMessage(`{"op":"hash","size":-1,"rounds":1}`)},
		{ID: "b3", Kind: "sleep", Spec: json.RawMessage(`{"ms":-1}`)},
		{ID: "b4", Kind: "cpp", Spec: json.RawMessage(`{"bin":"relative"}`)},
	}
	for _, j := range bad {
		r := runJob(j)
		if r.OK || r.Error == "" {
			t.Fatalf("runJob(%s) should fail with error: %+v", j.ID, r)
		}
	}
}

func TestRunCppRelativeBinRejected(t *testing.T) {
	if _, _, err := runCpp(cppSpec{Bin: "cpu_worker.exe", Args: []string{"primes", "10"}}); err == nil {
		t.Fatal("relative cpp bin must be rejected")
	}
}

func TestRunJobTimeouts(t *testing.T) {
	r := runJob(job{ID: "s", Kind: "sleep", Spec: json.RawMessage(`{"ms":500,"timeout_ms":30}`)})
	if r.OK || !strings.Contains(r.Error, "sleep 超时（30ms）") {
		t.Fatalf("sleep timeout: ok=%v err=%q", r.OK, r.Error)
	}
	r = runJob(job{ID: "g", Kind: "go", Spec: json.RawMessage(`{"op":"hash","size":50000000,"rounds":100000,"timeout_ms":20}`)})
	if r.OK || !strings.Contains(r.Error, "go 计算超时（20ms）") {
		t.Fatalf("go timeout: ok=%v err=%q", r.OK, r.Error)
	}
}

// 在 -race 下并发调用 runJob，覆盖潜在共享状态（输出格式/校验/哈希无共享数据）。
func TestRunJobConcurrent(t *testing.T) {
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				r := runJob(job{ID: "x", Kind: "go", Spec: json.RawMessage(`{"op":"hash","size":256,"rounds":2}`)})
				if !r.OK || !strings.Contains(r.Output, `"hash"`) {
					t.Errorf("concurrent runJob failed: %+v", r)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func FuzzLimitedBuffer(f *testing.F) {
	f.Add([]byte("hello"), 8)
	f.Add([]byte{}, 0)
	f.Fuzz(func(t *testing.T, data []byte, limit int) {
		lim := int(uint64(limit) % (1 << 20))
		b := &limitedBuffer{limit: lim}
		n, err := b.Write(data)
		if err != nil || n != len(data) {
			t.Fatalf("Write=(%d,%v) want (%d,nil)", n, err, len(data))
		}
		if b.buf.Len() > lim {
			t.Fatalf("buffer len %d exceeds limit %d", b.buf.Len(), lim)
		}
		want := data
		if len(want) > lim {
			want = want[:lim]
		}
		if b.String() != string(want) {
			t.Fatalf("content mismatch: got %d bytes want %d", len(b.String()), len(want))
		}
		if b.truncated != (len(data) > lim) {
			t.Fatalf("truncated=%v want %v (len=%d limit=%d)", b.truncated, len(data) > lim, len(data), lim)
		}
	})
}

func FuzzGoHash(f *testing.F) {
	f.Add(int64(16), int64(2))
	f.Add(int64(1), int64(1))
	f.Fuzz(func(t *testing.T, size, rounds int64) {
		s := int64(uint64(size)%1024) + 1
		r := int64(uint64(rounds)%8) + 1
		out := goHash(s, r)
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
