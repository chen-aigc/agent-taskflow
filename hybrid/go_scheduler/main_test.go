package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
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
	t.Setenv("TF_NATIVE_HELPER", "1")
	nativeSpecJSON := func(mode string, extra ...string) json.RawMessage {
		argv := append([]string{os.Args[0], "-test.run=^TestNativeHelperProcess$", "--", mode}, extra...)
		b, _ := json.Marshal(map[string]any{"argv": argv, "timeout_ms": 5000, "max_output": 1 << 20})
		return json.RawMessage(b)
	}
	good := []job{
		{ID: "p1", Kind: "primes", Spec: json.RawMessage(`{"n":1000,"timeout_ms":5000}`)},
		{ID: "h1", Kind: "hash", Spec: json.RawMessage(`{"size":64,"rounds":2,"timeout_ms":5000}`)},
		{ID: "s1", Kind: "sleep", Spec: json.RawMessage(`{"ms":0,"timeout_ms":5000}`)},
		{ID: "n1", Kind: "custom_ok", Spec: nativeSpecJSON("ok")},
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
		{ID: "b8", Kind: "custom_fail", Spec: nativeSpecJSON("fail")},
		{ID: "b9", Kind: "custom_bad", Spec: nativeSpecJSON("bad")},
		{ID: "b10", Kind: "custom_flood", Spec: json.RawMessage(
			`{"argv": [` + mustJSON(os.Args[0]) + `,"-test.run=^TestNativeHelperProcess$","--","flood"],"timeout_ms":5000,"max_output":4096}`)},
		{ID: "b11", Kind: "custom_badexit", Spec: json.RawMessage(`{"argv":["/nonexistent/tf_worker_xyz"],"timeout_ms":5000}`)},
	}
	for _, j := range bad {
		r := runJob(j)
		if r.OK || r.Error == "" {
			t.Fatalf("runJob(%s) should fail with error: %+v", j.ID, r)
		}
	}
	if r := runJob(good[3]); !strings.Contains(r.Output, `"value":42`) {
		t.Fatalf("native output unexpected: %q", r.Output)
	}
	if r := runJob(bad[0]); !strings.Contains(r.Error, "不支持的 job kind") {
		t.Fatalf("unknown kind error unexpected: %q", r.Error)
	}
	if r := runJob(bad[7]); !strings.Contains(r.Error, "native 退出码 3") || !strings.Contains(r.Error, "boom") {
		t.Fatalf("native nonzero error unexpected: %q", r.Error)
	}
	if r := runJob(bad[8]); !strings.Contains(r.Error, "native 输出不是合法 JSON") {
		t.Fatalf("native bad-json error unexpected: %q", r.Error)
	}
	if r := runJob(bad[9]); !strings.Contains(r.Error, "native 输出超过限制") {
		t.Fatalf("native flood error unexpected: %q", r.Error)
	}
}

func mustJSON(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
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
	t.Setenv("TF_NATIVE_HELPER", "1")
	nb := nativeSpecJSONForTest("sleep", 200)
	r = runJob(job{ID: "n", Kind: "custom_sleep", Spec: nb})
	if r.OK || !strings.Contains(r.Error, "native 超时（200ms）") {
		t.Fatalf("native timeout: ok=%v err=%q", r.OK, r.Error)
	}
	// 取消：父 context cancel → 内置 sleep 与 daemon 作业都尽快返回 “已取消”
	cctx, ccancel := context.WithCancel(context.Background())
	done := make(chan result, 1)
	go func() {
		done <- runJob(job{ID: "cx", Kind: "sleep",
			Spec: json.RawMessage(`{"ms":5000,"timeout_ms":60000}`), Ctx: cctx})
	}()
	time.Sleep(80 * time.Millisecond)
	ccancel()
	select {
	case r = <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("cancel sleep: did not return")
	}
	if r.OK || r.Error != "已取消" {
		t.Fatalf("cancel sleep: ok=%v err=%q", r.OK, r.Error)
	}
	dcancelCtx, dcancel := context.WithCancel(context.Background())
	done2 := make(chan result, 1)
	go func() {
		done2 <- runJob(job{ID: "cn", Kind: "custom_daemon",
			Spec: daemonSpecForTest(map[string]any{"mode": "calc", "sleep_ms": 5000}, 60000, 5000, 1<<20),
			Ctx:  dcancelCtx})
	}()
	time.Sleep(300 * time.Millisecond)
	dcancel()
	select {
	case r = <-done2:
	case <-time.After(3 * time.Second):
		t.Fatalf("cancel daemon: did not return")
	}
	if r.OK || r.Error != "已取消" {
		t.Fatalf("cancel daemon: ok=%v err=%q", r.OK, r.Error)
	}
	closeAllDaemons()
}

// TestNativeHelperProcess 是 native worker 的测试替身：由 runNative 以子进程方式再次启动本测试二进制。
func TestNativeHelperProcess(t *testing.T) {
	if os.Getenv("TF_NATIVE_HELPER") != "1" {
		return
	}
	mode := os.Args[len(os.Args)-1]
	switch mode {
	case "ok":
		fmt.Println(`{"ok":true,"value":42}`)
	case "fail":
		fmt.Fprintln(os.Stderr, "boom")
		os.Exit(3)
	case "bad":
		fmt.Println("not-json")
	case "flood":
		chunk := strings.Repeat("x", 64*1024)
		for i := 0; i < 32; i++ {
			fmt.Print(chunk)
		}
	case "sleep":
		time.Sleep(5 * time.Second)
		fmt.Println(`{"ok":true}`)
	case "daemon":
		// 常驻 worker 测试替身：ready → 循环处理 run（spec: {mode,n,sleep_ms,fail}）→ shutdown
		fmt.Println(`{"op":"ready"}`)
		sc := bufio.NewScanner(os.Stdin)
		for sc.Scan() {
			var req struct {
				Op   string          `json:"op"`
				ID   string          `json:"id"`
				Spec json.RawMessage `json:"spec"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil {
				continue
			}
			if req.Op == "shutdown" {
				os.Exit(0)
			}
			if req.Op != "run" {
				fmt.Printf("{\"op\":\"result\",\"id\":%q,\"ok\":false,\"error\":\"bad op\"}\n", req.ID)
				continue
			}
			var sp struct {
				Mode    string `json:"mode"`
				N       int64  `json:"n"`
				SleepMs int64  `json:"sleep_ms"`
				Fail    bool   `json:"fail"`
			}
			_ = json.Unmarshal(req.Spec, &sp)
			if sp.SleepMs > 0 {
				time.Sleep(time.Duration(sp.SleepMs) * time.Millisecond)
			}
			if sp.Fail {
				fmt.Printf("{\"op\":\"result\",\"id\":%q,\"ok\":false,\"error\":\"daemon boom\"}\n", req.ID)
				continue
			}
			fmt.Printf("{\"op\":\"result\",\"id\":%q,\"ok\":true,\"data\":{\"pid\":%d,\"value\":%d,\"kind\":%q}}\n",
				req.ID, os.Getpid(), sp.N*2, sp.Mode)
		}
		os.Exit(0)
	case "daemon_silent":
		time.Sleep(5 * time.Second)
	case "daemon_badready":
		fmt.Println("hello not json")
		time.Sleep(5 * time.Second)
	}
	os.Exit(0)
}

func nativeSpecJSONForTest(mode string, timeoutMs int64) json.RawMessage {
	argv := []string{os.Args[0], "-test.run=^TestNativeHelperProcess$", "--", mode}
	b, _ := json.Marshal(map[string]any{"argv": argv, "timeout_ms": timeoutMs, "max_output": 1 << 20})
	return json.RawMessage(b)
}

func daemonSpecForTest(request map[string]any, timeoutMs, startupMs, maxOut int64) json.RawMessage {
	spawn := []string{os.Args[0], "-test.run=^TestNativeHelperProcess$", "--", "daemon"}
	b, _ := json.Marshal(map[string]any{
		"mode": "daemon", "spawn": spawn, "request": request,
		"timeout_ms": timeoutMs, "startup_timeout_ms": startupMs, "max_output": maxOut,
	})
	return json.RawMessage(b)
}

// TestRunJobDaemon 覆盖常驻 native worker：热池复用（同 PID）、错误响应后复用、超时杀进程后重起。
func TestRunJobDaemon(t *testing.T) {
	t.Setenv("TF_NATIVE_HELPER", "1")
	defer closeAllDaemons()
	run := func(id string, req map[string]any, timeoutMs int64) result {
		return runJob(job{ID: id, Kind: "custom_daemon", Spec: daemonSpecForTest(req, timeoutMs, 5000, 1<<20)})
	}
	parse := func(r result) (pid, value float64, kind string) {
		if !r.OK {
			t.Fatalf("daemon job %s failed: %+v", r.ID, r)
		}
		var m map[string]any
		if e := json.Unmarshal([]byte(r.Output), &m); e != nil {
			t.Fatalf("daemon output not JSON: %q err=%v", r.Output, e)
		}
		pid, _ = m["pid"].(float64)
		value, _ = m["value"].(float64)
		kind, _ = m["kind"].(string)
		return
	}
	r1 := run("d1", map[string]any{"mode": "calc", "n": 21}, 5000)
	r2 := run("d2", map[string]any{"mode": "calc", "n": 5}, 5000)
	pid1, v1, _ := parse(r1)
	pid2, v2, _ := parse(r2)
	if v1 != 42 || v2 != 10 {
		t.Fatalf("daemon values: %v %v", v1, v2)
	}
	if pid1 != pid2 || pid1 == 0 {
		t.Fatalf("daemon worker should be reused: pid1=%v pid2=%v", pid1, pid2)
	}
	// ok=false 响应：worker 仍健康，后续 job 复用同一进程
	r3 := run("d3", map[string]any{"mode": "calc", "fail": true}, 5000)
	if r3.OK || !strings.Contains(r3.Error, "daemon boom") {
		t.Fatalf("daemon error response: %+v", r3)
	}
	r4 := run("d4", map[string]any{"mode": "calc", "n": 7}, 5000)
	pid4, v4, _ := parse(r4)
	if v4 != 14 || pid4 != pid1 {
		t.Fatalf("daemon should reuse worker after ok=false: pid=%v want %v", pid4, pid1)
	}
	// 超时：杀 worker 树并返回超时；下次 job 必须新起进程（PID 变）
	r5 := run("d5", map[string]any{"mode": "calc", "n": 1, "sleep_ms": 5000}, 150)
	if r5.OK || !strings.Contains(r5.Error, "native 超时（150ms）") {
		t.Fatalf("daemon timeout: %+v", r5)
	}
	r6 := run("d6", map[string]any{"mode": "calc", "n": 3}, 5000)
	pid6, v6, _ := parse(r6)
	if v6 != 6 || pid6 == pid1 {
		t.Fatalf("daemon should respawn after timeout: pid=%v old=%v", pid6, pid1)
	}
	// 启动失败：ready 超时 / ready 非 JSON
	spawnSilent := []string{os.Args[0], "-test.run=^TestNativeHelperProcess$", "--", "daemon_silent"}
	b, _ := json.Marshal(map[string]any{"mode": "daemon", "spawn": spawnSilent,
		"request": map[string]any{"mode": "calc", "n": 1}, "timeout_ms": 5000,
		"startup_timeout_ms": 150, "max_output": 1 << 20})
	rs := runJob(job{ID: "ds", Kind: "custom_daemon", Spec: json.RawMessage(b)})
	if rs.OK || !strings.Contains(rs.Error, "native worker 启动超时") {
		t.Fatalf("daemon startup timeout: %+v", rs)
	}
	spawnBad := []string{os.Args[0], "-test.run=^TestNativeHelperProcess$", "--", "daemon_badready"}
	b2, _ := json.Marshal(map[string]any{"mode": "daemon", "spawn": spawnBad,
		"request": map[string]any{"mode": "calc", "n": 1}, "timeout_ms": 5000,
		"startup_timeout_ms": 2000, "max_output": 1 << 20})
	rb := runJob(job{ID: "db", Kind: "custom_daemon", Spec: json.RawMessage(b2)})
	if rb.OK || !strings.Contains(rb.Error, "ready 行不是合法 JSON") {
		t.Fatalf("daemon bad ready: %+v", rb)
	}
	// 并发：4 个 job 并行 → 4 个不同 worker（pool 复用已存在的 1 个 + 新起，至少 2 个 PID 来自并发段）
	ids := []string{"c1", "c2", "c3", "c4"}
	results := make([]result, 4)
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			results[i] = run(id, map[string]any{"mode": "calc", "n": int64(i + 1), "sleep_ms": 120}, 5000)
		}(i, id)
	}
	wg.Wait()
	pids := map[float64]bool{}
	for _, r := range results {
		pid, _, _ := parse(r)
		pids[pid] = true
	}
	if len(pids) < 2 {
		t.Fatalf("concurrent daemon jobs should use multiple workers: %v", pids)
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
