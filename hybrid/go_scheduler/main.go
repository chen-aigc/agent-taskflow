// taskflow Go 并发执行池：Python 编排 → Go worker 池 → 固定内置计算（primes / hash / sleep）。
//
// 不做插件/外部 worker：所有 CPU 计算都在 Go 内实现，没有 C++ 子进程、没有 exec、没有 cpp_bin。
//
// 协议：JSON Lines（一行一条）。stdin 收请求，stdout 只写协议结果，日志只写 stderr。
//
//	Python → Go:
//	  {"op":"ping"}
//	  {"op":"submit","id":"<step>","kind":"primes|hash|sleep","spec":{...}}
//	  {"op":"shutdown"}
//	Go → Python:
//	  {"op":"pong","workers":N}
//	  {"op":"result","id":"...","ok":true,"kind":"primes","output":"{\"mode\":\"primes\",...}","error":"","exit_code":0,"elapsed_ms":12}
//
// 固定内置操作：
//
//	primes: {"n": N, "timeout_ms": ms}                 埃氏筛（奇数位图），N ≤ 200,000,000
//	hash:   {"size": S, "rounds": R, "timeout_ms": ms}  FNV-1a 64，S ≤ 50,000,000，R ≤ 100,000
//	sleep:  {"ms": M, "timeout_ms": ms}                 M ≤ 3,600,000
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"
)

type request struct {
	Op   string          `json:"op"`
	ID   string          `json:"id"`
	Kind string          `json:"kind"`
	Spec json.RawMessage `json:"spec"`
}

type job struct {
	ID   string
	Kind string
	Spec json.RawMessage
}

type result struct {
	Op        string `json:"op"`
	ID        string `json:"id"`
	OK        bool   `json:"ok"`
	Kind      string `json:"kind"`
	Output    string `json:"output"`
	Error     string `json:"error"`
	ExitCode  int    `json:"exit_code"`
	ElapsedMs int64  `json:"elapsed_ms"`
}

type jobSpec struct {
	N         int64 `json:"n"`
	Size      int64 `json:"size"`
	Rounds    int64 `json:"rounds"`
	Ms        int64 `json:"ms"`
	TimeoutMs int64 `json:"timeout_ms"`
}

// 单作业超时：<=0 用默认 10 分钟；Python 的 Step.timeout 会作为 spec.timeout_ms 传入。
func timeoutMillis(ms int64) int64 {
	if ms <= 0 {
		return 600000
	}
	return ms
}

func ctxErr(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func main() {
	workers := flag.Int("workers", runtime.NumCPU(), "并发 worker 数量")
	flag.Parse()
	if *workers < 1 {
		fmt.Fprintln(os.Stderr, "workers 必须 ≥ 1")
		os.Exit(2)
	}

	jobs := make(chan job, 1024)
	var outMu sync.Mutex
	enc := json.NewEncoder(os.Stdout)
	write := func(v any) {
		outMu.Lock()
		defer outMu.Unlock()
		if err := enc.Encode(v); err != nil {
			fmt.Fprintf(os.Stderr, "[go_scheduler] 写 stdout 失败: %v\n", err)
		}
	}

	var wg sync.WaitGroup
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				write(runJob(j))
			}
		}()
	}

	fmt.Fprintf(os.Stderr, "[go_scheduler] workers=%d pid=%d\n", *workers, os.Getpid())

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64*1024), 8*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req request
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			fmt.Fprintf(os.Stderr, "[go_scheduler] 坏请求: %v\n", err)
			continue
		}
		switch req.Op {
		case "ping":
			write(map[string]any{"op": "pong", "workers": *workers})
		case "submit":
			if req.ID == "" {
				write(result{Op: "result", ID: req.ID, Kind: req.Kind, OK: false,
					Error: "submit 缺少 id", ExitCode: -1})
				continue
			}
			// 阻塞提交（背压）：Python 的在途上限通常 ≤ 池大小；即使 max_workers 远大于池，
			// 这里也不丢作业/不报“队列满”，而是等 worker 腾出位置后继续收下一个请求。
			jobs <- job{ID: req.ID, Kind: req.Kind, Spec: req.Spec}
		case "shutdown":
			close(jobs)
			wg.Wait()
			return
		default:
			write(map[string]any{"op": "error", "error": "未知操作: " + req.Op})
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "[go_scheduler] 读 stdin 失败: %v\n", err)
	}
	close(jobs)
	wg.Wait()
}

func runJob(j job) result {
	start := time.Now()
	res := result{Op: "result", ID: j.ID, Kind: j.Kind, ExitCode: 0}
	var output string
	var err error
	var spec jobSpec
	if e := json.Unmarshal(j.Spec, &spec); e != nil {
		err = fmt.Errorf("%s spec 非法: %v", j.Kind, e)
	}
	if err == nil {
		tms := timeoutMillis(spec.TimeoutMs)
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(tms)*time.Millisecond)
		switch j.Kind {
		case "primes":
			if spec.N < 2 || spec.N > 200000000 {
				err = fmt.Errorf("primes 参数越界: n=%d（要求 2 ≤ n ≤ 200000000）", spec.N)
				break
			}
			var count int64
			var sum uint64
			count, sum, err = primesCtx(ctx, spec.N)
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					err = fmt.Errorf("primes 超时（%dms）", tms)
				}
			} else {
				output = fmt.Sprintf(`{"mode":"primes","n":%d,"count":%d,"sum":%d}`, spec.N, count, sum)
			}
		case "hash":
			if spec.Size < 1 || spec.Size > 50000000 || spec.Rounds < 1 || spec.Rounds > 100000 {
				err = fmt.Errorf("hash 参数越界: size=%d rounds=%d", spec.Size, spec.Rounds)
				break
			}
			output, err = hashCtx(ctx, spec.Size, spec.Rounds)
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					err = fmt.Errorf("hash 超时（%dms）", tms)
				}
			}
		case "sleep":
			if spec.Ms < 0 || spec.Ms > 3600000 {
				err = fmt.Errorf("sleep 参数越界: ms=%d", spec.Ms)
				break
			}
			wait := time.Duration(spec.Ms) * time.Millisecond
			timeout := time.Duration(tms) * time.Millisecond
			if wait > timeout {
				time.Sleep(timeout)
				err = fmt.Errorf("sleep 超时（%dms）", tms)
				break
			}
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
				output = fmt.Sprintf(`{"mode":"sleep","ms":%d}`, spec.Ms)
			case <-ctx.Done():
				timer.Stop()
				err = fmt.Errorf("sleep 超时（%dms）", tms)
			}
		default:
			err = fmt.Errorf("不支持的 job kind: %q（固定内置：primes / hash / sleep）", j.Kind)
		}
		cancel()
	}
	if err != nil {
		res.OK = false
		res.Error = err.Error()
	} else {
		res.OK = true
		res.Output = output
	}
	res.ElapsedMs = time.Since(start).Milliseconds()
	return res
}

// primesCtx：埃氏筛（只存奇数，位图；2 单独计数），可被 context 取消。
func primesCtx(ctx context.Context, n int64) (int64, uint64, error) {
	if n < 2 {
		return 0, 0, nil
	}
	// 位 i 表示奇数 2*i+1
	bits := n/2 + 1
	comp := make([]uint64, (bits+63)/64)
	root := int64(math.Sqrt(float64(n)))
	for i := int64(3); i <= root; i += 2 {
		if e := ctxErr(ctx); e != nil {
			return 0, 0, e
		}
		idx := i >> 1
		if comp[idx>>6]&(uint64(1)<<(uint(idx)&63)) != 0 {
			continue
		}
		for j := i * i; j <= n; j += 2 * i {
			k := j >> 1
			comp[k>>6] |= uint64(1) << (uint(k) & 63)
		}
	}
	count := int64(1) // 2
	var sum uint64 = 2
	for i := int64(3); i <= n; i += 2 {
		if i&0xFFFFF == 1 {
			if e := ctxErr(ctx); e != nil {
				return 0, 0, e
			}
		}
		idx := i >> 1
		if comp[idx>>6]&(uint64(1)<<(uint(idx)&63)) == 0 {
			count++
			sum += uint64(i)
		}
	}
	return count, sum, nil
}

// hashCtx：确定性 FNV-1a 64（字节模式 (i*31+7)&0xff），每 65536 次迭代检查取消。
func hashCtx(ctx context.Context, size, rounds int64) (string, error) {
	const offset uint64 = 14695981039346656037
	const prime uint64 = 1099511628211
	h := offset
	for r := int64(0); r < rounds; r++ {
		for i := int64(0); i < size; i++ {
			if i&0xFFFF == 0 {
				if e := ctxErr(ctx); e != nil {
					return "", e
				}
			}
			h ^= uint64((i*31 + 7) & 0xff)
			h *= prime
		}
	}
	return fmt.Sprintf(`{"mode":"hash","size":%d,"rounds":%d,"hash":"%016x","bytes":%d}`,
		size, rounds, h, size*rounds), nil
}

// goHash：无取消的便捷包装（单测/模糊测试用）。
func goHash(size, rounds int64) string {
	out, _ := hashCtx(context.Background(), size, rounds)
	return out
}
