// taskflow Go 并发执行池：Python 编排 → Go worker 池 → 内置计算（primes / hash / sleep）
// 或自定义 native worker（C++ / CUDA / GPU 等行业算子，由 Python jobs.register_job_kind 注册后
// 以 argv 形式下发；Go 直接 exec、不经 shell、硬超时杀进程、stdout/stderr 有上限）。
//
// 层次：Python 编排（行业无关）→ Go 并发池（行业无关）→ 计算后端（Go 内置 / native worker 可替换）。
// 安全边界：提交原生 argv 的低层接口（Go stdin / GoScheduler.submit）是受信原语，不要暴露给不可信输入；
// Step(job=...) 的自定义 kind 必须经 Python register_job_kind 的 normalize 校验后才能构造 argv。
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
//
// 自定义 native worker（kind 不在内置三个里、spec 带 argv）：
//
//	{"op":"submit","id":"...","kind":"gpu_fft","spec":{"argv":["/path/worker","--n","1024"],"timeout_ms":600000,"max_output":1048576}}
//
// 常驻 native worker（spec.mode == "daemon"）：
//
//	{"op":"submit","id":"...","kind":"gpu_fft","spec":{"mode":"daemon","spawn":["/path/worker","--daemon"],"request":{...},"startup_timeout_ms":30000,"timeout_ms":600000,"max_output":4194304}}
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"
)

type request struct {
	Op      string          `json:"op"`
	ID      string          `json:"id"`
	Kind    string          `json:"kind"`
	Spec    json.RawMessage `json:"spec"`
	Workers int             `json:"workers"`
}

type job struct {
	ID   string
	Kind string
	Spec json.RawMessage
	Ctx  context.Context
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

// 自定义 native worker 的 wire spec（Python jobs.job_to_wire 生成；低层调用方也可直接传）。
type nativeSpec struct {
	Mode             string            `json:"mode"`
	Argv             []string          `json:"argv"`
	Spawn            []string          `json:"spawn"`
	Request          json.RawMessage   `json:"request"`
	TimeoutMs        int64             `json:"timeout_ms"`
	MaxOutput        int64             `json:"max_output"`
	StartupTimeoutMs int64             `json:"startup_timeout_ms"`
	Env              map[string]string `json:"env"`
}

// cappedBuffer：有上限的 stdout/stderr 收集器；超过上限时置 overflow 并调用 onOverflow（取消进程）。
type cappedBuffer struct {
	mu         sync.Mutex
	buf        bytes.Buffer
	limit      int
	overflow   bool
	onOverflow func()
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	if !b.overflow {
		if b.buf.Len()+len(p) > b.limit {
			rem := b.limit - b.buf.Len()
			if rem > 0 {
				b.buf.Write(p[:rem])
			}
			b.overflow = true
			cb := b.onOverflow
			b.mu.Unlock()
			if cb != nil {
				cb()
			}
			return len(p), nil
		}
		b.buf.Write(p)
	}
	b.mu.Unlock()
	return len(p), nil
}

func (b *cappedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *cappedBuffer) Overflow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.overflow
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
	daemonIdleMs := flag.Int64("daemon-idle-ms", 0, "常驻 worker 空闲回收阈值（毫秒；0 关闭）")
	flag.Parse()
	if *workers < 1 {
		fmt.Fprintln(os.Stderr, "workers 必须 ≥ 1")
		os.Exit(2)
	}
	if *daemonIdleMs < 0 {
		fmt.Fprintln(os.Stderr, "daemon-idle-ms 必须 ≥ 0")
		os.Exit(2)
	}
	daemonIdleTimeoutMs = *daemonIdleMs
	daemonMaxIdle = *workers

	jobs := make(chan job, 1024)
	retire := make(chan struct{}, 1024)
	var runMu sync.Mutex
	running := map[string]context.CancelFunc{}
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
	workerCount := 0
	startWorker := func() {
		wg.Add(1)
		workerCount++
		go func() {
			defer wg.Done()
			for {
				select {
				case <-retire:
					return
				case j, ok := <-jobs:
					if !ok {
						return
					}
					res := runJob(j, func(op string, data json.RawMessage) {
						write(map[string]any{"op": op, "id": j.ID, "kind": j.Kind, "data": data})
					})
					// 先摘掉取消句柄再写结果：Runner 收到结果后可能立刻用同一 id 重试提交
					runMu.Lock()
					if c, ok := running[j.ID]; ok {
						c()
						delete(running, j.ID)
					}
					runMu.Unlock()
					write(res)
				}
			}
		}()
	}
	for i := 0; i < *workers; i++ {
		startWorker()
	}

	fmt.Fprintf(os.Stderr, "[go_scheduler] workers=%d pid=%d\n", workerCount, os.Getpid())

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
			write(map[string]any{"op": "pong", "workers": workerCount})
		case "resize":
			n := req.Workers
			if n < 1 || n > 1024 {
				write(map[string]any{"op": "protocol_error", "line": "resize workers 必须在 1..1024"})
				continue
			}
			if n > workerCount {
				for i := workerCount; i < n; i++ {
					startWorker()
				}
			} else if n < workerCount {
				for i := n; i < workerCount; i++ {
					retire <- struct{}{}
				}
				workerCount = n
			}
			fmt.Fprintf(os.Stderr, "[go_scheduler] resize workers=%d\n", workerCount)
		case "submit":
			if req.ID == "" {
				write(result{Op: "result", ID: req.ID, Kind: req.Kind, OK: false,
					Error: "submit 缺少 id", ExitCode: -1})
				continue
			}
			// 阻塞提交（背压）：Python 的在途上限通常 ≤ 池大小；即使 max_workers 远大于池，
			// 这里也不丢作业/不报“队列满”，而是等 worker 腾出位置后继续收下一个请求。
			ctx, cancel := context.WithCancel(context.Background())
			runMu.Lock()
			running[req.ID] = cancel
			runMu.Unlock()
			jobs <- job{ID: req.ID, Kind: req.Kind, Spec: req.Spec, Ctx: ctx}
		case "cancel":
			// 任务级超时/取消：取消正在运行或排队中的 job（内置/一次性/daemon 都会尽快收尾）
			runMu.Lock()
			if c, ok := running[req.ID]; ok {
				c()
			}
			runMu.Unlock()
		case "shutdown":
			close(jobs)
			wg.Wait()
			closeAllDaemons()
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
	closeAllDaemons()
}

func runJob(j job, emit ...func(string, json.RawMessage)) result {
	var emitFn func(string, json.RawMessage)
	if len(emit) > 0 {
		emitFn = emit[0]
	}
	start := time.Now()
	res := result{Op: "result", ID: j.ID, Kind: j.Kind, ExitCode: 0}
	var output string
	var err error
	var spec jobSpec
	var tms int64
	baseCtx := j.Ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if j.Kind == "primes" || j.Kind == "hash" || j.Kind == "sleep" {
		if e := json.Unmarshal(j.Spec, &spec); e != nil {
			err = fmt.Errorf("%s spec 非法: %v", j.Kind, e)
		} else {
			tms = timeoutMillis(spec.TimeoutMs)
		}
	} else {
		output, err = runNative(j.ID, j.Kind, j.Spec, baseCtx, emitFn)
	}
	if err == nil && tms > 0 {
		ctx, cancel := context.WithTimeout(baseCtx, time.Duration(tms)*time.Millisecond)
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
				if errors.Is(err, context.Canceled) {
					err = errors.New("已取消")
				} else if errors.Is(err, context.DeadlineExceeded) {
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
				if errors.Is(err, context.Canceled) {
					err = errors.New("已取消")
				} else if errors.Is(err, context.DeadlineExceeded) {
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
				select {
				case <-time.After(timeout):
					err = fmt.Errorf("sleep 超时（%dms）", tms)
				case <-baseCtx.Done():
					err = errors.New("已取消")
				}
				break
			}
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
				output = fmt.Sprintf(`{"mode":"sleep","ms":%d}`, spec.Ms)
			case <-ctx.Done():
				timer.Stop()
				if baseCtx.Err() == context.Canceled {
					err = errors.New("已取消")
				} else {
					err = fmt.Errorf("sleep 超时（%dms）", tms)
				}
			}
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

// runNative：执行自定义 native worker（C++/CUDA/GPU 等行业算子）。
//   - spec.mode == "daemon" → 常驻热池（runDaemonJob，worker 只启动一次、多 job 复用）
//   - 否则 → 一次性 worker（runOneshotJob：每个 job 启动一次，stdout 一行 JSON）
func runNative(jobID, kind string, raw json.RawMessage, ctx context.Context, emit func(string, json.RawMessage)) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", fmt.Errorf("不支持的 job kind: %q（固定内置：primes / hash / sleep）", kind)
	}
	var ns nativeSpec
	if e := json.Unmarshal(raw, &ns); e != nil {
		return "", fmt.Errorf("%s spec 非法: %v", kind, e)
	}
	if ns.Mode == "daemon" {
		if len(ns.Spawn) == 0 {
			return "", errors.New("native worker 缺少 spawn")
		}
		return runDaemonJob(jobID, kind, &ns, ctx, emit)
	}
	if len(ns.Argv) == 0 {
		return "", fmt.Errorf("不支持的 job kind: %q（固定内置：primes / hash / sleep）", kind)
	}
	return runOneshotJob(kind, &ns, ctx)
}

// runOneshotJob：一次性 native worker。
//   - argv 来自 Python job_to_wire / 受信低层调用；exec 直接启动，不经 shell
//   - 硬超时（Step.timeout 或 job_timeout_ms）到点杀整棵进程树（含孙进程）
//   - stdout 上限 max_output（默认 1MiB，夹到 [1KiB, 64MiB]）、stderr 上限 64KiB；超限杀进程并失败
//   - 退出码 0 要求 stdout 是合法 JSON（一行结果）；非 0 把 stderr 尾部带进错误
func runOneshotJob(kind string, ns *nativeSpec, parent context.Context) (string, error) {
	if parent != nil && parent.Err() == context.Canceled {
		return "", errors.New("已取消")
	}
	for _, a := range ns.Argv {
		if strings.IndexByte(a, 0) >= 0 {
			return "", errors.New("native argv 含 NUL")
		}
	}
	maxOut := clampNativeMaxOutput(ns.MaxOutput)
	const maxErr = 64 << 10
	tms := timeoutMillis(ns.TimeoutMs)
	cmd := exec.Command(ns.Argv[0], ns.Argv[1:]...)
	cmd.Env = mergedEnv(ns.Env)
	setProcAttrs(cmd)
	outBuf := &cappedBuffer{limit: int(maxOut)}
	errBuf := &cappedBuffer{limit: maxErr}
	cmd.Stdout = outBuf
	cmd.Stderr = errBuf
	cmd.WaitDelay = 2 * time.Second
	outBuf.onOverflow = func() { killProcessTree(cmd) }
	errBuf.onOverflow = func() { killProcessTree(cmd) }
	if e := cmd.Start(); e != nil {
		return "", fmt.Errorf("无法启动 native worker: %v", e)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	timer := time.NewTimer(time.Duration(tms) * time.Millisecond)
	defer timer.Stop()
	var runErr error
	timedOut := false
	canceled := false
	select {
	case runErr = <-done:
	case <-timer.C:
		timedOut = true
		killProcessTree(cmd)
		runErr = <-done
	case <-parent.Done():
		canceled = true
		killProcessTree(cmd)
		runErr = <-done
	}
	if outBuf.Overflow() || errBuf.Overflow() {
		return "", fmt.Errorf("native 输出超过限制（stdout %d / stderr %d 字节）", maxOut, maxErr)
	}
	if canceled {
		return "", errors.New("已取消")
	}
	if timedOut {
		return "", fmt.Errorf("native 超时（%dms）", tms)
	}
	if runErr != nil {
		var ee *exec.ExitError
		if errors.As(runErr, &ee) {
			tail := strings.TrimSpace(errBuf.String())
			if len(tail) > 500 {
				tail = tail[len(tail)-500:]
			}
			if tail != "" {
				return "", fmt.Errorf("native 退出码 %d：%s", ee.ExitCode(), tail)
			}
			return "", fmt.Errorf("native 退出码 %d", ee.ExitCode())
		}
		return "", fmt.Errorf("无法启动 native worker: %v", runErr)
	}
	out := strings.TrimSpace(outBuf.String())
	if out == "" || !json.Valid([]byte(out)) {
		return "", errors.New("native 输出不是合法 JSON")
	}
	return out, nil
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
