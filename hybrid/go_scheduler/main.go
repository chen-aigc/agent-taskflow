// taskflow 混血执行池：Python 编排 → Go 并发 worker → C++ CPU worker / Go 原生计算。
//
// 协议：JSON Lines（一行一条）。stdin 收请求，stdout 只写协议结果，日志只写 stderr。
//
//	Python → Go:
//	  {"op":"ping"}
//	  {"op":"submit","id":"<step>","kind":"cpp|go|sleep","spec":{...}}
//	  {"op":"shutdown"}
//	Go → Python:
//	  {"op":"pong","workers":N}
//	  {"op":"result","id":"...","ok":true,"kind":"cpp","output":"...","error":"","exit_code":0,"elapsed_ms":12}
//
// 安全：cpp 作业只接受绝对路径的可执行文件，直接 exec 不经过 shell；参数由 Python
// 从白名单字段（模式 + 整数）构造，Go 侧不做字符串拼接。
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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

type cppSpec struct {
	Bin       string   `json:"bin"`
	Args      []string `json:"args"`
	TimeoutMs int64    `json:"timeout_ms"`
}

type goSpec struct {
	Op        string `json:"op"`
	Size      int64  `json:"size"`
	Rounds    int64  `json:"rounds"`
	TimeoutMs int64  `json:"timeout_ms"`
}

type sleepSpec struct {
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

// C++ worker 的 stdout/stderr 上限：防止异常/恶意 worker 用大量输出耗尽内存
// （Go 会把输出整段收进内存，再作为 result JSON 发给 Python）。
const (
	maxCppStdout = 1 << 20  // 1 MiB
	maxCppStderr = 64 << 10 // 64 KiB
)

type limitedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.buf.Len() < b.limit {
		remain := b.limit - b.buf.Len()
		if len(p) > remain {
			b.buf.Write(p[:remain])
			b.truncated = true
		} else {
			b.buf.Write(p)
		}
	} else {
		b.truncated = true
	}
	return len(p), nil // 继续读走剩余输出，避免子进程因管道写满而阻塞
}

func (b *limitedBuffer) String() string { return b.buf.String() }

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
	switch j.Kind {
	case "cpp":
		var spec cppSpec
		if e := json.Unmarshal(j.Spec, &spec); e != nil {
			err = fmt.Errorf("cpp spec 非法: %v", e)
			break
		}
		output, res.ExitCode, err = runCpp(spec)
	case "go":
		var spec goSpec
		if e := json.Unmarshal(j.Spec, &spec); e != nil {
			err = fmt.Errorf("go spec 非法: %v", e)
			break
		}
		if spec.Op != "hash" {
			err = fmt.Errorf("不支持的 go 计算: %q", spec.Op)
			break
		}
		if spec.Size < 1 || spec.Size > 50000000 || spec.Rounds < 1 || spec.Rounds > 100000 {
			err = fmt.Errorf("go hash 参数越界: size=%d rounds=%d", spec.Size, spec.Rounds)
			break
		}
		tms := timeoutMillis(spec.TimeoutMs)
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(tms)*time.Millisecond)
		out, herr := goHashCtx(ctx, spec.Size, spec.Rounds)
		cancel()
		if herr != nil {
			if errors.Is(herr, context.DeadlineExceeded) {
				err = fmt.Errorf("go 计算超时（%dms）", tms)
			} else {
				err = herr
			}
			break
		}
		output = out
	case "sleep":
		var spec sleepSpec
		if e := json.Unmarshal(j.Spec, &spec); e != nil {
			err = fmt.Errorf("sleep spec 非法: %v", e)
			break
		}
		if spec.Ms < 0 || spec.Ms > 3600000 {
			err = fmt.Errorf("sleep ms 越界: %d", spec.Ms)
			break
		}
		tms := timeoutMillis(spec.TimeoutMs)
		wait := time.Duration(spec.Ms) * time.Millisecond
		timeout := time.Duration(tms) * time.Millisecond
		if wait > timeout {
			time.Sleep(timeout)
			err = fmt.Errorf("sleep 超时（%dms）", tms)
			break
		}
		time.Sleep(wait)
		output = fmt.Sprintf(`{"op":"sleep","ms":%d}`, spec.Ms)
	default:
		err = fmt.Errorf("不支持的 job kind: %q", j.Kind)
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

func runCpp(spec cppSpec) (string, int, error) {
	if spec.Bin == "" || !filepath.IsAbs(spec.Bin) {
		return "", -1, errors.New("cpp bin 必须是绝对路径")
	}
	st, err := os.Stat(spec.Bin)
	if err != nil || st.IsDir() {
		return "", -1, fmt.Errorf("cpp bin 不存在或不是文件: %s", spec.Bin)
	}
	timeout := time.Duration(spec.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// 直接 exec，不经过 shell：避免命令注入。
	cmd := exec.CommandContext(ctx, spec.Bin, spec.Args...)
	stdout := &limitedBuffer{limit: maxCppStdout}
	stderr := &limitedBuffer{limit: maxCppStderr}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	runErr := cmd.Run()
	if runErr != nil {
		code := -1
		var ee *exec.ExitError
		if errors.As(runErr, &ee) {
			code = ee.ExitCode()
		}
		if ctx.Err() == context.DeadlineExceeded {
			return "", code, fmt.Errorf("cpp 超时（%dms）", spec.TimeoutMs)
		}
		if stdout.truncated || stderr.truncated {
			reason := "cpp 输出超过限制"
			if stdout.truncated {
				reason += "（stdout 1MiB）"
			}
			if stderr.truncated {
				reason += "（stderr 64KiB）"
			}
			return "", code, fmt.Errorf("%s", reason)
		}
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return "", code, fmt.Errorf("exit code %d: %s", code, msg)
		}
		return "", code, fmt.Errorf("cpp 执行失败: %v", runErr)
	}
	if stdout.truncated {
		return "", 0, errors.New("cpp stdout 输出超过限制（1MiB）")
	}
	if stderr.truncated {
		return "", 0, errors.New("cpp stderr 输出超过限制（64KiB）")
	}
	return strings.TrimSpace(stdout.String()), 0, nil
}

// goHash：与 cpu_worker hash 完全相同的确定性 FNV-1a 64 计算（字节模式 (i*31+7)&0xff）。
func goHash(size, rounds int64) string {
	out, _ := goHashCtx(context.Background(), size, rounds)
	return out
}

func goHashCtx(ctx context.Context, size, rounds int64) (string, error) {
	const offset uint64 = 14695981039346656037
	const prime uint64 = 1099511628211
	h := offset
	for r := int64(0); r < rounds; r++ {
		for i := int64(0); i < size; i++ {
			if i&0xFFFF == 0 {
				select {
				case <-ctx.Done():
					return "", ctx.Err()
				default:
				}
			}
			h ^= uint64((i*31 + 7) & 0xff)
			h *= prime
		}
	}
	return fmt.Sprintf(`{"op":"hash","size":%d,"rounds":%d,"hash":"%016x","bytes":%d}`,
		size, rounds, h, size*rounds), nil
}
