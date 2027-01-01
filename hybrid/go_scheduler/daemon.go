package main

// 常驻 native worker 热池（Go 引擎）。
//
// 协议（JSON Lines）：
//
//	启动后 worker 打印 {"op":"ready"}
//	每个 job：Go 写 {"op":"run","id":"<job id>","spec":{...规范字段...}}
//	worker 回 {"op":"result","id":"<job id>","ok":true,"data":<任意 JSON>} 或 {"ok":false,"error":"..."}
//	关停：Go 写 {"op":"shutdown"} 并关 stdin；1s 未退则杀进程树
//
// worker 只启动一次、顺序复用多个 job（模型/显存初始化只做一次）。同一 worker 同一时刻只服务
// 一个 job（并发靠多个 worker / 多个 Go worker goroutine）；空闲 worker 留在池里；超时/输出超限/
// 崩溃 → 杀整棵进程树并丢弃。按 (spawn, env, max_output) 分池，环境变量（如 CUDA_VISIBLE_DEVICES）
// 在启动时注入。

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const daemonStderrTail = 64 << 10

type tailBuffer struct {
	mu    sync.Mutex
	buf   []byte
	limit int
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(p) >= b.limit {
		b.buf = append(b.buf[:0], p[len(p)-b.limit:]...)
		return len(p), nil
	}
	b.buf = append(b.buf, p...)
	if len(b.buf) > b.limit {
		b.buf = append(b.buf[:0], b.buf[len(b.buf)-b.limit:]...)
	}
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

type lineMsg struct {
	line string
	err  error
}

type daemonWorker struct {
	key       string
	protocol  int
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	stderr    *tailBuffer
	lines     chan lineMsg
	done      chan error
	idleTimer *time.Timer
}

func clampNativeMaxOutput(v int64) int64 {
	if v <= 0 {
		return 1 << 20
	}
	if v < 1024 {
		return 1024
	}
	if v > 64<<20 {
		return 64 << 20
	}
	return v
}

// mergedEnv 把附加环境变量合进当前进程环境（覆盖同名）；extra 为空返回 nil（继承）。
func mergedEnv(extra map[string]string) []string {
	if len(extra) == 0 {
		return nil
	}
	m := map[string]string{}
	for _, kv := range os.Environ() {
		if i := strings.IndexByte(kv, '='); i > 0 {
			m[kv[:i]] = kv[i+1:]
		}
	}
	for k, v := range extra {
		if strings.IndexByte(k, 0) >= 0 || strings.IndexByte(v, 0) >= 0 {
			continue
		}
		m[k] = v
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+m[k])
	}
	return out
}

func truncateTail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

var (
	daemonMu            sync.Mutex
	daemonIdle          = map[string][]*daemonWorker{}
	daemonMaxIdle       = 8
	daemonIdleTimeoutMs int64
)

func daemonWorkerKey(spawn []string, env map[string]string, maxOut int64) string {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(strings.Join(spawn, "\x00"))
	b.WriteString("\x01")
	b.WriteString(strconv.FormatInt(maxOut, 10))
	for _, k := range keys {
		b.WriteString("\x01")
		b.WriteString(k)
		b.WriteString("=")
		b.WriteString(env[k])
	}
	return b.String()
}

func spawnDaemon(spawn []string, env map[string]string, maxOut int64, startupMs int64) (*daemonWorker, error) {
	for _, a := range spawn {
		if strings.IndexByte(a, 0) >= 0 {
			return nil, errors.New("native argv 含 NUL")
		}
	}
	cmd := exec.Command(spawn[0], spawn[1:]...)
	cmd.Env = mergedEnv(env)
	setProcAttrs(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("无法启动 native worker: %v", err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("无法启动 native worker: %v", err)
	}
	stderr := &tailBuffer{limit: daemonStderrTail}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("无法启动 native worker: %v", err)
	}
	w := &daemonWorker{cmd: cmd, stdin: stdin, stderr: stderr,
		lines: make(chan lineMsg, 1), done: make(chan error, 1)}
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), int(maxOut))
	go func() {
		for scanner.Scan() {
			w.lines <- lineMsg{line: scanner.Text()}
		}
		err := scanner.Err()
		if err == nil {
			err = io.EOF
		}
		w.lines <- lineMsg{err: err}
	}()
	go func() { w.done <- cmd.Wait() }()
	startTimer := time.NewTimer(time.Duration(startupMs) * time.Millisecond)
	defer startTimer.Stop()
	var msg lineMsg
	select {
	case msg = <-w.lines:
	case <-startTimer.C:
		discardDaemon(w)
		return nil, fmt.Errorf("native worker 启动超时（ready 未在 %dms 内返回）", startupMs)
	}
	if msg.err != nil {
		text := strings.TrimSpace(stderr.String())
		discardDaemon(w)
		if text != "" {
			return nil, fmt.Errorf("native worker 启动失败：%s", truncateTail(text, 300))
		}
		return nil, fmt.Errorf("native worker 启动失败：%v", msg.err)
	}
	var ready map[string]any
	if e := json.Unmarshal([]byte(msg.line), &ready); e != nil {
		discardDaemon(w)
		return nil, errors.New("native worker ready 行不是合法 JSON")
	}
	if op, _ := ready["op"].(string); op != "ready" {
		discardDaemon(w)
		return nil, errors.New("native worker ready 行格式错误（期望 {\"op\":\"ready\"}）")
	}
	w.protocol = 1
	if raw, ok := ready["protocol"]; ok {
		f, ok := raw.(float64)
		if !ok || (f != 1 && f != 2) {
			discardDaemon(w)
			return nil, fmt.Errorf("native worker 协议版本不支持：%v（支持 1/2）", raw)
		}
		w.protocol = int(f)
	}
	return w, nil
}

// discardDaemon：杀掉 worker 进程树并等它退出（不消费空闲池复用）。
func discardDaemon(w *daemonWorker) {
	if w == nil {
		return
	}
	killProcessTree(w.cmd)
	select {
	case <-w.done:
	case <-time.After(2 * time.Second):
	}
	_ = w.stdin.Close()
}

// shutdownDaemon：先发 shutdown 等 1s，没退再杀进程树。
func shutdownDaemon(w *daemonWorker) {
	if w == nil {
		return
	}
	_, _ = io.WriteString(w.stdin, "{\"op\":\"shutdown\"}\n")
	_ = w.stdin.Close()
	timer := time.NewTimer(1 * time.Second)
	defer timer.Stop()
	select {
	case <-w.done:
		return
	case <-timer.C:
	}
	killProcessTree(w.cmd)
	select {
	case <-w.done:
	case <-time.After(2 * time.Second):
	}
}

func acquireDaemon(key string, spawn []string, env map[string]string, maxOut, startupMs int64) (*daemonWorker, error) {
	for {
		daemonMu.Lock()
		lst := daemonIdle[key]
		var w *daemonWorker
		if n := len(lst); n > 0 {
			w = lst[n-1]
			daemonIdle[key] = lst[:n-1]
			if w.idleTimer != nil {
				w.idleTimer.Stop()
				w.idleTimer = nil
			}
		}
		daemonMu.Unlock()
		if w == nil {
			w2, err := spawnDaemon(spawn, env, maxOut, startupMs)
			if err != nil {
				return nil, err
			}
			w2.key = key
			return w2, nil
		}
		select {
		case <-w.done:
			// 空闲期间退出了：丢弃，继续找下一个/新起
			continue
		default:
			w.key = key
			return w, nil
		}
	}
}

func releaseDaemon(key string, w *daemonWorker) {
	daemonMu.Lock()
	lst := daemonIdle[key]
	if len(lst) >= daemonMaxIdle {
		daemonMu.Unlock()
		shutdownDaemon(w)
		return
	}
	daemonIdle[key] = append(lst, w)
	if daemonIdleTimeoutMs > 0 {
		ms := daemonIdleTimeoutMs
		w.idleTimer = time.AfterFunc(time.Duration(ms)*time.Millisecond, func() {
			reapIdleDaemon(key, w)
		})
	}
	daemonMu.Unlock()
}

// reapIdleDaemon：空闲超过阈值时，仅当 worker 仍在空闲表中才移出并 graceful shutdown。
func reapIdleDaemon(key string, w *daemonWorker) {
	daemonMu.Lock()
	lst := daemonIdle[key]
	found := false
	for i, x := range lst {
		if x == w {
			daemonIdle[key] = append(lst[:i], lst[i+1:]...)
			found = true
			break
		}
	}
	if found {
		w.idleTimer = nil
	}
	daemonMu.Unlock()
	if !found {
		return
	}
	shutdownDaemon(w)
}

// closeAllDaemons：调度器退出时关停全部空闲常驻 worker。
func closeAllDaemons() {
	daemonMu.Lock()
	var all []*daemonWorker
	for k, lst := range daemonIdle {
		for _, w := range lst {
			if w.idleTimer != nil {
				w.idleTimer.Stop()
				w.idleTimer = nil
			}
		}
		all = append(all, lst...)
		delete(daemonIdle, k)
	}
	daemonMu.Unlock()
	var wg sync.WaitGroup
	for _, w := range all {
		wg.Add(1)
		go func(w *daemonWorker) {
			defer wg.Done()
			shutdownDaemon(w)
		}(w)
	}
	wg.Wait()
}

// runDaemonJob 执行一个常驻 worker job（由 runNative 在 spec.mode == "daemon" 时调用）。
func runDaemonJob(jobID, kind string, ns *nativeSpec, ctx context.Context, emit func(string, json.RawMessage)) (string, error) {
	if ctx != nil && ctx.Err() == context.Canceled {
		return "", errors.New("已取消")
	}
	for _, a := range ns.Spawn {
		if strings.IndexByte(a, 0) >= 0 {
			return "", errors.New("native argv 含 NUL")
		}
	}
	maxOut := clampNativeMaxOutput(ns.MaxOutput)
	const maxErr = 64 << 10
	tms := timeoutMillis(ns.TimeoutMs)
	startupMs := ns.StartupTimeoutMs
	if startupMs <= 0 {
		startupMs = 30_000
	}
	if startupMs < 100 {
		startupMs = 100
	}
	if startupMs > 3_600_000 {
		startupMs = 3_600_000
	}
	if len(ns.Request) == 0 || !json.Valid(ns.Request) {
		return "", fmt.Errorf("%s 请求 spec 非法", kind)
	}
	key := daemonWorkerKey(ns.Spawn, ns.Env, maxOut)
	w, err := acquireDaemon(key, ns.Spawn, ns.Env, maxOut, startupMs)
	if err != nil {
		return "", err
	}
	if ctx != nil && ctx.Err() == context.Canceled {
		releaseDaemon(key, w)
		return "", errors.New("已取消")
	}
	req := struct {
		Op       string          `json:"op"`
		ID       string          `json:"id"`
		Spec     json.RawMessage `json:"spec"`
		Protocol int             `json:"protocol,omitempty"`
	}{Op: "run", ID: jobID, Spec: ns.Request}
	if w.protocol >= 2 {
		req.Protocol = w.protocol
	}
	line, e := json.Marshal(req)
	if e != nil {
		discardDaemon(w)
		return "", fmt.Errorf("native worker 请求编码失败: %v", e)
	}
	if _, e := w.stdin.Write(append(line, '\n')); e != nil {
		tail := strings.TrimSpace(w.stderr.String())
		discardDaemon(w)
		if tail != "" {
			return "", fmt.Errorf("native worker 退出：%s", truncateTail(tail, 300))
		}
		return "", fmt.Errorf("native worker 退出：%v", e)
	}
	timer := time.NewTimer(time.Duration(tms) * time.Millisecond)
	defer timer.Stop()
	var msg lineMsg
	for {
		select {
		case msg = <-w.lines:
		case <-timer.C:
			discardDaemon(w)
			return "", fmt.Errorf("native 超时（%dms）", tms)
		case <-ctx.Done():
			if ctx.Err() == context.Canceled {
				discardDaemon(w)
				return "", errors.New("已取消")
			}
			discardDaemon(w)
			return "", fmt.Errorf("native 超时（%dms）", tms)
		}
		if msg.err != nil {
			break
		}
		// 可选中间消息（v2）：progress / heartbeat / partial；heartbeat 续期当前 job 超时窗口
		var ev struct {
			Op   string          `json:"op"`
			ID   string          `json:"id"`
			Data json.RawMessage `json:"data"`
		}
		if e := json.Unmarshal([]byte(msg.line), &ev); e != nil ||
			(ev.Op != "progress" && ev.Op != "heartbeat" && ev.Op != "partial") {
			break
		}
		if ev.ID != jobID {
			discardDaemon(w)
			return "", fmt.Errorf("native worker %s 消息 id 不匹配", ev.Op)
		}
		if ev.Op == "heartbeat" {
			if len(ev.Data) > 0 && !json.Valid(ev.Data) {
				discardDaemon(w)
				return "", errors.New("native worker heartbeat 消息非法")
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(time.Duration(tms) * time.Millisecond)
		} else if len(ev.Data) == 0 || !json.Valid(ev.Data) {
			discardDaemon(w)
			return "", fmt.Errorf("native worker %s 消息非法", ev.Op)
		}
		if emit != nil {
			emit(ev.Op, ev.Data)
		}
	}
	if msg.err != nil {
		tail := strings.TrimSpace(w.stderr.String())
		discardDaemon(w)
		if errors.Is(msg.err, bufio.ErrTooLong) {
			return "", fmt.Errorf("native 输出超过限制（stdout %d / stderr %d 字节）", maxOut, maxErr)
		}
		if tail != "" {
			return "", fmt.Errorf("native worker 退出：%s", truncateTail(tail, 300))
		}
		return "", fmt.Errorf("native worker 退出：%v", msg.err)
	}
	var resp struct {
		Op    string          `json:"op"`
		ID    string          `json:"id"`
		OK    bool            `json:"ok"`
		Data  json.RawMessage `json:"data"`
		Error string          `json:"error"`
	}
	if e := json.Unmarshal([]byte(msg.line), &resp); e != nil {
		discardDaemon(w)
		return "", errors.New("native worker 响应不是合法 JSON")
	}
	if resp.Op != "result" || resp.ID != jobID {
		discardDaemon(w)
		return "", errors.New("native worker 响应格式或 id 不匹配")
	}
	if !resp.OK {
		releaseDaemon(key, w)
		errText := strings.TrimSpace(resp.Error)
		if errText == "" {
			errText = "native worker 返回失败"
		}
		if len(errText) > 2000 {
			errText = errText[:2000]
		}
		return "", errors.New(errText)
	}
	output := strings.TrimSpace(string(resp.Data))
	if output == "" {
		output = "null"
	}
	if !json.Valid([]byte(output)) {
		discardDaemon(w)
		return "", errors.New("native worker 响应 data 不是合法 JSON")
	}
	releaseDaemon(key, w)
	return output, nil
}
