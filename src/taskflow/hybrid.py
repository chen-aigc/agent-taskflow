# -*- coding: utf-8 -*-
"""混血执行：Python 编排 + Go 并发执行池 + C++ CPU worker。

分工：
    · Python（taskflow Runner）：DAG/依赖、输入指纹 key、journal/state、缓存、审批、重试/降级
    · Go（go_scheduler）：常驻进程 + worker 池；并发提交/拉起 C++ 子进程，也做 Go 原生计算
    · C++（cpu_worker）：CPU 重活（素数筛 / FNV-1a 哈希），stdout 只输出一行确定性 JSON

为什么是 JSON Lines 协议：
    一行一条请求/响应，stdin/stdout 直接读写，不需要 HTTP/端口/额外依赖；stdout 只写协议，
    stderr 留给日志（Go 侧只在 stderr 打一行启动信息，Python 只保留尾部用于报错）。
    这不是通用 RPC：只有一个客户端、单机、进程随任务生命周期存在/关闭。

安全边界：
    · job 规格只接受白名单 kind 与整数参数，Python 侧校验范围并构造参数（不接受任意 argv/命令）
    · Go 直接 exec 绝对路径的可执行文件，不经过 shell；带超时（超时会杀掉 C++ 子进程）
    · cpp_bin 由调用方显式配置；协议不用于运行任意用户输入的命令
"""
import json
import os
import queue
import subprocess
import threading
import time
from collections import deque
from pathlib import Path

# 与 hybrid/cpp/cpu_worker.cpp、hybrid/go_scheduler/main.go 中的校验保持一致
PRIMES_MAX = 200_000_000
HASH_SIZE_MAX = 50_000_000
HASH_ROUNDS_MAX = 100_000
SLEEP_MS_MAX = 3_600_000


def _int_field(job, name, lo, hi):
    if name not in job:
        raise ValueError("job 缺少字段 %r" % name)
    value = job[name]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("job.%s 必须是整数：%r" % (name, value))
    if value < lo or value > hi:
        raise ValueError("job.%s 超出范围 [%d, %d]：%r" % (name, lo, hi, value))
    return value


def normalize_job(job):
    """校验并返回规范化的 job 规格（只保留白名单字段，全部为 int）。

    支持的规格：
        {"kind": "cpp", "mode": "primes", "n": int}              C++ 素数筛
        {"kind": "cpp", "mode": "hash", "size": int, "rounds": int}  C++ FNV-1a 64
        {"kind": "go",  "op": "hash", "size": int, "rounds": int}   Go 原生 FNV-1a 64
        {"kind": "sleep", "ms": int}                             Go 侧 sleep（演示/并发测试）
    """
    if not isinstance(job, dict):
        raise ValueError("Step.job 必须是 dict：%r" % (job,))
    kind = job.get("kind")
    if kind == "cpp":
        mode = job.get("mode")
        if mode == "primes":
            n = _int_field(job, "n", 2, PRIMES_MAX)
            return {"kind": "cpp", "mode": "primes", "n": n}
        if mode == "hash":
            size = _int_field(job, "size", 1, HASH_SIZE_MAX)
            rounds = _int_field(job, "rounds", 1, HASH_ROUNDS_MAX)
            return {"kind": "cpp", "mode": "hash", "size": size, "rounds": rounds}
        raise ValueError("不支持的 cpp 模式：%r（支持 primes / hash）" % (mode,))
    if kind == "go":
        op = job.get("op")
        if op == "hash":
            size = _int_field(job, "size", 1, HASH_SIZE_MAX)
            rounds = _int_field(job, "rounds", 1, HASH_ROUNDS_MAX)
            return {"kind": "go", "op": "hash", "size": size, "rounds": rounds}
        raise ValueError("不支持的 go 计算：%r（支持 hash）" % (op,))
    if kind == "sleep":
        return {"kind": "sleep", "ms": _int_field(job, "ms", 0, SLEEP_MS_MAX)}
    raise ValueError("不支持的 job kind：%r（支持 cpp / go / sleep）" % (kind,))


def job_to_wire(job, cpp_bin=None, timeout_ms=600_000):
    """把规范化 job 变成 Go 的 (kind, spec)；参数由已校验的整数字段拼出，不接受任意 argv。"""
    # 在分发时重新校验：Step.job 是普通 dict（可被进程内代码改写），不能信任“构造时已校验”。
    # 重新规范化会丢弃白名单之外的字段，并拒绝非法类型/范围，异常由 Runner 走失败/重试路径。
    job = normalize_job(job)
    kind = job["kind"]
    if kind == "cpp":
        if not cpp_bin:
            raise ValueError("cpp job 需要 GoScheduler(cpp_bin=...)")
        if job["mode"] == "primes":
            args = ["primes", str(job["n"])]
        else:
            args = ["hash", str(job["size"]), str(job["rounds"])]
        return "cpp", {"bin": str(cpp_bin), "args": args, "timeout_ms": int(timeout_ms)}
    if kind == "go":
        return "go", {"op": job["op"], "size": job["size"], "rounds": job["rounds"],
                      "timeout_ms": int(timeout_ms)}
    if kind == "sleep":
        return "sleep", {"ms": job["ms"], "timeout_ms": int(timeout_ms)}
    raise ValueError("不支持的 job kind：%r" % (kind,))


class GoScheduler:
    """Go 并发执行池客户端（常驻进程，JSON Lines over stdin/stdout）。

    用法：
        with GoScheduler("hybrid/bin/go_scheduler.exe",
                         cpp_bin="hybrid/bin/cpu_worker.exe", workers=8) as sched:
            Runner(steps, workdir, scheduler=sched, max_workers=8).run()

    生命周期由调用方管理（Runner 不会关闭它）；一个 scheduler 可以被多个 Runner 复用，
    但同一时刻只应有一个 Runner 在使用（结果按 step name 匹配，不支持共享并发）。
    """

    def __init__(self, go_bin, cpp_bin=None, workers=None, cwd=None, env=None,
                 startup_timeout=10.0, job_timeout_ms=600_000):
        go_bin = str(go_bin)
        if not Path(go_bin).is_file():
            raise FileNotFoundError("Go 调度器不存在：%s（先运行 hybrid/build.ps1 或 hybrid/build.sh）" % go_bin)
        self.go_bin = go_bin
        if cpp_bin is not None:
            # Go 侧要求绝对路径；这里统一解析，避免“初始化接受相对路径、执行时被 Go 拒绝”
            cpp_bin = str(Path(cpp_bin).resolve())
            if not Path(cpp_bin).is_file():
                raise FileNotFoundError("C++ worker 不存在：%s（先运行 hybrid/build.ps1 或 hybrid/build.sh）" % cpp_bin)
        self.cpp_bin = cpp_bin
        self.workers = int(workers) if workers is not None else (os.cpu_count() or 1)
        if self.workers < 1:
            raise ValueError("workers 必须 ≥ 1")
        self.cwd = cwd
        self.env = env
        self.startup_timeout = float(startup_timeout)
        self.job_timeout_ms = int(job_timeout_ms)
        if self.job_timeout_ms <= 0:
            raise ValueError("job_timeout_ms 必须为正整数")
        self._proc = None
        self._send_lock = threading.Lock()
        self._events = queue.Queue()
        self._stderr_tail = deque(maxlen=200)
        self._stderr_lock = threading.Lock()
        self._threads = []
        self._closed = False
        self.submitted = 0          # 已提交 job 数（测试/演示用：幂等复跑应为 0）
        self._start()

    # ---------------- 生命周期 ----------------
    def _start(self):
        run_env = None
        if self.env is not None:
            run_env = dict(os.environ)
            run_env.update({str(k): str(v) for k, v in self.env.items()})
        cmd = [self.go_bin, "-workers", str(self.workers)]
        try:
            self._proc = subprocess.Popen(
                cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, encoding="utf-8", errors="replace", bufsize=1,
                cwd=self.cwd, env=run_env)
        except OSError as exc:
            raise RuntimeError("无法启动 Go 调度器：%s" % exc) from exc
        t_out = threading.Thread(target=self._read_stdout, name="taskflow-go-stdout", daemon=True)
        t_err = threading.Thread(target=self._read_stderr, name="taskflow-go-stderr", daemon=True)
        self._threads = [t_out, t_err]
        t_out.start()
        t_err.start()
        # 启动握手：Go 读 stdin 并回 pong 才说明协议可用；失败时把 stderr 尾部带出来
        try:
            with self._send_lock:
                self._write({"op": "ping"})
        except Exception:
            tail = self.stderr_tail()
            self.close()
            raise RuntimeError("Go 调度器握手失败：%s" % (tail or "无法写入 stdin"))
        deadline = time.time() + self.startup_timeout
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                tail = self.stderr_tail()
                self.close()
                raise RuntimeError("Go 调度器启动超时（%.1fs）：%s" % (self.startup_timeout, tail or "无输出"))
            try:
                msg = self._events.get(timeout=remaining)
            except queue.Empty:
                continue
            if msg.get("op") == "pong":
                return
            if msg.get("op") in ("eof", "protocol_error"):
                tail = self.stderr_tail()
                self.close()
                raise RuntimeError("Go 调度器启动失败：%s" % (tail or msg))

    def _read_stdout(self):
        proc = self._proc
        try:
            for line in proc.stdout:
                line = line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except Exception:  # noqa: BLE001
                    msg = {"op": "protocol_error", "line": line[:500]}
                if not isinstance(msg, dict):
                    msg = {"op": "protocol_error", "line": line[:500]}
                self._events.put(msg)
        except Exception:  # noqa: BLE001  进程被杀/管道关闭
            pass
        finally:
            self._events.put({"op": "eof", "returncode": proc.poll()})

    def _read_stderr(self):
        proc = self._proc
        try:
            for line in proc.stderr:
                line = line.rstrip("\r\n")
                if line:
                    with self._stderr_lock:
                        self._stderr_tail.append(line)
        except Exception:  # noqa: BLE001
            pass

    def stderr_tail(self, limit=10):
        with self._stderr_lock:
            lines = list(self._stderr_tail)[-limit:]
        return "\n".join(lines)

    def _write(self, obj):
        proc = self._proc
        if proc is None or proc.poll() is not None or proc.stdin is None:
            raise RuntimeError("Go 调度器未运行：%s" % (self.stderr_tail() or "进程已退出"))
        line = json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"
        try:
            proc.stdin.write(line)
            proc.stdin.flush()
        except (BrokenPipeError, OSError, ValueError) as exc:
            raise RuntimeError("写 Go 调度器失败（进程可能已退出）：%s；%s"
                               % (exc, self.stderr_tail())) from exc

    # ---------------- 协议 ----------------
    def submit(self, job_id, kind, spec):
        """低层提交：{"op":"submit",...}。结果通过 get_event() 读取（op=result）。"""
        if not isinstance(job_id, str) or not job_id:
            raise ValueError("job_id 必须是非空字符串")
        with self._send_lock:
            self._write({"op": "submit", "id": job_id, "kind": kind, "spec": spec})
            self.submitted += 1

    def submit_job(self, job_id, job, timeout_ms=None):
        """提交一个已规范化的 job（由 Runner 调用）；timeout_ms 可覆盖调度器默认单作业超时。"""
        if timeout_ms is None:
            timeout_ms = self.job_timeout_ms
        if isinstance(timeout_ms, bool) or not isinstance(timeout_ms, int) or timeout_ms <= 0:
            raise ValueError("timeout_ms 必须是正整数")
        kind, spec = job_to_wire(job, cpp_bin=self.cpp_bin, timeout_ms=timeout_ms)
        self.submit(job_id, kind, spec)

    def get_event(self, timeout=None):
        """读一条 Go 消息；timeout 内没有则返回 None（超时由调用方重试）。"""
        try:
            return self._events.get(timeout=timeout)
        except queue.Empty:
            return None

    def ping(self, timeout=5.0):
        """同步 ping（测试用）；期间若收到 result 消息会放回队列尾部（可能乱序）。"""
        with self._send_lock:
            self._write({"op": "ping"})
        deadline = time.time() + float(timeout)
        deferred = []
        try:
            while True:
                remaining = deadline - time.time()
                if remaining <= 0:
                    raise TimeoutError("ping 超时")
                msg = self.get_event(timeout=remaining)
                if msg is None:
                    raise TimeoutError("ping 超时")
                if msg.get("op") == "pong":
                    return msg
                deferred.append(msg)
        finally:
            for msg in deferred:
                self._events.put(msg)

    def close(self, timeout=5.0):
        """发 shutdown、关 stdin、等 Go 退出；超时强杀（幂等）。"""
        if self._closed:
            return
        self._closed = True
        proc = self._proc
        if proc is None:
            return
        try:
            if proc.poll() is None:
                with self._send_lock:
                    try:
                        self._write({"op": "shutdown"})
                    except Exception:  # noqa: BLE001
                        pass
        finally:
            try:
                if proc.stdin is not None:
                    proc.stdin.close()
            except Exception:  # noqa: BLE001
                pass
        try:
            proc.wait(timeout=timeout)
        except Exception:  # noqa: BLE001
            try:
                proc.kill()
            except Exception:  # noqa: BLE001
                pass
            try:
                proc.wait(timeout=2.0)
            except Exception:  # noqa: BLE001
                pass
        for t in self._threads:
            t.join(timeout=1.0)
        for stream in (proc.stdout, proc.stderr):
            try:
                if stream is not None:
                    stream.close()
            except Exception:  # noqa: BLE001
                pass

    @property
    def alive(self):
        return self._proc is not None and self._proc.poll() is None and not self._closed

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False
