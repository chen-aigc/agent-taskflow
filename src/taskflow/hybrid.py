# -*- coding: utf-8 -*-
"""Go 并发执行池客户端 + Python 保底调度器（内置 primes/hash/sleep + 自定义 native worker）。

分工：
    · Python（taskflow Runner）：DAG/依赖、输入指纹 key、journal/state、缓存、审批、重试/退避/降级
    · Go（go_scheduler）：常驻进程 + worker 池；固定内置计算 `primes` / `hash` / `sleep`，
      全部在 Go 内实现（没有 C++ 子进程、没有 exec、没有插件/外部 worker 配置）
    · 自定义 kind（jobs.register_job_kind）：行业把自己的 C++/CUDA/GPU worker 注册成 job kind，
      由 Go 池或 Python 保底按 argv 启动（硬超时、输出有上限、不走 shell）；job 规格本身仍是数据
    · Python 保底（py_scheduler.PyScheduler）：没有 Go 二进制/工具链时执行同样的内置/自定义
      计算（同校验/同输出/同超时语义，但内置算子受 GIL 限制、慢得多）；`open_scheduler()` 自动选择，
      `Runner` 未传 scheduler 时自动使用 PyScheduler

协议：JSON Lines（一行一条）。stdin 收请求、stdout 只写协议、stderr 只留日志；内部协议、
单客户端、单机；Go 进程由调用方（`with GoScheduler(...)` 或 `close()`）管理生命周期。

内置操作（白名单 + 整数范围校验，多余字段丢弃）：
    {"kind": "primes", "n": N}                  Go 埃氏筛：<= N 的素数个数与总和
    {"kind": "hash", "size": S, "rounds": R}    Go FNV-1a 64（字节模式 (i*31+7)&0xff）
    {"kind": "sleep", "ms": M}                  Go sleep（并发/调度测试）

自定义 kind 见 jobs.py：register_job_kind(name, normalize, argv) → 外部 worker（C++/CUDA/…）打印一行 JSON。
"""
import json
import os
import queue
import subprocess
import threading
import time
from collections import deque
from pathlib import Path

from .jobs import (
    BUILTIN_KINDS, HASH_ROUNDS_MAX, HASH_SIZE_MAX, JOB_KINDS, NATIVE_MAX_OUTPUT_CAP,
    NATIVE_MAX_OUTPUT_DEFAULT, NATIVE_STDERR_CAP, PRIMES_MAX, SLEEP_MS_MAX, JobKind,
    get_job_kind, job_to_wire, list_job_kinds, normalize_job, register_job_kind,
    unregister_job_kind,
)
from .py_scheduler import DEFAULT_JOB_TIMEOUT_MS, PyScheduler


class GoScheduler:
    """Go 并发执行池客户端（常驻进程，JSON Lines over stdin/stdout）。

    用法：
        with GoScheduler("hybrid/bin/go_scheduler.exe", workers=8) as sched:
            Runner(steps, workdir, scheduler=sched, max_workers=8).run()

    生命周期由调用方管理（Runner 不会关闭它）；一个 scheduler 同一时刻只应服务一个 Runner。
    """

    backend = "go"

    def __init__(self, go_bin, workers=None, cwd=None, env=None,
                 startup_timeout=10.0, job_timeout_ms=600_000, daemon_idle_ms=0):
        go_bin = str(go_bin)
        if not Path(go_bin).is_file():
            raise FileNotFoundError("Go 调度器不存在：%s（先运行 hybrid/build.ps1 或 hybrid/build.sh）" % go_bin)
        self.go_bin = go_bin
        self.workers = int(workers) if workers is not None else (os.cpu_count() or 1)
        if self.workers < 1:
            raise ValueError("workers 必须 ≥ 1")
        self.cwd = cwd
        self.env = env
        self.startup_timeout = float(startup_timeout)
        self.job_timeout_ms = int(job_timeout_ms)
        if self.job_timeout_ms <= 0:
            raise ValueError("job_timeout_ms 必须为正整数")
        if isinstance(daemon_idle_ms, bool) or not isinstance(daemon_idle_ms, int) or daemon_idle_ms < 0:
            raise ValueError("daemon_idle_ms 必须是非负整数：%r" % (daemon_idle_ms,))
        self.daemon_idle_ms = daemon_idle_ms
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
        """启动 Go 进程、启动 stdout/stderr 读取线程，并完成 ping/pong 握手。"""
        run_env = None
        if self.env is not None:
            run_env = dict(os.environ)
            run_env.update({str(k): str(v) for k, v in self.env.items()})
        cmd = [self.go_bin, "-workers", str(self.workers)]
        if self.daemon_idle_ms > 0:
            cmd += ["-daemon-idle-ms", str(self.daemon_idle_ms)]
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
        """读取 Go stdout：解析 JSON 行放入事件队列；坏行标记 protocol_error，结束时发 eof。"""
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
        """持续读取 Go stderr，只保留尾部 200 行用于错误诊断。"""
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
        """返回 Go stderr 最近 limit 行（默认 10，最多保留 200 行）。"""
        with self._stderr_lock:
            lines = list(self._stderr_tail)[-limit:]
        return "\n".join(lines)

    def _write(self, obj):
        """向 Go stdin 写一行 JSON 并 flush；调用方必须持有 _send_lock。"""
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
        """提交一个固定内置 job（由 Runner 调用）；timeout_ms 可覆盖调度器默认单作业超时。"""
        if timeout_ms is None:
            timeout_ms = self.job_timeout_ms
        if isinstance(timeout_ms, bool) or not isinstance(timeout_ms, int) or timeout_ms <= 0:
            raise ValueError("timeout_ms 必须是正整数")
        kind, spec = job_to_wire(job, timeout_ms=timeout_ms)
        self.submit(job_id, kind, spec)

    def get_event(self, timeout=None):
        """读一条 Go 消息；timeout 内没有则返回 None（超时由调用方重试）。"""
        try:
            return self._events.get(timeout=timeout)
        except queue.Empty:
            return None

    def cancel(self, job_id):
        """请求取消一个排队/在途 job（Go 侧 context cancel；不产生额外协议响应）。"""
        if not isinstance(job_id, str) or not job_id:
            raise ValueError("job_id 必须是非空字符串")
        with self._send_lock:
            if self._closed or self._proc is None or self._proc.poll() is not None:
                raise RuntimeError("Go 调度器未运行")
            self._write({"op": "cancel", "id": job_id})

    def resize(self, workers):
        """动态调整 Go 调度器 worker 数（1..1024）；新提交的 job 使用新并发度，返回更新后的 workers。"""
        if isinstance(workers, bool) or not isinstance(workers, int) or not (1 <= workers <= 1024):
            raise ValueError("workers 必须是 1..1024 的整数：%r" % (workers,))
        with self._send_lock:
            if self._closed or self._proc is None or self._proc.poll() is not None:
                raise RuntimeError("Go 调度器未运行")
            self._write({"op": "resize", "workers": workers})
            self.workers = workers
        return self.workers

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
        """Go 进程是否仍在运行且客户端尚未 close。"""
        return self._proc is not None and self._proc.poll() is None and not self._closed

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


def open_scheduler(go_bin=None, workers=None, job_timeout_ms=DEFAULT_JOB_TIMEOUT_MS,
                   python_fallback=True, daemon_idle_ms=0, **go_kwargs):
    """选择 job 执行器：Go 二进制可用就用 Go 池，否则退回纯 Python 保底。

    · go_bin 指向存在的文件 → 启动 GoScheduler；启动失败时若 python_fallback=True 则退回 PyScheduler
    · go_bin 为 None / 文件不存在 → PyScheduler（python_fallback=False 时抛 FileNotFoundError）
    · 返回对象都有 backend 属性（"go" / "python"）、workers、submit_job、get_event、close；
      走保底时会带 fallback_reason 说明原因
    """
    reason = ""
    if go_bin is not None:
        path = Path(str(go_bin))
        if path.is_file():
            try:
                sched = GoScheduler(str(path), workers=workers,
                                    job_timeout_ms=job_timeout_ms,
                                    daemon_idle_ms=daemon_idle_ms, **go_kwargs)
            except Exception as exc:  # noqa: BLE001  启动失败（无法执行/握手超时/立刻退出）
                if not python_fallback:
                    raise
                reason = "Go 调度器启动失败：%s" % str(exc)[:200]
            else:
                sched.requested_go_bin = str(path)
                return sched
        else:
            if not python_fallback:
                raise FileNotFoundError(
                    "Go 调度器不存在：%s（先运行 hybrid/build.ps1 或 hybrid/build.sh）" % path)
            reason = "Go 调度器不存在：%s" % path
    elif not python_fallback:
        raise FileNotFoundError("未提供 go_bin（python_fallback=False）")
    sched = PyScheduler(workers=workers, job_timeout_ms=job_timeout_ms, daemon_idle_ms=daemon_idle_ms)
    sched.requested_go_bin = str(go_bin) if go_bin is not None else None
    sched.fallback_reason = reason or "未提供 go_bin"
    return sched
