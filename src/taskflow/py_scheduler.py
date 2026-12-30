# -*- coding: utf-8 -*-
"""纯 Python 保底执行器：没有 Go 二进制/Go 工具链时，`job` 步骤仍可运行。

与 Go 调度器（hybrid/go_scheduler）保持同一套语义：
    · 内置三种操作：primes / hash / sleep（同样的参数范围、确定性输出 JSON）
    · 自定义 native worker（jobs.register_job_kind 注册的 C++/CUDA/…）：与 Go 池同样按 argv 启动、
      硬超时杀进程、stdout/stderr 有上限、不走 shell——所以没有 Go 也能跑行业原生算子
    · 同样的错误文案：`<kind> 参数越界…`、`<kind> 超时（Nms）`、`不支持的 job kind…`
    · 同样的协议事件形状：{"op":"result","id","ok","kind","output","error","exit_code","elapsed_ms"}
    · 同样的 `submit_job(job_id, job, timeout_ms=...)` / `get_event(timeout)` / `ping()` / `close()`
    · jobs 队列容量 1024，满了阻塞提交（背压）；N 个 worker 线程消费

定位：**可用性保底，不是性能路径**。Python 线程受 GIL 限制，CPU 密集的 primes/hash 比 Go 慢
一到两个数量级；超时靠循环内协作检查（deadline），到点尽快返回超时错误。要吞吐请用 Go 池。

内置算子没有 exec、没有子进程；自定义 kind 只会启动注册时 argv 构造器给出的受信 worker 二进制。
"""
import json
import math
import os
import queue
import subprocess
import threading
import time

from .jobs import (
    HASH_ROUNDS_MAX, HASH_SIZE_MAX, NATIVE_MAX_OUTPUT_CAP, NATIVE_STDERR_CAP, PRIMES_MAX,
    SLEEP_MS_MAX, job_to_wire,
)

DEFAULT_JOB_TIMEOUT_MS = 600_000
QUEUE_MAX = 1024
_FNV_OFFSET = 14695981039346656037
_FNV_PRIME = 1099511628211
_MASK64 = (1 << 64) - 1
# 字节模式 (i*31+7)&0xff 以 256 为周期（31 与 256 互质）
_BYTE_PATTERN = bytes(((i * 31 + 7) & 0xFF) for i in range(256))


def py_primes(n, deadline=None):
    """<= n 的素数个数与总和（奇数位图埃氏筛）；deadline 到点返回 None。"""
    if n < 2:
        return 0, 0
    size = (n + 1) // 2                     # 索引 i 表示奇数 2*i+1；只含 <= n 的奇数
    sieve = bytearray(b"\x01") * size
    sieve[0] = 0
    root = math.isqrt(n)
    for i in range(1, (root // 2) + 1):
        if deadline is not None and time.monotonic() > deadline:
            return None
        if sieve[i]:
            p = 2 * i + 1
            start = (p * p) // 2
            if start < size:
                sieve[start::p] = b"\x00" * (((size - 1 - start) // p) + 1)
    count = 1                                # 2 单独计数
    total = 2
    for i in range(1, size):
        if (i & 0xFFFFF) == 0 and deadline is not None and time.monotonic() > deadline:
            return None
        if sieve[i]:
            count += 1
            total += 2 * i + 1
    return count, total


def py_hash(size, rounds, deadline=None):
    """确定性 FNV-1a 64（字节模式 (i*31+7)&0xff）；deadline 到点返回 None。"""
    h = _FNV_OFFSET
    q, r = divmod(size, 256)
    data = _BYTE_PATTERN * q + _BYTE_PATTERN[:r]
    prime = _FNV_PRIME
    mask = _MASK64
    for _ in range(rounds):
        for off in range(0, size, 65536):
            for b in data[off:off + 65536]:
                h ^= b
                h = (h * prime) & mask
            if deadline is not None and time.monotonic() > deadline:
                return None
    return h


def _spec_int(spec, name, default=0):
    """从 spec 取整数字段；缺失按 0（与 Go 零值一致），类型不对抛 ValueError。"""
    if name not in spec:
        return default
    value = spec[name]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("%s 必须是整数" % name)
    return value


def run_py_job(job_id, kind, spec):
    """执行一个内置 job，返回与 Go 调度器同形状的 result 事件（不抛异常）。"""
    start = time.perf_counter()
    res = {"op": "result", "id": job_id, "ok": False, "kind": kind if isinstance(kind, str) else "",
           "output": "", "error": "", "exit_code": 0, "elapsed_ms": 0}
    output = ""
    err = None
    try:
        if not isinstance(spec, dict):
            raise ValueError("spec 必须是 JSON 对象")
        tms = _spec_int(spec, "timeout_ms", 0)
        if tms <= 0:
            tms = DEFAULT_JOB_TIMEOUT_MS
        deadline = time.monotonic() + tms / 1000.0
        if kind == "primes":
            n = _spec_int(spec, "n", 0)
            if n < 2 or n > PRIMES_MAX:
                err = "primes 参数越界: n=%d（要求 2 ≤ n ≤ 200000000）" % n
            else:
                out = py_primes(n, deadline)
                if out is None:
                    err = "primes 超时（%dms）" % tms
                else:
                    count, total = out
                    output = '{"mode":"primes","n":%d,"count":%d,"sum":%d}' % (n, count, total)
        elif kind == "hash":
            size = _spec_int(spec, "size", 0)
            rounds = _spec_int(spec, "rounds", 0)
            if size < 1 or size > HASH_SIZE_MAX or rounds < 1 or rounds > HASH_ROUNDS_MAX:
                err = "hash 参数越界: size=%d rounds=%d" % (size, rounds)
            else:
                h = py_hash(size, rounds, deadline)
                if h is None:
                    err = "hash 超时（%dms）" % tms
                else:
                    output = '{"mode":"hash","size":%d,"rounds":%d,"hash":"%016x","bytes":%d}' % (
                        size, rounds, h, size * rounds)
        elif kind == "sleep":
            ms = _spec_int(spec, "ms", 0)
            if ms < 0 or ms > SLEEP_MS_MAX:
                err = "sleep 参数越界: ms=%d" % ms
            elif ms > tms:
                time.sleep(tms / 1000.0)
                err = "sleep 超时（%dms）" % tms
            else:
                time.sleep(ms / 1000.0)
                output = '{"mode":"sleep","ms":%d}' % ms
        else:
            # 自定义 native worker（行业可注册 C++/CUDA/…）：spec 由 job_to_wire 生成
            if isinstance(spec, dict) and isinstance(spec.get("argv"), list) and spec.get("argv"):
                out2, nerr = _run_native_process(spec, tms)
                if nerr is not None:
                    err = nerr
                else:
                    output = out2
            else:
                err = '不支持的 job kind: "%s"（固定内置：primes / hash / sleep）' % kind
    except ValueError as exc:
        err = "%s spec 非法: %s" % (kind, exc)
    except Exception as exc:  # noqa: BLE001  内置函数不应抛；兜底保证 worker 不死
        err = "%s 执行失败: %s" % (kind, exc)
    if err is not None:
        res["ok"] = False
        res["error"] = err
    else:
        res["ok"] = True
        res["output"] = output
    res["elapsed_ms"] = int((time.perf_counter() - start) * 1000)
    return res


def _run_native_process(spec, tms):
    """启动一个 native worker（argv 直接 exec，不经 shell），返回 (一行 JSON 文本, None) 或 (None, 错误)。

    与 Go 侧 runNative 对齐：硬超时杀进程、stdout ≤ max_output（默认 1MiB，上限 64MiB）、
    stderr ≤ 64KiB、非 0 退出把 stderr 尾部带进错误、stdout 必须是合法 JSON。
    """
    argv = spec.get("argv")
    if not isinstance(argv, list) or not argv or not all(isinstance(a, str) and a for a in argv):
        return None, "native worker 缺少 argv"
    if any("\x00" in a for a in argv):
        return None, "native argv 含 NUL"
    max_out = spec.get("max_output", 1 << 20)
    if isinstance(max_out, bool) or not isinstance(max_out, int) or max_out <= 0:
        max_out = 1 << 20
    max_out = max(1024, min(max_out, NATIVE_MAX_OUTPUT_CAP))
    max_err = NATIVE_STDERR_CAP
    if not os.path.isfile(argv[0]):
        return None, "无法启动 native worker: 可执行文件不存在：%s" % argv[0]
    try:
        proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE)
    except OSError as exc:
        return None, "无法启动 native worker: %s" % exc
    out_box = {"data": bytearray(), "total": 0, "over": False}
    err_box = {"data": bytearray(), "total": 0, "over": False}

    def drain(pipe, box, cap):
        try:
            while True:
                chunk = pipe.read(65536)
                if not chunk:
                    break
                box["total"] += len(chunk)
                if len(box["data"]) < cap:
                    box["data"] += chunk[:cap - len(box["data"])]
                if box["total"] > cap:
                    box["over"] = True
                    break
        except Exception:  # noqa: BLE001  进程被杀/管道关闭
            pass
        finally:
            try:
                pipe.close()
            except Exception:  # noqa: BLE001
                pass

    t_out = threading.Thread(target=drain, args=(proc.stdout, out_box, max_out),
                             name="taskflow-native-stdout", daemon=True)
    t_err = threading.Thread(target=drain, args=(proc.stderr, err_box, max_err),
                             name="taskflow-native-stderr", daemon=True)
    t_out.start()
    t_err.start()
    deadline = time.monotonic() + tms / 1000.0
    timed_out = False
    while True:
        if out_box["over"] or err_box["over"]:
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            timed_out = True
            break
        try:
            proc.wait(timeout=min(0.05, remaining))
            break
        except subprocess.TimeoutExpired:
            continue
    if out_box["over"] or err_box["over"] or timed_out:
        try:
            proc.kill()
        except Exception:  # noqa: BLE001
            pass
        try:
            proc.wait(timeout=2.0)
        except Exception:  # noqa: BLE001
            pass
    t_out.join(timeout=2.0)
    t_err.join(timeout=2.0)
    if out_box["over"] or err_box["over"]:
        return None, "native 输出超过限制（stdout %d / stderr %d 字节）" % (max_out, max_err)
    if timed_out:
        return None, "native 超时（%dms）" % tms
    rc = proc.returncode
    if rc != 0:
        tail = bytes(err_box["data"]).decode("utf-8", "replace").strip()[-500:]
        if tail:
            return None, "native 退出码 %d：%s" % (rc, tail)
        return None, "native 退出码 %d" % rc
    raw = bytes(out_box["data"]).decode("utf-8", "replace").strip()
    if not raw:
        return None, "native 输出不是合法 JSON"
    try:
        json.loads(raw)
    except Exception:  # noqa: BLE001
        return None, "native 输出不是合法 JSON"
    return raw, None


class PyScheduler:
    """纯 Python 的 job 执行器（GoScheduler 的同接口保底实现）。

    用法：
        with PyScheduler(workers=4) as sched:
            Runner(steps, workdir, scheduler=sched, max_workers=4).run()

    也可以不传 scheduler：`Runner(...).run()` 对有 job 步骤的任务会自动创建 PyScheduler
    （workers = max_workers，默认 1）。`backend == "python"`，结果来源记为 `python:<kind>`。
    """

    backend = "python"

    def __init__(self, workers=None, job_timeout_ms=DEFAULT_JOB_TIMEOUT_MS):
        self.workers = int(workers) if workers is not None else (os.cpu_count() or 1)
        if self.workers < 1:
            raise ValueError("workers 必须 ≥ 1")
        self.job_timeout_ms = int(job_timeout_ms)
        if self.job_timeout_ms <= 0:
            raise ValueError("job_timeout_ms 必须为正整数")
        self.submitted = 0
        self._closed = False
        self._stop = object()
        self._jobs = queue.Queue(maxsize=QUEUE_MAX)
        self._events = queue.Queue()
        self._threads = []
        for i in range(self.workers):
            t = threading.Thread(target=self._worker, name="taskflow-py-worker-%d" % i, daemon=True)
            t.start()
            self._threads.append(t)

    # ---------------- worker ----------------
    def _worker(self):
        while True:
            item = self._jobs.get()
            if item is self._stop:
                return
            job_id, kind, spec = item
            try:
                msg = run_py_job(job_id, kind, spec)
            except Exception as exc:  # noqa: BLE001  run_py_job 已兜底；这里再保一层
                msg = {"op": "result", "id": job_id, "ok": False, "kind": str(kind),
                       "output": "", "error": "PyScheduler 内部错误: %s" % str(exc)[:300],
                       "exit_code": -1, "elapsed_ms": 0}
            self._events.put(msg)

    # ---------------- 协议（与 GoScheduler 对齐） ----------------
    def submit(self, job_id, kind, spec):
        """低层提交（不预校验 spec，由 worker 校验并回 ok=false；与 Go 行为一致）。"""
        if not isinstance(job_id, str) or not job_id:
            raise ValueError("job_id 必须是非空字符串")
        if self._closed:
            raise RuntimeError("PyScheduler 已关闭")
        self._jobs.put((job_id, kind, spec))     # 队列满则阻塞（背压）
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
        """读一条结果事件；timeout 内没有则返回 None（超时由调用方重试）。"""
        try:
            return self._events.get(timeout=timeout)
        except queue.Empty:
            return None

    def ping(self, timeout=5.0):
        if self._closed:
            raise RuntimeError("PyScheduler 已关闭")
        return {"op": "pong", "workers": self.workers}

    @property
    def alive(self):
        return not self._closed and any(t.is_alive() for t in self._threads)

    def close(self, timeout=5.0):
        """停止接收新作业，等队列里的作业跑完/线程退出（幂等；超时后由 daemon 线程收尾）。"""
        if self._closed:
            return
        self._closed = True
        for _ in self._threads:
            try:
                self._jobs.put(self._stop, timeout=timeout)
            except queue.Full:
                break
        for t in self._threads:
            t.join(timeout=timeout)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False
