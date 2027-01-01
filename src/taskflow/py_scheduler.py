# -*- coding: utf-8 -*-
"""纯 Python 保底执行器：没有 Go 二进制/Go 工具链时，`job` 步骤仍可运行。

与 Go 调度器（hybrid/go_scheduler）保持同一套语义：
    · 内置三种操作：primes / hash / sleep（同样的参数范围、确定性输出 JSON）
    · 自定义 native worker（jobs.register_job_kind 注册的 C++/CUDA/…）：与 Go 池同样按 argv 启动、
      硬超时杀进程树（含孙进程）、stdout/stderr 有上限、不走 shell；支持一次性（oneshot）与常驻
      （daemon：JSON Lines，worker 只启动一次、多 job 复用）——没有 Go 也能跑行业原生算子
    · 同样的错误文案：`<kind> 参数越界…`、`<kind> 超时（Nms）`、`不支持的 job kind…`
    · 同样的协议事件形状：{"op":"result","id","ok","kind","output","error","exit_code","elapsed_ms"}
    · 同样的 `submit_job(job_id, job, timeout_ms=...)` / `get_event(timeout)` / `ping()` / `close()`
    · jobs 队列容量 1024，满了阻塞提交（背压）；N 个 worker 线程消费

定位：**可用性保底，不是性能路径**。Python 线程受 GIL 限制，CPU 密集的 primes/hash 比 Go 慢
一到两个数量级；超时靠循环内协作检查（deadline），到点尽快返回超时错误。要吞吐请用 Go 池。

内置算子没有 exec、没有子进程；自定义 kind 只会启动注册时配置的受信 worker 二进制。
"""
import json
import math
import os
import queue
import signal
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
_CREATE_NEW_PROCESS_GROUP = 0x00000200
_SIGKILL = getattr(signal, "SIGKILL", signal.SIGTERM)


def py_primes(n, deadline=None, cancel=None):
    """<= n 的素数个数与总和（奇数位图埃氏筛）；deadline 到点返回 None。"""
    if n < 2:
        return 0, 0
    size = (n + 1) // 2                     # 索引 i 表示奇数 2*i+1；只含 <= n 的奇数
    sieve = bytearray(b"\x01") * size
    sieve[0] = 0
    root = math.isqrt(n)
    for i in range(1, (root // 2) + 1):
        if cancel is not None and cancel.is_set():
            return None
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
        if cancel is not None and cancel.is_set():
            return None
        if (i & 0xFFFFF) == 0 and deadline is not None and time.monotonic() > deadline:
            return None
        if sieve[i]:
            count += 1
            total += 2 * i + 1
    return count, total


def py_hash(size, rounds, deadline=None, cancel=None):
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
            if cancel is not None and cancel.is_set():
                return None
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


def _sleep_cancelable(seconds, cancel):
    """可取消 sleep：返回 True 表示被取消；cancel=None 时无开销直接 time.sleep。"""
    if cancel is None:
        time.sleep(seconds)
        return False
    deadline = time.monotonic() + seconds
    while True:
        if cancel.is_set():
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(0.02, remaining))


def _popen_group_kwargs():
    """让 worker 成为独立进程组/会话的 leader，超时可整组回收（含孙进程）。"""
    if os.name == "nt":
        return {"creationflags": _CREATE_NEW_PROCESS_GROUP}
    return {"start_new_session": True}


def _merged_env(extra):
    """返回子进程环境：extra 为空返回 None（继承 os.environ）；否则复制并合并额外键值。"""
    if not extra:
        return None
    env = dict(os.environ)
    for k, v in extra.items():
        env[str(k)] = str(v)
    return env


def _kill_process_tree(proc):
    """尽力杀掉 worker 进程及其派生进程树（Windows: taskkill /T /F；POSIX: 杀进程组）。"""
    if proc is None:
        return
    try:
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
        else:
            try:
                os.killpg(proc.pid, _SIGKILL)      # start_new_session → pgid == pid
            except Exception:  # noqa: BLE001
                pass
    except Exception:  # noqa: BLE001
        pass
    try:
        proc.kill()
    except Exception:  # noqa: BLE001
        pass


def run_py_job(job_id, kind, spec, daemon_pool=None, cancel=None, emit=None):
    """执行一个 job（内置 / native oneshot / native daemon），返回与 Go 同形状的 result 事件。"""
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
        if cancel is not None and cancel.is_set():
            err = "已取消"
        elif kind == "primes":
            n = _spec_int(spec, "n", 0)
            if n < 2 or n > PRIMES_MAX:
                err = "primes 参数越界: n=%d（要求 2 ≤ n ≤ 200000000）" % n
            else:
                out = py_primes(n, deadline, cancel)
                if out is None:
                    err = ("已取消" if (cancel is not None and cancel.is_set())
                           else "primes 超时（%dms）" % tms)
                else:
                    count, total = out
                    output = '{"mode":"primes","n":%d,"count":%d,"sum":%d}' % (n, count, total)
        elif kind == "hash":
            size = _spec_int(spec, "size", 0)
            rounds = _spec_int(spec, "rounds", 0)
            if size < 1 or size > HASH_SIZE_MAX or rounds < 1 or rounds > HASH_ROUNDS_MAX:
                err = "hash 参数越界: size=%d rounds=%d" % (size, rounds)
            else:
                h = py_hash(size, rounds, deadline, cancel)
                if h is None:
                    err = ("已取消" if (cancel is not None and cancel.is_set())
                           else "hash 超时（%dms）" % tms)
                else:
                    output = '{"mode":"hash","size":%d,"rounds":%d,"hash":"%016x","bytes":%d}' % (
                        size, rounds, h, size * rounds)
        elif kind == "sleep":
            ms = _spec_int(spec, "ms", 0)
            if ms < 0 or ms > SLEEP_MS_MAX:
                err = "sleep 参数越界: ms=%d" % ms
            else:
                canceled = _sleep_cancelable(min(ms, tms) / 1000.0, cancel)
                if canceled:
                    err = "已取消"
                elif ms > tms:
                    err = "sleep 超时（%dms）" % tms
                else:
                    output = '{"mode":"sleep","ms":%d}' % ms
        else:
            # 自定义 native worker（行业可注册 C++/CUDA/…）：spec 由 job_to_wire 生成
            if isinstance(spec, dict) and spec.get("mode") == "daemon":
                if daemon_pool is None:
                    err = "native worker daemon 需要调度器上下文"
                else:
                    out2, nerr = daemon_pool.run(job_id, spec, tms, cancel=cancel, emit=emit)
                    if nerr is not None:
                        err = nerr
                    else:
                        output = out2
            elif isinstance(spec, dict) and isinstance(spec.get("argv"), list) and spec.get("argv"):
                out2, nerr = _run_native_process(spec, tms, cancel=cancel)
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


def _run_native_process(spec, tms, cancel=None):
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
    if cancel is not None and cancel.is_set():
        return None, "已取消"
    try:
        proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, env=_merged_env(spec.get("env")),
                                **_popen_group_kwargs())
    except OSError as exc:
        return None, "无法启动 native worker: %s" % exc
    out_box = {"data": bytearray(), "total": 0, "over": False}
    err_box = {"data": bytearray(), "total": 0, "over": False}

    def drain(pipe, box, cap):
        """后台排空 stdout/stderr 管道：最多保留 cap 字节；总字节超 cap 时标记 over 并停止读取。"""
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
    canceled = False
    while True:
        if cancel is not None and cancel.is_set():
            canceled = True
            break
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
    if out_box["over"] or err_box["over"] or timed_out or canceled:
        _kill_process_tree(proc)
        try:
            proc.wait(timeout=2.0)
        except Exception:  # noqa: BLE001
            pass
    t_out.join(timeout=2.0)
    t_err.join(timeout=2.0)
    if out_box["over"] or err_box["over"]:
        return None, "native 输出超过限制（stdout %d / stderr %d 字节）" % (max_out, max_err)
    if canceled:
        return None, "已取消"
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


class _DaemonPool:
    """常驻 native worker 热池（Python 保底引擎）：worker 只启动一次、顺序复用多个 job。

    协议：worker 启动后打印 {"op":"ready"}；每个 job 发
    {"op":"run","id":<job id>,"spec":<规范化字段>}，worker 回
    {"op":"result","id":...,"ok":true,"data":...} 或 {"ok":false,"error":...}。
    按 (spawn, env, max_output) 分池；同一 worker 同一时刻只服务一个 job（并发靠多个 worker）。
    超时/输出超限/崩溃 → 杀整棵进程树并丢弃该 worker；正常响应（含 ok=false）→ 放回池中复用。
    """

    def __init__(self, idle_timeout_ms=0):
        if isinstance(idle_timeout_ms, bool) or not isinstance(idle_timeout_ms, int) or idle_timeout_ms < 0:
            raise ValueError("idle_timeout_ms 必须是非负整数：%r" % (idle_timeout_ms,))
        self._lock = threading.Lock()
        self._idle = {}
        self._live = []
        self._idle_timeout = idle_timeout_ms / 1000.0 if idle_timeout_ms > 0 else 0.0

    # ---------------- 池管理 ----------------
    def _forget(self, w):
        """从 _live 与所有空闲表中移除 worker 引用（不杀进程）。"""
        with self._lock:
            timer = w.get("idle_timer")
            if timer is not None:
                timer.cancel()
                w["idle_timer"] = None
            self._live = [x for x in self._live if x is not w]
            for lst in self._idle.values():
                if w in lst:
                    lst.remove(w)

    def _discard(self, w):
        """杀掉 worker 进程树、等待退出并关闭 stdin，然后从池中移除（尽力而为）。"""
        try:
            _kill_process_tree(w["proc"])
        except Exception:  # noqa: BLE001
            pass
        try:
            w["proc"].wait(timeout=2.0)
        except Exception:  # noqa: BLE001
            pass
        # 等 stderr 读取线程短暂收尾：worker 崩溃时 stdout EOF 可能先到，立即读 tail 会丢崩溃信息
        threads = w.get("threads") or ()
        if len(threads) > 1:
            try:
                threads[1].join(timeout=0.3)
            except Exception:  # noqa: BLE001
                pass
        try:
            if w["proc"].stdin is not None:
                w["proc"].stdin.close()
        except Exception:  # noqa: BLE001
            pass
        self._forget(w)

    def _acquire_idle(self, key):
        """从空闲表取同池 key 的存活 worker；已退出的进程顺便清理。"""
        dead = []
        with self._lock:
            lst = self._idle.get(key)
            while lst:
                w = lst.pop()
                if w["proc"].poll() is None:
                    timer = w.get("idle_timer")
                    if timer is not None:
                        timer.cancel()
                        w["idle_timer"] = None
                    return w
                dead.append(w)
        for w in dead:
            self._discard(w)
        return None

    def _release(self, key, w):
        """正常完成后把仍存活的 worker 放回空闲表供后续 job 复用。"""
        with self._lock:
            if w in self._live:
                self._idle.setdefault(key, []).append(w)
                if self._idle_timeout > 0:
                    timer = threading.Timer(self._idle_timeout, self._reap_idle, args=(key, w))
                    timer.daemon = True
                    w["idle_timer"] = timer
                    timer.start()

    def _reap_idle(self, key, w):
        """空闲超时回收：仅当 worker 仍在空闲表中时移出并 graceful shutdown。"""
        with self._lock:
            lst = self._idle.get(key)
            if not lst or w not in lst:
                return
            lst.remove(w)
            w["idle_timer"] = None
        self._shutdown_worker(w)

    def _shutdown_worker(self, w):
        """优雅关闭空闲 worker（shutdown → 等待 1s → 杀进程树），并回收引用。"""
        proc = w.get("proc")
        if proc is None:
            self._forget(w)
            return
        try:
            if proc.poll() is None:
                try:
                    proc.stdin.write(b'{"op":"shutdown"}\n')
                    proc.stdin.flush()
                except Exception:  # noqa: BLE001
                    pass
                try:
                    proc.stdin.close()
                except Exception:  # noqa: BLE001
                    pass
                try:
                    proc.wait(timeout=1.0)
                except Exception:  # noqa: BLE001
                    pass
        finally:
            if proc.poll() is None:
                _kill_process_tree(proc)
                try:
                    proc.wait(timeout=2.0)
                except Exception:  # noqa: BLE001
                    pass
            for t in w.get("threads", ()):
                t.join(timeout=1.0)
            self._forget(w)

    @staticmethod
    def _tail(w):
        """解码 worker stderr 尾部（最多 500 字符）用于错误信息。"""
        try:
            return bytes(w["tail"]).decode("utf-8", "replace").strip()[-500:]
        except Exception:  # noqa: BLE001
            return ""

    @staticmethod
    def _read(w, timeout):
        """从 worker 事件队列读一条消息；timeout 内没有则返回 None。"""
        try:
            return w["q"].get(timeout=max(0.0, timeout))
        except queue.Empty:
            return None

    def _spawn(self, key, spawn, env, max_out, startup_ms):
        """启动一个 daemon worker 并等待 ready 握手；失败/超时丢弃进程并返回错误。"""
        try:
            proc = subprocess.Popen(spawn, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, env=_merged_env(env),
                                    **_popen_group_kwargs())
        except OSError as exc:
            return None, "无法启动 native worker: %s" % str(exc)[:300]
        w = {"key": key, "protocol": 1, "proc": proc, "q": queue.Queue(),
             "tail": bytearray(), "idle_timer": None}

        def stdout_reader():
            """daemon worker stdout 读取线程：按行入队，超长行发 too_long，EOF 发 eof。"""
            try:
                while True:
                    line = proc.stdout.readline(max_out + 1)
                    if not line:
                        break
                    if len(line) > max_out and not line.endswith(b"\n"):
                        w["q"].put(("too_long", None))
                        return
                    w["q"].put(("line", line.decode("utf-8", "replace").strip()))
            except Exception:  # noqa: BLE001
                pass
            finally:
                try:
                    proc.stdout.close()
                except Exception:  # noqa: BLE001
                    pass
            w["q"].put(("eof", None))

        def stderr_reader():
            """daemon worker stderr 读取线程：只保留尾部 NATIVE_STDERR_CAP 字节。"""
            try:
                while True:
                    chunk = proc.stderr.read(65536)
                    if not chunk:
                        break
                    w["tail"].extend(chunk)
                    if len(w["tail"]) > NATIVE_STDERR_CAP:
                        del w["tail"][:len(w["tail"]) - NATIVE_STDERR_CAP]
            except Exception:  # noqa: BLE001
                pass
            finally:
                try:
                    proc.stderr.close()
                except Exception:  # noqa: BLE001
                    pass

        t1 = threading.Thread(target=stdout_reader, name="taskflow-daemon-stdout", daemon=True)
        t2 = threading.Thread(target=stderr_reader, name="taskflow-daemon-stderr", daemon=True)
        w["threads"] = (t1, t2)
        t1.start()
        t2.start()
        item = self._read(w, startup_ms / 1000.0)
        if item is None:
            self._discard(w)
            return None, "native worker 启动超时（ready 未在 %dms 内返回）" % startup_ms
        kind_, payload = item
        if kind_ != "line":
            self._discard(w)
            tail = self._tail(w)
            return None, "native worker 启动失败：" + (tail or "启动阶段退出")
        try:
            obj = json.loads(payload)
        except Exception:  # noqa: BLE001
            self._discard(w)
            return None, "native worker ready 行不是合法 JSON"
        if not isinstance(obj, dict) or obj.get("op") != "ready":
            self._discard(w)
            return None, "native worker ready 行格式错误（期望 {\"op\":\"ready\"}）"
        if "protocol" in obj:
            pv = obj.get("protocol")
            if isinstance(pv, bool) or not isinstance(pv, int) or pv not in (1, 2):
                self._discard(w)
                return None, "native worker 协议版本不支持：%r（支持 1/2）" % (pv,)
            w["protocol"] = pv
        with self._lock:
            self._live.append(w)
        return w, None

    # ---------------- 执行一个 job ----------------
    def run(self, job_id, spec, tms, cancel=None, emit=None):
        """执行一个 daemon job：复用/启动 worker，发 run 等 result。

        成功或业务 ok:false 归还 worker；超时、取消、崩溃、坏响应或输出超限则丢弃并杀进程树。
        """
        if cancel is not None and cancel.is_set():
            return None, "已取消"
        spawn = spec.get("spawn")
        if not isinstance(spawn, list) or not spawn or not all(isinstance(a, str) and a for a in spawn):
            return None, "native worker 缺少 spawn"
        if any("\x00" in a for a in spawn):
            return None, "native argv 含 NUL"
        max_out = spec.get("max_output", 1 << 20)
        if isinstance(max_out, bool) or not isinstance(max_out, int) or max_out <= 0:
            max_out = 1 << 20
        max_out = max(1024, min(max_out, NATIVE_MAX_OUTPUT_CAP))
        startup = spec.get("startup_timeout_ms", 30_000)
        if isinstance(startup, bool) or not isinstance(startup, int) or startup <= 0:
            startup = 30_000
        startup = max(100, min(startup, 3_600_000))
        env = spec.get("env") if isinstance(spec.get("env"), dict) else None
        request = spec.get("request")
        if not isinstance(request, dict):
            return None, "native worker 请求 spec 非法"
        key = (tuple(spawn), tuple(sorted((env or {}).items())), max_out)
        w = self._acquire_idle(key)
        if w is None:
            w, werr = self._spawn(key, spawn, env, max_out, startup)
            if w is None:
                return None, werr
        if cancel is not None and cancel.is_set():
            self._release(key, w)
            return None, "已取消"
        try:
            req = {"op": "run", "id": job_id, "spec": request}
            if w.get("protocol", 1) >= 2:
                req["protocol"] = w["protocol"]
            line = json.dumps(req,
                              ensure_ascii=False, separators=(",", ":")) + "\n"
            w["proc"].stdin.write(line.encode("utf-8"))
            w["proc"].stdin.flush()
        except Exception as exc:  # noqa: BLE001
            self._discard(w)
            return None, "native worker 退出：%s" % (self._tail(w) or str(exc)[:200])
        item = None
        deadline = time.monotonic() + tms / 1000.0
        while True:
            if cancel is not None and cancel.is_set():
                self._discard(w)
                return None, "已取消"
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            got = self._read(w, min(0.05, remaining))
            if got is None:
                continue
            kind_, payload = got
            # 可选中间消息（v2）：progress / heartbeat / partial；heartbeat 续期当前 job 超时窗口
            if kind_ == "line":
                try:
                    obj = json.loads(payload)
                except Exception:  # noqa: BLE001
                    obj = None
                if isinstance(obj, dict) and obj.get("op") in ("progress", "heartbeat", "partial"):
                    op = obj.get("op")
                    if obj.get("id") != job_id:
                        self._discard(w)
                        return None, "native worker %s 消息 id 不匹配" % op
                    if op == "heartbeat":
                        deadline = time.monotonic() + tms / 1000.0
                    elif "data" not in obj:
                        self._discard(w)
                        return None, "native worker %s 消息非法" % op
                    if emit is not None:
                        try:
                            emit(op, obj.get("data"))
                        except Exception:  # noqa: BLE001  事件回调失败不影响 job
                            pass
                    continue
            item = got
            break
        if item is None:
            self._discard(w)
            return None, "native 超时（%dms）" % tms
        kind_, payload = item
        if kind_ == "too_long":
            self._discard(w)
            return None, "native 输出超过限制（stdout %d / stderr %d 字节）" % (max_out, NATIVE_STDERR_CAP)
        if kind_ in ("eof", "error"):
            self._discard(w)
            return None, "native worker 退出：%s" % (self._tail(w) or kind_)
        try:
            obj = json.loads(payload)
        except Exception:  # noqa: BLE001
            self._discard(w)
            return None, "native worker 响应不是合法 JSON"
        if not isinstance(obj, dict) or obj.get("op") != "result" or obj.get("id") != job_id:
            self._discard(w)
            return None, "native worker 响应格式或 id 不匹配"
        if not obj.get("ok"):
            self._release(key, w)
            return None, str(obj.get("error") or "native worker 返回失败")[:2000]
        output = json.dumps(obj.get("data"), ensure_ascii=False, separators=(",", ":"))
        self._release(key, w)
        return output, None

    def close_all(self):
        """关停所有常驻 worker（先优雅 shutdown，1s 未退则杀进程树）。幂等。"""
        with self._lock:
            workers = list(self._live)
            self._live = []
            self._idle = {}
            for w in workers:
                timer = w.get("idle_timer")
                if timer is not None:
                    timer.cancel()
                    w["idle_timer"] = None
        for w in workers:
            proc = w["proc"]
            try:
                if proc.poll() is None:
                    try:
                        proc.stdin.write(b'{"op":"shutdown"}\n')
                        proc.stdin.flush()
                    except Exception:  # noqa: BLE001
                        pass
                    try:
                        proc.stdin.close()
                    except Exception:  # noqa: BLE001
                        pass
                    try:
                        proc.wait(timeout=1.0)
                    except Exception:  # noqa: BLE001
                        pass
            finally:
                if proc.poll() is None:
                    _kill_process_tree(proc)
                    try:
                        proc.wait(timeout=2.0)
                    except Exception:  # noqa: BLE001
                        pass
                for t in w.get("threads", ()):
                    t.join(timeout=1.0)


class PyScheduler:
    """纯 Python 的 job 执行器（GoScheduler 的同接口保底实现）。

    用法：
        with PyScheduler(workers=4) as sched:
            Runner(steps, workdir, scheduler=sched, max_workers=4).run()

    也可以不传 scheduler：`Runner(...).run()` 对有 job 步骤的任务会自动创建 PyScheduler
    （workers = max_workers，默认 1）。`backend == "python"`，结果来源记为 `python:<kind>`。
    """

    backend = "python"

    def __init__(self, workers=None, job_timeout_ms=DEFAULT_JOB_TIMEOUT_MS, daemon_idle_ms=0):
        self.workers = int(workers) if workers is not None else (os.cpu_count() or 1)
        if self.workers < 1:
            raise ValueError("workers 必须 ≥ 1")
        self.job_timeout_ms = int(job_timeout_ms)
        if self.job_timeout_ms <= 0:
            raise ValueError("job_timeout_ms 必须为正整数")
        self.submitted = 0
        self._closed = False
        self._stop = object()
        self._retire = object()
        self._resize_lock = threading.Lock()
        self._jobs = queue.Queue(maxsize=QUEUE_MAX)
        self._events = queue.Queue()
        self.daemon_idle_ms = daemon_idle_ms
        self._daemon = _DaemonPool(idle_timeout_ms=daemon_idle_ms)
        self._cancels = {}
        self._cancel_lock = threading.Lock()
        self._threads = []
        for i in range(self.workers):
            t = threading.Thread(target=self._worker, name="taskflow-py-worker-%d" % i, daemon=True)
            t.start()
            self._threads.append(t)

    # ---------------- worker ----------------
    def _worker(self):
        """PyScheduler 工作线程循环：取队列中的 job 执行并回传结果事件；遇停止哨兵退出。"""
        while True:
            item = self._jobs.get()
            if item is self._stop or item is self._retire:
                return
            job_id, kind, spec, cancel = item

            def _on_emit(op, data, job_id=job_id, kind=kind):
                self._events.put({"op": op, "id": job_id, "kind": kind, "data": data})

            try:
                msg = run_py_job(job_id, kind, spec, daemon_pool=self._daemon, cancel=cancel,
                                 emit=_on_emit)
            except Exception as exc:  # noqa: BLE001  run_py_job 已兜底；这里再保一层
                msg = {"op": "result", "id": job_id, "ok": False, "kind": str(kind),
                       "output": "", "error": "PyScheduler 内部错误: %s" % str(exc)[:300],
                       "exit_code": -1, "elapsed_ms": 0}
            finally:
                with self._cancel_lock:
                    if self._cancels.get(job_id) is cancel:
                        self._cancels.pop(job_id, None)
            self._events.put(msg)

    # ---------------- 协议（与 GoScheduler 对齐） ----------------
    def submit(self, job_id, kind, spec):
        """低层提交（不预校验 spec，由 worker 校验并回 ok=false；与 Go 行为一致）。"""
        if not isinstance(job_id, str) or not job_id:
            raise ValueError("job_id 必须是非空字符串")
        if self._closed:
            raise RuntimeError("PyScheduler 已关闭")
        cancel = threading.Event()
        with self._cancel_lock:
            self._cancels[job_id] = cancel
        self._jobs.put((job_id, kind, spec, cancel))     # 队列满则阻塞（背压）
        self.submitted += 1

    def cancel(self, job_id):
        """请求取消一个排队/在途 job（内置算子协作检查、native 杀进程树/丢弃 worker）。"""
        if not isinstance(job_id, str) or not job_id:
            raise ValueError("job_id 必须是非空字符串")
        with self._cancel_lock:
            ev = self._cancels.get(job_id)
        if ev is not None:
            ev.set()
            return True
        return False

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
        """返回与 GoScheduler 对齐的 pong 事件（PyScheduler 是本地对象，无需 IPC）。"""
        if self._closed:
            raise RuntimeError("PyScheduler 已关闭")
        return {"op": "pong", "workers": self.workers}

    def resize(self, workers):
        """动态调整 worker 数：增加立即启动新线程；减少向队列投放 retire 令牌（空闲 worker 立即退出）。"""
        if isinstance(workers, bool) or not isinstance(workers, int) or not (1 <= workers <= 1024):
            raise ValueError("workers 必须是 1..1024 的整数：%r" % (workers,))
        with self._resize_lock:
            if self._closed:
                raise RuntimeError("PyScheduler 已关闭")
            current = sum(1 for t in self._threads if t.is_alive())
            if workers > current:
                for i in range(workers - current):
                    t = threading.Thread(target=self._worker,
                                         name="taskflow-py-worker-extra-%d" % i, daemon=True)
                    t.start()
                    self._threads.append(t)
            elif workers < current:
                for _ in range(current - workers):
                    self._jobs.put(self._retire)
            self.workers = workers
        return self.workers

    @property
    def alive(self):
        """调度器未关闭且仍有工作线程存活。"""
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
        try:
            self._daemon.close_all()
        except Exception:  # noqa: BLE001
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False
