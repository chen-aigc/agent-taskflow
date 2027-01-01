# -*- coding: utf-8 -*-
"""Runner：按顺序执行步骤，支持重试 / 降级 / 人工确认 / 断点续跑 / 成本核算。

一次 run() 的流程：
    1. 载入状态（有 state.json 就是续跑，没有就是新任务）
    2. 从 cursor 开始遍历步骤
    3. 每一步先算「输入指纹」：和上次记录的相同 → 视为已完成，直接跳过（幂等）
    4. 不同则真正执行；异常 → 重试 N 次 → 仍失败则走 fallback → 没有 fallback 就 failed
    5. 步骤返回 WAITING → 保存状态并退出（人工 approve() 后再 run() 继续）
    6. 每步结果写盘 + 轨迹 + 成本累加

设计的边界（故意不做）：
    · 不做多用户/跨机器调度 —— 需要时换 Temporal/Prefect，接口已隔离在 Runner 后面
    · Python 步骤 timeout 是软超时（线程无法强杀）；硬超时用 Go/Py job（协作 deadline）
    · 执行引擎：Go 池（可选构建）或纯 Python 保底（PyScheduler，没有 Go 时自动）
"""
import hashlib
import json
import os
import pickle
import queue
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

from .cache import Cache, chain_fingerprint, fingerprint
from .hybrid import normalize_job
from .jobs import BUILTIN_KINDS, job_key_extra
from .py_scheduler import PyScheduler, _kill_process_tree, _popen_group_kwargs
from .state import (
    STATUS_DONE, STATUS_FAILED, STATUS_PAUSED, STATUS_RUNNING, STATUS_WAITING,
    RunStore, StepState, TaskState,
)
from .trace import Trace

# 步骤要求人工确认时返回这个哨兵值
WAITING = object()
# 条件步骤（Step.when 返回假）时的内部哨兵（仅 Runner 内部使用）
SKIPPED = object()
# approve(data=...) 默认值：区分「未传 data」与「传了 data=None」
_NO_DATA = object()


def _check_utf8_text(value, label):
    """拒绝含未配对 Unicode 代理项的字符串：JSON 允许 \\ud800 这类转义，但 UTF-8 落盘/协议会失败。"""
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("%s 必须是合法 Unicode 字符串（不能含未配对代理项）" % label) from exc


def _add_step_version(base, step):
    """Step.version 非 None 时放进 key：改实现/逻辑时主动让幂等与缓存失效。"""
    v = getattr(step, "version", None)
    if v is not None:
        base["version"] = v
    return base


def _prom_escape(value):
    """转义 Prometheus 标签值中的反斜杠/双引号/换行。"""
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _prom_num(value, default=0.0):
    """把指标值规范为数字（bool/非法值按 default）。"""
    if isinstance(value, bool):
        return float(default)
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def render_prometheus(metrics):
    """把 metrics() 快照渲染为 Prometheus 文本暴露格式（0.0.4）。"""
    m = metrics if isinstance(metrics, dict) else {}
    label = 'task_id="%s",status="%s"' % (_prom_escape(m.get("task_id", "")),
                                         _prom_escape(m.get("status", "")))
    out = []

    def emit(name, help_text, value, mtype="gauge"):
        out.append("# HELP taskflow_%s %s" % (name, help_text))
        out.append("# TYPE taskflow_%s %s" % (name, mtype))
        out.append("taskflow_%s{%s} %s" % (name, label, value))

    def as_int(v):
        return int(_prom_num(v))

    emit("steps_planned", "Planned steps in this run", as_int(m.get("steps_planned")))
    emit("steps_recorded", "Steps recorded in state/journal", as_int(m.get("steps_recorded")))
    emit("steps_ok", "Steps recorded with ok=true", as_int(m.get("steps_ok")))
    emit("tokens_total", "Total tokens recorded", as_int(m.get("tokens")), "counter")
    emit("cost_si_total", "Total cost in 1e-6 CNY", as_int(m.get("cost_si")), "counter")
    emit("duration_seconds", "Task duration in seconds", _prom_num(m.get("duration_s")))
    tr = m.get("trace") if isinstance(m.get("trace"), dict) else {}
    for key, name, help_text in (
            ("events", "events_total", "Trace summary events"),
            ("retries", "retries_total", "Trace summary retries"),
            ("fallbacks", "fallbacks_total", "Trace summary fallbacks"),
            ("cache_hits", "cache_hits_total", "Trace summary cache hits"),
            ("waits", "waits_total", "Trace summary waits"),
            ("failures", "failures_total", "Trace summary failures")):
        if key in tr:
            emit(name, help_text, as_int(tr.get(key)), "counter")
    return "\n".join(out) + "\n"


def _post_webhook(url, payload, timeout):
    """POST JSON 到 webhook URL；非 2xx 抛异常（调用方决定写 trace 或告警）。"""
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url, data=body, method="POST",
        headers={"Content-Type": "application/json", "User-Agent": "taskflow-notify"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        code = getattr(resp, "status", 200) or 200
    if code >= 400:
        raise RuntimeError("HTTP %d" % code)


def _retry_delay_for(step, failed_attempt):
    """第 failed_attempt 次失败后的退避秒数：retry_delay * backoff^(n-1)，封顶 + 可选抖动。"""
    delay = float(getattr(step, "retry_delay", 0.0) or 0.0)
    if delay <= 0:
        return 0.0
    backoff = float(getattr(step, "retry_backoff", 2.0) or 2.0)
    cap = float(getattr(step, "retry_max_delay", 30.0) or 30.0)
    delay = min(cap, delay * (backoff ** max(0, failed_attempt - 1)))
    jitter = float(getattr(step, "retry_jitter", 0.0) or 0.0)
    if jitter > 0:
        delay = max(0.0, delay * (1.0 + random.uniform(-jitter, jitter)))
    return delay


def _call_with_timeout(fn, payload, timeout):
    """执行 fn(payload)；timeout（秒）为 None 时直接调用。

    Python 无法强杀线程：超时后抛 TimeoutError，但工作线程（daemon）可能继续跑到自然结束，
    所以这是“软超时”；需要硬超时的重活请用 Go job 步骤（由 Go 原生计算并在到点时中断）。
    """
    if timeout is None:
        return fn(payload)
    box = {}

    def run():
        """子线程入口：把 fn(payload) 的返回值或异常放入 box。"""
        try:
            box["value"] = fn(payload)
        except BaseException as exc:  # noqa: BLE001  保留原异常类型，交给调用方
            box["error"] = exc

    t = threading.Thread(target=run, name="taskflow-step", daemon=True)
    t.start()
    t.join(timeout)
    if t.is_alive():
        raise TimeoutError("步骤超时（%gs）" % timeout)
    if "error" in box:
        raise box["error"]
    return box.get("value")


def _data_fp_and_text(data):
    """一次序列化同时得到 (data_fp, json_text)。

    dict/list：与 fingerprint(data) 的公式完全一致（sort_keys 的 JSON 的 sha1 前 20 位），
    复用同一份 text 写 journal，避免同一份数据被 json.dumps 三遍（校验/指纹/写盘）。
    其它类型：保持 fingerprint() 原语义（str(value)），并校验可 JSON 化。
    """
    if isinstance(data, (dict, list)):
        text = json.dumps(data, ensure_ascii=False, sort_keys=True)
        fp = hashlib.sha1(text.encode("utf-8")).hexdigest()[:20]
        return fp, text
    json.dumps(data, ensure_ascii=False)      # 校验可 JSON 序列化（不可序列化抛 TypeError）
    return fingerprint(data), json.dumps(data, ensure_ascii=False)


class _AbandonablePool:
    """ThreadPoolExecutor 包装：任务级超时放弃在跑线程（Python 线程不可强杀，软放弃）。"""

    def __init__(self, max_workers):
        self._pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="taskflow")
        self.abandon = False

    def submit(self, *args, **kwargs):
        """把任务提交给内部线程池（语义同 ThreadPoolExecutor.submit）。"""
        return self._pool.submit(*args, **kwargs)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            self._pool.shutdown(wait=not self.abandon, cancel_futures=self.abandon)
        except TypeError:  # 兼容没有 cancel_futures 的解释器
            self._pool.shutdown(wait=not self.abandon)
        return False


class StepResult:
    """步骤的标准返回值：业务数据 + 成本信息。

    data 必须是可 JSON 化的（会写进 state.json）；要放二进制就存路径。
    ok=False 只是一个“失败标记”记录到状态里，不会中断流程；要重试/降级/终止请抛异常。
    """

    def __init__(self, data=None, tokens: int = 0, cost_si: int = 0, ok: bool = True,
                 error: str = "", source: str = ""):
        self.data = data
        self.tokens = int(tokens or 0)
        self.cost_si = int(cost_si or 0)
        self.ok = ok
        self.error = error
        # source: llm / cache / fallback / manual —— 用于统计「这一步钱花在哪」
        self.source = source
        self.attempts = 0


class Step:
    """一个可重跑的步骤。

    fn 签名：fn(input_dict) -> StepResult | dict | WAITING
        · 返回 StepResult 最清晰（能带 tokens/cost）
        · 返回 dict/list 当作 data，成本记 0
        · 返回 WAITING 表示需要人工确认
    """

    def __init__(self, name, fn=None, retries=1, fallback=None, description="", cache=False,
                 needs=None, job=None, timeout=None, retry_delay=0.0, retry_backoff=2.0,
                 retry_max_delay=30.0, retry_jitter=0.0, version=None,
                 token_budget=None, cost_budget_si=None, when=None,
                 fanout=None, fanout_workers=None, subflow=None, process=False):
        self.name = name
        self.fn = fn
        # 混血步骤：fn=None + job={kind: cpp|go|sleep, ...}，由 Runner 提交给 Go 并发池执行；
        # 普通步骤仍是 fn 可调用。两者不能同时提供（避免“到底在哪执行”的歧义）。
        if job is not None:
            job = normalize_job(job)
            if fn is not None:
                raise ValueError("Step 不能同时提供 fn 和 job（job 步骤由 Go 原生计算执行）")
            if subflow is not None:
                raise ValueError("Step 不能同时提供 subflow 和 job（子工作流只支持 Python 步骤）")
            self.fn = None
        elif subflow is not None:
            if fn is not None:
                raise ValueError("Step 不能同时提供 fn 和 subflow（子工作流结果由子步骤自动聚合）")
            self.fn = None
        elif not callable(fn):
            raise ValueError("Step 需要可调用的 fn，或提供 job（Go 原生并发步骤）")
        self.job = job
        self.retries = max(0, int(retries))
        self.fallback = fallback
        self.description = description
        # cache=True 才允许 Runner 按输入 key 复用缓存结果（适合纯/幂等、贵的调用；
        # 有副作用或需要人工确认的步骤不要开，否则换新 workdir 会跳过真实执行）
        self.cache = bool(cache)
        # needs=None 表示拿全部前序结果（兼容旧行为）；needs=[...] 只把指定前序步骤的结果放进
        # payload["prior"]，key 也只依赖这些依赖（+context），减小 payload 与无关重跑。
        if needs is not None:
            if isinstance(needs, str) or not isinstance(needs, (list, tuple)):
                raise ValueError("Step.needs 必须是步骤名列表（不能是单个字符串）")
            needs = tuple(needs)
        self.needs = needs
        # timeout（秒）：Python 步骤是软超时（线程无法强杀）；job 步骤由 Go 端按此值硬超时。
        if timeout is not None:
            if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
                raise ValueError("Step.timeout 必须是正数（秒）或 None：%r" % (timeout,))
            timeout = float(timeout)
        self.timeout = timeout
        for label, value in (("retry_delay", retry_delay), ("retry_max_delay", retry_max_delay)):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
                raise ValueError("Step.%s 必须是非负数：%r" % (label, value))
        if isinstance(retry_backoff, bool) or not isinstance(retry_backoff, (int, float)) or retry_backoff < 1.0:
            raise ValueError("Step.retry_backoff 必须 ≥ 1：%r" % (retry_backoff,))
        if isinstance(retry_jitter, bool) or not isinstance(retry_jitter, (int, float)) or not (0.0 <= retry_jitter <= 1.0):
            raise ValueError("Step.retry_jitter 必须在 [0, 1]：%r" % (retry_jitter,))
        self.retry_delay = float(retry_delay)
        self.retry_backoff = float(retry_backoff)
        self.retry_max_delay = float(retry_max_delay)
        self.retry_jitter = float(retry_jitter)
        # version：代码/逻辑版本；非 None 时进 key，改版本号即可让幂等跳过与 cache 失效
        if version is not None and (isinstance(version, bool) or not isinstance(version, (str, int, float))):
            raise ValueError("Step.version 必须是字符串/数字或 None：%r" % (version,))
        self.version = version
        # 单步预算：本步记录的成本超过上限时任务失败（与任务级预算一样具有粘性；不进入 key）
        for label, value in (("token_budget", token_budget), ("cost_budget_si", cost_budget_si)):
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                raise ValueError("Step.%s 必须是非负整数或 None：%r" % (label, value))
        self.token_budget = token_budget
        self.cost_budget_si = cost_budget_si
        # 条件分支：when(payload) 返回假时本步不执行，记录为 source="skipped"、data=None 的已完成条目
        if when is not None and not callable(when):
            raise ValueError("Step.when 必须是可调用对象或 None：%r" % (when,))
        self.when = when
        # 动态 fan-out：fanout(payload) 在运行时返回 list/tuple items，fn 并发处理每个 item
        # （payload 额外带 item/index/total），聚合为按顺序的 data 列表（单步幂等/重试/缓存仍原子覆盖整批）。
        if fanout is not None:
            if not callable(fanout):
                raise ValueError("Step.fanout 必须是可调用对象或 None：%r" % (fanout,))
            if job is not None:
                raise ValueError("Step 不能同时提供 fanout 和 job（fanout 目前只支持 Python 步骤）")
            if subflow is not None:
                raise ValueError("Step 不能同时提供 fanout 和 subflow")
        if fanout_workers is not None:
            if isinstance(fanout_workers, bool) or not isinstance(fanout_workers, int) or fanout_workers <= 0:
                raise ValueError("Step.fanout_workers 必须是正整数或 None：%r" % (fanout_workers,))
        self.fanout = fanout
        self.fanout_workers = fanout_workers
        # 子工作流：subflow 为 Step 列表或 subflow(payload) -> list[Step]；在独立子目录运行嵌套 Runner
        if subflow is not None:
            if not callable(subflow):
                _normalize_subflow_steps(subflow)
        self.subflow = subflow
        # 进程级隔离：在独立子进程运行 fn，超时/取消可杀子进程树（fn 必须可 pickle）
        if not isinstance(process, bool):
            raise ValueError("Step.process 必须是 bool：%r" % (process,))
        if process and (job is not None or fanout is not None or subflow is not None):
            raise ValueError("Step.process 只能用于普通 Python 步骤（不能与 job/fanout/subflow 同用）")
        self.process = process

    def __repr__(self):
        return "Step(%r)" % self.name


def _normalize_subflow_steps(spec):
    """校验子工作流步骤列表：非空 list/tuple[Step]、≤1000、名称非空且唯一；返回 list。"""
    if not isinstance(spec, (list, tuple)):
        raise ValueError("Step.subflow 必须返回 Step 的 list/tuple，实际 %s" % type(spec).__name__)
    if not spec:
        raise ValueError("Step.subflow 步骤列表不能为空")
    if len(spec) > 1000:
        raise ValueError("Step.subflow 步骤数超过上限 1000：%d" % len(spec))
    seen = set()
    for s in spec:
        if not isinstance(s, Step):
            raise ValueError("Step.subflow 只能包含 Step 对象：%r" % (s,))
        if not isinstance(s.name, str) or not s.name.strip():
            raise ValueError("子工作流步骤名必须是非空字符串：%r" % (s.name,))
        _check_utf8_text(s.name, "Step.name")
        if s.name in seen:
            raise ValueError("子工作流步骤名称重复：%s" % s.name)
        seen.add(s.name)
    return list(spec)


class Runner:
    """执行一组 Step，负责持久化、容错与调度（顺序 / 单机并行 / Go 原生并发）。"""

    def __init__(self, steps, workdir, task_id="task", cache_dir=None, trace_path=None,
                 context=None, fsync=True, cache_max_entries=None, lock_timeout=0.0,
                 max_workers=None, scheduler=None, on_event=None, cost_budget_si=None,
                 token_budget=None, task_timeout=None, events_max=None,
                 trace_max_rows=None, on_event_async=False, wait_timeout=None,
                 cache_max_entry_bytes=None, cache_ttl_seconds=None, cache_policy="fifo",
                 notify_url=None, notify_timeout=5.0, notify_events=None):
        self.steps = list(steps)
        seen = set()
        for s in self.steps:
            name = getattr(s, "name", None)
            if not isinstance(name, str) or not name.strip():
                raise ValueError("Step.name 必须是非空字符串：%r" % (name,))
            _check_utf8_text(name, "Step.name")
            if name in seen:
                # 状态按步骤名存；重名会互相覆盖 prior 和结果，必须在入口拒绝
                raise ValueError("步骤名称重复：%s" % name)
            needs = getattr(s, "needs", None)
            if needs is not None:
                if not isinstance(needs, (list, tuple)) or any(
                        not isinstance(n, str) or not n.strip() for n in needs):
                    raise ValueError("Step.needs 必须是步骤名列表：%r" % (needs,))
                if len(set(needs)) != len(needs):
                    raise ValueError("Step.needs 不能有重复项：%r" % (needs,))
                for n in needs:
                    _check_utf8_text(n, "Step.needs")
                    if n not in seen:
                        raise ValueError("Step %s 的 needs 只能引用它前面的步骤：%s" % (name, n))
            seen.add(name)
        self._index = {s.name: i for i, s in enumerate(self.steps)}
        self.store = RunStore(workdir, fsync=fsync)
        self.task_id = task_id
        if not isinstance(self.task_id, str):
            raise ValueError("task_id 必须是字符串：%r" % (self.task_id,))
        _check_utf8_text(self.task_id, "task_id")
        if cache_policy not in ("fifo", "lru"):
            raise ValueError("cache_policy 必须是 'fifo' 或 'lru'：%r" % (cache_policy,))
        if cache_ttl_seconds is not None and (isinstance(cache_ttl_seconds, bool)
                                              or not isinstance(cache_ttl_seconds, (int, float))
                                              or cache_ttl_seconds <= 0):
            raise ValueError("cache_ttl_seconds 必须是正数或 None：%r" % (cache_ttl_seconds,))
        if cache_max_entry_bytes is not None and (isinstance(cache_max_entry_bytes, bool)
                                                  or not isinstance(cache_max_entry_bytes, int)
                                                  or cache_max_entry_bytes <= 0):
            raise ValueError("cache_max_entry_bytes 必须是正整数或 None：%r" % (cache_max_entry_bytes,))
        self.cache = (Cache(cache_dir, max_entries=cache_max_entries,
                            ttl_seconds=cache_ttl_seconds, policy=cache_policy,
                            max_entry_bytes=cache_max_entry_bytes)
                      if cache_dir else None)
        self.lock_timeout = max(0.0, float(lock_timeout or 0.0))
        self.scheduler = scheduler
        self._auto_scheduler = None
        self._fallback_scheduler = None
        self._abort_event = threading.Event()
        if on_event is not None and not callable(on_event):
            raise ValueError("on_event 必须是可调用对象或 None：%r" % (on_event,))
        self._on_event = on_event
        if not isinstance(on_event_async, bool):
            raise ValueError("on_event_async 必须是 bool：%r" % (on_event_async,))
        if events_max is not None and (isinstance(events_max, bool) or not isinstance(events_max, int) or events_max < 1):
            raise ValueError("events_max 必须是正整数或 None：%r" % (events_max,))
        self.events_max = events_max
        self._events_since_trim = 0
        self._on_event_async = on_event_async
        self._event_queue = None
        self._event_thread = None
        for _name, _val in (("cost_budget_si", cost_budget_si), ("token_budget", token_budget)):
            if _val is not None and (isinstance(_val, bool) or not isinstance(_val, int) or _val < 0):
                raise ValueError("%s 必须是非负整数或 None：%r" % (_name, _val))
        self._cost_budget_si = cost_budget_si
        self._token_budget = token_budget
        if task_timeout is not None and (isinstance(task_timeout, bool)
                                         or not isinstance(task_timeout, (int, float))
                                         or task_timeout <= 0):
            raise ValueError("task_timeout 必须是正数（秒）或 None：%r" % (task_timeout,))
        self._task_timeout = float(task_timeout) if task_timeout is not None else None
        if wait_timeout is not None and (isinstance(wait_timeout, bool)
                                         or not isinstance(wait_timeout, (int, float))
                                         or wait_timeout <= 0):
            raise ValueError("wait_timeout 必须是正数（秒）或 None：%r" % (wait_timeout,))
        self._wait_timeout = float(wait_timeout) if wait_timeout is not None else None
        # 审批/任务通知 webhook：默认在 wait/approve/rejected 时 POST JSON；失败只写 trace
        if notify_url is not None:
            if not isinstance(notify_url, str) or not notify_url.startswith(("http://", "https://")):
                raise ValueError("notify_url 必须是 http(s):// URL 或 None：%r" % (notify_url,))
        if (isinstance(notify_timeout, bool) or not isinstance(notify_timeout, (int, float))
                or notify_timeout <= 0):
            raise ValueError("notify_timeout 必须是正数（秒）：%r" % (notify_timeout,))
        if notify_events is None:
            notify_events = ("wait", "approve", "rejected")
        elif isinstance(notify_events, str) or not isinstance(notify_events, (list, tuple)):
            raise ValueError("notify_events 必须是事件名列表/元组或 None：%r" % (notify_events,))
        notif_events = tuple(notify_events)
        if any(not isinstance(e, str) or not e for e in notif_events):
            raise ValueError("notify_events 只能包含非空字符串：%r" % (notify_events,))
        self._notify_url = notify_url
        self._notify_timeout = float(notify_timeout)
        self._notify_events = frozenset(notif_events)
        self._deadline = None
        self._run_timeout_value = None
        self._has_jobs = any(getattr(s, "job", None) is not None for s in self.steps)
        if max_workers is None:
            # 有 job 步骤时：传了 scheduler 就用它的 workers；没传则默认 1（Python 保底顺序执行）
            self.max_workers = (max(1, int(getattr(scheduler, "workers", 1) or 1))
                                if self._has_jobs else 1)
        else:
            self.max_workers = int(max_workers)
        if self.max_workers < 1:
            raise ValueError("max_workers 必须 ≥ 1")
        self.trace = Trace(trace_path, max_rows=trace_max_rows)
        self.context = dict(context or {})
        try:
            json.dumps(self.context, ensure_ascii=False).encode("utf-8")
        except (TypeError, ValueError, RecursionError) as exc:
            raise ValueError("context 必须可 JSON 序列化且可 UTF-8 编码：%s" % exc) from exc
        _loaded = self.store.load()
        if _loaded is not None and not getattr(_loaded, "task_id", ""):
            _loaded.task_id = task_id
        self.state = _loaded or TaskState(task_id=task_id)

    # ---------------- 主流程 ----------------
    def run(self, timeout=None):
        """获取 workdir 独占锁（并发直接 RuntimeError），跑完/暂停/失败后释放。"""
        if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                                    or timeout <= 0):
            raise ValueError("run(timeout=) 必须是正数（秒）或 None：%r" % (timeout,))
        eff = float(timeout) if timeout is not None else self._task_timeout
        self._deadline = (time.monotonic() + eff) if eff is not None else None
        self._run_timeout_value = eff
        self.store.acquire_lock(self.lock_timeout)
        try:
            self._abort_event.clear()
            self._start_event_worker()
            # 取消请求只对本次运行有效：拿到锁后清掉之前残留的 .cancel（运行中 CLI
            # 持锁期间写入的请求发生在清除之后，不会被误清）。
            self.store.clear_cancel()
            self.store.clear_pause()
            # 等锁期间持有者可能已经完成/推进了任务：拿到锁后必须重新读盘，
            # 否则用 __init__ 时的旧状态会重复执行已完成步骤（lock_timeout>0 时尤其明显）。
            _loaded = self.store.load()
            if _loaded is not None and not getattr(_loaded, "task_id", ""):
                _loaded.task_id = self.task_id
            self.state = _loaded or TaskState(task_id=self.task_id)
            # 预算具有粘性：上一轮已超限时（例如最后一次落盘后超限、再 run），
            # 不能在重扫时跳过全部步骤并把任务标成 done；预算累计不会因重跑清零。
            berr = self._budget_error(self.state)
            if berr is not None:
                st = self.state
                st.status = STATUS_FAILED
                st.error = berr
                st.waiting_step = ""
                st.approved_step = ""
                st.waiting_input = {}
                self.store.save(st)
                self._emit("failed", task=st.task_id, error=berr)
                self.trace.log("step_fail", error=berr)
                return st
            serr = self._steps_budget_error(self.state)
            if serr is not None:
                st = self.state
                st.status = STATUS_FAILED
                st.error = serr
                st.waiting_step = ""
                st.approved_step = ""
                st.waiting_input = {}
                self.store.save(st)
                self._emit("failed", task=st.task_id, error=serr)
                self.trace.log("step_fail", error=serr)
                return st
            if self._wait_timeout_error(self.state) is not None:
                return self.state
            if self._has_jobs:
                if self.scheduler is not None:
                    return self._run_hybrid_locked()
                # 没有 scheduler：用纯 Python 执行器保底（没有 Go 二进制/工具链也能跑 job 步骤）
                with PyScheduler(workers=self.max_workers) as auto_sched:
                    self._auto_scheduler = auto_sched
                    try:
                        return self._run_hybrid_locked()
                    finally:
                        self._auto_scheduler = None
            if self.max_workers > 1:
                return self._run_parallel_locked()
            return self._run_locked()
        finally:
            self._deadline = None
            self._run_timeout_value = None
            self._close()

    # ---------------- 运行级控制（事件回调 / 预算 / 任务超时） ----------------
    def _emit(self, name, **fields):
        """追加 events.jsonl 并派发 on_event（同步或异步）；events_max 触发自动裁剪；回调异常只写 trace。"""
        self.store.event(name, **fields)
        if self.events_max is not None:
            self._events_since_trim += 1
            if self._events_since_trim >= self.events_max:
                try:
                    self.store.trim_events(keep_last=self.events_max)
                except Exception as exc:  # noqa: BLE001  裁剪只是保留策略，失败不影响调度
                    try:
                        self.trace.log("events_trim_error", error=str(exc)[:200])
                    except Exception:  # noqa: BLE001
                        pass
                self._events_since_trim = 0
        cb = self._on_event
        self._notify(name, fields)
        if cb is None:
            return
        if self._event_queue is not None:
            self._event_queue.put((name, dict(fields)))
        else:
            self._deliver_event(name, dict(fields))

    def _deliver_event(self, name, fields):
        """调用用户 on_event 回调；异常吞掉并写 trace（同步/异步共用）。"""
        cb = self._on_event
        if cb is None:
            return
        try:
            cb(name, fields)
        except Exception as exc:  # noqa: BLE001  回调异常不影响任务
            try:
                self.trace.log("event_callback_error", event_name=name, error=str(exc)[:200])
            except Exception:  # noqa: BLE001
                pass

    def _notify(self, name, fields):
        """审批/任务 webhook 通知：POST JSON；失败/非 2xx 只写 trace notify_error，不影响任务。"""
        url = self._notify_url
        if url is None or name not in self._notify_events:
            return
        payload = {"event": name, "task": fields.get("task", self.task_id)}
        payload.update(fields)
        try:
            _post_webhook(url, payload, self._notify_timeout)
        except Exception as exc:  # noqa: BLE001  通知失败不影响任务
            try:
                self.trace.log("notify_error", notify_event=name, url=url, error=str(exc)[:200])
            except Exception:  # noqa: BLE001
                pass

    def _event_worker(self):
        """异步 on_event 派发线程：按入队顺序调用回调，收到 None 哨兵退出。"""
        q = self._event_queue
        while True:
            item = q.get()
            if item is None:
                return
            self._deliver_event(item[0], item[1])

    def _start_event_worker(self):
        """run() 开始时按需启动异步事件派发线程（on_event_async=True 且 on_event 非空）。"""
        if not self._on_event_async or self._on_event is None or self._event_thread is not None:
            return
        self._event_queue = queue.Queue()
        self._event_thread = threading.Thread(target=self._event_worker, name="taskflow-event-cb", daemon=True)
        self._event_thread.start()

    def _stop_event_worker(self):
        """排空并停止异步事件派发线程（幂等；run() 结束/失败时保证回调完成后再关句柄）。"""
        q = self._event_queue
        t = self._event_thread
        if q is None or t is None:
            return
        q.put(None)
        t.join()
        self._event_queue = None
        self._event_thread = None

    def _deadline_hit(self):
        """任务级 deadline 是否已到期（由 run()/run(timeout=) 设置）。"""
        return self._deadline is not None and time.monotonic() >= self._deadline

    def _timeout_error(self):
        """任务级超时的统一错误文案（%g 保留必要精度）。"""
        return "任务超时（%gs）" % (self._run_timeout_value or 0.0)

    def _budget_error(self, st):
        """检查累计 tokens/cost_si 是否超过配置预算；超限返回错误文案，否则 None。"""
        if self._token_budget is not None and st.total_tokens() > self._token_budget:
            return "成本超预算：tokens %d > %d" % (st.total_tokens(), self._token_budget)
        if self._cost_budget_si is not None and st.total_cost_si() > self._cost_budget_si:
            return "成本超预算：cost_si %d > %d" % (st.total_cost_si(), self._cost_budget_si)
        return None

    @staticmethod
    def _step_budget_error(step, entry):
        """检查单步预算（Step.token_budget / cost_budget_si）；超限返回错误文案，否则 None。"""
        tb = getattr(step, "token_budget", None)
        cb = getattr(step, "cost_budget_si", None)
        if tb is None and cb is None:
            return None
        data = entry if isinstance(entry, dict) else {}
        try:
            tokens = int(data.get("tokens") or 0)
            cost = int(data.get("cost_si") or 0)
        except (TypeError, ValueError):
            return None
        if tb is not None and tokens > tb:
            return "步骤 %s 超预算：tokens %d > %d" % (step.name, tokens, tb)
        if cb is not None and cost > cb:
            return "步骤 %s 超预算：cost_si %d > %d" % (step.name, cost, cb)
        return None

    def _steps_budget_error(self, st):
        """检查已记录步骤是否超过各自 Step 预算（预算失败粘性）；返回第一个错误或 None。"""
        for step in self.steps:
            entry = (st.steps or {}).get(step.name)
            if isinstance(entry, dict):
                err = self._step_budget_error(step, entry)
                if err is not None:
                    return err
        return None

    def _cancel_error(self):
        """检测并消费跨进程取消请求：有请求返回统一错误文案（并删除 .cancel），否则 None。"""
        note = self.store.cancel_requested()
        if note is None:
            return None
        self.store.clear_cancel()
        return "任务已取消" + ("：" + note if note else "")

    def _pause_request(self):
        """检测并消费跨进程暂停请求：有请求返回 note（并删除 .pause），否则 None。"""
        note = self.store.pause_requested()
        if note is None:
            return None
        self.store.clear_pause()
        return note

    def _wait_timeout_error(self, st):
        """waiting 超过 wait_timeout 时收尾为 failed 并返回错误文案；未超时/非 waiting 返回 None。"""
        if self._wait_timeout is None or st.status != STATUS_WAITING:
            return None
        try:
            waited = time.time() - float(st.updated or 0)
        except (TypeError, ValueError):
            return None
        if waited <= self._wait_timeout:
            return None
        step_name = st.waiting_step
        err = "等待人工确认超时（%gs）" % self._wait_timeout
        st.status = STATUS_FAILED
        st.error = err
        st.waiting_step = ""
        st.approved_step = ""
        st.waiting_input = {}
        self.store.save(st)
        self._emit("failed", task=st.task_id, step=step_name, error=err)
        self.trace.log("wait_timeout", step=step_name, seconds=self._wait_timeout)
        return err

    @staticmethod
    def _cancel_pending_jobs(scheduler, pending_go):
        """尽力取消调度器中的在途 job ID；取消失败不阻塞任务超时收尾。"""
        cancel = getattr(scheduler, "cancel", None)
        if not callable(cancel):
            return
        for job_id in list(pending_go):
            try:
                cancel(job_id)
            except Exception:  # noqa: BLE001  取消失败不阻塞任务超时收尾
                pass

    # ---------------- 单机并行 DAG（max_workers > 1，scheme=2） ----------------
    def _deps_of(self, idx):
        """返回步骤 idx 的依赖下标：needs=None 为全部前序，否则为显式 needs。"""
        step = self.steps[idx]
        if step.needs is None:
            return list(range(idx))          # 旧语义：依赖全部前序步骤（串行）
        return [self._index[n] for n in step.needs]

    def _parallel_payload(self, st, idx):
        """并行/混血步骤 payload：context + 依赖 prior，以及仅当前步的 approved/note。"""
        step = self.steps[idx]
        prior = {}
        if step.needs is None:
            names = [self.steps[j].name for j in range(idx)]
        else:
            names = sorted(step.needs, key=lambda x: self._index[x])
        for n in names:
            if n in st.steps:
                prior[n] = (st.steps[n] or {}).get("data")
        approved = bool(st.waiting_input.get("approved")) and st.approved_step == step.name
        note = (st.waiting_input.get("note") or "") if approved else ""
        payload = {"context": self.context, "prior": prior, "approved": approved, "note": note}
        if approved and st.waiting_input.get("has_override"):
            payload["override"] = st.waiting_input.get("override_data")
        return payload

    def _parallel_key(self, st, idx, ctx_fp):
        """显式 needs 的 scheme=2 key：ctx + (依赖名, data_fp) 列表；不含引擎/路径。"""
        step = self.steps[idx]
        needed = []
        for n in step.needs:
            entry_n = st.steps.get(n)
            needed.append((n, self._entry_data_fp(entry_n) if entry_n is not None else None))
        return fingerprint(_add_step_version({"step": step.name, "ctx": ctx_fp, "needs": needed}, step))

    def _run_parallel_locked(self):
        """单机并行 DAG：按 Step(needs) 依赖就绪即跑，ThreadPoolExecutor 控并发。

        有界调度：最多 max_workers 个在途任务；依赖计数 + 就绪队列 O(N+E)；
        失败/WAITING 后不再提交新步（只等在跑步骤收尾），不会把还没开始的排队的步骤跑完。
        语义与顺序模式一致：needs=None 的步骤依赖全部前序（仍串行）；needs=[...] 只依赖声明步骤；
        key 与顺序模式完全相同（顺序↔并行可以互相续跑）；journal/state 仍单写者（主线程处理结果），
        worker 只跑 step.fn 并写线程安全的 trace。
        """
        from collections import deque

        st = self.state
        steps = self.steps
        n = len(steps)
        scheme = getattr(st, "key_scheme", 1)
        if scheme != 2:
            raise ValueError("并行模式只支持新格式任务（key_scheme=2）；旧任务请用 max_workers=1")
        if st.status == STATUS_DONE:
            st.cursor = 0
            st.approved_step = ""
            st.waiting_input = {}
        if st.status == STATUS_WAITING:
            self.trace.log("still_waiting", task=st.task_id, step=st.waiting_step)
            return st
        st.cursor = 0
        st.status = STATUS_RUNNING
        st.error = ""
        self.store.save(st)
        self._emit("run_start", task=st.task_id, cursor=0, parallel=self.max_workers)
        ctx_fp = fingerprint({"context": self.context})
        deps = [self._deps_of(i) for i in range(n)]
        dependents = [[] for _ in range(n)]
        for i, ds in enumerate(deps):
            for d in ds:
                dependents[d].append(i)
        indeg = [len(ds) for ds in deps]
        ready = deque(i for i in range(n) if indeg[i] == 0)
        done_idx = set()
        pending = {}          # future -> (idx, key, payload)
        prefix = [None] * (n + 1)
        prefix[0] = ctx_fp
        waiting = None        # (idx, payload)
        failed_error = None
        paused = False
        pause_note = ""
        trace = self.trace

        def mark_done(idx):
            """标记步骤完成：把所有后继的入度减一，归零者加入 ready 队列。"""
            done_idx.add(idx)
            for d in dependents[idx]:
                indeg[d] -= 1
                if indeg[d] == 0:
                    ready.append(d)

        def chain_for(idx):
            """按需计算并缓存前序增量指纹链 prefix，返回步骤 idx 的前序指纹。"""
            j = 0
            while j < idx and prefix[j + 1] is None:
                nm = steps[j].name
                prefix[j + 1] = chain_fingerprint(prefix[j], nm,
                                                  self._entry_data_fp(st.steps.get(nm)))
                j += 1
            return prefix[idx]

        def handle_done(idx, key, result, payload):
            """处理一个已完成步骤；WAITING 记录到 waiting；返回错误字符串（序列化失败）或 None。"""
            nonlocal waiting
            step = steps[idx]
            if result is SKIPPED:
                entry, data_text = self._skipped_entry(step, key)
                self.store.append_step(step.name, entry, data_text=data_text)
                st.steps[step.name] = entry
                self._clear_approval(st, step.name)
                self._emit("step_skipped", task=st.task_id, step=step.name, reason="when_false")
                trace.log("step_skipped", step=step.name)
                return None
            if result is WAITING:
                if waiting is None:
                    waiting = (idx, payload)
                    self._emit("wait", task=st.task_id, step=step.name)
                    trace.log("wait", step=step.name)
                return None
            sr = result if isinstance(result, StepResult) else StepResult(data=result)
            try:
                data_fp, data_text = _data_fp_and_text(sr.data)
            except (TypeError, ValueError, RecursionError) as exc:
                return "%s: 结果不可 JSON 序列化（%s）" % (step.name, str(exc)[:200])
            entry = StepState(key=key, ok=sr.ok, data=sr.data, attempts=sr.attempts,
                              tokens=sr.tokens, cost_si=sr.cost_si, error=sr.error,
                              ts=time.time(), source=sr.source).__dict__
            entry["data_fp"] = data_fp
            manual_meta = self._annotate_manual(st, step, entry)
            self.store.append_step(step.name, entry, data_text=data_text)
            st.steps[step.name] = entry
            self._clear_approval(st, step.name)
            if manual_meta is not None:
                self._emit("manual_override", task=st.task_id, step=step.name, **manual_meta)
                trace.log("manual_override", step=step.name, **manual_meta)
            if (self.cache is not None and step.cache and sr.ok and sr.source != "fallback"
                    and not entry.get("manual")):
                try:
                    self.cache.put(key, sr.data, tokens=sr.tokens)
                except Exception as exc:  # noqa: BLE001  缓存只是优化
                    trace.log("cache_error", step=step.name, error=str(exc)[:200])
            self._emit("step_ok", task=st.task_id, step=step.name,
                             tokens=sr.tokens, cost_si=sr.cost_si, source=sr.source)
            trace.log("step_ok", step=step.name, tokens=sr.tokens, source=sr.source)
            sberr = self._step_budget_error(step, entry)
            if sberr is not None:
                return sberr
            berr = self._budget_error(st)
            if berr is not None:
                return berr
            return None

        def inline_ready(idx, pool):
            """就绪步骤先看能否直接跳过/命中缓存（命中则 mark_done 返回 True），否则提交线程池返回 False。"""
            step = steps[idx]
            payload = self._parallel_payload(st, idx)
            if step.needs is None:
                key = fingerprint(_add_step_version({"step": step.name, "ctx": ctx_fp,
                                                     "prior": chain_for(idx)}, step))
            else:
                key = self._parallel_key(st, idx, ctx_fp)
            prev = st.steps.get(step.name) or {}
            if prev.get("ok") and prev.get("key") == key:
                self._clear_approval(st, step.name)
                trace.log("skip_done", step=step.name, key=key)
                mark_done(idx)
                return True
            override = self._approved_override(st, step)
            if override is not None:
                err = handle_done(idx, key, override, payload)
                if err is not None:
                    nonlocal failed_error
                    if failed_error is None:
                        failed_error = err
                    trace.log("step_fail", step=step.name, error=err)
                else:
                    mark_done(idx)
                return True
            if self.cache is not None and step.cache and self.cache.has(key):
                cached = self.cache.get(key)
                data_fp, data_text = _data_fp_and_text(cached)
                entry = StepState(key=key, ok=True, data=cached, attempts=0,
                                  tokens=0, cost_si=0, error="", ts=time.time(),
                                  source="cache").__dict__
                entry["data_fp"] = data_fp
                self.store.append_step(step.name, entry, data_text=data_text)
                st.steps[step.name] = entry
                self._clear_approval(st, step.name)
                self._emit("step_ok", task=st.task_id, step=step.name,
                                 tokens=0, cost_si=0, source="cache")
                trace.log("cache_hit", step=step.name, key=key)
                mark_done(idx)
                return True
            pending[pool.submit(self._execute, step, payload, key)] = (idx, key, payload)
            return False

        with _AbandonablePool(self.max_workers) as pool:
            while True:
                # 0) 取消请求（外部 CLI 写 .cancel）：软放弃在跑线程，尽快收尾为 failed
                if failed_error is None and waiting is None:
                    cerr = self._cancel_error()
                    if cerr is not None:
                        failed_error = cerr
                        pool.abandon = True
                        break
                if not paused and failed_error is None and waiting is None:
                    pnote = self._pause_request()
                    if pnote is not None:
                        paused = True
                        pause_note = pnote
                # 预算超限：停止等待在跑 Python 线程（软放弃），尽快落盘 failed
                if failed_error is not None and "超预算" in failed_error:
                    pool.abandon = True
                    break
                # 1) 有界提交：就绪队列最多把空位填满；能跳过/缓存命中的直接内联处理（不占 worker）
                while (failed_error is None and waiting is None and not paused and ready
                       and len(pending) < self.max_workers and not self._deadline_hit()):
                    idx = ready.popleft()
                    inline_ready(idx, pool)
                if (failed_error is None and waiting is None and self._deadline_hit()):
                    failed_error = self._timeout_error()
                    pool.abandon = True
                    break
                # 2) 没有在跑任务：完成 / 暂停 / 失败 / 死锁
                if not pending:
                    if failed_error is not None or waiting is not None or paused or len(done_idx) == n:
                        break
                    if ready:
                        continue
                    failed_error = "并行调度无可执行步骤（依赖未满足）"
                    break
                # 3) 等至少一个完成
                if self._deadline is not None:
                    remaining = self._deadline - time.monotonic()
                    if remaining <= 0:
                        failed_error = self._timeout_error()
                        pool.abandon = True
                        break
                    finished, _ = wait(list(pending.keys()), timeout=min(0.05, remaining),
                                       return_when=FIRST_COMPLETED)
                    if not finished:
                        continue
                else:
                    finished, _ = wait(list(pending.keys()), timeout=0.05,
                                       return_when=FIRST_COMPLETED)
                    if not finished:
                        continue
                for fut in finished:
                    idx, key, payload = pending.pop(fut)
                    step = steps[idx]
                    try:
                        result = fut.result()
                    except Exception as exc:  # noqa: BLE001
                        if failed_error is None:
                            failed_error = "%s: %s" % (step.name, str(exc)[:300])
                            trace.log("step_fail", step=step.name, error=failed_error)
                        continue
                    if result is WAITING:
                        handle_done(idx, key, result, payload)   # 不 mark_done，等待人工后重跑该步
                        continue
                    err = handle_done(idx, key, result, payload)
                    if err:
                        if failed_error is None:
                            failed_error = err
                        trace.log("step_fail", step=step.name, error=err)
                        continue
                    mark_done(idx)

        # 4) 收尾
        if failed_error is None and waiting is None and not paused and len(done_idx) < n:
            failed_error = "并行调度未完成（存在未满足依赖的步骤）"
        if failed_error is not None:
            st.status = STATUS_FAILED
            st.error = failed_error
            st.cursor = len(done_idx)
            st.approved_step = ""
            st.waiting_input = {}
            self.store.save(st)
            if failed_error.startswith("任务已取消"):
                self._emit("cancelled", task=st.task_id, error=failed_error)
                self.trace.log("cancel", error=failed_error)
            self._emit("failed", task=st.task_id, error=st.error)
            return st
        if waiting is not None:
            widx, wpayload = waiting
            st.status = STATUS_WAITING
            st.waiting_step = steps[widx].name
            st.approved_step = ""
            st.waiting_input = {**wpayload, "approved": False, "note": ""}
            st.cursor = widx
            self.store.save(st)
            return st
        if paused:
            st.status = STATUS_PAUSED
            st.cursor = len(done_idx)
            st.error = ""
            self.store.save(st)
            self._emit("paused", task=st.task_id, note=pause_note, done=len(done_idx), total=n)
            self.trace.log("paused", note=pause_note, done=len(done_idx))
            return st
        st.status = STATUS_DONE
        st.cursor = n
        st.waiting_step = ""
        st.approved_step = ""
        st.waiting_input = {}
        self.store.save(st)
        try:
            info = self.store.compact(st)
            self.trace.log("compact", steps=info.get("steps"),
                           before=info.get("before"), after=info.get("after"))
        except Exception as exc:  # noqa: BLE001
            self.trace.log("compact_error", error=str(exc)[:200])
        self._emit("done", task=st.task_id,
                         tokens=st.total_tokens(), cost_si=st.total_cost_si())
        self.trace.log("done", tokens=st.total_tokens(), cost_si=st.total_cost_si())
        return st

    # ---------------- Go 原生并发调度（Python 编排 + Go 并发池 + 固定内置计算） ----------------
    def _run_hybrid_locked(self):
        """Python 负责 DAG/key/journal/cache/审批；job 步骤提交给 Go 并发池，由 Go 做固定内置计算（primes/hash/sleep）。

        与并行模式同一套语义：有界在途（Python 步骤 + Go 作业合计 ≤ max_workers）、
        依赖计数就绪队列 O(N+E)、needs=None 仍依赖全部前序、失败/WAITING 后停止提交并等在跑任务收尾。
        job 步骤的 key 额外包含 job 规格（改参数会重跑）；同一混血调度下 max_workers=1 与 >1
        的 key 一致，可互相续跑。journal/state/cache 仍由主线程单写者落盘。
        """
        import queue as queue_mod
        import threading
        from collections import deque

        scheduler = self.scheduler if self.scheduler is not None else self._auto_scheduler
        if scheduler is None:
            raise RuntimeError("内部错误：缺少 job 执行器")
        fallback_used = False
        st = self.state
        steps = self.steps
        n = len(steps)
        scheme = getattr(st, "key_scheme", 1)
        if scheme != 2:
            raise ValueError("混血模式只支持新格式任务（key_scheme=2）；旧任务请用 max_workers=1 且不带 job 步骤")
        if st.status == STATUS_DONE:
            st.cursor = 0
            st.approved_step = ""
            st.waiting_input = {}
        if st.status == STATUS_WAITING:
            self.trace.log("still_waiting", task=st.task_id, step=st.waiting_step)
            return st
        st.cursor = 0
        st.status = STATUS_RUNNING
        st.error = ""
        self.store.save(st)
        self._emit("run_start", task=st.task_id, cursor=0,
                         parallel=self.max_workers, hybrid=True)
        ctx_fp = fingerprint({"context": self.context})
        deps = [self._deps_of(i) for i in range(n)]
        dependents = [[] for _ in range(n)]
        for i, ds in enumerate(deps):
            for d in ds:
                dependents[d].append(i)
        indeg = [len(ds) for ds in deps]
        ready = deque(i for i in range(n) if indeg[i] == 0)
        done_idx = set()
        pending_py = {}       # idx -> None（Python 步骤在跑）
        pending_go = {}       # job_id -> (idx, key, payload, attempt)（Go 作业在跑）
        delayed_go = {}       # job_id -> (idx, key, payload, attempt)（退避等待中，仍占在途名额）
        prefix = [None] * (n + 1)
        prefix[0] = ctx_fp
        waiting = None        # (idx, payload)
        failed_error = None
        paused = False
        pause_note = ""
        trace = self.trace
        events = queue_mod.Queue()
        stop_pump = threading.Event()

        def mark_done(idx):
            """标记步骤完成：把所有后继的入度减一，归零者加入 ready 队列。"""
            done_idx.add(idx)
            for d in dependents[idx]:
                indeg[d] -= 1
                if indeg[d] == 0:
                    ready.append(d)

        def chain_for(idx):
            """按需计算并缓存前序增量指纹链 prefix，返回步骤 idx 的前序指纹。"""
            j = 0
            while j < idx and prefix[j + 1] is None:
                nm = steps[j].name
                prefix[j + 1] = chain_fingerprint(prefix[j], nm,
                                                  self._entry_data_fp(st.steps.get(nm)))
                j += 1
            return prefix[idx]

        def key_for(idx):
            """计算并行/混血步骤 idx 的幂等 key：显式 needs 用依赖列表，否则用前序链；job 追加规格与 worker 身份。"""
            step = steps[idx]
            if step.needs is None:
                base = {"step": step.name, "ctx": ctx_fp, "prior": chain_for(idx)}
            else:
                needed = []
                for nm in step.needs:
                    entry_n = st.steps.get(nm)
                    needed.append((nm, self._entry_data_fp(entry_n) if entry_n is not None else None))
                base = {"step": step.name, "ctx": ctx_fp, "needs": needed}
            if step.job is not None:
                base["job"] = step.job
                identity_extra = job_key_extra(step.job)
                if identity_extra:
                    base.update(identity_extra)
            _add_step_version(base, step)
            return fingerprint(base)

        def pump():
            """把 Go 调度器的事件搬进统一事件队列（stdout 只有协议；stderr 由客户端保留尾部）。"""
            while not stop_pump.is_set():
                try:
                    msg = scheduler.get_event(timeout=0.05)
                except Exception as exc:  # noqa: BLE001
                    events.put(("go_eof", str(exc)[:300]))
                    return
                if msg is None:
                    continue
                op = msg.get("op")
                if op == "result":
                    events.put(("go", msg))
                elif op in ("progress", "heartbeat", "partial"):
                    events.put((op, msg))
                elif op == "eof":
                    rc = msg.get("returncode")
                    events.put(("go_eof", ("进程已退出（returncode=%s）" % rc) if rc is not None else "进程已退出"))
                    return
                elif op == "protocol_error":
                    events.put(("go_protocol", str(msg.get("line", ""))[:300]))

        def handle_done(idx, key, result, payload):
            """处理一个已完成步骤；WAITING 记录到 waiting；返回错误字符串（序列化失败）或 None。"""
            nonlocal waiting
            step = steps[idx]
            if result is SKIPPED:
                entry, data_text = self._skipped_entry(step, key)
                self.store.append_step(step.name, entry, data_text=data_text)
                st.steps[step.name] = entry
                self._clear_approval(st, step.name)
                self._emit("step_skipped", task=st.task_id, step=step.name, reason="when_false")
                trace.log("step_skipped", step=step.name)
                return None
            if result is WAITING:
                if waiting is None:
                    waiting = (idx, payload)
                    self._emit("wait", task=st.task_id, step=step.name)
                    trace.log("wait", step=step.name)
                return None
            sr = result if isinstance(result, StepResult) else StepResult(data=result)
            try:
                data_fp, data_text = _data_fp_and_text(sr.data)
            except (TypeError, ValueError, RecursionError) as exc:
                return "%s: 结果不可 JSON 序列化（%s）" % (step.name, str(exc)[:200])
            entry = StepState(key=key, ok=sr.ok, data=sr.data, attempts=sr.attempts,
                              tokens=sr.tokens, cost_si=sr.cost_si, error=sr.error,
                              ts=time.time(), source=sr.source).__dict__
            entry["data_fp"] = data_fp
            manual_meta = self._annotate_manual(st, step, entry)
            self.store.append_step(step.name, entry, data_text=data_text)
            st.steps[step.name] = entry
            self._clear_approval(st, step.name)
            if manual_meta is not None:
                self._emit("manual_override", task=st.task_id, step=step.name, **manual_meta)
                trace.log("manual_override", step=step.name, **manual_meta)
            if (self.cache is not None and step.cache and sr.ok and sr.source != "fallback"
                    and not entry.get("manual")):
                try:
                    self.cache.put(key, sr.data, tokens=sr.tokens)
                except Exception as exc:  # noqa: BLE001  缓存只是优化
                    trace.log("cache_error", step=step.name, error=str(exc)[:200])
            self._emit("step_ok", task=st.task_id, step=step.name,
                             tokens=sr.tokens, cost_si=sr.cost_si, source=sr.source)
            trace.log("step_ok", step=step.name, tokens=sr.tokens, source=sr.source)
            sberr = self._step_budget_error(step, entry)
            if sberr is not None:
                return sberr
            berr = self._budget_error(st)
            if berr is not None:
                return berr
            return None

        def record_job_success(idx, key, payload, sr):
            """处理 job 成功/降级结果：交给 handle_done 落盘并推进依赖；失败则记录错误。"""
            nonlocal failed_error
            step = steps[idx]
            err = handle_done(idx, key, sr, payload)
            if err:
                if failed_error is None:
                    failed_error = err
                trace.log("step_fail", step=step.name, error=err)
                return
            mark_done(idx)

        def submit_job(idx, key, payload, attempt):
            """向调度器提交 job（步骤名作 job_id）；提交异常转为事件在下一轮循环报错。"""
            step = steps[idx]
            job_id = step.name          # 步骤名唯一；失败重试会等上次结果回来后再提交
            pending_go[job_id] = (idx, key, payload, attempt)
            try:
                if getattr(step, "timeout", None) is not None:
                    scheduler.submit_job(job_id, step.job,
                                         timeout_ms=max(1, int(round(step.timeout * 1000))))
                else:
                    scheduler.submit_job(job_id, step.job)
            except Exception as exc:  # noqa: BLE001
                events.put(("go_submit_error", job_id, str(exc)[:300]))

        def finish_job_failure(step, idx, key, payload, attempt, error):
            """job 失败收尾：未用完重试则退避重提（计时线程发 go_retry_ready），否则按 fallback/失败处理。"""
            nonlocal failed_error
            if attempt <= step.retries:
                delay = _retry_delay_for(step, attempt)
                trace.log("retry", step=step.name, attempt=attempt, error=error[:200],
                          delay=round(delay, 3))
                if delay <= 0:
                    submit_job(idx, key, payload, attempt + 1)
                else:
                    job_id = step.name
                    delayed_go[job_id] = (idx, key, payload, attempt + 1)

                    def retry_later(job_id=job_id, delay=delay):
                        """退避计时线程：睡 delay 秒后发 go_retry_ready，由主循环重新提交该 job。"""
                        time.sleep(delay)
                        events.put(("go_retry_ready", job_id))

                    threading.Thread(target=retry_later, name="taskflow-retry-timer",
                                     daemon=True).start()
                return
            if step.fallback is not None:
                trace.log("fallback", step=step.name, error=error[:200])
                try:
                    fb = _call_with_timeout(step.fallback, payload, getattr(step, "timeout", None))
                    sr = fb if isinstance(fb, StepResult) else StepResult(data=fb)
                    if not sr.source:
                        sr.source = "fallback"
                    sr.attempts = attempt
                except Exception as exc:  # noqa: BLE001
                    if failed_error is None:
                        failed_error = "%s: %s" % (step.name, str(exc)[:300])
                    trace.log("step_fail", step=step.name, error=failed_error)
                    return
                record_job_success(idx, key, payload, sr)
                return
            if failed_error is None:
                failed_error = "%s: %s" % (step.name, error[:300])
            trace.log("step_fail", step=step.name, error=failed_error)

        def schedule_ready(idx, pool):
            """就绪步骤入口：命中已完成/缓存则直接推进，否则提交 job 或放入线程池执行 Python 步骤。"""
            step = steps[idx]
            payload = self._parallel_payload(st, idx)
            key = key_for(idx)
            prev = st.steps.get(step.name) or {}
            if prev.get("ok") and prev.get("key") == key:
                self._clear_approval(st, step.name)
                trace.log("skip_done", step=step.name, key=key)
                mark_done(idx)
                return
            override = self._approved_override(st, step)
            if override is not None:
                err = handle_done(idx, key, override, payload)
                if err is not None:
                    nonlocal failed_error
                    if failed_error is None:
                        failed_error = err
                    trace.log("step_fail", step=step.name, error=err)
                else:
                    mark_done(idx)
                return
            if self.cache is not None and step.cache and self.cache.has(key):
                cached = self.cache.get(key)
                data_fp, data_text = _data_fp_and_text(cached)
                entry = StepState(key=key, ok=True, data=cached, attempts=0,
                                  tokens=0, cost_si=0, error="", ts=time.time(),
                                  source="cache").__dict__
                entry["data_fp"] = data_fp
                self.store.append_step(step.name, entry, data_text=data_text)
                st.steps[step.name] = entry
                self._clear_approval(st, step.name)
                self._emit("step_ok", task=st.task_id, step=step.name,
                                 tokens=0, cost_si=0, source="cache")
                trace.log("cache_hit", step=step.name, key=key)
                mark_done(idx)
                return
            if step.job is not None:
                when = getattr(step, "when", None)
                if when is not None:
                    try:
                        chosen = bool(when(payload))
                    except Exception as exc:  # noqa: BLE001  条件异常按 job 失败（重试/降级）处理
                        finish_job_failure(step, idx, key, payload, 1,
                                           "when 条件异常: %s" % str(exc)[:200])
                        return
                    if not chosen:
                        entry, data_text = self._skipped_entry(step, key)
                        self.store.append_step(step.name, entry, data_text=data_text)
                        st.steps[step.name] = entry
                        self._clear_approval(st, step.name)
                        self._emit("step_skipped", task=st.task_id, step=step.name, reason="when_false")
                        trace.log("step_skipped", step=step.name)
                        mark_done(idx)
                        return
                submit_job(idx, key, payload, 1)
                return
            pending_py[idx] = None

            def run_py(idx=idx, key=key, payload=payload):
                """线程池中的 Python 步骤执行体：把结果或异常作为事件放回主循环。"""
                try:
                    res = self._execute(steps[idx], payload, key)
                    events.put(("py", idx, key, payload, res, None))
                except Exception as exc:  # noqa: BLE001
                    events.put(("py", idx, key, payload, None, str(exc)[:300]))

            pool.submit(run_py)

        with _AbandonablePool(self.max_workers) as pool:
            pump_thread = threading.Thread(target=pump, name="taskflow-go-pump", daemon=True)
            pump_thread.start()
            try:
                while True:
                    # 取消请求（外部 CLI 写 .cancel）：取消在途 job，尽快收尾为 failed
                    if failed_error is None and waiting is None:
                        cerr = self._cancel_error()
                        if cerr is not None:
                            failed_error = cerr
                            self._cancel_pending_jobs(scheduler, pending_go)
                            pending_go.clear()
                            delayed_go.clear()
                            pool.abandon = True
                            break
                    if not paused and failed_error is None and waiting is None:
                        pnote = self._pause_request()
                        if pnote is not None:
                            paused = True
                            pause_note = pnote
                    # 预算超限：取消在途 job、软放弃在跑 Python 线程，尽快落盘 failed
                    if failed_error is not None and "超预算" in failed_error:
                        self._cancel_pending_jobs(scheduler, pending_go)
                        pending_go.clear()
                        delayed_go.clear()
                        pool.abandon = True
                        break
                    if (self._deadline_hit() and failed_error is None and waiting is None):
                        failed_error = self._timeout_error()
                        self._cancel_pending_jobs(scheduler, pending_go)
                        pending_go.clear()
                        delayed_go.clear()
                        pool.abandon = True
                        break
                    # 1) 有界提交：Python 步骤 + Go 作业合计最多 max_workers 个在途
                    while (failed_error is None and waiting is None and not paused and ready
                           and (len(pending_py) + len(pending_go) + len(delayed_go)) < self.max_workers
                           and not self._deadline_hit()):
                        schedule_ready(ready.popleft(), pool)
                    # 2) 没有在跑任务：完成 / 暂停 / 失败 / 死锁
                    if not pending_py and not pending_go:
                        if failed_error is not None or waiting is not None or paused or len(done_idx) == n:
                            break
                        if ready and not delayed_go:
                            continue
                        if not delayed_go:
                            failed_error = "混血调度无可执行步骤（依赖未满足）"
                            break
                        # 只剩退避等待中的重试：不提交新步骤，等 go_retry_ready 事件
                    # 3) 等下一个事件（Python 步骤完成 / Go 作业结果 / 故障）
                    if self._deadline is not None:
                        remaining = self._deadline - time.monotonic()
                        if remaining <= 0:
                            continue
                        wait_s = min(0.05, remaining)
                    else:
                        wait_s = 0.05
                    try:
                        ev = events.get(timeout=wait_s)
                    except queue_mod.Empty:
                        continue
                    etype = ev[0]
                    if etype == "py":
                        _, idx, key, payload, res, err = ev
                        step = steps[idx]
                        pending_py.pop(idx, None)
                        if err is not None:
                            if failed_error is None:
                                failed_error = "%s: %s" % (step.name, err)
                            trace.log("step_fail", step=step.name, error=failed_error)
                            continue
                        if res is WAITING:
                            handle_done(idx, key, res, payload)   # 不 mark_done，等待人工后重跑该步
                            continue
                        herr = handle_done(idx, key, res, payload)
                        if herr:
                            if failed_error is None:
                                failed_error = herr
                            trace.log("step_fail", step=step.name, error=herr)
                            continue
                        mark_done(idx)
                    elif etype in ("progress", "heartbeat", "partial"):
                        msg = ev[1]
                        step_name = msg.get("id", "")
                        data = msg.get("data")
                        evname = {"progress": "step_progress", "heartbeat": "step_heartbeat",
                                  "partial": "step_partial"}[etype]
                        self._emit(evname, task=st.task_id, step=step_name, data=data)
                        trace.log(evname, step=step_name, data=data)
                    elif etype == "go":
                        msg = ev[1]
                        job_id = msg.get("id", "")
                        ent = pending_go.pop(job_id, None)
                        if ent is None:
                            trace.log("go_unexpected_result", id=job_id)
                            continue
                        idx, key, payload, attempt = ent
                        step = steps[idx]
                        if not msg.get("ok"):
                            finish_job_failure(step, idx, key, payload, attempt,
                                               msg.get("error") or "Go job 失败")
                            continue
                        try:
                            data = json.loads(msg.get("output") or "")
                        except Exception as exc:  # noqa: BLE001
                            finish_job_failure(step, idx, key, payload, attempt,
                                               "job 输出不是合法 JSON: %s" % str(exc)[:150])
                            continue
                        kind = step.job["kind"]
                        if kind in BUILTIN_KINDS:
                            engine = ("python" if getattr(scheduler, "backend", "go") == "python"
                                      else "hybrid")
                        else:
                            engine = "native"
                        sr = StepResult(data=data, source="%s:%s" % (engine, kind))
                        sr.attempts = attempt
                        record_job_success(idx, key, payload, sr)
                    elif etype == "go_submit_error":
                        job_id, error = ev[1], ev[2]
                        ent = pending_go.pop(job_id, None)
                        if ent is None:
                            continue
                        idx, key, payload, attempt = ent
                        finish_job_failure(steps[idx], idx, key, payload, attempt, error)
                    elif etype == "go_retry_ready":
                        job_id = ev[1]
                        ent = delayed_go.pop(job_id, None)
                        if ent is None:
                            continue
                        if failed_error is not None or waiting is not None:
                            continue       # 任务已在别处失败/等待，不再提交退避中的重试
                        idx, key, payload, attempt = ent
                        submit_job(idx, key, payload, attempt)
                    elif etype == "go_eof":
                        # Go 进程意外退出：首次自动回退 PyScheduler，重启事件泵并重提交在途 job
                        # （job 至少一次语义：已完成的已入库；在途的会在 Python 引擎重新执行）。
                        if not fallback_used and getattr(scheduler, "backend", "") == "go":
                            fallback_used = True
                            try:
                                fb = PyScheduler(workers=max(1, self.max_workers))
                            except Exception as exc:  # noqa: BLE001
                                if failed_error is None:
                                    failed_error = ("Go 调度器意外退出：%s（回退 PyScheduler 失败：%s）"
                                                    % (ev[1], str(exc)[:200]))
                                pending_go.clear()
                                delayed_go.clear()
                                continue
                            scheduler = fb
                            self._fallback_scheduler = fb
                            self._emit("scheduler_fallback", task=st.task_id, from_backend="go",
                                       to_backend="python", error=ev[1], workers=self.max_workers)
                            trace.log("scheduler_fallback", error=ev[1], workers=self.max_workers)
                            pump_thread = threading.Thread(target=pump, name="taskflow-go-pump", daemon=True)
                            pump_thread.start()
                            for job_id, (idx, key, payload, attempt) in list(pending_go.items()):
                                try:
                                    submit_job(idx, key, payload, attempt)
                                except Exception as exc:  # noqa: BLE001
                                    pending_go.pop(job_id, None)
                                    finish_job_failure(steps[idx], idx, key, payload, attempt,
                                                       str(exc)[:300])
                        else:
                            if failed_error is None:
                                failed_error = "Go 调度器意外退出：%s" % ev[1]
                            pending_go.clear()
                            delayed_go.clear()
                    elif etype == "go_protocol":
                        if failed_error is None:
                            failed_error = "Go 协议错误（stdout 混入非 JSON 行）：%s" % ev[1]
                        pending_go.clear()
                        delayed_go.clear()
            finally:
                stop_pump.set()
                pump_thread.join(timeout=1.0)

        # 4) 收尾（与并行模式一致）
        if failed_error is None and waiting is None and not paused and len(done_idx) < n:
            failed_error = "混血调度未完成（存在未满足依赖的步骤）"
        if failed_error is not None:
            st.status = STATUS_FAILED
            st.error = failed_error
            st.cursor = len(done_idx)
            st.approved_step = ""
            st.waiting_input = {}
            self.store.save(st)
            if failed_error.startswith("任务已取消"):
                self._emit("cancelled", task=st.task_id, error=failed_error)
                self.trace.log("cancel", error=failed_error)
            self._emit("failed", task=st.task_id, error=st.error)
            return st
        if waiting is not None:
            widx, wpayload = waiting
            st.status = STATUS_WAITING
            st.waiting_step = steps[widx].name
            st.approved_step = ""
            st.waiting_input = {**wpayload, "approved": False, "note": ""}
            st.cursor = widx
            self.store.save(st)
            return st
        if paused:
            st.status = STATUS_PAUSED
            st.cursor = len(done_idx)
            st.error = ""
            self.store.save(st)
            self._emit("paused", task=st.task_id, note=pause_note, done=len(done_idx), total=n)
            self.trace.log("paused", note=pause_note, done=len(done_idx))
            return st
        st.status = STATUS_DONE
        st.cursor = n
        st.waiting_step = ""
        st.approved_step = ""
        st.waiting_input = {}
        self.store.save(st)
        try:
            info = self.store.compact(st)
            self.trace.log("compact", steps=info.get("steps"),
                           before=info.get("before"), after=info.get("after"))
        except Exception as exc:  # noqa: BLE001
            self.trace.log("compact_error", error=str(exc)[:200])
        self._emit("done", task=st.task_id,
                         tokens=st.total_tokens(), cost_si=st.total_cost_si())
        self.trace.log("done", tokens=st.total_tokens(), cost_si=st.total_cost_si())
        return st

    def _run_locked(self):
        """执行到完成/失败/等待人工为止，返回最终状态。"""
        st = self.state
        if st.status == STATUS_DONE:
            # 已完成的任务允许「再跑一遍」：步骤表可能变长了（新增步骤），
            # 从 0 重新扫描，已完成的步骤靠输入指纹幂等跳过，新步骤正常执行。
            st.cursor = 0
            # 清掉旧版本/异常中断可能残留的审批状态，避免新步骤被旧批准污染
            st.approved_step = ""
            st.waiting_input = {}
        if st.status == STATUS_WAITING:
            self.trace.log("still_waiting", task=st.task_id, step=st.waiting_step)
            return st

        scheme = getattr(st, "key_scheme", 1)
        if scheme == 2:
            # journal 是步骤结果的真实来源：从 0 重扫，已完成步骤靠「journal + key 一致」跳过。
            # 这样 state.json 不必每步更新 cursor；崩溃后已落 journal 的步骤不会重跑。
            st.cursor = 0
        st.status = STATUS_RUNNING
        st.error = ""
        self.store.save(st)
        self._emit("run_start", task=st.task_id, cursor=st.cursor)
        # key 方案：新任务 scheme=2 用增量指纹链（O(1)/步，不再每步序列化全部 prior）；
        # 旧任务（state.json 无 key_scheme）保持 scheme=1 的旧 key 与内联格式，升级不强制重跑。
        ctx_fp = fingerprint({"context": self.context}) if scheme == 2 else None
        chain = self._chain_before(st, ctx_fp) if scheme == 2 else None

        while st.cursor < len(self.steps):
            cerr = self._cancel_error()
            if cerr is not None:
                cur_step = self.steps[st.cursor].name if st.cursor < len(self.steps) else ""
                st.status = STATUS_FAILED
                st.error = cerr
                st.approved_step = ""
                st.waiting_input = {}
                self.store.save(st)
                self._emit("cancelled", task=st.task_id, step=cur_step, error=cerr)
                self._emit("failed", task=st.task_id, step=cur_step, error=cerr)
                self.trace.log("cancel", step=cur_step, error=cerr)
                return st
            pnote = self._pause_request()
            if pnote is not None:
                cur_step = self.steps[st.cursor].name if st.cursor < len(self.steps) else ""
                st.status = STATUS_PAUSED
                st.error = ""
                self.store.save(st)
                self._emit("paused", task=st.task_id, step=cur_step, note=pnote)
                self.trace.log("paused", step=cur_step, note=pnote)
                return st
            if self._deadline_hit():
                st.status = STATUS_FAILED
                st.error = self._timeout_error()
                st.approved_step = ""
                st.waiting_input = {}
                self.store.save(st)
                self._emit("failed", task=st.task_id, error=st.error)
                self.trace.log("step_fail", step=self.steps[st.cursor].name, error=st.error)
                return st
            step = self.steps[st.cursor]
            prev = st.steps.get(step.name) or {}
            # key 只取「内容相关」的部分：人工确认标记不进 key ——
            # 否则 approve 之后前面所有步骤的 key 都会变，导致整条任务重跑。
            if scheme == 2:
                # scheme=2 的 key 只依赖 (step, ctx_fp, chain)，不需要先构造 prior payload；
                # 跳过/缓存命中路径因此省掉构造 prior dict 的开销（长链/多 gate 恢复更明显）。
                needs = getattr(step, "needs", None)
                if needs is None:
                    key = fingerprint(_add_step_version({"step": step.name, "ctx": ctx_fp,
                                                         "prior": chain}, step))
                else:
                    # 只依赖显式声明的 needs（+ context），无关前序步骤变化不触发本步重跑
                    needed = []
                    for n in needs:
                        entry_n = st.steps.get(n)
                        needed.append((n, self._entry_data_fp(entry_n) if entry_n is not None else None))
                    key = fingerprint(_add_step_version({"step": step.name, "ctx": ctx_fp,
                                                         "needs": needed}, step))
            else:
                payload = self._step_input(st, step)
                key = fingerprint(_add_step_version({"step": step.name,
                                                     "context": payload.get("context"),
                                                     "prior": payload.get("prior")}, step))

            # 幂等：同输入已成功过 → 跳过，直接复用结果
            if prev.get("ok") and prev.get("key") == key:
                if scheme == 2:
                    chain = chain_fingerprint(chain, step.name, self._entry_data_fp(prev))
                st.cursor += 1
                self._clear_approval(st, step.name)
                if scheme != 2:      # scheme=2：无需写盘（journal 里已有），done/切换状态时再写
                    self.store.save(st)
                self.trace.log("skip_done", step=step.name, key=key)
                continue

            # 动作缓存（仅 Step(..., cache=True)）：跨任务/状态丢失后，同输入仍能复用结果。
            # 本次没有真正调用，因此 tokens/cost 记 0；source="cache" 标明来源。
            # 人工覆盖优先于缓存：approve(data=...) 的编辑值不应被旧缓存盖掉。
            override = self._approved_override(st, step)
            if override is None and self.cache is not None and step.cache and self.cache.has(key):
                cached = self.cache.get(key)
                entry = StepState(
                    key=key, ok=True, data=cached, attempts=0,
                    tokens=0, cost_si=0, error="", ts=time.time(),
                    source="cache").__dict__
                if scheme == 2:
                    data_fp, data_text = _data_fp_and_text(cached)
                    entry["data_fp"] = data_fp
                    chain = chain_fingerprint(chain, step.name, data_fp)
                    self.store.append_step(step.name, entry, data_text=data_text)
                st.steps[step.name] = entry
                st.cursor += 1
                self._clear_approval(st, step.name)
                if scheme != 2:
                    self.store.save(st)
                self._emit("step_ok", task=st.task_id, step=step.name,
                                 tokens=0, cost_si=0, source="cache")
                self.trace.log("cache_hit", step=step.name, key=key)
                continue

            # 人工审批修改数据：approve(data=...) 后不再执行该步，直接以覆盖值作为结果
            if scheme == 2:
                payload = None if override is not None else self._step_input(st, step)
            try:
                result = override if override is not None else self._execute(step, payload, key)
            except Exception as exc:  # noqa: BLE001  fallback 也没有时的最终失败
                st.status = STATUS_FAILED
                st.error = "%s: %s" % (step.name, str(exc)[:300])
                self._clear_approval(st, step.name)
                self.store.save(st)
                self._emit("failed", task=st.task_id, step=step.name, error=st.error)
                self.trace.log("step_fail", step=step.name, error=st.error)
                self._close()
                return st

            if result is SKIPPED:
                entry, data_text = self._skipped_entry(step, key)
                if scheme == 2:
                    data_fp = entry["data_fp"]
                    chain = chain_fingerprint(chain, step.name, data_fp)
                    self.store.append_step(step.name, entry, data_text=data_text)
                st.steps[step.name] = entry
                st.cursor += 1
                self._clear_approval(st, step.name)
                if scheme != 2:
                    self.store.save(st)
                self._emit("step_skipped", task=st.task_id, step=step.name, reason="when_false")
                self.trace.log("step_skipped", step=step.name)
                continue

            if result is WAITING:
                st.status = STATUS_WAITING
                st.waiting_step = step.name
                st.approved_step = ""
                st.waiting_input = {**payload, "approved": False, "note": ""}
                self.store.save(st)
                self._emit("wait", task=st.task_id, step=step.name)
                self.trace.log("wait", step=step.name)
                self._close()
                return st

            sr = result if isinstance(result, StepResult) else StepResult(data=result)
            # 数据契约：data 必须可 JSON 序列化（state.json 要落盘）。
            # 之前这里直接抛 TypeError 出 run()、磁盘状态停在 running；现在按步骤失败处理。
            data_fp = data_text = None
            try:
                if scheme == 2:
                    data_fp, data_text = _data_fp_and_text(sr.data)
                else:
                    json.dumps(sr.data, ensure_ascii=False)
            except (TypeError, ValueError, RecursionError) as exc:
                st.status = STATUS_FAILED
                st.error = "%s: 结果不可 JSON 序列化（%s）" % (step.name, str(exc)[:200])
                self._clear_approval(st, step.name)
                self.store.save(st)
                self._emit("failed", task=st.task_id, step=step.name, error=st.error)
                self.trace.log("step_fail", step=step.name, error=st.error)
                self._close()
                return st
            entry = StepState(
                key=key, ok=sr.ok, data=sr.data, attempts=sr.attempts,
                tokens=sr.tokens, cost_si=sr.cost_si, error=sr.error,
                ts=time.time(), source=sr.source).__dict__
            manual_meta = self._annotate_manual(st, step, entry)
            if scheme == 2:
                entry["data_fp"] = data_fp
                chain = chain_fingerprint(chain, step.name, data_fp)
                self.store.append_step(step.name, entry, data_text=data_text)
            st.steps[step.name] = entry
            st.cursor += 1
            self._clear_approval(st, step.name)
            if scheme != 2:
                self.store.save(st)
            if manual_meta is not None:
                self._emit("manual_override", task=st.task_id, step=step.name, **manual_meta)
                self.trace.log("manual_override", step=step.name, **manual_meta)
            if (self.cache is not None and step.cache and sr.ok and sr.source != "fallback"
                    and not entry.get("manual")):
                try:
                    self.cache.put(key, sr.data, tokens=sr.tokens)
                except Exception as exc:  # noqa: BLE001  缓存只是优化，写失败不影响任务
                    self.trace.log("cache_error", step=step.name, error=str(exc)[:200])
            self._emit("step_ok", task=st.task_id, step=step.name,
                             tokens=sr.tokens, cost_si=sr.cost_si, source=sr.source)
            self.trace.log("step_ok", step=step.name, tokens=sr.tokens,
                           source=sr.source)
            sberr = self._step_budget_error(step, entry)
            if sberr is not None:
                st.status = STATUS_FAILED
                st.error = sberr
                st.approved_step = ""
                st.waiting_input = {}
                self.store.save(st)
                self._emit("failed", task=st.task_id, step=step.name, error=sberr)
                self.trace.log("step_fail", step=step.name, error=sberr)
                return st
            berr = self._budget_error(st)
            if berr is not None:
                st.status = STATUS_FAILED
                st.error = berr
                st.approved_step = ""
                st.waiting_input = {}
                self.store.save(st)
                self._emit("failed", task=st.task_id, step=step.name, error=berr)
                self.trace.log("step_fail", step=step.name, error=berr)
                return st

        st.status = STATUS_DONE
        st.cursor = len(self.steps)
        st.waiting_step = ""
        st.approved_step = ""
        st.waiting_input = {}
        self.store.save(st)
        if scheme == 2:
            try:
                info = self.store.compact(st)
                self.trace.log("compact", steps=info.get("steps"),
                               before=info.get("before"), after=info.get("after"))
            except Exception as exc:  # noqa: BLE001  压缩只是收尾优化，失败不影响任务结果
                self.trace.log("compact_error", error=str(exc)[:200])
        self._emit("done", task=st.task_id,
                         tokens=st.total_tokens(), cost_si=st.total_cost_si())
        self.trace.log("done", tokens=st.total_tokens(), cost_si=st.total_cost_si())
        self._close()
        return st

    # ---------------- 人工介入 ----------------
    def approve(self, note="", by="", data=_NO_DATA, source="manual"):
        """人工确认：清掉 waiting 并写批准状态（含 note/approved_by），下一次 run() 从该步继续。

        传入 data 时（可 JSON 序列化的任意值，可为 None），下一次 run() 不执行该步的 fn/job，
        直接以 data 作为该步结果落盘（source=source，默认 "manual"），并记录 manual_by/manual_note。
        """
        if not isinstance(by, str):
            raise ValueError("approve(by=) 必须是字符串：%r" % (by,))
        override = data is not _NO_DATA
        if override:
            if not isinstance(source, str):
                raise ValueError("approve(source=) 必须是字符串：%r" % (source,))
            source = source or "manual"
            try:
                json.dumps(data, ensure_ascii=False)
            except (TypeError, ValueError, RecursionError) as exc:
                raise ValueError("approve(data=) 必须可 JSON 序列化：%s" % str(exc)[:200])
        # 与 CLI approve 一样先拿单写者锁并重读磁盘：调用方手里的 Runner 可能是在
        # 任务进入 waiting 之前构造的（state 已过期）；外部进程也可能刚更新过状态。
        self.store.acquire_lock(self.lock_timeout)
        try:
            loaded = self.store.load()
            if loaded is not None:
                if not getattr(loaded, "task_id", ""):
                    loaded.task_id = self.task_id
                self.state = loaded
            elif self.state.status == STATUS_WAITING:
                # 磁盘状态已不存在（被删除/清空）：不能凭内存里的旧 waiting 状态批准并重建
                return False
            st = self.state
            if st.status != STATUS_WAITING:
                return False
            if self._wait_timeout_error(st) is not None:
                return False
            step_name = st.waiting_step       # 先记住：下面清空后事件/轨迹还要写它
            st.status = STATUS_RUNNING
            st.waiting_step = ""
            st.approved_step = step_name
            st.waiting_input = {**st.waiting_input, "approved": True, "note": note, "approved_by": by}
            if override:
                st.waiting_input.update({"has_override": True, "override_data": data,
                                         "override_source": source})
            self.store.save(st)
            self._emit("approve", task=st.task_id, step=step_name, note=note, by=by,
                       override=override)
            self.trace.log("approve", step=step_name, note=note, by=by, override=override)
            return True
        finally:
            self.store.release_lock()

    def reject(self, note="", by=""):
        """人工拒绝/退回：仅 waiting 生效；置 failed（error=人工拒绝[：note]）并清空审批字段。"""
        if not isinstance(by, str):
            raise ValueError("reject(by=) 必须是字符串：%r" % (by,))
        self.store.acquire_lock(self.lock_timeout)
        try:
            loaded = self.store.load()
            if loaded is not None:
                if not getattr(loaded, "task_id", ""):
                    loaded.task_id = self.task_id
                self.state = loaded
            elif self.state.status == STATUS_WAITING:
                return False
            st = self.state
            if st.status != STATUS_WAITING:
                return False
            if self._wait_timeout_error(st) is not None:
                return False
            step_name = st.waiting_step
            st.status = STATUS_FAILED
            st.error = "人工拒绝" + ("：" + note if note else "")
            st.waiting_step = ""
            st.approved_step = ""
            st.waiting_input = {}
            self.store.save(st)
            self._emit("rejected", task=st.task_id, step=step_name, note=note, by=by)
            self._emit("failed", task=st.task_id, step=step_name, error=st.error)
            self.trace.log("rejected", step=step_name, note=note, by=by)
            return True
        finally:
            self.store.release_lock()

    # ---------------- 内部 ----------------
    @staticmethod
    def _clear_approval(st, step_name):
        """批准只对一步生效：该步执行完/失败/重新 WAITING 后立即清掉。"""
        if st.approved_step == step_name:
            st.approved_step = ""
            st.waiting_input = {}

    @staticmethod
    def _approved_override(st, step):
        """该步已 approve 且带 data 覆盖时返回人工 StepResult；否则 None（照常执行/缓存）。"""
        if st.approved_step != step.name:
            return None
        wi = st.waiting_input or {}
        if not (wi.get("approved") and wi.get("has_override")):
            return None
        return StepResult(data=wi.get("override_data"),
                          source=(wi.get("override_source") or "manual"))

    @staticmethod
    def _annotate_manual(st, step, entry):
        """人工覆盖结果落盘时补充审计字段（manual/manual_by/manual_note）；返回 meta 或 None。"""
        wi = st.waiting_input or {}
        if st.approved_step != step.name or not wi.get("has_override"):
            return None
        entry["manual"] = True
        entry["manual_by"] = wi.get("approved_by", "")
        entry["manual_note"] = wi.get("note", "")
        return {"by": wi.get("approved_by", ""), "note": wi.get("note", "")}

    @staticmethod
    def _entry_data_fp(entry):
        """已有步骤条目的结果指纹：优先 data_fp，缺省时对 data 重新 fingerprint。"""
        fp = (entry or {}).get("data_fp")
        return fp if fp else fingerprint((entry or {}).get("data"))

    @staticmethod
    def _skipped_entry(step, key):
        """构造条件为假的步骤条目（ok=True, source='skipped', data=None, 成本 0）。"""
        data_fp, data_text = _data_fp_and_text(None)
        entry = StepState(key=key, ok=True, data=None, attempts=0, tokens=0,
                          cost_si=0, error="", ts=time.time(), source="skipped").__dict__
        entry["data_fp"] = data_fp
        entry["skipped"] = True
        return entry, data_text

    def _chain_before(self, st, ctx_fp):
        """恢复执行位置之前所有步骤的结果指纹链（每个已有结果一次 sha1，不序列化数据）。"""
        chain = ctx_fp
        for idx, s in enumerate(self.steps):
            if idx >= st.cursor:
                break
            entry = st.steps.get(s.name)
            if entry is None:
                continue
            chain = chain_fingerprint(chain, s.name, self._entry_data_fp(entry))
        return chain

    def _step_input(self, st, step):
        """步骤的输入：前面所有步骤的结果 + 外部 context + 人工确认标记。

        为什么要带上前面所有结果：步骤之间是靠数据传递的（上一步产出给下一步），
        输入不同就应该重新执行 —— 这也是幂等 key 的来源。
        """
        # 只取「当前步骤之前」的结果：如果拿全部步骤的结果算 key，
        # 后面步骤跑完后重扫时 key 会变，已完成步骤会被误判成「输入变了」而重跑。
        needs = getattr(step, "needs", None)
        prior = {}
        if needs is None:
            for idx, s in enumerate(self.steps):
                if idx >= st.cursor:
                    break
                if s.name in st.steps:
                    prior[s.name] = (st.steps[s.name] or {}).get("data")
        else:
            # 只给声明过的前置步骤结果（按 steps 列表顺序）；用 name→index 直接取，O(len(needs))
            for n in sorted(needs, key=lambda x: self._index[x]):
                if self._index[n] < st.cursor and n in st.steps:
                    prior[n] = (st.steps[n] or {}).get("data")
        # approved/note 只给「刚被批准的那一步」，不会传染给后面的步骤/后续新步骤
        approved = bool(st.waiting_input.get("approved")) and st.approved_step == step.name
        note = (st.waiting_input.get("note") or "") if approved else ""
        payload = {"context": self.context, "prior": prior,
                   "approved": approved, "note": note}
        if approved and st.waiting_input.get("has_override"):
            payload["override"] = st.waiting_input.get("override_data")
        return payload

    def _execute(self, step, payload, key):
        """执行一次步骤：重试 → 降级；返回 StepResult / WAITING。"""
        attempts = 0
        when = getattr(step, "when", None)
        while attempts <= step.retries:
            attempts += 1
            try:
                if when is not None and not when(payload):
                    return SKIPPED
                if getattr(step, "process", False):
                    out = self._execute_process(step.fn, payload, getattr(step, "timeout", None))
                elif getattr(step, "subflow", None) is not None:
                    out = self._execute_subflow(step, payload)
                elif getattr(step, "fanout", None) is not None:
                    out = self._execute_fanout(step, payload)
                else:
                    out = _call_with_timeout(step.fn, payload, getattr(step, "timeout", None))
                if out is WAITING:
                    return WAITING
                sr = out if isinstance(out, StepResult) else StepResult(data=out)
                sr.attempts = attempts
                return sr
            except Exception as exc:  # noqa: BLE001
                if attempts <= step.retries:
                    delay = _retry_delay_for(step, attempts)
                    self.trace.log("retry", step=step.name, attempt=attempts,
                                   error=str(exc)[:200], delay=round(delay, 3))
                    if delay > 0:
                        time.sleep(delay)
                    continue
                if step.fallback is not None:
                    self.trace.log("fallback", step=step.name, error=str(exc)[:200])
                    fb = _call_with_timeout(step.fallback, payload, getattr(step, "timeout", None))
                    sr = fb if isinstance(fb, StepResult) else StepResult(data=fb)
                    if not sr.source:
                        sr.source = "fallback"
                    sr.attempts = attempts
                    return sr
                raise

    def _execute_process(self, fn, payload, timeout):
        """在独立子进程中执行 fn(payload)（Step.process=True）：硬超时/取消时杀子进程树。"""
        tmpdir = tempfile.mkdtemp(prefix="tf_step_")
        in_path = os.path.join(tmpdir, "in.pkl")
        out_path = os.path.join(tmpdir, "out.pkl")
        err_path = os.path.join(tmpdir, "stderr.txt")
        proc = None
        err_fh = None
        try:
            try:
                with open(in_path, "wb") as fh:
                    pickle.dump((fn, payload), fh, protocol=pickle.HIGHEST_PROTOCOL)
            except Exception as exc:  # noqa: BLE001
                raise RuntimeError(
                    "Step(process=True) 的函数/参数必须可 pickle（请用模块级函数，避免闭包/lambda）：%s"
                    % str(exc)[:200])
            pkg_parent = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            env = dict(os.environ)
            old_pp = env.get("PYTHONPATH", "")
            child_paths = [pkg_parent] + [p for p in sys.path if p]
            if old_pp:
                child_paths.append(old_pp)
            env["PYTHONPATH"] = os.pathsep.join(child_paths)
            err_fh = open(err_path, "wb")
            proc = subprocess.Popen(
                [sys.executable, "-m", "taskflow.runner", in_path, out_path],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=err_fh,
                env=env, **_popen_group_kwargs())
            deadline = (time.monotonic() + timeout) if timeout is not None else None
            while True:
                rc = proc.poll()
                if rc is not None:
                    break
                kill_reason = None
                if deadline is not None and time.monotonic() >= deadline:
                    kill_reason = TimeoutError("步骤超时（%gs）" % timeout)
                elif self._abort_event.is_set() or self.store.cancel_requested() is not None:
                    kill_reason = RuntimeError("任务已取消")
                elif self._deadline is not None and self._deadline_hit():
                    kill_reason = TimeoutError(self._timeout_error())
                if kill_reason is not None:
                    _kill_process_tree(proc)
                    try:
                        proc.wait(timeout=5.0)
                    except Exception:  # noqa: BLE001
                        pass
                    raise kill_reason
                time.sleep(0.05)
            if rc != 0:
                tail = ""
                try:
                    with open(err_path, "r", encoding="utf-8", errors="replace") as fh:
                        tail = fh.read()[-500:].strip()
                except OSError:
                    pass
                raise RuntimeError("Step 子进程退出（rc=%s）：%s" % (rc, tail or "无 stderr"))
            if not os.path.isfile(out_path):
                raise RuntimeError("Step 子进程未返回结果（rc=0）")
            with open(out_path, "rb") as fh:
                res = pickle.load(fh)
            if not res.get("ok"):
                etype = res.get("error_type") or "RuntimeError"
                emsg = res.get("error_message") or ""
                cls = {"ValueError": ValueError, "TypeError": TypeError, "TimeoutError": TimeoutError,
                       "KeyError": KeyError, "RuntimeError": RuntimeError}.get(etype)
                if cls is not None:
                    raise cls(emsg)
                raise RuntimeError("%s: %s" % (etype, emsg))
            kind = res.get("kind")
            if kind == "waiting":
                return WAITING
            if kind == "step_result":
                return StepResult(data=res.get("data"), tokens=res.get("tokens", 0),
                                  cost_si=res.get("cost_si", 0), ok=bool(res.get("ok_flag", True)),
                                  error=res.get("error", ""), source=res.get("source", ""))
            return res.get("data")
        finally:
            if proc is not None and proc.poll() is None:
                try:
                    _kill_process_tree(proc)
                    proc.wait(timeout=2.0)
                except Exception:  # noqa: BLE001
                    pass
            try:
                if err_fh is not None:
                    err_fh.close()
            except Exception:  # noqa: BLE001
                pass
            shutil.rmtree(tmpdir, ignore_errors=True)

    def _execute_subflow(self, step, payload):
        """执行子工作流：在 <workdir>/subflows/wf-<hash>/ 下跑嵌套 Runner，聚合子步骤结果。

        子 Runner 的 context = 父 payload 去掉 approved/note/override（父 context + prior），
        保证父审批状态变化不会让子工作流已完成步骤重跑；子工作流 WAITING 时向上返回 WAITING，
        父步骤 approve 后重入时把审批（note/by）转发给子 Runner；子失败抛出由外层重试/降级。
        子结果 data = {子步骤名: data}（按子步骤顺序），tokens/cost_si 为子任务累计，source="subflow"。
        """
        spec = step.subflow(payload) if callable(step.subflow) else step.subflow
        sub_steps = _normalize_subflow_steps(spec)
        wf_name = "wf-" + hashlib.sha1(step.name.encode("utf-8")).hexdigest()[:12]
        wf_dir = self.store.root / "subflows" / wf_name
        wf_dir.mkdir(parents=True, exist_ok=True)
        child_context = {k: v for k, v in payload.items()
                         if k not in ("approved", "note", "override")}
        child = Runner(
            sub_steps, wf_dir, task_id=self.task_id + ":" + step.name,
            cache_dir=str(wf_dir / "cache.jsonl"),
            trace_path=str(wf_dir / "trace.jsonl"),
            context=child_context, fsync=self.store.fsync,
            max_workers=self.max_workers,
            task_timeout=getattr(step, "timeout", None),
        )
        try:
            if payload.get("approved"):
                wi = (self.state.waiting_input or {}) if self.state is not None else {}
                by = (wi.get("approved_by", "")
                      if self.state is not None and self.state.approved_step == step.name else "")
                child.approve(payload.get("note") or "", by=by)
            child_st = child.run()
            child_error = child_st.error
        finally:
            child._close()
        if child_st.status == STATUS_WAITING:
            return WAITING
        if child_st.status == STATUS_FAILED:
            raise RuntimeError("子工作流失败：%s" % (child_error or child_st.error or "未知错误"))
        if child_st.status != STATUS_DONE:
            raise RuntimeError("子工作流未正常完成（status=%s）" % child_st.status)
        data = {}
        for s in sub_steps:
            entry = child_st.steps.get(s.name) or {}
            data[s.name] = entry.get("data")
        return StepResult(data=data, tokens=child_st.total_tokens(),
                          cost_si=child_st.total_cost_si(), source="subflow")

    @staticmethod
    def _execute_fanout(step, payload):
        """执行动态 fan-out：items = step.fanout(payload)，并发对每个 item 调 step.fn。

        item 级 payload = 原 payload + {"item": item, "index": i, "total": n}；
        结果按 items 顺序聚合为 data 列表，tokens/cost_si 求和，source="fanout"；
        任一 item 异常即抛出（由外层重试/降级），WAITING 子项不支持（抛 RuntimeError）。
        """
        items = step.fanout(payload)
        if not isinstance(items, (list, tuple)):
            raise TypeError("Step.fanout 必须返回 list/tuple，实际 %s" % type(items).__name__)
        n = len(items)
        if n > 10000:
            raise ValueError("Step.fanout items 数量超过上限 10000：%d" % n)
        if n == 0:
            return StepResult(data=[], tokens=0, cost_si=0, source="fanout")
        if step.fanout_workers is not None:
            workers = min(step.fanout_workers, n)
        else:
            workers = min(n, max(1, os.cpu_count() or 1))

        def run_one(i, item):
            p = dict(payload)
            p["item"] = item
            p["index"] = i
            p["total"] = n
            return _call_with_timeout(step.fn, p, getattr(step, "timeout", None))

        if workers <= 1:
            outs = [run_one(i, it) for i, it in enumerate(items)]
        else:
            with ThreadPoolExecutor(max_workers=workers,
                                    thread_name_prefix="taskflow-fanout") as pool:
                futs = [pool.submit(run_one, i, it) for i, it in enumerate(items)]
                try:
                    outs = [f.result() for f in futs]
                except Exception:  # noqa: BLE001  任一 item 失败即取消排队项并交给外层重试/降级
                    for f in futs:
                        f.cancel()
                    raise
        data = []
        tokens = 0
        cost_si = 0
        ok = True
        for i, out in enumerate(outs):
            if out is WAITING:
                raise RuntimeError("Step.fanout 子项不支持 WAITING（index=%d）" % i)
            if isinstance(out, StepResult):
                data.append(out.data)
                tokens += out.tokens
                cost_si += out.cost_si
                if not out.ok:
                    ok = False
            else:
                data.append(out)
        return StepResult(data=data, tokens=tokens, cost_si=cost_si, ok=ok, source="fanout")

    def _close(self):
        """关闭 cache/trace/store 句柄并释放 workdir 锁（可重复调用；外部 scheduler 不关闭）。"""
        self._abort_event.set()
        self._stop_event_worker()
        fb = self._fallback_scheduler
        if fb is not None:
            self._fallback_scheduler = None
            try:
                fb.close()
            except Exception:  # noqa: BLE001  回退调度器关闭失败不影响收尾
                pass
        if self.cache is not None:
            self.cache.close()
        self.trace.close()
        self.store.close()

    # ---------------- 查询 ----------------
    def result_of(self, name):
        """返回指定步骤的 data；步骤不存在或未产生结果时返回 None。"""
        return (self.state.steps.get(name) or {}).get("data")

    def cost_summary(self):
        """返回任务级成本/步数/状态汇总（tokens/cost_si 从步骤实时合计）。"""
        st = self.state
        return {"tokens": st.total_tokens(), "cost_si": st.total_cost_si(),
                "steps": len(st.steps), "status": st.status}

    def metrics(self):
        """返回 JSON 可序列化指标快照：状态/计划步数/已记录与成功步数/成本/耗时/trace 汇总。"""
        st = self.state
        recorded = [e for e in (st.steps or {}).values() if isinstance(e, dict)]
        ok = sum(1 for e in recorded if e.get("ok"))
        try:
            duration = max(0.0, float(st.updated or 0) - float(st.created or 0))
        except (TypeError, ValueError):
            duration = 0.0
        return {"task_id": st.task_id, "status": st.status,
                "steps_planned": len(self.steps), "steps_recorded": len(recorded),
                "steps_ok": ok, "tokens": st.total_tokens(), "cost_si": st.total_cost_si(),
                "duration_s": round(duration, 3), "trace": self.trace.summary()}

    def metrics_prometheus(self):
        """返回 Prometheus 文本格式指标（基于 metrics() 快照）。"""
        return render_prometheus(self.metrics())


def _step_worker_main(argv=None):
    """Step(process=True) 的子进程入口：python -m taskflow.runner <in.pkl> <out.pkl>。

    只负责 unpickle (fn, payload)、调用 fn(payload) 并把结果写回 out.pkl；
    不写任务状态/事件（主进程仍是唯一写者）。WAITING 哨兵与 StepResult 会转成可跨进程数据。
    """
    argv = sys.argv[1:] if argv is None else list(argv)
    if len(argv) != 2:
        raise SystemExit("usage: python -m taskflow.runner <in.pkl> <out.pkl>")
    in_path, out_path = argv
    from taskflow.runner import StepResult as _SR, WAITING as _WAITING
    try:
        with open(in_path, "rb") as fh:
            fn, payload = pickle.load(fh)
        value = fn(payload)
        if value is _WAITING:
            res = {"ok": True, "kind": "waiting"}
        elif isinstance(value, _SR):
            res = {"ok": True, "kind": "step_result", "data": value.data, "tokens": value.tokens,
                   "cost_si": value.cost_si, "ok_flag": value.ok, "error": value.error,
                   "source": value.source}
        else:
            res = {"ok": True, "kind": "raw", "data": value}
    except BaseException as exc:  # noqa: BLE001  把异常类型/消息交回父进程重建
        res = {"ok": False, "error_type": type(exc).__name__, "error_message": str(exc)}
    try:
        with open(out_path, "wb") as fh:
            pickle.dump(res, fh, protocol=pickle.HIGHEST_PROTOCOL)
    except BaseException:
        raise SystemExit(3)


if __name__ == "__main__":
    _step_worker_main()
