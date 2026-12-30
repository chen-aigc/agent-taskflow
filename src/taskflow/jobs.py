# -*- coding: utf-8 -*-
"""Job 规格与 JobKind 注册：内置算子 + 行业自定义 native worker。

内置（Go 原生，Python 保底同语义）：
    {"kind": "primes", "n": N}                  <= N 的素数个数与总和
    {"kind": "hash", "size": S, "rounds": R}    FNV-1a 64（字节模式 (i*31+7)&0xff）
    {"kind": "sleep", "ms": M}                  等待（并发/调度测试）

自定义（代码级注册，受信配置；不是运行期插件/不受信输入）：
    register_job_kind(name, normalize, argv, max_output=1MiB)
      · normalize(job: dict) -> dict：校验白名单字段（多余字段丢弃/报错），返回含 kind 的规范字段
      · argv(spec: dict) -> list[str]：把规范字段拼成外部 worker 的命令行（argv[0] 为可执行文件）
    外部 worker 契约（任何语言：C++ / CUDA / HIP / Rust / …）：
      · 由 Go 调度池或 Python 保底直接启动（不经 shell、不拼字符串）
      · stdout 只输出**一行 JSON** 作为该 job 的结果（退出码 0）；错误写 stderr 并以非 0 退出
      · 硬超时（Step.timeout 或调度器 job_timeout_ms）到点杀进程；stdout 有上限（默认 1MiB，
        可配到 64MiB）、stderr 上限 64KiB，超限即失败——避免输出洪泛
      · 参数校验在 Python 的 normalize 里做；argv 里只允许放规范化后的字段（不要直接拼不可信输入）

JobKind 是进程级注册表；同一 workdir 的 key 只包含规范化后的 job 字段（含 kind），不含引擎/二进制路径，
所以在 Go 池与 Python 保底之间可互相续跑；注册本身属于受信代码（和业务代码同级信任）。
"""
import json
import threading
from pathlib import Path

# 与 hybrid/go_scheduler/main.go 中的内置校验保持一致
PRIMES_MAX = 200_000_000
HASH_SIZE_MAX = 50_000_000
HASH_ROUNDS_MAX = 100_000
SLEEP_MS_MAX = 3_600_000
JOB_KINDS = ("primes", "hash", "sleep")
BUILTIN_KINDS = JOB_KINDS
NATIVE_MAX_OUTPUT_DEFAULT = 1 << 20       # 1 MiB
NATIVE_MAX_OUTPUT_CAP = 64 << 20          # 64 MiB
NATIVE_STDERR_CAP = 64 << 10              # 64 KiB


def _int_field(job, name, lo, hi):
    if name not in job:
        raise ValueError("job 缺少字段 %r" % name)
    value = job[name]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("job.%s 必须是整数：%r" % (name, value))
    if value < lo or value > hi:
        raise ValueError("job.%s 超出范围 [%d, %d]：%r" % (name, lo, hi, value))
    return value


class JobKind:
    """一个代码级注册的自定义 job kind（外部 native worker）。"""

    __slots__ = ("name", "normalize", "argv", "max_output")

    def __init__(self, name, normalize, argv, max_output=NATIVE_MAX_OUTPUT_DEFAULT):
        self.name = name
        self.normalize = normalize
        self.argv = argv
        self.max_output = int(max_output)

    def __repr__(self):
        return "JobKind(%r)" % (self.name,)


_registry = {}
_lock = threading.Lock()


def register_job_kind(name, normalize, argv, max_output=NATIVE_MAX_OUTPUT_DEFAULT):
    """注册自定义 job kind（进程级，受信代码；同名重复注册会覆盖）。

    · name 不能与内置 primes/hash/sleep 重名
    · normalize(job) 必须返回 dict；缺 kind 时自动补 kind=name
    · argv(spec) 必须返回非空字符串列表（argv[0] 为可执行文件）
    · max_output ∈ [1024, 64MiB]
    """
    if not isinstance(name, str) or not name.strip():
        raise ValueError("job kind 名称必须是非空字符串：%r" % (name,))
    if name in BUILTIN_KINDS:
        raise ValueError("job kind %r 是内置算子，不能覆盖（内置：%s）"
                         % (name, " / ".join(BUILTIN_KINDS)))
    if not callable(normalize) or not callable(argv):
        raise TypeError("normalize 与 argv 都必须是可调用对象")
    if (isinstance(max_output, bool) or not isinstance(max_output, int)
            or not (1024 <= max_output <= NATIVE_MAX_OUTPUT_CAP)):
        raise ValueError("max_output 必须是 [1024, %d] 的整数" % NATIVE_MAX_OUTPUT_CAP)
    kind = JobKind(name, normalize, argv, max_output)
    with _lock:
        _registry[name] = kind
    return kind


def unregister_job_kind(name):
    with _lock:
        return _registry.pop(name, None) is not None


def get_job_kind(name):
    with _lock:
        return _registry.get(name)


def list_job_kinds():
    with _lock:
        return sorted(_registry)


def normalize_job(job):
    """校验并返回规范化的 job 规格（内置三件套 + 已注册的自定义 kind）。"""
    if not isinstance(job, dict):
        raise ValueError("Step.job 必须是 dict：%r" % (job,))
    kind = job.get("kind")
    if kind == "primes":
        return {"kind": "primes", "n": _int_field(job, "n", 2, PRIMES_MAX)}
    if kind == "hash":
        return {"kind": "hash",
                "size": _int_field(job, "size", 1, HASH_SIZE_MAX),
                "rounds": _int_field(job, "rounds", 1, HASH_ROUNDS_MAX)}
    if kind == "sleep":
        return {"kind": "sleep", "ms": _int_field(job, "ms", 0, SLEEP_MS_MAX)}
    reg = get_job_kind(kind) if isinstance(kind, str) else None
    if reg is None:
        registered = list_job_kinds()
        hint = ("；已注册自定义 kind：%s" % ", ".join(registered)) if registered else ""
        raise ValueError("不支持的 job kind：%r（内置：primes / hash / sleep；自定义需 register_job_kind 注册%s）"
                         % (kind, hint))
    spec = reg.normalize(dict(job))
    if not isinstance(spec, dict):
        raise ValueError("job kind %r 的 normalize 必须返回 dict：%r" % (kind, spec))
    spec = dict(spec)
    spec.setdefault("kind", kind)
    if spec.get("kind") != kind:
        raise ValueError("job kind %r 的 normalize 返回了不同的 kind：%r" % (kind, spec.get("kind")))
    try:
        json.dumps(spec, ensure_ascii=False).encode("utf-8")
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValueError("job kind %r 的规范字段必须可 JSON 序列化：%s" % (kind, exc)) from exc
    return spec


def job_to_wire(job, timeout_ms=600_000):
    """把规范化 job 变成调度器 wire：(kind, spec)。

    内置 kind → {"n"/"size"/"rounds"/"ms", "timeout_ms"}
    自定义 kind → {"argv": [...], "timeout_ms", "max_output"}（native worker 由 Go/Python 调度器直接启动）
    """
    job = normalize_job(job)
    kind = job["kind"]
    if kind == "primes":
        spec = {"n": job["n"], "timeout_ms": int(timeout_ms)}
    elif kind == "hash":
        spec = {"size": job["size"], "rounds": job["rounds"], "timeout_ms": int(timeout_ms)}
    elif kind == "sleep":
        spec = {"ms": job["ms"], "timeout_ms": int(timeout_ms)}
    else:
        reg = get_job_kind(kind)
        if reg is None:
            raise ValueError("job kind %r 未注册" % (kind,))
        try:
            argv = reg.argv(dict(job))
        except Exception as exc:  # noqa: BLE001  自定义 builder 的异常统一成校验错误
            raise ValueError("job kind %r 的 argv 构造失败：%s" % (kind, exc)) from exc
        if not isinstance(argv, (list, tuple)) or not argv or not all(isinstance(a, str) for a in argv):
            raise ValueError("job kind %r 的 argv 必须是非空字符串列表：%r" % (kind, argv))
        argv = list(argv)
        if any("\x00" in a for a in argv):
            raise ValueError("job kind %r 的 argv 不能包含 NUL" % (kind,))
        if not Path(argv[0]).is_file():
            raise ValueError("native worker 不存在：%s（job kind %r）" % (argv[0], kind))
        spec = {"argv": argv, "timeout_ms": int(timeout_ms), "max_output": reg.max_output}
    return kind, spec
