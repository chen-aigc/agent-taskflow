# -*- coding: utf-8 -*-
"""Job 规格与 JobKind 注册：内置算子 + 行业自定义 native worker（一次性 / 常驻）。

内置（Go 原生，Python 保底同语义）：
    {"kind": "primes", "n": N}                  <= N 的素数个数与总和
    {"kind": "hash", "size": S, "rounds": R}    FNV-1a 64（字节模式 (i*31+7)&0xff）
    {"kind": "sleep", "ms": M}                  等待（并发/调度测试）

自定义（代码级注册，受信配置；不是运行期插件/不受信输入）：
    register_job_kind(name, normalize, argv, max_output=1MiB)                      # 一次性（oneshot）
    register_job_kind(name, normalize, worker=..., worker_args=(), mode="daemon")  # 常驻（daemon）

  · normalize(job: dict) -> dict：校验白名单字段，返回含 kind 的规范字段
  · 一次性模式 argv(spec) -> list[str]：每个 job 启动一次 worker；stdout 一行 JSON 作为结果
  · 常驻模式 worker/worker_args：worker 只启动一次，协议为 JSON Lines：
        启动 → 打印 {"op":"ready"}
        请求 → {"op":"run","id":"<job id>","spec":{...规范字段...}}
        进度（可选）→ {"op":"progress","id":"<job id>","data":<任意 JSON>}（0..N 条，随后仍须一条 result）
        响应 → {"op":"result","id":"<job id>","ok":true,"data":<任意 JSON>} 或 ok=false,error=...
        关闭 → {"op":"shutdown"}
    同一 worker 顺序处理多个 job（模型/显存初始化只做一次），Go 池与 Python 保底都维护热池。
    worker 可以是可执行文件路径，也可以是命令前缀列表（如 [sys.executable, "worker.py"]）。
  · env：注入 worker 进程的环境变量（如 CUDA_VISIBLE_DEVICES / OMP_NUM_THREADS）
  · version / worker 指纹：显式 version 或 worker 二进制 sha256 前 16 位自动进入 job key
      （同 job 字段但 worker 版本/权重变了 → key 变 → 重跑/缓存失效；不设 version 且无 worker → 不进 key）
  · max_output：worker 输出（一次性 stdout / 常驻响应行）字节上限，默认 1MiB，可配到 64MiB；
    stderr 上限 64KiB；硬超时（Step.timeout 或调度器 job_timeout_ms）到点杀进程树（含孙进程）
"""
import hashlib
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
NATIVE_STARTUP_TIMEOUT_MS_DEFAULT = 30_000
NATIVE_STARTUP_TIMEOUT_MS_CAP = 3_600_000
NATIVE_MODES = ("oneshot", "daemon")


def _int_field(job, name, lo, hi):
    """校验 job 的整数字段：拒绝 bool、非整数、越界并返回 int。"""
    if name not in job:
        raise ValueError("job 缺少字段 %r" % name)
    value = job[name]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("job.%s 必须是整数：%r" % (name, value))
    if value < lo or value > hi:
        raise ValueError("job.%s 超出范围 [%d, %d]：%r" % (name, lo, hi, value))
    return value


def file_fingerprint(path):
    """worker 二进制内容指纹（sha256 前 16 位）；文件不存在抛 FileNotFoundError。"""
    p = Path(str(path))
    if not p.is_file():
        raise FileNotFoundError("native worker 不存在：%s" % p)
    h = hashlib.sha256()
    with p.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()[:16]


def worker_identity(prefix):
    """命令前缀（worker/worker_args 之前的部分）的指纹：现存文件内容 + 路径字符串一起 hash。"""
    h = hashlib.sha256()
    for part in prefix:
        h.update(b"\x00")
        h.update(str(part).encode("utf-8", "surrogateescape"))
        p = Path(str(part))
        if p.is_file():
            h.update(b"\x01")
            h.update(file_fingerprint(str(p)).encode("ascii"))
    return h.hexdigest()[:16]


def _worker_prefix(worker):
    """把 worker 规范成非空字符串列表（可执行文件 + 可选前缀参数）；worker[0] 必须存在。"""
    if isinstance(worker, str):
        parts = [worker]
    elif isinstance(worker, (list, tuple)) and worker and all(isinstance(x, str) and x for x in worker):
        parts = list(worker)
    else:
        raise ValueError("worker 必须是可执行文件路径或非空字符串列表：%r" % (worker,))
    if not Path(parts[0]).is_file():
        raise FileNotFoundError("native worker 不存在：%s" % parts[0])
    return parts


class JobKind:
    """一个代码级注册的自定义 job kind（一次性或常驻 native worker）。"""

    __slots__ = ("name", "normalize", "argv", "worker", "worker_args", "mode", "env",
                 "identity", "max_output", "startup_timeout_ms")

    def __init__(self, name, normalize, argv=None, worker=None, worker_args=(), mode="oneshot",
                 env=None, identity=None, max_output=NATIVE_MAX_OUTPUT_DEFAULT,
                 startup_timeout_ms=NATIVE_STARTUP_TIMEOUT_MS_DEFAULT):
        self.name = name
        self.normalize = normalize
        self.argv = argv
        self.worker = worker
        self.worker_args = tuple(worker_args or ())
        self.mode = mode
        self.env = dict(env or {})
        self.identity = identity
        self.max_output = int(max_output)
        self.startup_timeout_ms = int(startup_timeout_ms)

    def __repr__(self):
        return "JobKind(%r, mode=%r, identity=%r)" % (self.name, self.mode, self.identity)


_registry = {}
_lock = threading.Lock()


def register_job_kind(name, normalize, argv=None, max_output=NATIVE_MAX_OUTPUT_DEFAULT, *,
                      worker=None, worker_args=(), mode=None, env=None, version=None,
                      startup_timeout_ms=NATIVE_STARTUP_TIMEOUT_MS_DEFAULT):
    """注册自定义 job kind（进程级，受信代码；同名重复注册会覆盖）。

    · name 不能与内置 primes/hash/sleep 重名
    · normalize(job) 必须返回 dict；缺 kind 时自动补 kind=name
    · 一次性模式：argv(spec) -> 非空字符串列表（argv[0] 为可执行文件，需存在）
    · 常驻模式：worker 为可执行文件路径（需存在），worker_args 为启动参数；协议见模块 docstring
    · env：额外环境变量（如 CUDA_VISIBLE_DEVICES）；version：显式 worker 版本；
      worker 二进制 sha256 前 16 位自动作为指纹（有 worker 且未给 version 时）
    · max_output ∈ [1024, 64MiB]；startup_timeout_ms ∈ [100, 3600000]
    """
    if not isinstance(name, str) or not name.strip():
        raise ValueError("job kind 名称必须是非空字符串：%r" % (name,))
    if name in BUILTIN_KINDS:
        raise ValueError("job kind %r 是内置算子，不能覆盖（内置：%s）"
                         % (name, " / ".join(BUILTIN_KINDS)))
    if not callable(normalize):
        raise TypeError("normalize 必须是可调用对象")
    if mode is None:
        mode = "daemon" if (worker is not None and argv is None) else "oneshot"
    if mode not in NATIVE_MODES:
        raise ValueError("mode 必须是 %s 之一：%r" % (NATIVE_MODES, mode))
    if (isinstance(max_output, bool) or not isinstance(max_output, int)
            or not (1024 <= max_output <= NATIVE_MAX_OUTPUT_CAP)):
        raise ValueError("max_output 必须是 [1024, %d] 的整数" % NATIVE_MAX_OUTPUT_CAP)
    if (isinstance(startup_timeout_ms, bool) or not isinstance(startup_timeout_ms, int)
            or not (100 <= startup_timeout_ms <= NATIVE_STARTUP_TIMEOUT_MS_CAP)):
        raise ValueError("startup_timeout_ms 必须是 [100, %d] 的整数" % NATIVE_STARTUP_TIMEOUT_MS_CAP)
    if env is not None:
        if not isinstance(env, dict) or any(not isinstance(k, str) or not k or not isinstance(v, str)
                                            for k, v in env.items()):
            raise ValueError("env 必须是 {str: str} 的 dict：%r" % (env,))
    if version is not None and (not isinstance(version, str) or not version.strip()):
        raise ValueError("version 必须是非空字符串或 None：%r" % (version,))

    if mode == "daemon":
        if argv is not None:
            raise ValueError("daemon 模式使用 worker/worker_args，不接受 argv 构造器")
        if worker is None:
            raise ValueError("daemon 模式需要 worker（可执行文件路径）")
        if isinstance(worker_args, str) or not all(isinstance(a, str) for a in worker_args):
            raise ValueError("worker_args 必须是字符串序列：%r" % (worker_args,))
        prefix = _worker_prefix(worker)
        worker = prefix
        worker_args = tuple(worker_args)
    else:
        if not callable(argv):
            raise TypeError("oneshot 模式需要可调用的 argv 构造器")
        prefix = None
        if worker is not None:
            prefix = _worker_prefix(worker)
            worker = prefix
        worker_args = ()

    if version is not None:
        identity = "version:" + version
    elif worker is not None:
        identity = "sha256:" + worker_identity(worker)
    else:
        identity = None

    kind = JobKind(name=name, normalize=normalize, argv=argv, worker=worker,
                   worker_args=worker_args, mode=mode, env=env, identity=identity,
                   max_output=max_output, startup_timeout_ms=startup_timeout_ms)
    with _lock:
        _registry[name] = kind
    return kind


def unregister_job_kind(name):
    """注销自定义 job kind；返回之前是否存在。"""
    with _lock:
        return _registry.pop(name, None) is not None


def get_job_kind(name):
    """按名称返回已注册的自定义 JobKind；不存在返回 None（内置不走注册表）。"""
    with _lock:
        return _registry.get(name)


def list_job_kinds():
    """返回已注册自定义 job kind 的排序名称列表。"""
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


def job_key_extra(job):
    """job 步骤 key 的额外字段：自定义 kind 的 worker 身份（显式 version 或二进制指纹）。

    返回 dict（如 {"native_identity": "sha256:..."}）或 None（内置 / 未设身份的旧式自定义 kind）。
    身份进入 key 后：换 worker 二进制或 version → key 变 → 重新执行 / 缓存失效；
    身份相同的复跑仍幂等跳过。Step.version 仍然可用（两者都进 key）。
    """
    kind = job.get("kind") if isinstance(job, dict) else None
    reg = get_job_kind(kind) if isinstance(kind, str) else None
    if reg is not None and reg.identity:
        return {"native_identity": reg.identity}
    return None


def job_to_wire(job, timeout_ms=600_000):
    """把规范化 job 变成调度器 wire：(kind, spec)。

    内置 kind → {"n"/"size"/"rounds"/"ms", "timeout_ms"}
    自定义 kind → 一次性：{"mode":"oneshot","argv":[...],"env"?, "timeout_ms","max_output"}
                 常驻：  {"mode":"daemon","spawn":[...],"request":{...},"startup_timeout_ms",
                          "env"?, "timeout_ms","max_output"}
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
        spec = {"mode": reg.mode, "timeout_ms": int(timeout_ms), "max_output": reg.max_output}
        if reg.env:
            spec["env"] = dict(reg.env)
        if reg.mode == "daemon":
            if not Path(reg.worker[0]).is_file():
                raise ValueError("native worker 不存在：%s（job kind %r）" % (reg.worker[0], kind))
            spec["spawn"] = list(reg.worker) + list(reg.worker_args)
            spec["request"] = dict(job)
            spec["startup_timeout_ms"] = reg.startup_timeout_ms
        else:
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
            spec["argv"] = argv
    return kind, spec
