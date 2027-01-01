# -*- coding: utf-8 -*-
"""任务状态与持久化：状态文件 + 事件日志。

状态机（刻意保持极小）：
    pending ──开始──> running ──全部步骤完成──> done
                        │  ├─步骤失败且无降级──> failed
                        │  └─步骤要求人工确认──> waiting ──approve──> running
                        │  └─pause 请求（在途收尾后）──> paused ──run()──> running
                        └─还可以从 done/failed/waiting/paused 里 resume 继续

为什么状态要落盘而不是只放内存：
    这是「重启后接着跑」的前提。写盘用原子写（临时文件 + os.replace），
    避免进程在写一半被杀导致 state.json 损坏 —— 在漫剧管线里这个坑踩过
    （当时的症状是状态文件截断，整集要重跑）。
"""
import json
import os
import tempfile
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_WAITING = "waiting"
STATUS_PAUSED = "paused"
STATUS_DONE = "done"
STATUS_FAILED = "failed"


@dataclass
class StepState:
    """单步的状态：输入指纹、是否成功、结果、成本。"""

    key: str = ""
    ok: bool = False
    data: object = None
    attempts: int = 0
    tokens: int = 0
    cost_si: int = 0
    error: str = ""
    ts: float = 0.0
    source: str = ""         # llm / cache / fallback / manual


@dataclass
class TaskState:
    """一次任务的整体状态。"""

    task_id: str = ""
    status: str = STATUS_PENDING
    cursor: int = 0                       # 当前执行到第几步
    steps: dict = field(default_factory=dict)   # name -> StepState(as dict)
    waiting_step: str = ""                # 人工确认卡在哪一步
    approved_step: str = ""               # 刚被人工批准、还在等它执行完的那一步（批准只对这一生效）
    waiting_input: dict = field(default_factory=dict)
    tokens: int = 0
    cost_si: int = 0
    error: str = ""
    # 1 = 旧格式（步骤数据内联在 state.json、key 每次对全部 prior 做 JSON 指纹）；2 = 优化格式
    key_scheme: int = 2
    created: float = field(default_factory=time.time)
    updated: float = field(default_factory=time.time)

    def to_dict(self):
        """转为可 JSON 序列化的 dict（用于旧格式/内联步骤状态）。"""
        return asdict(self)

    @classmethod
    def from_dict(cls, raw):
        """从 JSON 对象恢复 TaskState；形状/类型不合法抛 ValueError（RunStore.load 会当作没有状态）。

        2026-12-30：之前只挡 JSON 解析错误，合法 JSON 但 cursor 是字符串 / steps 是列表
        会让 Runner.run() 抛 TypeError/AttributeError。现在做字段校验，未知字段忽略（向后兼容）。
        """
        if not isinstance(raw, dict):
            raise ValueError("state 必须是 JSON 对象")
        d = {
            "task_id": raw.get("task_id", ""),
            "status": raw.get("status", STATUS_PENDING),
            "cursor": raw.get("cursor", 0),
            "steps": raw.get("steps", {}),
            "waiting_step": raw.get("waiting_step", ""),
            "approved_step": raw.get("approved_step", ""),
            "waiting_input": raw.get("waiting_input", {}),
            "tokens": raw.get("tokens", 0),
            "cost_si": raw.get("cost_si", 0),
            "error": raw.get("error", ""),
            # 旧任务文件没有这个字段 → 1（沿用旧 key 算法与内联格式，升级不强制重跑）
            "key_scheme": raw.get("key_scheme", 1),
            "created": raw.get("created", time.time()),
            "updated": raw.get("updated", time.time()),
        }
        if d["status"] not in (STATUS_PENDING, STATUS_RUNNING, STATUS_WAITING, STATUS_PAUSED, STATUS_DONE, STATUS_FAILED):
            raise ValueError("未知任务状态：%r" % (d["status"],))
        if isinstance(d["cursor"], bool) or not isinstance(d["cursor"], int) or d["cursor"] < 0:
            raise ValueError("cursor 必须是非负整数")
        if not isinstance(d["steps"], dict) or not all(isinstance(v, dict) for v in d["steps"].values()):
            raise ValueError("steps 必须是 {步骤名: 步骤状态对象}")
        for key in ("task_id", "waiting_step", "approved_step", "error"):
            if not isinstance(d[key], str):
                raise ValueError("%s 必须是字符串" % key)
        if not isinstance(d["waiting_input"], dict):
            raise ValueError("waiting_input 必须是对象")
        for key in ("tokens", "cost_si"):
            if isinstance(d[key], bool) or not isinstance(d[key], int):
                raise ValueError("%s 必须是整数" % key)
        if isinstance(d["key_scheme"], bool) or not isinstance(d["key_scheme"], int) or d["key_scheme"] < 1:
            raise ValueError("key_scheme 必须是正整数")
        for key in ("created", "updated"):
            if isinstance(d[key], bool) or not isinstance(d[key], (int, float)):
                raise ValueError("%s 必须是数字" % key)
        return cls(**d)

    def _sum_step_field(self, field):
        """汇总步骤成本字段；损坏条目的非数值按 0 跳过（不能因一条坏记录让任务收尾崩溃）。"""
        total = 0
        for entry in (self.steps or {}).values():
            if not isinstance(entry, dict):
                continue
            try:
                total += int(entry.get(field) or 0)
            except (TypeError, ValueError):
                continue
        return total

    def total_tokens(self) -> int:
        """汇总各步骤记录的 tokens（步骤字段是成本权威记录）。"""
        return self._sum_step_field("tokens")

    def total_cost_si(self) -> int:
        """汇总各步骤记录的 cost_si（单位 10^-6 元）。"""
        return self._sum_step_field("cost_si")


def _atomic_write_lines(path: Path, lines, fsync: bool = True) -> None:
    """流式原子写：逐行写入临时文件 + flush/可选 fsync + os.replace。

    不把全部内容拼成一个内存字符串，压缩大 journal 时内存峰值只有单行大小。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=".tmp_", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            for line in lines:
                fh.write(line)
            fh.flush()
            if fsync:
                os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


def _atomic_write_text(path: Path, text: str, fsync: bool = True) -> None:
    """原子写单段文本（state.json 很小，直接用这个）。

    fsync=True（默认）额外落盘，防掉电/OS 崩溃；fsync=False 只用原子替换，
    防进程被杀（页缓存仍在），更快但掉电可能丢最后若干步（下次重跑，不会写坏）。
    """
    _atomic_write_lines(path, [text], fsync=fsync)


class RunStore:
    """任务状态的持久化：state.json（原子写）+ events.jsonl（追加）。"""

    def __init__(self, root, fsync=True):
        self.root = Path(root)
        self.state_path = self.root / "state.json"
        self.backup_path = self.root / "state.json.bak"
        self.events_path = self.root / "events.jsonl"
        self.steps_log_path = self.root / "steps.jsonl"
        self.fsync = bool(fsync)
        self._steps_fh = None
        self._events_fh = None
        self._lock_fh = None
        self._io_lock = threading.Lock()   # 并行模式下 event/append 可能从不同线程调用
        self.lock_path = self.root / ".lock"
        self.cancel_path = self.root / ".cancel"
        self.pause_path = self.root / ".pause"

    # ---- 单写者锁：同一 workdir 同时只允许一个 Runner 在跑 ----
    def acquire_lock(self, timeout=0.0):
        """获取 workdir 独占锁；被占用时抛 RuntimeError（不再静默丢行）。

        用 OS 文件锁（Windows msvcrt / POSIX flock）：进程崩溃时由操作系统自动释放，
        不会留下“死锁文件”导致任务永远无法恢复。
        timeout=0 立即失败；>0 则最多等待 timeout 秒（每 50ms 重试一次）。
        """
        if self._lock_fh is not None:
            return
        self.root.mkdir(parents=True, exist_ok=True)
        deadline = time.time() + max(0.0, float(timeout or 0.0))
        fh = self.lock_path.open("a+b")
        while True:
            try:
                if os.name == "nt":
                    import msvcrt
                    fh.seek(0)
                    msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                self._lock_fh = fh
                return
            except OSError:
                if time.time() >= deadline:
                    fh.close()
                    raise RuntimeError("任务目录正在被另一个 Runner 占用：%s" % self.root)
                time.sleep(0.05)

    def release_lock(self):
        """释放 workdir 独占锁并关闭锁句柄（幂等；进程崩溃时由 OS 释放）。"""
        fh = self._lock_fh
        if fh is None:
            return
        self._lock_fh = None
        try:
            if os.name == "nt":
                import msvcrt
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                fh.close()
            except OSError:
                pass

    # ---- 跨进程取消请求：CLI cancel 在锁被占用时写 .cancel，Runner 在步骤间/调度循环检查 ----
    def request_cancel(self, note=""):
        """原子写入取消请求文件（不要求持有 workdir 锁）；返回写入的请求内容。"""
        self.root.mkdir(parents=True, exist_ok=True)
        payload = {"ts": time.time(), "note": str(note or "")}
        _atomic_write_text(self.cancel_path, json.dumps(payload, ensure_ascii=False), fsync=self.fsync)
        return payload

    def cancel_requested(self):
        """读取取消请求的 note；没有请求返回 None，文件存在但损坏按空 note 的请求处理。"""
        if not self.cancel_path.exists():
            return None
        try:
            raw = json.loads(self.cancel_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return str(raw.get("note") or "")
        except Exception:  # noqa: BLE001  坏文件按存在取消请求处理
            pass
        return ""

    def clear_cancel(self):
        """删除取消请求文件（幂等；不存在或删除失败都不抛）。"""
        try:
            self.cancel_path.unlink()
        except OSError:
            pass

    # ---- 跨进程暂停请求：CLI pause 在锁被占用时写 .pause，Runner 在步骤间/调度循环检查 ----
    def request_pause(self, note=""):
        """原子写入暂停请求文件（不要求持有 workdir 锁）；返回写入的请求内容。"""
        self.root.mkdir(parents=True, exist_ok=True)
        payload = {"ts": time.time(), "note": str(note or "")}
        _atomic_write_text(self.pause_path, json.dumps(payload, ensure_ascii=False), fsync=self.fsync)
        return payload

    def pause_requested(self):
        """读取暂停请求的 note；没有请求返回 None，文件存在但损坏按空 note 的请求处理。"""
        if not self.pause_path.exists():
            return None
        try:
            raw = json.loads(self.pause_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return str(raw.get("note") or "")
        except Exception:  # noqa: BLE001  坏文件按存在暂停请求处理
            pass
        return ""

    def clear_pause(self):
        """删除暂停请求文件（幂等；不存在或删除失败都不抛）。"""
        try:
            self.pause_path.unlink()
        except OSError:
            pass

    # ---- 文件句柄复用（每个 Runner 生命周期内只 open 一次，减少每步 open/close 开销）----
    def _ensure_steps_fh(self):
        """惰性打开并复用 steps.jsonl 追加句柄。"""
        if self._steps_fh is None:
            self.root.mkdir(parents=True, exist_ok=True)
            self._steps_fh = self.steps_log_path.open("a", encoding="utf-8")
        return self._steps_fh

    def _ensure_events_fh(self):
        """惰性打开并复用 events.jsonl 追加句柄。"""
        if self._events_fh is None:
            self.root.mkdir(parents=True, exist_ok=True)
            self._events_fh = self.events_path.open("a", encoding="utf-8")
        return self._events_fh

    def _close_steps_fh(self):
        """关闭 journal 句柄并重置缓存引用（可重复调用）。"""
        if self._steps_fh is not None:
            try:
                self._steps_fh.close()
            finally:
                self._steps_fh = None

    def _close_events_fh(self):
        """关闭 events 句柄并重置缓存引用（可重复调用）。"""
        if self._events_fh is not None:
            try:
                self._events_fh.close()
            finally:
                self._events_fh = None

    def close(self):
        """关闭事件/journal 文件句柄（Runner 结束时调用；可重复调用）。"""
        self._close_steps_fh()
        self._close_events_fh()
        self.release_lock()

    # ---- 优化格式（key_scheme=2）----
    # 追加式 journal：每完成一步往 steps.jsonl 追加一行 {"name":步骤, "state":{...data...}}；
    # 单步写入 O(该步数据量)、只追加不重写；state.json 只放任务级小字段，
    # 只在 run 开始 / WAIT / failed / approve / done 等状态切换时写，不再每步重写全量状态。
    # 崩溃恢复：state.json 原子写；journal 尾部半行在重放时跳过；Runner 从 0 重扫，
    # 已落 journal 且 key 一致的步骤幂等跳过。
    def append_step(self, name, entry, data_text=None):
        """追加一步结果；同一 name 多次追加以最后一行为准（重跑覆盖语义）。

        data_text：调用方已用 json.dumps(entry["data"], sort_keys) 序列化好的文本，
        直接拼进 journal 行，避免把大结果再 dumps 一遍（格式仍是 {"name","state":{...,"data":...}}）。
        """
        meta = {k: v for k, v in entry.items() if k not in ("data", "_journaled")}
        if data_text is None:
            row = {"name": name, "state": {**meta, "data": entry.get("data")}}
            line = json.dumps(row, ensure_ascii=False) + "\n"
        else:
            meta_json = json.dumps(meta, ensure_ascii=False)
            body = meta_json[:-1] + (', "data": ' if len(meta_json) > 2 else '"data": ') + data_text + "}"
            line = '{"name": %s, "state": %s}\n' % (json.dumps(name, ensure_ascii=False), body)
        with self._io_lock:
            fh = self._ensure_steps_fh()
            fh.write(line)
            fh.flush()
            if self.fsync:
                os.fsync(fh.fileno())
        entry["_journaled"] = True
        return None

    def _replay_steps(self):
        """重放 journal 得到 {步骤名: 最新状态}；损坏/半行跳过。"""
        if not self.steps_log_path.exists():
            return {}
        steps = {}
        # 二进制逐行读 + 每行单独 decode：某行含非法 UTF-8 时只跳过该行，
        # 而不是让整份 journal 读取失败（否则一条坏字节就会让全部已完成步骤重跑）。
        with self.steps_log_path.open("rb") as fh:
            for raw in fh:             # 逐行流式读，不把整份 journal 读成一个大字符串
                try:
                    line = raw.decode("utf-8").strip()
                except UnicodeDecodeError:
                    continue
                if not line:
                    continue
                try:
                    row = json.loads(line)
                    name, state = row.get("name"), row.get("state")
                    if not isinstance(name, str) or not isinstance(state, dict):
                        continue
                except Exception:  # noqa: BLE001  尾部半行/坏行跳过
                    continue
                steps[name] = state
        for entry in steps.values():
            entry["_journaled"] = True
        return steps

    def compact(self, state=None):
        """压缩 journal：每个步骤只保留最新一行（原子重写）。

        - Runner 在任务 DONE 时自动调用，因此「改输入反复重跑」的磁盘增长会被收尾压回最小；
        - 也可以手动调用：`RunStore(workdir).compact()`（不传 state 时按 journal 最后一行去重）。
        - 只压缩 journal，不动 state.json / events.jsonl；单写者前提下使用。
        - 若 journal 里每个步骤本来就只有一行（刚跑完一次/幂等复跑），直接跳过重写（compacted=False），
          所以「大结果 + 反复幂等复跑」不会每次 DONE 都重写整份数据。
        返回 {"steps": 保留步数, "before": 原字节数, "after": 压缩后字节数, "compacted": 是否重写}。
        """
        self._close_steps_fh()      # 重写前先关句柄，避免旧句柄指向被替换的旧文件
        before = self.steps_log_path.stat().st_size if self.steps_log_path.exists() else 0
        if state is not None and getattr(state, "key_scheme", 1) == 2:
            entries = {}
            for name, entry in (state.steps or {}).items():
                if isinstance(entry, dict):
                    entries[name] = {k: v for k, v in entry.items() if k != "_journaled"}
        else:
            entries = {name: {k: v for k, v in e.items() if k != "_journaled"}
                       for name, e in self._replay_steps().items()}
        lines_count = None
        if self.steps_log_path.exists():
            with self.steps_log_path.open("rb") as fh:
                lines_count = sum(1 for _ in fh)
        if lines_count == len(entries):
            # 已经是一步一行（没有重复行），无需重写——省掉大结果的重复落盘
            return {"steps": len(entries), "before": before, "after": before, "compacted": False}
        # 逐行流式写临时文件，避免把整份 journal 拼成内存大字符串
        _atomic_write_lines(
            self.steps_log_path,
            (json.dumps({"name": name, "state": entry}, ensure_ascii=False) + "\n"
             for name, entry in entries.items()),
            fsync=self.fsync,
        )
        after = self.steps_log_path.stat().st_size if self.steps_log_path.exists() else 0
        return {"steps": len(entries), "before": before, "after": after, "compacted": True}

    def _read_state_file(self, path):
        """读取并校验一个状态文件；key_scheme=2 时用 journal 重放出的步骤覆盖 steps。"""
        st = TaskState.from_dict(json.loads(path.read_text(encoding="utf-8")))
        if st.key_scheme == 2:
            st.steps = self._replay_steps()
        return st

    def load(self):
        """恢复 TaskState。

        - state.json 合法：读取任务级字段；key_scheme=2 时用 steps.jsonl 重放出的步骤覆盖 steps。
        - state.json 缺失/损坏/类型非法：尝试 state.json.bak（最近成功保存的副本）恢复任务级字段，
          并同样以 journal 覆盖 steps。
        - 两者皆不可用：退回只从 journal 重放（只恢复步骤；任务级字段不恢复）。
        - 既无合法 state/备份 也无有效 journal 行：返回 None（Runner 当作新任务）。
        """
        for path in (self.state_path, self.backup_path):
            if not path.exists():
                continue
            try:
                return self._read_state_file(path)
            except Exception:  # noqa: BLE001  坏文件继续尝试下一份副本/journal
                continue
        return self._load_from_journal()

    def _load_from_journal(self):
        """state.json 缺失/损坏时的兜底：从 steps.jsonl 重放出已完成步骤。

        只信任 journal 里每条步骤的 state（坏行/半行跳过）；任务级字段无法恢复，返回
        key_scheme=2、status=pending 的状态。Runner 重扫时按 key 跳过这些已完成步骤
        （避免重复执行/重复扣费），再补跑未完成步骤；tokens/cost_si 从步骤条目汇总用于展示。
        """
        try:
            steps = self._replay_steps()
        except Exception:  # noqa: BLE001
            return None
        if not steps:
            return None
        st = TaskState(task_id="", steps=steps, key_scheme=2)
        try:
            st.tokens = sum(int(e.get("tokens") or 0) for e in steps.values() if isinstance(e, dict))
            st.cost_si = sum(int(e.get("cost_si") or 0) for e in steps.values() if isinstance(e, dict))
        except Exception:  # noqa: BLE001
            pass
        return st

    def save(self, state: TaskState):
        """保存任务级状态。

        key_scheme=2：先把未落 journal 的步骤补写 journal，再把 tokens/cost_si 从步骤汇总后
        原子写 state.json（只含任务级字段，不含步骤 data），成功后同步原子写同内容到 state.json.bak。
        写失败（state 或备份）抛 OSError。
        key_scheme=1：保持旧格式（state.json 内联 steps）以兼容旧任务，同样更新 state.json.bak。
        """
        state.updated = time.time()
        if getattr(state, "key_scheme", 1) != 2:
            # 旧任务（key_scheme=1）保持原格式：内联数据、旧 key 算法，升级不强制重跑
            text = json.dumps(state.to_dict(), ensure_ascii=False, indent=2)
            _atomic_write_text(self.state_path, text, fsync=self.fsync)
            _atomic_write_text(self.backup_path, text, fsync=self.fsync)
            return
        # scheme=2 的步骤真源是 journal/内存；state.json 里的 tokens/cost_si 只是任务级汇总，
        # 每次写盘时从步骤重新合计，避免出现「步骤已记账、state 仍是 0/旧值」。
        state.tokens = state.total_tokens()
        state.cost_si = state.total_cost_si()
        # 新格式（scheme=2）：手动构造的、还没进 journal 的步骤先补写（Runner 路径已自行 append_step）
        for name, entry in list((state.steps or {}).items()):
            if isinstance(entry, dict) and not entry.get("_journaled"):
                self.append_step(name, entry)
        # state.json 只放任务级字段（< 1KB），不内联步骤数据
        payload = {
            "task_id": state.task_id, "status": state.status, "cursor": state.cursor,
            "waiting_step": state.waiting_step,
            "approved_step": state.approved_step, "waiting_input": state.waiting_input,
            "tokens": state.tokens, "cost_si": state.cost_si, "error": state.error,
            "created": state.created, "updated": state.updated, "key_scheme": 2,
        }
        text = json.dumps(payload, ensure_ascii=False, indent=2)
        _atomic_write_text(self.state_path, text, fsync=self.fsync)
        _atomic_write_text(self.backup_path, text, fsync=self.fsync)

    def event(self, kind: str, **fields):
        """追加一条事件到 events.jsonl（只 flush，不 fsync；线程内用 _io_lock 串行化）。"""
        row = {"ts": round(time.time(), 3), "event": kind, **fields}
        with self._io_lock:
            fh = self._ensure_events_fh()
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
            fh.flush()
        return row

    def events(self):
        """读取 events.jsonl 中的合法 JSON 行；坏行/非法 UTF-8 跳过。"""
        if not self.events_path.exists():
            return []
        out = []
        with self.events_path.open("rb") as fh:
            for raw in fh:
                try:
                    line = raw.decode("utf-8").strip()
                except UnicodeDecodeError:
                    continue
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                if isinstance(obj, dict):
                    out.append(obj)
        return out

    def trim_events(self, keep_last=1000):
        """只保留最近 keep_last 条事件（流式读取 + 原子重写）；长期高频任务可定期调用。

        返回 {"kept": 保留条数, "removed": 丢弃条数, "before": 原字节, "after": 新字节}。
        """
        keep_last = max(0, int(keep_last))
        if not self.events_path.exists():
            return {"kept": 0, "removed": 0, "before": 0, "after": 0}
        self._close_events_fh()        # 重写前先关句柄（下次 event 会自动重开）
        before = self.events_path.stat().st_size
        from collections import deque

        kept = deque(maxlen=keep_last) if keep_last > 0 else deque(maxlen=0)
        total = 0
        with self.events_path.open("rb") as fh:
            for raw in fh:
                try:
                    line = raw.decode("utf-8").strip()
                except UnicodeDecodeError:
                    continue       # 非法 UTF-8 行按坏行丢弃
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except Exception:  # noqa: BLE001  半行/坏 JSON 不是事件
                    continue
                if not isinstance(obj, dict):
                    continue
                total += 1
                kept.append(line)        # 滑动窗口，内存 O(keep_last)
        removed = total - len(kept)
        _atomic_write_lines(self.events_path, (r + "\n" for r in kept), fsync=self.fsync)
        after = self.events_path.stat().st_size
        return {"kept": len(kept), "removed": removed, "before": before, "after": after}
