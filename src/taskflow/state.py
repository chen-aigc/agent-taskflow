# -*- coding: utf-8 -*-
"""任务状态与持久化：状态文件 + 事件日志。

状态机（刻意保持极小）：
    pending ──开始──> running ──全部步骤完成──> done
                        │  ├─步骤失败且无降级──> failed
                        │  └─步骤要求人工确认──> waiting ──approve──> running
                        └─还可以从 done/failed/waiting 里 resume 继续

为什么状态要落盘而不是只放内存：
    这是「重启后接着跑」的前提。写盘用原子写（临时文件 + os.replace），
    避免进程在写一半被杀导致 state.json 损坏 —— 在漫剧管线里这个坑踩过
    （当时的症状是状态文件截断，整集要重跑）。
"""
import json
import os
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_WAITING = "waiting"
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
    created: float = field(default_factory=time.time)
    updated: float = field(default_factory=time.time)

    def to_dict(self):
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
            "created": raw.get("created", time.time()),
            "updated": raw.get("updated", time.time()),
        }
        if d["status"] not in (STATUS_PENDING, STATUS_RUNNING, STATUS_WAITING, STATUS_DONE, STATUS_FAILED):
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
        for key in ("created", "updated"):
            if isinstance(d[key], bool) or not isinstance(d[key], (int, float)):
                raise ValueError("%s 必须是数字" % key)
        return cls(**d)

    def total_tokens(self) -> int:
        return sum(int((s or {}).get("tokens") or 0) for s in self.steps.values())

    def total_cost_si(self) -> int:
        return sum(int((s or {}).get("cost_si") or 0) for s in self.steps.values())


def _atomic_write_text(path: Path, text: str) -> None:
    """原子写：同目录临时文件 + os.replace，避免写一半被中断。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=".tmp_", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


class RunStore:
    """任务状态的持久化：state.json（原子写）+ events.jsonl（追加）。"""

    def __init__(self, root):
        self.root = Path(root)
        self.state_path = self.root / "state.json"
        self.events_path = self.root / "events.jsonl"

    def load(self):
        if not self.state_path.exists():
            return None
        try:
            return TaskState.from_dict(json.loads(self.state_path.read_text(encoding="utf-8")))
        except Exception:  # noqa: BLE001  文件坏了就当没有（上层重新开始）
            return None

    def save(self, state: TaskState):
        state.updated = time.time()
        _atomic_write_text(self.state_path,
                           json.dumps(state.to_dict(), ensure_ascii=False, indent=2))

    def event(self, kind: str, **fields):
        self.root.mkdir(parents=True, exist_ok=True)
        row = {"ts": round(time.time(), 3), "event": kind, **fields}
        with self.events_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        return row

    def events(self):
        if not self.events_path.exists():
            return []
        out = []
        for line in self.events_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:  # noqa: BLE001
                continue
        return out
