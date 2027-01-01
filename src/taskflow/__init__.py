# -*- coding: utf-8 -*-
"""通用 Agent 运行时：把「多步任务 + 崩溃恢复 + 重试 + 人工介入 + 成本核算」抽成公共设施。

为什么要有这个包：
    狼人杀、漫剧管线、以后任何「多步调模型」的任务，底层要的东西是同一套：
        步骤要能重跑（幂等）、崩了要能接着跑（持久化）、失败了要能重试/降级、
        贵的一步不能白花（成本记账）、出问题要能看轨迹（trace）。
    每个业务自己实现一遍，就会出现「三种不一致的状态机」——这正是重构要避免的。

设计原则：
    · 不依赖具体业务：步骤是普通函数，输入是字典，输出任意可 JSON 化的值
    · 不依赖外部框架（不用 Temporal/LangGraph）：单机 + 文件持久化，够用且好维护
    · 每一步都落盘：宁可多写几个 KB，也不要重启后从头再跑
"""
from .cache import Cache
from .hybrid import GoScheduler, open_scheduler
from .jobs import (
    JobKind, get_job_kind, list_job_kinds, register_job_kind, unregister_job_kind,
)
from .py_scheduler import PyScheduler
from .runner import Runner, Step, StepResult, WAITING, render_prometheus
from .state import RunStore, TaskState
from .trace import Trace

__all__ = [
    "Cache",
    "GoScheduler",
    "JobKind",
    "PyScheduler",
    "get_job_kind",
    "list_job_kinds",
    "open_scheduler",
    "register_job_kind",
    "Runner",
    "RunStore",
    "Step",
    "StepResult",
    "TaskState",
    "Trace",
    "WAITING",
    "unregister_job_kind",
    "render_prometheus",
]
