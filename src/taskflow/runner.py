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
    · 不支持并行/DAG —— 顺序执行已经覆盖当前所有场景；要 DAG 再演进
    · 不支持跨机器调度 —— 需要时换 Temporal/Prefect，接口已隔离在 Runner 后面
    · 不做超时控制 —— 单步超时交给 LLM client / 外部任务自己处理
"""
import time

from .cache import Cache, fingerprint
from .state import (
    STATUS_DONE, STATUS_FAILED, STATUS_RUNNING, STATUS_WAITING,
    RunStore, StepState, TaskState,
)
from .trace import Trace

# 步骤要求人工确认时返回这个哨兵值
WAITING = object()


class StepResult:
    """步骤的标准返回值：业务数据 + 成本信息。

    data 必须是可 JSON 化的（会写进 state.json）；要放二进制就存路径。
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

    def __init__(self, name, fn, retries=1, fallback=None, description=""):
        self.name = name
        self.fn = fn
        self.retries = max(0, int(retries))
        self.fallback = fallback
        self.description = description

    def __repr__(self):
        return "Step(%r)" % self.name


class Runner:
    """顺序执行一组 Step，负责持久化与容错。"""

    def __init__(self, steps, workdir, task_id="task", cache_dir=None, trace_path=None,
                 context=None):
        self.steps = list(steps)
        self.store = RunStore(workdir)
        self.task_id = task_id
        self.cache = Cache(cache_dir) if cache_dir else None
        self.trace = Trace(trace_path)
        self.context = dict(context or {})
        self.state = self.store.load() or TaskState(task_id=task_id)

    # ---------------- 主流程 ----------------
    def run(self):
        """执行到完成/失败/等待人工为止，返回最终状态。"""
        st = self.state
        if st.status == STATUS_DONE:
            # 已完成的任务允许「再跑一遍」：步骤表可能变长了（新增步骤），
            # 从 0 重新扫描，已完成的步骤靠输入指纹幂等跳过，新步骤正常执行。
            st.cursor = 0
        if st.status == STATUS_WAITING:
            self.trace.log("still_waiting", task=st.task_id, step=st.waiting_step)
            return st

        st.status = STATUS_RUNNING
        st.error = ""
        self.store.save(st)
        self.store.event("run_start", task=st.task_id, cursor=st.cursor)

        while st.cursor < len(self.steps):
            step = self.steps[st.cursor]
            prev = st.steps.get(step.name) or {}
            payload = self._step_input(st, step)
            # key 只取「内容相关」的部分：人工确认标记不进 key ——
            # 否则 approve 之后前面所有步骤的 key 都会变，导致整条任务重跑。
            key = fingerprint({"step": step.name,
                               "context": payload.get("context"),
                               "prior": payload.get("prior")})

            # 幂等：同输入已成功过 → 跳过，直接复用结果
            if prev.get("ok") and prev.get("key") == key:
                st.cursor += 1
                self.store.save(st)
                self.trace.log("skip_done", step=step.name, key=key)
                continue

            try:
                result = self._execute(step, payload, key)
            except Exception as exc:  # noqa: BLE001  fallback 也没有时的最终失败
                st.status = STATUS_FAILED
                st.error = "%s: %s" % (step.name, str(exc)[:300])
                self.store.save(st)
                self.store.event("failed", task=st.task_id, step=step.name, error=st.error)
                self.trace.log("step_fail", step=step.name, error=st.error)
                self._close()
                return st

            if result is WAITING:
                st.status = STATUS_WAITING
                st.waiting_step = step.name
                st.waiting_input = payload
                self.store.save(st)
                self.store.event("wait", task=st.task_id, step=step.name)
                self.trace.log("wait", step=step.name)
                self._close()
                return st

            sr = result if isinstance(result, StepResult) else StepResult(data=result)
            st.steps[step.name] = StepState(
                key=key, ok=sr.ok, data=sr.data, attempts=sr.attempts,
                tokens=sr.tokens, cost_si=sr.cost_si, error=sr.error,
                ts=time.time(), source=sr.source).__dict__
            st.cursor += 1
            self.store.save(st)
            self.store.event("step_ok", task=st.task_id, step=step.name,
                             tokens=sr.tokens, cost_si=sr.cost_si, source=sr.source)
            self.trace.log("step_ok", step=step.name, tokens=sr.tokens,
                           source=sr.source)

        st.status = STATUS_DONE
        self.store.save(st)
        self.store.event("done", task=st.task_id,
                         tokens=st.total_tokens(), cost_si=st.total_cost_si())
        self.trace.log("done", tokens=st.total_tokens(), cost_si=st.total_cost_si())
        self._close()
        return st

    # ---------------- 人工介入 ----------------
    def approve(self, note=""):
        """人工确认：清掉 waiting，让下一次 run() 从该步继续。"""
        st = self.state
        if st.status != STATUS_WAITING:
            return False
        st.status = STATUS_RUNNING
        st.waiting_step = ""
        st.waiting_input = {**st.waiting_input, "approved": True, "note": note}
        self.store.save(st)
        self.store.event("approve", task=st.task_id, step=st.waiting_step, note=note)
        self.trace.log("approve", step=st.waiting_step, note=note)
        return True

    # ---------------- 内部 ----------------
    def _step_input(self, st, step):
        """步骤的输入：前面所有步骤的结果 + 外部 context + 人工确认标记。

        为什么要带上前面所有结果：步骤之间是靠数据传递的（上一步产出给下一步），
        输入不同就应该重新执行 —— 这也是幂等 key 的来源。
        """
        # 只取「当前步骤之前」的结果：如果拿全部步骤的结果算 key，
        # 后面步骤跑完后重扫时 key 会变，已完成步骤会被误判成「输入变了」而重跑。
        prior = {}
        for idx, s in enumerate(self.steps):
            if idx >= st.cursor:
                break
            if s.name in st.steps:
                prior[s.name] = (st.steps[s.name] or {}).get("data")
        return {"context": self.context, "prior": prior,
                "approved": bool(st.waiting_input.get("approved")),
                "note": st.waiting_input.get("note") or ""}

    def _execute(self, step, payload, key):
        """执行一次步骤：重试 → 降级；返回 StepResult / WAITING。"""
        attempts = 0
        while attempts <= step.retries:
            attempts += 1
            try:
                out = step.fn(payload)
                if out is WAITING:
                    return WAITING
                sr = out if isinstance(out, StepResult) else StepResult(data=out)
                sr.attempts = attempts
                return sr
            except Exception as exc:  # noqa: BLE001
                if attempts <= step.retries:
                    self.trace.log("retry", step=step.name, attempt=attempts,
                                   error=str(exc)[:200])
                    continue
                if step.fallback is not None:
                    self.trace.log("fallback", step=step.name, error=str(exc)[:200])
                    fb = step.fallback(payload)
                    sr = fb if isinstance(fb, StepResult) else StepResult(data=fb)
                    sr.attempts = attempts
                    return sr
                raise

    def _close(self):
        if self.cache is not None:
            self.cache.close()
        self.trace.close()

    # ---------------- 查询 ----------------
    def result_of(self, name):
        return (self.state.steps.get(name) or {}).get("data")

    def cost_summary(self):
        st = self.state
        return {"tokens": st.total_tokens(), "cost_si": st.total_cost_si(),
                "steps": len(st.steps), "status": st.status}
