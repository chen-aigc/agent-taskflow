# -*- coding: utf-8 -*-
"""通用运行时的测试：状态持久化 / 幂等跳过 / 重试 / 降级 / 人工确认 / 崩溃续跑。

为什么这些必须测：
    「重启后接着跑」是这个模块存在的唯一理由。一旦状态写坏、key 算错、
    或者跳过逻辑有 bug，表现是「重复执行/漏执行」—— 这类问题在生产里
    就是重复扣费或数据错乱，必须用测试钉死。
"""
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from taskflow import (  # noqa: E402
    Cache, RunStore, Runner, Step, StepResult, TaskState, Trace, WAITING,
)
from taskflow.state import STATUS_DONE, STATUS_FAILED, STATUS_RUNNING, STATUS_WAITING  # noqa: E402


def test_state_atomic_roundtrip(tmp_path):
    store = RunStore(tmp_path)
    st = TaskState(task_id="t1", status=STATUS_RUNNING, cursor=2)
    st.steps["a"] = {"ok": True, "data": {"x": 1}}
    store.save(st)
    loaded = store.load()
    assert loaded.task_id == "t1"
    assert loaded.steps["a"]["data"] == {"x": 1}
    # 坏文件不应抛异常（当作没有状态）
    store.state_path.write_text("{broken", encoding="utf-8")
    assert store.load() is None


def test_runner_runs_steps_in_order(tmp_path):
    calls = []

    def make(name):
        def fn(_payload):
            calls.append(name)
            return StepResult(data=name, tokens=10)
        return fn

    steps = [Step("a", make("a")), Step("b", make("b"))]
    r = Runner(steps, tmp_path)
    st = r.run()
    assert st.status == STATUS_DONE
    assert calls == ["a", "b"]
    assert st.total_tokens() == 20


def test_runner_skips_completed_steps_on_resume(tmp_path):
    calls = []

    def first(_p):
        calls.append("first")
        return StepResult(data=1)

    def second(_p):
        calls.append("second")
        return StepResult(data=2)

    steps = [Step("first", first), Step("second", second)]
    Runner(steps, tmp_path).run()
    # 第二次（同一 workdir）：两步都已完成 → 不应再执行
    calls.clear()
    st = Runner(steps, tmp_path).run()
    assert calls == []
    assert st.status == STATUS_DONE


def test_runner_retries_then_succeeds(tmp_path):
    state = {"n": 0}

    def flaky(_p):
        state["n"] += 1
        if state["n"] < 3:
            raise RuntimeError("临时失败")
        return StepResult(data="ok")

    st = Runner([Step("flaky", flaky, retries=3)], tmp_path).run()
    assert st.status == STATUS_DONE
    assert state["n"] == 3


def test_runner_falls_back_after_retries(tmp_path):
    def always_fail(_p):
        raise RuntimeError("挂了")

    def fallback(_p):
        return StepResult(data="降级结果")

    st = Runner([Step("x", always_fail, retries=1, fallback=fallback)], tmp_path).run()
    assert st.status == STATUS_DONE
    assert st.steps["x"]["data"] == "降级结果"
    assert st.steps["x"]["ok"] is True


def test_runner_fails_without_fallback(tmp_path):
    def always_fail(_p):
        raise RuntimeError("无处降级")

    st = Runner([Step("x", always_fail, retries=0)], tmp_path).run()
    assert st.status == STATUS_FAILED
    assert "无处降级" in st.error


def test_runner_human_in_the_loop(tmp_path):
    def needs_approval(payload):
        if not payload.get("approved"):
            return WAITING
        return StepResult(data="approved-ok")

    r = Runner([Step("confirm", needs_approval)], tmp_path)
    st = r.run()
    assert st.status == STATUS_WAITING
    assert st.waiting_step == "confirm"

    # 重新加载 runner（模拟进程重启）再 approve
    r2 = Runner([Step("confirm", needs_approval)], tmp_path)
    assert r2.approve("同意") is True
    st2 = r2.run()
    assert st2.status == STATUS_DONE
    assert st2.steps["confirm"]["data"] == "approved-ok"


def test_runner_crash_then_resume(tmp_path):
    """模拟「第一步完成后进程崩溃」：新 Runner 应从第二步继续，不重跑第一步。"""
    calls = []

    def a(_p):
        calls.append("a")
        return StepResult(data="A")

    def b(_p):
        calls.append("b")
        return StepResult(data="B")

    # 只跑第一步：构造一个只含 a 的 runner
    Runner([Step("a", a)], tmp_path).run()
    # 再跑完整两步（模拟重启后的续跑）
    st = Runner([Step("a", a), Step("b", b)], tmp_path).run()
    assert st.status == STATUS_DONE
    assert calls == ["a", "b"]     # a 只执行了一次


def test_runner_reruns_when_input_changes(tmp_path):
    """输入变了就必须重跑（否则会复用过期结果）。"""
    calls = []

    def a(_p):
        calls.append("a")
        return StepResult(data="A")

    steps = [Step("a", a)]
    Runner(steps, tmp_path, context={"v": 1}).run()
    Runner(steps, tmp_path, context={"v": 2}).run()
    assert calls == ["a", "a"]


def test_cache_and_trace(tmp_path):
    c = Cache(tmp_path / "c.jsonl")
    assert c.get("k") is None
    c.put("k", {"v": 1}, tokens=7)
    assert c.get("k") == {"v": 1}
    assert c.stats()["hits"] == 1
    c.close()

    t = Trace(tmp_path / "t.jsonl")
    t.log("step_ok", step="a")
    t.log("retry", step="a")
    t.log("cache_hit", step="a")
    s = t.summary()
    assert s["steps"] == 1 and s["retries"] == 1 and s["cache_hits"] == 1
    t.close()
