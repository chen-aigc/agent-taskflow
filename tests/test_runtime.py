# -*- coding: utf-8 -*-
"""通用运行时的测试：状态持久化 / 幂等跳过 / 重试 / 降级 / 人工确认 / 崩溃续跑。

为什么这些必须测：
    「重启后接着跑」是这个模块存在的唯一理由。一旦状态写坏、key 算错、
    或者跳过逻辑有 bug，表现是「重复执行/漏执行」—— 这类问题在生产里
    就是重复扣费或数据错乱，必须用测试钉死。
"""
import json
import sys
from pathlib import Path

import pytest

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


# --------------------------------------------------------------------------
# 2026-12-30 边界/缺陷回归：审批隔离、state 校验、缓存接通、输入契约
# --------------------------------------------------------------------------
def test_approval_does_not_leak_to_next_gate(tmp_path):
    """两个都要人工确认的步骤：批准 gate1 不能把 gate2 一起放行。"""
    calls = []

    def gate(name):
        def fn(payload):
            calls.append((name, payload.get("approved"), payload.get("note")))
            if not payload.get("approved"):
                return WAITING
            return StepResult(data=name + "-ok")
        return fn

    steps = [Step("gate1", gate("gate1")), Step("gate2", gate("gate2"))]
    r = Runner(steps, tmp_path)
    assert r.run().status == STATUS_WAITING
    assert r.approve("第一次确认") is True
    st = r.run()
    assert st.status == STATUS_WAITING
    assert st.waiting_step == "gate2"
    assert calls[-1] == ("gate2", False, ""), "gate2 不应收到 gate1 的 approved/note"

    r2 = Runner(steps, tmp_path)
    assert r2.approve("第二次确认") is True
    st = r2.run()
    assert st.status == STATUS_DONE
    gate2_calls = [c for c in calls if c[0] == "gate2"]
    assert gate2_calls[-1] == ("gate2", True, "第二次确认")


def test_approve_event_records_step_name(tmp_path):
    r = Runner([Step("confirm", lambda p: WAITING)], tmp_path)
    assert r.run().status == STATUS_WAITING
    assert r.approve("同意") is True
    ev = [e for e in RunStore(tmp_path).events() if e.get("event") == "approve"]
    assert ev and ev[0]["step"] == "confirm" and ev[0]["note"] == "同意"
    tr = [row for row in r.trace.rows if row.get("event") == "approve"]
    assert tr and tr[0]["step"] == "confirm"


def test_approval_clears_after_done_and_new_step_not_approved(tmp_path):
    def gate(payload):
        return WAITING if not payload.get("approved") else StepResult(data="ok")

    def after(payload):
        return StepResult(data={"approved": payload.get("approved"), "note": payload.get("note")})

    r = Runner([Step("gate", gate)], tmp_path)
    r.run()
    r.approve("ok")
    assert r.run().status == STATUS_DONE
    st = Runner([Step("gate", gate), Step("after", after)], tmp_path).run()
    assert st.status == STATUS_DONE
    assert st.steps["after"]["data"] == {"approved": False, "note": ""}


def test_approval_clears_after_failure(tmp_path):
    """批准后该步失败 → 审批消息不残留；重试该步时必须重新等人工确认。"""
    fail = {"on": True}

    def gate1(payload):
        return WAITING if not payload.get("approved") else StepResult(data="g1")

    def gate2(payload):
        if fail["on"]:
            raise RuntimeError("下游失败")
        return WAITING if not payload.get("approved") else StepResult(data="g2")

    steps = [Step("gate1", gate1), Step("gate2", gate2, retries=0)]
    r = Runner(steps, tmp_path)
    assert r.run().status == STATUS_WAITING
    r.approve("g1-ok")
    assert r.run().status == STATUS_FAILED
    fail["on"] = False
    st = Runner(steps, tmp_path).run()
    assert st.status == STATUS_WAITING
    assert st.waiting_step == "gate2"


def test_state_wrong_types_do_not_crash_runner(tmp_path):
    store = RunStore(tmp_path)
    for raw in ({"cursor": "abc"}, {"steps": []}, {"status": "weird"}, {"waiting_input": []}):
        store.state_path.write_text(json.dumps(raw), encoding="utf-8")
        assert store.load() is None, raw
        calls = []
        st = Runner([Step("a", lambda p: calls.append(1) or StepResult(data=1))], tmp_path).run()
        assert st.status == STATUS_DONE and calls == [1]


def test_state_unknown_field_is_ignored_not_reset(tmp_path):
    store = RunStore(tmp_path)
    store.state_path.write_text(json.dumps(
        {"task_id": "t9", "status": "running", "cursor": 0, "steps": {}, "future_field": 123}),
        encoding="utf-8")
    st = store.load()
    assert st is not None and st.task_id == "t9"
    assert not hasattr(st, "future_field")


def test_duplicate_step_names_rejected(tmp_path):
    with pytest.raises(ValueError):
        Runner([Step("a", lambda p: StepResult(data=1)), Step("a", lambda p: StepResult(data=2))], tmp_path)
    with pytest.raises(ValueError):
        Runner([Step("", lambda p: StepResult(data=1))], tmp_path)


def test_nonserializable_context_rejected_at_init(tmp_path):
    with pytest.raises(ValueError):
        Runner([Step("a", lambda p: StepResult(data=1))], tmp_path, context={"bad": {1, 2}})


def test_nonserializable_step_data_marks_failed_not_crash(tmp_path):
    called = []

    def bad(payload):
        return StepResult(data={1, 2}, error="集合不是 JSON")

    def after(payload):
        called.append("after")
        return StepResult(data=1)

    st = Runner([Step("bad", bad), Step("after", after)], tmp_path).run()
    assert st.status == STATUS_FAILED
    assert "JSON" in st.error
    assert called == []
    disk = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert disk["status"] == "failed"
    assert disk["cursor"] == 0


def test_runner_cache_hit_across_workdirs(tmp_path):
    calls = []

    def expensive(payload):
        calls.append(payload["context"]["v"])
        return StepResult(data={"v": payload["context"]["v"]}, tokens=100, source="llm")

    steps = [Step("expensive", expensive, cache=True)]
    cache = str(tmp_path / "cache.jsonl")
    st1 = Runner(steps, tmp_path / "w1", context={"v": 1}, cache_dir=cache).run()
    r2 = Runner(steps, tmp_path / "w2", context={"v": 1}, cache_dir=cache,
                trace_path=str(tmp_path / "trace2.jsonl"))
    st2 = r2.run()
    assert calls == [1], "第二个 workdir 同输入应命中缓存，不再调用"
    assert st2.status == STATUS_DONE
    assert st2.steps["expensive"]["source"] == "cache"
    assert st2.steps["expensive"]["data"] == {"v": 1}
    assert st2.total_tokens() == 0, "缓存命中本次没有真实花费"
    assert r2.trace.summary()["cache_hits"] == 1
    assert st1.total_tokens() == 100

    st3 = Runner(steps, tmp_path / "w3", context={"v": 2}, cache_dir=cache).run()
    assert calls == [1, 2]
    assert st3.steps["expensive"]["source"] == "llm"
    assert st3.total_tokens() == 100


def test_cache_must_be_opted_in_per_step(tmp_path):
    calls = []

    def fn(payload):
        calls.append(1)
        return StepResult(data=1, tokens=10)

    cache = str(tmp_path / "c.jsonl")
    Runner([Step("x", fn)], tmp_path / "w1", cache_dir=cache).run()
    Runner([Step("x", fn)], tmp_path / "w2", cache_dir=cache).run()
    assert calls == [1, 1], "默认不缓存（避免有副作用/人工步骤被跳过）"
    assert not Path(cache).exists()


def test_fallback_result_is_not_cached(tmp_path):
    calls = {"main": 0, "fallback": 0}

    def main(payload):
        calls["main"] += 1
        raise RuntimeError("no")

    def fb(payload):
        calls["fallback"] += 1
        return StepResult(data="fallback")

    steps = [Step("x", main, retries=0, fallback=fb, cache=True)]
    cache = str(tmp_path / "c.jsonl")
    st1 = Runner(steps, tmp_path / "w1", cache_dir=cache).run()
    st2 = Runner(steps, tmp_path / "w2", cache_dir=cache).run()
    assert st1.status == STATUS_DONE and st2.status == STATUS_DONE
    assert calls == {"main": 2, "fallback": 2}, "降级结果不应被缓存（不然以后永远不再试主路径）"
    assert st2.steps["x"]["source"] == "fallback"


def test_cache_put_failure_does_not_dirty_memory(tmp_path):
    c = Cache(tmp_path / "c.jsonl")
    with pytest.raises(TypeError):
        c.put("k", {1, 2})
    assert not c.has("k") and c.get("k") is None
    c.close()
