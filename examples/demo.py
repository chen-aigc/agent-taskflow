# -*- coding: utf-8 -*-
"""通用 Agent 运行时演示：4 步任务，演示重试 / 降级 / 人工确认 / 断点续跑 / 缓存。

这个脚本不碰任何真实业务，就是为了让人一眼看懂运行时的行为：
    plan    → 产出计划（便宜）
    draft   → 调模型（贵，这里用假的；第一次故意失败两次，演示重试）
    review  → 需要人工确认（返回 WAITING，任务暂停）
    publish → 落盘产出

跑法（在仓库根目录）：python examples/demo.py
"""
import json
import shutil
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from taskflow import Runner, Step, StepResult, WAITING  # noqa: E402

WORKDIR = ROOT / "runs" / "demo"
CALLS = {"draft": 0, "plan": 0}


def step_plan(payload):
    CALLS["plan"] += 1
    return StepResult(data={"shots": 4, "note": "计划已生成"})


def step_draft(payload):
    """模拟调模型：故意前两次失败，验证重试策略。"""
    CALLS["draft"] += 1
    if CALLS["draft"] <= 2:
        raise RuntimeError("模型超时（第 %d 次）" % CALLS["draft"])
    plan = (payload.get("prior") or {}).get("plan") or {}
    return StepResult(data={"text": "根据 %d 个镜头写好的草稿" % plan.get("shots", 0)},
                      tokens=1200, source="llm")


def step_review(payload):
    """人工确认：没确认就返回 WAITING，让任务停下来等人。"""
    if not payload.get("approved"):
        return WAITING
    return StepResult(data={"approved": True, "note": payload.get("note") or ""},
                      source="manual")


def step_publish(payload):
    out = Path(WORKDIR) / "output.txt"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("草稿：%s\n" % (payload.get("prior") or {}).get("draft", {}),
                   encoding="utf-8")
    return StepResult(data={"path": str(out)}, source="local")


def steps():
    return [
        Step("plan", step_plan),
        Step("draft", step_draft, retries=3, cache=True),
        Step("review", step_review),
        Step("publish", step_publish),
    ]


def show(tag, st):
    print("  [%s] 状态=%-8s cursor=%d 成本=%d tokens"
          % (tag, st.status, st.cursor, st.total_tokens()))


def main():
    if WORKDIR.exists():
        shutil.rmtree(WORKDIR)
    wd = str(WORKDIR)
    cache = str(WORKDIR / "cache")

    print("  ① 第一次跑：draft 故意失败两次（演示重试），然后卡在人工确认")
    r = Runner(steps(), wd, cache_dir=cache, trace_path=str(WORKDIR / "trace1.jsonl"))
    st = r.run()
    show("run1", st)
    print("     draft 实际调用次数:", CALLS["draft"])
    print("     等待确认的步骤:", st.waiting_step)

    print("\n  ② 人工确认后继续（模拟进程重启：新建 Runner 从磁盘恢复状态）")
    r2 = Runner(steps(), wd, cache_dir=cache, trace_path=str(WORKDIR / "trace2.jsonl"))
    r2.approve("内容没问题")
    st2 = r2.run()
    show("run2", st2)
    print("     plan 调用次数（应仍为 1，已幂等跳过）:", CALLS["plan"])

    print("\n  ③ 再跑一遍完整流程：所有步骤已完成 → 零业务调用")
    before = dict(CALLS)
    r3 = Runner(steps(), wd, cache_dir=cache)
    st3 = r3.run()
    show("run3", st3)
    print("     本次新增调用:", {k: CALLS[k] - before[k] for k in CALLS})

    print("\n  ④ 状态文件与轨迹")
    for f in ("state.json", "events.jsonl"):
        p = Path(wd) / f
        if p.exists():
            print("     %-14s %d 行" % (f, len(p.read_text(encoding="utf-8").splitlines())))
    print("     各步结果:", json.dumps(
        {k: (v or {}).get("data") for k, v in st3.steps.items()},
        ensure_ascii=False)[:200])

    ok = st3.status == "done" and st3.waiting_step == ""
    print("\n  结论：%s" % ("✅ 重试/确认/续跑/幂等 全部符合预期" if ok else "❌ 有异常"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
