#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""离线把 key_scheme=1 旧任务迁移到 key_scheme=2（state.json + steps.jsonl）。

用法（仓库根目录）：
    python scripts/migrate_state_v1_to_v2.py <workdir> --context-json '{"v": 1}'
    python scripts/migrate_state_v1_to_v2.py <workdir> --spec task_spec.py
    python scripts/migrate_state_v1_to_v2.py <workdir> --dry-run

说明：
    · --spec 指向一个 Python 文件，需定义 `steps`（Step 列表，含 needs/version/job），
      可选定义 `context`（否则用 --context-json，默认 {}）；
    · 不给 --spec 时按 state.steps 的原有顺序构造等价的无 needs/无 job 步骤，context 取 --context-json；
    · 迁移前先校验旧条目 key 与按当前定义/context 计算的 scheme=1 key 一致（防错配 context/步骤）；
      不一致默认中止（返回 4）；确认要迁移可加 --allow-legacy-key-mismatch；
    · 默认备份 state.json / steps.jsonl 为 *.v1.bak（已存在则加时间戳），再原子写 journal 与 state.json，
      写后重新加载校验；
    · --dry-run 只计算并输出计划，不写任何文件。

退出码：0 成功（含已是 scheme=2 / 无需迁移）；2 workdir/state/参数错误；3 workdir 被占用；4 旧 key 校验失败/不可迁移。
"""
import argparse
import importlib.util
import json
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from taskflow.cache import chain_fingerprint, fingerprint  # noqa: E402
from taskflow.jobs import job_key_extra  # noqa: E402
from taskflow.runner import _add_step_version, _data_fp_and_text  # noqa: E402
from taskflow.state import RunStore, TaskState, _atomic_write_lines  # noqa: E402


class _Desc:
    """无 spec 模式下的轻量步骤描述（仅迁移计算 key 需要的属性）。"""

    def __init__(self, name):
        self.name = name
        self.needs = None
        self.version = None
        self.job = None


def _load_spec(path):
    p = Path(path)
    if not p.is_file():
        raise ValueError("spec 文件不存在：%s" % p)
    spec = importlib.util.spec_from_file_location("_taskflow_migrate_spec", str(p))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    steps = getattr(mod, "steps", None)
    if steps is None:
        raise ValueError("spec 必须定义 steps（Step 列表）")
    steps = list(steps)
    if not steps:
        raise ValueError("spec.steps 不能为空")
    names = []
    for s in steps:
        name = getattr(s, "name", None)
        if not isinstance(name, str) or not name:
            raise ValueError("spec 中每个步骤必须有非空 name：%r" % (s,))
        if not hasattr(s, "needs"):
            raise ValueError("spec 步骤 %s 缺少 needs 属性（应使用 Step 对象）" % name)
        names.append(name)
    if len(set(names)) != len(names):
        raise ValueError("spec.steps 有重复步骤名")
    ctx = getattr(mod, "context", {}) or {}
    if not isinstance(ctx, dict):
        raise ValueError("spec.context 必须是 dict")
    return steps, ctx


def _data_fp_of(entry):
    """与 Runner._entry_data_fp 一致：优先已有 data_fp，否则对 data 重新计算。"""
    fp = (entry or {}).get("data_fp")
    if fp:
        return fp
    return _data_fp_and_text((entry or {}).get("data"))[0]


def _legacy_key(steps, index, entries, ctx, step):
    """按 key_scheme=1 的旧算法重算某步骤 key（全量 context + prior 指纹）。"""
    prior = {}
    if step.needs is None:
        for j in range(index[step.name]):
            nm = steps[j].name
            if nm in entries:
                prior[nm] = (entries[nm] or {}).get("data")
    else:
        for nm in sorted(step.needs, key=lambda n: index[n]):
            if index[nm] < index[step.name] and nm in entries:
                prior[nm] = (entries[nm] or {}).get("data")
    return fingerprint(_add_step_version({"step": step.name, "context": ctx, "prior": prior}, step))


def _scheme2_key(steps, index, entries, chain, ctx_fp, step):
    """按 key_scheme=2 的新算法计算某步骤 key（needs=None 用增量链，显式 needs 用依赖列表）。"""
    if step.needs is None:
        base = {"step": step.name, "ctx": ctx_fp, "prior": chain}
    else:
        needed = []
        for nm in step.needs:
            e = entries.get(nm)
            needed.append((nm, _data_fp_of(e) if e is not None else None))
        base = {"step": step.name, "ctx": ctx_fp, "needs": needed}
    if getattr(step, "job", None) is not None:
        base["job"] = step.job
        extra = job_key_extra(step.job)
        if extra:
            base.update(extra)
    return fingerprint(_add_step_version(base, step))


def _backup(workdir, state_path, steps_log_path):
    stamp = time.strftime("%Y%m%d-%H%M%S")
    backed = []
    for src in (state_path, steps_log_path):
        if not src.is_file():
            continue
        dst = src.with_name(src.name + ".v1.bak")
        if dst.exists():
            dst = src.with_name(src.name + ".v1.bak." + stamp)
        shutil.copy2(src, dst)
        backed.append(str(dst))
    return backed


def migrate(workdir, spec=None, context_override=None, dry_run=False, allow_key_mismatch=False):
    wd = Path(workdir)
    store = RunStore(wd)
    try:
        store.acquire_lock(0.0)
    except RuntimeError:
        store.close()
        raise SystemExit(3)
    try:
        if not store.state_path.is_file():
            print(json.dumps({"error": "state.json 不存在", "workdir": str(wd)}, ensure_ascii=False))
            return 2
        try:
            raw = json.loads(store.state_path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            print(json.dumps({"error": "state.json 无法解析：%s" % exc, "workdir": str(wd)}, ensure_ascii=False))
            return 2
        if not isinstance(raw, dict):
            print(json.dumps({"error": "state.json 必须是 JSON 对象", "workdir": str(wd)}, ensure_ascii=False))
            return 2
        if raw.get("key_scheme", 1) == 2:
            print(json.dumps({"migrated": False, "reason": "already key_scheme=2", "workdir": str(wd)}, ensure_ascii=False, indent=2))
            return 0
        try:
            st = TaskState.from_dict(raw)
        except Exception as exc:  # noqa: BLE001
            print(json.dumps({"error": "旧 state 校验失败：%s" % exc, "workdir": str(wd)}, ensure_ascii=False))
            return 2
        if spec is not None:
            steps, ctx = _load_spec(spec)
            if context_override is not None:
                ctx = context_override
        else:
            steps = [_Desc(n) for n in st.steps.keys()]
            ctx = context_override if context_override is not None else {}
        if not isinstance(ctx, dict):
            print(json.dumps({"error": "context 必须是 JSON 对象", "workdir": str(wd)}, ensure_ascii=False))
            return 2
        index = {s.name: i for i, s in enumerate(steps)}
        unknown = [n for n in st.steps if n not in index]
        if unknown:
            print(json.dumps({"error": "旧 state 含 spec 未定义的步骤：%s" % unknown, "workdir": str(wd)}, ensure_ascii=False))
            return 4
        # 1) 校验旧 key（防 context/步骤定义错配）
        mismatched = []
        for i, step in enumerate(steps):
            entry = st.steps.get(step.name)
            if not isinstance(entry, dict):
                continue
            old = entry.get("key")
            if not old:
                continue
            want = _legacy_key(steps, index, st.steps, ctx, step)
            if old != want:
                mismatched.append({"step": step.name, "stored": old, "computed": want})
        if mismatched and not allow_key_mismatch:
            print(json.dumps({"error": "旧 key 与提供的 spec/context 不一致（重建 key 会重跑）；"
                                       "请检查 --spec/--context-json，或加 --allow-legacy-key-mismatch 强制迁移",
                              "mismatched": mismatched, "workdir": str(wd)}, ensure_ascii=False, indent=2))
            return 4
        # 2) 计算新 key / data_fp
        ctx_fp = fingerprint({"context": ctx})
        entries = {}
        chain_state = ctx_fp
        plan = []
        for step in steps:
            entry = st.steps.get(step.name)
            if not isinstance(entry, dict):
                continue
            new_key = _scheme2_key(steps, index, st.steps, chain_state, ctx_fp, step)
            data_fp, data_text = _data_fp_and_text(entry.get("data"))
            new_entry = dict(entry)
            new_entry.pop("_journaled", None)
            new_entry["key"] = new_key
            new_entry["data_fp"] = data_fp
            entries[step.name] = new_entry
            plan.append({"name": step.name, "old_key": entry.get("key"), "new_key": new_key})
            chain_state = chain_fingerprint(chain_state, step.name, data_fp)
        summary = {
            "workdir": str(wd), "dry_run": bool(dry_run), "migrated": False,
            "steps": plan, "count": len(plan),
            "legacy_key_mismatch_ignored": bool(mismatched and allow_key_mismatch),
        }
        if dry_run:
            summary["reason"] = "dry-run"
            print(json.dumps(summary, ensure_ascii=False, indent=2))
            return 0
        # 3) 备份 + 原子写 journal + scheme=2 state
        backup = _backup(wd, store.state_path, store.steps_log_path)
        summary["backup"] = backup
        lines = []
        for step in steps:
            if step.name in entries:
                row = {"name": step.name, "state": entries[step.name]}
                lines.append(json.dumps(row, ensure_ascii=False) + "\n")
        _atomic_write_lines(store.steps_log_path, lines, fsync=store.fsync)
        new_state = TaskState(task_id=st.task_id, status=st.status, cursor=st.cursor,
                              steps={k: {**v, "_journaled": True} for k, v in entries.items()},
                              waiting_step=st.waiting_step, approved_step=st.approved_step,
                              waiting_input=dict(st.waiting_input), error=st.error,
                              key_scheme=2, created=st.created, updated=st.updated)
        store.save(new_state)
        # 4) 重新加载校验
        check_store = RunStore(wd)
        loaded = check_store.load()
        check_store.close()
        if loaded is None or loaded.key_scheme != 2 or set(loaded.steps) != set(entries):
            print(json.dumps({"error": "迁移后重新加载校验失败", "workdir": str(wd)}, ensure_ascii=False))
            return 2
        if any((loaded.steps.get(n) or {}).get("key") != entries[n]["key"] for n in entries):
            print(json.dumps({"error": "迁移后步骤 key 校验失败", "workdir": str(wd)}, ensure_ascii=False))
            return 2
        summary["migrated"] = True
        summary["tokens"] = loaded.total_tokens()
        summary["cost_si"] = loaded.total_cost_si()
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0
    finally:
        store.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description="离线迁移 key_scheme=1 旧任务到 key_scheme=2")
    ap.add_argument("workdir")
    ap.add_argument("--spec", default=None, help="Python 文件：定义 steps（Step 列表）与可选 context")
    ap.add_argument("--context-json", default=None, help="context JSON 对象（覆盖 spec/默认）")
    ap.add_argument("--dry-run", action="store_true", help="只计算并输出计划，不写文件")
    ap.add_argument("--allow-legacy-key-mismatch", action="store_true", help="旧 key 校验不一致也强制迁移")
    args = ap.parse_args(argv)
    ctx = None
    if args.context_json is not None:
        try:
            ctx = json.loads(args.context_json)
        except Exception as exc:  # noqa: BLE001
            print(json.dumps({"error": "context-json 不是合法 JSON：%s" % exc}, ensure_ascii=False), file=sys.stderr)
            return 2
        if not isinstance(ctx, dict):
            print(json.dumps({"error": "context-json 必须是 JSON 对象"}, ensure_ascii=False), file=sys.stderr)
            return 2
    try:
        return migrate(args.workdir, spec=args.spec, context_override=ctx,
                       dry_run=args.dry_run, allow_key_mismatch=args.allow_legacy_key_mismatch)
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 1
        if code == 3:
            print(json.dumps({"error": "workdir 正被另一个 Runner/写者占用", "workdir": args.workdir}, ensure_ascii=False))
        return code
    except ValueError as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
