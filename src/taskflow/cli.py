# -*- coding: utf-8 -*-
"""taskflow 运维 CLI：inspect / metrics / approve / reject / cancel / pause / resume / list / cache-stats / cache-prune / gc / events / trim-events / compact。

只读写 workdir 的状态/事件文件，不执行步骤（步骤函数在用户脚本里；继续执行用你自己的脚本再 run()）。
用法：
    python -m taskflow inspect runs/task-1 [--json]
    python -m taskflow metrics runs/task-1 [--format json|prometheus] [--out FILE]
    python -m taskflow approve runs/task-1 --note "可以" --by "alice"
    python -m taskflow approve runs/task-1 --note "改好了" --by "alice" --data '{"text":"人工修订"}'
    python -m taskflow reject runs/task-1 --note "退回修改" --by "alice"
    python -m taskflow cancel runs/task-1 --note "不要了"
    python -m taskflow pause runs/task-1 --note "暂停一下"
    python -m taskflow resume runs/task-1
    python -m taskflow list runs/
    python -m taskflow cache-stats runs/task-1/cache.jsonl [--json]
    python -m taskflow cache-prune runs/task-1/cache.jsonl [--max-entries N] [--ttl-seconds S] [--apply]
    python -m taskflow gc runs/ --older-than-days 7 [--status done,failed] [--apply]
    python -m taskflow events runs/task-1 --tail 20 [--follow]
    python -m taskflow trim-events runs/task-1 --keep 500
    python -m taskflow compact runs/task-1
也可以安装后直接用 `taskflow ...`（pyproject 的 console script）。

退出码：0 成功；1 approve 时任务不在 waiting，或 cancel 时任务未运行/等待；2 workdir/状态/参数错误；
3 workdir 被其他写者占用（cancel 遇到占用会写 .cancel 请求并返回 0）。
"""
import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

from .cache import Cache
from .runner import _post_webhook, render_prometheus
from .state import (
    STATUS_DONE, STATUS_FAILED, STATUS_PAUSED, STATUS_PENDING, STATUS_RUNNING, STATUS_WAITING, RunStore,
)


def _err(msg):
    """把带前缀的错误信息写到 stderr。"""
    print("错误：" + msg, file=sys.stderr)


def _need_workdir(workdir):
    """校验 workdir 存在且是 taskflow 任务目录；否则抛 FileNotFoundError。"""
    wd = Path(workdir)
    if not wd.is_dir():
        raise FileNotFoundError("workdir 不存在：%s" % wd)
    if not (wd / "state.json").is_file() and not (wd / "steps.jsonl").is_file():
        raise FileNotFoundError("不是 taskflow 任务目录（缺少 state.json / steps.jsonl）：%s" % wd)
    return wd


def _load_state(wd):
    """只读加载任务状态（不持锁）；RunStore 用完即关闭。"""
    store = RunStore(wd)
    try:
        st = store.load()
    finally:
        store.close()
    return st


def _notify_config(args):
    """校验 CLI webhook 参数；未配置返回 None，非法抛 ValueError（命令在改状态前调用）。"""
    url = getattr(args, "notify_url", None)
    if url is None:
        return None
    if not isinstance(url, str) or not url.startswith(("http://", "https://")):
        raise ValueError("--notify-url 必须是 http(s):// URL：%r" % (url,))
    try:
        timeout = float(args.notify_timeout)
    except (TypeError, ValueError):
        timeout = -1.0
    if timeout <= 0:
        raise ValueError("--notify-timeout 必须是正数（秒）：%r" % (args.notify_timeout,))
    return url, timeout


def _send_notify(cfg, event, fields):
    """CLI 审批事件 webhook：POST JSON；失败只在 stderr 警告，不影响已落盘状态/退出码。"""
    if cfg is None:
        return
    url, timeout = cfg
    payload = {"event": event, "task": fields.get("task", "")}
    payload.update(fields)
    try:
        _post_webhook(url, payload, timeout)
    except Exception as exc:  # noqa: BLE001
        print("警告：webhook 通知失败：%s" % str(exc)[:200], file=sys.stderr)


def cmd_inspect(args):
    """inspect：只读输出任务状态、步骤与成本（文本或 JSON）。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    st = _load_state(wd)
    if st is None:
        _err("state.json 不存在或无法解析（可能损坏/为空）：%s" % wd)
        return 2
    steps = []
    for name, entry in (st.steps or {}).items():
        if not isinstance(entry, dict):
            continue
        steps.append({
            "name": name,
            "ok": bool(entry.get("ok")),
            "attempts": entry.get("attempts"),
            "tokens": entry.get("tokens", 0),
            "cost_si": entry.get("cost_si", 0),
            "source": entry.get("source", ""),
            "error": entry.get("error", ""),
            "key": entry.get("key", ""),
        })
    info = {
        "workdir": str(wd),
        "task_id": st.task_id,
        "status": st.status,
        "error": st.error,
        "waiting_step": st.waiting_step,
        "approved_step": st.approved_step,
        "cursor": st.cursor,
        "key_scheme": getattr(st, "key_scheme", 1),
        "tokens": st.total_tokens(),
        "cost_si": st.total_cost_si(),
        "step_count": len(steps),
        "steps": steps,
    }
    if args.as_json:
        print(json.dumps(info, ensure_ascii=False, indent=2))
        return 0
    print("task_id=%s  status=%s  cursor=%s  steps=%d  tokens=%d  cost_si=%d (约 %.6f 元)"
          % (st.task_id, st.status, st.cursor, len(steps), info["tokens"], info["cost_si"],
             info["cost_si"] / 1_000_000.0))
    if st.error:
        print("error: %s" % st.error)
    if st.waiting_step:
        print("waiting_step: %s（可 approve）" % st.waiting_step)
    if st.approved_step:
        print("approved_step: %s" % st.approved_step)
    if steps:
        print("%-24s %-4s %-4s %-8s %-10s %-18s %s" % ("step", "ok", "try", "tokens", "cost_si", "source", "error"))
        for s in steps:
            print("%-24s %-4s %-4s %-8s %-10s %-18s %s"
                  % (s["name"][:24], "yes" if s["ok"] else "no", s["attempts"], s["tokens"],
                     s["cost_si"], (s["source"] or "")[:18], (s["error"] or "")[:60]))
    return 0


def cmd_metrics(args):
    """metrics：导出任务指标（JSON 或 Prometheus 文本；只读，不执行步骤；--out 原子写文件）。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    store = RunStore(wd)
    try:
        st = store.load()
        events = store.events()
    finally:
        store.close()
    if st is None:
        _err("state.json 不存在或无法解析：%s" % wd)
        return 2
    recorded = [e for e in (st.steps or {}).values() if isinstance(e, dict)]
    ok = sum(1 for e in recorded if e.get("ok"))
    try:
        duration = max(0.0, float(st.updated or 0) - float(st.created or 0))
    except (TypeError, ValueError):
        duration = 0.0
    counts = {"retry": 0, "fallback": 0, "cache_hit": 0, "wait": 0, "failed": 0}
    for e in events:
        if isinstance(e, dict) and e.get("event") in counts:
            counts[e["event"]] += 1
    metrics = {
        "task_id": st.task_id, "status": st.status,
        "steps_planned": len(recorded), "steps_recorded": len(recorded), "steps_ok": ok,
        "tokens": st.total_tokens(), "cost_si": st.total_cost_si(),
        "duration_s": round(duration, 3),
        "trace": {"events": len(events), "retries": counts["retry"],
                  "fallbacks": counts["fallback"], "cache_hits": counts["cache_hit"],
                  "waits": counts["wait"], "failures": counts["failed"]},
    }
    if args.format == "prometheus":
        text = render_prometheus(metrics)
    else:
        text = json.dumps(metrics, ensure_ascii=False, indent=2) + "\n"
    if args.out:
        out = Path(args.out)
        tmp = out.with_name(out.name + ".tmp")
        try:
            tmp.write_text(text, encoding="utf-8")
            os.replace(tmp, out)
        except OSError as exc:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass
            _err("写入 --out 失败：%s" % str(exc)[:200])
            return 2
    print(text, end="")
    return 0


def cmd_approve(args):
    """approve：持 workdir 锁把 waiting 步骤标记为已批准；不执行步骤。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    try:
        notify_cfg = _notify_config(args)
    except ValueError as exc:
        _err(str(exc))
        return 2
    override = None
    if args.data is not None and args.data_file is not None:
        _err("--data 与 --data-file 不能同时使用")
        return 2
    if args.data is not None or args.data_file is not None:
        try:
            raw = (args.data if args.data is not None
                   else Path(args.data_file).read_text(encoding="utf-8"))
            override = json.loads(raw)
        except (OSError, ValueError, TypeError) as exc:
            _err("审批数据不是合法 JSON：%s" % str(exc)[:200])
            return 2
    store = RunStore(wd)
    try:
        try:
            store.acquire_lock(0.0)
        except RuntimeError as exc:
            _err("workdir 正被另一个 Runner 占用：%s" % exc)
            return 3
        st = store.load()
        if st is None:
            _err("state.json 不存在或无法解析：%s" % wd)
            return 2
        if st.status != STATUS_WAITING:
            print("任务不在 waiting 状态（当前 %s），无需 approve" % st.status)
            return 1
        step_name = st.waiting_step
        st.status = "running"
        st.waiting_step = ""
        st.approved_step = step_name
        st.waiting_input = {**st.waiting_input, "approved": True, "note": args.note, "approved_by": args.by}
        if override is not None:
            st.waiting_input.update({"has_override": True, "override_data": override,
                                     "override_source": args.source or "manual"})
        store.save(st)
        store.event("approve", task=st.task_id, step=step_name, note=args.note, by=args.by,
                    override=override is not None)
        _send_notify(notify_cfg, "approve",
                     {"task": st.task_id, "step": step_name, "note": args.note,
                      "by": args.by, "override": override is not None})
        suffix = "（带人工修改数据，下一次 run() 不执行该步）" if override is not None else ""
        print("已批准步骤 %s（note=%r, by=%r）%s；用你的脚本再 run() 即可继续"
              % (step_name, args.note, args.by, suffix))
        return 0
    finally:
        store.close()


def cmd_reject(args):
    """reject：持 workdir 锁拒绝 waiting 步骤（置 failed、错误=人工拒绝[：note]），不执行步骤。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    try:
        notify_cfg = _notify_config(args)
    except ValueError as exc:
        _err(str(exc))
        return 2
    store = RunStore(wd)
    try:
        try:
            store.acquire_lock(0.0)
        except RuntimeError as exc:
            _err("workdir 正被另一个 Runner 占用：%s" % exc)
            return 3
        st = store.load()
        if st is None:
            _err("state.json 不存在或无法解析：%s" % wd)
            return 2
        if st.status != STATUS_WAITING:
            print("任务不在 waiting 状态（当前 %s），无需 reject" % st.status)
            return 1
        step_name = st.waiting_step
        st.status = "failed"
        st.error = "人工拒绝" + ("：" + args.note if args.note else "")
        st.waiting_step = ""
        st.approved_step = ""
        st.waiting_input = {}
        store.save(st)
        store.event("rejected", task=st.task_id, step=step_name, note=args.note, by=args.by)
        store.event("failed", task=st.task_id, step=step_name, error=st.error)
        _send_notify(notify_cfg, "rejected",
                     {"task": st.task_id, "step": step_name, "note": args.note, "by": args.by})
        print("已拒绝步骤 %s（note=%r, by=%r）；可修改后重新 run() 再次进入等待" % (step_name, args.note, args.by))
        return 0
    finally:
        store.close()


def cmd_cancel(args):
    """cancel：运行中任务写 .cancel 请求（Runner 尽快收尾）；waiting 任务直接置 failed。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    store = RunStore(wd)
    try:
        try:
            store.acquire_lock(0.0)
        except RuntimeError:
            store.request_cancel(args.note)
            print("已向运行中的任务发出取消请求（note=%r）；Runner 会在步骤间/调度循环中收尾" % args.note)
            return 0
        st = store.load()
        if st is None:
            _err("state.json 不存在或无法解析：%s" % wd)
            return 2
        if st.status not in (STATUS_WAITING, STATUS_PAUSED):
            print("任务未在运行、等待或暂停（当前 %s），无需 cancel" % st.status)
            return 1
        was_paused = st.status == STATUS_PAUSED
        step_name = st.waiting_step
        st.status = "failed"
        st.error = "任务已取消" + ("：" + args.note if args.note else "")
        st.waiting_step = ""
        st.approved_step = ""
        st.waiting_input = {}
        store.save(st)
        store.event("cancelled", task=st.task_id, step=step_name, note=args.note)
        store.event("failed", task=st.task_id, error=st.error)
        if was_paused:
            print("已取消已暂停的任务")
        else:
            print("已取消等待中的任务（步骤 %s）" % step_name)
        return 0
    finally:
        store.close()


def cmd_pause(args):
    """pause：运行中任务写 .pause 请求；已暂停返回 0；未运行/等待返回 1。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    store = RunStore(wd)
    try:
        try:
            store.acquire_lock(0.0)
        except RuntimeError:
            store.request_pause(args.note)
            print("已向运行中的任务发出暂停请求（note=%r）；Runner 会停止提交新步骤，在途步骤收尾后置为 paused" % args.note)
            return 0
        st = store.load()
        if st is None:
            _err("state.json 不存在或无法解析：%s" % wd)
            return 2
        if st.status == STATUS_PAUSED:
            print("任务已处于 paused 状态")
            return 0
        print("任务未在运行（当前 %s），无需 pause" % st.status)
        return 1
    finally:
        store.close()


def cmd_resume(args):
    """resume：把 paused 任务的状态改回 running（不执行步骤；用脚本再 run() 续跑）。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    store = RunStore(wd)
    try:
        try:
            store.acquire_lock(0.0)
        except RuntimeError as exc:
            _err("workdir 正被另一个 Runner 占用：%s" % exc)
            return 3
        st = store.load()
        if st is None:
            _err("state.json 不存在或无法解析：%s" % wd)
            return 2
        if st.status != STATUS_PAUSED:
            print("任务不在 paused 状态（当前 %s），无需 resume" % st.status)
            return 1
        st.status = STATUS_RUNNING
        st.error = ""
        store.save(st)
        store.event("resumed", task=st.task_id)
        print("已恢复任务（running）；用你的脚本再 run() 继续")
        return 0
    finally:
        store.close()


def cmd_list(args):
    """list：扫描 runs 目录下的任务子目录，输出状态/步骤数/成本总览（只读）。"""
    root = Path(args.runs_dir)
    if not root.is_dir():
        _err("runs 目录不存在：%s" % root)
        return 2
    rows = []
    for wd in sorted(p for p in root.iterdir() if p.is_dir()):
        if not (wd / "state.json").is_file() and not (wd / "steps.jsonl").is_file():
            continue
        st = _load_state(wd)
        if st is None:
            rows.append({"workdir": str(wd), "task_id": "", "status": "unreadable", "waiting_step": "",
                         "cursor": None, "steps": 0, "tokens": 0, "cost_si": 0, "error": ""})
            continue
        rows.append({"workdir": str(wd), "task_id": st.task_id, "status": st.status,
                     "waiting_step": st.waiting_step, "cursor": st.cursor, "steps": len(st.steps),
                     "tokens": st.total_tokens(), "cost_si": st.total_cost_si(),
                     "error": st.error or ""})
    if args.as_json:
        print(json.dumps(rows, ensure_ascii=False, indent=2))
        return 0
    if not rows:
        print("（没有任务目录）")
        return 0
    print("%-24s %-12s %-10s %-6s %-8s %-9s %-10s %s"
          % ("name", "task_id", "status", "steps", "tokens", "cost_si", "waiting", "error"))
    for r in rows:
        print("%-24s %-12s %-10s %-6s %-8s %-9s %-10s %s"
              % (Path(r["workdir"]).name[:24], (r["task_id"] or "")[:12], r["status"],
                 r["steps"], r["tokens"], r["cost_si"], (r["waiting_step"] or "")[:10],
                 (r["error"] or "")[:50]))
    return 0


def cmd_cache_stats(args):
    """cache-stats：只读查看缓存文件条目数/字节数（不修改文件，不写锁）。"""
    p = Path(args.cache_file)
    if not p.is_file():
        _err("缓存文件不存在：%s" % p)
        return 2
    try:
        c = Cache(p)
        try:
            n = len(c.data)
            max_entries = c.max_entries
        finally:
            c.close()
    except Exception as exc:  # noqa: BLE001
        _err("缓存文件无法读取：%s" % exc)
        return 2
    info = {"path": str(p), "entries": n, "bytes": p.stat().st_size, "max_entries": max_entries}
    if args.as_json:
        print(json.dumps(info, ensure_ascii=False, indent=2))
    else:
        print("path=%s  entries=%d  bytes=%d  max_entries=%s"
              % (p, info["entries"], info["bytes"],
                 max_entries if max_entries is not None else "none"))
    return 0


def cmd_cache_prune(args):
    """cache-prune：按 TTL / 最大条目数清理缓存（默认只预览；--apply 才原子重写）。"""
    p = Path(args.cache_file)
    if not p.is_file():
        _err("缓存文件不存在：%s" % p)
        return 2
    if args.max_entries is not None and args.max_entries <= 0:
        _err("--max-entries 必须为正整数：%r" % (args.max_entries,))
        return 2
    if args.ttl_seconds is not None and args.ttl_seconds <= 0:
        _err("--ttl-seconds 必须为正数：%r" % (args.ttl_seconds,))
        return 2
    try:
        c = Cache(p)
        try:
            before = len(c.data)
            bytes_before = p.stat().st_size
            now = time.time()
            kept = {}
            dropped_expired = 0
            for k, row in c.data.items():
                if args.ttl_seconds is not None:
                    try:
                        ts = float((row or {}).get("ts") or 0)
                    except (TypeError, ValueError):
                        ts = 0.0
                    if (now - ts) > args.ttl_seconds:
                        dropped_expired += 1
                        continue
                kept[k] = row
            dropped_max = 0
            if args.max_entries is not None and len(kept) > args.max_entries:
                items = list(kept.items())
                kept = dict(items[-args.max_entries:])
                dropped_max = len(items) - args.max_entries
            info = {"path": str(p), "dry_run": not args.apply, "before_entries": before,
                    "kept": len(kept), "dropped_expired": dropped_expired,
                    "dropped_max_entries": dropped_max, "bytes_before": bytes_before}
            if args.apply:
                c.data = kept
                info["compact"] = c.compact()
                info["bytes_after"] = p.stat().st_size if p.exists() else 0
            else:
                info["bytes_after"] = bytes_before
            print(json.dumps(info, ensure_ascii=False, indent=2))
            return 0
        finally:
            c.close()
    except Exception as exc:  # noqa: BLE001
        _err("缓存文件无法读取/清理：%s" % exc)
        return 2


def _dir_size(path):
    """尽力统计目录下普通文件总字节数（忽略无法访问的条目）。"""
    total = 0
    for p in path.rglob("*"):
        try:
            if p.is_file():
                total += p.stat().st_size
        except OSError:
            pass
    return total


def cmd_gc(args):
    """gc：清理 runs 目录下满足状态与年龄条件的任务目录；默认只预览，--apply 才删除。"""
    root = Path(args.runs_dir)
    if not root.is_dir():
        _err("runs 目录不存在：%s" % root)
        return 2
    try:
        older = float(args.older_than_days)
    except (TypeError, ValueError):
        _err("older-than-days 必须是非负数：%r" % (args.older_than_days,))
        return 2
    if older < 0:
        _err("older-than-days 必须是非负数：%r" % (args.older_than_days,))
        return 2
    valid_statuses = (STATUS_PENDING, STATUS_RUNNING, STATUS_WAITING, STATUS_PAUSED, STATUS_DONE, STATUS_FAILED)
    statuses = [s.strip() for s in str(args.status).split(",") if s.strip()]
    if not statuses or any(s not in valid_statuses for s in statuses):
        _err("--status 必须是逗号分隔的状态（%s）：%r" % ("/".join(valid_statuses), args.status))
        return 2
    root_res = root.resolve()
    now = time.time()
    scanned = 0
    candidates = []
    deleted = []
    skipped = []
    for wd in sorted(p for p in root.iterdir() if p.is_dir()):
        if not (wd / "state.json").is_file() and not (wd / "steps.jsonl").is_file():
            continue
        scanned += 1
        if wd.is_symlink() or wd.resolve().parent != root_res:
            skipped.append({"workdir": str(wd), "reason": "unsafe_path"})
            continue
        store = RunStore(wd)
        store_ok = False
        try:
            try:
                store.acquire_lock(0.0)
                store_ok = True
            except RuntimeError:
                skipped.append({"workdir": str(wd), "reason": "busy"})
                continue
            try:
                st = store.load()
            except Exception as exc:  # noqa: BLE001
                skipped.append({"workdir": str(wd), "reason": "unreadable", "error": str(exc)[:200]})
                continue
            if st is None:
                skipped.append({"workdir": str(wd), "reason": "unreadable"})
                continue
            if st.status not in statuses:
                continue
            try:
                updated = float(st.updated or 0)
            except (TypeError, ValueError):
                updated = 0.0
            if updated <= 0:
                updated = (wd / "state.json").stat().st_mtime
            age_days = max(0.0, (now - updated) / 86400.0)
            if age_days < older:
                continue
            item = {"workdir": str(wd), "task_id": st.task_id, "status": st.status,
                    "age_days": round(age_days, 3), "bytes": _dir_size(wd)}
            if not args.apply:
                candidates.append(item)
                continue
            # 持锁删除目录内容（保留锁文件本身），释放锁后再移除 .lock 与空目录
            try:
                for child in list(wd.iterdir()):
                    if child.name == ".lock":
                        continue
                    if child.is_dir() and not child.is_symlink():
                        shutil.rmtree(child)
                    else:
                        child.unlink()
            except OSError as exc:
                skipped.append({"workdir": str(wd), "reason": "delete_failed", "error": str(exc)[:200]})
                continue
            deleted.append(item)
        finally:
            store.close()
        if store_ok and any(d["workdir"] == str(wd) for d in deleted):
            try:
                lock_file = wd / ".lock"
                if lock_file.exists():
                    lock_file.unlink()
                wd.rmdir()
            except OSError as exc:
                skipped.append({"workdir": str(wd), "reason": "dir_cleanup_failed", "error": str(exc)[:200]})
    info = {"root": str(root), "dry_run": not args.apply, "scanned": scanned,
            "older_than_days": older, "status": statuses, "candidates": candidates,
            "deleted": deleted, "skipped": skipped}
    print(json.dumps(info, ensure_ascii=False, indent=2))
    return 0


def _event_lines(path, tail):
    """读取 events.jsonl 的可解码非空行；tail>0 时只取末尾 N 行。"""
    if not path.exists():
        return []
    out = []
    with path.open("rb") as fh:
        for raw in fh:
            try:
                line = raw.decode("utf-8").strip()
            except UnicodeDecodeError:
                continue
            if line:
                out.append(line)
    if tail > 0:
        return out[-tail:]
    return out


def cmd_events(args):
    """events：打印事件；--follow 轮询追加，trim 重写（文件变小）时从头读。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    path = wd / "events.jsonl"
    if not path.exists():
        print("（没有 events.jsonl）")
        if not args.follow:
            return 0
    for line in _event_lines(path, max(0, args.tail)):
        print(line)
    if not args.follow:
        return 0
    pos = path.stat().st_size if path.exists() else 0
    try:
        while True:
            time.sleep(0.2)
            if not path.exists():
                continue
            size = path.stat().st_size
            if size < pos:            # 被 trim/重写：从头读
                pos = 0
            if size > pos:
                with path.open("rb") as fh:
                    fh.seek(pos)
                    data = fh.read()
                    pos = fh.tell()
                for raw in data.splitlines():
                    try:
                        line = raw.decode("utf-8").strip()
                    except UnicodeDecodeError:
                        continue
                    if line:
                        print(line, flush=True)
    except KeyboardInterrupt:
        return 0


def cmd_trim_events(args):
    """trim-events：持锁只保留最近 N 条事件并输出 JSON 统计。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    store = RunStore(wd)
    try:
        try:
            store.acquire_lock(0.0)
        except RuntimeError as exc:
            _err("workdir 正被另一个 Runner 占用：%s" % exc)
            return 3
        info = store.trim_events(keep_last=max(0, args.keep))
    finally:
        store.close()
    print(json.dumps(info, ensure_ascii=False))
    return 0


def cmd_compact(args):
    """compact：持锁把 steps.jsonl 压缩为每步最后一行，并输出 JSON 统计。"""
    try:
        wd = _need_workdir(args.workdir)
    except FileNotFoundError as exc:
        _err(str(exc))
        return 2
    store = RunStore(wd)
    try:
        try:
            store.acquire_lock(0.0)
        except RuntimeError as exc:
            _err("workdir 正被另一个 Runner 占用：%s" % exc)
            return 3
        st = store.load()
        info = store.compact(st)
    finally:
        store.close()
    print(json.dumps(info, ensure_ascii=False))
    return 0


def build_parser():
    """构建 argparse 子命令解析器。"""
    ap = argparse.ArgumentParser(prog="taskflow", description="taskflow 运维 CLI（inspect / approve / reject / cancel / pause / resume / list / cache-stats / cache-prune / gc / events / trim-events / compact）")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("inspect", help="查看任务状态、步骤、成本（read-only）")
    p.add_argument("workdir")
    p.add_argument("--json", action="store_true", dest="as_json", help="输出 JSON")
    p.set_defaults(func=cmd_inspect)
    p = sub.add_parser("metrics", help="导出任务指标（JSON / Prometheus 文本；只读，不执行步骤）")
    p.add_argument("workdir")
    p.add_argument("--format", choices=["json", "prometheus"], default="json", help="输出格式（默认 json）")
    p.add_argument("--out", default=None, help="原子写入指定文件（可选；prometheus 文本可配 node exporter textfile）")
    p.set_defaults(func=cmd_metrics)
    p = sub.add_parser("approve", help="批准处于 waiting 的人工确认步骤")
    p.add_argument("workdir")
    p.add_argument("--note", default="", help="批准备注")
    p.add_argument("--by", default="", help="审批人标识（记录到 waiting_input.approved_by 与事件）")
    p.add_argument("--data", default=None, help="人工修改后的步骤结果（JSON 字符串；恢复时不再执行该步）")
    p.add_argument("--data-file", default=None, help="从文件读取人工修改后的步骤结果 JSON")
    p.add_argument("--source", default="manual", help="人工覆盖结果的 source（默认 manual）")
    p.add_argument("--notify-url", default=None, help="审批事件 webhook 通知 URL（http/https）")
    p.add_argument("--notify-timeout", type=float, default=5.0, help="webhook 超时秒数（默认 5）")
    p.set_defaults(func=cmd_approve)
    p = sub.add_parser("reject", help="拒绝处于 waiting 的人工确认步骤（置 failed）")
    p.add_argument("workdir")
    p.add_argument("--note", default="", help="拒绝原因")
    p.add_argument("--by", default="", help="审批人标识（记录到事件/trace）")
    p.add_argument("--notify-url", default=None, help="拒绝事件 webhook 通知 URL（http/https）")
    p.add_argument("--notify-timeout", type=float, default=5.0, help="webhook 超时秒数（默认 5）")
    p.set_defaults(func=cmd_reject)
    p = sub.add_parser("cancel", help="取消运行中的任务（写取消请求）或直接取消 waiting 任务")
    p.add_argument("workdir")
    p.add_argument("--note", default="", help="取消原因/备注")
    p.set_defaults(func=cmd_cancel)
    p = sub.add_parser("pause", help="暂停运行中的任务（写 .pause 请求，在途步骤收尾后置 paused）")
    p.add_argument("workdir")
    p.add_argument("--note", default="", help="暂停原因/备注")
    p.set_defaults(func=cmd_pause)
    p = sub.add_parser("resume", help="把 paused 任务恢复为 running（再用脚本 run() 续跑）")
    p.add_argument("workdir")
    p.set_defaults(func=cmd_resume)
    p = sub.add_parser("list", help="列出 runs 目录下的任务总览（只读）")
    p.add_argument("runs_dir", nargs="?", default=".")
    p.add_argument("--json", action="store_true", dest="as_json", help="输出 JSON")
    p.set_defaults(func=cmd_list)
    p = sub.add_parser("cache-stats", help="只读查看动作缓存文件条目数/字节数")
    p.add_argument("cache_file")
    p.add_argument("--json", action="store_true", dest="as_json", help="输出 JSON")
    p.set_defaults(func=cmd_cache_stats)
    p = sub.add_parser("cache-prune", help="按 TTL/最大条目数清理缓存（默认预览；--apply 才重写）")
    p.add_argument("cache_file")
    p.add_argument("--max-entries", type=int, default=None, help="最多保留最近 N 条")
    p.add_argument("--ttl-seconds", type=float, default=None, help="删除 ts 距今超过 N 秒的条目")
    p.add_argument("--apply", action="store_true", help="真正重写缓存文件；不加则只预览")
    p.set_defaults(func=cmd_cache_prune)
    p = sub.add_parser("gc", help="清理 runs 目录下的旧任务目录（默认预览；--apply 才删除）")
    p.add_argument("runs_dir")
    p.add_argument("--older-than-days", type=float, default=7.0, help="只清理最后更新超过 N 天的已结束任务（默认 7）")
    p.add_argument("--status", default="done,failed", help="逗号分隔的待清理状态（默认 done,failed）")
    p.add_argument("--apply", action="store_true", help="真正删除；不加则只输出候选")
    p.set_defaults(func=cmd_gc)
    p = sub.add_parser("events", help="打印/跟踪 events.jsonl")
    p.add_argument("workdir")
    p.add_argument("--tail", type=int, default=20, help="只显示最后 N 条（0=全部）；默认 20")
    p.add_argument("--follow", action="store_true", help="持续跟踪新事件（Ctrl+C 退出）")
    p.set_defaults(func=cmd_events)
    p = sub.add_parser("trim-events", help="裁剪 events.jsonl，只保留最近 N 条")
    p.add_argument("workdir")
    p.add_argument("--keep", type=int, default=1000)
    p.set_defaults(func=cmd_trim_events)
    p = sub.add_parser("compact", help="压缩 steps.jsonl journal（每步只留最新一行）")
    p.add_argument("workdir")
    p.set_defaults(func=cmd_compact)
    return ap


def main(argv=None):
    """CLI 入口：修复控制台编码兼容后分派子命令，返回退出码。"""
    # Windows 非中文代码页（如 cp1252）控制台/管道写中文会抛 UnicodeEncodeError；
    # 让 CLI 的输出永不因编码崩掉（不可编码字符替换为 ?），退出码保持正常。
    for _stream in (sys.stdout, sys.stderr):
        try:
            _stream.reconfigure(errors="replace")
        except Exception:  # noqa: BLE001
            pass
    ap = build_parser()
    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
