# -*- coding: utf-8 -*-
"""轨迹日志（trace）：每发生一件事写一行 JSONL，供回放/归因/统计。

为什么要单独一层：
    出问题时人最想知道的是「这一步为什么失败」，而不是「最终答案对不对」。
    结构化轨迹（谁、哪步、耗时、tokens、是否命中缓存、是否重试、错误信息）
    就是 agent 系统里的「黑匣子」——没有它，多步任务只能靠人肉猜。
"""
import json
import threading
import time
from pathlib import Path


class Trace:
    """JSONL 轨迹；同时提供内存汇总，方便直接打印。"""

    def __init__(self, path=None, max_rows=None):
        if max_rows is not None and (isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows < 1):
            raise ValueError("max_rows 必须是正整数或 None：%r" % (max_rows,))
        self.path = Path(path) if path else None
        self.max_rows = max_rows
        self.rows = []
        self._fh = None
        self._lock = threading.Lock()      # 并行模式下多个 worker 会同时 log（retry/fallback）

    def log(self, event: str, **fields):
        """记录一条轨迹：追加内存 rows，有 path 时同时写 JSONL；线程安全。"""
        row = {"ts": round(time.time(), 3), "event": event, **fields}
        with self._lock:
            self.rows.append(row)
            if self.max_rows is not None and len(self.rows) > self.max_rows:
                del self.rows[:len(self.rows) - self.max_rows]   # 只保留最近 max_rows 条（内存有界）
            if self.path is not None:
                if self._fh is None:
                    self.path.parent.mkdir(parents=True, exist_ok=True)
                    self._fh = self.path.open("a", encoding="utf-8")
                self._fh.write(json.dumps(row, ensure_ascii=False) + "\n")
                self._fh.flush()
        return row

    def close(self):
        """关闭轨迹文件句柄（可重复调用）。"""
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def summary(self):
        """粗粒度汇总：步数 / 重试 / 降级 / 缓存命中 / 等待人工。"""
        out = {"events": len(self.rows), "steps": 0, "retries": 0,
               "fallbacks": 0, "cache_hits": 0, "waits": 0, "failures": 0}
        for r in self.rows:
            ev = r.get("event")
            if ev == "step_ok":
                out["steps"] += 1
            elif ev == "retry":
                out["retries"] += 1
            elif ev == "fallback":
                out["fallbacks"] += 1
            elif ev == "cache_hit":
                out["cache_hits"] += 1
            elif ev == "wait":
                out["waits"] += 1
            elif ev == "step_fail":
                out["failures"] += 1
        return out
