# -*- coding: utf-8 -*-
"""动作缓存：把「贵的一次调用」的结果按 key 落盘，重跑时直接复用。

为什么需要：
    多步 agent 任务里，崩在最后一步意味着前面几步的模型调用全白花。
    把每步结果按「输入指纹」存下来，重启后同输入直接命中缓存：
    零成本、零延迟、结果完全一致（确定性重放）。

为什么用 JSONL 追加写而不是数据库：
    单机、单写者、数据量小（一次任务几十到几百条）。追加写崩溃时最多丢最后半行，
    读取时跳过坏行即可；换数据库反而增加了部署和备份负担。
"""
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path


def fingerprint(value) -> str:
    """把任意输入压成稳定的短指纹（key 用）。

    用「排序后的 JSON 再 sha1」而不是 Python hash()：后者每次进程启动都不同，
    跨进程重放就永远命中不了。
    """
    if isinstance(value, (dict, list)):
        raw = json.dumps(value, ensure_ascii=False, sort_keys=True)
    else:
        raw = str(value)
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:20]


def chain_fingerprint(prev: str, step: str, data_fp: str) -> str:
    """增量指纹链（key_scheme=2）：把「上一步链值 + 步骤名 + 这一步结果的指纹」压成新链值。

    这样第 i 步的 key 只依赖前 i-1 步的链值（O(1)），不必每一步把前面所有结果重新 JSON 序列化；
    任何前序结果变了 → 它的 data_fp 变 → 后续链值/key 全变（语义与旧的全量 prior 指纹一致）。
    """
    raw = "%s\n%s\n%s" % (prev, step, data_fp)
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:20]


class Cache:
    """JSONL 动作缓存（键值均为字符串/可 JSON 化对象）。"""

    def __init__(self, path, max_entries=None, ttl_seconds=None, policy="fifo", max_entry_bytes=None):
        if max_entries is not None:
            max_entries = int(max_entries)
            if max_entries <= 0:
                raise ValueError("max_entries 必须为正整数或 None")
        if policy not in ("fifo", "lru"):
            raise ValueError("policy 必须是 'fifo' 或 'lru'：%r" % (policy,))
        if ttl_seconds is not None and (isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, (int, float))
                                        or ttl_seconds <= 0):
            raise ValueError("ttl_seconds 必须是正数或 None：%r" % (ttl_seconds,))
        if max_entry_bytes is not None and (isinstance(max_entry_bytes, bool)
                                            or not isinstance(max_entry_bytes, int) or max_entry_bytes <= 0):
            raise ValueError("max_entry_bytes 必须是正整数或 None：%r" % (max_entry_bytes,))
        self.path = Path(path)
        self.max_entries = max_entries
        self.ttl_seconds = float(ttl_seconds) if ttl_seconds is not None else None
        self.policy = policy
        self.max_entry_bytes = max_entry_bytes
        self.data = {}
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.expirations = 0
        self._tombstones = 0
        self._fh = None
        self._load()

    def _is_expired(self, row):
        """TTL 是否已过期（ttl_seconds=None 时永不过期；缺失/非法 ts 按过期处理）。"""
        if self.ttl_seconds is None:
            return False
        try:
            ts = float((row or {}).get("ts") or 0)
        except (TypeError, ValueError):
            return True
        return (time.time() - ts) > self.ttl_seconds

    def _load(self):
        """从 JSONL 加载缓存：坏行/非法 UTF-8 跳过，兼容旧 {"h","r"} 格式与墓碑。"""
        if not self.path.exists():
            return
        # 二进制逐行 + 每行单独 decode：坏 UTF-8 行只跳过该行，不使整份缓存加载失败
        with self.path.open("rb") as fh:                   # 逐行流式读，避免整份缓存进内存
            for raw in fh:
                try:
                    line = raw.decode("utf-8").strip()
                except UnicodeDecodeError:
                    continue
                if not line:
                    continue
                try:
                    row = json.loads(line)
                except Exception:  # noqa: BLE001  崩溃时的半行，跳过
                    continue
                # 合法 JSON 但不是对象（123/null/数组/字符串）或 key 不可哈希：按坏行跳过，
                # 否则缓存加载会抛 TypeError，让「缓存只是优化」的承诺失效。
                if not isinstance(row, dict):
                    continue
                # 兼容旧格式（{"h": 指纹, "r": 结果}）：早期狼人杀缓存就是这么存的，
                # 不兼容的话升级后旧缓存全失效，重放会白花钱。
                if "k" in row:
                    key = row.get("k")
                    if key is None:
                        continue
                    try:
                        hash(key)
                    except TypeError:          # list/dict 等不可哈希 key 无法进内存表
                        continue
                    if row.get("d"):
                        self.data.pop(key, None)     # 墓碑：该 key 已被淘汰
                    else:
                        if self._is_expired(row):
                            continue
                        self.data[key] = row
                elif "h" in row:
                    key = row.get("h")
                    if key is None:
                        continue
                    try:
                        hash(key)
                    except TypeError:
                        continue
                    legacy = {"k": key, "v": row.get("r", ""),
                              "t": row.get("t", 0), "ts": row.get("ts", 0)}
                    if self._is_expired(legacy):
                        continue
                    self.data[key] = legacy

    def get(self, key):
        """命中返回缓存值（可能是任何 JSON 值），未命中返回 None。"""
        row = self.data.get(key)
        if row is None:
            self.misses += 1
            return None
        if self._is_expired(row):
            self.data.pop(key, None)
            self.expirations += 1
            self.misses += 1
            return None
        if self.policy == "lru":
            self.data.pop(key, None)
            self.data[key] = row          # 命中移到末尾：dict 顺序即最近使用顺序
        self.hits += 1
        return row.get("v")

    def has(self, key) -> bool:
        """key 是否在活跃缓存中（不改变命中/未命中统计）。"""
        row = self.data.get(key)
        if row is None:
            return False
        if self._is_expired(row):
            self.data.pop(key, None)
            self.expirations += 1
            return False
        return True

    def put(self, key, value, tokens: int = 0):
        """写入 key→value：已存在则直接返回；序列化/落盘成功后才更新内存。

        配置 max_entries 时按 policy 淘汰（FIFO=最早插入；LRU=最久未使用），写墓碑；
        ttl_seconds 使条目过期不可读；max_entry_bytes 拒绝单条序列化后超限的写入；墓碑过多时自动 compact。
        """
        if key in self.data:
            if not self._is_expired(self.data[key]):
                return
            self.data.pop(key, None)
            self.expirations += 1
        row = {"k": key, "v": value, "t": int(tokens or 0), "ts": time.time()}
        # 先序列化/落盘，成功后再更新内存：之前先写 self.data，
        # 值不可 JSON 化时会抛异常但内存里已经留下“命中”，重启后却消失。
        line = json.dumps(row, ensure_ascii=False) + "\n"
        if self.max_entry_bytes is not None and len(line.encode("utf-8")) > self.max_entry_bytes:
            raise ValueError("缓存条目超过 max_entry_bytes 限制（%d > %d 字节）"
                             % (len(line.encode("utf-8")), self.max_entry_bytes))
        # 写入前清掉已过期条目（避免让过期条目占着容量/被当作活跃条目淘汰），并写墓碑防复活
        expired_keys = [k for k, r in list(self.data.items()) if self._is_expired(r)]
        for dead in expired_keys:
            self.data.pop(dead, None)
            self.expirations += 1
        # 序列化成功后再淘汰（避免值不合法却把旧缓存挤掉）
        evicted = []
        if self.max_entries is not None:
            while len(self.data) >= self.max_entries and self.data:
                oldest = next(iter(self.data))
                del self.data[oldest]
                self.evictions += 1
                self._tombstones += 1
                evicted.append(oldest)
        for oldest in evicted:
            self._write_line(json.dumps({"k": oldest, "d": 1, "ts": int(time.time())},
                                        ensure_ascii=False) + "\n")
        for dead in expired_keys:
            self._write_line(json.dumps({"k": dead, "d": 1, "ts": int(time.time())},
                                        ensure_ascii=False) + "\n")
        self._write_line(line)
        self.data[key] = row
        # 墓碑太多时自动 compact（重写为只剩活跃条目），避免文件只增不减
        if self._tombstones > max(64, len(self.data)):
            self.compact()

    def _write_line(self, line):
        """追加一行并 flush；第一次写入时惰性打开文件。"""
        if self._fh is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = self.path.open("a", encoding="utf-8")
        self._fh.write(line)
        self._fh.flush()

    def compact(self):
        """原子重写缓存文件：只保留当前活跃条目（去掉墓碑与被淘汰旧行）。"""
        self.close()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(self.path.parent), prefix=".tmp_cache_", suffix=".jsonl")
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
                for row in self.data.values():
                    fh.write(json.dumps(row, ensure_ascii=False) + "\n")
                fh.flush()
            os.replace(tmp, self.path)
        finally:
            if os.path.exists(tmp):
                try:
                    os.remove(tmp)
                except OSError:
                    pass
        self._tombstones = 0
        return {"entries": len(self.data), "bytes": self.path.stat().st_size if self.path.exists() else 0}

    def close(self):
        """关闭缓存文件句柄（可重复调用）。"""
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def stats(self):
        """返回缓存统计：entries / hits / misses / evictions / expirations / hit_rate。"""
        total = self.hits + self.misses
        return {"entries": len(self.data), "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "expirations": self.expirations,
                "hit_rate": round(self.hits / total, 3) if total else 0.0}
