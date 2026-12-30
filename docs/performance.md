# 性能与上限（2026-12-30 优化前后对比）

> 基线：v0.1.1（commit `6b26899`，旧格式：步骤数据内联在 `state.json`，每步整份重写；key 每次对全部 prior 做 JSON 指纹）
> 优化：v0.2.1（`key_scheme=2`：`state.json` 只放任务级字段 + `steps.jsonl` 追加式 journal + 增量指纹链 + 流程结果可选缓存 + DONE 自动 compact）
> 环境：Windows 11 / Python 3.12 / 本地 SSD / 单进程；同一台机器、同一份基准脚本（`benchmarks/bench.py`）跑两遍。
> 时间绝对值随机器变化；看同一行「优化前 vs 优化后」的倍数即可。

## 一、总览

| 负载 | 优化前 | 优化后 | 提速 |
|---|---:|---:|---:|
| 200 步 × 1KB | 1.278s | 0.810s | 1.6× |
| 400 步 × 1KB | 3.557s | 1.620s | 2.2× |
| 800 步 × 1KB | 11.256s | 3.269s | 3.4× |
| **1600 步 × 1KB** | **39.004s** | **6.873s** | **5.7×** |
| 200 步 × 100KB | 18.548s | 1.113s | **16.7×** |
| 800 步已完成、幂等复跑 | 17.171s | **0.101s** | **170×** |
| 单步 50MB 结果（run / 幂等复跑） | 0.598s / 0.762s | 0.72s / **0.30s** | ~1× / 2.5× |
| 200 个串行 WAITING gate（approve+run） | 5.696s | 4.582s | 1.2× |
| 1600 步 `RunStore.load()` | 0.012s | 0.019s | 0.6×（略慢：要扫 journal） |

- 优化前 1600 步耗时是 800 步的 3.5 倍（超线性，O(N²)）；优化后是 2.1 倍（接近线性，每步约 4.3ms，主要是 journal 的一次 fsync）。
- 800 步「零调用复跑」从 17s 降到 0.1s：不再每步重写全量 state、也不再每步重算全量指纹。
- 总磁盘占用基本不变（1600 步 ×1KB ≈ 2.15MB 目录），只是从「一个不断重写的大 `state.json`」变成「小 `state.json` + 只追加的 `steps.jsonl`」。
- 200 gate 仍偏慢（每次 `approve()+run()` 会从 0 重扫并写 3 次小文件）；正常几十个 gate 无感。

## 二、优化前瓶颈（800 步 cProfile）

| 热点 | 占比 | 原因 |
|---|---:|---|
| `RunStore.save()` | ~24.5s / 26.8s（cProfile 含开销） | 每步 `dataclasses.asdict` 深拷贝全部步骤 + `json.dumps` 整份状态 + fsync + 原子替换 |
| `fingerprint()` | ~1.45s | 每步把前面所有结果重新 JSON 序列化 |

即：**写入量 = 数据量 × 步数 ≈ O(N²)**；1600 步 ×1KB 时累计序列化/写盘约 1.3GB。

## 三、优化后做法（`key_scheme=2`，新任务自动启用）

1. **`state.json` 变小**：只存 `task_id / status / cursor / waiting_* / approved_* / error / created / updated / key_scheme`（< 1KB），只在 run 开始、WAIT、failed、approve、done 等状态切换时写。
2. **`steps.jsonl` 追加式 journal**：每完成一步追加一行 `{"name": 步骤名, "state": {key, ok, data, data_fp, tokens, cost_si, attempts, source, ts, error}}`；只追加不重写，单步成本 = 该步数据量 + 一次 fsync；同一步重跑会再追加一行，加载时「最后一行生效」。
3. **增量指纹链**：`data_fp = fingerprint(step_result)` 只对当前步算一次；`chain = H(chain, step_name, data_fp)`；当前步 key = `fingerprint({step, ctx_fp, prior_chain})`。前序结果/code 输入变化 → 链变 → 后续 key 全变，语义与旧「全量 prior 指纹」一致，但每步 O(1)。
4. **恢复**：scheme=2 的任务每次 `run()` 从 0 重扫——journal 里已有且 key 一致的步骤直接跳过（不执行、不写盘），所以 `state.json` 不必每步更新 cursor；journal 尾部半行被忽略，被杀时正在执行的那一步最多重跑一次（at-least-once）。
5. **旧任务不强制迁移**：`state.json` 没有 `key_scheme` 的旧任务按 scheme=1 处理（旧 key 算法 + 内联数据格式），升级后照常跳过已完成步骤；只有新任务用新格式。
6. **DONE 自动 compact（v0.2.1）**：任务完成时把 journal 压成「每步只留最后一行」；如果本来就没有重复行（首次完成 / 幂等复跑）则跳过重写，所以 50MB 大结果不会每次 DONE 都重写整份数据。也可手动 `RunStore(workdir).compact()`。

### 收尾压缩效果（200 步 × 1KB，改 context 反复重跑）

| 时机 | 目录大小 |
|---|---:|
| 首次跑完 | 268 KB |
| 改 context 重跑第 2 次后（自动 compact） | 291 KB（不压缩约 538 KB） |
| 再跑第 3 次后 | 315 KB（增长来自 events.jsonl 每次 200 条事件，约 +24KB/次；journal 保持每步一行） |

## 四、当前状态与边界（优化后仍在）

| 项 | 现状 | 缓解方式 |
|---|---|---|
| 长链路 | **≈线性**：每步一次 journal fsync + 小事件写；1600 步约 7s（本机） | 换 Linux SSD 一般更快；极长链路可考虑批量 journal，但会牺牲逐步持久性 |
| 每步 payload | 步骤函数仍拿到**前面所有结果**的 `prior`（引用，不深拷贝）；若步骤自己把 prior 全序列化，仍是 O(N²) | 下一步可给 `Step(needs=[...])` 按需取前置结果 |
| 大结果 | 数据仍在 journal 内联；50MB 单结果/幂等复跑约 0.7s/0.3s，内存峰值约 2.5×；DONE 时无重复行会跳过 compact 重写 | 约定大产物只存路径/URL，不把二进制/大 JSON 放 `StepResult.data` |
| 并发写同一 workdir | **不支持**：两个 Runner 都报 done，但 journal 会互相穿插/覆盖（实测 40 次调用只留 34 条，状态混杂） | 单写者；不要多进程/多线程共用目录；要并发换存储/调度 |
| 崩溃语义 | at-least-once：正在执行的一步可能重跑一次 | 步骤副作用做幂等（key/幂等表） |
| events.jsonl | 每条 open+write+flush；约 2.6k 条/s（50k 条约 19s 前测） | 量大时批量 flush；普通任务每步 1 条无感 |
| 缓存 | 仅 `Step(cache=True)` + `cache_dir`；按键命中不含代码版本；fallback/manual 不缓存 | 改步骤实现时清缓存/换 cache_dir |
| 旧任务（scheme=1） | 仍用旧格式（O(N²) 慢），兼容优先 | 如需变快可新建任务目录重跑，或后续写离线迁移脚本 |
| journal 重复行 | DONE 自动 compact；运行中途手动 `RunStore.compact()`；events.jsonl 仍随每次运行追加（很小） | 长期高频重跑可定期归档 events |

## 五、复现

```bash
# 旧版基线（在临时目录 checkout 6b26899）
git worktree add /tmp/taskflow-old 6b26899      # 或 git archive 导出
python benchmarks/bench.py /tmp/taskflow-old/src baseline /tmp/before.json
python benchmarks/bench.py src optimized /tmp/after.json
```
