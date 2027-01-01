# 全量验证报告（v0.15.0）

> 日期：2026-12-31（2027-01-01 补充 20+2 分钟浸泡与 `state.json` ENOSPC 注入；2027-01-02 补充 Windows 原生 CUDA 编译/真机验证） · 范围：**本机所有能够执行的自动化测试、示例、CLI、安装包、基准、压力、故障注入与 GPU 真机验证**，以及通过 Docker Desktop（Linux 容器、GPU 透传）补齐的 **ASan/UBSan** 与 **CUDA C++（nvcc）** 验证。仍无法执行的项目在文末单独列出，不做「已验证」声明。
>
> 环境：
> - Windows 11、16 核 CPU、Python 3.12.10、Go 1.23.4、MSYS2 g++ 16.2、NVIDIA RTX 3060 Laptop GPU（6GB）、驱动 616.56（CUDA UMD 13.4）。
> - 主环境为纯 CPU 依赖；Python GPU 验证在独立 venv `D:\tmp\tf_gpu_venv`（CuPy 14.3.0 + `torch 2.9.1+cu126` + NVIDIA 运行库 wheel）。
> - 容器工具：Docker Desktop（Linux 容器，`--gpus all` 可透传 RTX 3060）；ASan/UBSan 用 Debian `python:3.12-slim` + g++ 14.2；CUDA C++ 用 Debian `nvidia-cuda-toolkit 12.4.131~12.4.1`（nvcc 12.4.131、g++-13）编译，参考 worker 在容器内运行；Linux Go 调度器由 Windows 上的 Go 交叉编译得到。

## 1. 自动化测试

| 项 | 命令 | 结果 |
|---|---|---|
| Python 全量（主环境） | `python -m pytest tests/ -q` | **115 passed, 6 skipped**（45.64s）。skip = 1 条 POSIX 锁边界 + 5 条 GPU 测试（主环境无 CuPy / CUDA torch，各自 skip） |
| Python 全量（GPU venv） | `python -m pytest tests/ -q` | **120 passed, 1 skipped**（53.91s，2 条第三方 DeprecationWarning）。skip 为 POSIX 锁边界；5 条 GPU 测试全部通过 |
| GPU 测试单跑（GPU venv） | `python -m pytest tests/test_gpu_worker.py -q` | **5 passed**（20.29s） |
| Go vet | `go vet -C hybrid/go_scheduler ./...` | 通过（exit 0） |
| Go 单测 | `go test -C hybrid/go_scheduler -count=1 ./...` | **ok**（2.760s；7 Test + 2 Fuzz 用例集） |
| Go FuzzHash | `go test ... -run=^$ -fuzz=FuzzHash -fuzztime=8s` | **PASS**（14.780s 含编译） |
| Go FuzzPrimes | `go test ... -run=^$ -fuzz=FuzzPrimes -fuzztime=8s` | **PASS**（8.355s） |
| Go race 单测 | `go test -C hybrid/go_scheduler -race -count=1 ./...` | **ok**（9.399s，Windows 上使用 MSYS gcc 也跑通） |
| Go race 浸泡 | `python benchmarks/hybrid_race_check.py --go-bin D:\tmp\go_scheduler_race.exe --rounds 3 --jobs-per-round 160 --seed 20261231` | **3 轮 / 480 作业 / race_lines=0 / problems=0** |
| C++ 构建 | `powershell -ExecutionPolicy Bypass -File hybrid\build.ps1` | 通过；`hybrid/bin/go_scheduler.exe`（3,515,392 B）+ `cpu_worker.exe`（137,232 B） |
| C++ 参数 fuzz | `python benchmarks/hybrid_cpp_fuzz.py --bin hybrid\bin\cpu_worker.exe --iterations 200 --seed 20261231` | **cases=236（rc0=42 / rc2=194）bad=0** |
| C++ 加固构建 + fuzz | `g++ -O2 -std=c++17 -D_GLIBCXX_ASSERTIONS -fstack-protector-strong -D_FORTIFY_SOURCE=2`，再 `hybrid_cpp_fuzz.py --iterations 100` | 构建通过；**cases=136 bad=0** |
| **C++ ASan/UBSan（Docker Linux）** | 容器 `python:3.12-slim` + `apt-get install g++`（Debian g++ 14.2.0）；`g++ -O1 -g -std=c++17 -fsanitize=address,undefined -fno-omit-frame-pointer -o /work/cpu_worker_san /work/cpu_worker.cpp`，再 `python /work/hybrid_cpp_fuzz.py --bin /work/cpu_worker_san --iterations 200 --seed 20261231` | 构建通过；**cases=236（rc0=42 / rc2=194）bad=0**，stderr 无 ASan/UBSan/LSan 报告 |

> 本机 Windows MSYS 工具链仍缺 `libasan`/`libubsan`（原生 g++ 链接失败），因此 ASan/UBSan 改用 Docker Linux g++ 14.2 完成；这已覆盖此前无法验证的 sanitizer 项。

## 2. 示例、CLI 与安装包

| 项 | 结果 |
|---|---|
| `examples/demo.py`（重试/确认/续跑/幂等） | exit 0，结论「✅ 重试/确认/续跑/幂等 全部符合预期」 |
| `examples/hybrid_demo.py`（Go 内置 job） | exit 0；幂等复跑 `状态=done 耗时=0.0762s 提交 Go 作业=0` |
| `examples/native_worker_demo.py`（Go 池） | exit 0；`merge={'primes': 365749, 'hash': 'f64cb7694993ff25'}`，幂等复跑提交 0 |
| `examples/native_worker_demo.py --no-go`（Python 保底） | exit 0；结果与 Go 池一致，幂等复跑提交 0 |
| `examples/gpu_worker_demo.py --device cpu --backend torch` | exit 0；Go 池 7.821s，结果正确，幂等复跑提交 0（CPU 协议 smoke） |
| `examples/gpu_worker_demo.py --device cuda --backend cupy` | exit 0；**Go 池 0.794s**，结果正确，幂等复跑提交 0 |
| 同上 `--go-bin` 指向不存在文件（Python 保底） | exit 0；**0.742s**，结果一致，幂等复跑提交 0 |
| `examples/gpu_worker_demo.py --device cuda --backend torch` | exit 0；**Go 池 2.259s**，结果正确，幂等复跑提交 0 |
| 同上 + Python 保底 | exit 0；**2.238s**，结果一致，幂等复跑提交 0 |
| **CUDA C++ worker 直接协议**（容器内 `cuda_worker --daemon`） | 输出 `{"op":"ready"}`；`t1` n=1000000 → `sum=333332833333500000`；坏 mode 返回 `ok:false` 后 worker 仍可复用；`t2` n=1000001 → `sum=333333833333500000`；`device=NVIDIA GeForce RTX 3060 Laptop GPU`、`backend=cuda-cpp` |
| **`examples/cuda_worker_demo.py`（Python 保底）** | **`状态=done 0.546s`**；两个 sum 正确；`source=native:cuda_sum_sq`；幂等复跑提交 0 |
| **`examples/cuda_worker_demo.py`（Go 池）** | **`状态=done 0.492s`**；两个 sum 一致；幂等复跑提交 0 |
| `examples/cli_smoke.py`（安装后的 console script） | 通过：`taskflow --help` 与 `python -m taskflow --help` 均正常 |
| CLI 在 cp1252 代码页下输出中文帮助 | exit 0（`reconfigure(errors="replace")` 生效，不抛 `UnicodeEncodeError`） |
| wheel 构建 | `pip wheel .` 构建 **`agent_taskflow-0.15.0-py3-none-any.whl`（73,173 字节）**，全新 venv 安装成功（`importlib.metadata.version == 0.15.0`） |
| 全新 venv 安装 + 运行 + CLI + inspect | `pip install --no-index --no-deps` 后运行 2 步任务 `done`、成本汇总正确（tokens 2 / cost_si 3 / steps 2）；`examples/cli_smoke.py` 通过；`taskflow inspect --json` 正常 |

## 3. 基准、压力与故障注入

| 项 | 结果 |
|---|---|
| `benchmarks/bench.py src v0.15.0 ... fast` | 完成（chain 200/400/800/1600 = 0.028/0.050/0.112/0.328s；wide_200x100k 0.153s（19.6MB）；rerun_800 0.040s；huge_50mb 0.466/0.592s；gates_200 4.584s；load_1600 0.022s） |
| `benchmarks/hybrid_bench.py --repeat 2` | 完成：Go hash 10M×10×8 workers=8 **0.213s**；primes 40M×4 workers=4 **0.171s**；混合 DAG **0.144s**；幂等复跑 8 job **0.0710s / 提交 0**；200 go sleep(0) 0.113s vs 200 Python 空步骤 0.035s |
| `benchmarks/local_extreme.py` | **cases=7 failures=0**：2 万独立步 1.590s（12,576 步/s，RSS 159→161MB）；5 千步串行链 0.282s；20×50 全连接 DAG 1001 步 0.149s；100×1MB 结果 0.971s；Go 2 万 sleep(0) 作业 3.645s（5,487 job/s）；1000 个 Go hash 作业 0.274s |
| `benchmarks/hybrid_stress.py` | **全部压力场景通过**：吞吐/CPU 饱和/大 DAG/超时风暴/长作业/热池复用泄漏；kill Go 后 64 个 hash 长作业首轮 failed、新调度器恢复 done（64 步，4.31s）；超额提交 1300 个 sleep 作业 0.940s 全落盘、无挂起 |
| `benchmarks/hybrid_security_probe.py` | exit 0，`failures=[]`；预期内的信任边界复现：审批/日志/缓存伪造、硬链接写穿、Windows 锁文件不可删除、超大步骤名触发 Go fail-closed |
| `benchmarks/hybrid_soak.py` 2 分钟主浸泡（workers=8，seed=20261231，gate-every 7，chaos-every 500，fsync-every 20） | **120.1s / 1,170 周期（normal 1,168 / waiting 167 / chaos 2）/ 23,551 步 / 18,728 Go 作业 / 0 失败**；缓存命中 1,167；kill Go 2/2 恢复；**196.17 步/s**；周期 p50 84.8ms / p95 172.6ms / max 853.8ms / avg 98.5ms；Go RSS 6.3→12.1MB（峰 12.6）；Py 24.2→24.9MB；线程 4–6 |
| `benchmarks/hybrid_soak.py` 2 分钟 chaos（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10） | **120.0s / 920 周期（normal 890 / waiting 153 / chaos 30）/ 18,313 步 / 14,840 Go 作业 / 0 失败**；缓存命中 889；**kill Go 30/30 恢复**；**152.55 步/s**；周期 p50 84.7ms / p95 246.5ms / max 875.0ms / avg 125.5ms；Go RSS 6.3→8.1MB（峰 10.9）；Py 24.2→24.8MB；线程 2–7 |

> 更长的 12 分钟主浸泡 + 2 分钟 chaos 结果仍保留在 `docs/hybrid_soak_long_results.json` / `docs/hybrid_soak_long_chaos_results.json`（v0.12.0 运行：7,393 周期 / 148,892 步 / 0 失败；31/31 kill Go 恢复）。v0.15.0 的改动是新增 CUDA worker 示例与文档，未改运行时代码；基准/浸泡数字沿用 v0.14.0 当前运行时验证结果。
>
> **2027-01-01 更长浸泡（当前代码，16 核 Windows）**：20 分钟主浸泡（workers=8，seed=20261231，gate-every 7，chaos-every 2000，fsync-every 20）12,211 周期（normal 12,205 / waiting 1,744 / chaos 6）/ 245,916 步 / 195,400 个 Go 作业 / **0 失败** / kill Go **6/6 恢复** / 缓存命中 12,204 / **204.92 步/秒** / 周期 p50 78.7ms、p95 171.1ms、max 863.4ms / Go RSS 6.3→12.4MB（max 13.1）/ Py RSS 25.9→26.2MB（max 26.5）；2 分钟高频 chaos（seed=99，gate-every 5，chaos-every 30，fsync-every 10）936 周期（normal 905 / waiting 156 / chaos 31）/ 18,628 步 / 15,100 个 Go 作业 / **0 失败** / **kill Go 31/31 恢复** / **155.22 步/秒** / p50 86.2ms、p95 215.6ms、max 867.6ms。结果：`docs/hybrid_soak_20min_results.json`、`docs/hybrid_soak_20min_chaos_results.json`。**仍不是 24h**；断电/真实磁盘满/真实权限错误的长跑故障注入仍未做。
>
> **2027-01-01 写失败注入扩展**：`tests/test_fault_injection.py::test_write_failure_fail_fast_then_recover` 增加 `state.json` 模拟 ENOSPC 原子写失败：`OSError` fail-fast、旧 state.json 保持完整、锁释放，恢复后只补未完成步骤。

> **2027-01-01 P2 生产验证补强（当前代码，本机 16 核 Windows）**：
> - `benchmarks/p2_soak.py` **3 分钟 P2 特性综合浸泡**（workers=4，seed=20270101，gate-every 5，chaos-every 15，fsync-every 20）：**180.2s / 1,241 周期（normal 1,159 / gate 166 / chaos 82）/ 6,535 步 / 1,159 个 Go 提交 / 0 失败**；kill Go 自动回退 **82/82 成功**；webhook **wait 166 / approve 166**；metrics 校验 **1,159/1,159**（tokens=4、cost_si=8、steps_planned）；p50 84.1ms / p95 703.1ms / max 734.9ms；36.27 步/s；Py RSS 29.9→32.2MB（峰 32.8）；线程 3..9。结果：`docs/p2_soak_results.json`。
> - `benchmarks/hybrid_soak.py` **2 分钟 chaos 复跑（P2-5 新语义）**（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10）：**120.1s / 875 周期（normal 846 / waiting 145 / chaos 29）/ 17,413 步 / 13,768 个 Go 提交 / 0 失败**；kill Go 自动回退 **29/29 成功**（同一次 run 完成，检查 scheduler_fallback 事件）；缓存命中 845；p50 84.1ms / p95 279.7ms / max 866.6ms；145.04 步/s；Py RSS 27.7→28.8MB（峰 28.9）；Go RSS 6.3→9.5MB（峰 11.0）；线程 2..12。结果：`docs/hybrid_soak_p2_chaos_results.json`。
> - 写失败注入扩展：`tests/test_fault_injection.py::test_write_failure_fail_fast_then_recover` 新增 `state.json.bak` 模拟 ENOSPC：state.json 写成功、备份写失败时 `OSError` fail-fast；恢复后不重复已完成步骤。

## 4. GPU 真机验证汇总

完整环境、复现命令与边界见 [gpu_verification.md](gpu_verification.md)。要点：

- **CuPy 14.3.0**（无需 nvcc；补 `nvidia-cuda-nvrtc-cu12` / runtime / cublas wheel）：直接计算 `sum(x*x)=333332833333500000`、`1024×1024 ones matmul=1073741824.0`；Go 池 0.794s / Python 保底 0.742s；幂等复跑 0 提交。
- **PyTorch 2.9.1+cu126**：`cuda_available=True`，RTX 3060；同样两个计算值一致；Go 池 2.259s / Python 保底 2.238s；幂等复跑 0 提交。
- **CUDA C++ worker**（nvcc 12.4.131 / g++-13，Docker Linux，RTX 3060 透传）：`hybrid/cpp/cuda_worker.cu` → `cuda_worker`；直接协议结果正确；`examples/cuda_worker_demo.py` Python 保底 0.546s / Go 池 0.492s，两个 sum 正确、`backend=cuda-cpp`、`device=NVIDIA GeForce RTX 3060 Laptop GPU`、`source=native:cuda_sum_sq`、幂等复跑 0 提交。
- **GPU 测试 5 条**：CuPy worker 协议（含 n=2,000,000、业务错误后复用）+ CuPy/PyTorch 各自的 Go 池与 Python 保底端到端；GPU venv 全量 120 passed + 1 skipped。CUDA C++ worker 通过示例脚本手动/容器验证，未加入 pytest 自动用例（需要 nvcc + GPU）。
- **Windows 原生 CUDA（2027-01-02 补验）**：VS Build Tools 2022 17.14.47（MSVC 14.44.35207）+ Windows SDK 10.0.26100.0 + CUDA Toolkit 12.8.1（nvcc 12.8.93）原生编译 `hybrid/cpp/cuda_worker.cu` → `hybrid/bin/cuda_worker.exe`（427,520 字节）；直接协议 n=1000000/1000001 sum 正确、坏 mode 后复用、shutdown rc=0；`examples/cuda_worker_demo.py` Go 池 0.323s / Python 保底 0.187s，幂等复跑提交 0，`backend=cuda-cpp`、`device=NVIDIA GeForce RTX 3060 Laptop GPU`。

## 5. CI（Linux / Windows / macOS）

- v0.14.0 main CI run `52941540924`：三平台全部 success（特性分支 run `52939769943`）；无 GPU 的 CI 自动 skip 5 条 GPU 测试。
- v0.15.0 CI：`52947106947`（三平台矩阵；新增 CUDA `.cu` 与示例不进入普通 CI，因为 runner 无 nvcc/GPU）。
- CI 中 Linux 仍包含 Go `-race`、FuzzHash/FuzzPrimes、随机 race soak、C++ ASan/UBSan + 加固 fuzz 与所有 pytest 用例；本机 Windows 无法链接的 ASan/UBSan 已由 Docker Linux g++ 14.2 另行验证（236 例 bad=0）。

## 6. 仍无法验证 / 未做的项（如实）

1. **本机 Windows 原生 ASan/UBSan**：MSYS g++ 16.2 缺 `libasan`/`libubsan`；已用 Docker Linux g++ 14.2 完成（236 例 bad=0）。
2. **24 小时长稳**：未跑 24h；当前代码已跑 2+2 分钟、20+2 分钟浸泡与 P2 特性综合浸泡（2027-01-01：20 分钟主浸泡 12,211 周期 / 245,916 步 / 0 失败，6/6 kill Go 恢复；P2 soak 3 分钟 1,241 周期 / 6,535 步 / 0 失败，自动回退 82/82；2 分钟 chaos 复跑 875 周期 / 17,413 步 / 0 失败，自动回退 29/29），另有 v0.12.0 的 12+2 分钟结果保留。断电、真实磁盘满、真实权限错误的长跑故障注入仍未做（已用 monkeypatch 注入 ENOSPC 验证 state.json 与 state.json.bak 写失败恢复）。
3. **Linux / macOS 本地运行**：本机为 Windows；Linux 容器用于 ASan/UBSan 与 CUDA C++ 验证，完整 Linux/macOS 测试矩阵由 GitHub Actions CI 覆盖（最新 run 见上）。
4. **GPU 显存/多卡配额调度**：未实现，也不在本次验证范围；taskflow 只注入 `CUDA_VISIBLE_DEVICES` 并做进程级并发、超时、输出上限与进程树回收。
5. **CI 中没有 GPU/nvcc**：5 条 Python GPU 用例在 CI 自动 skip；CUDA C++ worker 不在普通 CI 运行；真机结果来自本机 RTX 3060（Windows 原生 CUDA 12.8 + Docker GPU 透传）实测。

## 7. 一句话结论

本机可执行的自动化测试、示例、CLI、wheel 安装、Go/C++ 检查、基准、压力、故障注入、浸泡，以及 **CuPy、PyTorch CUDA、CUDA C++（nvcc，Docker Linux 与 Windows 原生 nvcc/MSVC 双工具链）三个 GPU 后端和 ASan/UBSan** 都已实际运行并通过。剩下未做的只有：24 小时长稳、macOS 本地运行（CI 覆盖）与 GPU 显存/多卡配额（未实现）。
