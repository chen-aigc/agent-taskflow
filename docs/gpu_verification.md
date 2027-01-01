# GPU 真机验证记录（CuPy + PyTorch CUDA + CUDA C++，v0.15.0 / v0.16.0 补 Windows 原生）

> 结论：**本机 GPU 可用，CuPy、PyTorch CUDA 与 CUDA C++（nvcc）三个 GPU 后端都已在 taskflow 调度链路中真实执行**。CuPy 不需要 CUDA Toolkit/nvcc；PyTorch CUDA 使用官方 CUDA 12.6 wheel；CUDA C++ 参考 worker 已在 Docker Desktop Linux 容器（nvcc 12.4.131）与 **Windows 原生 nvcc 12.8.93 + MSVC 14.44.35207**（2027-01-02 补验）两种工具链上真实运行，RTX 3060 均直接执行 GPU kernel。

## 1. 环境

| 项 | 值 |
|---|---|
| GPU | NVIDIA GeForce RTX 3060 Laptop GPU（6144 MiB，计算能力 8.6） |
| 驱动 | NVIDIA 616.56（`nvidia-smi`：CUDA UMD Version 13.4） |
| 系统 / Python | Windows，Python 3.12.10（独立 GPU venv `D:\tmp\tf_gpu_venv`，不修改主环境） |
| CuPy | `cupy-cuda12x 14.3.0`（CUDA runtime 12.9） |
| CUDA 运行库 wheel | `nvidia-cuda-nvrtc-cu12 12.9.86`、`nvidia-cuda-runtime-cu12 12.9.79`、`nvidia-cublas-cu12 12.9.2.10` |
| PyTorch | `torch 2.9.1+cu126`（`torch.version.cuda == "12.6"`，`torch.cuda.is_available() == True`，设备 1 块 RTX 3060） |
| Docker / CUDA C++ | Docker Desktop Linux 容器（`--gpus all` 透传 RTX 3060）；Debian `nvidia-cuda-toolkit 12.4.131~12.4.1`（nvcc 12.4.131、g++-13）；ASan/UBSan 用 Debian g++ 14.2.0 |
| Windows 原生 CUDA C++（2027-01-02 补验） | Visual Studio Build Tools 2022 17.14.47（MSVC 14.44.35207，安装于 `D:\VSTools\BuildTools`）；Windows SDK 10.0.26100.0；CUDA Toolkit 12.8.1（nvcc 12.8.93 / V12.8.93，安装于 `C:\Program Files\NVIDIA GPU Computing Toolkit\CUDA\v12.8`）；产物 `hybrid/bin/cuda_worker.exe` 427,520 字节 |

**为什么之前不行、现在行**：

- 主环境 `torch 2.9.1+cpu` → `torch.cuda.is_available() == False`，所以 `gpu_worker_torch.py --device cuda` 会报「CUDA 不可用」。
- 只装 `cupy-cuda12x` 时，`cp.cuda.runtime.getDeviceCount()` 能识别 GPU（说明驱动正常），但第一次 kernel 编译缺 `nvrtc64_120_0.dll`（`DynamicLibNotFoundError: Failure finding "known nvrtc DLL"`）；补装 `nvidia-cuda-nvrtc-cu12` + `nvidia-cuda-runtime-cu12` 后逐元素/规约可用，再补 `nvidia-cublas-cu12` 后矩阵乘法也通过。
- PyTorch CUDA 需要单独的 CUDA 版 wheel（本机下载的 `torch-2.9.1+cu126-cp312-cp312-win_amd64.whl` 为 2584.5 MB；下载后 SHA-256 与镜像索引一致：`f2f1c68c7957ed8b6b56fc450482eb3fa53947fb74838b03834a1760451cf60f`）。官方 `download.pytorch.org` 在本机网络上单连接长时间卡住，最终从 SJTU PyTorch wheel 镜像用 8 路并行 Range 下载完成（约 134s，18–22 MB/s）。
- Python 两个后端**不需要安装 CUDA Toolkit/nvcc**；把 CuPy / PyTorch CUDA 和运行库装在独立 venv 即可，主环境保持不动。
- CUDA C++ 参考 worker 需要 nvcc：最初本机无 nvcc/MSVC，使用 Docker Desktop Linux 容器（`nvidia-cuda-toolkit` 12.4.131）编译；2027-01-02 已安装 Windows 原生工具链（VS Build Tools 2022 + CUDA 12.8.1）并成功原生编译/真机运行，见 §3.4。两套工具链结果一致。

## 2. 复现命令

```powershell
# 0) 新建独立 GPU 环境（不污染主环境）
& 'D:\deepseek文件区\manju\.venv\Scripts\python.exe' -m venv D:\tmp\tf_gpu_venv
$vpy = 'D:\tmp\tf_gpu_venv\Scripts\python.exe'

# 1a) CuPy 后端（不需要 nvcc）
& $vpy -m pip install cupy-cuda12x nvidia-cuda-nvrtc-cu12 nvidia-cuda-runtime-cu12 nvidia-cublas-cu12 pytest

# 1b) PyTorch CUDA 后端（二选一；需要 CUDA 版 torch，CPU 版不能跑 --device cuda）
& $vpy -m pip install torch==2.9.1+cu126 --index-url https://download.pytorch.org/whl/cu126
# 官方源慢时的备用：SJTU 镜像 https://mirror.sjtu.edu.cn/pytorch-wheels/cu126/
# 下载后校验 SHA-256；装本地 wheel 时依赖仍走 PyPI 镜像

# 2) 直接验证两个后端（无需 taskflow）
& $vpy -X utf8 -c "import cupy as cp; x=cp.arange(1000000, dtype=cp.int64); print(int((x*x).sum().item())); a=cp.ones((1024,1024), dtype=cp.float32); print(float((a@a).sum().item()))"
& $vpy -X utf8 -c "import torch; print(torch.__version__, torch.cuda.is_available(), torch.cuda.get_device_name(0)); x=torch.arange(1000000, dtype=torch.int64, device='cuda'); print(int((x*x).sum().item())); a=torch.ones((1024,1024), dtype=torch.float32, device='cuda'); print(float((a@a).sum().item()))"
# 期望：两个后端 sum_sq=333332833333500000、matmul_sum=1073741824.0

# 3) 经 taskflow 的 Go 池跑 GPU 常驻 worker
& $vpy -X utf8 examples\gpu_worker_demo.py --device cuda --backend cupy  --workdir D:\tmp\tf_gpu_demo_cupy_go
& $vpy -X utf8 examples\gpu_worker_demo.py --device cuda --backend torch --workdir D:\tmp\tf_gpu_demo_torch_go

# 4) 只验证 Python 保底引擎（不经过 Go）
& $vpy -X utf8 examples\gpu_worker_demo.py --device cuda --backend cupy  --go-bin D:\tmp\no_such_go.exe --workdir D:\tmp\tf_gpu_demo_cupy_py
& $vpy -X utf8 examples\gpu_worker_demo.py --device cuda --backend torch --go-bin D:\tmp\no_such_go.exe --workdir D:\tmp\tf_gpu_demo_torch_py

# 5) GPU 自动化测试（5 条；缺 CuPy 或 CUDA 版 torch 时相关用例各自 skip，不会让普通 CI 失败）
$env:PYTHONPATH = 'D:\deepseek文件区\taskflow\src'
& $vpy -X utf8 -m pytest tests/test_gpu_worker.py -q

# 6) CUDA C++ 参考 worker（Docker Desktop Linux 容器 + nvcc 12.4）
#    容器内：nvcc -O2 -std=c++17 -arch=sm_86 -ccbin g++-13 -o cuda_worker cuda_worker.cu
#    容器内：python examples/cuda_worker_demo.py --bin /work/cuda_worker --go-bin /work/go_scheduler
#    完整 Docker 命令/环境见 docs/verification.md

# 6b) Windows 原生 CUDA C++（在 cmd / 批处理中执行；vcvars64 提供 MSVC/Windows SDK）
call D:\VSTools\BuildTools\VC\Auxiliary\Build\vcvars64.bat
set PATH=C:\Program Files\NVIDIA GPU Computing Toolkit\CUDA\v12.8\bin;%PATH%
nvcc -O2 -std=c++17 -arch=sm_86 -o hybrid\bin\cuda_worker.exe hybrid\cpp\cuda_worker.cu
python examples\cuda_worker_demo.py --bin hybrid\bin\cuda_worker.exe --workdir runs\cuda-demo-win-go
python examples\cuda_worker_demo.py --bin hybrid\bin\cuda_worker.exe --go-bin hybrid\bin\__no_go__ --workdir runs\cuda-demo-win-py
# 注：cuda_worker.cu 为纯 ASCII（nvcc Windows 前端按活动代码页预处理，
# 非 ASCII 字符串会造成 missing closing quote；错误文案已改为英文，协议字段不变）
```

## 3. 实测结果（v0.15.0，2026-12-31）

### 3.1 直接计算

- CuPy：`sum(x*x)`（`x = arange(1_000_000, int64)`）= **333332833333500000**；`ones(1024,1024,float32) @ ones(1024,1024,float32)` 全元素和 = **1073741824.0**；空闲显存约 5110 / 6143.5 MB。
- PyTorch：`sum(x*x)` = **333332833333500000**；`ones(1024,1024,float32, cuda) @ ones(...)` 全元素和 = **1073741824.0**；空闲显存约 5060.0 / 6143.5 MB（torch 已加载后）。

### 3.2 经 taskflow 调度（本机 RTX 3060 Laptop GPU）

| 场景 | 结果 |
|---|---|
| `gpu_worker_demo.py --device cuda --backend cupy`（Go 池，2 jobs，workers=1） | **`状态=done`，0.794s**；`g1: sum=333332833333500000`、`g2: sum=333333833333500000`；`device=NVIDIA GeForce RTX 3060 Laptop GPU`；`source=native:gpu_sum_sq`；幂等复跑 `提交=0` |
| 同一命令 + `--go-bin` 指向不存在文件（Python 保底） | **`状态=done`，0.742s**；结果与 Go 池一致；幂等复跑提交 0 |
| `gpu_worker_demo.py --device cuda --backend torch`（Go 池，2 jobs） | **`状态=done`，2.259s**（含 torch CUDA 导入、worker 启动与初始化）；两个 `sum_sq` 结果一致；`device=NVIDIA GeForce RTX 3060 Laptop GPU`；`source=native:gpu_sum_sq`；幂等复跑提交 0 |
| 同上 + Python 保底 | **`状态=done`，2.238s**；结果一致；幂等复跑提交 0 |
| 6 个 CuPy GPU job、`workers=2`、`max_workers=4`（Go 池） | **`done`，0.698s**，6/6 个 `sum_sq` 与 CPU 公式一致（n=500000..500005） |
| `pytest tests/test_gpu_worker.py -q`（GPU venv） | **5 passed in 20.29s**（2 条 CuPy 端到端 + 1 条 CuPy worker 协议直连 + 2 条 PyTorch CUDA 端到端） |
| GPU venv 全量 `pytest tests/ -q` | **120 passed + 1 skipped**（skip 为 POSIX 锁边界；2 条第三方 DeprecationWarning），53.91s |

> CuPy 冷启动含 NVRTC 首次编译，所以约 0.7–0.8s；PyTorch CUDA 冷启动主要花在导入 torch/初始化 CUDA，约 2.2–2.3s。热池复用后单 job 只需毫秒级。

### 3.3 CUDA C++ worker（Docker Linux + nvcc 12.4，RTX 3060 透传）

（历史基线结果，保留作 Linux 容器对照；Windows 原生复验见 §3.4。）

参考源：`hybrid/cpp/cuda_worker.cu`（常驻 daemon；int64 `atomicAdd` GPU kernel；`ready` 前预热 n=4 并校验 14）。构建：`nvcc -O2 -std=c++17 -arch=sm_86 -ccbin g++-13 -o cuda_worker cuda_worker.cu`（nvcc 12.4.131 / g++-13，产物 1,010,024 字节）。

| 场景 | 结果 |
|---|---|
| 容器内 GPU 可见性 | `nvidia-smi`：NVIDIA GeForce RTX 3060 Laptop GPU，6144 MiB（Docker `--gpus all` 透传） |
| `cuda_worker --daemon` 直接协议 | `ready`；n=1000000 → `sum=333332833333500000`；坏 mode → `ok:false` 后 worker 仍可复用；n=1000001 → `sum=333333833333500000`；`backend=cuda-cpp`、`device=NVIDIA GeForce RTX 3060 Laptop GPU` |
| `examples/cuda_worker_demo.py`（Python 保底） | **`状态=done`，0.546s**；`g1/g2` sum 正确、`source=native:cuda_sum_sq`；幂等复跑提交 0 |
| `examples/cuda_worker_demo.py`（Go 池，Linux 交叉编译的 go_scheduler） | **`状态=done`，0.492s**；结果一致；幂等复跑提交 0 |

### 3.4 Windows 原生 nvcc 12.8 + MSVC 14.44 复验（2027-01-02，RTX 3060）

工具链：Visual Studio Build Tools 2022 17.14.47（MSVC 14.44.35207）、Windows SDK 10.0.26100.0、CUDA Toolkit 12.8.1（nvcc 12.8.93 / V12.8.93）；产物 `hybrid/bin/cuda_worker.exe`（427,520 字节）。`hybrid/cpp/cuda_worker.cu` 改为纯 ASCII（保留逻辑与协议字段；错误文案改为英文），以便 Windows nvcc 在任意代码页下编译。

| 场景 | 结果 |
|---|---|
| Windows 原生编译 | `nvcc -O2 -std=c++17 -arch=sm_86 -o hybrid\bin\cuda_worker.exe hybrid\cpp\cuda_worker.cu` 成功（MSVC 14.44.35207 / Windows SDK 10.0.26100.0） |
| 直接协议（`cuda_worker.exe --daemon`） | `ready`；n=1000000 → `sum=333332833333500000`；坏 mode → `ok:false`（`unknown mode: nope`）后 worker 仍可复用；n=1000001 → `sum=333333833333500000`；`backend=cuda-cpp`、`device=NVIDIA GeForce RTX 3060 Laptop GPU`；`shutdown` rc=0、stderr 为空 |
| `examples/cuda_worker_demo.py`（Go 池，Windows 原生 `go_scheduler.exe`） | **`状态=done`，0.323s**；g1/g2 sum 正确、`source=native:cuda_sum_sq`；幂等复跑提交 0 |
| `examples/cuda_worker_demo.py`（Python 保底，`--go-bin` 指向不存在路径） | **`状态=done`，0.187s**；结果一致；幂等复跑提交 0 |

验证命令与日志索引见 [verification.md](verification.md)；Docker Desktop（Linux 容器 + GPU 透传）与 Windows 原生（VS Build Tools + CUDA Toolkit）两条复现路径均已实测。

## 4. 测试覆盖

- `examples/gpu_worker_cupy.py`：CuPy 常驻 daemon worker（同一 JSON Lines 协议；`ready` 前预热最小 kernel，保证 GPU/NVRTC 真可用；`sum_sq` 用 int64 GPU kernel；`ok:false` 后 worker 保持存活）。
- `examples/gpu_worker_torch.py`：PyTorch CUDA 常驻 daemon worker（契约相同；`--device cuda` 时检查 `torch.cuda.is_available()` 并初始化，再 ready）。
- `examples/gpu_worker_demo.py`：`--backend auto|torch|cupy`（默认 `auto`：能导入 CuPy 且 `device=cuda` 时选 CuPy，否则 PyTorch）；输出统一 UTF-8；启动超时 30s。
- `tests/test_gpu_worker.py`：**5 条**真机 GPU 测试——CuPy worker 协议直连（含 n=2,000,000 上限、业务错误后 worker 复用）、CuPy 的 Python 保底端到端与 Go 池端到端、PyTorch CUDA 的 Python 保底端到端与 Go 池端到端；缺对应依赖/GPU 时各自 skip。
- `hybrid/cpp/cuda_worker.cu`：CUDA C++ 参考 daemon worker（`sum_sq`，n∈[1, 2,000,000]，int64 GPU 结果；`ok:false` 后 worker 继续服务）。
- `examples/cuda_worker_demo.py`：CUDA C++ worker 的注册/运行/幂等复跑演示（`--bin` 指定 nvcc 产物；Go 池或 Python 保底）。
- 报告：`docs/gpu_verification.md`（本文件）与 `docs/verification.md`（含 ASan/UBSan、Go/C++、基准、压力、浸泡等全量结果）。

## 5. 边界（如实）

- **已在本机验证**：CuPy、PyTorch CUDA 与 CUDA C++ 三个后端，均为真实 RTX 3060 GPU 执行；Go 池与 Python 保底两条调度链路、幂等复跑均通过。CUDA C++ 在 Docker Desktop Linux 容器（nvcc 12.4.131）与 **Windows 原生 nvcc 12.8.93 + MSVC 14.44.35207** 上均编译运行成功。
- **本机工具链边界**：Windows 原生 nvcc/MSVC 已补验（见 §3.4）；本机 Windows MSYS 仍缺 `libasan`/`libubsan`，ASan/UBSan 用 Docker Linux g++ 14.2 验证（236 例 bad=0，见 `docs/verification.md`）。
- **CI 无 GPU**：三平台 CI 中 5 条 GPU 测试会各自 skip（Linux `116 passed + 5 skipped`、Windows `115 passed + 6 skipped`、macOS `116 passed + 5 skipped`）；真机结果来自本地 Windows + RTX 3060 实测。
- taskflow 只提供 GPU 设备的 `env` 注入（`CUDA_VISIBLE_DEVICES`）与进程级并发/超时/输出上限/进程树回收；**不做显存配额、多卡配额、GPU 排队或跨机 GPU 调度**，显存与并发由 worker/上层管理。
- 本次 GPU 作业是确定性的整数求和/矩阵校验，用于证明「调度链路 + GPU 真执行 + 结果确定 + 幂等」；不代表具体行业模型（推理/训练）的性能或正确性。
