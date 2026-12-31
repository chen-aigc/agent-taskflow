# GPU 真机验证记录（CuPy 后端，v0.13.0）

> 结论：**本机 GPU 可用，并已在 taskflow 调度链路中真实执行**。之前只验证了协议和 CPU 路径，原因是本机没有 CUDA Toolkit/nvcc、主虚拟环境的 PyTorch 是 `2.9.1+cpu`；改用 **CuPy + pip 安装的 CUDA 运行库 wheel（不需要 nvcc）** 后，`--device cuda` 已跑通。

## 1. 环境

| 项 | 值 |
|---|---|
| GPU | NVIDIA GeForce RTX 3060 Laptop GPU（6144 MiB，计算能力 8.6，独显） |
| 驱动 | NVIDIA 616.56（`nvidia-smi`：CUDA UMD Version 13.4） |
| 系统 / Python | Windows，Python 3.12.10（独立 GPU venv `D:\tmp\tf_gpu_venv`，不修改主环境） |
| CuPy | `cupy-cuda12x 14.3.0`（CUDA runtime 12.9） |
| CUDA 运行库 wheel | `nvidia-cuda-nvrtc-cu12 12.9.86`、`nvidia-cuda-runtime-cu12 12.9.79`、`nvidia-cublas-cu12 12.9.2.10` |

**为什么之前不行、现在行**：

- 主环境 `torch 2.9.1+cpu` → `torch.cuda.is_available() == False`，所以 `gpu_worker_torch.py --device cuda` 会报「CUDA 不可用」。
- 只装 `cupy-cuda12x` 时，`cp.cuda.runtime.getDeviceCount()` 能识别 GPU（说明驱动正常），但第一次 kernel 编译缺 `nvrtc64_120_0.dll`（`DynamicLibNotFoundError: Failure finding "known nvrtc DLL"`）。
- 补装 `nvidia-cuda-nvrtc-cu12` + `nvidia-cuda-runtime-cu12` 后，逐元素/规约 kernel 可用；矩阵乘法还缺 `cublasLt`，再装 `nvidia-cublas-cu12` 后 `A @ A` 也通过。
- 因此**不需要安装 CUDA Toolkit/nvcc**，也不需要把主环境 PyTorch 换成 CUDA 版；把 CuPy 和这些运行库装在独立 venv 即可。

## 2. 复现命令

```powershell
# 1) 新建独立 GPU 环境（不污染主环境；已装 taskflow 时只需装 CuPy 依赖）
& 'D:\deepseek文件区\manju\.venv\Scripts\python.exe' -m venv D:\tmp\tf_gpu_venv
$vpy = 'D:\tmp\tf_gpu_venv\Scripts\python.exe'
& $vpy -m pip install cupy-cuda12x nvidia-cuda-nvrtc-cu12 nvidia-cuda-runtime-cu12 nvidia-cublas-cu12 pytest

# 2) 直接验证 CuPy 在 GPU 上计算（无需 taskflow）
& $vpy -X utf8 -c "import cupy as cp; x=cp.arange(1000000, dtype=cp.int64); print(int((x*x).sum().item())); a=cp.ones((1024,1024), dtype=cp.float32); print(float((a@a).sum().item()))"
# 期望：333332833333500000 / 1073741824.0

# 3) 经 taskflow 的 Go 池跑 GPU 常驻 worker（--backend cupy）
& $vpy -X utf8 examples\gpu_worker_demo.py --device cuda --backend cupy --workdir D:\tmp\tf_gpu_demo_workdir

# 4) 只验证 Python 保底引擎（不经过 Go）
& $vpy -X utf8 examples\gpu_worker_demo.py --device cuda --backend cupy --go-bin D:\tmp\no_such_go.exe --workdir D:\tmp\tf_gpu_demo_workdir_py

# 5) GPU 自动化测试（无 cupy/GPU 的环境会自动 skip，不影响普通 CI）
$env:PYTHONPATH = 'D:\deepseek文件区\taskflow\src'
& $vpy -X utf8 -m pytest tests/test_gpu_worker.py -q
```

## 3. 实测结果

### 3.1 CuPy 直接计算

- `sum(x*x)`（`x = arange(1_000_000, int64)`）= **333332833333500000**，与 CPU 公式一致。
- `ones(1024,1024,float32) @ ones(1024,1024,float32)` 全元素和 = **1073741824.0**，与期望 `1024^3` 一致。
- 运行期间 `memGetInfo`：空闲约 **5110 MB** / 总 **6143.5 MB**。

### 3.2 经 taskflow 调度

| 场景 | 结果 |
|---|---|
| `gpu_worker_demo.py --device cuda --backend cupy`（Go 池，2 个 job，workers=1） | **`状态=done`，0.723s**（含 CuPy 导入、worker 启动与 NVRTC 首次编译）；`g1: sum=333332833333500000`、`g2: sum=333333833333500000`；`device=NVIDIA GeForce RTX 3060 Laptop GPU`；`source=native:gpu_sum_sq` |
| 同一命令 + `--go-bin` 指向不存在文件（Python 保底） | **`状态=done`，0.704s**，结果与 Go 池一致 |
| 幂等复跑（同 workdir） | `状态=done 提交=0`（Go 池与 Python 保底均验证） |
| 6 个 GPU job、`workers=2`、`max_workers=4`（Go 池） | **`done`，0.698s**，6/6 个 `sum_sq` 与 CPU 公式一致（n=500000..500005） |
| `pytest tests/test_gpu_worker.py -q`（GPU venv） | **3 passed in 4.92s**：worker 协议直连（含 n=2,000,000 上限、业务错误后 worker 复用）、Python 保底端到端、Go 池端到端 |

## 4. 新增内容

- `examples/gpu_worker_cupy.py`：CuPy 常驻 daemon worker（同一 JSON Lines 协议；`ready` 前预热一个最小 kernel，保证 GPU/NVRTC 真可用；`sum_sq` 用 int64 GPU kernel；`ok:false` 后 worker 保持存活）。
- `examples/gpu_worker_demo.py`：新增 `--backend auto|torch|cupy`（默认 `auto`：能导入 CuPy 且 `device=cuda` 时选 CuPy，否则 PyTorch）；修复子进程捕获时中文输出编码（强制 UTF-8）；启动超时 30s。
- `tests/test_gpu_worker.py`：3 条真机 GPU 测试；环境没有 CuPy/GPU 时整个模块 skip，所以三平台普通 CI 不会因缺 GPU 失败。
- `examples/gpu_worker_torch.py`：保持不变，作为 PyTorch 后端模板。

## 5. 边界（如实）

- **已验证的是 CuPy 后端**（`examples/gpu_worker_cupy.py`）在本机 RTX 3060 上的真实 GPU 执行；**`examples/gpu_worker_torch.py --device cuda` 仍未在本机运行**（主环境 torch 是 CPU 版，本次没有下载数 GB 的 CUDA 版 PyTorch）。它与 CuPy worker 遵循同一 daemon 契约；有 CUDA 版 torch 的机器可用 `--device cuda --backend torch` 验证。
- **不是 CUDA C++ 算子验证**：本机仍无 nvcc/MSVC CUDA 工具链，未编译 `.cu` 文件；`hybrid/cpp/cpu_worker.cpp` 是 CPU 参考 worker。CUDA C++ worker 仍是文档中的契约方向，需在带 nvcc 的机器上编译验证。
- GPU 测试依赖本机 GPU 与 CuPy，**CI 三平台没有 GPU，会自动跳过 `tests/test_gpu_worker.py`**；真机结果来自上面的本地实测。
- taskflow 只提供 GPU 设备的 `env` 注入（`CUDA_VISIBLE_DEVICES`）与进程级并发/超时/输出上限/进程树回收；**不做显存配额、多卡配额、GPU 排队或跨机 GPU 调度**，显存与并发由 worker/上层管理（本次 6 job×2 worker 是进程级并发，不是显存预算）。
- 本次 GPU 作业是确定性的整数求和/矩阵校验，用于证明「调度链路 + GPU 真执行 + 结果确定 + 幂等」；不代表具体行业模型（推理/训练）的性能或正确性。
