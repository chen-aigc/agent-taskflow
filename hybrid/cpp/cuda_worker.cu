// taskflow 参考 CUDA C++ native worker（nvcc 编译；常驻 daemon 协议，与 gpu_worker_cupy/torch.py 相同）。
//
// 用法：
//   nvcc -O2 -std=c++17 -arch=sm_86 -o cuda_worker cuda_worker.cu
//   cuda_worker --daemon
// 启动（GPU 初始化 + 最小 kernel 预热成功）后打印 {"op":"ready"}；读 stdin JSON Lines：
//   {"op":"run","id":"<id>","spec":{"mode":"sum_sq","n":N}}
//   回 {"op":"result","id":"<id>","ok":true,"data":{"mode":"sum_sq","n":N,"sum":<u64>,"device":"<GPU>","backend":"cuda-cpp"}}
//   或 {"op":"result","id":"<id>","ok":false,"error":"..."}；{"op":"shutdown"} 退出。
// 约束：仅支持 daemon；n ∈ [1, 2_000_000]；结果确定（整数平方和 int64/u64，不含耗时/PID/随机数）。
// 注册示例：register_job_kind("cuda_sum_sq", normalize, worker=[cuda_worker, "--daemon"],
//             mode="daemon", env={"CUDA_VISIBLE_DEVICES": "0"}, startup_timeout_ms=30000)
#include <cuda_runtime.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>

namespace {

const long long kMaxN = 2000000;

// 每线程算 i*i 并原子累加到 64 位结果；n <= 2e6 时结果最大约 2.67e18 < 2^63-1，不溢出。
__global__ void sum_sq_kernel(unsigned long long n, unsigned long long* out) {
    unsigned long long i = static_cast<unsigned long long>(blockIdx.x) * blockDim.x + threadIdx.x;
    if (i < n) {
        atomicAdd(out, i * i);
    }
}

int cuda_fail(cudaError_t err, const char* what, std::string& msg) {
    msg = std::string(what) + ": " + cudaGetErrorString(err);
    return 2;
}

bool gpu_sum_sq(long long n, unsigned long long& sum_out, std::string& device_out, std::string& err) {
    if (n < 1 || n > kMaxN) {
        err = "n 超出 [1, 2000000]";
        return false;
    }
    int count = 0;
    cudaError_t e = cudaGetDeviceCount(&count);
    if (e != cudaSuccess) {
        cuda_fail(e, "cudaGetDeviceCount", err);
        return false;
    }
    if (count < 1) {
        err = "没有可用的 CUDA GPU";
        return false;
    }
    e = cudaSetDevice(0);
    if (e != cudaSuccess) {
        cuda_fail(e, "cudaSetDevice", err);
        return false;
    }
    cudaDeviceProp prop;
    std::memset(&prop, 0, sizeof(prop));
    e = cudaGetDeviceProperties(&prop, 0);
    if (e != cudaSuccess) {
        cuda_fail(e, "cudaGetDeviceProperties", err);
        return false;
    }
    device_out = prop.name;

    unsigned long long* d_out = nullptr;
    e = cudaMalloc(reinterpret_cast<void**>(&d_out), sizeof(unsigned long long));
    if (e != cudaSuccess) {
        cuda_fail(e, "cudaMalloc", err);
        return false;
    }
    e = cudaMemset(d_out, 0, sizeof(unsigned long long));
    if (e != cudaSuccess) {
        cudaFree(d_out);
        cuda_fail(e, "cudaMemset", err);
        return false;
    }
    const unsigned long long n64 = static_cast<unsigned long long>(n);
    const int block = 256;
    const int grid = static_cast<int>((n64 + block - 1) / block);
    sum_sq_kernel<<<grid, block>>>(n64, d_out);
    e = cudaGetLastError();
    if (e != cudaSuccess) {
        cudaFree(d_out);
        cuda_fail(e, "sum_sq_kernel launch", err);
        return false;
    }
    e = cudaDeviceSynchronize();
    if (e != cudaSuccess) {
        cudaFree(d_out);
        cuda_fail(e, "cudaDeviceSynchronize", err);
        return false;
    }
    unsigned long long value = 0;
    e = cudaMemcpy(&value, d_out, sizeof(value), cudaMemcpyDeviceToHost);
    cudaFree(d_out);
    if (e != cudaSuccess) {
        cuda_fail(e, "cudaMemcpy", err);
        return false;
    }
    sum_out = value;
    return true;
}

bool gpu_warmup(std::string& device_out, std::string& err) {
    unsigned long long value = 0;
    if (!gpu_sum_sq(4, value, device_out, err)) return false;
    if (value != 14ULL) {
        err = "GPU 预热结果异常（期望 14）";
        return false;
    }
    return true;
}

// ---------------- 轻量 JSON 字段提取（仅常驻协议的扁平 spec / 字符串 id） ----------------
bool json_string(const std::string& line, const char* key, std::string& out) {
    const std::string pat = std::string("\"") + key + "\"";
    size_t pos = line.find(pat);
    if (pos == std::string::npos) return false;
    pos = line.find(':', pos + pat.size());
    if (pos == std::string::npos) return false;
    ++pos;
    while (pos < line.size() && (line[pos] == ' ' || line[pos] == '\t')) ++pos;
    if (pos >= line.size() || line[pos] != '"') return false;
    ++pos;
    out.clear();
    while (pos < line.size() && line[pos] != '"') {
        if (line[pos] == '\\' && pos + 1 < line.size()) ++pos;  // 简单反转义（id 实际为安全字符）
        out.push_back(line[pos++]);
    }
    return pos < line.size();
}

bool json_i64(const std::string& line, const char* key, long long& out) {
    const std::string pat = std::string("\"") + key + "\"";
    size_t pos = line.find(pat);
    if (pos == std::string::npos) return false;
    pos = line.find(':', pos + pat.size());
    if (pos == std::string::npos) return false;
    ++pos;
    while (pos < line.size() && (line[pos] == ' ' || line[pos] == '\t')) ++pos;
    if (pos >= line.size()) return false;
    errno = 0;
    const char* start = line.c_str() + pos;
    char* end = nullptr;
    long long v = std::strtoll(start, &end, 10);
    if (errno != 0 || end == start) return false;
    out = v;
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    bool daemon = false;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--daemon") == 0) daemon = true;
    }
    if (!daemon) {
        std::fprintf(stderr, "cuda_worker 只支持 --daemon（由 register_job_kind(mode='daemon') 拉起）\n");
        return 2;
    }
    std::string device, err;
    if (!gpu_warmup(device, err)) {
        std::fprintf(stderr, "CUDA 初始化失败：%s\n", err.c_str());
        return 2;
    }
    std::printf("{\"op\":\"ready\"}\n");
    std::fflush(stdout);

    std::string line;
    while (std::getline(std::cin, line)) {
        if (line.empty()) continue;
        std::string op, id;
        if (!json_string(line, "op", op)) {
            std::printf("{\"op\":\"result\",\"id\":\"\",\"ok\":false,\"error\":\"bad op\"}\n");
            std::fflush(stdout);
            continue;
        }
        if (op == "shutdown") return 0;
        if (!json_string(line, "id", id)) id.clear();
        if (op != "run") {
            std::printf("{\"op\":\"result\",\"id\":\"%s\",\"ok\":false,\"error\":\"bad op\"}\n", id.c_str());
            std::fflush(stdout);
            continue;
        }
        std::string mode;
        if (!json_string(line, "mode", mode) || mode != "sum_sq") {
            const std::string bad = mode.empty() ? "bad mode" : ("未知 mode: " + mode);
            std::printf("{\"op\":\"result\",\"id\":\"%s\",\"ok\":false,\"error\":\"%s\"}\n", id.c_str(), bad.c_str());
            std::fflush(stdout);
            continue;
        }
        long long n = -1;
        if (!json_i64(line, "n", n)) {
            std::printf("{\"op\":\"result\",\"id\":\"%s\",\"ok\":false,\"error\":\"bad n\"}\n", id.c_str());
            std::fflush(stdout);
            continue;
        }
        unsigned long long total = 0;
        if (!gpu_sum_sq(n, total, device, err)) {
            std::printf("{\"op\":\"result\",\"id\":\"%s\",\"ok\":false,\"error\":\"%s\"}\n", id.c_str(), err.c_str());
            std::fflush(stdout);
            continue;
        }
        std::printf("{\"op\":\"result\",\"id\":\"%s\",\"ok\":true,\"data\":{\"mode\":\"sum_sq\",\"n\":%lld,"
                    "\"sum\":%llu,\"device\":\"%s\",\"backend\":\"cuda-cpp\"}}\n",
                    id.c_str(), n, total, device.c_str());
        std::fflush(stdout);
    }
    return 0;
}
