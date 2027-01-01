// taskflow reference CUDA C++ native worker (built with nvcc; resident daemon protocol,
// same as gpu_worker_cupy/torch.py).
//
// Usage:
//   nvcc -O2 -std=c++17 -arch=sm_86 -o cuda_worker cuda_worker.cu      (Linux/Docker)
//   nvcc -O2 -std=c++17 -arch=sm_86 -o cuda_worker.exe cuda_worker.cu  (Windows, from vcvars64)
//   cuda_worker --daemon
// After GPU init + minimal warmup kernel succeed, prints {"op":"ready"}; reads stdin JSON Lines:
//   {"op":"run","id":"<id>","spec":{"mode":"sum_sq","n":N}}
//   replies {"op":"result","id":"<id>","ok":true,"data":{"mode":"sum_sq","n":N,"sum":<u64>,"device":"<GPU>","backend":"cuda-cpp"}}
//   or {"op":"result","id":"<id>","ok":false,"error":"..."}; {"op":"shutdown"} exits.
// Constraints: daemon only; n in [1, 2_000_000]; deterministic result (sum of squares as int64/u64,
// no elapsed time / PID / randomness).
// Registration example: register_job_kind("cuda_sum_sq", normalize, worker=[cuda_worker, "--daemon"],
//             mode="daemon", env={"CUDA_VISIBLE_DEVICES": "0"}, startup_timeout_ms=30000)
//
// NOTE: this file is intentionally ASCII-only. nvcc on Windows preprocesses source using the
// active code page before the /utf-8 host compiler option; non-ASCII string literals can be
// misparsed and fail with "missing closing quote". Keeping the file ASCII makes native MSVC
// and Linux GCC builds behave identically.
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

// Each thread computes i*i and atomically accumulates into a 64-bit result.
// For n <= 2e6 the maximum sum is about 2.67e18 < 2^63-1, so it does not overflow.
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
        err = "n out of range [1, 2000000]";
        return false;
    }
    int count = 0;
    cudaError_t e = cudaGetDeviceCount(&count);
    if (e != cudaSuccess) {
        cuda_fail(e, "cudaGetDeviceCount", err);
        return false;
    }
    if (count < 1) {
        err = "no CUDA GPU available";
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
        err = "GPU warmup result unexpected (expected 14)";
        return false;
    }
    return true;
}

// ---------------- Minimal JSON field extraction (flat spec / string id only) ----------------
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
        if (line[pos] == '\\' && pos + 1 < line.size()) ++pos;  // simple unescape (ids are safe chars)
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
        std::fprintf(stderr, "cuda_worker only supports --daemon (started by register_job_kind(mode='daemon'))\n");
        return 2;
    }
    std::string device, err;
    if (!gpu_warmup(device, err)) {
        std::fprintf(stderr, "CUDA initialization failed: %s\n", err.c_str());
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
            const std::string bad = mode.empty() ? "bad mode" : ("unknown mode: " + mode);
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
