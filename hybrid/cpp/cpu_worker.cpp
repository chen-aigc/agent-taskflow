// taskflow 混血架构的 C++ CPU worker：确定性重活。
//
// 用法：
//   cpu_worker primes <N>            统计 <= N 的素数个数与总和（埃氏筛）
//   cpu_worker hash <size> <rounds>  FNV-1a 64：对 size 字节模式重复 rounds 轮
//
// 约定：stdout 只输出一行 JSON；参数错误/越界写 stderr 并以非 0 退出。
// 结果必须确定（不含耗时/随机数），否则会破坏 taskflow 的幂等 key 与缓存。
#include <cerrno>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <vector>

namespace {

bool parse_i64(const char* s, int64_t& out) {
    if (s == nullptr || *s == '\0') return false;
    errno = 0;
    char* end = nullptr;
    long long v = std::strtoll(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0') return false;
    out = static_cast<int64_t>(v);
    return true;
}

int fail(const std::string& msg, int code = 2) {
    std::cerr << msg << "\n";
    return code;
}

int cmd_primes(int64_t n) {
    if (n < 2 || n > 200000000) {
        return fail("primes: N 必须在 [2, 200000000] 内");
    }
    std::vector<bool> composite(static_cast<size_t>(n + 1), false);
    const int64_t root = static_cast<int64_t>(std::sqrt(static_cast<double>(n)));
    for (int64_t i = 2; i <= root; ++i) {
        if (composite[static_cast<size_t>(i)]) continue;
        for (int64_t j = i * i; j <= n; j += i) {
            composite[static_cast<size_t>(j)] = true;
        }
    }
    int64_t count = 0;
    unsigned long long sum = 0;
    for (int64_t i = 2; i <= n; ++i) {
        if (!composite[static_cast<size_t>(i)]) {
            ++count;
            sum += static_cast<unsigned long long>(i);
        }
    }
    std::cout << "{\"mode\":\"primes\",\"n\":" << n << ",\"count\":" << count
              << ",\"sum\":" << sum << "}\n";
    return 0;
}

int cmd_hash(int64_t size, int64_t rounds) {
    if (size < 1 || size > 50000000 || rounds < 1 || rounds > 100000) {
        return fail("hash: size 必须在 [1, 50000000]、rounds 必须在 [1, 100000] 内");
    }
    uint64_t h = 14695981039346656037ULL;
    const uint64_t prime = 1099511628211ULL;
    for (int64_t r = 0; r < rounds; ++r) {
        for (int64_t i = 0; i < size; ++i) {
            h ^= static_cast<uint8_t>((i * 31 + 7) & 0xff);
            h *= prime;
        }
    }
    char hex[17];
    std::snprintf(hex, sizeof(hex), "%016llx", static_cast<unsigned long long>(h));
    std::cout << "{\"mode\":\"hash\",\"size\":" << size << ",\"rounds\":" << rounds
              << ",\"hash\":\"" << hex << "\",\"bytes\":"
              << static_cast<unsigned long long>(size) *
                     static_cast<unsigned long long>(rounds)
              << "}\n";
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        return fail("用法: cpu_worker primes <N> | cpu_worker hash <size> <rounds>");
    }
    const std::string mode = argv[1];
    if (mode == "primes") {
        if (argc != 3) return fail("用法: cpu_worker primes <N>");
        int64_t n = 0;
        if (!parse_i64(argv[2], n)) return fail("primes: N 不是整数");
        return cmd_primes(n);
    }
    if (mode == "hash") {
        if (argc != 4) return fail("用法: cpu_worker hash <size> <rounds>");
        int64_t size = 0, rounds = 0;
        if (!parse_i64(argv[2], size) || !parse_i64(argv[3], rounds)) {
            return fail("hash: size/rounds 不是整数");
        }
        return cmd_hash(size, rounds);
    }
    return fail("未知模式: " + mode);
}
