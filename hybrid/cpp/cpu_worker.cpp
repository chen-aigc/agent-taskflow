// taskflow 参考 native worker（C++17，无第三方依赖）：示例行业算子 primes / hash / sleep。
//
// 用法（一次性 oneshot）：
//   cpu_worker primes <N>            统计 <= N 的素数个数与总和（埃氏筛）
//   cpu_worker hash <size> <rounds>  FNV-1a 64：对 size 字节模式重复 rounds 轮
// 常驻（daemon，供 register_job_kind(mode="daemon") 热池复用；模型/设备只初始化一次）：
//   cpu_worker --daemon              启动后打印 {"op":"ready"}；读 stdin JSON Lines：
//     {"op":"run","id":"<id>","spec":{"mode":"primes","n":N} | {"mode":"hash","size":S,"rounds":R} | {"mode":"sleep","ms":M}}
//     回 {"op":"result","id":"<id>","ok":true,"data":{...}} 或 {"ok":false,"error":"..."}；{"op":"shutdown"} 退出。
// 约定：stdout 只输出一行 JSON（结果必须确定，不含耗时/随机数）；参数错误/越界写 stderr 并以非 0 退出。
// 行业扩展：把你的 C++/CUDA 算子按同一契约包成可执行文件（CUDA 用 nvcc 编译），注册成 job kind 即可；
// 常驻模式的 JSON 解析可复用本文件的轻量解析器（或换用 nlohmann/json 等单头文件库）。
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <thread>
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

bool primes_compute(int64_t n, int64_t& count_out, unsigned long long& sum_out, std::string& err) {
    if (n < 2 || n > 200000000) {
        err = "primes: N 必须在 [2, 200000000] 内";
        return false;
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
    count_out = count;
    sum_out = sum;
    return true;
}

bool hash_compute(int64_t size, int64_t rounds, std::string& hex_out, std::string& err) {
    if (size < 1 || size > 50000000 || rounds < 1 || rounds > 100000) {
        err = "hash: size 必须在 [1, 50000000]、rounds 必须在 [1, 100000] 内";
        return false;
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
    hex_out = hex;
    return true;
}

int cmd_primes(int64_t n) {
    int64_t count = 0;
    unsigned long long sum = 0;
    std::string err;
    if (!primes_compute(n, count, sum, err)) return fail(err);
    std::cout << "{\"mode\":\"primes\",\"n\":" << n << ",\"count\":" << count
              << ",\"sum\":" << sum << "}\n";
    return 0;
}

int cmd_hash(int64_t size, int64_t rounds) {
    std::string hex;
    std::string err;
    if (!hash_compute(size, rounds, hex, err)) return fail(err);
    std::cout << "{\"mode\":\"hash\",\"size\":" << size << ",\"rounds\":" << rounds
              << ",\"hash\":\"" << hex << "\",\"bytes\":"
              << static_cast<unsigned long long>(size) *
                     static_cast<unsigned long long>(rounds)
              << "}\n";
    return 0;
}

// ---------------- 轻量 JSON（仅常驻协议：对象/数组/字符串/数字/布尔/null） ----------------
struct JValue {
    enum Type { NUL, BOOL, NUM, STR, ARR, OBJ } type = NUL;
    long long num = 0;
    bool boolean = false;
    std::string str;
    std::vector<JValue> arr;
    std::map<std::string, JValue> obj;
};

class JParser {
public:
    explicit JParser(const std::string& s) : s_(s) {}
    JValue parse() {
        JValue v = parse_value();
        skip_ws();
        if (pos_ != s_.size()) throw std::runtime_error("trailing characters");
        return v;
    }

private:
    const std::string& s_;
    size_t pos_ = 0;

    void skip_ws() {
        while (pos_ < s_.size() && (s_[pos_] == ' ' || s_[pos_] == '\t' || s_[pos_] == '\n' || s_[pos_] == '\r')) ++pos_;
    }
    char peek() {
        if (pos_ >= s_.size()) throw std::runtime_error("unexpected end of JSON");
        return s_[pos_];
    }
    void expect(char c) {
        if (peek() != c) throw std::runtime_error(std::string("expected '") + c + "'");
        ++pos_;
    }
    JValue parse_value() {
        skip_ws();
        char c = peek();
        if (c == '{') return parse_obj();
        if (c == '[') return parse_arr();
        if (c == '"') {
            JValue v;
            v.type = JValue::STR;
            v.str = parse_string();
            return v;
        }
        if (c == 't' || c == 'f') {
            JValue v;
            v.type = JValue::BOOL;
            if (s_.compare(pos_, 4, "true") == 0) {
                v.boolean = true;
                pos_ += 4;
            } else if (s_.compare(pos_, 5, "false") == 0) {
                v.boolean = false;
                pos_ += 5;
            } else {
                throw std::runtime_error("bad literal");
            }
            return v;
        }
        if (c == 'n') {
            if (s_.compare(pos_, 4, "null") != 0) throw std::runtime_error("bad literal");
            pos_ += 4;
            return JValue();
        }
        return parse_number();
    }
    JValue parse_obj() {
        JValue v;
        v.type = JValue::OBJ;
        expect('{');
        skip_ws();
        if (peek() == '}') {
            ++pos_;
            return v;
        }
        while (true) {
            skip_ws();
            if (peek() != '"') throw std::runtime_error("expected string key");
            std::string key = parse_string();
            skip_ws();
            expect(':');
            v.obj[key] = parse_value();
            skip_ws();
            char c = peek();
            if (c == ',') {
                ++pos_;
                continue;
            }
            if (c == '}') {
                ++pos_;
                return v;
            }
            throw std::runtime_error("expected ',' or '}'");
        }
    }
    JValue parse_arr() {
        JValue v;
        v.type = JValue::ARR;
        expect('[');
        skip_ws();
        if (peek() == ']') {
            ++pos_;
            return v;
        }
        while (true) {
            v.arr.push_back(parse_value());
            skip_ws();
            char c = peek();
            if (c == ',') {
                ++pos_;
                continue;
            }
            if (c == ']') {
                ++pos_;
                return v;
            }
            throw std::runtime_error("expected ',' or ']'");
        }
    }
    std::string parse_string() {
        expect('"');
        std::string out;
        while (true) {
            if (pos_ >= s_.size()) throw std::runtime_error("unterminated string");
            char c = s_[pos_++];
            if (c == '"') return out;
            if (c != '\\') {
                out.push_back(c);
                continue;
            }
            if (pos_ >= s_.size()) throw std::runtime_error("bad escape");
            char e = s_[pos_++];
            switch (e) {
                case '"': out.push_back('"'); break;
                case '\\': out.push_back('\\'); break;
                case '/': out.push_back('/'); break;
                case 'b': out.push_back('\b'); break;
                case 'f': out.push_back('\f'); break;
                case 'n': out.push_back('\n'); break;
                case 'r': out.push_back('\r'); break;
                case 't': out.push_back('\t'); break;
                case 'u': {
                    if (pos_ + 4 > s_.size()) throw std::runtime_error("bad \\u escape");
                    unsigned code = 0;
                    for (int i = 0; i < 4; ++i) {
                        char h = s_[pos_++];
                        code <<= 4;
                        if (h >= '0' && h <= '9') code |= static_cast<unsigned>(h - '0');
                        else if (h >= 'a' && h <= 'f') code |= static_cast<unsigned>(h - 'a' + 10);
                        else if (h >= 'A' && h <= 'F') code |= static_cast<unsigned>(h - 'A' + 10);
                        else throw std::runtime_error("bad \\u escape");
                    }
                    out.push_back(code < 128 ? static_cast<char>(code) : '?');
                    break;
                }
                default: throw std::runtime_error("bad escape");
            }
        }
    }
    JValue parse_number() {
        size_t start = pos_;
        if (pos_ < s_.size() && s_[pos_] == '-') ++pos_;
        bool digits = false;
        while (pos_ < s_.size() && s_[pos_] >= '0' && s_[pos_] <= '9') {
            ++pos_;
            digits = true;
        }
        if (!digits) throw std::runtime_error("bad number");
        if (pos_ < s_.size() && (s_[pos_] == '.' || s_[pos_] == 'e' || s_[pos_] == 'E')) {
            while (pos_ < s_.size() && (s_[pos_] == '.' || s_[pos_] == 'e' || s_[pos_] == 'E' ||
                                        s_[pos_] == '+' || s_[pos_] == '-' ||
                                        (s_[pos_] >= '0' && s_[pos_] <= '9'))) {
                ++pos_;
            }
            double d = std::strtod(s_.substr(start, pos_ - start).c_str(), nullptr);
            JValue v;
            v.type = JValue::NUM;
            v.num = static_cast<long long>(d);
            return v;
        }
        JValue v;
        v.type = JValue::NUM;
        v.num = std::strtoll(s_.substr(start, pos_ - start).c_str(), nullptr, 10);
        return v;
    }
};

const JValue* member(const JValue& obj, const std::string& key) {
    if (obj.type != JValue::OBJ) return nullptr;
    auto it = obj.obj.find(key);
    return it == obj.obj.end() ? nullptr : &it->second;
}

std::string str_member(const JValue& obj, const std::string& key) {
    const JValue* m = member(obj, key);
    if (m == nullptr || m->type != JValue::STR) return "";
    return m->str;
}

bool num_member(const JValue& obj, const std::string& key, long long& out) {
    const JValue* m = member(obj, key);
    if (m == nullptr || m->type != JValue::NUM) return false;
    out = m->num;
    return true;
}

std::string json_escape(const std::string& in) {
    std::string out;
    for (unsigned char c : in) {
        switch (c) {
            case '"': out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            default:
                if (c < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned>(c));
                    out += buf;
                } else {
                    out.push_back(static_cast<char>(c));
                }
        }
    }
    return out;
}

void emit_error(const std::string& id, const std::string& msg) {
    std::cout << "{\"op\":\"result\",\"id\":\"" << json_escape(id)
              << "\",\"ok\":false,\"error\":\"" << json_escape(msg) << "\"}" << std::endl;
}

// 常驻模式：ready → 循环处理 run（primes/hash/sleep）→ shutdown/EOF 退出。
int cmd_daemon() {
    std::cout << "{\"op\":\"ready\"}" << std::endl;
    std::string line;
    while (std::getline(std::cin, line)) {
        if (line.empty()) continue;
        std::string id;
        try {
            JValue req = JParser(line).parse();
            std::string op = str_member(req, "op");
            id = str_member(req, "id");
            if (op == "shutdown") return 0;
            if (op != "run") {
                emit_error(id, "未知操作: " + op);
                continue;
            }
            const JValue* spec = member(req, "spec");
            if (spec == nullptr || spec->type != JValue::OBJ) {
                emit_error(id, "缺少 spec");
                continue;
            }
            std::string mode = str_member(*spec, "mode");
            if (mode == "primes") {
                long long n = 0;
                if (!num_member(*spec, "n", n)) {
                    emit_error(id, "primes: n 不是整数");
                    continue;
                }
                int64_t count = 0;
                unsigned long long sum = 0;
                std::string err;
                if (!primes_compute(n, count, sum, err)) {
                    emit_error(id, err);
                    continue;
                }
                std::cout << "{\"op\":\"result\",\"id\":\"" << json_escape(id)
                          << "\",\"ok\":true,\"data\":{\"mode\":\"primes\",\"n\":" << n
                          << ",\"count\":" << count << ",\"sum\":" << sum << "}}" << std::endl;
            } else if (mode == "hash") {
                long long size = 0, rounds = 0;
                if (!num_member(*spec, "size", size) || !num_member(*spec, "rounds", rounds)) {
                    emit_error(id, "hash: size/rounds 不是整数");
                    continue;
                }
                std::string hex;
                std::string err;
                if (!hash_compute(size, rounds, hex, err)) {
                    emit_error(id, err);
                    continue;
                }
                std::cout << "{\"op\":\"result\",\"id\":\"" << json_escape(id)
                          << "\",\"ok\":true,\"data\":{\"mode\":\"hash\",\"size\":" << size
                          << ",\"rounds\":" << rounds << ",\"hash\":\"" << hex
                          << "\",\"bytes\":"
                          << static_cast<unsigned long long>(size) *
                                 static_cast<unsigned long long>(rounds)
                          << "}}" << std::endl;
            } else if (mode == "sleep") {
                long long ms = 0;
                if (!num_member(*spec, "ms", ms) || ms < 0 || ms > 3600000) {
                    emit_error(id, "sleep: ms 必须在 [0, 3600000] 内");
                    continue;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(ms));
                std::cout << "{\"op\":\"result\",\"id\":\"" << json_escape(id)
                          << "\",\"ok\":true,\"data\":{\"mode\":\"sleep\",\"ms\":" << ms
                          << "}}" << std::endl;
            } else {
                emit_error(id, "未知 mode: " + mode);
            }
        } catch (const std::exception& e) {
            emit_error(id, std::string("请求非法: ") + e.what());
        }
    }
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc >= 2 && std::string(argv[1]) == "--daemon") {
        if (argc != 2) return fail("用法: cpu_worker --daemon");
        return cmd_daemon();
    }
    if (argc < 2) {
        return fail("用法: cpu_worker primes <N> | cpu_worker hash <size> <rounds> | cpu_worker --daemon");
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
