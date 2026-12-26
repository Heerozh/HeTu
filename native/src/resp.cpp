// RESP2 回复的增量解析。
#include "resp.hpp"

#include <algorithm>
#include <cstring>

namespace hetu {

namespace {

// 都比真实的回复大得多，只为了让坏掉的数据流尽早被认出来，也保证下面的下标运算不会溢出
constexpr std::int64_t kMaxBulk = std::int64_t{1} << 40;
constexpr std::int64_t kMaxArray = std::int64_t{1} << 32;
constexpr std::size_t kMaxDepth = 32;

// 解析过的回复多大之后要还内存
constexpr std::size_t kKeepElems = 4096;

using Status = ReplyParser::Status;

// 从 p 读一个整数加 \r\n，p 移到后面。这样一行最多二十来个字节，没到齐时整行重读就行
Status read_int(const char*& p, const char* end, std::int64_t& value) {
    const char* q = p;
    bool negative = false;
    if (q < end && (*q == '-' || *q == '+')) negative = *q++ == '-';
    const char* digits = q;
    std::uint64_t u = 0;
    for (; q < end && *q >= '0' && *q <= '9'; q++) {
        if (q - digits >= 19) return Status::Bad;  // int64 最多 19 位
        u = u * 10 + static_cast<std::uint64_t>(*q - '0');
    }
    if (q == end) return Status::NeedMore;
    if (q == digits || *q != '\r') return Status::Bad;
    if (++q == end) return Status::NeedMore;
    if (*q != '\n') return Status::Bad;
    const std::uint64_t limit = static_cast<std::uint64_t>(INT64_MAX) + (negative ? 1 : 0);
    if (u > limit) return Status::Bad;
    value = static_cast<std::int64_t>(negative ? 0 - u : u);
    p = q + 1;
    return Status::Ready;
}

}  // namespace

ReplyParser::Status ReplyParser::parse(const char* begin, const char* end) {
    if (const auto base = reinterpret_cast<std::uintptr_t>(begin); base != base_) {
        // 缓冲搬家了（长大时换了内存）。每次至少翻倍，摊下来每个元素只改常数次
        for (Elem& e : elems_) e.p = reinterpret_cast<const char*>(reinterpret_cast<std::uintptr_t>(e.p) - base_ + base);
        base_ = base;
    }
    for (;;) {
        const char* const start = begin + pos_;
        if (start == end) return Status::NeedMore;
        const char* p = start + 1;
        const char type = *start;
        std::int64_t n = 0;
        if (type == '$' || type == '*' || type == ':') {
            if (const Status s = read_int(p, end, n); s != Status::Ready) return s;
        }
        switch (type) {
            case '$':
                if (n == -1) {
                    add(Elem::Nil, 0, p);
                    break;
                }
                if (n < 0 || n > kMaxBulk) return Status::Bad;
                if (end - p < n + 2) return Status::NeedMore;
                if (p[n] != '\r' || p[n + 1] != '\n') return Status::Bad;
                add(Elem::Bulk, n, p);
                p += n + 2;
                break;
            case ':':
                add(Elem::Int, n, p);
                break;
            case '*':
                if (n == -1) {
                    add(Elem::Nil, 0, p);
                    break;
                }
                if (n < 0 || n > kMaxArray) return Status::Bad;
                add(Elem::Array, n, p);
                if (n == 0) break;
                if (open_.size() == kMaxDepth) return Status::Bad;
                open_.push_back(n);
                pos_ = static_cast<std::size_t>(p - begin);
                continue;
            case '+':
            case '-': {
                // 行尾没到就从上次找过的地方接着找
                const char* from = begin + std::max(pos_ + 1, scanned_);
                const void* cr = from < end ? std::memchr(from, '\r', static_cast<std::size_t>(end - from)) : nullptr;
                const char* eol = cr ? static_cast<const char*>(cr) : end;
                if (end - eol < 2) {
                    scanned_ = static_cast<std::size_t>(eol - begin);
                    return Status::NeedMore;
                }
                if (eol[1] != '\n') return Status::Bad;
                add(type == '+' ? Elem::Status : Elem::Error, eol - p, p);
                p = eol + 2;
                break;
            }
            default:
                return Status::Bad;
        }
        pos_ = static_cast<std::size_t>(p - begin);
        // 收齐了一个元素，它可能正好是外面几层数组的最后一个
        while (!open_.empty() && --open_.back() == 0) open_.pop_back();
        if (open_.empty()) return Status::Ready;
    }
}

void ReplyParser::reset() {
    elems_.clear();
    open_.clear();
    pos_ = scanned_ = 0;
}

void ReplyParser::trim() {
    if (elems_.capacity() > kKeepElems) std::vector<Elem>().swap(elems_);
}

}  // namespace hetu
