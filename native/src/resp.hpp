// RESP2 的回复与命令。
#pragma once

#include <charconv>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace hetu {

// 一条回复按先序摊平成一串 Elem：数组是一个 Array 元素，后面跟着它的 n 个元素。
// p 指向连接的接收缓冲，只在处理这条回复期间有效
struct Elem {
    enum Type : std::uint8_t { Status, Error, Int, Bulk, Nil, Array };
    Type type;
    std::int64_t n;  // Int 是值，Array 是元素个数，Status / Error / Bulk 是字节数，Nil 是 0
    const char* p;

    std::string_view view() const { return {p, static_cast<std::size_t>(n)}; }
};

struct Reply {
    const Elem* elems;
    std::size_t size;

    const Elem& operator[](std::size_t i) const { return elems[i]; }
};

// 增量解析一条回复。数据没到齐就记住停在哪，下次接着来：大回复分很多次到，总共也只看一遍
class ReplyParser {
public:
    enum class Status : std::uint8_t { NeedMore, Ready, Bad };

    // [begin, end) 是这条回复已经收到的字节，begin 每次都是同一条回复的开头。两次之间缓冲可以搬家
    Status parse(const char* begin, const char* end);

    // 下面几个只在 parse 返回 Ready 之后用
    Reply reply() const { return {elems_.data(), elems_.size()}; }
    std::size_t length() const { return pos_; }  // 这条回复占多少字节

    // 准备解析下一条
    void reset();
    // 一条很大的回复过后，把多占的内存还回去
    void trim();

private:
    void add(Elem::Type type, std::int64_t n, const char* p) { elems_.push_back({type, n, p}); }

    std::vector<Elem> elems_;
    std::vector<std::int64_t> open_;  // 还没收齐的各层数组，各差几个元素
    std::uintptr_t base_ = 0;         // 上次解析时的 begin。搬过家的话 elems_ 里的指针要跟着改
    std::size_t pos_ = 0;             // 下一个元素从哪开始
    std::size_t scanned_ = 0;         // 找行尾找到哪了，只有 Status / Error 用
};

// 往发送缓冲里写命令
class CommandWriter {
public:
    explicit CommandWriter(std::string& out) : out_(out) {}

    // 一条命令写完整：out.command("ZLEXCOUNT", key, lo, hi)
    template <class... Args>
    void command(const Args&... args) {
        begin(sizeof...(args));
        (arg(args), ...);
    }

    // 参数个数不定的分开写：先 begin(参数个数，含命令名)，再正好写这么多个 arg
    void begin(std::size_t argc) { header('*', argc); }
    void arg(std::string_view s) {
        header('$', s.size());
        out_.append(s);
        out_.append("\r\n", 2);
    }
    void arg(std::int64_t n) {
        char digits[24];
        arg(decimal(n, digits));
    }
    // prefix 后面接上 id，行 key 就是这样的
    void key(std::string_view prefix, std::int64_t id) {
        char digits[24];
        const std::string_view tail = decimal(id, digits);
        header('$', prefix.size() + tail.size());
        out_.append(prefix);
        out_.append(tail);
        out_.append("\r\n", 2);
    }

    // 已经写成 RESP 的整条命令
    void raw(std::string_view commands) { out_.append(commands); }

private:
    static std::string_view decimal(std::int64_t n, char (&buf)[24]) {
        return {buf, static_cast<std::size_t>(std::to_chars(buf, buf + sizeof buf, n).ptr - buf)};
    }
    void header(char type, std::size_t n) {
        char buf[24];
        buf[0] = type;
        char* end = std::to_chars(buf + 1, buf + sizeof buf, n).ptr;
        *end++ = '\r';
        *end++ = '\n';
        out_.append(buf, static_cast<std::size_t>(end - buf));
    }

    std::string& out_;
};

}  // namespace hetu
