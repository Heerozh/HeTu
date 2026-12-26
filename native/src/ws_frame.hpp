// WebSocket 的帧（RFC 6455）：把收到的字节拆成一条条消息，给要发的消息写帧头。
//
// 这里直接吃外网来的字节。纯 C++，不碰 Python，好单独拿随机的数据去试。
#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>

namespace hetu::ws {

enum class Opcode : std::uint8_t { Continuation = 0x0, Text = 0x1, Binary = 0x2, Close = 0x8, Ping = 0x9, Pong = 0xA };

// 自己用得到的 close 码
constexpr int kNormalClosure = 1000, kProtocolError = 1002, kInvalidText = 1007, kMessageTooBig = 1009;

// 对端违反了协议，作为异常抛。code 是该用来断开它的 close 码
struct Violation {
    int code;
    const char* reason;
};

struct Message {
    Opcode kind = Opcode::Binary;  // 不会是 Continuation
    std::string_view data;         // 已经去掉掩码。下一次调 Parser 的方法之前有效
};

// close 帧里能出现的码：RFC 定义过的、注册过的，和留给应用的 3000～4999
bool valid_close_code(int code);

class Parser {
public:
    static constexpr std::size_t kUnlimited = std::numeric_limits<std::size_t>::max();

    // 一条消息最多多少字节，各个分片合起来算
    explicit Parser(std::size_t max_message = kUnlimited) : max_message_(max_message) {}

    void feed(std::string_view data);

    // next() 会不会有结果（一帧收全了，或者已经看得出不合规）。只看帧头，不动缓冲
    bool ready() const;

    // 取一条消息，没有就返回 false。分片的攒齐了才给，夹在分片中间的控制帧单独给。不合规时抛 Violation，之后就不能再用了
    bool next(Message& out);

    // 收到了、还没取走的字节数，不算已经取下来的分片
    std::size_t buffered() const { return in_.size() - at_; }

private:
    struct Header {
        Opcode opcode;
        bool final, masked;
        std::size_t size;    // 帧头的字节数，含掩码
        std::size_t length;  // 内容的字节数
    };

    // 缓冲开头的一帧收全了没有。不合规时抛 Violation
    bool peek(Header& out) const;

    std::size_t max_message_;
    std::string in_;       // [at_, 末尾) 是还没取走的
    std::size_t at_ = 0;
    bool partial_ = false;  // 正在收一条分片的消息
    Opcode partial_kind_ = Opcode::Binary;
    std::string parts_;    // 它已经收到的分片；收齐交出去之后留到下一次 next()
};

// 帧头最多多少字节（发出去的不加掩码）
constexpr std::size_t kMaxHeader = 10;

// 往 to 写一帧的帧头，内容 length 字节、不分片。返回写了多少字节
std::size_t write_header(char* to, Opcode opcode, std::size_t length);

}  // namespace hetu::ws
