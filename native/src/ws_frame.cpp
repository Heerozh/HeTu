// 拆帧、封帧。宽严照原来用的 aiohttp：没加掩码的照收，长度没用最短的写法也照收。
#include "ws_frame.hpp"

#include <cstring>

namespace hetu::ws {

namespace {

// 空闲的连接最多留这么大的缓冲
constexpr std::size_t kKeep = 4 * 1024;

std::uint64_t read_be(const unsigned char* p, std::size_t n) {
    std::uint64_t v = 0;
    for (std::size_t i = 0; i < n; i++) v = v << 8 | p[i];
    return v;
}

void unmask(char* p, std::size_t n, const char* mask) {
    std::uint64_t wide;
    std::memcpy(&wide, mask, 4);
    std::memcpy(reinterpret_cast<char*>(&wide) + 4, mask, 4);
    std::size_t i = 0;
    for (; i + 8 <= n; i += 8) {
        std::uint64_t v;
        std::memcpy(&v, p + i, 8);
        v ^= wide;
        std::memcpy(p + i, &v, 8);
    }
    for (; i < n; i++) p[i] = static_cast<char>(p[i] ^ mask[i % 4]);
}

void release(std::string& s) {
    s.clear();
    if (s.capacity() > kKeep) std::string().swap(s);
}

}  // namespace

bool valid_close_code(int code) {
    if (code >= 3000) return code < 5000;
    // 1004 没定义；1005、1006、1015 只在本地表示没收到 close 帧、断线、TLS 失败，不会出现在帧里
    return code >= 1000 && code <= 1014 && !(code >= 1004 && code <= 1006);
}

void Parser::feed(std::string_view data) {
    if (at_ == in_.size()) {
        release(in_);
        at_ = 0;
    } else if (at_ >= in_.size() - at_) {
        // 取走的比剩下的多才往前挪，摊下来每个字节只搬常数次
        in_.erase(0, at_);
        at_ = 0;
    }
    in_.append(data);
}

bool Parser::peek(Header& h) const {
    const auto* p = reinterpret_cast<const unsigned char*>(in_.data()) + at_;
    const std::size_t have = buffered();
    if (have < 2) return false;

    if (p[0] & 0x70) throw Violation{kProtocolError, "Received frame with non-zero reserved bits"};
    h.final = p[0] & 0x80;
    h.opcode = static_cast<Opcode>(p[0] & 0x0F);
    h.masked = p[1] & 0x80;
    h.length = p[1] & 0x7F;
    h.size = 2;

    bool control = false;
    switch (h.opcode) {
        case Opcode::Continuation:
        case Opcode::Text:
        case Opcode::Binary:
            break;
        case Opcode::Close:
        case Opcode::Ping:
        case Opcode::Pong:
            control = true;
            break;
        default:
            throw Violation{kProtocolError, "Unexpected opcode"};
    }
    if (control) {
        if (!h.final) throw Violation{kProtocolError, "Received fragmented control frame"};
        if (h.length > 125) throw Violation{kProtocolError, "Control frame payload cannot be larger than 125 bytes"};
    } else if (h.length >= 126) {
        const std::size_t extra = h.length == 126 ? 2 : 8;
        if (have < 2 + extra) return false;
        const std::uint64_t length = read_be(p + 2, extra);
        if (length > kUnlimited / 2) throw Violation{kMessageTooBig, "Message size exceeds limit"};
        h.length = static_cast<std::size_t>(length);
        h.size += extra;
    }
    // 看到长度就拒，不先收进来
    if (!control && h.length > max_message_ - (partial_ ? parts_.size() : 0)) throw Violation{kMessageTooBig, "Message size exceeds limit"};
    if (h.masked) h.size += 4;
    return have >= h.size && have - h.size >= h.length;
}

bool Parser::ready() const {
    try {
        Header h;
        return peek(h);
    } catch (const Violation&) {
        return true;
    }
}

bool Parser::next(Message& out) {
    if (!partial_) release(parts_);
    Header h;
    while (peek(h)) {
        char* data = in_.data() + at_ + h.size;
        if (h.masked) unmask(data, h.length, data - 4);
        at_ += h.size + h.length;
        const std::string_view payload(data, h.length);

        switch (h.opcode) {
            case Opcode::Close:
            case Opcode::Ping:
            case Opcode::Pong:
                out = {h.opcode, payload};
                return true;
            case Opcode::Continuation:
                if (!partial_) throw Violation{kProtocolError, "Continuation frame for non started message"};
                parts_.append(payload);
                if (!h.final) break;
                partial_ = false;
                out = {partial_kind_, parts_};
                return true;
            case Opcode::Text:
            case Opcode::Binary:
                if (partial_) throw Violation{kProtocolError, "The opcode in non-fin frame is expected to be zero"};
                if (h.final) {
                    out = {h.opcode, payload};
                    return true;
                }
                partial_ = true;
                partial_kind_ = h.opcode;
                parts_.assign(payload);
                break;
        }
    }
    return false;
}

std::size_t write_header(char* to, Opcode opcode, std::size_t length) {
    const auto put_be = [&](std::size_t bytes) {
        for (std::size_t i = 0; i < bytes; i++) to[2 + i] = static_cast<char>(static_cast<std::uint64_t>(length) >> (8 * (bytes - 1 - i)));
        return 2 + bytes;
    };
    to[0] = static_cast<char>(0x80 | static_cast<int>(opcode));
    if (length < 126) {
        to[1] = static_cast<char>(length);
        return 2;
    }
    to[1] = static_cast<char>(length < 65536 ? 126 : 127);
    return put_be(length < 65536 ? 2 : 8);
}

}  // namespace hetu::ws
