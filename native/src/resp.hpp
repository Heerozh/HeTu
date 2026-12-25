// RESP2 的回复与命令。
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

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

}  // namespace hetu
