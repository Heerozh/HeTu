// 一条连接的消息管道（Python 侧的 core.Codec）：握完手之后，把一条消息依次过每一层，编成要发的字节，或者解回来。
//
// 加解密、压缩、msgpack 都还是原来那几个库，这里只是把它们串起来，不经过 Python 的函数。每层怎么跑由
// MessageProcessLayer.native_step_ 给出，不认得的层调它自己的 encode / decode。
#pragma once

#include "aio.hpp"

#include <vector>

namespace hetu {

class Codec {
public:
    // steps 是各层的 native_step_()，按管道的顺序。max_decoded 同 MessagePipeline.max_decoded_size，None 是不限
    Codec(PyObject* steps, PyObject* max_decoded);

    // 压缩的流、加密的计数器都是按顺序走的：编出来的要马上发出去，中间不能再编别的，不然对端解不开。
    // 返回的是 bytes
    Ref encode(PyObject* message);
    // data 是 bytes
    Ref decode(PyObject* data);

    int traverse(visitproc visit, void* arg) const;

private:
    enum class Kind : std::uint8_t { Msgpack, Zlib, Crypto, Python };

    struct Step {
        Kind kind;
        Ref encode, decode;  // 直接调的函数。zlib 的 encode 是 compress
        Ref flush;           // zlib 才有
        Ref ctx;             // Python 才有：这一层在这条连接上的状态
        Ref encode_failed, decode_failed;  // 出错时调它们记日志，可以为空
        // 加密用的 nonce：一个字节的方向，加上从 1 开始数的计数器，不上线路
        unsigned char send_sign = 0, receive_sign = 0;
        std::uint64_t sent = 0, received = 0;
    };

    static Step parse(PyObject* step);
    Ref forward(Step& step, PyObject* data);
    Ref backward(Step& step, PyObject* data);

    std::vector<Step> steps_;
    std::size_t max_decoded_;
    Ref decompress_cap_;  // 传给解压对象的 max_length：比上限多 1，好认出超了的；0 是不限
};

// core.Codec 对象里的，不是这个类型抛 TypeError。返回的引用和 o 活得一样久
Codec& codec_from(PyObject* o);

}  // namespace hetu
