// 消息管道。接口见 pipeline.hpp，线上的格式见 hetu/server/pipeline 下各层。
#include "pipeline.hpp"

#include <limits>
#include <memory>

namespace hetu {

namespace {

constexpr std::size_t kNonceSize = 12;
constexpr std::size_t kUnlimited = std::numeric_limits<std::size_t>::max();

PyObject* sync_flush;  // zlib.Z_SYNC_FLUSH
PyTypeObject* codec_type;

// 失败时返回空，Python 异常已设好
template <class... Args>
Ref call(const Ref& f, Args... args) {
    PyObject* stack[] = {args...};
    return Ref::steal(PyObject_Vectorcall(f.get(), stack, sizeof...(args), nullptr));
}

// 一层没跑成：让那一层记它自己的日志，再把原来的异常抛出去
[[noreturn]] void fail(const Ref& report, PyObject* data) {
    PyObject* error = PyErr_GetRaisedException();
    if (report && !call(report, data, error)) PyErr_WriteUnraisable(report.get());
    PyErr_SetRaisedException(error);
    throw PyError{};
}

// 方向占一个字节，计数器是大端
Ref make_nonce(unsigned char sign, std::uint64_t count) {
    char bytes[kNonceSize] = {static_cast<char>(sign)};
    for (std::size_t i = 0; i < sizeof(count); i++) bytes[kNonceSize - 1 - i] = static_cast<char>(count >> (8 * i));
    return to_bytes({bytes, kNonceSize});
}

// 一条消息压缩出来的两截。短的消息 compress() 什么也不给，都在 flush() 里
Ref joined(Ref a, Ref b) {
    if (!PyBytes_Check(a.get()) || !PyBytes_Check(b.get())) raise(PyExc_TypeError, "a compressor must return bytes");
    const std::string_view head = bytes_view(a.get()), tail = bytes_view(b.get());
    if (head.empty()) return b;
    Ref all = Ref::checked(PyBytes_FromStringAndSize(nullptr, static_cast<Py_ssize_t>(head.size() + tail.size())));
    char* to = PyBytes_AS_STRING(all.get());
    std::memcpy(to, head.data(), head.size());
    std::memcpy(to + head.size(), tail.data(), tail.size());
    return all;
}

[[noreturn]] void raise_too_large(std::size_t limit) {
    static PyObject* type;
    if (!type) type = import_attr("hetu.server.pipeline.pipeline", "DecodedTooLarge").release();
    raise(type, "message is larger than %zu bytes after decoding", limit);
}

}  // namespace

Codec::Step Codec::parse(PyObject* o) {
    if (!PyTuple_Check(o) || PyTuple_GET_SIZE(o) < 3) raise(PyExc_TypeError, "a step must be a tuple, not %R", o);
    const std::string_view kind = utf8_view(PyTuple_GET_ITEM(o, 0));
    const auto expect = [&](Py_ssize_t size) {
        if (PyTuple_GET_SIZE(o) != size) raise(PyExc_TypeError, "malformed step %R", o);
    };
    const auto item = [&](Py_ssize_t i) { return Ref::borrow(PyTuple_GET_ITEM(o, i)); };
    const auto counter = [&](Py_ssize_t i) {
        const unsigned long long n = PyLong_AsUnsignedLongLong(PyTuple_GET_ITEM(o, i));
        if (n == static_cast<unsigned long long>(-1) && PyErr_Occurred()) throw PyError{};
        return static_cast<std::uint64_t>(n);
    };

    Step step{};
    step.encode = item(1);
    step.decode = item(2);
    if (kind == "msgpack") {  // 编码，解码，编码失败，解码失败
        expect(5);
        step.kind = Kind::Msgpack;
        step.encode_failed = item(3);
        step.decode_failed = item(4);
    } else if (kind == "zlib") {  // 压缩，解压，冲刷，解码失败
        expect(5);
        step.kind = Kind::Zlib;
        step.flush = item(3);
        step.decode_failed = item(4);
    } else if (kind == "crypto") {  // 加密，解密，是不是服务端，发过几条，收过几条，解码失败
        expect(7);
        step.kind = Kind::Crypto;
        const int server_side = PyObject_IsTrue(PyTuple_GET_ITEM(o, 3));
        check(server_side);
        step.send_sign = server_side ? 0x00 : 0xff;
        step.receive_sign = server_side ? 0xff : 0x00;
        step.sent = counter(4);
        step.received = counter(5);
        step.decode_failed = item(6);
    } else if (kind == "python") {  // 编码，解码，连接上的状态
        expect(4);
        step.kind = Kind::Python;
        step.ctx = item(3);
    } else {
        raise(PyExc_ValueError, "unknown step %R", o);
    }
    return step;
}

Codec::Codec(PyObject* steps, PyObject* max_decoded) : max_decoded_(kUnlimited) {
    if (max_decoded != Py_None) {
        max_decoded_ = PyLong_AsSize_t(max_decoded);
        if (max_decoded_ == static_cast<std::size_t>(-1) && PyErr_Occurred()) throw PyError{};
    }
    // max_length 是 Py_ssize_t，再大就当不限
    const bool capped = max_decoded_ < static_cast<std::size_t>(PY_SSIZE_T_MAX);
    decompress_cap_ = Ref::checked(PyLong_FromSize_t(capped ? max_decoded_ + 1 : 0));

    Ref list = Ref::checked(PySequence_Fast(steps, "steps must be a sequence"));
    const Py_ssize_t n = PySequence_Fast_GET_SIZE(list.get());
    steps_.reserve(static_cast<std::size_t>(n));
    for (Py_ssize_t i = 0; i < n; i++) steps_.push_back(parse(PySequence_Fast_GET_ITEM(list.get(), i)));
}

Ref Codec::forward(Step& step, PyObject* data) {
    Ref out;
    switch (step.kind) {
        case Kind::Msgpack:
            out = call(step.encode, data);
            break;
        case Kind::Zlib: {
            // Z_SYNC_FLUSH：对端马上就能解出这一条，流还接着用
            Ref head = call(step.encode, data);
            Ref tail = head ? call(step.flush, sync_flush) : Ref();
            if (tail) out = joined(std::move(head), std::move(tail));
            break;
        }
        case Kind::Crypto: {
            Ref nonce = make_nonce(step.send_sign, ++step.sent);
            out = call(step.encode, nonce.get(), data, Py_None);
            break;
        }
        case Kind::Python:
            out = call(step.encode, step.ctx.get(), data);
            break;
    }
    if (!out) fail(step.encode_failed, data);
    return out;
}

Ref Codec::backward(Step& step, PyObject* data) {
    Ref out;
    switch (step.kind) {
        case Kind::Msgpack:
            out = call(step.decode, data);
            break;
        case Kind::Zlib:
            out = call(step.decode, data, decompress_cap_.get());
            break;
        case Kind::Crypto: {
            Ref nonce = make_nonce(step.receive_sign, ++step.received);
            out = call(step.decode, nonce.get(), data, Py_None);
            break;
        }
        case Kind::Python:
            out = call(step.decode, step.ctx.get(), data);
            break;
    }
    if (!out) fail(step.decode_failed, data);
    // 不认得的层也查：它自己多半不知道有上限
    if (PyBytes_Check(out.get()) && bytes_view(out.get()).size() > max_decoded_) raise_too_large(max_decoded_);
    return out;
}

Ref Codec::encode(PyObject* message) {
    Ref data = Ref::borrow(message);
    for (Step& step : steps_) data = forward(step, data.get());
    if (!PyBytes_Check(data.get())) raise(PyExc_TypeError, "the last layer must return bytes, not %s", Py_TYPE(data.get())->tp_name);
    return data;
}

Ref Codec::decode(PyObject* message) {
    Ref data = Ref::borrow(message);
    for (auto step = steps_.rbegin(); step != steps_.rend(); ++step) data = backward(*step, data.get());
    return data;
}

int Codec::traverse(visitproc visit, void* arg) const {
    for (const Step& s : steps_) {
        for (const Ref* r : {&s.encode, &s.decode, &s.flush, &s.ctx, &s.encode_failed, &s.decode_failed}) {
            if (int stop = visit_ref(*r, visit, arg)) return stop;
        }
    }
    return 0;
}

// ============ Python 类型 ============

namespace {

struct CodecObject {
    PyObject_HEAD
    Codec* impl;
};

Codec* impl_of(PyObject* o) { return reinterpret_cast<CodecObject*>(o)->impl; }

PyObject* codec_new(PyTypeObject* type, PyObject* args, PyObject* kwargs) noexcept {
    return guarded([&]() -> Ref {
        PyObject *steps, *max_decoded = Py_None;
        static const char* keywords[] = {"steps", "max_decoded", nullptr};
        if (!PyArg_ParseTupleAndKeywords(args, kwargs, "O|O:Codec", const_cast<char**>(keywords), &steps, &max_decoded)) throw PyError{};
        auto impl = std::make_unique<Codec>(steps, max_decoded);
        Ref self = Ref::checked(type->tp_alloc(type, 0));
        reinterpret_cast<CodecObject*>(self.get())->impl = impl.release();
        return self;
    });
}

int codec_traverse(PyObject* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(self));
    const Codec* codec = impl_of(self);
    return codec ? codec->traverse(visit, arg) : 0;
}

void codec_dealloc(PyObject* self) {
    PyObject_GC_UnTrack(self);
    delete impl_of(self);
    PyTypeObject* type = Py_TYPE(self);
    type->tp_free(self);
    Py_DECREF(type);
}

PyObject* codec_encode(PyObject* self, PyObject* message) noexcept {
    return guarded([&] { return impl_of(self)->encode(message); });
}

PyObject* codec_decode(PyObject* self, PyObject* data) noexcept {
    return guarded([&] { return impl_of(self)->decode(data); });
}

PyMethodDef codec_methods[] = {
    {"encode", codec_encode, METH_O, nullptr},
    {"decode", codec_decode, METH_O, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyType_Slot codec_slots[] = {
    // 不用 tp_clear：里面的都是各层给的函数，不会反过来拿着 Codec
    {Py_tp_new, reinterpret_cast<void*>(codec_new)},
    {Py_tp_traverse, reinterpret_cast<void*>(codec_traverse)},
    {Py_tp_dealloc, reinterpret_cast<void*>(codec_dealloc)},
    {Py_tp_methods, codec_methods},
    {0, nullptr},
};

PyType_Spec codec_spec = {
    "hetu._native.Codec", sizeof(CodecObject), 0, Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_IMMUTABLETYPE, codec_slots,
};

}  // namespace

Codec& codec_from(PyObject* o) {
    if (!Py_IS_TYPE(o, codec_type)) raise(PyExc_TypeError, "expected core.Codec, not %s", Py_TYPE(o)->tp_name);
    return *impl_of(o);
}

void init_pipeline(PyObject* module) {
    sync_flush = import_attr("zlib", "Z_SYNC_FLUSH").release();
    codec_type = reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromModuleAndSpec(module, &codec_spec, nullptr)).release());
    check(PyModule_AddObjectRef(module, "Codec", reinterpret_cast<PyObject*>(codec_type)));
}

}  // namespace hetu
