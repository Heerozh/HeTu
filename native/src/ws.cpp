// 一条 WebSocket 连接（Python 侧的 core.WsConn）：收发、心跳、背压、关闭。
//
// 字节的收发仍是 aiohttp 的 transport，HTTP 升级也是它做的，到这里已经是 WebSocket 了。来了数据它调 feed_data，断线了调
// feed_eof；写用 transport.write()，堵没堵看 protocol.writing_paused。见 hetu/server/adapters/aiohttp_app.py。
//
// 谁拿着谁：aiohttp 的协议对象拿着连接，断线时放手；连接拿着 transport、协议对象，断线时也放手；在等消息、等断开的可等待
// 对象由连接拿着，免得等到一半被 GC 收走。
//
// 调 Python 代码（写 transport、过管道的各层）期间连接可能被 fail，所以调完要重新看一眼状态。parser_ 给出的内容只在下次用它
// 之前有效，先变成 Python 对象再调别的。
#include "pipeline.hpp"
#include "rpc.hpp"
#include "ws_frame.hpp"

#include <algorithm>
#include <memory>
#include <optional>
#include <vector>

namespace hetu {

namespace {

// 收到了还没取走的超过这么多，而且里面有完整的一条（是处理不过来，不是消息大），就先不读 socket；降到一半再接着读
constexpr std::size_t kMaxBuffered = 64 * 1024;
// 连着交出这么多条都没等过，就让出一次事件循环，免得一个客户端灌一大批把别人饿着
constexpr int kMaxStreak = 64;
// close 帧里的原因最多多少字节
constexpr std::size_t kMaxReason = 123;

PyObject *s_write, *s_close, *s_abort, *s_is_closing, *s_pause_reading, *s_resume_reading, *s_writing_paused;
PyObject *q_recv, *q_next_message, *q_send, *q_drain, *q_wait_closed;  // 忘了 await 时报的名字
PyObject* asyncio_sleep;
PyObject* zero;
PyTypeObject* ws_type;

// hetu 的包里的东西，第一次用到时取，之后一直留着
struct Imports {
    PyObject *closed, *draining, *protocol_error;  // hetu.server.conn 的异常
    PyObject* replied;                             // STATS.replied
};

const Imports& imports() {
    static Imports i{};
    if (!i.replied) {
        i.closed = import_attr("hetu.server.conn", "ConnectionClosed").release();
        i.draining = import_attr("hetu.server.conn", "Draining").release();
        i.protocol_error = import_attr("hetu.server.conn", "ProtocolError").release();
        i.replied = Ref::checked(PyObject_GetAttrString(import_attr("hetu.common.stats", "STATS").get(), "replied")).release();
    }
    return i;
}

[[noreturn]] void raise_closed() {
    PyErr_SetNone(imports().closed);
    throw PyError{};
}

// 报文解不开。原来的异常留作 __cause__
[[noreturn]] void raise_undecodable() {
    Ref cause = take_error();
    if (!PyErr_GivenExceptionMatches(cause.get(), PyExc_Exception)) raise_object(std::move(cause));
    Ref name = Ref::checked(PyType_GetName(Py_TYPE(cause.get())));
    PyErr_Format(PyExc_ValueError, "Invalid message encoding: %U:%S", name.get(), cause.get());
    Ref error = take_error();
    PyException_SetContext(error.get(), cause.new_ref());
    PyException_SetCause(error.get(), cause.release());
    raise_object(std::move(error));
}

bool is_true(const Ref& o) {
    const int v = PyObject_IsTrue(o.get());
    check(v);
    return v;
}

PyObject* on_timer(PyObject* conn_ref, PyObject*) noexcept;
PyMethodDef on_timer_def = {"on_timer", on_timer, METH_NOARGS, nullptr};

class ReceiveOp;
class ClosedOp;

// ============ 连接 ============

class WsConn {
public:
    struct Options {
        Ref loop, transport, protocol;
        Ref drain;  // async def drain()：等写缓冲疏通。断线时醒来，可能抛 ConnectionError
        std::size_t max_size;
        double ping_interval;  // 秒，kNever 是不发。等 pong 的时间是它的一半
        double close_timeout, abort_timeout;
    };

    // 建好时是关着的，open() 之后才能用
    explicit WsConn(PyObject* self) : self_(self), timer_(self, &on_timer_def) {}
    ~WsConn() { timer_.stop(); }

    void open(Options options);
    bool opened() const { return bool(loop_); }
    void start(PyObject* codec, PyObject* calls);
    // 直通 RPC 用的，不直通就是空
    const std::shared_ptr<const RpcContext>& calls() const { return calls_; }

    // ---- aiohttp 调 ----
    void feed(std::string_view data);
    void lost() noexcept;
    void on_timer() noexcept;

    // ---- 收 ----
    // 还能不能接着收。不能就抛 ConnectionClosed 或 Draining
    void check_receiving() const;
    // 取一条消息、控制帧，没有就返回 false。对端违反协议的，断开、抛 ConnectionClosed
    bool take(ws::Message& out);
    // 收到的消息按协议对象的样子交出去：文本是 str，二进制是 bytes
    Ref raw(const ws::Message& m);
    // 过一遍管道。文本帧、空帧原样交出，由 Python 去拒
    Ref decode(const ws::Message& m);
    void answer_ping(std::string_view payload);
    [[noreturn]] void peer_closed(std::string_view payload);
    // 该不该让出一次
    bool take_turn() { return ++streak_ > kMaxStreak ? (streak_ = 0, true) : false; }
    void rest() { streak_ = 0; }
    void stop_receiving() noexcept;

    // ---- 发 ----
    bool closed() const { return closed_; }
    // 写一帧。写不出去就当断开了，抛 ConnectionClosed
    void write(ws::Opcode opcode, std::string_view payload);
    // 写缓冲堵着没有
    bool congested();
    Ref drain() { return Ref::checked(PyObject_CallNoArgs(drain_.get())); }
    bool try_reply(PyObject* message);

    void fail(int code, std::string_view reason) noexcept;

    Ref protocol_error() const;
    std::optional<int> close_code() const { return close_code_; }

    int traverse(visitproc visit, void* arg) const;
    void clear() noexcept;

    // 排进 push_queue、还没写出去的回复有几条，Python 那边增减
    Py_ssize_t unsent_replies = 0;

    // 正在收消息的，最多一个；它等着的时候要叫得醒
    ReceiveOp* receiver = nullptr;
    // 在 wait_closed 里等的
    std::vector<ClosedOp*> closers;
    // 上面这些的可等待对象
    std::vector<Ref> holds;
    void release(PyObject* awaitable) noexcept;

    void wake_at(double when, double t) noexcept { timer_.wake_at(loop_.get(), when, t); }

private:
    Codec& codec() const;
    [[noreturn]] void violated(const ws::Violation& v);
    void send_close(int code, std::string_view reason) noexcept;
    void shut(bool wait_peer) noexcept;
    void close_transport() noexcept;
    void discard() noexcept;
    void pause_reading();
    void resume_reading();
    double heartbeat(double t) noexcept;
    void wake_receiver() noexcept;
    void wake_closers() noexcept;

    PyObject* const self_;
    Ref loop_, transport_, protocol_, drain_;
    Ref codec_object_;
    Codec* codec_ = nullptr;
    std::shared_ptr<const RpcContext> calls_;
    ws::Parser parser_;

    bool closed_ = true;     // 不能再发了：本端 fail 了，或者对端关了、违反了协议、不回 ping、断线了
    bool ended_ = true;      // 不再交出消息。断线了的，已经收到的还会交完
    bool draining_ = false;  // 关服排空：不再交出新消息
    bool reading_paused_ = false;
    bool congested_ = false;  // 上次写完时堵着。是假就一定没堵：只有写才会堵
    std::optional<int> close_code_;       // 本端先断开的，用的什么码
    std::optional<ws::Violation> error_;  // 对端违反了什么协议
    int streak_ = 0;

    double ping_interval_ = kNever, close_timeout_ = 0, abort_timeout_ = 0;
    double last_data_ = 0;  // 上次收到数据的时刻
    double pong_by_ = kNever;   // 发了 ping，最晚这时要收到点什么
    double close_by_ = kNever;  // 最晚这时要等到对端的 close 帧，过了就关 TCP
    double abort_by_ = kNever;  // 最晚这时要断开，过了就 abort
    Timer timer_;
};

struct WsObject {
    PyObject_HEAD
    WsConn* impl;
};

WsConn& conn_of(PyObject* o) { return *reinterpret_cast<WsObject*>(o)->impl; }

// ============ 可等待的操作 ============

// 收一条消息。raw：原样交出，否则过一遍管道；能直通的 RPC 当场做完、回复，接着收下一条，直到有一条要 Python 处理。直通的调用
// 抛了异常就交出 None，这时日志已经记了
class ReceiveOp final : public Op {
public:
    ReceiveOp(PyObject* owner, bool raw, double timeout) : owner_(Ref::borrow(owner)), conn_(conn_of(owner)), raw_(raw), timeout_(timeout) {}

    bool start() override {
        if (conn_.receiver) raise(PyExc_RuntimeError, "another task is already receiving from this connection");
        conn_.holds.push_back(Ref::borrow(awaitable()));
        conn_.receiver = this;
        if (timeout_ != kNever) deadline_ = now() + timeout_;
        if (!raw_) calls_ = conn_.calls();
        return step();
    }
    bool resume() override { return phase_ == Phase::Receiving ? step() : proceed(); }
    void awaited(Ref result) override {
        if (phase_ == Phase::Calling) result_ = std::move(result);
    }
    Ref result() override {
        leave();
        return std::move(message_);
    }
    void cancel() noexcept override { leave(); }
    int traverse(visitproc visit, void* arg) override {
        for (const Ref* r : {&owner_, &message_, &result_, &error_, &request_.func}) {
            if (int stop = visit_ref(*r, visit, arg)) return stop;
        }
        // 和连接共用一份，每个引用只能报一次：连接还拿着的话由它去报
        return calls_ && calls_ != conn_.calls() ? calls_->traverse(visit, arg) : 0;
    }

    // 有动静了（来了消息、断开了、不收了）。没在等就什么也不做：它自己接着往下走时会看到
    void notify() noexcept {
        if (std::exchange(waiting_, false)) wake();
    }
    bool waiting() const { return waiting_; }
    double deadline() const { return deadline_; }
    void time_out() noexcept {
        expired_ = true;
        notify();
    }

private:
    bool step() {
        for (;;) {
            conn_.check_receiving();
            if (conn_.take_turn()) {
                await_on(Ref::checked(PyObject_CallOneArg(asyncio_sleep, zero)));
                return false;
            }
            ws::Message m;
            if (!conn_.take(m)) {
                if (conn_.closed()) raise_closed();
                if (expired_) {
                    message_ = Ref::borrow(Py_None);
                    return true;
                }
                conn_.rest();
                waiting_ = true;
                if (deadline_ != kNever) conn_.wake_at(deadline_, now());
                return false;
            }
            switch (m.kind) {
                case ws::Opcode::Ping:
                    conn_.answer_ping(m.data);
                    if (conn_.congested()) {
                        // 对端光发 ping、不收 pong：等它收了再接着，不然写缓冲会一直涨
                        await_on(conn_.drain());
                        return false;
                    }
                    break;
                case ws::Opcode::Close:
                    conn_.peer_closed(m.data);  // 不会返回
                case ws::Opcode::Text:
                case ws::Opcode::Binary:
                    message_ = raw_ ? conn_.raw(m) : conn_.decode(m);
                    // 过管道的途中被 fail 了：不再交出去
                    conn_.check_receiving();
                    if (calls_ && PyList_CheckExact(message_.get()) && calls_->accept(message_.get(), request_)) return call();
                    return true;
                default:
                    break;
            }
        }
    }
    // 直通一次调用。返回值同 step()
    bool call() {
        phase_ = Phase::Calling;
        return attempt([&] { return calls_->invoke(message_.get(), request_); }) ? false : proceed();
    }
    // 等一个协程，它抛的异常（建它时抛的也算）留在 error_ 里。返回 false 就是没得等
    template <class F>
    bool attempt(F make) {
        try {
            await_on(make());
            return true;
        } catch (const PyError&) {
            failed();
            return false;
        }
    }
    // 等的东西有结果了，接着往下做。返回值同 step()
    bool proceed() {
        if (phase_ == Phase::Calling) {
            if (error_) report();
            if (calls_->just_logged_in(request_)) {
                phase_ = Phase::LoggingIn;
                if (attempt([&] { return calls_->logged_in(); })) return false;
            }
        }
        if (phase_ == Phase::LoggingIn && error_) report();
        if (failed_call_) {
            message_ = Ref::borrow(Py_None);
            return true;
        }
        if (phase_ != Phase::Queueing) {
            Ref reply = calls_->reply_to(result_.get(), request_, rsp_);
            result_.reset();
            if (!conn_.try_reply(reply.get())) {
                phase_ = Phase::Queueing;
                await_on(calls_->queue(reply.get()));
                return false;
            }
        }
        if (rsp_ && request_.sync_id) calls_->sync(request_.sync_id);
        phase_ = Phase::Receiving;
        request_ = {};
        message_.reset();
        return step();
    }
    void report() {
        Ref error = std::move(error_);
        failed_call_ = true;
        calls_->report(message_.get(), request_, error.get());
    }
    void failed() override {
        switch (phase_) {
            case Phase::Receiving:
                // 等写缓冲疏通时断线了。已经收到的照样要交完
                if (!PyErr_ExceptionMatches(PyExc_ConnectionError)) throw PyError{};
                PyErr_Clear();
                return;
            case Phase::Calling:
            case Phase::LoggingIn:
                // 只算这次调用失败。取消之类照样往外抛
                if (!PyErr_ExceptionMatches(PyExc_Exception)) throw PyError{};
                error_ = take_error();
                return;
            case Phase::Queueing:
                throw PyError{};
        }
    }
    void leave() noexcept {
        waiting_ = false;
        const auto calls = std::move(calls_);
        if (conn_.receiver != this) return;
        conn_.receiver = nullptr;
        conn_.release(awaitable());
    }

    Ref owner_;
    WsConn& conn_;
    const bool raw_;
    const double timeout_;
    double deadline_ = kNever;
    bool waiting_ = false, expired_ = false;
    Ref message_;

    // 直通的调用走到哪了
    enum class Phase : std::uint8_t {
        Receiving,  // 没在调用
        Calling,    // 在等它做完
        LoggingIn,  // 它登录了，在等 logged_in()
        Queueing,   // 回复不能当场发，在等排队
    };
    std::shared_ptr<const RpcContext> calls_;
    Phase phase_ = Phase::Receiving;
    RpcRequest request_;  // 里面借的名字、sync_id 在 message_ 里
    Ref result_, error_;
    bool rsp_ = false, failed_call_ = false;
};

// 发一条编好的消息，写完发现堵了就等疏通。data 为空：什么也不发，只等疏通
class SendOp final : public Op {
public:
    SendOp(PyObject* owner, PyObject* data) : owner_(Ref::borrow(owner)), conn_(conn_of(owner)), data_(Ref::borrow(data)) {}

    bool start() override {
        if (conn_.closed()) raise_closed();
        if (Ref data = std::move(data_)) {
            if (PyBytes_Check(data.get())) conn_.write(ws::Opcode::Binary, bytes_view(data.get()));
            else if (PyUnicode_Check(data.get())) conn_.write(ws::Opcode::Text, utf8_view(data.get()));
            else raise(PyExc_TypeError, "a message must be bytes or str, not %s", Py_TYPE(data.get())->tp_name);
        }
        if (!conn_.congested()) return true;
        await_on(conn_.drain());
        return false;
    }
    Ref result() override {
        // 堵着的时候断开了：这一帧多半没发出去
        if (conn_.closed()) raise_closed();
        return Ref::borrow(Py_None);
    }
    int traverse(visitproc visit, void* arg) override { return visit_ref(owner_, visit, arg); }

private:
    void failed() override {
        if (!PyErr_ExceptionMatches(PyExc_ConnectionError)) throw PyError{};
        PyErr_Clear();
        raise_closed();
    }

    Ref owner_;
    WsConn& conn_;
    Ref data_;
};

// 等到连接关了
class ClosedOp final : public Op {
public:
    explicit ClosedOp(PyObject* owner) : owner_(Ref::borrow(owner)), conn_(conn_of(owner)) {}

    bool start() override {
        if (conn_.closed()) return true;
        conn_.holds.push_back(Ref::borrow(awaitable()));
        conn_.closers.push_back(this);
        return false;
    }
    Ref result() override { return Ref::borrow(Py_None); }
    void cancel() noexcept override {
        if (std::erase(conn_.closers, this)) conn_.release(awaitable());
    }
    int traverse(visitproc visit, void* arg) override { return visit_ref(owner_, visit, arg); }

    void notify() noexcept { wake(); }

private:
    Ref owner_;
    WsConn& conn_;
};

// ============ WsConn 的实现 ============

void WsConn::open(Options options) {
    if (opened()) raise(PyExc_RuntimeError, "the connection is open already");
    loop_ = std::move(options.loop);
    ping_interval_ = options.ping_interval;
    close_timeout_ = options.close_timeout;
    abort_timeout_ = options.abort_timeout;
    if (options.transport.get() == Py_None) return;  // 升级途中就断线了：一直是关着的
    transport_ = std::move(options.transport);
    protocol_ = std::move(options.protocol);
    drain_ = std::move(options.drain);
    parser_ = ws::Parser(options.max_size);
    closed_ = ended_ = false;
    last_data_ = now();
    wake_at(last_data_ + ping_interval_, last_data_);
}

void WsConn::start(PyObject* codec, PyObject* calls) {
    codec_ = &codec_from(codec);
    codec_object_ = Ref::borrow(codec);
    calls_ = calls == Py_None ? nullptr : std::make_shared<const RpcContext>(calls);
}

void WsConn::wake_receiver() noexcept {
    if (receiver) receiver->notify();
}

void WsConn::wake_closers() noexcept {
    // 叫醒之后它们自己不会再来登记、注销
    for (ClosedOp* op : std::exchange(closers, {})) {
        op->notify();
        release(op->awaitable());
    }
}

void WsConn::release(PyObject* awaitable) noexcept {
    const auto at = std::ranges::find_if(holds, [&](const Ref& r) { return r.get() == awaitable; });
    if (at == holds.end()) return;
    Ref hold = std::move(*at);  // 出了这里才放手：可能就此回收
    holds.erase(at);
}

// ---- 收 ----

void WsConn::feed(std::string_view data) {
    last_data_ = now();
    pong_by_ = kNever;
    parser_.feed(data);
    if (closed_) return discard();
    if (receiver && receiver->waiting()) {
        if (parser_.ready()) receiver->notify();
    } else if (!reading_paused_ && parser_.buffered() > kMaxBuffered && parser_.ready()) {
        pause_reading();
    }
}

void WsConn::lost() noexcept {
    timer_.stop();
    closed_ = true;
    // 和 aiohttp、push_queue 都是互相拿着，这里断开。放手时可能执行别的代码，等状态都改好了再放。正在收消息的那个自己还留着
    // calls，把已经收到的做完
    Ref transport = std::move(transport_), protocol = std::move(protocol_), drain = std::move(drain_);
    const auto calls = std::move(calls_);
    wake_receiver();
    wake_closers();
}

void WsConn::check_receiving() const {
    if (ended_) raise_closed();
    if (draining_) {
        PyErr_SetNone(imports().draining);
        throw PyError{};
    }
}

bool WsConn::take(ws::Message& out) {
    if (reading_paused_ && parser_.buffered() <= kMaxBuffered / 2) resume_reading();
    try {
        if (parser_.next(out)) return true;
    } catch (const ws::Violation& v) {
        violated(v);
    }
    // 剩下的不够一条，得接着读才等得到。大的分片消息，前面几片就能让它停读
    if (reading_paused_) resume_reading();
    return false;
}

Ref WsConn::raw(const ws::Message& m) {
    if (m.kind == ws::Opcode::Binary) return to_bytes(m.data);
    if (Ref text = Ref::steal(PyUnicode_DecodeUTF8(m.data.data(), static_cast<Py_ssize_t>(m.data.size()), nullptr))) return text;
    if (!PyErr_ExceptionMatches(PyExc_UnicodeDecodeError)) throw PyError{};
    PyErr_Clear();
    violated({ws::kInvalidText, "Invalid UTF-8 text message"});
}

Codec& WsConn::codec() const {
    if (!codec_) raise(PyExc_RuntimeError, "start() has not been called");
    return *codec_;
}

Ref WsConn::decode(const ws::Message& m) {
    Ref data = raw(m);
    if (m.kind != ws::Opcode::Binary || m.data.empty()) return data;
    Codec& codec = this->codec();
    Ref hold = codec_object_;
    Ref message;
    try {
        message = codec.decode(data.get());
    } catch (const PyError&) {
        raise_undecodable();
    }
    if (!PyList_CheckExact(message.get()) || !PyList_GET_SIZE(message.get())) raise(PyExc_ValueError, "Invalid message format");
    return message;
}

void WsConn::answer_ping(std::string_view payload) {
    if (!closed_) write(ws::Opcode::Pong, payload);
}

void WsConn::peer_closed(std::string_view payload) {
    // 内容要么是空的，要么是两字节的码，后面跟着 UTF-8 的原因
    if (payload.size() == 1) violated({ws::kProtocolError, "Invalid close frame"});
    if (payload.size() >= 2) {
        const auto* p = reinterpret_cast<const unsigned char*>(payload.data());
        if (!ws::valid_close_code(p[0] << 8 | p[1])) violated({ws::kProtocolError, "Invalid close code"});
        raw({ws::Opcode::Text, payload.substr(2)});
    }
    ended_ = true;
    if (!closed_) {
        send_close(ws::kNormalClosure, {});
        shut(false);
    }
    raise_closed();
}

void WsConn::violated(const ws::Violation& v) {
    ended_ = true;
    error_ = v;
    if (!closed_) {
        send_close(v.code, {});
        shut(false);
    }
    raise_closed();
}

void WsConn::stop_receiving() noexcept {
    draining_ = true;
    wake_receiver();
}

void WsConn::pause_reading() {
    reading_paused_ = true;
    Ref protocol = protocol_;
    if (protocol) Ref::checked(PyObject_CallMethodNoArgs(protocol.get(), s_pause_reading));
}

void WsConn::resume_reading() {
    reading_paused_ = false;
    last_data_ = now();  // 停读期间收不到东西，心跳从这时重新算
    Ref protocol = protocol_;
    if (protocol) Ref::checked(PyObject_CallMethodNoArgs(protocol.get(), s_resume_reading));
}

// ---- 发 ----

bool WsConn::congested() {
    if (!congested_) return false;
    Ref protocol = protocol_;
    congested_ = protocol && is_true(Ref::checked(PyObject_GetAttr(protocol.get(), s_writing_paused)));
    return congested_;
}

void WsConn::write(ws::Opcode opcode, std::string_view payload) {
    char header[ws::kMaxHeader];
    const std::size_t size = ws::write_header(header, opcode, payload.size());
    Ref frame = Ref::checked(PyBytes_FromStringAndSize(nullptr, static_cast<Py_ssize_t>(size + payload.size())));
    std::memcpy(PyBytes_AS_STRING(frame.get()), header, size);
    if (!payload.empty()) std::memcpy(PyBytes_AS_STRING(frame.get()) + size, payload.data(), payload.size());

    Ref transport = transport_;
    if (!transport) raise_closed();
    if (!Ref::steal(PyObject_CallMethodOneArg(transport.get(), s_write, frame.get()))) {
        // 写出错之后，断线的通知还没到：uvloop 这时抛 RuntimeError
        Ref error = take_error();
        if (!is_true(Ref::checked(PyObject_CallMethodNoArgs(transport.get(), s_is_closing)))) raise_object(std::move(error));
        if (!closed_) shut(false);
        raise_closed();
    }
    congested_ = true;  // 可能堵了，congested() 去看
}

bool WsConn::try_reply(PyObject* message) {
    if (closed_ || unsent_replies || congested()) return false;
    Codec& codec = this->codec();
    Ref hold = codec_object_;
    Ref data = codec.encode(message);
    if (closed_) raise_closed();  // 编码途中被 fail 了
    write(ws::Opcode::Binary, bytes_view(data.get()));
    Ref size = Ref::checked(PyLong_FromSsize_t(PyBytes_GET_SIZE(data.get())));
    Ref::checked(PyObject_CallOneArg(imports().replied, size.get()));
    return true;
}

// ---- 关 ----

void WsConn::send_close(int code, std::string_view reason) noexcept {
    // 截断时不切开一个字符
    std::size_t n = std::min(reason.size(), kMaxReason);
    while (n && n < reason.size() && (reason[n] & 0xC0) == 0x80) n--;
    char payload[2 + kMaxReason] = {static_cast<char>(code >> 8), static_cast<char>(code)};
    if (n) std::memcpy(payload + 2, reason.data(), n);
    try {
        write(ws::Opcode::Close, {payload, 2 + n});
    } catch (...) {
        // 发不出去也照样关
        translate_exception();
        PyErr_Clear();
    }
}

// 开始关：之后不能再发了。wait_peer：先等对端回 close 帧，再关 TCP
void WsConn::shut(bool wait_peer) noexcept {
    closed_ = true;
    const double t = now();
    abort_by_ = t + abort_timeout_;
    if (wait_peer) {
        close_by_ = t + close_timeout_;
        discard();
    } else {
        close_transport();
    }
    wake_at(std::min(close_by_, abort_by_), t);
    wake_receiver();
    wake_closers();
}

void WsConn::fail(int code, std::string_view reason) noexcept {
    ended_ = true;
    if (closed_) return wake_receiver();
    closed_ = true;
    close_code_ = code;
    send_close(code, reason);
    shut(true);
}

// 写缓冲里剩下的（包括 close 帧）会接着发完，发不完由 abort 兜底
void WsConn::close_transport() noexcept {
    close_by_ = kNever;
    Ref transport = transport_;
    if (transport) call_quietly(transport.get(), s_close);
}

// 等对端的 close 帧：收到的别的都丢掉
void WsConn::discard() noexcept {
    try {
        if (reading_paused_) resume_reading();
        ws::Message m;
        while (parser_.next(m)) {
            if (m.kind == ws::Opcode::Close) return close_transport();
        }
    } catch (const ws::Violation&) {
        close_transport();
    } catch (...) {
        translate_exception();
        PyErr_WriteUnraisable(self_);
        close_transport();
    }
}

void WsConn::on_timer() noexcept {
    timer_.fired();
    const double t = now(), due = t + kTimerSlack;
    if (closed_) {
        if (abort_by_ <= due) {
            abort_by_ = kNever;
            Ref transport = transport_;
            if (transport) call_quietly(transport.get(), s_abort);
            return;
        }
        if (close_by_ <= due) {
            // 写缓冲还堵着，close 帧多半还没发出去，再等等
            bool stuck = false;
            try {
                stuck = congested();
            } catch (const PyError&) {
                PyErr_Clear();
            }
            if (stuck) close_by_ = t + close_timeout_;
            else close_transport();
        }
        return wake_at(std::min(close_by_, abort_by_), t);
    }
    double next = heartbeat(t);
    if (receiver && receiver->waiting()) {
        if (receiver->deadline() <= due) receiver->time_out();
        else next = std::min(next, receiver->deadline());
    }
    wake_at(next, t);
}

// 看看该不该发 ping、等 pong 有没有超时。返回下次该看的时刻
double WsConn::heartbeat(double t) noexcept {
    if (ping_interval_ == kNever) return kNever;
    if (reading_paused_) {
        // 是我们没去读，不能怪对端没动静
        last_data_ = t;
        pong_by_ = kNever;
    }
    const double due = t + kTimerSlack;
    if (pong_by_ <= due) {
        shut(false);  // 不发 close 帧：对端多半已经不在了
        return kNever;
    }
    if (pong_by_ == kNever && last_data_ + ping_interval_ <= due) {
        try {
            write(ws::Opcode::Ping, {});
        } catch (...) {
            translate_exception();
            PyErr_Clear();
        }
        pong_by_ = t + ping_interval_ / 2;
    }
    return std::min(pong_by_, last_data_ + ping_interval_ > due ? last_data_ + ping_interval_ : kNever);
}

Ref WsConn::protocol_error() const {
    if (!error_) return Ref::borrow(Py_None);
    return Ref::checked(PyObject_CallFunction(imports().protocol_error, "is", error_->code, error_->reason));
}

int WsConn::traverse(visitproc visit, void* arg) const {
    for (const Ref* r : {&loop_, &transport_, &protocol_, &drain_, &codec_object_}) {
        if (int stop = visit_ref(*r, visit, arg)) return stop;
    }
    for (const Ref& r : holds) {
        if (int stop = visit_ref(r, visit, arg)) return stop;
    }
    if (calls_) {
        if (int stop = calls_->traverse(visit, arg)) return stop;
    }
    return timer_.traverse(visit, arg);
}

void WsConn::clear() noexcept {
    closed_ = ended_ = true;
    timer_.stop();
    Ref transport = std::move(transport_), protocol = std::move(protocol_), drain = std::move(drain_);
    const auto calls = std::move(calls_);
    std::vector<Ref> held = std::exchange(holds, {});
}

// ============ Python 类型 ============

PyObject* on_timer(PyObject* conn_ref, PyObject*) noexcept {
    PyObject* conn;
    if (PyWeakref_GetRef(conn_ref, &conn) == 1) {
        Ref hold = Ref::steal(conn);
        conn_of(conn).on_timer();
    }
    Py_RETURN_NONE;
}

double seconds(PyObject* o, double if_none) {
    if (o == Py_None) return if_none;
    const double v = PyFloat_AsDouble(o);
    if (v == -1.0 && PyErr_Occurred()) throw PyError{};
    return v;
}

PyObject* ws_new(PyTypeObject* type, PyObject*, PyObject*) noexcept {
    return guarded([&]() -> Ref {
        Ref self = Ref::checked(type->tp_alloc(type, 0));  // 清零的：造到一半失败时 dealloc 认得
        reinterpret_cast<WsObject*>(self.get())->impl = new WsConn(self.get());
        return self;
    });
}

// WsConn(transport, protocol, drain, *, max_size, ping_interval, close_timeout, abort_timeout)
int ws_init(PyObject* self, PyObject* args, PyObject* kwargs) noexcept {
    return guarded_int([&] {
        PyObject *transport, *protocol, *drain, *max_size = Py_None, *ping_interval = Py_None;
        double close_timeout = 2, abort_timeout = 10;
        static const char* keywords[] = {"transport", "protocol", "drain", "max_size", "ping_interval", "close_timeout", "abort_timeout", nullptr};
        if (!PyArg_ParseTupleAndKeywords(args, kwargs, "OOO|$OOdd:WsConn", const_cast<char**>(keywords), &transport, &protocol, &drain, &max_size, &ping_interval,
                                         &close_timeout, &abort_timeout)) {
            throw PyError{};
        }
        std::size_t limit = ws::Parser::kUnlimited;
        if (max_size != Py_None) {
            limit = PyLong_AsSize_t(max_size);
            if (limit == static_cast<std::size_t>(-1) && PyErr_Occurred()) throw PyError{};
        }
        const double ping = seconds(ping_interval, kNever);
        if (!(ping > 0)) raise(PyExc_ValueError, "ping_interval must be positive");
        conn_of(self).open({running_loop(), Ref::borrow(transport), Ref::borrow(protocol), Ref::borrow(drain), limit, ping, close_timeout, abort_timeout});
        return 0;
    });
}

int ws_traverse(PyObject* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(self));
    const WsConn* conn = reinterpret_cast<WsObject*>(self)->impl;
    return conn ? conn->traverse(visit, arg) : 0;
}

int ws_clear(PyObject* self) {
    if (WsConn* conn = reinterpret_cast<WsObject*>(self)->impl) conn->clear();
    return 0;
}

void ws_dealloc(PyObject* self) {
    PyObject_GC_UnTrack(self);
    PyObject_ClearWeakRefs(self);
    {
        SavedError saved;
        delete reinterpret_cast<WsObject*>(self)->impl;
    }
    PyTypeObject* type = Py_TYPE(self);
    type->tp_free(self);
    Py_DECREF(type);
}

// feed_data(data) -> (是不是到头了, 剩下的)。aiohttp 的约定，我们自己关连接，一直是 (False, b"")
PyObject* ws_feed_data(PyObject* self, PyObject* data) noexcept {
    return guarded([&]() -> Ref {
        static PyObject* more = Ref::checked(Py_BuildValue("(Oy)", Py_False, "")).release();
        Py_buffer view;
        check(PyObject_GetBuffer(data, &view, PyBUF_SIMPLE));
        try {
            conn_of(self).feed({static_cast<const char*>(view.buf), static_cast<std::size_t>(view.len)});
        } catch (...) {
            PyBuffer_Release(&view);
            throw;
        }
        PyBuffer_Release(&view);
        return Ref::borrow(more);
    });
}

PyObject* ws_feed_eof(PyObject* self, PyObject*) noexcept {
    conn_of(self).lost();
    Py_RETURN_NONE;
}

// recv(timeout=None)：收一条消息，原样交出：文本帧是 str，二进制帧是 bytes；超时返回 None
PyObject* ws_recv(PyObject* self, PyObject* const* args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&]() -> Ref {
        PyObject* timeout = nargs ? args[0] : Py_None;
        const Py_ssize_t named = kwnames ? PyTuple_GET_SIZE(kwnames) : 0;
        if (nargs + named > 1 || (named && !PyUnicode_EqualToUTF8(PyTuple_GET_ITEM(kwnames, 0), "timeout"))) {
            raise(PyExc_TypeError, "recv() takes at most one argument, timeout");
        }
        if (named) timeout = args[nargs];
        return make_awaitable(std::make_unique<ReceiveOp>(self, true, seconds(timeout, kNever)), q_recv);
    });
}

// start(codec, calls=None)：calls 见 RpcContext，None 是不直通
PyObject* ws_start(PyObject* self, PyObject* const* args, Py_ssize_t nargs) noexcept {
    return guarded([&]() -> Ref {
        if (nargs < 1 || nargs > 2) raise(PyExc_TypeError, "start() takes 1 or 2 arguments: codec, calls");
        conn_of(self).start(args[0], nargs > 1 ? args[1] : Py_None);
        return Ref::borrow(Py_None);
    });
}

PyObject* ws_next_message(PyObject* self, PyObject*) noexcept {
    return guarded([&] { return make_awaitable(std::make_unique<ReceiveOp>(self, false, kNever), q_next_message); });
}

PyObject* ws_send(PyObject* self, PyObject* data) noexcept {
    return guarded([&] { return make_awaitable(std::make_unique<SendOp>(self, data), q_send); });
}

PyObject* ws_drain(PyObject* self, PyObject*) noexcept {
    return guarded([&] { return make_awaitable(std::make_unique<SendOp>(self, nullptr), q_drain); });
}

PyObject* ws_try_reply(PyObject* self, PyObject* message) noexcept {
    return guarded([&] { return Ref::borrow(conn_of(self).try_reply(message) ? Py_True : Py_False); });
}

PyObject* ws_fail(PyObject* self, PyObject* const* args, Py_ssize_t nargs) noexcept {
    return guarded([&]() -> Ref {
        if (nargs != 2) raise(PyExc_TypeError, "fail() takes 2 arguments: code, reason");
        const long code = PyLong_AsLong(args[0]);
        if (code == -1 && PyErr_Occurred()) throw PyError{};
        if (!PyUnicode_Check(args[1])) raise(PyExc_TypeError, "reason must be a str");
        conn_of(self).fail(static_cast<int>(code), utf8_view(args[1]));
        return Ref::borrow(Py_None);
    });
}

PyObject* ws_stop_receiving(PyObject* self, PyObject*) noexcept {
    conn_of(self).stop_receiving();
    Py_RETURN_NONE;
}

PyObject* ws_wait_closed(PyObject* self, PyObject*) noexcept {
    return guarded([&] { return make_awaitable(std::make_unique<ClosedOp>(self), q_wait_closed); });
}

PyObject* ws_protocol_error(PyObject* self, PyObject*) noexcept {
    return guarded([&] { return conn_of(self).protocol_error(); });
}

PyObject* ws_close_code(PyObject* self, void*) noexcept {
    const std::optional<int> code = conn_of(self).close_code();
    return code ? PyLong_FromLong(*code) : Py_NewRef(Py_None);
}

PyObject* ws_closed(PyObject* self, void*) noexcept { return PyBool_FromLong(conn_of(self).closed()); }

PyObject* ws_get_unsent(PyObject* self, void*) noexcept { return PyLong_FromSsize_t(conn_of(self).unsent_replies); }

int ws_set_unsent(PyObject* self, PyObject* value, void*) noexcept {
    return guarded_int([&] {
        if (!value) raise(PyExc_AttributeError, "unsent_replies can't be deleted");
        const Py_ssize_t n = PyLong_AsSsize_t(value);
        if (n == -1 && PyErr_Occurred()) throw PyError{};
        conn_of(self).unsent_replies = n;
        return 0;
    });
}

PyCFunction as_function(auto f) { return reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(f)); }

PyMethodDef ws_methods[] = {
    {"feed_data", ws_feed_data, METH_O, nullptr},
    {"feed_eof", ws_feed_eof, METH_NOARGS, nullptr},
    {"recv", as_function(ws_recv), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"start", as_function(ws_start), METH_FASTCALL, nullptr},
    {"next_message", ws_next_message, METH_NOARGS, nullptr},
    {"send", ws_send, METH_O, nullptr},
    {"drain", ws_drain, METH_NOARGS, nullptr},
    {"try_reply", ws_try_reply, METH_O, nullptr},
    {"fail", as_function(ws_fail), METH_FASTCALL, nullptr},
    {"stop_receiving", ws_stop_receiving, METH_NOARGS, nullptr},
    {"wait_closed", ws_wait_closed, METH_NOARGS, nullptr},
    {"protocol_error", ws_protocol_error, METH_NOARGS, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyGetSetDef ws_getset[] = {
    {"close_code", ws_close_code, nullptr, nullptr, nullptr},
    {"closed", ws_closed, nullptr, nullptr, nullptr},
    {"unsent_replies", ws_get_unsent, ws_set_unsent, nullptr, nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr},
};

PyType_Slot ws_slots[] = {
    {Py_tp_new, reinterpret_cast<void*>(ws_new)},
    {Py_tp_init, reinterpret_cast<void*>(ws_init)},
    {Py_tp_traverse, reinterpret_cast<void*>(ws_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(ws_clear)},
    {Py_tp_dealloc, reinterpret_cast<void*>(ws_dealloc)},
    {Py_tp_methods, ws_methods},
    {Py_tp_getset, ws_getset},
    {0, nullptr},
};

PyType_Spec ws_spec = {
    "hetu._native.WsConn", sizeof(WsObject), 0,
    Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_BASETYPE | Py_TPFLAGS_MANAGED_WEAKREF | Py_TPFLAGS_IMMUTABLETYPE, ws_slots,
};

}  // namespace

void init_ws(PyObject* module) {
    init_rpc();
    auto intern = [](const char* text) { return Ref::checked(PyUnicode_InternFromString(text)).release(); };
    s_write = intern("write");
    s_close = intern("close");
    s_abort = intern("abort");
    s_is_closing = intern("is_closing");
    s_pause_reading = intern("pause_reading");
    s_resume_reading = intern("resume_reading");
    s_writing_paused = intern("writing_paused");
    q_recv = intern("WsConn.recv");
    q_next_message = intern("WsConn.next_message");
    q_send = intern("WsConn.send");
    q_drain = intern("WsConn.drain");
    q_wait_closed = intern("WsConn.wait_closed");
    asyncio_sleep = import_attr("asyncio", "sleep").release();
    zero = Ref::checked(PyLong_FromLong(0)).release();
    ws_type = reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromModuleAndSpec(module, &ws_spec, nullptr)).release());
    check(PyModule_AddObjectRef(module, "WsConn", reinterpret_cast<PyObject*>(ws_type)));
}

}  // namespace hetu
