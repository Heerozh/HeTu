// Redis 连接、连接池，以及一次操作怎么占用它们。接口见 net.hpp。
//
// 谁拿着谁：
// - 事件循环里注册的读写回调拿着连接，连接池拿着它的全部连接。连接到池是裸指针，关闭时清空：池没人用了就马上回收、顺手关掉
//   连接，不会被事件循环一直拖着；
// - 操作在途时连接拿着它的可等待对象，排队时是连接池拿着。asyncio 只弱引用 Task，没有这一条，没人留着引用的 Task 等到
//   一半会被 GC 收走；
// - 操作拿着连接池，在途、排队时池不会消失。
//
// 解码、叫醒 Task、增减监听、定时、关套接字都可能执行 Python 代码（包括 GC 触发的析构），它又可能转回来取消操作、开始新操作、
// 关掉连接池。所以调这类函数之前先把状态改好，调完再重新看一眼状态，才能往下走。
#if defined(_WIN32)
#define NOMINMAX
#include <winsock2.h>
#else
#include <cerrno>
#include <sys/socket.h>
#endif

#include "commands.hpp"
#include "net.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <vector>

namespace hetu {

namespace {

// ============ 套接字在各平台上的差别 ============

#if defined(_WIN32)
using Socket = SOCKET;
using IoSize = int;
constexpr int kSendFlags = 0;
int last_error() { return WSAGetLastError(); }
bool would_block(int e) { return e == WSAEWOULDBLOCK; }
bool interrupted(int e) { return e == WSAEINTR; }
void set_os_error(int e) { PyErr_SetExcFromWindowsErr(PyExc_OSError, e); }
#else
using Socket = int;
using IoSize = std::size_t;
#if defined(MSG_NOSIGNAL)
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;  // macOS 没有这个标志。Python 启动时已经忽略了 SIGPIPE
#endif
int last_error() { return errno; }
bool would_block(int e) { return e == EAGAIN || e == EWOULDBLOCK; }
bool interrupted(int e) { return e == EINTR; }
void set_os_error(int e) {
    errno = e;
    PyErr_SetFromErrno(PyExc_OSError);
}
#endif

// 一次最多交给内核、从内核取这么多。Windows 的 send 不管多大都一口收下，等于把整条命令再拷进内核一份
IoSize io_size(std::size_t n) { return static_cast<IoSize>(std::min<std::size_t>(n, 256 * 1024)); }

// ============ 时间 ============

constexpr double kNever = std::numeric_limits<double>::infinity();
// uvloop 的定时器按毫秒取整，会早到一点。差这么多就算到点了，免得空转
constexpr double kTimerSlack = 0.001;
// 超时最多每隔这么久扫一遍：排队的很多、期限一个挨一个时，不能每到一个就把全部扫一遍
constexpr double kMinSweepInterval = 0.02;

double now() { return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

// ============ Python 对象与异常 ============

PyObject *s_add_reader, *s_remove_reader, *s_add_writer, *s_remove_writer, *s_call_later, *s_create_task;
PyObject *s_add_done_callback, *s_result, *s_cancel, *s_close, *s_args;

// redis-py 的异常。第一次用到时取，之后一直留着
struct RedisErrors {
    PyObject *connection, *timeout, *invalid_response, *parse_error;
};

const RedisErrors& redis_errors() {
    static RedisErrors e{};
    if (!e.parse_error) {
        e.connection = import_attr("redis.exceptions", "ConnectionError").release();
        e.timeout = import_attr("redis.exceptions", "TimeoutError").release();
        e.invalid_response = import_attr("redis.exceptions", "InvalidResponse").release();
        e.parse_error = Ref::checked(PyObject_GetAttrString(import_attr("redis._parsers", "BaseParser").get(), "parse_error")).release();
    }
    return e;
}

// 在 catch (...) 里用：正在处理的异常，变成 Python 的异常对象
Ref caught_error() {
    translate_exception();
    return take_error();
}

template <class... Args>
Ref make_error(PyObject* RedisErrors::*type, AsciiFormat format, Args... args) noexcept {
    try {
        PyErr_Format(redis_errors().*type, format.text, args...);
        return take_error();
    } catch (...) {
        return caught_error();
    }
}

// 析构、收尾时要调 Python 代码，先把正在传的异常放一边
class SavedError {
public:
    SavedError() : error_(PyErr_GetRaisedException()) {}
    ~SavedError() { PyErr_SetRaisedException(error_); }
    SavedError(const SavedError&) = delete;
    SavedError& operator=(const SavedError&) = delete;

private:
    PyObject* error_;
};

// 收尾用的调用，出错也不管：事件循环可能已经关了
void call_quietly(PyObject* o, PyObject* method, PyObject* arg = nullptr) noexcept {
    if (Ref r = Ref::steal(PyObject_CallMethodObjArgs(o, method, arg, nullptr)); !r) PyErr_Clear();
}

// ============ 接收缓冲 ============

// [begin, end) 是收到了还没处理的
class Buffer {
public:
    const char* begin() const { return data_.get() + begin_; }
    const char* end() const { return data_.get() + end_; }
    bool empty() const { return begin_ == end_; }

    // 接着往哪收、能收多少
    char* tail() { return data_.get() + end_; }
    std::size_t room() const { return cap_ - end_; }
    void add(std::size_t n) { end_ += n; }

    void consume(std::size_t n) {
        begin_ += n;
        if (begin_ == end_) begin_ = end_ = 0;
    }

    // 腾出接着收的地方。处理完的比剩下的多才往前挪，不然容量翻倍，摊下来每个字节只搬常数次
    void make_room() {
        if (room() >= kMinRoom) return;
        const std::size_t left = end_ - begin_;
        if (begin_ >= left && cap_ - left >= kMinRoom) {
            std::memcpy(data_.get(), begin(), left);
        } else {
            const std::size_t cap = std::max(cap_ * 2, kInitial);
            std::unique_ptr<char[]> bigger(new char[cap]);
            if (left) std::memcpy(bigger.get(), begin(), left);
            data_ = std::move(bigger);
            cap_ = cap;
        }
        begin_ = 0;
        end_ = left;
    }

    // 收过大回复之后把内存还回去。只在空的时候调
    void trim() {
        if (cap_ <= kKeep) return;
        data_.reset();
        cap_ = 0;
    }

private:
    static constexpr std::size_t kInitial = 16 * 1024, kMinRoom = 4 * 1024, kKeep = 64 * 1024;

    std::unique_ptr<char[]> data_;
    std::size_t cap_ = 0, begin_ = 0, end_ = 0;
};

// 发送缓冲、解析器同样：空闲连接上最多留这么大
constexpr std::size_t kKeepOut = 64 * 1024;
// 一次可读事件最多读几轮，大回复不能把别的连接都饿着
constexpr int kMaxReads = 16;
// 一次操作最多换几条连接重来
constexpr int kMaxRestarts = 3;

// ============ 包着 C++ 对象的 Python 对象 ============

struct ConnObject {
    PyObject_HEAD
    Conn* impl;
};
struct PoolObject {
    PyObject_HEAD
    Pool* impl;
};
PyTypeObject *conn_type, *pool_type;

Conn& conn_of(PyObject* o) { return *reinterpret_cast<ConnObject*>(o)->impl; }
Pool& pool_of(PyObject* o) { return *reinterpret_cast<PoolObject*>(o)->impl; }

// 事件循环的回调。self 是 ConnObject / PoolObject，on_timer 的是 PoolObject 的弱引用
PyObject* on_readable(PyObject* self, PyObject*) noexcept;
PyObject* on_writable(PyObject* self, PyObject*) noexcept;
PyObject* on_connected(PyObject* self, PyObject* task) noexcept;
PyObject* on_timer(PyObject* pool_ref, PyObject*) noexcept;
PyMethodDef on_readable_def = {"on_readable", on_readable, METH_NOARGS, nullptr};
PyMethodDef on_writable_def = {"on_writable", on_writable, METH_NOARGS, nullptr};
PyMethodDef on_connected_def = {"on_connected", on_connected, METH_O, nullptr};
PyMethodDef on_timer_def = {"on_timer", on_timer, METH_NOARGS, nullptr};

}  // namespace

// ============ 一条连接 ============

class Conn {
public:
    // sock 是 Python 侧建好、握完手的非阻塞 socket。返回 ConnObject
    static Ref make(Pool& pool, PyObject* sock);

    bool closed() const { return state_ == State::Closed; }
    bool draining() const { return state_ == State::Draining; }
    bool in_flight() const { return state_ == State::Busy || draining(); }
    // 空闲着，对端却断开了、或者发来了东西，事件循环还没来得及通知
    bool stale() const noexcept;
    double since() const { return since_; }
    PyObject* object() const { return self_; }

    // 开始一次操作。抛异常就是没开始，连接没动过
    void begin(NetOp& op, Ref owner);
    // 操作不要结果了
    void abandon() noexcept;
    // 等太久了
    void time_out() noexcept;
    // 关掉，从池里摘除。返回还占着它的操作，由调用方处理
    std::pair<NetOp*, Ref> close() noexcept;
    // 要闲下来了，把多占的内存还回去
    void trim();

    void on_readable() noexcept;
    void on_writable() noexcept;
    int traverse(visitproc visit, void* arg) const;

private:
    enum class State : std::uint8_t {
        Idle,
        Busy,      // 有操作在用
        Draining,  // 操作不要结果了：把没到的回复收完、丢掉，不能串给下一个操作
        Closed,
    };

    Conn(Pool& pool, PyObject* sock, Socket fd) : pool_(&pool), sock_(Ref::borrow(sock)), fd_(fd) {}

    bool unsent() const { return sent_ < out_.size(); }
    std::pair<NetOp*, Ref> take_op() noexcept;
    void flush() noexcept;
    bool read_some();
    void take_replies();
    void deliver(const Reply& reply);
    void finish();
    // 连接坏了。retry：命令没发完的话，换一条连接重来
    void lost(Ref error, bool retry) noexcept;
    void watch(PyObject* method, PyMethodDef* callback);
    void unwatch(PyObject* loop, PyObject* method) noexcept;
    Ref os_error(const char* doing, int code) const noexcept;

    PyObject* self_ = nullptr;  // 包着它的 ConnObject
    Pool* pool_;                // 关掉之后是空的
    Ref sock_;
    Socket fd_;
    State state_ = State::Idle;
    bool used_ = false;     // 在它上面收到过回复
    bool writing_ = false;  // 在等可写事件
    int pending_ = 0;       // 还要收几条回复
    NetOp* op_ = nullptr;
    Ref owner_;  // op_ 的可等待对象
    std::string out_;
    std::size_t sent_ = 0;  // out_ 里已经交给内核的
    Buffer in_;
    ReplyParser parser_;
    double since_ = 0;  // 从什么时候等起：开始发命令，或者上一次有进展
};

// ============ 连接池 ============

class Pool {
public:
    struct Options {
        Ref loop;
        Ref connect;  // async def connect() -> 握完手的非阻塞 socket
        Ref address;  // str，报错里用
        Ref on_wait;  // on_wait(秒数, 是否超时)：因为池满排的队，排完了调一次
        std::size_t max_connections;
        double pool_timeout, socket_timeout;  // 秒，kNever 是不限
    };

    Pool(PyObject* self, Options options) : self_(self), opt_(std::move(options)) {}

    PyObject* object() const { return self_; }
    PyObject* loop() const { return opt_.loop.get(); }
    PyObject* address() const { return opt_.address.get(); }
    bool closed() const { return closed_; }

    // ---- NetOp 用 ----
    // 给它一条连接，没有就排队。抛异常就是没开始
    void submit(NetOp& op);
    void withdraw(NetOp& op) noexcept;

    // ---- Conn 用 ----
    // 连接用完了，还回来
    void release(Conn& conn) noexcept;
    // 连接关掉了
    void forget(Conn& conn) noexcept;
    // 命令没发完连接就断了，排到最前面重来
    void requeue(NetOp& op, Ref owner) noexcept;
    // 有人排队，或者有连接空出来、少了一条：把空闲的分给排队的，不够又没到上限就去建
    void dispatch() noexcept;
    // 有操作从 t 开始等了
    void watch_timeout(double t) noexcept { wake_at(t + opt_.socket_timeout, t); }

    // ---- 事件循环的回调 ----
    void on_connected(PyObject* task) noexcept;
    void on_timer() noexcept;

    // 关掉全部连接。notify：叫醒还在等的操作，让它们报错。池自己被回收时不用，那时没有人在等
    void close(bool notify) noexcept;

    Ref counts() const;
    int traverse(visitproc visit, void* arg) const;
    void clear() noexcept;

private:
    // 正在建的一条连接
    struct Connecting {
        Ref task;
        double since;
    };

    Waiter pop_waiter(std::list<Waiter>::iterator at) noexcept;
    bool has_idle() noexcept;
    void hand_out() noexcept;
    void spawn_connect();
    void connect_failed(Ref error, double since) noexcept;
    void wake_at(double when, double t) noexcept;
    void report_wait(double seconds, bool timeout) noexcept;

    PyObject* self_;  // 包着它的 PoolObject
    Options opt_;
    std::vector<Ref> conns_;       // 全部连接（ConnObject）
    std::vector<Conn*> idle_;      // 其中空闲的，后进先出
    std::vector<Connecting> connecting_;
    // 排队的，先来先得。前 connecting_.size() 个各有一条正在建的连接等着给，不算在等名额，不受 pool_timeout 限制
    std::list<Waiter> waiters_;
    Ref timer_;  // 整个池只有一个，定在最早到期的那个时刻
    double timer_at_ = kNever;
    bool closed_ = false;
    bool dispatching_ = false;
};

// ============ Conn 的实现 ============

Ref Conn::make(Pool& pool, PyObject* sock) {
    Ref fileno = Ref::checked(PyObject_CallMethod(sock, "fileno", nullptr));
    const long long fd = PyLong_AsLongLong(fileno.get());
    if (fd == -1) {
        if (PyErr_Occurred()) throw PyError{};
        raise(PyExc_ValueError, "connect() returned a closed socket");
    }
    std::unique_ptr<Conn> conn(new Conn(pool, sock, static_cast<Socket>(fd)));
    ConnObject* o = PyObject_GC_New(ConnObject, conn_type);
    if (!o) throw PyError{};
    o->impl = conn.release();
    PyObject_GC_Track(o);
    Ref self = Ref::steal(reinterpret_cast<PyObject*>(o));
    o->impl->self_ = self.get();
    o->impl->watch(s_add_reader, &on_readable_def);
    return self;
}

void Conn::watch(PyObject* method, PyMethodDef* callback) {
    Ref fd = Ref::checked(PyLong_FromLongLong(static_cast<long long>(fd_)));
    Ref call = Ref::checked(PyCFunction_New(callback, self_));
    Ref::checked(PyObject_CallMethodObjArgs(pool_->loop(), method, fd.get(), call.get(), nullptr));
}

void Conn::unwatch(PyObject* loop, PyObject* method) noexcept {
    if (Ref fd = Ref::steal(PyLong_FromLongLong(static_cast<long long>(fd_)))) call_quietly(loop, method, fd.get());
}

Ref Conn::os_error(const char* doing, int code) const noexcept {
    set_os_error(code);
    Ref cause = take_error();
    Ref args = Ref::steal(PyObject_GetAttr(cause.get(), s_args));
    if (!args) return take_error();
    Ref error = make_error(&RedisErrors::connection, "Error while %s %U : %R", doing, pool_->address(), args.get());
    PyException_SetCause(error.get(), cause.release());
    return error;
}

std::pair<NetOp*, Ref> Conn::take_op() noexcept {
    if (op_) op_->conn_ = nullptr;
    return {std::exchange(op_, nullptr), std::move(owner_)};
}

bool Conn::stale() const noexcept {
    char byte;
    for (;;) {
        if (::recv(fd_, &byte, 1, MSG_PEEK) >= 0) return true;
        if (const int e = last_error(); !interrupted(e)) return !would_block(e);
    }
}

void Conn::begin(NetOp& op, Ref owner) {
    since_ = now();
    pool_->watch_timeout(since_);
    int replies;
    try {
        CommandWriter writer(out_);
        replies = op.send(writer);
        if (replies < 1) raise(PyExc_SystemError, "NetOp::send() must expect at least one reply");
        if (closed()) raise_object(make_error(&RedisErrors::connection, "Connection pool is closed."));
    } catch (...) {
        out_.clear();
        throw;
    }
    state_ = State::Busy;
    pending_ = replies;
    op_ = &op;
    owner_ = std::move(owner);
    op.conn_ = this;
    flush();
}

// 把 out_ 交给内核，发不动就等可写事件
void Conn::flush() noexcept {
    while (unsent()) {
        const auto n = ::send(fd_, out_.data() + sent_, io_size(out_.size() - sent_), kSendFlags);
        if (n >= 0) {
            sent_ += static_cast<std::size_t>(n);
            continue;
        }
        const int e = last_error();
        if (interrupted(e)) continue;
        if (!would_block(e)) return lost(os_error("writing to", e), true);
        if (writing_) return;
        writing_ = true;
        PyObject* const loop = pool_->loop();
        try {
            watch(s_add_writer, &on_writable_def);
        } catch (...) {
            return lost(caught_error(), true);
        }
        // 注册期间被关掉了，close() 那时还没有监听可以去掉
        if (closed()) unwatch(loop, s_remove_writer);
        return;
    }
    out_.clear();
    sent_ = 0;
    if (writing_) {
        writing_ = false;
        unwatch(pool_->loop(), s_remove_writer);
    }
}

void Conn::on_writable() noexcept {
    if (closed()) return;
    Ref hold = Ref::borrow(self_), hold_pool = Ref::borrow(pool_->object());
    flush();
    if (!closed() && !unsent()) since_ = now();  // 发完了，从现在开始等回复
}

void Conn::on_readable() noexcept {
    if (closed()) return;
    Ref hold = Ref::borrow(self_), hold_pool = Ref::borrow(pool_->object());
    try {
        for (int i = 0; i < kMaxReads && read_some(); i++) {
        }
    } catch (...) {
        lost(caught_error(), false);
    }
}

// 读一次、处理读到的。返回还要不要接着读
bool Conn::read_some() {
    in_.make_room();
    const IoSize want = io_size(in_.room());
    const auto n = ::recv(fd_, in_.tail(), want, 0);
    if (n < 0) {
        const int e = last_error();
        if (interrupted(e)) return true;
        if (!would_block(e)) lost(os_error("reading from", e), true);
        return false;
    }
    if (n == 0) {
        lost(make_error(&RedisErrors::connection, "Connection closed by server."), true);
        return false;
    }
    in_.add(static_cast<std::size_t>(n));
    take_replies();
    return !closed() && static_cast<IoSize>(n) == want;  // 没读满就是读空了
}

void Conn::take_replies() {
    while (!in_.empty()) {
        // 没在等回复却来了东西，或者解析不了：之后的回复都对不上号了
        const ReplyParser::Status status = pending_ ? parser_.parse(in_.begin(), in_.end()) : ReplyParser::Status::Bad;
        if (status == ReplyParser::Status::Bad) {
            return lost(make_error(&RedisErrors::invalid_response, "Protocol Error: unexpected data from %U", pool_->address()), false);
        }
        if (status == ReplyParser::Status::NeedMore) break;
        used_ = true;
        pending_--;
        if (op_) deliver(parser_.reply());
        if (closed()) return;
        in_.consume(parser_.length());
        parser_.reset();
        if (pending_ == 0) return finish();
    }
    since_ = now();
}

void Conn::deliver(const Reply& reply) {
    NetOp* const op = op_;
    const Ref hold = owner_;  // 期间执行的 Python 代码可能让它再也没人要了
    const std::size_t written = out_.size();
    try {
        CommandWriter writer(out_);
        const int more = reply[0].type == Elem::Error ? op->on_error(reply[0], writer) : op->on_reply(reply, writer);
        if (op_ == op) {
            pending_ += more;
            if (out_.size() > written) flush();
            return;
        }
    } catch (...) {
        Ref error = caught_error();
        if (op_ == op) {
            // 只是这次操作失败，连接没坏：剩下的回复收完就能还
            auto [failed, owner] = take_op();
            state_ = State::Draining;
            failed->fail(std::move(error));
        }
    }
    // 操作失败了，或者回调期间被取消了：它刚写的命令不发
    if (!closed()) out_.resize(written);
}

// 回复收齐了：叫醒 Task，还连接
void Conn::finish() {
    {
        auto [op, owner] = take_op();
        state_ = State::Idle;
        if (op) op->wake();
    }
    if (closed()) return;
    // 命令还没发完回复就齐了的（比如服务端嫌它太大）也不能再用：下一条命令会接在半条旧命令后面
    if (in_.empty() && !unsent()) return pool_->release(*this);
    lost(make_error(&RedisErrors::invalid_response, "Protocol Error: unexpected data from %U", pool_->address()), false);
}

void Conn::abandon() noexcept {
    if (closed()) {  // close() 正走到一半
        take_op();
        return;
    }
    if (unsent()) {
        // 命令只发了一半，这条连接没法接着用。半条命令 Redis 不会执行
        Ref hold_pool = Ref::borrow(pool_->object());
        close();
        pool_of(hold_pool.get()).dispatch();
        return;
    }
    state_ = State::Draining;
    take_op();
}

void Conn::time_out() noexcept {
    Ref error = unsent() ? make_error(&RedisErrors::timeout, "Timeout writing to socket")
                         : make_error(&RedisErrors::timeout, "Timeout reading from %U", pool_->address());
    lost(std::move(error), false);
}

void Conn::lost(Ref error, bool retry) noexcept {
    if (closed()) return;
    Ref hold = Ref::borrow(self_), hold_pool = Ref::borrow(pool_->object());
    Pool& pool = *pool_;
    // 没发完的命令肯定没执行，可以换条连接重来。只在用过的连接上这么做：它可能早就断了，只是还没发现。新建的连接也发不出去
    // 的话再试多半还是一样。用过的也只试几次：对端可能就是不收这条命令，不能没完没了
    retry = retry && unsent() && used_;
    auto [op, owner] = close();
    if (op && retry && !pool.closed() && op->restarts_++ < kMaxRestarts) pool.requeue(*op, std::move(owner));
    else if (op) op->fail(std::move(error));
    pool.dispatch();
}

std::pair<NetOp*, Ref> Conn::close() noexcept {
    if (closed()) return {nullptr, Ref()};
    SavedError saved;
    Ref hold = Ref::borrow(self_);
    state_ = State::Closed;
    pool_->forget(*this);
    unwatch(pool_->loop(), s_remove_reader);
    if (writing_) unwatch(pool_->loop(), s_remove_writer);
    call_quietly(sock_.get(), s_close);
    pool_ = nullptr;
    return take_op();
}

void Conn::trim() {
    in_.trim();
    parser_.trim();
    if (out_.capacity() > kKeepOut) std::string().swap(out_);
}

int Conn::traverse(visitproc visit, void* arg) const {
    if (int r = visit_ref(sock_, visit, arg)) return r;
    return visit_ref(owner_, visit, arg);
}

// ============ Pool 的实现 ============

void Pool::submit(NetOp& op) {
    const bool idle = has_idle();
    if (closed_) raise_object(make_error(&RedisErrors::connection, "Connection pool is closed."));
    Ref owner = Ref::borrow(op.awaitable());
    if (idle) {
        Conn& conn = *idle_.back();
        Ref hold = Ref::borrow(conn.object());
        idle_.pop_back();
        try {
            conn.begin(op, std::move(owner));
        } catch (...) {
            Ref error = caught_error();
            if (!conn.closed()) idle_.push_back(&conn);
            dispatch();  // 写命令时执行的 Python 代码可能开始了别的操作，在排队
            raise_object(std::move(error));
        }
        return;
    }
    const bool full = conns_.size() + connecting_.size() >= opt_.max_connections;
    const double t = now();
    op.place_ = waiters_.insert(waiters_.end(), Waiter{&op, std::move(owner), t, full});
    op.queued_ = true;
    if (full) wake_at(t + opt_.pool_timeout, t);
    else dispatch();
}

void Pool::withdraw(NetOp& op) noexcept {
    if (op.queued_) pop_waiter(op.place_);
    else if (op.conn_) op.conn_->abandon();
}

Waiter Pool::pop_waiter(std::list<Waiter>::iterator at) noexcept {
    Waiter w = std::move(*at);
    waiters_.erase(at);
    w.op->queued_ = false;
    return w;
}

void Pool::requeue(NetOp& op, Ref owner) noexcept {
    op.place_ = waiters_.insert(waiters_.begin(), Waiter{&op, std::move(owner), now(), false});
    op.queued_ = true;
}

void Pool::release(Conn& conn) noexcept {
    conn.trim();
    idle_.push_back(&conn);
    if (!waiters_.empty()) dispatch();
}

void Pool::forget(Conn& conn) noexcept {
    std::erase(idle_, &conn);
    std::erase_if(conns_, [&](const Ref& r) { return r.get() == conn.object(); });
}

// 有没有空闲的连接，要用的是 idle_ 最后那条。会执行 Python 代码
bool Pool::has_idle() noexcept {
    while (!idle_.empty() && idle_.back()->stale()) {
        Ref hold = Ref::borrow(idle_.back()->object());
        conn_of(hold.get()).close();
    }
    return !idle_.empty();
}

void Pool::dispatch() noexcept {
    if (dispatching_) return;  // 正在分的那一层会接着分
    dispatching_ = true;
    while (!closed_ && !waiters_.empty()) {
        const bool idle = has_idle();
        if (closed_ || waiters_.empty()) break;
        if (idle) {
            hand_out();
        } else if (connecting_.size() < waiters_.size() && conns_.size() + connecting_.size() < opt_.max_connections) {
            const double t = now();
            try {
                spawn_connect();
            } catch (...) {
                connect_failed(caught_error(), t);
            }
        } else {
            break;
        }
    }
    dispatching_ = false;
}

// 一条空闲连接给排在最前面的
void Pool::hand_out() noexcept {
    Conn& conn = *idle_.back();
    Ref hold = Ref::borrow(conn.object());
    idle_.pop_back();
    Waiter w = pop_waiter(waiters_.begin());
    try {
        conn.begin(*w.op, w.owner);
    } catch (...) {
        Ref error = caught_error();
        if (!conn.closed()) idle_.push_back(&conn);
        w.op->fail(std::move(error));
    }
    if (w.full) report_wait(now() - w.since, false);
}

void Pool::spawn_connect() {
    const double t = now();
    Ref coro = Ref::checked(PyObject_CallNoArgs(opt_.connect.get()));
    Ref task = Ref::checked(PyObject_CallMethodOneArg(loop(), s_create_task, coro.get()));
    Ref callback = Ref::checked(PyCFunction_New(&on_connected_def, self_));
    Ref::checked(PyObject_CallMethodOneArg(task.get(), s_add_done_callback, callback.get()));
    connecting_.push_back({std::move(task), t});
}

void Pool::on_connected(PyObject* task) noexcept {
    Ref sock, conn, error;
    try {
        sock = Ref::checked(PyObject_CallMethodNoArgs(task, s_result));
        conn = Conn::make(*this, sock.get());
    } catch (...) {
        error = caught_error();
        if (sock) call_quietly(sock.get(), s_close);
        // 建连接的 Task 被取消（事件循环在收尾）不等于等连接的人被取消
        if (!PyErr_GivenExceptionMatches(error.get(), PyExc_Exception)) error = make_error(&RedisErrors::connection, "Connecting to %U was cancelled.", address());
    }
    // 名额到这时才让出来
    double since = kNever;
    std::erase_if(connecting_, [&](const Connecting& c) {
        if (c.task.get() != task) return false;
        since = c.since;
        return true;
    });
    if (closed_) {
        if (conn) conn_of(conn.get()).close();
        return;
    }
    if (conn) {
        conns_.push_back(conn);
        idle_.push_back(&conn_of(conn.get()));
    } else {
        connect_failed(std::move(error), since);
    }
    dispatch();
}

// 从 since 开始建的一条连接没建成。不管是为谁建的，由那之前就在排队的里面最靠前的承担：正在建的和排队的一起少一个，后面
// 的各自还有一条在建。都是那之后才来的（原来等它的人走了，或者先拿到了别的），谁也不承担，dispatch 会另建
void Pool::connect_failed(Ref error, double since) noexcept {
    const auto w = std::ranges::find_if(waiters_, [&](const Waiter& waiter) { return waiter.since <= since; });
    if (w != waiters_.end()) pop_waiter(w).op->fail(std::move(error));
}

// 让 on_timer 最晚在 when 时跑一次。t 是现在
void Pool::wake_at(double when, double t) noexcept {
    if (closed_ || when >= timer_at_) return;
    timer_at_ = when;
    if (Ref old = std::move(timer_)) call_quietly(old.get(), s_cancel);
    try {
        Ref delay = Ref::checked(PyFloat_FromDouble(std::max(when - t, 0.0)));
        // 定时器不拿着池，免得没人用的池要等它到点才能回收
        Ref self = Ref::checked(PyWeakref_NewRef(self_, nullptr));
        Ref callback = Ref::checked(PyCFunction_New(&on_timer_def, self.get()));
        Ref timer = Ref::checked(PyObject_CallMethodObjArgs(loop(), s_call_later, delay.get(), callback.get(), nullptr));
        // 期间关掉了池，或者定了更早的：这个就不要了
        if (closed_ || timer_at_ != when) call_quietly(timer.get(), s_cancel);
        else timer_ = std::move(timer);
    } catch (...) {
        translate_exception();
        PyErr_WriteUnraisable(self_);
        if (timer_at_ == when) timer_at_ = kNever;
    }
}

void Pool::on_timer() noexcept {
    timer_.reset();
    timer_at_ = kNever;
    const double t = now();
    const double overdue = t + kTimerSlack;

    // 先挑出来再处理：处理时会改这两张表
    std::vector<Ref> stuck;
    for (const Ref& r : conns_) {
        if (const Conn& c = conn_of(r.get()); c.in_flight() && c.since() + opt_.socket_timeout <= overdue) stuck.push_back(r);
    }
    std::vector<Waiter> expired;
    std::size_t covered = connecting_.size();
    for (auto it = waiters_.begin(); it != waiters_.end();) {
        const auto at = it++;
        if (covered) covered--;
        else if (at->since + opt_.pool_timeout <= overdue) expired.push_back(pop_waiter(at));
    }
    for (const Waiter& w : expired) {
        w.op->fail(make_error(&RedisErrors::connection, "No connection available."));
        report_wait(opt_.pool_timeout, true);
    }
    for (const Ref& r : stuck) {
        if (Conn& c = conn_of(r.get()); c.in_flight()) c.time_out();
    }

    double next = kNever;
    for (const Ref& r : conns_) {
        if (const Conn& c = conn_of(r.get()); c.in_flight()) next = std::min(next, c.since() + opt_.socket_timeout);
    }
    covered = connecting_.size();
    for (const Waiter& w : waiters_) {
        if (covered) covered--;
        else next = std::min(next, w.since + opt_.pool_timeout);
    }
    wake_at(std::max(next, t + kMinSweepInterval), t);
}

void Pool::report_wait(double seconds, bool timeout) noexcept {
    if (Ref r = Ref::steal(PyObject_CallFunction(opt_.on_wait.get(), "dO", seconds, timeout ? Py_True : Py_False)); !r) {
        PyErr_WriteUnraisable(opt_.on_wait.get());
    }
}

void Pool::close(bool notify) noexcept {
    if (closed_) return;
    SavedError saved;
    closed_ = true;
    if (timer_) call_quietly(timer_.get(), s_cancel);
    timer_.reset();
    for (const Connecting& c : std::exchange(connecting_, {})) call_quietly(c.task.get(), s_cancel);
    // 拷一份：关连接会改 conns_
    for (const Ref& r : std::vector<Ref>(conns_)) {
        auto [op, owner] = conn_of(r.get()).close();
        if (op && notify) op->fail(make_error(&RedisErrors::connection, "Connection pool is closed."));
    }
    while (!waiters_.empty()) {
        Waiter w = pop_waiter(waiters_.begin());
        if (notify) w.op->fail(make_error(&RedisErrors::connection, "Connection pool is closed."));
    }
}

Ref Pool::counts() const {
    int busy = 0, draining = 0;
    for (const Ref& r : conns_) {
        const Conn& c = conn_of(r.get());
        if (c.draining()) draining++;
        else if (c.in_flight()) busy++;
    }
    return Ref::checked(Py_BuildValue("{s:n,s:i,s:i,s:n,s:n}", "idle", static_cast<Py_ssize_t>(idle_.size()), "busy", busy, "draining", draining, "connecting",
                                      static_cast<Py_ssize_t>(connecting_.size()), "waiting", static_cast<Py_ssize_t>(waiters_.size())));
}

int Pool::traverse(visitproc visit, void* arg) const {
    for (const Ref* r : {&opt_.loop, &opt_.connect, &opt_.address, &opt_.on_wait, &timer_}) {
        if (int v = visit_ref(*r, visit, arg)) return v;
    }
    for (const Ref& r : conns_) {
        if (int v = visit_ref(r, visit, arg)) return v;
    }
    for (const Connecting& c : connecting_) {
        if (int v = visit_ref(c.task, visit, arg)) return v;
    }
    for (const Waiter& w : waiters_) {
        if (int v = visit_ref(w.owner, visit, arg)) return v;
    }
    return 0;
}

void Pool::clear() noexcept {
    // 这时 close() 已经跑过，只剩这几个
    for (Ref* r : {&opt_.loop, &opt_.connect, &opt_.on_wait}) r->reset();
}

// ============ NetOp ============

NetOp::NetOp(Pool& pool) : pool_(Ref::borrow(pool.object())) {}

Pool& NetOp::pool() const { return pool_of(pool_.get()); }

void NetOp::use(Pool& pool) { pool_ = Ref::borrow(pool.object()); }

bool NetOp::start() {
    if (!prepare()) return true;
    if (!pool_) return ask_on();
    pool().submit(*this);
    return false;
}

// 由 Python 代读：问完一个再问一个。返回 true：做完了
bool NetOp::ask_on() {
    do {
        if (Ref next = ask()) {
            await_on(std::move(next));
            return false;
        }
    } while (more());
    return true;
}

Ref NetOp::ask() { raise(PyExc_SystemError, "no connection pool for this operation"); }

bool NetOp::resume() {
    if (error_) return true;
    if (!pool_) return ask_on();
    if (!more()) return true;
    pool().submit(*this);
    return false;
}

Ref NetOp::result() {
    if (error_) raise_object(std::move(error_));
    return value();
}

void NetOp::cancel() noexcept {
    if (pool_) pool().withdraw(*this);
}

int NetOp::traverse(visitproc visit, void* arg) {
    if (int r = visit_ref(pool_, visit, arg)) return r;
    return visit_ref(error_, visit, arg);
}

int NetOp::on_error(const Elem& error, CommandWriter&) { raise_reply_error(error); }

void NetOp::fail(Ref error) noexcept {
    error_ = std::move(error);
    wake();
}

// ============ 回复 → Python ============

void raise_reply_error(const Elem& error) {
    Ref text = Ref::checked(PyUnicode_DecodeUTF8(error.p, static_cast<Py_ssize_t>(error.n), "replace"));
    raise_object(Ref::checked(PyObject_CallOneArg(redis_errors().parse_error, text.get())));
}

namespace {

// 从 at 开始的一个元素，at 移到它后面
Ref element(const Reply& reply, std::size_t& at) {
    const Elem& e = reply[at++];
    switch (e.type) {
        case Elem::Status:
        case Elem::Bulk:
            return to_bytes(e.view());
        case Elem::Int:
            return Ref::checked(PyLong_FromLongLong(e.n));
        case Elem::Nil:
            return Ref::borrow(Py_None);
        case Elem::Error:
            // 数组里的错误同 hiredis：放一个异常对象，不抛
            try {
                raise_reply_error(e);
            } catch (const PyError&) {
                return take_error();
            }
        case Elem::Array:
            break;
    }
    Ref list = Ref::checked(PyList_New(static_cast<Py_ssize_t>(e.n)));
    for (std::int64_t i = 0; i < e.n; i++) PyList_SET_ITEM(list.get(), static_cast<Py_ssize_t>(i), element(reply, at).release());
    return list;
}

}  // namespace

Ref to_python(const Reply& reply) {
    std::size_t at = 0;
    return element(reply, at);
}

std::span<const Elem> bulk_array(const Reply& reply) {
    const std::span<const Elem> items(reply.elems + 1, reply.size - 1);
    if (reply[0].type != Elem::Array || !std::ranges::all_of(items, [](const Elem& e) { return e.type == Elem::Bulk; })) {
        raise_object(make_error(&RedisErrors::invalid_response, "Protocol Error: expected an array of bulk strings"));
    }
    return items;
}

// ============ Python 类型 ============

Pool& pool_from(PyObject* o) {
    if (!Py_IS_TYPE(o, pool_type)) raise(PyExc_TypeError, "expected core.Pool, not %s", Py_TYPE(o)->tp_name);
    return pool_of(o);
}

namespace {

PyObject* on_readable(PyObject* self, PyObject*) noexcept {
    conn_of(self).on_readable();
    Py_RETURN_NONE;
}
PyObject* on_writable(PyObject* self, PyObject*) noexcept {
    conn_of(self).on_writable();
    Py_RETURN_NONE;
}
PyObject* on_connected(PyObject* self, PyObject* task) noexcept {
    pool_of(self).on_connected(task);
    Py_RETURN_NONE;
}
PyObject* on_timer(PyObject* pool_ref, PyObject*) noexcept {
    PyObject* pool;
    if (PyWeakref_GetRef(pool_ref, &pool) == 1) {
        Ref hold = Ref::steal(pool);
        pool_of(pool).on_timer();
    }
    Py_RETURN_NONE;
}

int conn_traverse(PyObject* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(self));
    return conn_of(self).traverse(visit, arg);
}

void conn_dealloc(PyObject* self) {
    PyObject_GC_UnTrack(self);
    delete reinterpret_cast<ConnObject*>(self)->impl;
    PyTypeObject* type = Py_TYPE(self);
    type->tp_free(self);
    Py_DECREF(type);
}

PyType_Slot conn_slots[] = {
    // 不用 tp_clear：经过它的环都经过 Pool 或者操作的 Future，那两处会断开
    {Py_tp_traverse, reinterpret_cast<void*>(conn_traverse)},
    {Py_tp_dealloc, reinterpret_cast<void*>(conn_dealloc)},
    {0, nullptr},
};

PyType_Spec conn_spec = {
    "hetu._native.Connection", sizeof(ConnObject), 0,
    Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_DISALLOW_INSTANTIATION | Py_TPFLAGS_IMMUTABLETYPE, conn_slots,
};

double seconds_or_never(PyObject* o) {
    if (o == Py_None) return kNever;
    const double v = PyFloat_AsDouble(o);
    if (v == -1.0 && PyErr_Occurred()) throw PyError{};
    return v;
}

// Pool(loop, connect, address, max_connections, pool_timeout, socket_timeout, on_wait)，各项见 Pool::Options
PyObject* pool_new(PyTypeObject* type, PyObject* args, PyObject* kwargs) noexcept {
    return guarded([&]() -> Ref {
        PyObject *loop, *connect, *address, *pool_timeout, *socket_timeout, *on_wait;
        Py_ssize_t max_connections;
        static const char* keywords[] = {"loop", "connect", "address", "max_connections", "pool_timeout", "socket_timeout", "on_wait", nullptr};
        if (!PyArg_ParseTupleAndKeywords(args, kwargs, "OOUnOOO:Pool", const_cast<char**>(keywords), &loop, &connect, &address, &max_connections, &pool_timeout,
                                         &socket_timeout, &on_wait)) {
            throw PyError{};
        }
        if (max_connections < 1) raise(PyExc_ValueError, "max_connections must be positive");
        Pool::Options options{
            Ref::borrow(loop),     Ref::borrow(connect), Ref::borrow(address), Ref::borrow(on_wait), static_cast<std::size_t>(max_connections),
            seconds_or_never(pool_timeout), seconds_or_never(socket_timeout),
        };
        Ref self = Ref::checked(type->tp_alloc(type, 0));  // 清零的：impl 为空，造到一半失败时 dealloc 认得
        reinterpret_cast<PoolObject*>(self.get())->impl = new Pool(self.get(), std::move(options));
        return self;
    });
}

int pool_traverse(PyObject* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(self));
    const Pool* pool = reinterpret_cast<PoolObject*>(self)->impl;
    return pool ? pool->traverse(visit, arg) : 0;
}

int pool_clear(PyObject* self) {
    pool_of(self).clear();
    return 0;
}

void pool_finalize(PyObject* self) {
    if (Pool* pool = reinterpret_cast<PoolObject*>(self)->impl) pool->close(false);
}

void pool_dealloc(PyObject* self) {
    if (PyObject_CallFinalizerFromDealloc(self) < 0) return;
    PyObject_GC_UnTrack(self);
    PyObject_ClearWeakRefs(self);
    delete reinterpret_cast<PoolObject*>(self)->impl;
    PyTypeObject* type = Py_TYPE(self);
    type->tp_free(self);
    Py_DECREF(type);
}

// close()：关掉全部连接，还在等的操作报 ConnectionError
PyObject* pool_close(PyObject* self, PyObject*) noexcept {
    pool_of(self).close(true);
    Py_RETURN_NONE;
}

// counts() -> {idle, busy, draining, connecting, waiting}：排查问题、测试用
PyObject* pool_counts(PyObject* self, PyObject*) noexcept {
    return guarded([&] { return pool_of(self).counts(); });
}

}  // namespace

void init_net(PyObject* module) {
    init_aio(module);
    init_commands();
    auto intern = [](const char* text) { return Ref::checked(PyUnicode_InternFromString(text)).release(); };
    s_add_reader = intern("add_reader");
    s_remove_reader = intern("remove_reader");
    s_add_writer = intern("add_writer");
    s_remove_writer = intern("remove_writer");
    s_call_later = intern("call_later");
    s_create_task = intern("create_task");
    s_add_done_callback = intern("add_done_callback");
    s_result = intern("result");
    s_cancel = intern("cancel");
    s_close = intern("close");
    s_args = intern("args");

    conn_type = reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromModuleAndSpec(module, &conn_spec, nullptr)).release());

    // 池自己的方法，加上 commands.cpp 里的各条命令。类型用着这张表，不释放
    static std::vector<PyMethodDef> methods = {
        {"close", pool_close, METH_NOARGS, nullptr},
        {"counts", pool_counts, METH_NOARGS, nullptr},
    };
    for (const PyMethodDef* m = command_methods; m->ml_name; m++) methods.push_back(*m);
    methods.push_back({nullptr, nullptr, 0, nullptr});
    PyType_Slot slots[] = {
        {Py_tp_new, reinterpret_cast<void*>(pool_new)},
        {Py_tp_traverse, reinterpret_cast<void*>(pool_traverse)},
        {Py_tp_clear, reinterpret_cast<void*>(pool_clear)},
        {Py_tp_finalize, reinterpret_cast<void*>(pool_finalize)},
        {Py_tp_dealloc, reinterpret_cast<void*>(pool_dealloc)},
        {Py_tp_methods, methods.data()},
        {0, nullptr},
    };
    PyType_Spec spec = {
        "hetu._native.Pool", sizeof(PoolObject), 0,
        Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_MANAGED_WEAKREF | Py_TPFLAGS_IMMUTABLETYPE, slots,
    };
    pool_type = reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromModuleAndSpec(module, &spec, nullptr)).release());
    check(PyModule_AddObjectRef(module, "Pool", reinterpret_cast<PyObject*>(pool_type)));
}

}  // namespace hetu
