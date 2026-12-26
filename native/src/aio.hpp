// 内核的异步操作在 Python 看来就是协程：有 __await__ / send / throw / close，能直接 await，也能交给 asyncio.create_task、
// gather、TaskGroup。和协程一样，第一次被 await 时才开始做事；从来没 await 过就被回收，会报「was never awaited」。
//
// 用法：继承 Op（读写 Redis 的继承 net.hpp 的 NetOp），交给 make_awaitable。
#pragma once

#include "common.hpp"

#include <limits>
#include <memory>

namespace hetu {

struct AwaitableObject;

// 一次异步操作。归包着它的 Python 对象所有，和它活得一样久
class Op {
public:
    Op() = default;
    virtual ~Op() = default;
    Op(const Op&) = delete;
    Op& operator=(const Op&) = delete;

    // 第一次被 await 时调。返回 true：已经有结果；false：要等，之后由 wake() 叫醒。抛异常就是这次操作失败
    virtual bool start() = 0;
    // 被 wake() 叫醒之后，在等它的 Task 里调。返回 true：可以取结果了；false：还要再等，之后再 wake() 一次
    virtual bool resume() { return true; }
    // 返回结果，或者抛 PyError。在等它的 Task 里执行，可以调 Python 代码
    virtual Ref result() = 0;
    // 等的人不等了（取消、close）。之后不再调 result()。操作可能已经做完、只是结果还没取
    virtual void cancel() noexcept {}
    // 持有 Python 对象的要在这里交给 visit（GC 用），返回非 0 就立刻把它返回
    virtual int traverse(visitproc, void*) { return 0; }

    // 包着它的 Python 对象，借用
    PyObject* awaitable() const { return reinterpret_cast<PyObject*>(self_); }

protected:
    // 做完了，叫醒在等的 Task。不会当场执行 Task 的代码
    void wake() noexcept;
    // 改等一个 Python 的可等待对象，等价于协程里的 awaited(await o)，之后再调 resume()。在 start()、resume() 里调，
    // 调完就返回 false。它抛的异常就是这次操作的异常；取消、throw()、close() 都先交给它，和 await 一样
    void await_on(Ref o);
    virtual void awaited(Ref /*result*/) {}
    // 等的东西抛了异常，已经设好，包括取消。缺省就是这次操作的异常；要自己接住的，取走异常再返回，之后照常调 resume()
    virtual void failed() { throw PyError{}; }

private:
    friend struct AwaitableObject;
    friend Ref make_awaitable(std::unique_ptr<Op> op, PyObject* qualname);
    AwaitableObject* self_ = nullptr;
};

// 包成 Python 的可等待对象。qualname 是报错、日志里用的名字，如 "RedisBackendClient.get"，最好是驻留的
Ref make_awaitable(std::unique_ptr<Op> op, PyObject* qualname);

// 已经有结果的，await 时不用等
Ref make_ready(Ref value, PyObject* qualname);

// 把当前的 Python 异常取下来，变成一个对象，留着以后再抛
inline Ref take_error() { return Ref::steal(PyErr_GetRaisedException()); }

[[noreturn]] inline void raise_object(Ref error) {
    PyErr_SetRaisedException(error.release());
    throw PyError{};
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
inline void call_quietly(PyObject* o, PyObject* method, PyObject* arg = nullptr) noexcept {
    if (Ref r = Ref::steal(PyObject_CallMethodObjArgs(o, method, arg, nullptr)); !r) PyErr_Clear();
}

// 正在跑的事件循环，没有就抛 RuntimeError
Ref running_loop();

// 单调时钟，秒
double now() noexcept;
constexpr double kNever = std::numeric_limits<double>::infinity();
// uvloop 的定时器按毫秒取整，会早到一点。差这么多就算到点了，免得空转
constexpr double kTimerSlack = 0.001;

// 事件循环上的一个定时器，定在几个期限里最早的那个上。到点调 callback，由它去看哪些到期了、再定下一次
class Timer {
public:
    // owner 是包着它的 Python 对象。定时器只弱引用它，免得没人用的对象要等到点才能回收：callback 的 self 是个弱引用
    Timer(PyObject* owner, PyMethodDef* callback) : owner_(owner), callback_(callback) {}

    // 最晚在 when 时跑一次，已经定了更早的就不动。t 是现在
    void wake_at(PyObject* loop, double when, double t) noexcept;
    // callback 一进来就调
    void fired() noexcept;
    // 不要了，之后的 wake_at 也不理
    void stop() noexcept;

    int traverse(visitproc visit, void* arg) const;

private:
    PyObject* const owner_;
    PyMethodDef* const callback_;
    Ref handle_;
    double at_ = kNever;
    bool stopped_ = false;
};

// 给 traverse 用：visit 一个 Ref
inline int visit_ref(const Ref& r, visitproc visit, void* arg) { return r.get() ? visit(r.get(), arg) : 0; }

void init_aio(PyObject* module);

}  // namespace hetu
