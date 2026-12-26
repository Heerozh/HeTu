// 可等待对象：把 Op 包成 asyncio 认得的协程。
//
// 等待照 asyncio.Future.__await__ 的约定：把 _asyncio_future_blocking 置真的 Future 交给 Task，Task 会在它完成时
// 回来接着跑。所以取消、asyncio.timeout、上下文变量都是 asyncio 原来的行为，这里不用管。
#include "aio.hpp"

#include <algorithm>
#include <chrono>

namespace hetu {

namespace {

enum class State : std::uint8_t {
    Created,   // 还没有人 await
    Running,   // 正在 Op 的 start()、resume() 里
    Waiting,   // 在等 fut
    Inner,     // 在等 inner，见 Op::await_on
    Ready,     // 做完了，等 Task 回来取结果
    Done,      // 结果已经取走，或者被取消、关闭
};

PyTypeObject* awaitable_type;
PyObject *s_blocking, *s_set_result, *s_create_future, *s_call_later, *s_cancel;
PyObject *get_running_loop, *invalid_state_error;  // asyncio 的

}  // namespace

struct AwaitableObject {
    PyObject_HEAD
    Op* op;  // 到对象回收时才删：close() 可能是在 Op 自己的回调里被间接调到的
    PyObject* fut;
    PyObject* inner;  // 在等的 Python 对象的迭代器
    PyObject* qualname;
    State state;

    // inner 推进了一步。返回 true：它做完了，结果交给了 op；false：还要等，got 是它要 Task 等的东西
    bool settle_inner(PySendResult sent, PyObject* got) {
        if (sent == PYGEN_NEXT) {
            state = State::Inner;
            return false;
        }
        Ref result = Ref::steal(got);
        {
            SavedError saved;
            Ref::steal(std::exchange(inner, nullptr)).reset();
        }
        if (sent == PYGEN_ERROR) op->failed();
        else op->awaited(std::move(result));
        return true;
    }
};

namespace {

AwaitableObject* cast(PyObject* o) { return reinterpret_cast<AwaitableObject*>(o); }

// Task 要等的 Future
Ref new_future() {
    Ref fut = Ref::checked(PyObject_CallMethodNoArgs(running_loop().get(), s_create_future));
    check(PyObject_SetAttr(fut.get(), s_blocking, Py_True));
    return fut;
}

// 出错了：操作到此为止，异常留着
void give_up(AwaitableObject* a) {
    a->state = State::Done;
    PyObject* error = PyErr_GetRaisedException();
    Ref::steal(std::exchange(a->inner, nullptr)).reset();
    a->op->cancel();
    PyErr_SetRaisedException(error);
}

// 从 Running 往下跑，直到要等什么，或者做完。返回值同 resume
PySendResult run(AwaitableObject* a, bool first, PyObject** out) {
    for (;;) {
        a->state = State::Running;
        if (std::exchange(first, false) ? a->op->start() : a->op->resume()) break;
        if (a->inner) {
            PyObject* got = nullptr;
            const PySendResult sent = PyIter_Send(a->inner, Py_None, &got);
            if (a->settle_inner(sent, got)) continue;
            *out = got;
            return PYGEN_NEXT;
        }
        if (a->state != State::Ready) Ref::steal(std::exchange(a->fut, new_future().release()));
        if (a->state == State::Ready) continue;  // 还没开始等就做完了
        a->state = State::Waiting;
        *out = Py_NewRef(a->fut);
        return PYGEN_NEXT;
    }
    a->state = State::Done;
    *out = a->op->result().release();
    return PYGEN_RETURN;
}

// 推进一步。PYGEN_NEXT：*out 是要等的 Future；PYGEN_RETURN：*out 是结果。返回的都是新引用
PySendResult resume(PyObject* self, PyObject* value, PyObject** out) noexcept {
    AwaitableObject* a = cast(self);
    *out = nullptr;
    if (a->state == State::Running) {
        // 在它自己执行的途中又来了。不能走下面的 give_up：那会把外层正在进行的这次放弃掉
        PyErr_SetString(PyExc_ValueError, "coroutine already executing");
        return PYGEN_ERROR;
    }
    try {
        bool first = false;
        switch (a->state) {
            case State::Created:
                if (value != Py_None) raise(PyExc_TypeError, "can't send non-None value to a just-started coroutine");
                first = true;
                break;
            case State::Running:
                break;
            case State::Waiting:
                // Task 只会在 fut 完成后才回来，提前来的是别的人
                raise(PyExc_RuntimeError, "coroutine is being awaited already");
            case State::Inner: {
                a->state = State::Running;
                PyObject* got = nullptr;
                const PySendResult sent = PyIter_Send(a->inner, value, &got);
                if (a->settle_inner(sent, got)) break;
                *out = got;
                return PYGEN_NEXT;
            }
            case State::Ready:
                break;
            case State::Done:
                raise(PyExc_RuntimeError, "cannot reuse already awaited coroutine");
        }
        return run(a, first, out);
    } catch (...) {
        translate_exception();
        // start()、resume()、等的东西失败，或者开始等了却没造出 Future
        if (a->state == State::Running) give_up(a);
        return PYGEN_ERROR;
    }
}

// 协程用 StopIteration 交出返回值。值是元组、异常时不能直接给 PyErr_SetObject：前者会被拆成参数，后者会被当成要抛的异常
void set_stop_iteration(PyObject* value) {
    if (PyTuple_Check(value) || PyExceptionInstance_Check(value)) {
        if (Ref e = Ref::steal(PyObject_CallOneArg(PyExc_StopIteration, value))) PyErr_SetObject(PyExc_StopIteration, e.get());
    } else {
        PyErr_SetObject(PyExc_StopIteration, value);
    }
}

PyObject* awaitable_await(PyObject* self) { return Py_NewRef(self); }

PySendResult awaitable_send_slot(PyObject* self, PyObject* value, PyObject** out) { return resume(self, value, out); }

PyObject* awaitable_next(PyObject* self) {
    PyObject* out;
    if (resume(self, Py_None, &out) != PYGEN_RETURN) return out;
    // 返回 nullptr 又没有异常，就是返回了 None
    if (out != Py_None) set_stop_iteration(out);
    Py_DECREF(out);
    return nullptr;
}

// 协程的 send()、throw() 返回什么
PyObject* sent_result(PySendResult sent, PyObject* out) {
    if (sent != PYGEN_RETURN) return out;
    set_stop_iteration(out);
    Py_DECREF(out);
    return nullptr;
}

PyObject* awaitable_send(PyObject* self, PyObject* value) {
    PyObject* out;
    const PySendResult sent = resume(self, value, &out);
    return sent_result(sent, out);
}

// 调 inner 的 throw / close。没有这个方法的返回 false
bool call_inner(AwaitableObject* a, const char* method, PyObject* arg, Ref& result) {
    PyObject* found;
    check(PyObject_GetOptionalAttrString(a->inner, method, &found));
    Ref bound = Ref::steal(found);
    if (!bound) return false;
    result = Ref::steal(arg ? PyObject_CallOneArg(bound.get(), arg) : PyObject_CallNoArgs(bound.get()));
    return true;
}

// 等的人不等了。正在执行时不行，和协程一样报错。返回 false 是设好了异常：在等的东西收尾时抛的也算
bool abandon(AwaitableObject* a) {
    if (a->state == State::Running) {
        PyErr_SetString(PyExc_ValueError, "coroutine already executing");
        return false;
    }
    const State old = std::exchange(a->state, State::Done);
    bool closed = true;
    if (old == State::Inner) {
        try {
            Ref result;
            closed = !call_inner(a, "close", nullptr, result) || result;
        } catch (const PyError&) {
            closed = false;
        }
        Ref::steal(std::exchange(a->inner, nullptr)).reset();
    }
    if (old != State::Created && old != State::Done) {
        PyObject* error = PyErr_GetRaisedException();
        a->op->cancel();
        PyErr_SetRaisedException(error);
    }
    return closed;
}

// 异常先交给在等的东西：它可以接住、接着等，也可以就此给出结果，都和 yield from 一样
PyObject* throw_inner(AwaitableObject* a, PyObject* error) noexcept {
    PyObject* out = nullptr;
    try {
        a->state = State::Running;
        Ref got;
        if (!call_inner(a, "throw", error, got)) PyErr_SetRaisedException(Py_NewRef(error));
        if (got) {
            a->state = State::Inner;
            return got.release();
        }
        if (PyErr_ExceptionMatches(PyExc_StopIteration)) {
            got = Ref::checked(PyObject_GetAttrString(take_error().get(), "value"));
            a->settle_inner(PYGEN_RETURN, got.release());
        } else {
            a->settle_inner(PYGEN_ERROR, nullptr);
        }
        const PySendResult sent = run(a, false, &out);
        return sent_result(sent, out);
    } catch (...) {
        translate_exception();
        if (a->state == State::Running) give_up(a);
        return nullptr;
    }
}

PyObject* awaitable_throw(PyObject* self, PyObject* const* args, Py_ssize_t nargs) {
    AwaitableObject* a = cast(self);
    if (nargs < 1 || nargs > 3) return PyErr_Format(PyExc_TypeError, "throw expected 1 to 3 arguments, got %zd", nargs);
    PyObject* type = args[0];
    PyObject* value = nargs > 1 && args[1] != Py_None ? args[1] : nullptr;
    Ref error;
    if (PyExceptionInstance_Check(type) && !value) {
        error = Ref::borrow(type);
    } else if (PyExceptionClass_Check(type)) {
        if (value && PyExceptionInstance_Check(value)) {
            error = Ref::borrow(value);
        } else {
            error = Ref::steal(value ? PyObject_CallOneArg(type, value) : PyObject_CallNoArgs(type));
            if (!error) return nullptr;
        }
    }
    if (!error || !PyExceptionInstance_Check(error.get())) {
        return PyErr_Format(PyExc_TypeError, "exceptions must be classes or instances deriving from BaseException, not %s", Py_TYPE(type)->tp_name);
    }
    if (a->state == State::Done) return PyErr_Format(PyExc_RuntimeError, "cannot reuse already awaited coroutine");
    if (a->state == State::Inner && !PyErr_GivenExceptionMatches(error.get(), PyExc_GeneratorExit)) return throw_inner(a, error.get());
    if (!abandon(a)) return nullptr;
    PyErr_SetRaisedException(error.release());
    return nullptr;
}

PyObject* awaitable_close(PyObject* self, PyObject*) {
    if (!abandon(cast(self))) return nullptr;
    Py_RETURN_NONE;
}

PyObject* awaitable_name(PyObject* self, void*) { return Py_NewRef(cast(self)->qualname); }

int awaitable_traverse(PyObject* self, visitproc visit, void* arg) {
    AwaitableObject* a = cast(self);
    Py_VISIT(Py_TYPE(self));
    Py_VISIT(a->fut);
    Py_VISIT(a->inner);
    Py_VISIT(a->qualname);
    return a->op ? a->op->traverse(visit, arg) : 0;
}

int awaitable_clear(PyObject* self) {
    // 断开在等的东西就够了：等待时的环是 Task → 本对象 → fut（或者 inner → … → 它等的 Future）→ Task
    Py_CLEAR(cast(self)->fut);
    Py_CLEAR(cast(self)->inner);
    return 0;
}

void awaitable_finalize(PyObject* self) {
    AwaitableObject* a = cast(self);
    if (a->state == State::Done) return;
    PyObject* pending = PyErr_GetRaisedException();
    if (a->state == State::Created) {
        a->state = State::Done;
        if (PyErr_WarnFormat(PyExc_RuntimeWarning, 1, "coroutine '%U' was never awaited", a->qualname) < 0) PyErr_WriteUnraisable(self);
    } else if (!abandon(a)) {
        PyErr_WriteUnraisable(self);
    }
    PyErr_SetRaisedException(pending);
}

void awaitable_dealloc(PyObject* self) {
    AwaitableObject* a = cast(self);
    if (a->state != State::Done && PyObject_CallFinalizerFromDealloc(self) < 0) return;
    PyObject_GC_UnTrack(self);
    delete a->op;
    Py_XDECREF(a->inner);
    Py_XDECREF(a->fut);
    Py_XDECREF(a->qualname);
    PyTypeObject* type = Py_TYPE(self);
    type->tp_free(self);
    Py_DECREF(type);
}

PyMethodDef awaitable_methods[] = {
    {"send", awaitable_send, METH_O, nullptr},
    {"throw", reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(awaitable_throw)), METH_FASTCALL, nullptr},
    {"close", awaitable_close, METH_NOARGS, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyGetSetDef awaitable_getset[] = {
    {"__name__", awaitable_name, nullptr, nullptr, nullptr},
    {"__qualname__", awaitable_name, nullptr, nullptr, nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr},
};

PyType_Slot awaitable_slots[] = {
    {Py_am_await, reinterpret_cast<void*>(awaitable_await)},
    {Py_am_send, reinterpret_cast<void*>(awaitable_send_slot)},
    {Py_tp_iternext, reinterpret_cast<void*>(awaitable_next)},
    {Py_tp_methods, awaitable_methods},
    {Py_tp_getset, awaitable_getset},
    {Py_tp_traverse, reinterpret_cast<void*>(awaitable_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(awaitable_clear)},
    {Py_tp_finalize, reinterpret_cast<void*>(awaitable_finalize)},
    {Py_tp_dealloc, reinterpret_cast<void*>(awaitable_dealloc)},
    {0, nullptr},
};

PyType_Spec awaitable_spec = {
    "hetu._native.Awaitable", sizeof(AwaitableObject), 0,
    Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_DISALLOW_INSTANTIATION | Py_TPFLAGS_IMMUTABLETYPE, awaitable_slots,
};

}  // namespace

void Op::wake() noexcept {
    const State old = self_->state;
    if (old != State::Running && old != State::Waiting) return;
    self_->state = State::Ready;
    if (old == State::Running) return;  // 还在 start()、resume() 里，没有人在等
    if (Ref r = Ref::steal(PyObject_CallMethodOneArg(self_->fut, s_set_result, Py_None)); !r) {
        // Task 刚被取消时 fut 也已经取消了，CancelledError 马上会从 throw() 进来，不用再叫
        if (PyErr_ExceptionMatches(invalid_state_error)) PyErr_Clear();
        else PyErr_WriteUnraisable(self_->fut);
    }
}

void Op::await_on(Ref o) {
    if (PyCoro_CheckExact(o.get())) {  // 和 await 一样，直接推进协程本身
        self_->inner = o.release();
        return;
    }
    const PyAsyncMethods* methods = Py_TYPE(o.get())->tp_as_async;
    if (!methods || !methods->am_await) raise(PyExc_TypeError, "'%s' object can't be awaited", Py_TYPE(o.get())->tp_name);
    self_->inner = Ref::checked(methods->am_await(o.get())).release();
}

Ref make_awaitable(std::unique_ptr<Op> op, PyObject* qualname) {
    AwaitableObject* a = PyObject_GC_New(AwaitableObject, awaitable_type);
    if (!a) throw PyError{};
    op->self_ = a;
    a->op = op.release();
    a->fut = nullptr;
    a->inner = nullptr;
    a->qualname = Py_NewRef(qualname);
    a->state = State::Created;
    PyObject_GC_Track(a);
    return Ref::steal(reinterpret_cast<PyObject*>(a));
}

namespace {

class ReadyOp : public Op {
public:
    explicit ReadyOp(Ref value) : value_(std::move(value)) {}
    bool start() override { return true; }
    Ref result() override { return std::move(value_); }
    int traverse(visitproc visit, void* arg) override { return visit_ref(value_, visit, arg); }

private:
    Ref value_;
};

}  // namespace

// ============ 定时器 ============

Ref running_loop() { return Ref::checked(PyObject_CallNoArgs(get_running_loop)); }

double now() noexcept { return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

void Timer::wake_at(PyObject* loop, double when, double t) noexcept {
    if (stopped_ || when >= at_) return;
    at_ = when;
    if (Ref old = std::move(handle_)) call_quietly(old.get(), s_cancel);
    try {
        Ref delay = Ref::checked(PyFloat_FromDouble(std::max(when - t, 0.0)));
        Ref owner = Ref::checked(PyWeakref_NewRef(owner_, nullptr));
        Ref callback = Ref::checked(PyCFunction_New(callback_, owner.get()));
        Ref handle = Ref::checked(PyObject_CallMethodObjArgs(loop, s_call_later, delay.get(), callback.get(), nullptr));
        // 期间不要了，或者定了更早的：这个就作废
        if (stopped_ || at_ != when) call_quietly(handle.get(), s_cancel);
        else handle_ = std::move(handle);
    } catch (...) {
        translate_exception();
        PyErr_WriteUnraisable(owner_);
        if (at_ == when) at_ = kNever;
    }
}

void Timer::fired() noexcept {
    handle_.reset();
    at_ = kNever;
}

void Timer::stop() noexcept {
    stopped_ = true;
    if (Ref old = std::move(handle_)) call_quietly(old.get(), s_cancel);
}

int Timer::traverse(visitproc visit, void* arg) const { return visit_ref(handle_, visit, arg); }

Ref make_ready(Ref value, PyObject* qualname) { return make_awaitable(std::make_unique<ReadyOp>(std::move(value)), qualname); }

void init_aio(PyObject* module) {
    auto intern = [](const char* text) { return Ref::checked(PyUnicode_InternFromString(text)).release(); };
    s_blocking = intern("_asyncio_future_blocking");
    s_set_result = intern("set_result");
    s_create_future = intern("create_future");
    s_call_later = intern("call_later");
    s_cancel = intern("cancel");
    get_running_loop = import_attr("asyncio", "get_running_loop").release();
    invalid_state_error = import_attr("asyncio", "InvalidStateError").release();
    awaitable_type = reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromModuleAndSpec(module, &awaitable_spec, nullptr)).release());
}

}  // namespace hetu
