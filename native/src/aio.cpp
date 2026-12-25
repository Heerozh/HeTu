// 可等待对象：把 Op 包成 asyncio 认得的协程。
//
// 等待照 asyncio.Future.__await__ 的约定：把 _asyncio_future_blocking 置真的 Future 交给 Task，Task 会在它完成时
// 回来接着跑。所以取消、asyncio.timeout、上下文变量都是 asyncio 原来的行为，这里不用管。
#include "aio.hpp"

namespace hetu {

namespace {

enum class State : std::uint8_t {
    Created,   // 还没有人 await
    Running,   // 正在 Op 的 start()、resume() 里
    Waiting,   // 在等 fut
    Ready,     // 做完了，等 Task 回来取结果
    Done,      // 结果已经取走，或者被取消、关闭
};

PyTypeObject* awaitable_type;
PyObject *s_blocking, *s_set_result, *s_create_future;
PyObject *get_running_loop, *invalid_state_error;  // asyncio 的

}  // namespace

struct AwaitableObject {
    PyObject_HEAD
    Op* op;  // 到对象回收时才删：close() 可能是在 Op 自己的回调里被间接调到的
    PyObject* fut;
    PyObject* qualname;
    State state;
};

namespace {

AwaitableObject* cast(PyObject* o) { return reinterpret_cast<AwaitableObject*>(o); }

// Task 要等的 Future
Ref new_future() {
    Ref loop = Ref::checked(PyObject_CallNoArgs(get_running_loop));
    Ref fut = Ref::checked(PyObject_CallMethodNoArgs(loop.get(), s_create_future));
    check(PyObject_SetAttr(fut.get(), s_blocking, Py_True));
    return fut;
}

// 推进一步。PYGEN_NEXT：*out 是要等的 Future；PYGEN_RETURN：*out 是结果。返回的都是新引用
PySendResult resume(PyObject* self, PyObject* value, PyObject** out) noexcept {
    AwaitableObject* a = cast(self);
    *out = nullptr;
    try {
        bool first = false;
        switch (a->state) {
            case State::Created:
                if (value != Py_None) raise(PyExc_TypeError, "can't send non-None value to a just-started coroutine");
                first = true;
                break;
            case State::Running:
                raise(PyExc_ValueError, "coroutine already executing");
            case State::Waiting:
                // Task 只会在 fut 完成后才回来，提前来的是别的人
                raise(PyExc_RuntimeError, "coroutine is being awaited already");
            case State::Ready:
                break;
            case State::Done:
                raise(PyExc_RuntimeError, "cannot reuse already awaited coroutine");
        }
        for (;;) {
            a->state = State::Running;
            if (std::exchange(first, false) ? a->op->start() : a->op->resume()) break;
            if (a->state != State::Ready) Ref::steal(std::exchange(a->fut, new_future().release()));
            if (a->state == State::Ready) continue;  // 还没开始等就做完了
            a->state = State::Waiting;
            *out = Py_NewRef(a->fut);
            return PYGEN_NEXT;
        }
        a->state = State::Done;
        *out = a->op->result().release();
        return PYGEN_RETURN;
    } catch (...) {
        translate_exception();
        if (a->state == State::Running) {
            // start()、resume() 失败，或者开始等了却没造出 Future
            a->state = State::Done;
            PyObject* error = PyErr_GetRaisedException();
            a->op->cancel();
            PyErr_SetRaisedException(error);
        }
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

PyObject* awaitable_send(PyObject* self, PyObject* value) {
    PyObject* out;
    if (resume(self, value, &out) != PYGEN_RETURN) return out;
    set_stop_iteration(out);
    Py_DECREF(out);
    return nullptr;
}

// 等的人不等了。正在执行时不行，和协程一样报错
bool abandon(AwaitableObject* a) {
    if (a->state == State::Running) {
        PyErr_SetString(PyExc_ValueError, "coroutine already executing");
        return false;
    }
    const State old = std::exchange(a->state, State::Done);
    if (old == State::Waiting || old == State::Ready) a->op->cancel();
    return true;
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
    Py_VISIT(a->qualname);
    return a->op ? a->op->traverse(visit, arg) : 0;
}

int awaitable_clear(PyObject* self) {
    // 只断开 fut 就够了：等待时的环是 Task → 本对象 → fut → Task
    Py_CLEAR(cast(self)->fut);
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
        PyErr_Clear();
    }
    PyErr_SetRaisedException(pending);
}

void awaitable_dealloc(PyObject* self) {
    AwaitableObject* a = cast(self);
    if (a->state != State::Done && PyObject_CallFinalizerFromDealloc(self) < 0) return;
    PyObject_GC_UnTrack(self);
    delete a->op;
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

Ref make_awaitable(std::unique_ptr<Op> op, PyObject* qualname) {
    AwaitableObject* a = PyObject_GC_New(AwaitableObject, awaitable_type);
    if (!a) throw PyError{};
    op->self_ = a;
    a->op = op.release();
    a->fut = nullptr;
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

Ref make_ready(Ref value, PyObject* qualname) { return make_awaitable(std::make_unique<ReadyOp>(std::move(value)), qualname); }

void init_aio(PyObject* module) {
    auto intern = [](const char* text) { return Ref::checked(PyUnicode_InternFromString(text)).release(); };
    s_blocking = intern("_asyncio_future_blocking");
    s_set_result = intern("set_result");
    s_create_future = intern("create_future");
    get_running_loop = import_attr("asyncio", "get_running_loop").release();
    invalid_state_error = import_attr("asyncio", "InvalidStateError").release();
    awaitable_type = reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromModuleAndSpec(module, &awaitable_spec, nullptr)).release());
}

}  // namespace hetu
