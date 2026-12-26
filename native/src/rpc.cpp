// RPC 直通的判定和调用。接口见 rpc.hpp。
#include "rpc.hpp"

#include "aio.hpp"

namespace hetu {

namespace {

// 同 receiver.py 的 check_length：名字加参数最多这么多项
constexpr Py_ssize_t kMaxItems = 99;
constexpr long long kMaxSyncId = 0x7fffffff;  // 同 receiver.py 的 SYNC_ID_MAX

PyObject *s_caller, *s_timestamp, *s_client_limits, *s_quiet_until, *s_message, *s_code;
PyObject *s_rsp, *s_rej;
PyObject* rsp_ok;  // ["rsp", "ok"]，不会有人改它

// hetu.endpoint.response 里的两个类，第一次用到时取
struct Responses {
    PyObject *to_client, *reject;
};

const Responses& responses() {
    static Responses r{};
    if (!r.reject) {
        r.to_client = import_attr("hetu.endpoint.response", "ResponseToClient").release();
        r.reject = import_attr("hetu.endpoint.response", "RejectResponse").release();
    }
    return r;
}

bool is_true(const Ref& o) {
    const int v = PyObject_IsTrue(o.get());
    check(v);
    return v;
}

Ref attr(const Ref& o, PyObject* name) { return Ref::checked(PyObject_GetAttr(o.get(), name)); }

bool is_instance(PyObject* o, PyObject* type) {
    if (reinterpret_cast<PyObject*>(Py_TYPE(o)) == type) return true;
    const int v = PyObject_IsInstance(o, type);
    check(v);
    return v;
}

template <class... Items>
Ref make_list(Items... items) {
    Ref list = Ref::checked(PyList_New(sizeof...(items)));
    Py_ssize_t i = 0;
    (PyList_SET_ITEM(list.get(), i++, Py_NewRef(items)), ...);
    return list;
}

// 同 time.time()
double wall_time() {
    PyTime_t t;
    check(PyTime_Time(&t));
    return PyTime_AsSecondsDouble(t);
}

}  // namespace

RpcContext::RpcContext(PyObject* parts) {
    PyObject *endpoints, *ctx, *alive_checker, *admit, *queue, *logged_in, *sync, *report;
    if (!PyArg_ParseTuple(parts, "O!OOOOOOO:start", &PyDict_Type, &endpoints, &ctx, &alive_checker, &admit, &queue, &logged_in, &sync, &report)) throw PyError{};
    endpoints_ = Ref::borrow(endpoints);
    ctx_ = Ref::borrow(ctx);
    alive_checker_ = Ref::borrow(alive_checker);
    admit_ = Ref::borrow(admit);
    queue_ = Ref::borrow(queue);
    logged_in_ = Ref::borrow(logged_in);
    sync_ = Ref::borrow(sync);
    report_ = Ref::borrow(report);
}

bool RpcContext::has_caller() const { return is_true(attr(ctx_, s_caller)); }

bool RpcContext::accept(PyObject* message, RpcRequest& out) const {
    // 形状：["rpc", 名字, 参数…] 或 ["rpcs", sync_id, 名字, 参数…]
    PyObject* const kind = PyList_GET_ITEM(message, 0);
    if (!PyUnicode_CheckExact(kind)) return false;
    const bool synced = PyUnicode_EqualToUTF8AndSize(kind, "rpcs", 4);
    if (!synced && !PyUnicode_EqualToUTF8AndSize(kind, "rpc", 3)) return false;
    const Py_ssize_t at = synced ? 2 : 1, size = PyList_GET_SIZE(message);
    if (size <= at || size > at + kMaxItems) return false;
    out.name = PyList_GET_ITEM(message, at);
    out.first = at + 1;
    if (!PyUnicode_CheckExact(out.name)) return false;
    if (synced) {
        out.sync_id = PyList_GET_ITEM(message, 1);
        if (!PyLong_CheckExact(out.sync_id)) return false;
        int overflow;
        const long long id = PyLong_AsLongLongAndOverflow(out.sync_id, &overflow);
        if (overflow || id < 0 || id > kMaxSyncId) return false;
    }

    // 能直通的 Endpoint，参数个数对得上
    PyObject* found;
    check(PyDict_GetItemRef(endpoints_.get(), out.name, &found));
    if (!found) return false;
    Ref endpoint = Ref::steal(found);
    PyObject* func;
    Py_ssize_t least, most;
    int needs_login;
    if (!PyArg_ParseTuple(endpoint.get(), "Onnp", &func, &least, &most, &needs_login)) throw PyError{};
    const Py_ssize_t args = size - out.first;
    if (args < least || args > most) return false;
    out.func = Ref::borrow(func);

    // 身份；登录了的，这时不用查顶号、不用写心跳
    out.logged_in = has_caller();
    if (out.logged_in) {
        const double quiet_until = PyFloat_AsDouble(attr(alive_checker_, s_quiet_until).get());
        if (quiet_until == -1.0 && PyErr_Occurred()) throw PyError{};
        if (!(wall_time() < quiet_until)) return false;
    } else if (needs_login) {
        return false;
    }

    // 接收频率。放在最后：过了就算记下了这一条
    if (!is_true(attr(ctx_, s_client_limits))) return true;
    return is_true(Ref::checked(PyObject_CallOneArg(admit_.get(), ctx_.get())));
}

Ref RpcContext::invoke(PyObject* message, const RpcRequest& request) const {
    check(PyObject_SetAttr(ctx_.get(), s_timestamp, Ref::checked(PyFloat_FromDouble(wall_time())).get()));
    // 函数的第一个参数是 ctx，后面是消息里的
    PyObject* args[1 + kMaxItems] = {ctx_.get()};
    const Py_ssize_t n = PyList_GET_SIZE(message) - request.first;
    for (Py_ssize_t i = 0; i < n; i++) args[1 + i] = PyList_GET_ITEM(message, request.first + i);
    return Ref::checked(PyObject_Vectorcall(request.func.get(), args, static_cast<std::size_t>(1 + n), nullptr));
}

Ref RpcContext::logged_in() const { return Ref::checked(PyObject_CallNoArgs(logged_in_.get())); }

Ref RpcContext::reply_to(PyObject* result, const RpcRequest& request, bool& rsp) const {
    rsp = true;
    if (result == Py_None) return Ref::borrow(rsp_ok);
    if (is_instance(result, responses().to_client)) return make_list(s_rsp, Ref::checked(PyObject_GetAttr(result, s_message)).get());
    if (is_instance(result, responses().reject)) {
        rsp = false;
        return make_list(s_rej, request.name, Ref::checked(PyObject_GetAttr(result, s_code)).get());
    }
    // 别的返回值不给客户端，只回一个 ok，不然它没法对应请求
    return Ref::borrow(rsp_ok);
}

Ref RpcContext::queue(PyObject* reply) const { return Ref::checked(PyObject_CallOneArg(queue_.get(), reply)); }

void RpcContext::sync(PyObject* sync_id) const { Ref::checked(PyObject_CallOneArg(sync_.get(), sync_id)); }

void RpcContext::report(PyObject* message, const RpcRequest& request, PyObject* error) const {
    Ref args = Ref::checked(PyList_GetSlice(message, request.first, PyList_GET_SIZE(message)));
    args = Ref::checked(PyList_AsTuple(args.get()));
    Ref::checked(PyObject_CallFunctionObjArgs(report_.get(), request.name, args.get(), error, nullptr));
}

int RpcContext::traverse(visitproc visit, void* arg) const {
    for (const Ref* r : {&endpoints_, &ctx_, &alive_checker_, &admit_, &queue_, &logged_in_, &sync_, &report_}) {
        if (int stop = visit_ref(*r, visit, arg)) return stop;
    }
    return 0;
}

void init_rpc() {
    auto intern = [](const char* text) { return Ref::checked(PyUnicode_InternFromString(text)).release(); };
    s_caller = intern("caller");
    s_timestamp = intern("timestamp");
    s_client_limits = intern("client_limits");
    s_quiet_until = intern("quiet_until");
    s_message = intern("message");
    s_code = intern("code");
    s_rsp = intern("rsp");
    s_rej = intern("rej");
    rsp_ok = make_list(s_rsp, intern("ok")).release();
}

}  // namespace hetu
