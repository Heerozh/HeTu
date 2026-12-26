// RPC 直通：收到 rpc / rpcs 之后走的那一串（receiver.py 的 rpc()、EndpointExecutor.execute()），常见的调用在这里做完，不经过
// Python 的函数。
//
// 只接肯定能过的：有守卫的、该查顶号的、参数不对的……任何一条拿不准，动手之前就放弃，由 Python 照完整的规则处理。拒绝、报错、断开的
// 规则因此只有 Python 里的一份。
#pragma once

#include "common.hpp"

namespace hetu {

// 一条消息要调的东西
struct RpcRequest {
    Ref func;
    PyObject* name = nullptr;     // 借自消息
    PyObject* sync_id = nullptr;  // 借自消息。rpcs 才有：回了 rsp 之后还要起栅栏
    Py_ssize_t first = 0;         // 参数从消息的第几项开始
    bool logged_in = false;       // 调用之前登录了没有
};

// 一条连接上直通要用到的东西，由 receiver.py 的 direct_calls() 给出
class RpcContext {
public:
    explicit RpcContext(PyObject* parts);

    // message（非空的 list）能不能直通。返回 false 时什么也没改动
    bool accept(PyObject* message, RpcRequest& out) const;
    // 开始调用，返回要 await 的东西。抛的异常就是这次调用的异常
    Ref invoke(PyObject* message, const RpcRequest& request) const;
    // 调用做完之后，要不要先 await logged_in()：就是在这次调用里登录的
    bool just_logged_in(const RpcRequest& request) const { return !request.logged_in && has_caller(); }
    Ref logged_in() const;
    // 调用返回了 result，给客户端的回复。rsp：不是软拒绝
    Ref reply_to(PyObject* result, const RpcRequest& request, bool& rsp) const;
    // 不能当场发的回复，排队。返回要 await 的东西
    Ref queue(PyObject* reply) const;
    // rpcs 回了 rsp
    void sync(PyObject* sync_id) const;
    // 调用抛了异常：记日志
    void report(PyObject* message, const RpcRequest& request, PyObject* error) const;

    int traverse(visitproc visit, void* arg) const;

private:
    bool has_caller() const;

    Ref endpoints_;      // {名字: (函数, 最少几个参数, 最多几个参数, 要不要登录)}，见 EndpointDefines.direct_calls
    Ref ctx_;            // 连接的 Context
    Ref alive_checker_;  // ConnectionAliveChecker，只看 quiet_until
    Ref admit_;          // admit(ctx) -> bool：没超过接收频率就记下这一条
    Ref queue_;          // async (回复)
    Ref logged_in_;      // async ()
    Ref sync_;           // (sync_id)
    Ref report_;         // (名字, 参数, 异常)
};

void init_rpc();

}  // namespace hetu
