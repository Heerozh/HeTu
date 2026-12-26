// Redis 收发：连接池（Python 侧的 core.Pool），以及在它上面跑的异步操作 NetOp。
//
// 一次操作占一条连接，发完命令、收齐回复就还，不和别的操作共用。一次操作可以接着发几轮命令，中间不叫醒 Task。写法：
//
//     class CardOp : public NetOp {
//     public:
//         CardOp(Pool& pool, std::string key) : NetOp(pool), key_(std::move(key)) {}
//     private:
//         int send(CommandWriter& out) override { out.command("ZCARD", key_); return 1; }
//         int on_reply(const Reply& r, CommandWriter&) override { n_ = r[0].n; return 0; }
//         Ref value() override { return Ref::checked(PyLong_FromLongLong(n_)); }
//         std::string key_;
//         std::int64_t n_ = 0;
//     };
//     return make_awaitable(std::make_unique<CardOp>(pool_from(pool), key), qualname);
//
// 做成的对象可以 await，也可以交给 create_task。超时、断线、取消、排队都由连接池处理，子类不用管。
//
// 没有内核连接池的客户端（SQLite、原生集群……）由它的 Python 方法代读，见 ask()。
#pragma once

#include "aio.hpp"
#include "resp.hpp"

#include <list>
#include <span>

namespace hetu {

class Conn;
class NetOp;
class Pool;

// 在等连接的操作
struct Waiter {
    NetOp* op;
    Ref owner;     // 排队期间让操作活着
    double since;  // 开始排的时刻
    bool full;     // 因为池满才排的，要记进统计
};

class NetOp : public Op {
public:
    bool start() final;
    bool resume() final;
    Ref result() final;
    void cancel() noexcept final;
    // 子类持有 Python 对象的要覆盖它，先调这里的
    int traverse(visitproc visit, void* arg) override;

protected:
    explicit NetOp(Pool& pool);
    // 到真正开始时才知道用哪个连接池、用不用上网的：不给连接池，覆盖 prepare()
    NetOp() = default;
    // 第一次被 await 时先调它。要上网就用 use() 定下连接池、返回 true；不用上网，已经有结果了，返回 false
    virtual bool prepare() { return true; }
    void use(Pool& pool);
    // prepare() 返回 true 又没有定下连接池，就是由 Python 代读：一趟里反复调 ask() 拿一个要等的东西，等到的结果交给
    // answer()，ask() 返回空就是这一趟收齐了。都在等它的 Task 里调，可以调 Python 代码
    virtual Ref ask();
    virtual void answer(Ref /*got*/) {}
    // 收齐一趟的回复、回到等它的 Task 里之后调，可以调 Python 代码。返回 true：再上网一趟，从 send() 开始
    virtual bool more() { return false; }

    // 拿到连接了：写第一轮命令，返回要收几条回复（至少 1）。抛异常就是这次操作失败，连接不受影响。
    // 哪一轮的命令没发完连接就断了，会换一条连接从头再来，这时会再调一次 send，前几轮攒下的东西要清掉。所以会改数据的
    // 命令一次操作最多一条，而且只能是最后一条：后面还有别的命令的话，断在那里再从头来，它就执行了两遍
    virtual int send(CommandWriter& out) = 0;
    // 按命令的顺序收到一条回复。要接着发就写进 out、返回因此多收几条回复，不发就返回 0；收齐了操作就做完了。
    // reply 里的指针只在这次调用里有效。抛异常就是这次操作失败，还没到的回复会收完丢掉，连接照样能用
    virtual int on_reply(const Reply& reply, CommandWriter& out) = 0;
    // 某条命令的回复是错误，返回值同 on_reply。默认抛 redis-py 对应的异常
    virtual int on_error(const Elem& error, CommandWriter& out);
    // 做完了，返回结果。在等它的 Task 里执行
    virtual Ref value() = 0;

private:
    friend class Conn;
    friend class Pool;

    void awaited(Ref got) final { answer(std::move(got)); }
    bool ask_on();
    void fail(Ref error) noexcept;
    Pool& pool() const;

    Ref pool_;   // core.Pool
    Ref error_;  // 失败的原因
    // 正占着的连接；在排队的话是队列里的位置。都不是就是还没开始，或者已经做完
    Conn* conn_ = nullptr;
    bool queued_ = false;
    int restarts_ = 0;  // 换连接重来过几次
    std::list<Waiter>::iterator place_;
};

// core.Pool 对象里的连接池，不是这个类型抛 TypeError。返回的引用和 o 活得一样久
Pool& pool_from(PyObject* o);

// 抛出服务器回的错误，类型同 redis-py
[[noreturn]] void raise_reply_error(const Elem& error);

// 回复 → Python 对象，同 redis-py 在 RESP2 下给的：Status、Bulk 是 bytes，Nil 是 None，Array 是 list
Ref to_python(const Reply& reply);

// 回复应该是只有 Bulk 的数组（ZRANGE、HGETALL），返回里面的元素。不是这个样子抛 InvalidResponse。
// 元素交给 Schema::decode_row、member_row_id 之前要先过这里：Elem::n 只有对 Bulk 才是长度
std::span<const Elem> bulk_array(const Reply& reply);

}  // namespace hetu
