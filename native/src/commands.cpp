// RedisBackendClient 用到的几条命令。发什么命令、返回什么都同 redis/client.py 里走 redis-py 的那条路。
#include "commands.hpp"

#include "net.hpp"
#include "schema.hpp"

#include <algorithm>
#include <vector>

namespace hetu {

namespace {

// 忘了 await 时报的名字
PyObject *q_execute, *q_commit, *q_get, *q_get_many, *q_get_many_array, *q_hgetall_many;

// 一个命令参数，规则同 redis-py：str 按 UTF-8，bytes 原样，数字写成 repr，别的抛 DataError
void write_arg(CommandWriter& out, PyObject* arg) {
    if (PyBytes_Check(arg)) return out.arg(bytes_view(arg));
    if (PyUnicode_Check(arg)) return out.arg(utf8_view(arg));
    if (PyLong_CheckExact(arg) || PyFloat_CheckExact(arg)) return out.arg(utf8_view(Ref::checked(PyObject_Repr(arg)).get()));
    raise(import_attr("redis.exceptions", "DataError").get(), "Invalid input of type: '%s'. Convert to a bytes, string, int or float first.", Py_TYPE(arg)->tp_name);
}

// 读一行的命令。prefix 是行 key 里 id 前面的部分，id 写成 str(id)
void write_hgetall(CommandWriter& out, std::string_view prefix, PyObject* id) {
    out.begin(2);
    out.arg("HGETALL");
    int overflow = 1;
    const long long n = PyLong_CheckExact(id) ? PyLong_AsLongLongAndOverflow(id, &overflow) : 0;
    if (!overflow) return out.key(prefix, n);
    Ref text = Ref::checked(PyObject_Str(id));  // np.int64 之类
    out.arg(std::string(prefix).append(utf8_view(text.get())));
}

// 一条命令，回复原样转成 Python 对象
class CommandOp : public NetOp {
public:
    CommandOp(Pool& pool, std::string command) : NetOp(pool), command_(std::move(command)) {}

private:
    int send(CommandWriter& out) override {
        out.raw(command_);
        return 1;
    }
    int on_reply(const Reply& reply, CommandWriter&) override {
        result_ = to_python(reply);
        return 0;
    }
    Ref value() override { return std::move(result_); }

    std::string command_;
    Ref result_;
};

// 执行提交脚本，返回脚本的返回值。服务器上没有这个脚本就载入了再发，同 redis-py 的 AsyncScript
class ScriptOp : public NetOp {
public:
    ScriptOp(Pool& pool, std::string evalsha, PyObject* script) : NetOp(pool), evalsha_(std::move(evalsha)), script_(Ref::borrow(script)) {}

private:
    int send(CommandWriter& out) override {
        loading_ = loaded_ = false;
        out.raw(evalsha_);
        return 1;
    }
    int on_error(const Elem& error, CommandWriter& out) override {
        // 回 NOSCRIPT 就是没执行，可以再发。载入过了还这么说就照常报错
        if (loaded_ || !error.view().starts_with("NOSCRIPT")) return NetOp::on_error(error, out);
        loaded_ = loading_ = true;
        out.command("SCRIPT", "LOAD", utf8_view(script_.get()));
        return 1;
    }
    int on_reply(const Reply& reply, CommandWriter& out) override {
        if (std::exchange(loading_, false)) {
            out.raw(evalsha_);
            return 1;
        }
        result_ = to_python(reply);
        return 0;
    }
    Ref value() override { return std::move(result_); }

    std::string evalsha_;
    Ref script_;            // 脚本原文，str
    bool loading_ = false;  // 等的是 SCRIPT LOAD 的回复
    bool loaded_ = false;
    Ref result_;
};

// 一行解码成什么：np.record，或者同 struct_to_dict 的 dict
struct RowFormat {
    Ref schema_object;
    const Schema& schema;
    bool as_dict;

    RowFormat(PyObject* o, bool dict) : schema_object(Ref::borrow(o)), schema(schema_from(o)), as_dict(dict) {}
    Ref make(const char* row) const { return as_dict ? schema.make_dict(row) : schema.make_record(row); }
};

// 读一行，直接解码，不经过 {字段名: 值}。没有这一行就是 None
class RowOp : public NetOp {
public:
    RowOp(Pool& pool, RowFormat format, PyObject* prefix, PyObject* id)
        : NetOp(pool), format_(std::move(format)), prefix_(Ref::borrow(prefix)), id_(Ref::borrow(id)) {}

    int traverse(visitproc visit, void* arg) override {
        if (int r = NetOp::traverse(visit, arg)) return r;
        return visit_ref(format_.schema_object, visit, arg);
    }

private:
    int send(CommandWriter& out) override {
        write_hgetall(out, utf8_view(prefix_.get()), id_.get());
        return 1;
    }
    int on_reply(const Reply& reply, CommandWriter&) override {
        const auto pairs = bulk_array(reply);
        if (pairs.empty()) return 0;
        row_.resize(format_.schema.row_size);
        format_.schema.decode_row(pairs.data(), pairs.size(), row_.data());
        return 0;
    }
    Ref value() override { return row_.empty() ? Ref::borrow(Py_None) : format_.make(row_.data()); }

    RowFormat format_;
    Ref prefix_, id_;
    std::string row_;
};

// 按 id 批量读行。一轮最多发 per_round 条 HGETALL，收齐了再发下一轮
class RowsOp : public NetOp {
public:
    // 一个 id 都没有就不用取连接
    static Ref awaitable(std::unique_ptr<RowsOp> op, PyObject* qualname) {
        if (PyTuple_GET_SIZE(op->ids_.get()) > 0) return make_awaitable(std::move(op), qualname);
        op->restart();
        return make_ready(op->value(), qualname);
    }

    int traverse(visitproc visit, void* arg) override {
        if (int r = NetOp::traverse(visit, arg)) return r;
        return visit_ref(ids_, visit, arg);
    }

protected:
    RowsOp(Pool& pool, PyObject* prefix, PyObject* ids, PyObject* per_round)
        : NetOp(pool),
          prefix_(Ref::borrow(prefix)),
          ids_(Ref::checked(PySequence_Tuple(ids))),  // 拷一份：等回复期间调用方可能改它
          per_round_(PyLong_AsSsize_t(per_round)) {
        if (per_round_ < 1) raise(PyExc_ValueError, "per_round must be a positive integer");
    }

    // 从头开始收，之前收到的作废
    virtual void restart() = 0;
    // 第 i 个 id 的行：交替的字段名、值，行不存在时是空的
    virtual void on_row(Py_ssize_t i, std::span<const Elem> pairs) = 0;

    PyObject* ids() const { return ids_.get(); }

private:
    int send(CommandWriter& out) final {
        sent_ = received_ = 0;
        restart();
        return send_round(out);
    }
    int on_reply(const Reply& reply, CommandWriter& out) final {
        on_row(received_++, bulk_array(reply));
        return received_ == sent_ ? send_round(out) : 0;
    }
    int send_round(CommandWriter& out) {
        const std::string_view prefix = utf8_view(prefix_.get());
        const Py_ssize_t from = sent_, to = std::min(PyTuple_GET_SIZE(ids_.get()), from + per_round_);
        for (; sent_ < to; sent_++) write_hgetall(out, prefix, PyTuple_GET_ITEM(ids_.get(), sent_));
        return static_cast<int>(to - from);
    }

    Ref prefix_, ids_;
    Py_ssize_t per_round_, sent_ = 0, received_ = 0;
};

// → [{字段名: 值}]，都是 bytes，不存在的行是空 dict
class HashesOp : public RowsOp {
public:
    HashesOp(Pool& pool, PyObject* prefix, PyObject* ids, PyObject* per_round) : RowsOp(pool, prefix, ids, per_round) {}

private:
    void restart() override { rows_ = Ref::checked(PyList_New(0)); }
    void on_row(Py_ssize_t, std::span<const Elem> pairs) override {
        Ref row = Ref::checked(PyDict_New());
        for (std::size_t i = 0; i + 1 < pairs.size(); i += 2) {
            check(PyDict_SetItem(row.get(), to_bytes(pairs[i].view()).get(), to_bytes(pairs[i + 1].view()).get()));
        }
        check(PyList_Append(rows_.get(), row.get()));
    }
    Ref value() override { return std::move(rows_); }

    Ref rows_;
};

// 读到的行直接解码，挨着放在一起。array：→ (RowArray, [读不到的 id])；否则 → [一行 | None]，和 ids 一一对应
class DecodedRowsOp : public RowsOp {
public:
    DecodedRowsOp(Pool& pool, RowFormat format, PyObject* prefix, PyObject* ids, PyObject* per_round, bool array)
        : RowsOp(pool, prefix, ids, per_round), format_(std::move(format)), array_(array) {}

    int traverse(visitproc visit, void* arg) override {
        if (int r = RowsOp::traverse(visit, arg)) return r;
        return visit_ref(format_.schema_object, visit, arg);
    }

private:
    void restart() override {
        rows_.clear();
        missing_.clear();
        bad_row_.reset();
    }
    void on_row(Py_ssize_t i, std::span<const Elem> pairs) override {
        if (pairs.empty()) return missing_.push_back(i);
        if (bad_row_) return;
        const std::size_t at = rows_.size();
        rows_.resize(at + row_size());
        try {
            format_.schema.decode_row(pairs.data(), pairs.size(), rows_.data() + at);
        } catch (const PyError&) {
            bad_row_ = take_error();  // 先收完：别的行是服务器报错的话，报的是那个
        }
    }
    Ref value() override {
        if (bad_row_) raise_object(std::move(bad_row_));
        return array_ ? as_array() : as_list();
    }

    std::size_t row_size() const { return format_.schema.row_size; }

    Ref as_array() const {
        Ref rows = format_.schema.make_rows(rows_.data(), rows_.size() / row_size());
        Ref missing = Ref::checked(PyList_New(0));
        for (const Py_ssize_t i : missing_) check(PyList_Append(missing.get(), PyTuple_GET_ITEM(ids(), i)));
        return Ref::checked(PyTuple_Pack(2, rows.get(), missing.get()));
    }
    Ref as_list() const {
        const Py_ssize_t n = PyTuple_GET_SIZE(ids());
        Ref list = Ref::checked(PyList_New(n));
        const char* row = rows_.data();
        auto missing = missing_.begin();
        for (Py_ssize_t i = 0; i < n; i++) {
            if (missing != missing_.end() && *missing == i) {
                ++missing;
                PyList_SET_ITEM(list.get(), i, Py_NewRef(Py_None));
            } else {
                PyList_SET_ITEM(list.get(), i, format_.make(row).release());
                row += row_size();
            }
        }
        return list;
    }

    RowFormat format_;
    bool array_;
    std::string rows_;
    std::vector<Py_ssize_t> missing_;  // 读不到的是第几个 id，从小到大
    Ref bad_row_;                      // 解码失败的异常
};

// ============ Pool 的方法 ============

using Args = PyObject* const*;

void check_count(Py_ssize_t got, Py_ssize_t want, const char* name) {
    if (got != want) raise(PyExc_TypeError, "%s() takes %zd arguments, got %zd", name, want, got);
}

// execute(命令名, 参数…)：回复原样返回，同 redis-py 在 RESP2 下给的
PyObject* execute(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        if (nargs < 1) raise(PyExc_TypeError, "execute() needs a command");
        std::string command;
        CommandWriter out(command);
        out.begin(static_cast<std::size_t>(nargs));
        for (Py_ssize_t i = 0; i < nargs; i++) write_arg(out, args[i]);
        return make_awaitable(std::make_unique<CommandOp>(pool_from(self), std::move(command)), q_execute);
    });
}

// run_script(sha, 脚本原文, [key…], [参数…])
PyObject* run_script(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        check_count(nargs, 4, "run_script");
        if (!PyUnicode_Check(args[1])) raise(PyExc_TypeError, "the script must be a str");
        Ref keys = Ref::checked(PySequence_Tuple(args[2])), values = Ref::checked(PySequence_Tuple(args[3]));
        const Py_ssize_t n_keys = PyTuple_GET_SIZE(keys.get()), n_values = PyTuple_GET_SIZE(values.get());
        std::string command;
        CommandWriter out(command);
        out.begin(static_cast<std::size_t>(3 + n_keys + n_values));
        out.arg("EVALSHA");
        write_arg(out, args[0]);
        out.arg(static_cast<std::int64_t>(n_keys));
        for (Py_ssize_t i = 0; i < n_keys; i++) write_arg(out, PyTuple_GET_ITEM(keys.get(), i));
        for (Py_ssize_t i = 0; i < n_values; i++) write_arg(out, PyTuple_GET_ITEM(values.get(), i));
        return make_awaitable(std::make_unique<ScriptOp>(pool_from(self), std::move(command), args[1]), q_commit);
    });
}

// 下面几个的 prefix 都是行 key 里 id 前面的部分，per_round 是一轮最多发几条 HGETALL

// hgetall_many(prefix, ids, per_round) -> [{字段名: 值}]，都是 bytes
PyObject* hgetall_many(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        check_count(nargs, 3, "hgetall_many");
        return RowsOp::awaitable(std::make_unique<HashesOp>(pool_from(self), args[0], args[1], args[2]), q_hgetall_many);
    });
}

// get_row(schema, prefix, id, as_dict) -> np.record | dict | None
PyObject* get_row(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        check_count(nargs, 4, "get_row");
        return make_awaitable(std::make_unique<RowOp>(pool_from(self), RowFormat(args[0], args[3] == Py_True), args[1], args[2]), q_get);
    });
}

// get_rows(schema, prefix, ids, per_round, as_dict) -> [np.record | dict | None]
PyObject* get_rows(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        check_count(nargs, 5, "get_rows");
        return RowsOp::awaitable(
            std::make_unique<DecodedRowsOp>(pool_from(self), RowFormat(args[0], args[4] == Py_True), args[1], args[2], args[3], false), q_get_many);
    });
}

// get_rows_array(schema, prefix, ids, per_round) -> (RowArray, [读不到的 id])
PyObject* get_rows_array(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        check_count(nargs, 4, "get_rows_array");
        return RowsOp::awaitable(std::make_unique<DecodedRowsOp>(pool_from(self), RowFormat(args[0], false), args[1], args[2], args[3], true),
                                 q_get_many_array);
    });
}

PyCFunction fast(PyObject* (*f)(PyObject*, Args, Py_ssize_t) noexcept) { return reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(f)); }

}  // namespace

PyMethodDef command_methods[] = {
    {"execute", fast(execute), METH_FASTCALL, nullptr},
    {"run_script", fast(run_script), METH_FASTCALL, nullptr},
    {"hgetall_many", fast(hgetall_many), METH_FASTCALL, nullptr},
    {"get_row", fast(get_row), METH_FASTCALL, nullptr},
    {"get_rows", fast(get_rows), METH_FASTCALL, nullptr},
    {"get_rows_array", fast(get_rows_array), METH_FASTCALL, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

void init_commands() {
    auto intern = [](const char* text) { return Ref::checked(PyUnicode_InternFromString(text)).release(); };
    q_execute = intern("Pool.execute");
    q_commit = intern("RedisBackendClient.commit_script_");
    q_get = intern("RedisBackendClient.get");
    q_get_many = intern("RedisBackendClient.get_many");
    q_get_many_array = intern("RedisBackendClient.get_many_array_");
    q_hgetall_many = intern("RedisBackendClient.hgetall_many_");
}

}  // namespace hetu
