// ctx.repo：SessionRepository（hetu/data/backend/repo.py）的 get / range / count / insert / update / upsert / delete。
// 给用户的约定写在那边的文档里，怎么做到、为什么这样做写在这里。
//
// 参数只收常见的写法。别的「拒收」，交给 SessionRepository 的 *_slow_：由它核对、报错，或者换算成这里收的条件，再调
// get_at_ / range_at_ 这几个方法回来。所以读写的规则只有这里一份。写入要报的错由这里判定，文案要翻译，在 refuse_write_ 里。
//
// 读库有两条路：客户端有内核连接池的（单机 Redis、代理）直接在上面收发；没有的（SQLite、原生集群、rediss://……）等它的三个
// Python 方法 zrange_bylex_ / hgetall_many_ / zlexcount_。
//
// 和协程一样，第一次被 await 时才开始做事，事务的状态以那一刻为准。读库期间事务可能已经结束、换了新的缓存：一次操作从头到尾拿着
// 开始时的那份（Txn），读回来的放进它，混不进新的事务。
#include "net.hpp"
#include "query.hpp"
#include "session.hpp"

#include <structmember.h>

#include <algorithm>
#include <array>
#include <memory>
#include <optional>
#include <span>
#include <unordered_map>

namespace hetu {

namespace {

std::size_t z(int i) { return static_cast<std::size_t>(i); }

// ============ 用到的 Python 名字 ============

PyObject *s_entered, *s_idmap, *s_private_idmap, *s_explicit_ids_only, *s_master_or_servant, *s_comp_cls, *s_new_row;
PyObject *s_read_pool, *s_zrange_bylex, *s_hgetall_many, *s_zlexcount;
PyObject *s_limit, *s_desc, *s_phantom_check, *s_row, *s_row_id;
// 方法自己的其余参数名，用了就拒收
PyObject* reserved_names[5];
// 忘了 await 时报的名字，是用户调的方法：SessionRepository.get 这样
PyObject *q_get, *q_get_by_id, *q_range, *q_count, *q_insert, *q_update, *q_enter, *q_exit;

Ref attr(PyObject* o, PyObject* name) { return Ref::checked(PyObject_GetAttr(o, name)); }

// 关键字参数的名字一般是驻留过的，比指针就行
bool same_name(PyObject* a, PyObject* b) { return a == b || (PyUnicode_CheckExact(a) && PyUnicode_Compare(a, b) == 0); }

using Args = PyObject* const*;

template <class... Values>
Ref call_method(PyObject* o, PyObject* name, const Values&... values) {
    PyObject* args[] = {o, values.get()...};
    return Ref::checked(PyObject_VectorcallMethod(name, args, sizeof...(values) + 1, nullptr));
}

Ref integer(std::int64_t v) { return Ref::checked(PyLong_FromLongLong(v)); }
Ref boolean(bool b) { return Ref::borrow(b ? Py_True : Py_False); }

// ============ SessionRepository 在 Python 里的部分 ============

enum Helper { kGetSlow, kGetByIdSlow, kRangeSlow, kCountSlow, kUpsertSlow, kRefuseWrite, kRefuseUpsert, kHelpers };

Ref call_python(Helper helper, PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames = nullptr) {
    static constexpr const char* names[kHelpers] = {"get_slow_", "get_by_id_slow_", "range_slow_", "count_slow_", "upsert_slow_", "refuse_write_", "refuse_upsert_"};
    static PyObject* functions[kHelpers];
    if (!functions[helper]) {
        Ref cls = import_attr("hetu.data.backend.repo", "SessionRepository");
        functions[helper] = Ref::checked(PyObject_GetAttrString(cls.get(), names[helper])).release();
    }
    const Py_ssize_t total = nargs + (kwnames ? PyTuple_GET_SIZE(kwnames) : 0);
    std::vector<PyObject*> all{self};
    all.insert(all.end(), args, args + total);
    return Ref::checked(PyObject_Vectorcall(functions[helper], all.data(), static_cast<std::size_t>(nargs + 1), kwnames));
}

// 调 refuse_write_ / refuse_upsert_，它一定会抛异常
template <class... Values>
[[noreturn]] void refuse(Helper helper, PyObject* self, const Values&... values) {
    PyObject* args[] = {values.get()...};
    call_python(helper, self, args, sizeof...(values));
    raise(PyExc_SystemError, "the refused call did not raise");
}

// ============ 客户端的 Python 方法给的回复 ============
// 换成和网络上收到的一样的元素。指针指进这些 bytes，o 活着才有效

void push_bulk(std::vector<Elem>& out, PyObject* item) {
    if (!PyBytes_Check(item)) raise(PyExc_TypeError, "expected bytes from the backend, got %s", Py_TYPE(item)->tp_name);
    out.push_back({Elem::Bulk, PyBytes_GET_SIZE(item), PyBytes_AS_STRING(item)});
}

// [bytes, …]
std::vector<Elem> bulk_list(PyObject* o) {
    if (!PyList_Check(o)) raise(PyExc_TypeError, "expected a list from the backend, got %s", Py_TYPE(o)->tp_name);
    std::vector<Elem> out;
    for (Py_ssize_t i = 0; i < PyList_GET_SIZE(o); i++) push_bulk(out, PyList_GET_ITEM(o, i));
    return out;
}

// hgetall_many_ 的第 i 行 {字段名: 文本}，没有这一行是空的
std::vector<Elem> row_pairs(PyObject* rows, std::size_t i) {
    const auto at_row = static_cast<Py_ssize_t>(i);
    PyObject* row = PyList_Check(rows) && at_row < PyList_GET_SIZE(rows) ? PyList_GET_ITEM(rows, at_row) : nullptr;
    if (!row || !PyDict_Check(row)) raise(PyExc_TypeError, "expected a list of dicts from the backend");
    std::vector<Elem> out;
    PyObject *name, *text;
    for (Py_ssize_t at = 0; PyDict_Next(row, &at, &name, &text);) {
        push_bulk(out, name);
        push_bulk(out, text);
    }
    return out;
}

// ============ core.Repo ============

struct RepoObject {
    PyObject_HEAD
    PyObject* session;  // hetu.data.backend.session.Session
    PyObject* ref;      // TableReference
    // 组件定义，第一次用到时取
    PyObject* schema_object;
    const Schema* schema;
    int id_index;
    // 这张表在哪份事务缓存里（SessionCore::serial）、在里面的位置，事务没换就不用再找。不拿着缓存：每个连接都留着最近一次
    // 调用的 ctx.repo，拿着的话空闲的连接各占一份读过的行
    std::uint64_t serial;
    Table* table;  // serial 对得上才有效
};

RepoObject* repo_of(PyObject* o) { return reinterpret_cast<RepoObject*>(o); }

// 一次操作所在的事务
struct Txn {
    Ref owner;  // core.SessionCore，拿着它另外两个才有效
    SessionCore* core = nullptr;
    Table* table = nullptr;
};

// Session 现在的事务缓存：每次事务结束、重试都会换一份
Txn current_txn(RepoObject* repo) {
    if (!repo->session || !repo->ref) raise(PyExc_RuntimeError, "the repository is not initialized");
    Ref owner = attr(repo->session, s_private_idmap);
    SessionCore& core = session_from(owner.get());
    if (repo->serial != core.serial) {
        repo->table = &core.table(repo->ref);
        repo->serial = core.serial;
    }
    return {std::move(owner), &core, repo->table};
}

Txn open_txn(RepoObject* repo) {
    Txn txn = current_txn(repo);
    // 不在 async with 里：由 Session.idmap 报错。python -O 下它不报，照常往下走
    if (attr(repo->session, s_entered).get() != Py_True) attr(repo->session, s_idmap);
    return txn;
}

const Schema& schema_of_repo(RepoObject* repo) {
    if (!repo->schema) {
        const Txn txn = current_txn(repo);
        repo->schema_object = txn.table->schema_object.new_ref();
        repo->id_index = txn.table->id_index;
        repo->schema = &txn.table->schema;
    }
    return *repo->schema;
}

// 登记观察、放入行之前都要先过 join
void observe(const Txn& txn, Observation seen) {
    txn.core->join(*txn.table);
    txn.table->add_observation(std::move(seen));
}

// 这次读的观察，还没有读到东西
Observation new_observation(Table& table, const Query& q) {
    const Index& ix = table.schema.indexes[z(q.index)];
    Observation seen;
    seen.index = q.index;
    // 索引数据所在的 zset，复合索引每组一个，同 RedisModelClient.index_zset_key_
    seen.key = table.key_prefix();
    seen.key += ":index:";
    seen.key += ix.name8;
    if (!ix.groups.empty()) {
        std::string prefix;
        table.schema.append_group_prefix(q.index, q.probe.data(), prefix);
        seen.key += ':';
        append_sortable_token(prefix, seen.key);
    }
    seen.lo = seen.query_lo = q.lo;
    seen.hi = seen.query_hi = q.hi;
    seen.point = q.point;
    if (q.point) seen.value = q.key;
    return seen;
}

// 读空了。是 unique 列的点查就登记读空记录：之后 get 这个值直接返回 None；插入这个值撞车时判竞态，而不是
// UniqueViolation，"先查没有再写"的写法才会重试。区间查询不登记：里面的值数不过来，由提交时的区间校验管。
// 带上这次读的观察：range / count 关掉 phantom_check 时不登记它，之后 get 靠这条记录返回 None 时补登记，提交时照样校验
void note_absent(Table& table, const Query& q, const Observation& seen) {
    if (!q.point || !table.schema.indexes[z(q.index)].unique) return;
    const Table::Absent* known = table.find_absent(q.index, q.key);
    if (known && known->seen) return;  // 留第一次的
    // 读到的行照抄。get 读到的全是本事务删掉、改走的行时也算读空，提交时它们还在库里：清空成"库里没有行"的话，补登记之后对不上，
    // 每次重试都一样，永远提交不了
    auto snapshot = std::make_unique<Observation>(seen);
    if (seen.ids.empty()) {
        // 库里读空。range 合并本事务的行时可能收窄过，读空记录说的却是整个点
        snapshot->lo = q.lo;
        snapshot->hi = q.hi;
    }
    snapshot->missing.clear();
    snapshot->point = true;
    snapshot->value = q.key;
    snapshot->rows_only = false;
    snapshot->count = -1;  // 数到 0 和读空是一回事，这样同一个点的读空观察都一样，只留一条
    snapshot->absent = true;
    table.mark_absent(q.index, q.key, std::move(snapshot));
}

// ============ 一次索引读 ============

// 查索引，按本事务的改动修正、截到 limit，再取缓存里没有的行。两步用同一个节点：各自随机选的话，节点间的复制进度不同，提交时
// 核对读取一致性会把这种滞后误判成竞态。
//
// 按本事务的改动修正：拿掉删掉的、改走了的行，放进 insert 的、改进区间的行（按当前值），按排序键合并。排序键就是索引里的
// member，所以区间匹配、先后和数据库完全一致。先合并出要返回哪些行，再只取其中库里的行：被本事务的行挤出 limit 的不取，观察也收到
// 看到的最后一行为止，别的事务改它们不算冲突。区间校验只针对库里的行：提交时它们没变，加上本事务自己的改动，读到的结果就还成立。
//
// 库里可能有和本事务 insert 的同 id 的行（没先读过，不知道），也要拿掉，见 Observation::replaced。它们事先数不出来，拿掉之后库里的行
// 不够 limit 了就再读一次。不能拿本事务的行凑数：后面没读到的库里的行可能排在它们前面
//
// 等回复的时候，同一事务的别的协程可能在改同一批行（asyncio.gather）。结果以读完、交回去的那一刻为准：
// - 本事务改过这个索引的，收到索引先回到 Task 里合并（resume），取行是另一趟；没改过的（绝大多数）收到索引就接着取行，只等一次；
// - 行都取回来之后，要是期间又写过这张表，再合并一次。多半还是那些行；少了的拿掉，多出来的是本事务自己的行；缺了没取过的行才从头
//   再读。少了这一步，get 读到的行被别的协程删掉时会返回 None，调用方以为没有就去插入；
// - 各行的内容也到最后（settle）才从缓存里拿：交回旧的，调用方改完 update 回去就把别人的修改盖掉了。缓存里那份和读回的版本不同也
//   用缓存的：版本号分不出新旧，提交时它的 VER 照常校验
class IndexRead {
public:
    IndexRead(std::int64_t limit, bool desc, bool own_rows) : limit_(limit), desc_(desc), own_rows_(own_rows) {}

    // 开始。返回 false：区间里不可能有行，不用上网，已经读完了
    bool begin(Table& table, const Query& q) {
        table_ = &table;
        query_ = &q;
        seen = new_observation(table, q);
        look_at_own_changes();
        start_over();
        if (!q.empty) return true;
        on_members({});
        plan();
        return false;
    }

    int send(CommandWriter& out) {
        if (merged_) {
            expect_rows();
            return fetch(out);
        }
        reading_index_ = true;
        const std::string lo = "[" + query_->lo, hi = "[" + query_->hi;
        out.begin(desc_ ? 9 : 8);
        out.arg("ZRANGE");
        out.arg(seen.key);
        out.arg(desc_ ? hi : lo);
        out.arg(desc_ ? lo : hi);
        out.arg("BYLEX");
        if (desc_) out.arg("REV");
        out.arg("LIMIT");
        out.arg("0");
        out.arg(read_limit_);
        return 1;
    }

    int on_reply(const Reply& reply, CommandWriter& out) {
        if (std::exchange(reading_index_, false)) {
            on_members(bulk_array(reply));
            if (local_) return 0;
            plan();
        } else {
            on_row(z(wanted_[received_++]), bulk_array(reply));
            if (received_ < sent_) return 0;
        }
        return fetch(out);
    }

    // 由客户端的 Python 方法代读时，这一趟接下来要等什么，空的是收齐了
    Ref ask(PyObject* client, const Ref& table_ref) {
        if (asked_ == Asked::Nothing) {
            asked_ = Asked::Index;
            const Ref lo = to_bytes("[" + query_->lo), hi = to_bytes("[" + query_->hi);
            return call_method(client, s_zrange_bylex, to_str(seen.key), desc_ ? hi : lo, desc_ ? lo : hi, boolean(desc_), integer(read_limit_));
        }
        if (asked_ == Asked::Rows || (local_ && !merged_) || wanted_.empty()) return {};
        asked_ = Asked::Rows;
        Ref ids = Ref::checked(PyList_New(0));
        for (const int i : wanted_) check(PyList_Append(ids.get(), integer(ids_[z(i)]).get()));
        return call_method(client, s_hgetall_many, table_ref, ids);
    }

    void answer(PyObject* got) {
        if (asked_ == Asked::Rows) {
            for (std::size_t i = 0; i < wanted_.size(); i++) on_row(z(wanted_[i]), row_pairs(got, i));
            return;
        }
        on_members(bulk_list(got));
        if (!local_) plan();
    }

    // 收完一趟、回到 Task 里了。返回 true：还要再读一趟，取行，或者重新查索引
    bool resume() {
        const bool merging = local_ && !merged_;  // 收到的是索引，等着合并
        if (!merging && table_->write_log().size() == written_) return false;
        look_at_own_changes();
        if (!merging) {
            if (revise()) return false;
            start_over();
            return true;
        }
        if (plan()) {
            merged_ = true;
            return !wanted_.empty();
        }
        // 翻倍地多读：要是 insert 的很多行库里都有，一次只多读一行要来回很多趟
        const std::int64_t more = 2 * replaced_or_moved_;
        read_limit_ = limit_ > INT64_MAX - more ? -1 : limit_ + more;
        asked_ = Asked::Nothing;
        return true;
    }

    // 库里这一段没有行，不管本事务的
    bool index_empty() const { return index_empty_; }

    // 读完了，在 Task 里调：读回的行放进缓存，结果留在 rows()
    void settle(const Txn& txn) {
        if (bad_row_) raise_object(std::move(bad_row_));
        Table& table = *txn.table;
        if (!last_.empty()) shrink(std::move(last_));
        set_replaced_aside(table);
        const std::size_t size = table.schema.row_size;
        for (std::size_t i = 0; i < ids_.size(); i++) {
            const int e = table.find(ids_[i]);
            if (e < 0 && !fetched_[i]) continue;  // 取的时候已经没了
            const char* const row = e >= 0 ? table.current(e) : slot(i);
            if (row != slot(count_)) std::memcpy(slot(count_), row, size);
            fetched_[count_++] = e < 0;
        }
        fetched_.resize(count_);
        const auto fresh = static_cast<std::size_t>(std::ranges::count(fetched_, 1));
        if (!fresh) return;
        txn.core->join(table);
        if (fresh == count_) return table.add_clean(rows_.data(), count_);
        std::vector<char> picked;
        picked.reserve(fresh * size);
        for (std::size_t i = 0; i < count_; i++) {
            if (fetched_[i]) picked.insert(picked.end(), slot(i), slot(i) + size);
        }
        table.add_clean(picked.data(), fresh);
    }

    // 结果，挨着放
    const char* rows() const { return rows_.data(); }
    std::size_t count() const { return count_; }

    Observation seen;

    int traverse(visitproc visit, void* arg) const { return visit_ref(bad_row_, visit, arg); }

private:
    // 本事务删掉、改走的行不超过这么多时全算进多读的行数，不细算哪些原值在区间里：在 master 上多读十几个索引项约 0.6 µs。
    // 多了才细算，免得删了几千行之后每次 range 都多读几千项
    static constexpr std::size_t kCountAllMovedUpTo = 16;
    // 一轮最多发几条 HGETALL，同 RedisBackendClient.RANGE_PIPELINE_CHUNK
    static constexpr std::size_t kRowsPerRound = 1000;

    // 本事务到现在为止在这个索引上的改动
    void look_at_own_changes() {
        written_ = table_->write_log().size();
        local_ = table_->local_index(query_->index);
        if (local_ && !local_->placed() && !local_->moved() && !local_->inserted()) local_ = nullptr;  // 写过这张表，但没碰这个索引
    }

    // 从查索引开始
    void start_over() {
        merged_ = false;
        asked_ = Asked::Nothing;
        read_limit_ = limit_;
        if (!local_ || limit_ <= 0 || !local_->moved()) return;
        // 本事务删掉、改走的行在库的索引里还占着原来的位置，在区间里的有几行就多读几行，剩下的才够 limit 行
        const std::size_t moved = local_->moved() <= kCountAllMovedUpTo ? local_->moved() : local_->moved_between(query_->lo, query_->hi);
        const auto more = static_cast<std::int64_t>(moved);
        read_limit_ = limit_ > INT64_MAX - more ? -1 : limit_ + more;
    }

    // 收到了索引里的各项。命令没发完就断线的会从头再来一遍，所以这里和 expect_rows 里每样都是重新填
    void on_members(std::span<const Elem> members) {
        truncated_ = read_limit_ > 0 && static_cast<std::int64_t>(members.size()) == read_limit_;
        index_empty_ = members.empty();
        seen.lo = query_->lo;
        seen.hi = query_->hi;
        seen.members.truncate(0);
        seen.ids.clear();
        seen.ids.reserve(members.size());
        for (const Elem& m : members) {
            seen.ids.push_back(member_row_id(m.view()));
            seen.members.push_back(m.view());
        }
        if (truncated_) (desc_ ? seen.lo : seen.hi) = members.back().view();
    }

    // 结果里该有的行
    struct Merged {
        std::vector<std::int64_t> ids;
        std::string last;  // 截到了 limit 的，是最后一行的排序键
    };

    // 定下结果是哪些行、要去取哪些。返回 false：库里的行读得不够
    bool plan() {
        if (!local_ && read_limit_ == limit_) {
            ids_ = seen.ids;
            last_.clear();
        } else if (std::optional<Merged> merged = merge()) {
            ids_ = std::move(merged->ids);
            last_ = std::move(merged->last);
        } else {
            return false;
        }
        rows_.resize(ids_.size() * table_->schema.row_size);
        wanted_.clear();
        for (std::size_t i = 0; i < ids_.size(); i++) {
            if (table_->find(ids_[i]) < 0) wanted_.push_back(static_cast<int>(i));
        }
        expect_rows();
        return true;
    }

    void expect_rows() {
        fetched_.assign(ids_.size(), false);
        seen.missing.clear();
        sent_ = received_ = 0;
        bad_row_.reset();
    }

    // 拿掉本事务删掉、改走、顶替了的，放进落在区间里的本事务的行，截到 limit。空的：库里的行读得不够
    std::optional<Merged> merge() {
        struct Item {
            std::string_view key;
            std::int64_t id;
        };
        std::vector<Item> merged;
        for (std::size_t i = 0; i < seen.ids.size(); i++) {
            if (!local_ || !local_->gone(seen.ids[i])) merged.push_back({seen.members[i], seen.ids[i]});
        }
        replaced_or_moved_ = static_cast<std::int64_t>(seen.ids.size() - merged.size());
        if (truncated_ && static_cast<std::int64_t>(merged.size()) < limit_) return {};
        if (own_rows_ && local_ && local_->placed()) {
            const auto from_index = static_cast<std::ptrdiff_t>(merged.size());
            for (const int i : local_->placed_between(query_->lo, query_->hi)) merged.push_back({local_->sort_key(i).bytes, local_->sort_key(i).id});
            const auto before = [this](const Item& a, const Item& b) { return desc_ ? a.key > b.key : a.key < b.key; };
            if (desc_) std::reverse(merged.begin() + from_index, merged.end());
            std::inplace_merge(merged.begin(), merged.begin() + from_index, merged.end(), before);
        }
        Merged out;
        if (limit_ > 0 && static_cast<std::uint64_t>(limit_) <= merged.size()) {
            merged.resize(static_cast<std::size_t>(limit_));
            out.last = merged.back().key;
        }
        out.ids.reserve(merged.size());
        for (const Item& item : merged) out.ids.push_back(item.id);
        return out;
    }

    // 行都取回来了，按本事务现在的改动再合并一次。返回 false：有的行没取过，得从头再读
    bool revise() {
        std::optional<Merged> now = merge();
        if (!now) return false;
        // 取过的行在原来的结果里的位置。取的时候已经没了的也算取过，见 Observation::missing
        std::unordered_map<std::int64_t, std::size_t> asked;
        for (const int i : wanted_) asked.emplace(ids_[z(i)], z(i));
        const std::size_t size = table_->schema.row_size;
        std::vector<char> rows(now->ids.size() * size), fetched(now->ids.size());
        for (std::size_t i = 0; i < now->ids.size(); i++) {
            if (const auto old = asked.find(now->ids[i]); old != asked.end()) {
                fetched[i] = fetched_[old->second];
                std::memcpy(rows.data() + i * size, slot(old->second), size);
            } else if (table_->find(now->ids[i]) < 0) {
                // 多半是原来排在 limit 后面的。也可能 id 就在原来的结果里，那时是本事务 insert 的行，现在撤掉了，轮到库里同 id 的
                return false;
            }
        }
        ids_ = std::move(now->ids);
        last_ = std::move(now->last);
        rows_ = std::move(rows);
        fetched_ = std::move(fetched);
        return true;
    }

    // 见 Observation::replaced
    void set_replaced_aside(const Table& table) {
        if (table.write_log().empty()) return;
        const auto replaced = [&](std::int64_t id) {
            const int e = table.find(id);
            return e >= 0 && !table.clean(e);
        };
        if (std::ranges::none_of(seen.ids, replaced)) return;
        std::vector<std::int64_t> ids;
        KeyList members;
        for (std::size_t i = 0; i < seen.ids.size(); i++) {
            if (replaced(seen.ids[i])) {
                seen.replaced.push_back(seen.ids[i]);
            } else {
                ids.push_back(seen.ids[i]);
                members.push_back(seen.members[i]);
            }
        }
        seen.ids = std::move(ids);
        seen.members = std::move(members);
    }

    // 观察收到看到的最后一行为止，和库里直接读到 limit 行时一样
    void shrink(std::string last) {
        std::size_t keep = 0;
        if (desc_) {
            if (last <= seen.lo) return;
            while (keep < seen.ids.size() && seen.members[keep] >= last) keep++;
            seen.lo = std::move(last);
        } else {
            if (last >= seen.hi) return;
            while (keep < seen.ids.size() && seen.members[keep] <= last) keep++;
            seen.hi = std::move(last);
        }
        seen.ids.resize(keep);
        seen.members.truncate(keep);
    }

    int fetch(CommandWriter& out) {
        const std::size_t to = std::min(wanted_.size(), sent_ + kRowsPerRound);
        const auto more = static_cast<int>(to - sent_);
        if (!more) return 0;
        const std::string prefix = table_->key_prefix() + ":id:";
        for (; sent_ < to; sent_++) {
            out.begin(2);
            out.arg("HGETALL");
            out.key(prefix, ids_[z(wanted_[sent_])]);
        }
        return more;
    }

    void on_row(std::size_t i, std::span<const Elem> pairs) {
        if (pairs.empty()) {
            // 查索引之后被删掉了。记进观察，提交时直接判竞态
            seen.missing.push_back(ids_[i]);
            return;
        }
        if (bad_row_) return;
        try {
            table_->schema.decode_row(pairs.data(), pairs.size(), slot(i));
            fetched_[i] = true;
        } catch (const PyError&) {
            bad_row_ = take_error();  // 先收完：别的行是服务器报错的话，报的是那个
        }
    }

    char* slot(std::size_t i) { return rows_.data() + i * table_->schema.row_size; }

    const std::int64_t limit_;
    const bool desc_;
    const bool own_rows_;  // 点查的 get 自己在缓存里找，不用放进本事务的行

    // 这几个归 Txn、操作所有
    Table* table_ = nullptr;
    const Query* query_ = nullptr;
    LocalIndex* local_ = nullptr;
    std::size_t written_ = 0;  // 看 local_ 的时候，这张表写过几次

    enum class Asked : std::uint8_t { Nothing, Index, Rows };  // 由 Python 代读时，问到哪了

    std::int64_t read_limit_ = 0;
    Asked asked_ = Asked::Nothing;
    bool reading_index_ = false;
    bool index_empty_ = false;
    bool truncated_ = false;  // 读到了 read_limit_ 行，后面可能还有
    std::int64_t replaced_or_moved_ = 0;  // 合并时拿掉了几行
    bool merged_ = false;  // 合并过了，之后上网只取行
    std::string last_;     // 见 Merged::last
    // 结果里的各行：id、内容、是不是刚从库里读到的。解码直接写进最后的位置
    std::vector<std::int64_t> ids_;
    std::vector<char> rows_;
    std::vector<char> fetched_;
    std::size_t count_ = 0;    // 最后剩下几行
    std::vector<int> wanted_;  // 要去库里取的是第几行
    std::size_t sent_ = 0, received_ = 0;
    Ref bad_row_;  // 解码失败的异常
};

// ============ 读 ============

class ReadOp : public NetOp {
public:
    int traverse(visitproc visit, void* arg) override {
        if (int r = NetOp::traverse(visit, arg)) return r;
        if (int r = visit_ref(repo_, visit, arg)) return r;
        if (int r = visit_ref(client_, visit, arg)) return r;
        return visit_ref(txn_.owner, visit, arg);
    }

protected:
    explicit ReadOp(RepoObject* repo) : schema_(schema_of_repo(repo)), repo_(Ref::borrow(reinterpret_cast<PyObject*>(repo))) {}

    RepoObject* repo() const { return repo_of(repo_.get()); }
    Table& table() const { return *txn_.table; }

    // 选一个节点读。它没有内核连接池的话，不调 use()，由它的 Python 方法代读
    bool go_online() {
        client_ = attr(repo()->session, s_master_or_servant);
        Ref pool = call_method(client_.get(), s_read_pool);
        if (pool.get() != Py_None) use(pool_from(pool.get()));
        return true;
    }

    const Schema& schema_;  // 归组件类所有
    Ref repo_;
    Ref client_;
    Txn txn_;
};

// upsert 查完了。found 是查到的那一行，没有是 nullptr。返回交给用户改的行
Ref enter_upsert(PyObject* upsert, const char* found);

// 读一行：get，或者 upsert 的查询
class PointOp : public ReadOp {
public:
    int traverse(visitproc visit, void* arg) override {
        if (int r = ReadOp::traverse(visit, arg)) return r;
        return visit_ref(upsert_, visit, arg);
    }

protected:
    PointOp(RepoObject* repo, PyObject* upsert) : ReadOp(repo), upsert_(Ref::borrow(upsert)) {}

    // 查到的那一行，没有是 nullptr。指进缓存或者读回来的内容里，用完之前不要再动缓存
    virtual const char* settle() = 0;

private:
    Ref value() override {
        const char* row = settle();
        if (upsert_) return enter_upsert(upsert_.get(), row);
        return row ? schema_.make_record(row) : Ref::borrow(Py_None);
    }

    Ref upsert_;  // 空的就是 get
};

// 按 id 读一行：缓存（含本事务新 insert 的）→ 读空记录 → 库。读空登记读空记录，提交时确认它仍然不存在
class GetByIdOp : public PointOp {
public:
    GetByIdOp(RepoObject* repo, std::int64_t id, PyObject* upsert = nullptr) : PointOp(repo, upsert), id_(id) {}

private:
    bool prepare() override {
        txn_ = open_txn(repo());
        return !known() && go_online();
    }
    int send(CommandWriter& out) override {
        out.begin(2);
        out.arg("HGETALL");
        out.key(table().key_prefix() + ":id:", id_);
        return 1;
    }
    int on_reply(const Reply& reply, CommandWriter&) override {
        on_row(bulk_array(reply));
        return 0;
    }
    Ref ask() override {
        if (std::exchange(asked_, true)) return {};
        return call_method(client_.get(), s_hgetall_many, table().ref, Ref::checked(PyTuple_Pack(1, integer(id_).get())));
    }
    void answer(Ref got) override { on_row(row_pairs(got.get(), 0)); }

    void on_row(std::span<const Elem> pairs) {
        if (pairs.empty()) return;
        fetched_.resize(schema_.row_size);
        schema_.decode_row(pairs.data(), pairs.size(), fetched_.data());
    }
    const char* settle() override {
        // 读库期间，同一事务的别的协程可能已经读到、改了这一行：以本事务里已有的为准，和顺序执行时后一个读命中缓存一样
        if (const auto row = known()) return *row;
        if (fetched_.empty()) {
            table().mark_absent_id(id_);
            return nullptr;
        }
        txn_.core->join(table());
        table().add_clean(fetched_.data(), 1);
        return fetched_.data();
    }

    // 本事务里已有的答案，没有答案是 nullopt。本事务删掉的行算没有
    std::optional<const char*> known() {
        Table& t = table();
        if (const int e = t.find(id_); e >= 0) return t.entry(e).state == RowState::Delete ? nullptr : t.current(e);
        if (!t.observed_absent_id(id_)) return std::nullopt;
        // 可能是 range 的 id 点查登记的。这次是按 id 读到的 None，提交时同样要确认它仍然不存在
        t.mark_absent_id(id_);
        return nullptr;
    }

    const std::int64_t id_;
    bool asked_ = false;
    std::vector<char> fetched_;
};

// 按别的索引读一行。先在缓存里找（含本事务新 insert 的，所以要先于读空记录），再看是不是读空过，都没有才读库
class GetByIndexOp : public PointOp {
public:
    GetByIndexOp(RepoObject* repo, Query q) : PointOp(repo, nullptr), own_(std::move(q)), q_(own_), read_(1, false, !q_.point) {}
    // upsert 的查询条件就用它自己的那份
    GetByIndexOp(RepoObject* repo, PyObject* upsert, const Query& q) : PointOp(repo, upsert), q_(q), read_(1, false, !q_.point) {}

    int traverse(visitproc visit, void* arg) override {
        if (int r = PointOp::traverse(visit, arg)) return r;
        return read_.traverse(visit, arg);
    }

private:
    bool prepare() override {
        txn_ = open_txn(repo());
        // 不是点查的有两种，和区间一样去读：查 NaN，它和谁都不等，在缓存里按值找不到；查的值放不进列里（1.5 查整数列、超过列宽的
        // 字符串），没有行会等于它，读到的是空的
        if (q_.point && (in_cache() || known_absent())) return false;
        return read_.begin(table(), q_) && go_online();
    }
    bool in_cache() {
        Table& t = table();
        const bool commit_seq = schema_.indexes[z(q_.index)].commit_seq;
        for (const int r : t.match(q_.index, q_.probe.data())) {
            // 提交序号列：本事务 insert 的行还没有号，不在这个索引上
            if (commit_seq && !t.clean(t.entry_of(r))) continue;
            cached_ = r;
            return true;
        }
        return false;
    }
    bool known_absent() {
        if (!schema_.indexes[z(q_.index)].unique) return false;
        const Table::Absent* absent = table().find_absent(q_.index, q_.key);
        if (!absent || !absent->seen) return false;
        // 读空过。那次读可能关掉了 phantom_check、没有登记观察，这里靠它返回 None，要补上
        observe(txn_, *absent->seen);
        absent_ = true;
        return true;
    }
    bool more() override { return read_.resume(); }
    int send(CommandWriter& out) override { return read_.send(out); }
    int on_reply(const Reply& reply, CommandWriter& out) override { return read_.on_reply(reply, out); }
    Ref ask() override { return read_.ask(client_.get(), table().ref); }
    void answer(Ref got) override { read_.answer(got.get()); }

    const char* settle() override {
        if (absent_) return nullptr;
        if (cached_ >= 0) return table().row_data(cached_);
        read_.settle(txn_);
        const bool found = read_.count() > 0;
        // 没读到的在缓存里再找一遍：读的时候，同一事务的别的协程可能插入、读进来了一行
        if (!found && q_.point && in_cache()) return table().row_data(cached_);
        // 读到的都是本事务删掉、改走了的行时也是读空
        if (!found) note_absent(table(), q_, read_.seen);
        // 命中只保护返回的这一行（get 的约定是"返回一行匹配的"），不校验有没有同值的新行排到它前面，省一次区间校验；
        // 读空要校验这个值上仍然没有别的行
        read_.seen.rows_only = found;
        observe(txn_, std::move(read_.seen));
        return found ? read_.rows() : nullptr;
    }

    const Query own_;
    const Query& q_;
    IndexRead read_;
    int cached_ = -1;  // 缓存里就有，是第几行
    bool absent_ = false;
};

struct RangeArgs {
    Query q;
    std::int64_t limit = 10;
    bool desc = false;
    bool phantom_check = true;
};

class RangeOp : public ReadOp {
public:
    RangeOp(RepoObject* repo, RangeArgs args) : ReadOp(repo), args_(std::move(args)), read_(args_.limit, args_.desc, true) {}

    int traverse(visitproc visit, void* arg) override {
        if (int r = ReadOp::traverse(visit, arg)) return r;
        return read_.traverse(visit, arg);
    }

private:
    bool prepare() override {
        txn_ = open_txn(repo());
        if (hit()) return false;
        return read_.begin(table(), args_.q) && go_online();
    }
    bool more() override { return read_.resume(); }
    int send(CommandWriter& out) override { return read_.send(out); }
    int on_reply(const Reply& reply, CommandWriter& out) override { return read_.on_reply(reply, out); }
    Ref ask() override { return read_.ask(client_.get(), table().ref); }
    void answer(Ref got) override { read_.answer(got.get()); }

    Ref value() override {
        if (!hit_.empty()) return schema_.make_rows(hit_.data(), hit_.size() / schema_.row_size);
        read_.settle(txn_);
        if (read_.index_empty()) note_absent(table(), args_.q, read_.seen);
        if (args_.phantom_check) observe(txn_, std::move(read_.seen));
        return schema_.make_rows(read_.rows(), read_.count());
    }

    // 点查 unique 列，本事务从库里读过、这一列没改过的行就是结果，不用读库。提交时这一行的 VER 加 unique 检查保证它仍是
    // 这个值上唯一的一行，不用登记区间观察。本事务写成这个值的行（insert 的、update 改成这个值的）不算：提交前它可能又
    // 离开这个值，库里也可能本来就有同值的行，要去读。
    // 命中了两行，只会是先后读进来、中间被别的事务改过，提交时 VER 会判竞态
    bool hit() {
        Table& t = table();
        const Query& q = args_.q;
        if (!q.point || !schema_.indexes[z(q.index)].unique || !t.has_rows()) return false;
        const std::vector<int> rows = t.match(q.index, q.probe.data());
        for (const int r : rows) {
            const char* clean = t.clean(t.entry_of(r));
            if (!clean || !t.same_value(q.index, clean, q.probe.data())) return false;
        }
        std::size_t n = rows.size();
        if (args_.limit > 0) n = std::min(n, static_cast<std::size_t>(args_.limit));
        for (std::size_t i = 0; i < n; i++) hit_.insert(hit_.end(), t.row_data(rows[i]), t.row_data(rows[i]) + schema_.row_size);
        return n > 0;
    }

    const RangeArgs args_;
    IndexRead read_;
    std::vector<char> hit_;
};

// 数区间里有几行：库里的数 - 本事务删掉、改走的行里原值在区间里的 + insert、改进来的行里当前值在区间里的。读库之后再算，读库
// 期间同一事务别的协程的写入也算上。insert 的 id 库里已经有了的，两行都会数到：没有读行，认不出来；这样的 insert 提交时报主键冲突
class CountOp : public ReadOp {
public:
    CountOp(RepoObject* repo, RangeArgs args) : ReadOp(repo), args_(std::move(args)) {}

private:
    bool prepare() override {
        txn_ = open_txn(repo());
        seen_ = new_observation(table(), args_.q);
        return !args_.q.empty && go_online();
    }
    int send(CommandWriter& out) override {
        out.command("ZLEXCOUNT", seen_.key, "[" + seen_.lo, "[" + seen_.hi);
        return 1;
    }
    int on_reply(const Reply& reply, CommandWriter&) override {
        if (reply[0].type != Elem::Int) raise(PyExc_TypeError, "ZLEXCOUNT did not return an integer");
        seen_.count = reply[0].n;
        return 0;
    }
    Ref ask() override {
        if (std::exchange(asked_, true)) return {};
        return call_method(client_.get(), s_zlexcount, to_str(seen_.key), to_bytes("[" + seen_.lo), to_bytes("[" + seen_.hi));
    }
    void answer(Ref got) override {
        seen_.count = PyLong_AsLongLong(got.get());
        if (seen_.count == -1 && PyErr_Occurred()) throw PyError{};
    }
    Ref value() override {
        Table& t = table();
        const Query& q = args_.q;
        if (args_.q.empty) seen_.count = 0;
        if (seen_.count == 0) note_absent(t, q, seen_);
        // 只保证数目、不保证是哪些行，不参与 unique 点查的豁免
        seen_.point = false;
        seen_.value.clear();
        std::int64_t result = seen_.count;
        if (LocalIndex* local = t.local_index(q.index); local && (local->placed() || local->moved())) {
            if (local->moved()) result -= static_cast<std::int64_t>(local->moved_between(q.lo, q.hi));
            if (local->placed()) result += static_cast<std::int64_t>(local->placed_between(q.lo, q.hi).size());
            // 删改的行按缓存里的原值减。缓存里的行读自较新的节点、这次读的副本落后（还没有这一行，或者还不在区间里）时会
            // 少算，极端时是负数，不往外交。phantom_check 时提交能发现：删改的行有 VER，CNT 再确认库里的数没变，两者都对上，
            // 提交那一刻的结果就是返回的数
            result = std::max<std::int64_t>(0, result);
        }
        if (args_.phantom_check) observe(txn_, std::move(seen_));
        return Ref::checked(PyLong_FromLongLong(result));
    }

    const RangeArgs args_;
    bool asked_ = false;
    Observation seen_;
};

// ============ 写 ============

// 写入只进缓存，不上网：unique 只和本事务里的行比，和库里的冲突由提交脚本判定。

// 不能写的原因，refuse_write_ 按它报错
struct Refusal {
    const char* why = nullptr;  // 空的是可以写
    int index = -1;             // 和本事务里的哪个 unique 索引撞了
};

// 一行的数据。是数组时返回空（常见的错：把 range 的结果整个传进来），不是这个组件的行抛异常
const char* row_of(const Schema& schema, PyObject* row) {
    if (PyArray_Check(row) && PyArray_NDIM(reinterpret_cast<PyArrayObject*>(row)) != 0) return nullptr;
    return schema.record_data(row);
}

std::int64_t seq_number(const Schema& schema, const char* row) {
    std::int64_t n;
    std::memcpy(&n, row + schema.fields[z(schema.indexes[z(schema.seq_index)].field)].offset, sizeof n);
    return n;
}

Refusal insert_row(RepoObject* repo, PyObject* row) {
    const Schema& schema = schema_of_repo(repo);
    const char* data = row_of(schema, row);
    if (!data) return {"array"};
    if (schema.row_version(data) != 0) return {"version"};
    if (schema.seq_index >= 0 && seq_number(schema, data) != 0) return {"seq"};
    const std::int64_t id = schema.row_id(data);
    const Txn txn = open_txn(repo);
    Table& t = *txn.table;
    if (id == 0 && attr(repo->session, s_explicit_ids_only).get() != Py_False) return {"id"};
    // 删掉的行不能用同一个 id 再 insert：放行的话缓存里会有两行同 id，事务内按 id 读到的是删掉的旧行，提交时也不会先删
    // 再插，只会报主键冲突
    if (const int e = t.find(id); e >= 0) return {t.entry(e).state == RowState::Delete ? "deleted" : "exists"};
    if (const int index = t.unique_conflict(data, nullptr); index >= 0) return {"unique", index};
    txn.core->join(t);
    t.add_insert(data);
    return {};
}

Refusal update_row(RepoObject* repo, PyObject* row) {
    const Schema& schema = schema_of_repo(repo);
    const Txn txn = open_txn(repo);
    const char* data = row_of(schema, row);
    if (!data) return {"array"};
    Table& t = *txn.table;
    const int e = t.find(schema.row_id(data));
    if (e < 0 || t.entry(e).state == RowState::Delete) return {"missing"};
    const char* old = t.current(e);
    bool changed = false;
    for (int f = 0; f < static_cast<int>(schema.fields.size()); f++) {
        if (!schema.field_changed(f, data, old)) continue;
        if (f == schema.version_field) return {"version"};
        changed = true;
    }
    if (!changed) return {"unchanged"};
    if (schema.seq_index >= 0) {
        const Index& ix = schema.indexes[z(schema.seq_index)];
        if (schema.field_changed(ix.field, data, old)) return {"seq"};
        // 有号的行不能换组：搬到别的组会和那一组的号重复。和库里的值比，不和缓存比：本事务 insert 的行没有数据库态，号在
        // 提交时按最终的组发；库里的号 <= 0 是没有号的历史行，可以换
        const char* stored = t.clean(e);
        const auto moved = [&](int g) { return schema.field_changed(g, data, stored); };
        if (stored && seq_number(schema, stored) > 0 && std::ranges::any_of(ix.groups, moved)) return {"seq group"};
    }
    if (const int index = t.unique_conflict(data, old); index >= 0) return {"unique", index};
    t.update(e, data);
    return {};
}

void write_row(PyObject* repo, PyObject* row, bool insert) {
    const Refusal no = insert ? insert_row(repo_of(repo), row) : update_row(repo_of(repo), row);
    if (!no.why) return;
    const Ref index = no.index < 0 ? Ref::borrow(Py_None) : schema_of_repo(repo_of(repo)).indexes[z(no.index)].name;
    refuse(kRefuseWrite, repo, boolean(insert), to_str(no.why), Ref::borrow(row), index);
}

class WriteOp : public Op {
public:
    WriteOp(PyObject* repo, PyObject* row, bool insert) : repo_(Ref::borrow(repo)), row_(Ref::borrow(row)), insert_(insert) {}

    bool start() override {
        write_row(repo_.get(), row_.get(), insert_);
        return true;
    }
    Ref result() override { return Ref::borrow(Py_None); }
    int traverse(visitproc visit, void* arg) override {
        if (int r = visit_ref(repo_, visit, arg)) return r;
        return visit_ref(row_, visit, arg);
    }

private:
    Ref repo_, row_;
    const bool insert_;
};

// ============ upsert ============

struct Upsert {
    Ref repo;
    // 锚定的值：主键，或者别的 unique 索引
    bool by_id;
    std::int64_t id = 0;
    Query q;
    Ref anchor;  // 用户给的原样，报错用
    // 查完之后才有
    Ref row;
    bool insert = false;
    std::string clean;  // 查到的原样，用来判断改没改
};

struct UpsertObject {
    PyObject_HEAD
    Upsert* impl;
};

PyTypeObject* upsert_type;

Upsert& upsert_of(PyObject* o) { return *reinterpret_cast<UpsertObject*>(o)->impl; }

Ref enter_upsert(PyObject* object, const char* found) {
    Upsert& u = upsert_of(object);
    const Schema& schema = schema_of_repo(repo_of(u.repo.get()));
    u.insert = !found;
    if (found) {
        u.clean.assign(found, schema.row_size);
        u.row = schema.make_record(found);
        return u.row;
    }
    const RepoObject* repo = repo_of(u.repo.get());
    Ref comp_cls = attr(repo->ref, s_comp_cls);
    if (u.by_id) {
        // 新行直接用锚定的值做 id，不发雪花号，也就不依赖 SnowflakeID 初始化
        u.row = call_method(comp_cls.get(), s_new_row, integer(u.id));
        return u.row;
    }
    const Index& ix = schema.indexes[z(u.q.index)];
    // 不能新建的：这个 Session 不发雪花号；或者锚定的值放不进列里，存进去就不是它了，之后拿它永远查不到这一行，下次又读空、
    // 去插入，撞上这一行
    if (!u.q.point || attr(repo->session, s_explicit_ids_only).get() != Py_False) refuse(kRefuseUpsert, u.repo.get(), ix.name, u.anchor);
    u.row = call_method(comp_cls.get(), s_new_row);
    char* data = const_cast<char*>(schema.record_data(u.row.get()));
    const auto fill = [&](int field) {
        const Field& f = schema.fields[z(field)];
        std::memcpy(data + f.offset, u.q.probe.data() + f.offset, f.size);
    };
    fill(ix.field);
    for (const int g : ix.groups) fill(g);
    return u.row;
}

// 写回去。锚定的值读空过、登记了读空记录：提交前被别的事务插入的话判 RaceCondition，重试后查得到，转为更新；别的 unique 列冲突
// 仍是 UniqueViolation。没改过的行不更新，提交时按只读过校验版本
class ExitOp : public Op {
public:
    explicit ExitOp(PyObject* upsert) : upsert_(Ref::borrow(upsert)) {}

    bool start() override {
        const Upsert& u = upsert_of(upsert_.get());
        if (!u.row) raise(PyExc_RuntimeError, "the upsert was not entered");
        if (u.insert || changed(u)) write_row(u.repo.get(), u.row.get(), u.insert);
        return true;
    }
    Ref result() override { return Ref::borrow(Py_None); }
    int traverse(visitproc visit, void* arg) override { return visit_ref(upsert_, visit, arg); }

private:
    static bool changed(const Upsert& u) {
        const Schema& schema = schema_of_repo(repo_of(u.repo.get()));
        const char* row = schema.record_data(u.row.get());
        for (int f = 0; f < static_cast<int>(schema.fields.size()); f++) {
            if (schema.field_changed(f, row, u.clean.data())) return true;
        }
        return false;
    }

    Ref upsert_;
};

PyObject* upsert_enter(PyObject* self, PyObject*) noexcept {
    return guarded([&] {
        const Upsert& u = upsert_of(self);
        RepoObject* repo = repo_of(u.repo.get());
        std::unique_ptr<Op> op;
        if (u.by_id) op = std::make_unique<GetByIdOp>(repo, u.id, self);
        else op = std::make_unique<GetByIndexOp>(repo, self, u.q);
        return make_awaitable(std::move(op), q_enter);
    });
}

PyObject* upsert_exit(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        if (nargs != 3) raise(PyExc_TypeError, "__aexit__() takes 3 arguments, got %zd", nargs);
        if (args[0] != Py_None) return make_ready(Ref::borrow(Py_None), q_exit);
        return make_awaitable(std::make_unique<ExitOp>(self), q_exit);
    });
}

// 查完之前都是 None
PyObject* upsert_insert(PyObject* self, void*) {
    const Upsert& u = upsert_of(self);
    return Py_NewRef(!u.row ? Py_None : u.insert ? Py_True : Py_False);
}

PyObject* upsert_row_data(PyObject* self, void*) {
    const Upsert& u = upsert_of(self);
    return Py_NewRef(u.row ? u.row.get() : Py_None);
}

PyObject* upsert_clean_data(PyObject* self, void*) noexcept {
    return guarded([&] {
        const Upsert& u = upsert_of(self);
        return !u.row || u.insert ? Ref::borrow(Py_None) : schema_of_repo(repo_of(u.repo.get())).make_record(u.clean.data());
    });
}

PyObject* upsert_repo(PyObject* self, void*) { return upsert_of(self).repo.new_ref(); }

int upsert_traverse(PyObject* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(self));
    const Upsert* u = reinterpret_cast<UpsertObject*>(self)->impl;
    if (!u) return 0;
    if (int r = visit_ref(u->repo, visit, arg)) return r;
    if (int r = visit_ref(u->anchor, visit, arg)) return r;
    return visit_ref(u->row, visit, arg);
}

int upsert_clear(PyObject* self) {
    if (Upsert* u = reinterpret_cast<UpsertObject*>(self)->impl) u->row.reset();
    return 0;
}

void upsert_dealloc(PyObject* self) {
    PyObject_GC_UnTrack(self);
    delete reinterpret_cast<UpsertObject*>(self)->impl;
    PyTypeObject* type = Py_TYPE(self);
    type->tp_free(self);
    Py_DECREF(type);
}

// ============ 参数 ============

// 去掉方法自己的参数之后，剩下的关键字
struct Kwargs {
    std::array<PyObject*, 8> names{}, values{};
    int n = 0;

    bool add(PyObject* name, PyObject* value) {
        if (z(n) == names.size()) return false;
        names[z(n)] = name;
        values[z(n)] = value;
        n++;
        return true;
    }
    PyObject* find(PyObject* name) const {
        for (int i = 0; i < n; i++) {
            if (same_name(names[z(i)], name)) return values[z(i)];
        }
        return nullptr;
    }
};

bool is_reserved(PyObject* name) {
    return std::ranges::any_of(reserved_names, [&](PyObject* r) { return same_name(name, r); });
}

// int 或者 numpy 的整数，放得进 int64
bool plain_int(PyObject* o, std::int64_t& out) {
    if (!PyLong_Check(o)) {
        if (!PyArray_IsScalar(o, Integer)) return false;
        Ref number = Ref::steal(PyNumber_Index(o));
        if (number) return plain_int(number.get(), out);
        PyErr_Clear();  // timedelta64 也算 np.integer
        return false;
    }
    int overflow;
    out = PyLong_AsLongLongAndOverflow(o, &overflow);
    return !overflow;
}

bool plain_bool(PyObject* o, bool& out) {
    out = o == Py_True;
    return PyBool_Check(o);
}

// 除了本字段（有的话），其余的关键字要正好是 q.index 的全部分组列
bool put_groups(const Schema& schema, const Kwargs& kw, bool has_field, Query& q) {
    const Index& ix = schema.indexes[z(q.index)];
    if (z(kw.n) != ix.groups.size() + (has_field ? 1 : 0)) return false;
    return std::ranges::all_of(ix.groups, [&](int g) {
        PyObject* value = kw.find(schema.fields[z(g)].name.get());
        return value && put_group_value(schema, g, value, q);
    });
}

// get / upsert 的 字段=值：是哪个索引。给出的字段要正好是它的本字段和全部分组列，对不上，或者对上了几个，都是 -1
int point_index(const Schema& schema, const Kwargs& kw, bool unique_only) {
    int found = -1;
    for (int i = 0; i < kw.n; i++) {
        const int index = schema.find_index(kw.names[z(i)]);
        if (index < 0) continue;
        const Index& ix = schema.indexes[z(index)];
        const auto given = [&](int g) { return kw.find(schema.fields[z(g)].name.get()) != nullptr; };
        if ((unique_only && !ix.unique) || ix.groups.size() + 1 != z(kw.n) || !std::ranges::all_of(ix.groups, given)) continue;
        if (found >= 0) return -1;
        found = index;
    }
    return found;
}

// 点查的条件：按主键，或者按别的索引
struct Point {
    bool by_id = false;
    std::int64_t id = 0;
    Query q;
};

bool parse_point(RepoObject* repo, const Kwargs& kw, PyObject* name, PyObject* value, bool unique_only, Point& out) {
    const Schema& schema = schema_of_repo(repo);
    const bool has_field = !name;
    int index;
    if (name) {
        index = PyUnicode_Check(name) ? schema.find_index(name) : -1;
    } else {
        index = point_index(schema, kw, unique_only);
        if (index >= 0) value = kw.find(schema.indexes[z(index)].name.get());
    }
    if (index < 0) return false;
    if (index == repo->id_index) {
        out.by_id = true;
        return kw.n == (has_field ? 1 : 0) && plain_int(value, out.id);
    }
    reset_query(schema, index, out.q);
    return put_groups(schema, kw, has_field, out.q) && set_point(schema, value, out.q);
}

bool parse_range(RepoObject* repo, Args args, Py_ssize_t nargs, PyObject* kwnames, bool counting, RangeArgs& out) {
    const Schema& schema = schema_of_repo(repo);
    // 位置参数：index_name, _left, _right[, limit, desc, phantom_check]。只给一个索引名的由 Python 报错
    if (nargs == 1 || nargs > (counting ? 3 : 6)) return false;
    PyObject* const name = nargs ? args[0] : nullptr;
    PyObject* const limit_by_position = nargs > 3 ? args[3] : nullptr;
    PyObject* limit = limit_by_position;
    PyObject* desc = nargs > 4 ? args[4] : nullptr;
    PyObject* phantom_check = nargs > 5 ? args[5] : nullptr;
    Kwargs kw;
    for (Py_ssize_t i = 0; kwnames && i < PyTuple_GET_SIZE(kwnames); i++) {
        PyObject* const key = PyTuple_GET_ITEM(kwnames, i);
        PyObject* const value = args[nargs + i];
        PyObject** const option = same_name(key, s_phantom_check)        ? &phantom_check
                                  : !counting && same_name(key, s_limit) ? &limit
                                  : !counting && same_name(key, s_desc)  ? &desc
                                                                         : nullptr;
        if (option) {
            if (*option) return false;
            *option = value;
        } else if (is_reserved(key) || !kw.add(key, value)) {
            return false;
        }
    }
    if (limit && (PyBool_Check(limit) || !plain_int(limit, out.limit) || out.limit == 0)) return false;
    if (desc && !plain_bool(desc, out.desc)) return false;
    if (phantom_check && !plain_bool(phantom_check, out.phantom_check)) return false;

    PyObject *field = name, *left = nargs ? args[1] : nullptr, *right = nargs > 2 ? args[2] : nullptr;
    if (!name) {
        // 恰好一个 字段=(下界, 上界)
        for (int i = 0; i < kw.n; i++) {
            PyObject* const bounds = kw.values[z(i)];
            if (!PyTuple_CheckExact(bounds) || PyTuple_GET_SIZE(bounds) != 2) continue;
            if (field) return false;
            field = kw.names[z(i)];
            left = PyTuple_GET_ITEM(bounds, 0);
            right = PyTuple_GET_ITEM(bounds, 1);
            if (right == Py_None) return false;  // 位置参数写法里没给上界才是只查下界那一个值
        }
    }
    const int index = field && PyUnicode_Check(field) ? schema.find_index(field) : -1;
    if (index < 0) return false;
    reset_query(schema, index, out.q);
    return put_groups(schema, kw, !name, out.q) && set_range(schema, left, right, out.q);
}

// 只有一个参数的方法，可以按名字给
PyObject* only_argument(const char* method, PyObject* name, Args args, Py_ssize_t nargs, PyObject* kwnames) {
    const Py_ssize_t named = kwnames ? PyTuple_GET_SIZE(kwnames) : 0;
    if (nargs + named != 1) raise(PyExc_TypeError, "%s() takes exactly one argument (%zd given)", method, nargs + named);
    if (named && !same_name(PyTuple_GET_ITEM(kwnames, 0), name)) {
        raise(PyExc_TypeError, "%s() got an unexpected keyword argument '%U'", method, PyTuple_GET_ITEM(kwnames, 0));
    }
    return args[0];
}

bool flag(PyObject* o) {
    const int yes = PyObject_IsTrue(o);
    check(yes);
    return yes == 1;
}

// *_at_ 的前五个参数：索引名、lo、hi、填好分组值和点查的值的一行、是不是点查，见 set_keys
Query query_of(const Schema& schema, Args args) {
    const int index = PyUnicode_Check(args[0]) ? schema.find_index(args[0]) : -1;
    if (index < 0 || !PyBytes_Check(args[1]) || !PyBytes_Check(args[2])) raise(PyExc_TypeError, "expected (index_name, lo, hi, row, is_point)");
    Query q;
    set_keys(schema, index, bytes_view(args[1]), bytes_view(args[2]), schema.record_data(args[3]), flag(args[4]), q);
    return q;
}

void expect_arguments(const char* method, Py_ssize_t expected, Py_ssize_t nargs) {
    if (nargs != expected) raise(PyExc_TypeError, "%s() takes %zd arguments, got %zd", method, expected, nargs);
}

// ============ core.Repo 的方法 ============

PyObject* repo_get(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&]() -> Ref {
        RepoObject* repo = repo_of(self);
        const auto parse = [&](Point& point) {
            // 位置参数：index_name, query_value
            if (nargs != 0 && nargs != 2) return false;
            Kwargs kw;
            for (Py_ssize_t i = 0; kwnames && i < PyTuple_GET_SIZE(kwnames); i++) {
                PyObject* key = PyTuple_GET_ITEM(kwnames, i);
                if (is_reserved(key) || !kw.add(key, args[nargs + i])) return false;
            }
            return parse_point(repo, kw, nargs ? args[0] : nullptr, nargs ? args[1] : nullptr, false, point);
        };
        Point point;
        if (!parse(point)) return call_python(kGetSlow, self, args, nargs, kwnames);
        if (point.by_id) return make_awaitable(std::make_unique<GetByIdOp>(repo, point.id), q_get);
        return make_awaitable(std::make_unique<GetByIndexOp>(repo, std::move(point.q)), q_get);
    });
}

PyObject* repo_get_by_id(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        PyObject* const row_id = only_argument("get_by_id", s_row_id, args, nargs, kwnames);
        std::int64_t id;
        if (!plain_int(row_id, id)) return call_python(kGetByIdSlow, self, args, 1);
        return make_awaitable(std::make_unique<GetByIdOp>(repo_of(self), id), q_get_by_id);
    });
}

PyObject* repo_range(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        RangeArgs range;
        if (!parse_range(repo_of(self), args, nargs, kwnames, false, range)) return call_python(kRangeSlow, self, args, nargs, kwnames);
        return make_awaitable(std::make_unique<RangeOp>(repo_of(self), std::move(range)), q_range);
    });
}

PyObject* repo_count(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        RangeArgs range;
        if (!parse_range(repo_of(self), args, nargs, kwnames, true, range)) return call_python(kCountSlow, self, args, nargs, kwnames);
        return make_awaitable(std::make_unique<CountOp>(repo_of(self), std::move(range)), q_count);
    });
}

PyObject* repo_insert(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        return make_awaitable(std::make_unique<WriteOp>(self, only_argument("insert", s_row, args, nargs, kwnames), true), q_insert);
    });
}

PyObject* repo_update(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        return make_awaitable(std::make_unique<WriteOp>(self, only_argument("update", s_row, args, nargs, kwnames), false), q_update);
    });
}

Ref new_upsert(PyObject* repo, Point point, PyObject* anchor) {
    auto impl = std::make_unique<Upsert>(Upsert{Ref::borrow(repo), point.by_id, point.id, std::move(point.q), Ref::borrow(anchor), Ref(), false, {}});
    UpsertObject* o = PyObject_GC_New(UpsertObject, upsert_type);
    if (!o) throw PyError{};
    o->impl = impl.release();
    PyObject_GC_Track(o);
    return Ref::steal(reinterpret_cast<PyObject*>(o));
}

PyObject* repo_upsert(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&]() -> Ref {
        if (nargs != 0) raise(PyExc_TypeError, "upsert() takes keyword arguments only");
        const Py_ssize_t named = kwnames ? PyTuple_GET_SIZE(kwnames) : 0;
        Kwargs kw;
        bool taken = named > 0;
        for (Py_ssize_t i = 0; i < named; i++) taken = taken && kw.add(PyTuple_GET_ITEM(kwnames, i), args[i]);
        Point point;
        if (!taken || !parse_point(repo_of(self), kw, nullptr, nullptr, true, point)) return call_python(kUpsertSlow, self, args, 0, kwnames);
        const Schema& schema = schema_of_repo(repo_of(self));
        const int index = point.by_id ? repo_of(self)->id_index : point.q.index;
        PyObject* const anchor = kw.find(schema.indexes[z(index)].name.get());
        return new_upsert(self, std::move(point), anchor);
    });
}

PyObject* repo_delete(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        PyObject* const row_id = only_argument("delete", s_row_id, args, nargs, kwnames);
        Table& t = *open_txn(repo_of(self)).table;
        std::int64_t id;
        const int e = to_row_id(row_id, id) ? t.find(id) : -1;
        if (e < 0 || t.entry(e).state == RowState::Delete) raise(PyExc_LookupError, "Row not existing: not in cache or already deleted.");
        t.mark_deleted(e);
        return Ref::borrow(Py_None);
    });
}

// ---- repo.py 换算好条件之后调的 ----

// get_at_(索引名, lo, hi, 行, 是不是点查)
PyObject* repo_get_at(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        expect_arguments("get_at_", 5, nargs);
        RepoObject* repo = repo_of(self);
        return make_awaitable(std::make_unique<GetByIndexOp>(repo, query_of(schema_of_repo(repo), args)), q_get);
    });
}

// range_at_(索引名, lo, hi, 行, 是不是点查, limit, desc, phantom_check)
PyObject* repo_range_at(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        expect_arguments("range_at_", 8, nargs);
        RepoObject* repo = repo_of(self);
        RangeArgs range{query_of(schema_of_repo(repo), args), 0, flag(args[6]), flag(args[7])};
        if (!plain_int(args[5], range.limit) || range.limit == 0) raise(PyExc_ValueError, "the limit must be a non-zero int64");
        return make_awaitable(std::make_unique<RangeOp>(repo, std::move(range)), q_range);
    });
}

// count_at_(索引名, lo, hi, 行, 是不是点查, phantom_check)
PyObject* repo_count_at(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        expect_arguments("count_at_", 6, nargs);
        RepoObject* repo = repo_of(self);
        RangeArgs range;
        range.q = query_of(schema_of_repo(repo), args);
        range.phantom_check = flag(args[5]);
        return make_awaitable(std::make_unique<CountOp>(repo, std::move(range)), q_count);
    });
}

// upsert_at_(索引名, lo, hi, 行, 是不是点查, 用户给的锚定值)
PyObject* repo_upsert_at(PyObject* self, Args args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        expect_arguments("upsert_at_", 6, nargs);
        Point point;
        point.q = query_of(schema_of_repo(repo_of(self)), args);
        return new_upsert(self, std::move(point), args[5]);
    });
}

int repo_traverse(PyObject* self, visitproc visit, void* arg) {
    const RepoObject* r = repo_of(self);
    Py_VISIT(Py_TYPE(self));
    Py_VISIT(r->session);
    Py_VISIT(r->ref);
    Py_VISIT(r->schema_object);
    return 0;
}

int repo_clear(PyObject* self) {
    RepoObject* r = repo_of(self);
    Py_CLEAR(r->session);
    Py_CLEAR(r->ref);
    return 0;
}

void repo_dealloc(PyObject* self) {
    PyObject_GC_UnTrack(self);
    repo_clear(self);
    Py_XDECREF(repo_of(self)->schema_object);
    PyTypeObject* type = Py_TYPE(self);
    type->tp_free(self);
    Py_DECREF(type);
}

template <class F>
PyCFunction as_function(F f) {
    return reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(f));
}

PyMemberDef repo_members[] = {
    {"_session", Py_T_OBJECT_EX, offsetof(RepoObject, session), 0, nullptr},
    {"ref", Py_T_OBJECT_EX, offsetof(RepoObject, ref), 0, nullptr},
    {nullptr, 0, 0, 0, nullptr},
};

PyMethodDef repo_methods[] = {
    {"get", as_function(repo_get), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"get_by_id", as_function(repo_get_by_id), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"range", as_function(repo_range), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"count", as_function(repo_count), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"insert", as_function(repo_insert), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"update", as_function(repo_update), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"upsert", as_function(repo_upsert), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"delete", as_function(repo_delete), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"get_at_", as_function(repo_get_at), METH_FASTCALL, nullptr},
    {"range_at_", as_function(repo_range_at), METH_FASTCALL, nullptr},
    {"count_at_", as_function(repo_count_at), METH_FASTCALL, nullptr},
    {"upsert_at_", as_function(repo_upsert_at), METH_FASTCALL, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyType_Slot repo_slots[] = {
    {Py_tp_members, repo_members},
    {Py_tp_methods, repo_methods},
    {Py_tp_traverse, reinterpret_cast<void*>(repo_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(repo_clear)},
    {Py_tp_dealloc, reinterpret_cast<void*>(repo_dealloc)},
    {0, nullptr},
};

PyType_Spec repo_spec = {
    "hetu._native.Repo", sizeof(RepoObject), 0, Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_BASETYPE, repo_slots,
};

PyMethodDef upsert_methods[] = {
    {"__aenter__", upsert_enter, METH_NOARGS, nullptr},
    {"__aexit__", as_function(upsert_exit), METH_FASTCALL, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyGetSetDef upsert_getset[] = {
    {"insert", upsert_insert, nullptr, nullptr, nullptr},
    {"row_data", upsert_row_data, nullptr, nullptr, nullptr},
    {"clean_data", upsert_clean_data, nullptr, nullptr, nullptr},
    {"repo", upsert_repo, nullptr, nullptr, nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr},
};

PyType_Slot upsert_slots[] = {
    {Py_tp_methods, upsert_methods},
    {Py_tp_getset, upsert_getset},
    {Py_tp_traverse, reinterpret_cast<void*>(upsert_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(upsert_clear)},
    {Py_tp_dealloc, reinterpret_cast<void*>(upsert_dealloc)},
    {0, nullptr},
};

PyType_Spec upsert_spec = {
    "hetu._native.Upsert", sizeof(UpsertObject), 0,
    Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_DISALLOW_INSTANTIATION | Py_TPFLAGS_IMMUTABLETYPE, upsert_slots,
};

}  // namespace

void init_repo(PyObject* module) {
    const auto intern = [](const char* text) { return Ref::checked(PyUnicode_InternFromString(text)).release(); };
    s_entered = intern("_entered");
    s_idmap = intern("idmap");
    s_private_idmap = intern("_idmap");
    s_explicit_ids_only = intern("explicit_ids_only");
    s_master_or_servant = intern("master_or_servant");
    s_read_pool = intern("read_pool_");
    s_zrange_bylex = intern("zrange_bylex_");
    s_hgetall_many = intern("hgetall_many_");
    s_zlexcount = intern("zlexcount_");
    s_row = intern("row");
    s_row_id = intern("row_id");
    s_comp_cls = intern("comp_cls");
    s_new_row = intern("new_row");
    s_limit = intern("limit");
    s_desc = intern("desc");
    s_phantom_check = intern("phantom_check");
    static constexpr const char* reserved[] = {"index_name", "query_value", "_left", "_right", "_group"};
    std::ranges::transform(reserved, reserved_names, intern);
    q_get = intern("SessionRepository.get");
    q_get_by_id = intern("SessionRepository.get_by_id");
    q_range = intern("SessionRepository.range");
    q_count = intern("SessionRepository.count");
    q_insert = intern("SessionRepository.insert");
    q_update = intern("SessionRepository.update");
    q_enter = intern("Upsert.__aenter__");
    q_exit = intern("Upsert.__aexit__");

    Ref repo = Ref::checked(PyType_FromModuleAndSpec(module, &repo_spec, nullptr));
    check(PyModule_AddObjectRef(module, "Repo", repo.get()));
    upsert_type = reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromModuleAndSpec(module, &upsert_spec, nullptr)).release());
    check(PyModule_AddObjectRef(module, "Upsert", reinterpret_cast<PyObject*>(upsert_type)));
}

}  // namespace hetu
