// ctx.repo 的热路径：SessionRepository（hetu/data/backend/repo.py）的 get / range / count / insert / update / upsert /
// delete。规则、每一步为什么要这样做，都写在那边，这里只写和它不一样的考虑。
//
// 只收常见的写法，别的「拒收」，整个调用交给 SessionRepository 的原方法，它跑在同一份缓存、同一套收发上。读在调用的当时就能
// 判断收不收，拒收就直接返回原方法的协程。写要到 await 时才知道会不会报错，那时再把原方法跑一遍，它里面没有真正要等的地方。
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

namespace hetu {

namespace {

std::size_t z(int i) { return static_cast<std::size_t>(i); }

// ============ 用到的 Python 名字 ============

PyObject *s_entered, *s_idmap, *s_private_idmap, *s_explicit_ids_only, *s_master_or_servant, *s_read_pool, *s_comp_cls, *s_new_row;
PyObject *s_limit, *s_desc, *s_phantom_check;
// 方法自己的其余参数名，用了就拒收
PyObject* reserved_names[5];
// 忘了 await 时报的名字，同 Python 版
PyObject *q_get, *q_get_by_id, *q_range, *q_count, *q_insert, *q_update, *q_enter, *q_exit;

Ref attr(PyObject* o, PyObject* name) { return Ref::checked(PyObject_GetAttr(o, name)); }

// 关键字参数的名字一般是驻留过的，比指针就行
bool same_name(PyObject* a, PyObject* b) { return a == b || (PyUnicode_CheckExact(a) && PyUnicode_Compare(a, b) == 0); }

// ============ SessionRepository 的原方法 ============

enum Method { kGet, kGetById, kRange, kCount, kInsert, kUpdate, kUpsert, kDelete, kMethods };

using Args = PyObject* const*;

Ref call_python(Method method, PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) {
    static constexpr const char* names[kMethods] = {"get", "get_by_id", "range", "count", "insert", "update", "upsert", "delete"};
    static PyObject* functions[kMethods];
    if (!functions[method]) {
        Ref cls = import_attr("hetu.data.backend.repo", "SessionRepository");
        functions[method] = Ref::checked(PyObject_GetAttrString(cls.get(), names[method])).release();
    }
    const Py_ssize_t total = nargs + (kwnames ? PyTuple_GET_SIZE(kwnames) : 0);
    std::vector<PyObject*> all{self};
    all.insert(all.end(), args, args + total);
    return Ref::checked(PyObject_Vectorcall(functions[method], all.data(), static_cast<std::size_t>(nargs + 1), kwnames));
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
    // 索引数据所在的 zset，复合索引每组一个，见 RedisModelClient.index_zset_key_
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

// 读空了。是 unique 列的点查就登记读空记录，带上这次读的观察，见 RangeObservation.absent_snapshot
void note_absent(Table& table, const Query& q, const Observation& seen) {
    if (!q.point || !table.schema.indexes[z(q.index)].unique) return;
    const Table::Absent* known = table.find_absent(q.index, q.key);
    if (known && known->seen) return;  // 留第一次的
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
    snapshot->count = -1;
    snapshot->absent = true;
    table.mark_absent(q.index, q.key, std::move(snapshot));
}

// ============ 一次索引读 ============

// 见 SessionRepository._range_read：查索引，按本事务的改动修正、截到 limit，再取缓存里没有的行。两步用同一个节点：各自随机选的
// 话，节点间的复制进度不同，提交时核对读取一致性会把这种滞后误判成竞态。
//
// 等回复的时候，同一事务的别的协程可能在改同一批行（asyncio.gather）。所以本事务改过这个索引的，回到 Task 里再合并
// （resume），取行是另一趟；没改过的（绝大多数）收到索引就接着取行，只等一次。各行的内容都到最后交回去时（settle）才从缓存里
// 拿：交回旧的，调用方改完 update 回去就把别人的修改盖掉了
class IndexRead {
public:
    IndexRead(std::int64_t limit, bool desc, bool own_rows) : limit_(limit), desc_(desc), own_rows_(own_rows) {}

    // 开始。返回 false：区间里不可能有行，不用上网，已经读完了
    bool begin(Table& table, const Query& q) {
        table_ = &table;
        query_ = &q;
        seen = new_observation(table, q);
        local_ = table.local_index(q.index);
        if (local_ && !local_->placed() && !local_->moved()) local_ = nullptr;  // 写过这张表，但没碰这个索引
        read_limit_ = limit_;
        if (local_ && limit_ > 0 && local_->moved()) {
            const auto more = static_cast<std::int64_t>(local_->moved() <= kCountAllMovedUpTo ? local_->moved() : local_->moved_between(q.lo, q.hi));
            read_limit_ = limit_ > INT64_MAX - more ? -1 : limit_ + more;
        }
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

    // 收完一趟、回到 Task 里了。返回 true：还要再上网取行
    bool resume() {
        if (!local_ || std::exchange(merged_, true)) return false;
        plan();
        return !wanted_.empty();
    }

    // 读完了，在 Task 里调：读回的行放进缓存，结果留在 rows()
    void settle(const Txn& txn) {
        if (bad_row_) raise_object(std::move(bad_row_));
        Table& table = *txn.table;
        if (index_empty_) note_absent(table, *query_, seen);
        const std::size_t size = table.schema.row_size;
        for (std::size_t i = 0; i < ids_.size(); i++) {
            const int e = table.find(ids_[i]);
            // 本事务删掉的不要；缓存里没有的要刚读到才算
            if (e >= 0 ? table.entry(e).state == RowState::Delete : !fetched_[i]) continue;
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
    // 本事务删掉、改走的行不超过这么多时全算进多读的行数，见 repo.py 的 _COUNT_ALL_MOVED_UPTO
    static constexpr std::size_t kCountAllMovedUpTo = 16;
    // 一轮最多发几条 HGETALL，同 RedisBackendClient.RANGE_PIPELINE_CHUNK
    static constexpr std::size_t kRowsPerRound = 1000;

    // 收到了索引里的各项。命令没发完就断线的会从头再来一遍，所以这里和 expect_rows 里每样都是重新填
    void on_members(std::span<const Elem> members) {
        const bool truncated = read_limit_ > 0 && static_cast<std::int64_t>(members.size()) == read_limit_;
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
        if (truncated) (desc_ ? seen.lo : seen.hi) = members.back().view();
    }

    // 定下结果是哪些行、要去取哪些
    void plan() {
        if (local_) merge();
        else ids_ = seen.ids;
        rows_.resize(ids_.size() * table_->schema.row_size);
        wanted_.clear();
        for (std::size_t i = 0; i < ids_.size(); i++) {
            if (table_->find(ids_[i]) < 0) wanted_.push_back(static_cast<int>(i));
        }
        expect_rows();
    }

    void expect_rows() {
        fetched_.assign(ids_.size(), false);
        seen.missing.clear();
        sent_ = received_ = 0;
        bad_row_.reset();
    }

    // 拿掉本事务删掉、改走的，放进落在区间里的本事务的行，截到 limit
    void merge() {
        struct Item {
            std::string_view key;
            std::int64_t id;
        };
        std::vector<Item> merged;
        for (std::size_t i = 0; i < seen.ids.size(); i++) {
            if (!local_->gone(seen.ids[i])) merged.push_back({seen.members[i], seen.ids[i]});
        }
        if (own_rows_ && local_->placed()) {
            const auto from_index = static_cast<std::ptrdiff_t>(merged.size());
            for (const int i : local_->placed_between(query_->lo, query_->hi)) merged.push_back({local_->sort_key(i).bytes, local_->sort_key(i).id});
            const auto before = [this](const Item& a, const Item& b) { return desc_ ? a.key > b.key : a.key < b.key; };
            if (desc_) std::reverse(merged.begin() + from_index, merged.end());
            std::inplace_merge(merged.begin(), merged.begin() + from_index, merged.end(), before);
        }
        if (limit_ > 0 && static_cast<std::uint64_t>(limit_) <= merged.size()) {
            merged.resize(static_cast<std::size_t>(limit_));
            shrink(std::string(merged.back().key));
        }
        ids_.clear();
        for (const Item& item : merged) ids_.push_back(item.id);
    }

    // 观察收到看到的最后一行为止，见 RedisModelClient.shrink_observation_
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
    const bool own_rows_;  // get 先在缓存里找过，找不到才来，不用放进本事务的行

    // 这几个归 Txn、操作所有
    Table* table_ = nullptr;
    const Query* query_ = nullptr;
    LocalIndex* local_ = nullptr;

    std::int64_t read_limit_ = 0;
    bool reading_index_ = false;
    bool index_empty_ = false;
    bool merged_ = false;  // 合并过了，之后上网只取行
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
        return visit_ref(txn_.owner, visit, arg);
    }

protected:
    explicit ReadOp(RepoObject* repo) : schema_(schema_of_repo(repo)), repo_(Ref::borrow(reinterpret_cast<PyObject*>(repo))) {}

    RepoObject* repo() const { return repo_of(repo_.get()); }
    Table& table() const { return *txn_.table; }

    // 选一个节点上网
    bool go_online() {
        Ref client = attr(repo()->session, s_master_or_servant);
        use(pool_from(Ref::checked(PyObject_CallMethodNoArgs(client.get(), s_read_pool)).get()));
        return true;
    }

    const Schema& schema_;  // 归组件类所有
    Ref repo_;
    Txn txn_;
};

struct UpsertObject;
// 见 UpsertContext.__aenter__。found 是查到的那一行，没有是 nullptr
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

// 见 SessionRepository._get_by_id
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
        const auto pairs = bulk_array(reply);
        if (pairs.empty()) return 0;
        fetched_.resize(schema_.row_size);
        schema_.decode_row(pairs.data(), pairs.size(), fetched_.data());
        return 0;
    }
    const char* settle() override {
        // 读库期间，同一事务的别的协程可能已经读到、改了这一行：以本事务里已有的为准
        if (const auto row = known()) return *row;
        if (fetched_.empty()) {
            table().mark_absent_id(id_);
            return nullptr;
        }
        txn_.core->join(table());
        table().add_clean(fetched_.data(), 1);
        return fetched_.data();
    }

    // 本事务里已有的答案，没有答案是 nullopt。见 SessionRepository._cached_by_id
    std::optional<const char*> known() {
        Table& t = table();
        if (const int e = t.find(id_); e >= 0) return t.entry(e).state == RowState::Delete ? nullptr : t.current(e);
        if (!t.observed_absent_id(id_)) return std::nullopt;
        // 可能是 range 的 id 点查登记的。这次是按 id 读到的 None，提交时同样要确认它仍然不存在
        t.mark_absent_id(id_);
        return nullptr;
    }

    const std::int64_t id_;
    std::vector<char> fetched_;
};

// 按别的索引读一行，见 SessionRepository.get
class GetByIndexOp : public PointOp {
public:
    GetByIndexOp(RepoObject* repo, Query q) : PointOp(repo, nullptr), own_(std::move(q)), q_(own_) {}
    // upsert 的查询条件就用它自己的那份
    GetByIndexOp(RepoObject* repo, PyObject* upsert, const Query& q) : PointOp(repo, upsert), q_(q) {}

    int traverse(visitproc visit, void* arg) override {
        if (int r = PointOp::traverse(visit, arg)) return r;
        return read_.traverse(visit, arg);
    }

private:
    bool prepare() override {
        txn_ = open_txn(repo());
        Table& t = table();
        const Index& ix = schema_.indexes[z(q_.index)];
        for (const int r : t.match(q_.index, q_.probe.data())) {
            // 提交序号列：本事务 insert 的行还没有号，不在这个索引上
            if (ix.commit_seq && !t.clean(t.entry_of(r))) continue;
            cached_ = r;
            return false;
        }
        if (ix.unique) {
            // 读空过。那次读可能关掉了 phantom_check、没有登记观察，这里靠它返回 None，要补上
            const Table::Absent* absent = t.find_absent(q_.index, q_.key);
            if (absent && absent->seen) {
                observe(txn_, *absent->seen);
                absent_ = true;
                return false;
            }
        }
        return read_.begin(t, q_) && go_online();
    }
    bool more() override { return read_.resume(); }
    int send(CommandWriter& out) override { return read_.send(out); }
    int on_reply(const Reply& reply, CommandWriter& out) override { return read_.on_reply(reply, out); }

    const char* settle() override {
        if (absent_) return nullptr;
        if (cached_ >= 0) return table().row_data(cached_);
        read_.settle(txn_);
        const bool found = read_.count() > 0;
        // 读到的都是本事务删掉、改走了的行时也是读空。这时索引里有行，上面没有登记
        if (!found) note_absent(table(), q_, read_.seen);
        // 命中只保护返回的这一行；读空要校验这个值上仍然没有别的行
        read_.seen.rows_only = found;
        observe(txn_, std::move(read_.seen));
        return found ? read_.rows() : nullptr;
    }

    const Query own_;
    const Query& q_;
    IndexRead read_{1, false, false};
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

    Ref value() override {
        if (!hit_.empty()) return schema_.make_rows(hit_.data(), hit_.size() / schema_.row_size);
        read_.settle(txn_);
        if (args_.phantom_check) observe(txn_, std::move(read_.seen));
        return schema_.make_rows(read_.rows(), read_.count());
    }

    // 点查 unique 列，本事务从库里读过、这一列没改过的行就是结果，见 SessionRepository._unique_point_hit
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

// 见 SessionRepository.count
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
            result = std::max<std::int64_t>(0, result);
        }
        if (args_.phantom_check) observe(txn_, std::move(seen_));
        return Ref::checked(PyLong_FromLongLong(result));
    }

    const RangeArgs args_;
    Observation seen_;
};

// ============ 写 ============

// 下面两个返回 false 是拒收：会报错的，或者要查提交序号列的
bool insert_row(RepoObject* repo, PyObject* row) {
    const Schema& schema = schema_of_repo(repo);
    const char* data = schema.record_data_if_match(row);
    if (!data || schema.row_version(data) != 0) return false;
    if (schema.seq_index >= 0) {
        std::int64_t seq;
        std::memcpy(&seq, data + schema.fields[z(schema.indexes[z(schema.seq_index)].field)].offset, sizeof seq);
        if (seq != 0) return false;
    }
    const std::int64_t id = schema.row_id(data);
    const Txn txn = open_txn(repo);
    if (id == 0 && attr(repo->session, s_explicit_ids_only).get() != Py_False) return false;
    if (txn.table->find(id) >= 0 || txn.table->unique_conflict(data, nullptr) >= 0) return false;
    txn.core->join(*txn.table);
    txn.table->add_insert(data);
    return true;
}

bool update_row(RepoObject* repo, PyObject* row) {
    const Schema& schema = schema_of_repo(repo);
    const Txn txn = open_txn(repo);
    const char* data = schema.record_data_if_match(row);
    if (!data) return false;
    Table& t = *txn.table;
    const int e = t.find(schema.row_id(data));
    if (e < 0 || t.entry(e).state == RowState::Delete) return false;
    const char* old = t.current(e);
    bool changed = false;
    for (int f = 0; f < static_cast<int>(schema.fields.size()); f++) {
        if (!schema.field_changed(f, data, old)) continue;
        if (f == schema.version_field) return false;
        changed = true;
        for (const int i : schema.fields[z(f)].indexes) {
            if (i == schema.seq_index) return false;
        }
    }
    if (!changed || t.unique_conflict(data, old) >= 0) return false;
    t.update(e, data);
    return true;
}

// 原方法里没有真正要等的地方，一步就跑完
void run_python(Method method, PyObject* self, PyObject* row) {
    Ref coro = call_python(method, self, &row, 1, nullptr);
    PyObject* out = nullptr;
    const PySendResult sent = PyIter_Send(coro.get(), Py_None, &out);
    Ref result = Ref::steal(out);
    if (sent == PYGEN_ERROR) throw PyError{};
    if (sent == PYGEN_NEXT) raise(PyExc_RuntimeError, "a write should not wait");
}

void write_row(PyObject* repo, PyObject* row, bool insert) {
    if (insert ? insert_row(repo_of(repo), row) : update_row(repo_of(repo), row)) return;
    run_python(insert ? kInsert : kUpdate, repo, row);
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
    Ref comp_cls = attr(repo_of(u.repo.get())->ref, s_comp_cls);
    if (u.by_id) {
        Ref id = Ref::checked(PyLong_FromLongLong(u.id));
        u.row = Ref::checked(PyObject_CallMethodOneArg(comp_cls.get(), s_new_row, id.get()));
        return u.row;
    }
    u.row = Ref::checked(PyObject_CallMethodNoArgs(comp_cls.get(), s_new_row));
    char* data = const_cast<char*>(schema.record_data(u.row.get()));
    const Index& ix = schema.indexes[z(u.q.index)];
    const auto fill = [&](int field) {
        const Field& f = schema.fields[z(field)];
        std::memcpy(data + f.offset, u.q.probe.data() + f.offset, f.size);
    };
    fill(ix.field);
    for (const int g : ix.groups) fill(g);
    return u.row;
}

// 见 UpsertContext.__aexit__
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

// 查完之前都是 None，同 UpsertContext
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

// get / upsert 的 字段=值：是哪个索引。对不上，或者对上了几个，都是 -1。见 SessionRepository._point_kwargs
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
    // 位置参数：index_name, _left, _right[, limit, desc, phantom_check]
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
        }
    }
    const int index = field && PyUnicode_Check(field) ? schema.find_index(field) : -1;
    if (index < 0) return false;
    reset_query(schema, index, out.q);
    return put_groups(schema, kw, !name, out.q) && set_range(schema, left, right, out.q);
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
        if (!parse(point)) return call_python(kGet, self, args, nargs, kwnames);
        if (point.by_id) return make_awaitable(std::make_unique<GetByIdOp>(repo, point.id), q_get);
        return make_awaitable(std::make_unique<GetByIndexOp>(repo, std::move(point.q)), q_get);
    });
}

PyObject* repo_get_by_id(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        std::int64_t id;
        if (nargs != 1 || kwnames || !plain_int(args[0], id)) return call_python(kGetById, self, args, nargs, kwnames);
        return make_awaitable(std::make_unique<GetByIdOp>(repo_of(self), id), q_get_by_id);
    });
}

PyObject* repo_range(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        RangeArgs range;
        if (!parse_range(repo_of(self), args, nargs, kwnames, false, range)) return call_python(kRange, self, args, nargs, kwnames);
        return make_awaitable(std::make_unique<RangeOp>(repo_of(self), std::move(range)), q_range);
    });
}

PyObject* repo_count(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        RangeArgs range;
        if (!parse_range(repo_of(self), args, nargs, kwnames, true, range)) return call_python(kCount, self, args, nargs, kwnames);
        return make_awaitable(std::make_unique<CountOp>(repo_of(self), std::move(range)), q_count);
    });
}

PyObject* repo_insert(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        if (nargs != 1 || kwnames) return call_python(kInsert, self, args, nargs, kwnames);
        return make_awaitable(std::make_unique<WriteOp>(self, args[0], true), q_insert);
    });
}

PyObject* repo_update(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        if (nargs != 1 || kwnames) return call_python(kUpdate, self, args, nargs, kwnames);
        return make_awaitable(std::make_unique<WriteOp>(self, args[0], false), q_update);
    });
}

PyObject* repo_upsert(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&]() -> Ref {
        RepoObject* repo = repo_of(self);
        const auto parse = [&](Point& point) {
            if (nargs != 0 || !kwnames) return false;
            Kwargs kw;
            for (Py_ssize_t i = 0; i < PyTuple_GET_SIZE(kwnames); i++) {
                if (!kw.add(PyTuple_GET_ITEM(kwnames, i), args[i])) return false;
            }
            if (!parse_point(repo, kw, nullptr, nullptr, true, point)) return false;
            // 不发雪花号的 Session 只能锚定主键新建，别的到时候可能要报错
            return point.by_id || attr(repo->session, s_explicit_ids_only).get() == Py_False;
        };
        Point point;
        if (!parse(point)) return call_python(kUpsert, self, args, nargs, kwnames);
        auto impl = std::make_unique<Upsert>(Upsert{Ref::borrow(self), point.by_id, point.id, std::move(point.q), Ref(), false, {}});
        UpsertObject* o = PyObject_GC_New(UpsertObject, upsert_type);
        if (!o) throw PyError{};
        o->impl = impl.release();
        PyObject_GC_Track(o);
        return Ref::steal(reinterpret_cast<PyObject*>(o));
    });
}

PyObject* repo_delete(PyObject* self, Args args, Py_ssize_t nargs, PyObject* kwnames) noexcept {
    return guarded([&] {
        std::int64_t id;
        if (nargs == 1 && !kwnames && plain_int(args[0], id)) {
            Table& t = *open_txn(repo_of(self)).table;
            const int e = t.find(id);
            if (e >= 0 && t.entry(e).state != RowState::Delete) {
                t.mark_deleted(e);
                return Ref::borrow(Py_None);
            }
        }
        return call_python(kDelete, self, args, nargs, kwnames);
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
    q_enter = intern("UpsertContext.__aenter__");
    q_exit = intern("UpsertContext.__aexit__");

    Ref repo = Ref::checked(PyType_FromModuleAndSpec(module, &repo_spec, nullptr));
    check(PyModule_AddObjectRef(module, "Repo", repo.get()));
    upsert_type = reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromModuleAndSpec(module, &upsert_spec, nullptr)).release());
}

}  // namespace hetu
