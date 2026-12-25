// 检查的先后很要紧：提交脚本第一个检查失败就返回，次序决定报 RACE（重试）还是 UNIQUE（不重试）。
//
// - 竞态类在前：读到的行的版本 VER，读空过的值上的主键 / unique 冲突（带 RACE 标记的 NX、UNIQ），最后是区间的 CNT。确定性冲突在后。
//   两类同时存在时先报竞态：upsert 锚定的列和别的 unique 列一起撞车时，才能重试、转成更新；按过时的区间做的决定撞上 unique，也
//   该重试
// - CNT 排在别的竞态检查后面，同时冲突时报出来的仍是具体的那一行
// - 读的时候拿掉过被本事务 insert 的行顶替了的行的（Observation::replaced），读到的结果以它们不在库里为前提：先确认它们不在，再数区间、
//   查读空过的 unique 值。还在就是确定性的主键冲突，按 UNIQUE 报：先核对后两样的话会判成竞态，重试多少次都一样
//
// 主动 PUBLISH 的通知只有两种，都只给声明了的组件、索引发（PUBLISH 很贵，见 benchmark/redis_publish_cost_result.md，
// tests/test_arch_publish.py 守着，别往这里加新通知，也别往消息里塞内容）：
// - table_pubs，表频道 [频道, msgpack(行 id 的列表)]：table_sub 的组件，一个事务一张表一条
// - value_chans，值频道，消息是空串：point_sub 索引的"进入"（insert 的值、update 改成的值），一个事务每个 (索引, 值) 一条。离开由
//   订阅者订着的行频道发现，不用发
//
// 写入里索引的变动按值段判断，不按字段：值段没变的不用动，NaN 变号这样编码不变的改动不会撞上自己。
#include "aio.hpp"
#include "commit.hpp"

#include <algorithm>
#include <charconv>
#include <initializer_list>
#include <map>
#include <optional>
#include <unordered_map>
#include <unordered_set>

namespace hetu {

namespace {

using namespace std::string_view_literals;

// _version 是 int32：改到上限后回绕到 1。版本校验只比相等，回绕不影响
constexpr std::int32_t kMaxVersion = INT32_MAX;
// 新插入的行，版本号从 [1, 2^24] 里随机取，不从 1 开始：同一个 id 删掉又插回来时（显式 id、upsert(id=)、按 key 的未来调用），
// 读到旧行的事务提交时，版本校验才不会把新行当成旧行。范围不取大，给 int32 留足改动次数的余量
constexpr int kFirstVersionBits = 24;

std::size_t z(int i) { return static_cast<std::size_t>(i); }

// 整数的十进制文本
class Decimal {
public:
    explicit Decimal(std::int64_t v) : end_(std::to_chars(text_, text_ + sizeof text_, v).ptr) {}
    operator std::string_view() const { return {text_, static_cast<std::size_t>(end_ - text_)}; }

private:
    char text_[24];
    char* end_;
};

// msgpack，同 msgpack.Packer(use_bin_type=False)：str 和 bytes 都是 raw，长度、整数都用最短的写法
class Packer {
public:
    std::string out;

    void array(std::size_t n) { sized(n, 16, 0x90, 0xdc); }
    void map(std::size_t n) { sized(n, 16, 0x80, 0xde); }
    void raw(std::string_view s) {
        raw_header(s.size());
        out += s;
    }
    // 几段拼成的一个串
    void raw(std::initializer_list<std::string_view> parts) {
        std::size_t n = 0;
        for (const std::string_view part : parts) n += part.size();
        raw_header(n);
        for (const std::string_view part : parts) out += part;
    }
    // 内容由 write 直接接在后面，写完才知道多长。大多不到 32 字节，长度只占一个字节，不用挪
    template <class F>
    void raw_from(F&& write) {
        const std::size_t at = out.size();
        out += '\0';
        write(out);
        const std::size_t n = out.size() - at - 1;
        if (n < 32) {
            out[at] = static_cast<char>(0xa0 | n);
            return;
        }
        Packer header;
        header.raw_header(n);
        out.replace(at, 1, header.out);
    }
    void integer(std::uint64_t v) {
        if (v < 0x80) out += static_cast<char>(v);
        else if (v < 0x100) tagged(0xcc, v, 1);
        else if (v < 0x10000) tagged(0xcd, v, 2);
        else if (v < 0x100000000) tagged(0xce, v, 4);
        else tagged(0xcf, v, 8);
    }
    void yes() { out += '\xc3'; }

private:
    void tagged(int tag, std::uint64_t v, int bytes) {
        out += static_cast<char>(tag);
        for (int i = bytes - 1; i >= 0; i--) out += static_cast<char>(v >> (8 * i) & 0xff);
    }
    // 少于 limit 个的长度和类型合在一个字节里，再多的是 tag 加 2 字节，更多的是 tag + 1 加 4 字节
    void sized(std::size_t n, std::size_t limit, int small, int tag) {
        if (n < limit) out += static_cast<char>(static_cast<std::size_t>(small) | n);
        else if (n < 0x10000) tagged(tag, n, 2);
        else tagged(tag + 1, n, 4);
    }
    void raw_header(std::size_t n) { sized(n, 32, 0xa0, 0xda); }
};

// payload 里的一个数组（或 map）：内容先写着，个数最后才知道
struct Section {
    Packer packer;
    std::size_t count = 0;

    Packer& next() {
        count++;
        return packer;
    }
};

// 一行在一个索引上的位置
struct IndexEntry {
    int index;
    std::string key;    // 所在的 zset
    std::string value;  // 值段
};

// 接在值段后面：从这个值的第一行，到最后一行（member 是 值段 + 0x00 + id 段）
constexpr std::string_view kFirstRow = "\x00"sv, kLastRow = "\x00\xff"sv;

[[noreturn]] void raise_inconsistent(const Table& t, const Observation& seen, std::int64_t id) {
    static PyObject* type = nullptr;
    if (!type) type = import_attr("hetu.data.backend.base", "InconsistentRangeRead").release();
    const Index& ix = t.schema.indexes[z(seen.index)];
    Ref name = to_str(t.schema.comp_name), row_id = Ref::checked(PyLong_FromLongLong(id));
    Ref args = Ref::checked(PyTuple_Pack(3, name.get(), ix.name.get(), row_id.get()));
    PyErr_SetObject(type, args.get());
    throw PyError{};
}

std::int32_t first_version() {
    // 用 Python 的随机数：每个进程各自播种，fork 出来的子进程也会重新播种，不会几个进程发出同一串版本号
    static PyObject* getrandbits = nullptr;
    if (!getrandbits) getrandbits = import_attr("random", "getrandbits").release();
    static PyObject* bits = PyLong_FromLong(kFirstVersionBits);
    Ref v = Ref::checked(PyObject_CallOneArg(getrandbits, bits));
    return static_cast<std::int32_t>(PyLong_AsLong(v.get())) + 1;
}

// outer 的区间包含 inner 的，而且在 inner 的区间里读到的就是 inner 读到的那些：outer 的 CNT 加上各行的 VER 保证 outer 里还是那些
// 行，inner 也就没变
bool covers(const Observation& outer, const Observation& inner) {
    if (!(outer.lo <= inner.lo && inner.hi <= outer.hi)) return false;
    std::vector<std::string_view> inside, expected;
    for (std::size_t i = 0; i < outer.members.size(); i++) {
        const std::string_view member = outer.members[i];
        if (inner.lo <= member && member <= inner.hi) inside.push_back(member);
    }
    for (std::size_t i = 0; i < inner.members.size(); i++) expected.push_back(inner.members[i]);
    if (inside == expected) return true;  // 都是按索引顺序读的，相同时先后也一样，不用排序
    std::ranges::sort(inside);
    std::ranges::sort(expected);
    inside.erase(std::unique(inside.begin(), inside.end()), inside.end());
    expected.erase(std::unique(expected.begin(), expected.end()), expected.end());
    return inside == expected;
}

using Observations = std::vector<const Observation*>;

// 同一查询读了几次的（比如写入前后各读一次，截断读收到的位置不同），被另一条包含的不用单独校验。几次读之间库里的行变了的对不上，
// 都留着。
// count 的观察不参与，各发一条：它只保证数目、不保证是哪些行，不能包含别人；拿它当被包含的一方，range 读空、count 数到 n > 0（两次
// 读之间有并发写入）时会把它丢掉，提交前数目又变回去就漏判了
Observations drop_covered(Observations all) {
    if (all.size() < 2) return all;
    std::vector<Observations> groups;
    std::map<std::tuple<int, std::string_view, std::string_view>, std::size_t> group_of;
    Observations counted;
    for (const Observation* o : all) {
        if (o->count >= 0) {
            counted.push_back(o);
            continue;
        }
        const auto [at, added] = group_of.try_emplace({o->index, o->query_lo, o->query_hi}, groups.size());
        if (added) groups.emplace_back();
        groups[at->second].push_back(o);
    }
    if (groups.size() + counted.size() == all.size()) return all;
    Observations out;
    for (const Observations& group : groups) {
        Observations kept;
        for (const Observation* o : group) {
            if (std::ranges::any_of(kept, [&](const Observation* other) { return covers(*other, *o); })) continue;
            std::erase_if(kept, [&](const Observation* other) { return covers(*o, *other); });
            kept.push_back(o);
        }
        out.insert(out.end(), kept.begin(), kept.end());
    }
    out.insert(out.end(), counted.begin(), counted.end());
    return out;
}

class CommitBuilder {
public:
    explicit CommitBuilder(const SessionCore& core) : core_(core) {
        // 改两行的提交，checks、pushes 各约 200 字节
        race_.packer.out.reserve(256);
        pushes_.packer.out.reserve(512);
    }

    Ref build() {
        if (core_.cached().empty()) return Ref::borrow(Py_None);
        add_range_checks();
        std::vector<Table::Writes> writes;
        for (Table* t : core_.cached()) {
            writes.push_back(t->writes());
            add_writes(*t, writes.back());
        }
        for (std::size_t i = 0; i < writes.size(); i++) add_read_versions(*core_.cached()[i], writes[i].reverted);
        for (Table* t : core_.with_absent_ids()) add_absent_ids(*t);
        return assemble();
    }

private:
    struct SeqAlloc {
        const Table* table;
        std::string counter;
        std::vector<std::int64_t> ids;
    };

    // ---- 检查 ----

    // 曾经观察到"不存在"的，冲突判竞态，排在前面；否则是确定性冲突
    Section& checks(bool race) { return race ? race_ : strict_; }
    static std::string_view code(bool race) { return race ? "RACE" : "UNIQUE"; }

    void add_version_check(std::string_view row_prefix, std::string_view id, std::int32_t version) {
        Packer& p = race_.next();
        p.array(3);
        p.raw("VER");
        p.raw({row_prefix, id});
        p.raw(Decimal(version));
    }

    // absent：本事务读空过这个值的那条记录，没有是 nullptr
    void add_unique_check(Table& t, const IndexEntry& e, const Table::Absent* absent, std::string_view id, std::string_view op) {
        const bool race = absent, replaced = absent && absent->seen && !absent->seen->replaced.empty();
        if (replaced) add_replaced_checks(t, *absent->seen);
        Packer& p = (replaced ? replaced_ : checks(race)).next();
        p.array(6);
        p.raw("UNIQ");
        p.raw(e.key);
        p.raw({"[", e.value, kFirstRow});
        p.raw({"[", e.value, kLastRow});
        p.raw(code(race));
        p.raw({t.schema.indexes[z(e.index)].label, " id=", id, op});
    }

    // 确认被顶替的行已经不在库里
    void add_replaced_checks(Table& t, const Observation& seen) {
        for (const std::int64_t id : seen.replaced) add_absent_check(replaced_, t, t.key_prefix() + ":id:", false, Decimal(id), " insert");
    }

    // 读空之后靠它确认行还是不存在，或者 insert 的主键没被占
    void add_absent_check(const Table& t, std::string_view row_prefix, bool race, std::string_view id, std::string_view why) {
        add_absent_check(checks(race), t, row_prefix, race, id, why);
    }
    static void add_absent_check(Section& to, const Table& t, std::string_view row_prefix, bool race, std::string_view id, std::string_view why) {
        Packer& p = to.next();
        p.array(4);
        p.raw("NX");
        p.raw({row_prefix, id});
        p.raw(code(race));
        p.raw({t.schema.comp_name, ".id id=", id, why});
    }

    // 区间里的行数不变，加上读到的行版本不变，就说明还是这些行。前提是读到的每一行，本事务手里的数据（VER 钉住的那个版本）和查
    // 索引时的位置一致：查索引与取行不是原子的，还可能打到不同的节点，中间有行被改走、又有行插进来时，行数可能不变。所以先在这里
    // 核对，对不上直接判竞态，不去 master。本事务 insert 的行不核对，主键冲突交给 NX 判定，否则盲插已存在的 id 会从
    // UniqueViolation 变成无限重试
    void add_range_checks() {
        if (core_.observed().empty()) return;
        for (const Table* t : core_.observed()) {
            for (const Observation& o : t->observations()) {
                if (!o.missing.empty()) raise_inconsistent(*t, o, o.missing[0]);
            }
        }
        std::string value;
        for (const Table* t : core_.observed()) {
            for (const Observation& o : t->observations()) {
                for (std::size_t i = 0; i < std::min(o.ids.size(), o.members.size()); i++) {
                    const int e = t->find(o.ids[i]);
                    const char* row = e < 0 ? nullptr : t->clean(e);
                    if (!row) continue;
                    value.clear();
                    t->schema.append_index_value(o.index, row, value);
                    if (value != member_value(o.members[i])) raise_inconsistent(*t, o, o.ids[i]);
                }
            }
        }
        std::unordered_set<std::string> sent;  // 内容相同的只发一条
        for (Table* t : core_.observed()) {
            for (const Observation* o : drop_covered(t->observations_to_check())) {
                if (o->key.empty()) raise(PyExc_AssertionError, "a range observation without its key");
                Packer p;
                p.array(6);
                p.raw("CNT");
                p.raw(o->key);
                p.raw({"[", o->lo});
                p.raw({"[", o->hi});
                p.integer(static_cast<std::uint64_t>(o->expected_rows()));
                if (!sent.insert(p.out).second) continue;
                // get 靠读空记录返回的 None 被推翻了，和区间读的冲突分开
                p.raw({t->schema.comp_name, ".", t->schema.indexes[z(o->index)].name8, o->absent ? " observed absent" : ""});
                add_replaced_checks(*t, *o);
                (o->replaced.empty() ? range_ : replaced_).next().out += p.out;
            }
        }
    }

    void add_read_versions(Table& t, const std::vector<int>& reverted) {
        const std::string row_prefix = t.key_prefix() + ":id:";
        const auto add = [&](int e) { add_version_check(row_prefix, Decimal(t.entry(e).id), t.schema.row_version(t.clean(e))); };
        for (int e = 0; e < static_cast<int>(t.entries().size()); e++) {
            if (t.entry(e).row >= 0 && t.entry(e).state == RowState::Clean) add(e);
        }
        for (std::size_t i = 0; i < reverted.size(); i++) {
            const int e = t.entry_of(reverted[i]);
            // 同一个 id 有几行时只发一条
            const auto same = [&](int other) { return t.entry_of(other) == e; };
            if (!t.entry(e).repeated || std::none_of(reverted.data(), reverted.data() + i, same)) add(e);
        }
    }

    void add_absent_ids(Table& t) {
        const std::string row_prefix = t.key_prefix() + ":id:";
        for (const std::int64_t id : t.absent_ids_to_check()) add_absent_check(t, row_prefix, true, Decimal(id), " observed absent");
    }

    // ---- 写入 ----

    // 一行在一个索引上的位置。复合索引每组一个 zset，key 是这一行所在组的，值段是组前缀加本字段的编码
    void locate(Table& t, int index, const char* row, IndexEntry& e) const {
        const Index& ix = t.schema.indexes[z(index)];
        e.index = index;
        e.value.clear();
        t.schema.append_group_prefix(index, row, e.value);
        e.key = t.key_prefix();
        e.key += ":index:";
        e.key += ix.name8;
        if (!ix.groups.empty()) {
            e.key += ':';
            append_sortable_token(e.value, e.key);
        }
        t.schema.append_sortable(ix.field, row, e.value);
    }

    static std::string member(const IndexEntry& e, std::int64_t id) {
        std::string out = e.value;
        out += '\0';
        append_row_id_token(id, out);
        return out;
    }

    void push_zadd(const IndexEntry& e, std::int64_t id) {
        Packer& p = pushes_.next();
        p.array(4);
        p.raw("ZADD");
        p.raw(e.key);
        p.raw("0");
        p.raw(member(e, id));
    }

    void push_zrem(const IndexEntry& e, std::int64_t id) {
        Packer& p = pushes_.next();
        p.array(3);
        p.raw("ZREM");
        p.raw(e.key);
        p.raw(member(e, id));
    }

    // point_sub 索引登记"进入"的值频道，同一频道一个事务只发一条
    void enter_channel(const Table& t, const IndexEntry& e) {
        if (!t.schema.indexes[z(e.index)].point_sub) return;
        std::string channel = e.key + ":";
        append_sortable_token(e.value, channel);
        const auto [at, added] = channels_.insert(std::move(channel));
        if (added) value_chans_.next().raw(*at);
    }

    static void pack_field(Packer& p, const Schema& schema, int field, const char* row, bool whole_row) {
        p.raw(schema.fields[z(field)].name8);
        p.raw_from([&](std::string& out) { schema.append_text(field, row, whole_row, out); });
    }

    // 本事务读空过这一行在这个索引上的值的，是那条记录，没有是 nullptr。value 是它的值段
    static const Table::Absent* absent(const Table& t, int e, int index, std::string_view value) {
        if (!t.entry(e).repeated) return t.find_absent(index, value);
        const std::vector<const Table::Absent*> found = t.absents_of(e);
        const auto at = std::ranges::find(found, index, &Table::Absent::index);
        return at == found.end() ? nullptr : *at;
    }

    void add_writes(Table& t, const Table::Writes& writes) {
        row_prefix_ = t.key_prefix() + ":id:";
        std::vector<std::int64_t> changed_ids;  // 整表订阅要通知的行
        const auto changed = [&](int r) { changed_ids.push_back(t.entry(t.entry_of(r)).id); };
        for (const int r : writes.inserts) {
            add_insert(t, r);
            changed(r);
        }
        for (const int r : writes.updates) {
            if (!add_update(t, r)) changed(r);
        }
        for (const int r : writes.deletes) {
            add_delete(t, t.entry_of(r));
            changed(r);
        }
        if (t.schema.table_sub && !changed_ids.empty()) {
            Packer ids;
            ids.array(changed_ids.size());
            for (const std::int64_t id : changed_ids) ids.raw(Decimal(id));
            Packer& p = table_pubs_.next();
            p.array(2);
            p.raw({t.key_prefix(), ":table"});
            p.raw(ids.out);
        }
    }

    void add_insert(Table& t, int r) {
        const Schema& schema = t.schema;
        const char* row = t.row_data(r);
        const int cached = t.entry_of(r);
        const std::int64_t row_id = t.entry(cached).id;
        const Decimal id(row_id);
        const int seq = schema.seq_index;

        std::size_t used = 0;
        for (int i = 0; i < static_cast<int>(schema.indexes.size()); i++) {
            // 号由提交脚本发，member 由 HSETSEQ 拼
            if (i != seq) locate(t, i, row, entry(used++));
        }
        const IndexEntry& by_id = *std::ranges::find(entries_, t.id_index, &IndexEntry::index);
        add_absent_check(t, row_prefix_, absent(t, cached, t.id_index, by_id.value), id, " insert");
        for (std::size_t i = 0; i < used; i++) {
            const IndexEntry& e = entries_[i];
            if (schema.indexes[z(e.index)].unique) add_unique_check(t, e, absent(t, cached, e.index, e.value), id, " insert");
        }

        const int seq_field = seq < 0 ? -1 : schema.indexes[z(seq)].field;
        const std::size_t fields = schema.fields.size() - 1 - (seq < 0 ? 0 : 1);  // 除了 _version，还有号
        Packer& p = pushes_.next();
        if (seq < 0) {
            p.array(4 + 2 * fields);
            p.raw("HSET");
        } else {
            IndexEntry& e = entry(used);
            locate(t, seq, row, e);
            e.value.clear();
            schema.append_group_prefix(seq, row, e.value);
            p.array(10 + 2 * fields);
            p.raw("HSETSEQ");
            p.integer(seq_slot(t, e.value, row_id));
            p.raw(e.key);
            p.raw(e.value);
            p.raw_from([&](std::string& out) { append_row_id_token(row_id, out); });
        }
        p.raw({row_prefix_, id});
        p.raw("_version");
        p.raw(Decimal(first_version()));
        for (int f = 0; f < static_cast<int>(schema.fields.size()); f++) {
            if (f != schema.version_field && f != seq_field) pack_field(p, schema, f, row, true);
        }
        if (seq >= 0) {
            p.raw(schema.fields[z(seq_field)].name8);
            p.raw("");  // 占位，提交脚本填上号
        }
        for (std::size_t i = 0; i < used; i++) {
            enter_channel(t, entries_[i]);
            push_zadd(entries_[i], row_id);
        }
    }

    // 返回是不是只改了 hidden 的字段：整表订阅的客户端看不出变化，不用叫醒
    bool add_update(Table& t, int r) {
        const Schema& schema = t.schema;
        const int cached = t.entry_of(r);
        const char *row = t.row_data(r), *old = t.clean(cached);
        const std::int64_t row_id = t.entry(cached).id;
        const Decimal id(row_id);
        const std::int32_t version = schema.row_version(old);
        add_version_check(row_prefix_, id, version);

        changed_.clear();
        touched_.assign(schema.indexes.size(), false);
        bool quiet = !schema.quiet_fields.empty();
        for (int f = 0; f < static_cast<int>(schema.fields.size()); f++) {
            if (f == schema.version_field || !schema.field_changed(f, row, old)) continue;
            changed_.push_back(f);
            quiet = quiet && schema.quiet_fields[z(f)];
            for (const int i : schema.fields[z(f)].indexes) touched_[z(i)] = true;
        }
        if (schema.seq_index >= 0 && touched_[z(schema.seq_index)]) {
            const int seq_field = schema.indexes[z(schema.seq_index)].field;
            std::int64_t number;
            std::memcpy(&number, old + schema.fields[z(seq_field)].offset, sizeof number);
            if (number > 0 || schema.field_changed(seq_field, row, old)) {
                Ref error = import_attr("hetu.data.backend.base", "commit_seq_update_error_"), comp_name = to_str(schema.comp_name);
                Ref number_of_row = Ref::checked(PyLong_FromLongLong(row_id));
                raise_object(Ref::checked(PyObject_CallFunctionObjArgs(error.get(), comp_name.get(), schema.fields[z(seq_field)].name.get(), number_of_row.get(), nullptr)));
            }
        }

        // 值段变了的索引，新、旧位置各占一格，挨着放
        std::size_t used = 0;
        for (int i = 0; i < static_cast<int>(schema.indexes.size()); i++) {
            if (!touched_[z(i)]) continue;
            entry(used + 1);  // 先把两格都备好：不够时 entries_ 会搬家
            locate(t, i, old, entries_[used]);
            locate(t, i, row, entries_[used + 1]);
            if (entries_[used].value != entries_[used + 1].value) used += 2;
        }
        for (std::size_t i = 1; i < used; i += 2) {
            const IndexEntry& e = entries_[i];
            if (schema.indexes[z(e.index)].unique) add_unique_check(t, e, absent(t, cached, e.index, e.value), id, " update");
        }

        Packer& p = pushes_.next();
        p.array(4 + 2 * changed_.size());
        p.raw("HSET");
        p.raw({row_prefix_, id});
        p.raw("_version");
        p.raw(Decimal(version == kMaxVersion ? 1 : version + 1));
        for (const int f : changed_) pack_field(p, schema, f, row, false);
        for (std::size_t i = 0; i < used; i += 2) push_zrem(entries_[i], row_id);
        for (std::size_t i = 1; i < used; i += 2) {
            enter_channel(t, entries_[i]);
            push_zadd(entries_[i], row_id);
        }
        return quiet;
    }

    // 按数据库里的原值清索引
    void add_delete(Table& t, int cached) {
        const char* old = t.clean(cached);
        const std::int64_t row_id = t.entry(cached).id;
        const Decimal id(row_id);
        // 不分表：两张表里删了同一个 id，也只有一项
        if (deleted_ids_.find(static_cast<std::uint64_t>(row_id)) < 0) {
            deleted_ids_.add(static_cast<std::uint64_t>(row_id));
            Packer& p = deleted_.next();
            p.raw_from([&](std::string& out) { append_row_id_token(row_id, out); });
            p.yes();
        }
        add_version_check(row_prefix_, id, t.schema.row_version(old));
        for (int i = 0; i < static_cast<int>(t.schema.indexes.size()); i++) {
            locate(t, i, old, entry(0));
            push_zrem(entries_[0], row_id);
        }
        Packer& p = pushes_.next();
        p.array(2);
        p.raw("DEL");
        p.raw({row_prefix_, id});
    }

    IndexEntry& entry(std::size_t i) {
        if (i >= entries_.size()) entries_.resize(i + 1);
        return entries_[i];
    }

    // 这一组的计数器是这次要发号的第几个（从 1 起），把行登记上去
    std::uint64_t seq_slot(Table& t, std::string_view group_prefix, std::int64_t row_id) {
        const Schema& schema = t.schema;
        const Index& ix = schema.indexes[z(schema.seq_index)];
        // 见 RedisModelClient.seq_counter_key_
        std::string counter = t.key_prefix() + ":seq:" + ix.name8;
        for (std::size_t g = 0; g < ix.groups.size(); g++) {
            counter += g == 0 ? ':' : ',';
            counter += schema.fields[z(ix.groups[g])].name8;
        }
        if (!ix.groups.empty()) {
            counter += ':';
            for (const char c : group_prefix) {
                static constexpr char hex[] = "0123456789abcdef";
                counter += hex[static_cast<unsigned char>(c) >> 4];
                counter += hex[c & 15];
            }
        }
        const auto [at, added] = seq_slots_.try_emplace(counter, seq_allocs_.size());
        if (added) seq_allocs_.push_back({&t, std::move(counter), {}});
        seq_allocs_[at->second].ids.push_back(row_id);
        return at->second + 1;
    }

    Ref assemble() {
        Packer head;
        head.array(seq_allocs_.empty() ? 5 : 6);
        head.array(race_.count + range_.count + replaced_.count + strict_.count);
        Packer pushes, deleted, pubs, chans, allocs;
        pushes.array(pushes_.count);
        deleted.map(deleted_.count);
        pubs.array(table_pubs_.count);
        chans.array(value_chans_.count);
        // 没有号要发时不带这一段，提交脚本读到的是 nil
        if (!seq_allocs_.empty()) {
            allocs.array(seq_allocs_.size());
            for (const SeqAlloc& a : seq_allocs_) {
                allocs.array(2);
                allocs.raw(a.counter);
                allocs.integer(a.ids.size());
            }
        }
        const std::string* parts[] = {
            &head.out,    &race_.packer.out,    &range_.packer.out, &replaced_.packer.out,   &strict_.packer.out,
            &pushes.out,  &pushes_.packer.out,  &deleted.out,       &deleted_.packer.out,    &pubs.out,
            &table_pubs_.packer.out,            &chans.out,         &value_chans_.packer.out, &allocs.out,
        };
        std::size_t size = 0;
        for (const std::string* part : parts) size += part->size();
        Ref payload = Ref::checked(PyBytes_FromStringAndSize(nullptr, static_cast<Py_ssize_t>(size)));
        char* p = PyBytes_AS_STRING(payload.get());
        for (const std::string* part : parts) {
            std::memcpy(p, part->data(), part->size());
            p += part->size();
        }

        // 带 {CLU} 的 key，指明脚本在哪个分片上执行
        Ref keys = Ref::checked(PyList_New(1));
        PyList_SET_ITEM(keys.get(), 0, to_str(core_.cached()[0]->key_prefix() + ":id:1").release());
        Ref seq_rows = Ref::checked(PyList_New(0));
        for (const SeqAlloc& a : seq_allocs_) {
            Ref ids = Ref::checked(PyList_New(0));
            for (const std::int64_t id : a.ids) check(PyList_Append(ids.get(), Ref::checked(PyLong_FromLongLong(id)).get()));
            check(PyList_Append(seq_rows.get(), Ref::checked(PyTuple_Pack(2, a.table->comp_cls.get(), ids.get())).get()));
        }
        return Ref::checked(PyTuple_Pack(3, keys.get(), payload.get(), seq_rows.get()));
    }

    const SessionCore& core_;
    Section race_, range_, replaced_, strict_, pushes_, deleted_, table_pubs_, value_chans_;
    KeyChain deleted_ids_;
    std::unordered_set<std::string> channels_;
    std::vector<SeqAlloc> seq_allocs_;
    std::unordered_map<std::string, std::size_t> seq_slots_;

    // 每行都要用的，留着内存反复用
    std::string row_prefix_;
    std::vector<IndexEntry> entries_;
    std::vector<int> changed_;
    std::vector<bool> touched_;
};

}  // namespace

Ref build_commit(const SessionCore& core) { return CommitBuilder(core).build(); }

}  // namespace hetu
