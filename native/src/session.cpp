#include "session.hpp"

#include <algorithm>
#include <bit>
#include <cmath>

namespace hetu {

namespace {

constexpr std::size_t kLinearKeys = 16;  // 条目不超过这么多时逐个比
constexpr std::size_t kLinearRows = 32;  // 行不超过这么多时，按值找行直接扫一遍

// 各表要取的属性名，驻留一次
struct Names {
    PyObject* comp_cls = PyUnicode_InternFromString("comp_cls");
    PyObject* instance_name = PyUnicode_InternFromString("instance_name");
    PyObject* cluster_id = PyUnicode_InternFromString("cluster_id");
};

const Names& names() {
    static const Names all;
    return all;
}

Ref attr(PyObject* o, PyObject* name) { return Ref::checked(PyObject_GetAttr(o, name)); }

bool equal(PyObject* a, PyObject* b) {
    const int same = PyObject_RichCompareBool(a, b, Py_EQ);
    check(same);
    return same == 1;
}

std::size_t slot_of(std::uint64_t key, std::size_t slots) {
    // 雪花 id 只有低位不同，乘一个大奇数再取高位才散得开
    return static_cast<std::size_t>(key * 0x9E3779B97F4A7C15ULL >> (64 - std::countr_zero(slots)));
}

std::uint64_t mix(std::uint64_t hash, std::uint64_t value) { return (std::rotl(hash, 23) ^ value) * 0x9E3779B97F4A7C15ULL; }

std::uint64_t hash_bytes(std::string_view s) { return std::hash<std::string_view>{}(s); }

template <class T>
T load(const char* p) {
    T v;
    std::memcpy(&v, p, sizeof v);
    return v;
}

// numpy 的 a != b。和 field_changed 只差 NaN：NaN 和自己也不等，而没动过的 NaN 不算改动
bool differs(const Schema& s, int field, const char* a, const char* b) {
    if (s.field_changed(field, a, b)) return true;
    const Field& f = s.fields[static_cast<std::size_t>(field)];
    switch (f.kind) {
        case Kind::F32: return std::isnan(load<float>(a + f.offset));
        case Kind::F64: return std::isnan(load<double>(a + f.offset));
        case Kind::Other: {
            Ref value = Ref::checked(PyObject_GetItem(s.make_record(a).get(), f.name.get()));
            Ref nan = Ref::checked(PyObject_RichCompare(value.get(), value.get(), Py_NE));
            const int yes = PyObject_IsTrue(nan.get());
            check(yes);
            return yes == 1;
        }
        default: return false;
    }
}

bool is_changed(const Schema& s, const char* a, const char* b) {
    if (std::memcmp(a, b, s.row_size) == 0) return false;
    for (int i = 0; i < static_cast<int>(s.fields.size()); i++) {
        if (s.field_changed(i, a, b)) return true;
    }
    return false;
}

int find_id_index(const Schema& s) {
    for (std::size_t i = 0; i < s.indexes.size(); i++) {
        if (s.indexes[i].field == s.id_field) return static_cast<int>(i);
    }
    raise(PyExc_ValueError, "component %s has no index on id", s.comp_name.c_str());
}

Ref schema_of(PyObject* comp_cls) {
    static PyObject* fn = nullptr;
    if (!fn) fn = import_attr("hetu.data.rows", "schema_of").release();
    return Ref::checked(PyObject_CallOneArg(fn, comp_cls));
}

}  // namespace

// ---------------- KeyChain ----------------

int KeyChain::add(std::uint64_t key) {
    const int item = static_cast<int>(keys_.size());
    keys_.push_back(key);
    if (slots_.empty() ? keys_.size() > kLinearKeys : keys_.size() * 2 > slots_.size()) {
        slots_.assign(std::bit_ceil(keys_.size() * 4), -1);
        next_.clear();
        for (int i = 0; i <= item; i++) link(i);
    } else if (!slots_.empty()) {
        link(item);
    }
    return item;
}

void KeyChain::link(int item) {
    const std::uint64_t key = keys_[static_cast<std::size_t>(item)];
    std::size_t at = slot_of(key, slots_.size());
    while (slots_[at] >= 0 && keys_[static_cast<std::size_t>(slots_[at])] != key) at = (at + 1) & (slots_.size() - 1);
    next_.push_back(slots_[at]);
    slots_[at] = item;
}

int KeyChain::find(std::uint64_t key) const {
    if (slots_.empty()) {
        for (std::size_t i = keys_.size(); i-- > 0;) {
            if (keys_[i] == key) return static_cast<int>(i);
        }
        return -1;
    }
    std::size_t at = slot_of(key, slots_.size());
    while (slots_[at] >= 0 && keys_[static_cast<std::size_t>(slots_[at])] != key) at = (at + 1) & (slots_.size() - 1);
    return slots_[at];
}

int KeyChain::next(int item) const {
    if (!slots_.empty()) return next_[static_cast<std::size_t>(item)];
    const std::uint64_t key = keys_[static_cast<std::size_t>(item)];
    for (std::size_t i = static_cast<std::size_t>(item); i-- > 0;) {
        if (keys_[i] == key) return static_cast<int>(i);
    }
    return -1;
}

// ---------------- LocalIndex ----------------

bool LocalIndex::gone(std::int64_t id) const {
    const int i = ids_.find(static_cast<std::uint64_t>(id));
    if (i < 0) return false;
    const Item& item = items_[static_cast<std::size_t>(i)];
    return item.placed.in || item.moved.in;
}

void LocalIndex::add(Group& group, Mark Item::* mark, int item) {
    Mark& m = items_[static_cast<std::size_t>(item)].*mark;
    if (m.in) return;
    m.in = true;
    group.count++;
    group.unkeyed.push_back(item);
}

void LocalIndex::remove(Group& group, Mark Item::* mark, const std::vector<int>& items) {
    std::vector<int> gone;
    for (const int i : items) {
        Mark& m = items_[static_cast<std::size_t>(i)].*mark;
        if (m.in) group.count--;
        if (m.key >= 0) gone.push_back(m.key);
        m = {};
    }
    const auto before = [this](int a, int b) { return sort_key(a) < sort_key(b); };
    if (gone.size() * 8 < group.order.size()) {
        // 拿得少就逐个二分删，拿得多就整个过一遍
        for (const int key : gone) group.order.erase(std::ranges::lower_bound(group.order, key, before));
        return;
    }
    std::ranges::sort(gone, before);
    std::erase_if(group.order, [&](int key) { return std::ranges::binary_search(gone, key, before); });
}

void LocalIndex::sync() {
    const std::vector<std::int64_t>& log = table_.write_log();
    if (synced_ == log.size()) return;
    std::vector<int> written;
    for (; synced_ < log.size(); synced_++) {
        const std::int64_t id = log[synced_];
        int i = ids_.find(static_cast<std::uint64_t>(id));
        if (i < 0) {
            i = ids_.add(static_cast<std::uint64_t>(id));
            items_.push_back({id});
        }
        written.push_back(i);
    }
    // 同一行可能写过几次，只处理一次
    std::ranges::sort(written);
    written.erase(std::unique(written.begin(), written.end()), written.end());
    remove(placed_, &Item::placed, written);
    remove(moved_, &Item::moved, written);

    const Schema& schema = table_.schema;
    const Index& ix = schema.indexes[static_cast<std::size_t>(index_)];
    // 复合索引按值段比，单列索引按值比：两者只在 NaN 上不同，都照 Python 版
    std::string old_value, new_value;
    const auto has_moved = [&](const char* clean, const char* current) {
        if (ix.groups.empty()) return differs(schema, ix.field, clean, current);
        old_value.clear();
        new_value.clear();
        schema.append_index_value(index_, clean, old_value);
        schema.append_index_value(index_, current, new_value);
        return old_value != new_value;
    };
    for (const int i : written) {
        const int e = table_.find(items_[static_cast<std::size_t>(i)].id);
        // 本事务 insert 又删掉了，当它没插过；之后又从库里读到同一个 id 的，和没写过一样
        if (e < 0 || table_.entry(e).state == RowState::Clean) continue;
        const char* clean = table_.clean(e);
        if (table_.entry(e).state == RowState::Delete) {
            add(moved_, &Item::moved, i);
        } else if (!clean) {
            // 本事务 insert 的行在提交序号列上还没有号（是 0），它的位置要到提交时才定，不放进结果
            if (!ix.commit_seq) add(placed_, &Item::placed, i);
        } else {
            // 改了这一列的，两边都放；没改的两边都不放：它在数据库结果里的位置不变，取行时拿到的就是缓存里的当前值
            table_.each_row_of(e, [&](int r) {
                if (!has_moved(clean, table_.row_data(r))) return;
                add(placed_, &Item::placed, i);
                add(moved_, &Item::moved, i);
            });
        }
    }
}

std::vector<std::string> LocalIndex::encode(const std::vector<const char*>& rows, PyObject* sort_keys) const {
    const Schema& schema = table_.schema;
    std::vector<std::string> keys;
    keys.reserve(rows.size());
    if (!sort_keys) {
        for (const char* row : rows) {
            std::string& key = keys.emplace_back();
            schema.append_index_value(index_, row, key);
            key += '\0';
            append_row_id_token(schema.row_id(row), key);
        }
        return keys;
    }
    std::string data;
    data.reserve(rows.size() * schema.row_size);
    for (const char* row : rows) data.append(row, schema.row_size);
    Ref encoded = Ref::checked(PyObject_CallOneArg(sort_keys, schema.make_rows(data.data(), rows.size()).get()));
    Ref list = Ref::checked(PySequence_Fast(encoded.get(), "sort_keys must return a list of bytes"));
    if (static_cast<std::size_t>(PySequence_Fast_GET_SIZE(list.get())) != rows.size()) {
        raise(PyExc_ValueError, "sort_keys returned a wrong number of keys");
    }
    for (Py_ssize_t i = 0; i < PySequence_Fast_GET_SIZE(list.get()); i++) {
        PyObject* key = PySequence_Fast_GET_ITEM(list.get(), i);
        if (!PyBytes_Check(key)) raise(PyExc_TypeError, "sort_keys must return a list of bytes");
        keys.emplace_back(bytes_view(key));
    }
    return keys;
}

void LocalIndex::add_sort_keys(Group& group, Mark Item::* mark, PyObject* sort_keys) {
    // 拿掉又放回来的登记过几次
    std::ranges::sort(group.unkeyed);
    group.unkeyed.erase(std::unique(group.unkeyed.begin(), group.unkeyed.end()), group.unkeyed.end());
    std::vector<int> items;
    std::vector<const char*> rows;
    for (const int i : group.unkeyed) {
        const Item& item = items_[static_cast<std::size_t>(i)];
        const int e = (item.*mark).in && (item.*mark).key < 0 ? table_.find(item.id) : -1;
        if (e < 0) continue;  // 后来又拿掉了，或者行已经从缓存里删了、还没同步到
        const auto add_row = [&](const char* row) {
            items.push_back(i);
            rows.push_back(row);
        };
        if (mark == &Item::moved) add_row(table_.clean(e));
        // 同一个 id 有几行时每行都有排序键，记在条目上的是最后一行的
        else table_.each_row_of(e, [&](int r) { add_row(table_.row_data(r)); });
    }
    if (!rows.empty()) {
        std::vector<std::string> keys = encode(rows, sort_keys);
        const auto before = [this](int a, int b) { return sort_key(a) < sort_key(b); };
        // 和 remove 一样：加得少就逐个二分插，加得多就整个重排
        const bool few = rows.size() * 8 < group.order.size();
        for (std::size_t k = 0; k < rows.size(); k++) {
            Item& item = items_[static_cast<std::size_t>(items[k])];
            const int key = static_cast<int>(keys_.size());
            keys_.push_back({std::move(keys[k]), item.id});
            (item.*mark).key = key;
            group.order.insert(few ? std::ranges::upper_bound(group.order, key, before) : group.order.end(), key);
        }
        if (!few) std::ranges::sort(group.order, before);
    }
    group.unkeyed.clear();
}

std::span<const int> LocalIndex::between(Group& group, Mark Item::* mark, std::string_view lo, std::string_view hi, PyObject* sort_keys) {
    if (!group.unkeyed.empty()) add_sort_keys(group, mark, sort_keys);
    const auto from = std::partition_point(group.order.begin(), group.order.end(), [&](int k) { return std::string_view(sort_key(k).bytes) < lo; });
    const auto to = std::partition_point(from, group.order.end(), [&](int k) { return std::string_view(sort_key(k).bytes) <= hi; });
    return {from, to};
}

// ---------------- Table：行 ----------------

Table::Table(SessionCore& owner, PyObject* table_ref, PyObject* cls)
    : ref(Ref::borrow(table_ref)),
      comp_cls(Ref::borrow(cls)),
      instance(attr(table_ref, names().instance_name)),
      cluster(attr(table_ref, names().cluster_id)),
      schema_object(schema_of(cls)),
      schema(schema_from(schema_object.get())),
      id_index(find_id_index(schema)),
      owner_(owner) {}

const std::string& Table::key_prefix() {
    if (key_prefix_.empty()) {
        Ref id = Ref::checked(PyObject_Str(cluster.get()));
        key_prefix_ += utf8_view(instance.get());
        key_prefix_ += ':';
        key_prefix_ += schema.comp_name;
        key_prefix_ += ":{CLU";
        key_prefix_ += utf8_view(id.get());
        key_prefix_ += '}';
    }
    return key_prefix_;
}

int Table::find(std::int64_t id) const {
    const int e = ids_.find(static_cast<std::uint64_t>(id));
    return e >= 0 && entry(e).row >= 0 ? e : -1;
}

void Table::open() {
    if (cached_) return;
    cached_ = true;
    owner_.cached_.push_back(this);
    // 多数事务一张表只有一两行
    cells_.reserve(4 * schema.row_size);
    rows_.reserve(4);
    entries_.reserve(4);
}

int Table::add_cell(const char* row) {
    const std::size_t at = cells_.size() / schema.row_size;
    cells_.insert(cells_.end(), row, row + schema.row_size);
    return static_cast<int>(at);
}

void Table::add_clean(const char* data, std::size_t n) {
    open();
    int at = static_cast<int>(cells_.size() / schema.row_size);
    cells_.insert(cells_.end(), data, data + n * schema.row_size);
    for (std::size_t i = 0; i < n; i++, at++) {
        const std::int64_t id = schema.row_id(cell(at));
        int e = find(id);
        if (e >= 0) {
            // 同一批里读到了两次
            entries_[static_cast<std::size_t>(e)].clean = at;
            entries_[static_cast<std::size_t>(e)].repeated = true;
        } else {
            e = ids_.add(static_cast<std::uint64_t>(id));
            entries_.push_back({id, static_cast<int>(rows_.size()), at, RowState::Clean, false});
        }
        rows_.push_back({at, e});
    }
}

void Table::add_insert(const char* row) {
    open();
    const std::int64_t id = schema.row_id(row);
    int e = find(id);
    if (e < 0) {
        e = ids_.add(static_cast<std::uint64_t>(id));
        entries_.push_back({id, static_cast<int>(rows_.size()), -1, RowState::Insert, false});
        dirty_++;
    } else {
        // 删掉的行又用同一个 id insert。SessionRepository 不让这么做，IdentityMap 不管
        Entry& entry = entries_[static_cast<std::size_t>(e)];
        if (entry.state == RowState::Clean) dirty_++;
        entry.state = RowState::Insert;
        entry.repeated = true;
    }
    rows_.push_back({add_cell(row), e});
    write_log_.push_back(id);
}

void Table::update(int e, const char* row) {
    Entry& entry = entries_[static_cast<std::size_t>(e)];
    Row& cached = rows_[static_cast<std::size_t>(entry.row)];
    for (std::size_t i = 0; i < value_indexes_.size(); i++) {
        ValueIndex* values = value_indexes_[i].get();
        if (!values || values->synced <= entry.row || same_value(static_cast<int>(i), cell(cached.cell), row)) continue;
        values->values.add(value_hash(static_cast<int>(i), row));
        values->rows.push_back(entry.row);
    }
    if (cached.cell == entry.clean) {
        cached.cell = add_cell(row);  // 数据库态留在原来那一格
    } else {
        std::memcpy(cells_.data() + static_cast<std::size_t>(cached.cell) * schema.row_size, row, schema.row_size);
    }
    if (entry.state == RowState::Clean) dirty_++;
    if (entry.state != RowState::Insert) entry.state = RowState::Update;
    write_log_.push_back(entry.id);
}

void Table::mark_deleted(int e) {
    Entry& entry = entries_[static_cast<std::size_t>(e)];
    write_log_.push_back(entry.id);
    if (entry.clean >= 0) {
        if (entry.state == RowState::Clean) dirty_++;
        entry.state = RowState::Delete;
        return;
    }
    // 数据库里没有的行直接忘掉。按有没有数据库态判断、不按 INSERT 状态，原因见 IdentityMap.mark_deleted
    dirty_--;
    for (std::size_t r = static_cast<std::size_t>(entry.row); r < rows_.size(); r++) {
        if (rows_[r].entry != e) continue;
        rows_[r].entry = -1;
        dropped_++;
        if (!entry.repeated) break;
    }
    entry.row = -1;
}

Table::Writes Table::writes() const {
    Writes out;
    if (!dirty()) return out;
    for (int r = 0; r < static_cast<int>(rows_.size()); r++) {
        const Row& row = rows_[static_cast<std::size_t>(r)];
        if (row.entry < 0) continue;
        const Entry& e = entry(row.entry);
        switch (e.state) {
            case RowState::Clean: break;
            case RowState::Insert: out.inserts.push_back(r); break;
            case RowState::Update: (is_changed(schema, cell(row.cell), cell(e.clean)) ? out.updates : out.reverted).push_back(r); break;
            case RowState::Delete: out.deletes.push_back(r); break;
        }
    }
    return out;
}

// ---------------- Table：按值找行 ----------------

bool Table::same_value(int index, const char* a, const char* b) const {
    const Index& ix = schema.indexes[static_cast<std::size_t>(index)];
    for (const int g : ix.groups) {
        if (differs(schema, g, a, b)) return false;
    }
    return !differs(schema, ix.field, a, b);
}

std::uint64_t Table::value_hash(int index, const char* row) const {
    const Index& ix = schema.indexes[static_cast<std::size_t>(index)];
    const auto hash_field = [&](int field) -> std::uint64_t {
        const Field& f = schema.fields[static_cast<std::size_t>(field)];
        const char* p = row + f.offset;
        switch (f.kind) {
            // 0.0 和 -0.0 相等
            case Kind::F32: return hash_bytes(load<float>(p) == 0 ? std::string_view() : std::string_view(p, f.size));
            case Kind::F64: return hash_bytes(load<double>(p) == 0 ? std::string_view() : std::string_view(p, f.size));
            case Kind::Other: return 0;  // 靠找到之后核对
            default: return hash_bytes({p, f.size});
        }
    };
    std::uint64_t hash = hash_field(ix.field);
    for (const int g : ix.groups) hash = mix(hash, hash_field(g));
    return hash;
}

template <class F>
bool Table::any_match(int index, const char* value, F&& found) {
    const auto accept = [&](int r) {
        const Row& row = rows_[static_cast<std::size_t>(r)];
        return row.entry >= 0 && entry(row.entry).state != RowState::Delete && same_value(index, cell(row.cell), value) && found(r);
    };
    if (rows_.size() <= kLinearRows) {
        for (int r = 0; r < static_cast<int>(rows_.size()); r++) {
            if (accept(r)) return true;
        }
        return false;
    }
    if (value_indexes_.empty()) value_indexes_.resize(schema.indexes.size());
    std::unique_ptr<ValueIndex>& slot = value_indexes_[static_cast<std::size_t>(index)];
    if (!slot) slot = std::make_unique<ValueIndex>();
    ValueIndex& values = *slot;
    for (; values.synced < static_cast<int>(rows_.size()); values.synced++) {
        values.values.add(value_hash(index, row_data(values.synced)));
        values.rows.push_back(values.synced);
    }
    for (int i = values.values.find(value_hash(index, value)); i >= 0; i = values.values.next(i)) {
        if (accept(values.rows[static_cast<std::size_t>(i)])) return true;
    }
    return false;
}

std::vector<int> Table::match(int index, const char* value) {
    std::vector<int> found;
    any_match(index, value, [&](int r) {
        found.push_back(r);
        return false;
    });
    std::ranges::sort(found);
    found.erase(std::unique(found.begin(), found.end()), found.end());
    return found;
}

int Table::unique_conflict(const char* row, const char* old) {
    for (int i = 0; i < static_cast<int>(schema.indexes.size()); i++) {
        const Index& ix = schema.indexes[static_cast<std::size_t>(i)];
        if (!ix.unique || i == id_index) continue;
        const auto changed = [&](int field) { return !old || schema.field_changed(field, row, old); };
        if (!changed(ix.field) && std::ranges::none_of(ix.groups, changed)) continue;
        if (any_match(i, row, [](int) { return true; })) return i;
    }
    return -1;
}

LocalIndex* Table::local_index(int index) {
    if (write_log_.empty()) return nullptr;
    if (local_indexes_.empty()) local_indexes_.resize(schema.indexes.size());
    std::unique_ptr<LocalIndex>& local = local_indexes_[static_cast<std::size_t>(index)];
    if (!local) local = std::make_unique<LocalIndex>(*this, index);
    local->sync();
    return local.get();
}

// ---------------- Table：读空记录 ----------------

namespace {

std::uint64_t absent_hash(int index, std::string_view value) { return mix(hash_bytes(value), static_cast<std::uint64_t>(index)); }

}  // namespace

const Table::Absent* Table::find_absent(int index, std::string_view value) const {
    if (absents_.empty()) return nullptr;
    for (int i = absent_values_.find(absent_hash(index, value)); i >= 0; i = absent_values_.next(i)) {
        const Absent& a = absents_[static_cast<std::size_t>(i)];
        if (a.index == index && a.value == value) return &a;
    }
    return nullptr;
}

void Table::mark_absent(int index, std::string_view value, std::unique_ptr<Observation> seen) {
    if (const Absent* found = find_absent(index, value)) {
        if (!found->seen) const_cast<Absent*>(found)->seen = std::move(seen);
        return;
    }
    absent_values_.add(absent_hash(index, value));
    absents_.push_back({index, std::string(value), std::move(seen)});
}

void Table::note_absent_id() {
    if (has_absent_ids_) return;
    has_absent_ids_ = true;
    owner_.with_absent_ids_.push_back(this);
}

// 这个 id 在主键索引上的值段：借一行空的编出来
std::string Table::id_value(std::int64_t id) const {
    std::string row(schema.row_size, '\0'), value;
    std::memcpy(row.data() + schema.fields[static_cast<std::size_t>(schema.id_field)].offset, &id, sizeof id);
    schema.append_index_value(id_index, row.data(), value);
    return value;
}

bool Table::observed_absent_id(std::int64_t id) const { return !absents_.empty() && find_absent(id_index, id_value(id)); }

void Table::mark_absent_id(std::int64_t id) {
    const std::string value = id_value(id);
    mark_absent(id_index, value);
    Absent* absent = const_cast<Absent*>(find_absent(id_index, value));
    if (absent->by_id) return;
    absent->by_id = true;
    note_absent_id();
    absent_ids_.push_back(id);
}

void Table::mark_odd_absent_id(PyObject* id) {
    if (!odd_absent_ids) odd_absent_ids = Ref::checked(PySet_New(nullptr));
    check(PySet_Add(odd_absent_ids.get(), id));
    note_absent_id();
}

std::vector<int> Table::absent_indexes(int e) const {
    std::vector<int> found;
    if (absents_.empty()) return found;
    std::string value;
    each_row_of(e, [&](int r) {
        std::vector<int> here;
        for (int i = 0; i < static_cast<int>(schema.indexes.size()); i++) {
            if (!schema.indexes[static_cast<std::size_t>(i)].unique) continue;
            value.clear();
            schema.append_index_value(i, row_data(r), value);
            if (find_absent(i, value)) here.push_back(i);
        }
        // 同一个 id 有几行时，算最后一个有读空列的，同 Python 版按 id 存、后面的盖掉前面的
        if (!here.empty()) found = std::move(here);
    });
    return found;
}

std::vector<std::int64_t> Table::absent_ids_to_check() const {
    std::vector<std::int64_t> ids;
    for (const std::int64_t id : absent_ids_) {
        const int e = find(id);
        if (e < 0 || entry(e).state != RowState::Insert) ids.push_back(id);
    }
    std::ranges::sort(ids);
    return ids;
}

// ---------------- Table：区间观察 ----------------

void Table::add_observation(Observation seen) {
    std::uint64_t hash = mix(hash_bytes(seen.lo), hash_bytes(seen.hi));
    hash = mix(hash, static_cast<std::uint64_t>(seen.index));
    hash = mix(hash, seen.ids.size());
    hash = mix(hash, static_cast<std::uint64_t>(seen.count));
    for (int i = observation_hashes_.find(hash); i >= 0; i = observation_hashes_.next(i)) {
        const Observation& o = observations_[static_cast<std::size_t>(i)];
        if (o.index == seen.index && o.lo == seen.lo && o.hi == seen.hi && o.ids == seen.ids && o.members == seen.members && o.missing == seen.missing &&
            o.rows_only == seen.rows_only && o.count == seen.count) {
            return;
        }
    }
    if (observations_.empty()) owner_.observed_.push_back(this);
    observation_hashes_.add(hash);
    observations_.push_back(std::move(seen));
}

Table::UniqueWrites Table::unique_writes(int index) const {
    UniqueWrites out;
    std::string value, clean_value;
    for (const Row& row : rows_) {
        if (row.entry < 0) continue;
        const Entry& e = entry(row.entry);
        if (e.state == RowState::Clean) continue;
        if (e.clean >= 0) {
            clean_value.clear();
            schema.append_index_value(index, cell(e.clean), clean_value);
        }
        if (e.state == RowState::Delete) {
            out.freed.push_back(clean_value);
            continue;
        }
        value.clear();
        schema.append_index_value(index, cell(row.cell), value);
        if (e.clean >= 0 && value == clean_value) continue;
        out.written.push_back(value);
        if (e.clean >= 0) out.freed.push_back(clean_value);
    }
    std::ranges::sort(out.written);
    std::ranges::sort(out.freed);
    return out;
}

std::vector<const Observation*> Table::observations_to_check() const {
    std::vector<std::pair<int, UniqueWrites>> writes;  // 按索引存。一次提交每个索引只扫一遍缓存
    const auto implied = [&](const Observation& o) {
        if (!o.point || o.count >= 0 || !schema.indexes[static_cast<std::size_t>(o.index)].unique) return false;
        if (o.ids.size() == 1) {
            const int e = find(o.ids[0]);
            return e >= 0 && entry(e).clean >= 0;
        }
        if (!o.ids.empty() || !find_absent(o.index, o.value)) return false;
        auto at = std::ranges::find(writes, o.index, &std::pair<int, UniqueWrites>::first);
        if (at == writes.end()) at = writes.insert(at, {o.index, unique_writes(o.index)});
        return std::ranges::binary_search(at->second.written, o.value) && !std::ranges::binary_search(at->second.freed, o.value);
    };
    std::vector<const Observation*> out;
    for (const Observation& o : observations_) {
        if (!o.rows_only && !implied(o)) out.push_back(&o);
    }
    return out;
}

int Table::traverse(visitproc visit, void* arg) const {
    Py_VISIT(ref.get());
    Py_VISIT(comp_cls.get());
    Py_VISIT(instance.get());
    Py_VISIT(cluster.get());
    Py_VISIT(schema_object.get());
    Py_VISIT(odd_absents.get());
    Py_VISIT(odd_absent_ids.get());
    for (const Absent& a : absents_) {
        if (a.seen) Py_VISIT(a.seen->py.get());
    }
    for (const Observation& o : observations_) Py_VISIT(o.py.get());
    return 0;
}

// ---------------- SessionCore ----------------

Table* SessionCore::find(PyObject* ref) const {
    for (const auto& t : tables_) {
        if (t->ref.get() == ref) return t.get();
    }
    if (tables_.empty()) return nullptr;
    // 内容相等的另一个对象。组件不同就肯定不等，不用去调 TableReference 的 __eq__
    Ref comp_cls = attr(ref, names().comp_cls);
    for (const auto& t : tables_) {
        if (t->comp_cls.get() == comp_cls.get() && equal(t->ref.get(), ref)) return t.get();
    }
    return nullptr;
}

Table& SessionCore::table(PyObject* ref) {
    if (Table* t = find(ref)) return *t;
    Ref comp_cls = attr(ref, names().comp_cls);
    return *tables_.emplace_back(std::make_unique<Table>(*this, ref, comp_cls.get()));
}

void SessionCore::join(Table& t) const {
    // 比过一次就不用再比：同组是等价关系，先来的表换了也还是同一组。还没有表时不算比过，之后先来的可能是别的组
    const Table* other = first();
    if (t.joined_ || !other) return;
    if (!equal(other->instance.get(), t.instance.get()) || !equal(other->cluster.get(), t.cluster.get())) {
        raise(PyExc_AssertionError, "%S has different transaction context", t.ref.get());
    }
    t.joined_ = true;
}

bool SessionCore::dirty() const {
    return std::ranges::any_of(cached_, [](const Table* t) { return t->dirty(); });
}

const Table* SessionCore::first() const { return !cached_.empty() ? cached_[0] : !observed_.empty() ? observed_[0] : nullptr; }

int SessionCore::traverse(visitproc visit, void* arg) const {
    for (const auto& t : tables_) {
        if (const int r = t->traverse(visit, arg)) return r;
    }
    return 0;
}

}  // namespace hetu
