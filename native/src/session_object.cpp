// core.SessionCore：事务缓存给 Python 用的样子。方法和 IdentityMap（idmap.py）同名、同参数、同返回值、同异常，
// SessionRepository 不用改就能用。参数只按位置给（filter 除外）。
//
// 这里只做转换，语义在 session.cpp。少见的参数类型借 numpy、Python 比较，结果才会和 Python 版一样。
#include "commit.hpp"
#include "query.hpp"
#include "session.hpp"

#include <algorithm>
#include <cmath>

namespace hetu {

namespace {

struct CoreObject {
    PyObject_HEAD
    SessionCore core;
};

PyTypeObject* core_type = nullptr;
PyTypeObject* local_index_type = nullptr;
PyTypeObject* local_rows_type = nullptr;

SessionCore& core_of(PyObject* self) { return reinterpret_cast<CoreObject*>(self)->core; }

std::size_t z(int i) { return static_cast<std::size_t>(i); }

Ref none() { return Ref::borrow(Py_None); }
Ref boolean(bool b) { return Ref::borrow(b ? Py_True : Py_False); }
Ref integer(std::int64_t v) { return Ref::checked(PyLong_FromLongLong(v)); }
Ref attr(PyObject* o, const char* name) { return Ref::checked(PyObject_GetAttrString(o, name)); }
Ref new_list() { return Ref::checked(PyList_New(0)); }
Ref new_dict() { return Ref::checked(PyDict_New()); }

template <class... Items>
Ref tuple(const Items&... items) {
    return Ref::checked(PyTuple_Pack(sizeof...(items), items.get()...));
}

void append(const Ref& list, const Ref& item) { check(PyList_Append(list.get(), item.get())); }
void put(const Ref& dict, const Ref& key, const Ref& value) { check(PyDict_SetItem(dict.get(), key.get(), value.get())); }

bool truth(PyObject* o) {
    const int yes = PyObject_IsTrue(o);
    check(yes);
    return yes == 1;
}

PyObject* state_object(RowState state) {
    static PyObject* states[4] = {};
    PyObject*& found = states[static_cast<int>(state)];
    if (!found) found = Ref::checked(PyObject_CallFunction(import_attr("hetu.data.backend.idmap", "RowState").get(), "i", static_cast<int>(state))).release();
    return found;
}

// ---------------- 参数 ----------------

// 行 id。没有哪个 int64 等于它的（超出范围、字符串……）返回 false：缓存里不会有这样的行
bool to_id(PyObject* o, std::int64_t& id) {
    if (Ref number = PyLong_Check(o) ? Ref::borrow(o) : Ref::steal(PyNumber_Index(o))) {
        int overflow;
        id = PyLong_AsLongLongAndOverflow(number.get(), &overflow);
        return overflow == 0;
    }
    PyErr_Clear();
    const double d = PyFloat_AsDouble(o);  // 5.0 等于 5
    if (d == -1 && PyErr_Occurred()) {
        PyErr_Clear();
        return false;
    }
    if (std::fabs(d) >= 9.2e18 || d != std::floor(d)) return false;
    id = static_cast<std::int64_t>(d);
    return true;
}

int find_row(const Table* t, PyObject* id) {
    std::int64_t v;
    return t && to_id(id, v) ? t->find(v) : -1;
}

int find_index(const Table& t, PyObject* name) {
    const int i = t.schema.find_index(name);
    if (i < 0) raise(PyExc_KeyError, "%S", name);
    return i;
}

void check_single(PyObject* row) {
    if (PyArray_Check(row) && PyArray_NDIM(reinterpret_cast<PyArrayObject*>(row)) != 0) {
        raise(PyExc_AssertionError, "%s", "不能用np.recarry类型，请用np.recarry[0]转换为record");
    }
}

// 一行或一批行的数据，挨着放。dtype 对不上抛 AssertionError
struct Rows {
    const char* data;
    std::size_t count;
    Ref held;
};

Rows rows_of(const Table& t, PyObject* rows) {
    auto* array = reinterpret_cast<PyArrayObject*>(rows);
    if (!PyArray_Check(rows) || PyArray_NDIM(array) == 0) return {t.schema.record_data(rows), 1, {}};
    PyArray_Descr* descr = PyArray_DESCR(array);
    if (!t.schema.same_layout(descr)) {
        Ref dtype = attr(t.comp_cls.get(), "dtypes");
        raise(PyExc_AssertionError, "row dtype(%S) does not match component class (%s, %S)", descr, t.schema.comp_name.c_str(), dtype.get());
    }
    Ref flat = PyArray_IS_C_CONTIGUOUS(array) ? Ref::borrow(rows) : Ref::checked(PyArray_NewCopy(array, NPY_CORDER));
    return {PyArray_BYTES(reinterpret_cast<PyArrayObject*>(flat.get())), static_cast<std::size_t>(PyArray_SIZE(array)), flat};
}

Ref rows_object(const Table& t, const std::vector<int>& rows) {
    std::string data;
    data.reserve(rows.size() * t.schema.row_size);
    for (const int r : rows) data.append(t.row_data(r), t.schema.row_size);
    return t.schema.make_rows(data.data(), rows.size());
}

// value 原样放得进这一列就写进 q.probe。越界、带小数、超过列宽、结尾有 \x00、NaN、类型对不上的都返回 false
bool put_exact(const Schema& s, int field, PyObject* value, Query& q) {
    const Field& f = s.fields[z(field)];
    char* p = q.probe.data() + f.offset;
    if (f.kind != Kind::F32 && f.kind != Kind::F64) return f.kind != Kind::Other && put_group_value(s, field, value, q);
    double d;
    if (PyFloat_Check(value)) {
        d = PyFloat_AS_DOUBLE(value);
    } else if (PyArray_IsScalar(value, Float)) {
        float narrow;
        PyArray_ScalarAsCtype(value, &narrow);
        d = narrow;
    } else {
        return false;
    }
    if (f.kind == Kind::F64) {
        std::memcpy(p, &d, sizeof d);
        return d == d;
    }
    const float v = static_cast<float>(d);
    std::memcpy(p, &v, sizeof v);
    return v == d;
}

// 少见的类型：借 numpy 写进去再读出来，还等于原来的值就是放得进。字符串不用试：放得进的 put_exact 都收了，剩下的
// 落单的代理字符放得进去，却编不成索引上的值段
bool put_by_numpy(const Schema& s, int field, PyObject* value, Query& q) {
    const Kind kind = s.fields[z(field)].kind;
    if (kind == Kind::Str || kind == Kind::Bytes) return false;
    PyObject* name = s.fields[z(field)].name.get();
    Ref record = s.make_record(q.probe.data());
    if (PyObject_SetItem(record.get(), name, value) < 0) {
        PyErr_Clear();
        return false;
    }
    Ref back = Ref::checked(PyObject_CallMethod(Ref::checked(PyObject_GetItem(record.get(), name)).get(), "item", nullptr));
    const int same = PyObject_RichCompareBool(back.get(), value, Py_EQ);
    check(same);
    if (same == 1) q.probe.assign(s.record_data(record.get()), s.row_size);
    return same == 1;
}

// numpy 标量归一成 python 值，同 idmap._norm。np.str_、np.bytes_ 的 item() 会去掉结尾的 \x00，不能省
Ref plain(PyObject* value) {
    if (!PyArray_CheckScalar(value) || PyArray_Check(value)) return Ref::borrow(value);
    return Ref::checked(PyObject_CallMethod(value, "item", nullptr));
}

// unique_key_of_query_ 形式的值（单列索引是值，复合索引是 (分组值…, 值)）→ 值段。放不进列里的返回 false：没有行
// 会等于它
bool to_segment(const Table& t, int index, PyObject* raw, std::string& out) {
    Ref normalized = PyArray_IsScalar(raw, Character) ? plain(raw) : Ref::borrow(raw);
    PyObject* value = normalized.get();
    const Index& ix = t.schema.indexes[z(index)];
    Query q;
    reset_query(t.schema, index, q);
    const auto put_value = [&](int field, PyObject* v) { return put_exact(t.schema, field, v, q) || put_by_numpy(t.schema, field, v, q); };
    if (ix.groups.empty()) {
        if (!put_value(ix.field, value)) return false;
    } else {
        const Py_ssize_t n = static_cast<Py_ssize_t>(ix.groups.size());
        if (!PyTuple_Check(value) || PyTuple_GET_SIZE(value) != n + 1) return false;
        for (Py_ssize_t i = 0; i < n; i++) {
            if (!put_value(ix.groups[static_cast<std::size_t>(i)], PyTuple_GET_ITEM(value, i))) return false;
        }
        if (!put_value(ix.field, PyTuple_GET_ITEM(value, n))) return false;
    }
    t.schema.append_index_value(index, q.probe.data(), out);
    return true;
}

// 放不进列里的值在 odd_absents 里的键，同 IdentityMap 的读空记录
Ref odd_key(PyObject* index_name, PyObject* value) { return tuple(Ref::borrow(index_name), plain(value)); }

}  // namespace

// ---------------- RangeObservation ----------------

namespace {

std::string_view bytes_item(PyObject* pair, Py_ssize_t i) {
    if (!PyTuple_Check(pair) || PyTuple_GET_SIZE(pair) != 2 || !PyBytes_Check(PyTuple_GET_ITEM(pair, i))) raise(PyExc_TypeError, "expected a pair of bytes, got %R", pair);
    return bytes_view(PyTuple_GET_ITEM(pair, i));
}

// bounds 的一端，去掉开头的 "["
std::string_view bound_item(PyObject* bounds, Py_ssize_t i) {
    const std::string_view bound = bytes_item(bounds, i);
    if (bound.empty() || bound[0] != '[') raise(PyExc_ValueError, "range bounds must start with '[', got %R", bounds);
    return bound.substr(1);
}

template <class F>
void each_item(PyObject* o, F&& f) {
    Ref list = Ref::checked(PySequence_Fast(o, "expected a list"));
    for (Py_ssize_t i = 0; i < PySequence_Fast_GET_SIZE(list.get()); i++) f(PySequence_Fast_GET_ITEM(list.get(), i));
}

std::int64_t int64_of(PyObject* o) {
    const std::int64_t v = PyLong_AsLongLong(o);
    if (v == -1 && PyErr_Occurred()) throw PyError{};
    return v;
}

PyObject* observation_type() {
    static PyObject* type = nullptr;
    if (!type) type = import_attr("hetu.data.backend.idmap", "RangeObservation").release();
    return type;
}

}  // namespace

Observation observation_from(const Table& t, PyObject* o) {
    Observation seen;
    seen.py = Ref::borrow(o);
    seen.index = find_index(t, attr(o, "index_name").get());
    Ref bounds = attr(o, "bounds"), query = attr(o, "query"), key = attr(o, "key");
    seen.lo = bound_item(bounds.get(), 0);
    seen.hi = bound_item(bounds.get(), 1);
    seen.query_lo = bytes_item(query.get(), 0);
    seen.query_hi = bytes_item(query.get(), 1);
    seen.key = utf8_view(key.get());
    each_item(attr(o, "ids").get(), [&](PyObject* id) { seen.ids.push_back(int64_of(id)); });
    each_item(attr(o, "missing").get(), [&](PyObject* id) { seen.missing.push_back(int64_of(id)); });
    each_item(attr(o, "members").get(), [&](PyObject* member) {
        if (!PyBytes_Check(member)) raise(PyExc_TypeError, "members must be bytes");
        seen.members.push_back(bytes_view(member));
    });
    Ref point = attr(o, "point"), count = attr(o, "count");
    // 放不进列里的点查值按"不是点查"记：没有行会等于它，提交时不会由 unique 检查保证，照常校验区间
    seen.point = point.get() != Py_None && to_segment(t, seen.index, point.get(), seen.value);
    if (count.get() != Py_None) seen.count = int64_of(count.get());
    seen.rows_only = truth(attr(o, "rows_only").get());
    seen.absent = truth(attr(o, "absent").get());
    return seen;
}

Ref observation_object(const Table& t, const Observation& seen) {
    if (seen.py) return seen.py;
    const Index& ix = t.schema.indexes[z(seen.index)];
    Ref ids = new_list(), missing = new_list(), members = new_list();
    for (const std::int64_t id : seen.ids) append(ids, integer(id));
    for (const std::int64_t id : seen.missing) append(missing, integer(id));
    for (std::size_t i = 0; i < seen.members.size(); i++) append(members, to_bytes(seen.members[i]));
    Ref bounds = tuple(to_bytes("[" + seen.lo), to_bytes("[" + seen.hi)), query = tuple(to_bytes(seen.query_lo), to_bytes(seen.query_hi));
    Ref count = seen.count < 0 ? none() : integer(seen.count);
    // Python 版的 get 会把它原样登记回来。没有点查的值，提交时就认不出这个点已经由 unique 检查保证，会多校验一次区间
    Ref point = seen.point ? t.schema.index_value_key(seen.index, seen.value) : Ref();
    if (!point) point = none();
    return Ref::checked(PyObject_CallFunctionObjArgs(observation_type(), ix.name.get(), ids.get(), bounds.get(), members.get(), query.get(), point.get(), missing.get(),
                                                     boolean(seen.rows_only).get(), to_str(seen.key).get(), count.get(), boolean(seen.absent).get(), nullptr));
}

namespace {

// ---------------- 行 ----------------

Ref add_clean(SessionCore& core, PyObject* const* a) {
    Table& t = core.table(a[0]);
    core.join(t);
    const Rows rows = rows_of(t, a[1]);
    std::string existing;
    for (std::size_t i = 0; i < rows.count; i++) {
        const char* row = rows.data + i * t.schema.row_size;
        if (t.find(t.schema.row_id(row)) >= 0) existing.append(row, t.schema.row_size);
    }
    if (!existing.empty()) {
        Ref found = t.schema.make_rows(existing.data(), existing.size() / t.schema.row_size);
        Ref ids = Ref::checked(PyObject_GetItem(found.get(), t.schema.fields[z(t.schema.id_field)].name.get()));
        raise(PyExc_ValueError, "Row with id %R already exists in cache", Ref::checked(PySequence_List(ids.get())).get());
    }
    t.add_clean(rows.data, rows.count);
    return none();
}

Ref get(SessionCore& core, PyObject* const* a) {
    const Table* t = core.find(a[0]);
    const int e = find_row(t, a[1]);
    if (e < 0) return tuple(none(), none());
    return tuple(t->schema.make_record(t->current(e)), Ref::borrow(state_object(t->entry(e).state)));
}

Ref add_insert(SessionCore& core, PyObject* const* a) {
    check_single(a[1]);
    Table& t = core.table(a[0]);
    core.join(t);
    const char* row = t.schema.record_data(a[1]);
    if (const std::int32_t version = t.schema.row_version(row)) raise(PyExc_AssertionError, "%s%d", "不得修改_version字段，", version);
    t.add_insert(row);
    return none();
}

Ref update(SessionCore& core, PyObject* const* a) {
    check_single(a[1]);
    Table& t = core.table(a[0]);
    core.join(t);
    const char* row = t.schema.record_data(a[1]);
    if (!t.cached()) raise(PyExc_ValueError, "Component %S not in cache", a[0]);
    const std::int64_t id = t.schema.row_id(row);
    const int e = t.find(id);
    if (e < 0) raise(PyExc_ValueError, "Row with id %lld not found in cache", static_cast<long long>(id));
    if (t.schema.row_version(row) != t.schema.row_version(t.current(e))) raise(PyExc_AssertionError, "%s", "不得修改_version字段");
    if (t.entry(e).state == RowState::Delete) raise(PyExc_ValueError, "Row with id %lld is marked as DELETE and cannot be updated", static_cast<long long>(id));
    t.update(e, row);
    return none();
}

Ref mark_deleted(SessionCore& core, PyObject* const* a) {
    Table* t = core.find(a[0]);
    if (!t || !t->cached()) raise(PyExc_ValueError, "Component %S not in cache", a[0]);
    const int e = find_row(t, a[1]);
    if (e < 0) raise(PyExc_ValueError, "Row with id %S not found in cache", a[1]);
    t->mark_deleted(e);
    return none();
}

Ref is_deleted(SessionCore& core, PyObject* const* a) {
    const Table* t = core.find(a[0]);
    const int e = find_row(t, a[1]);
    return boolean(e >= 0 && t->entry(e).state == RowState::Delete);
}

Ref row_state(SessionCore& core, PyObject* const* a) {
    const Table* t = core.find(a[0]);
    const int e = find_row(t, a[1]);
    return e < 0 ? none() : Ref::borrow(state_object(t->entry(e).state));
}

Ref db_row(SessionCore& core, PyObject* const* a) {
    const Table* t = core.find(a[0]);
    const int e = find_row(t, a[1]);
    const char* row = e < 0 ? nullptr : t->clean(e);
    return row ? t->schema.make_record(row) : none();
}

Ref has_rows(SessionCore& core, PyObject* const* a) {
    const Table* t = core.find(a[0]);
    return boolean(t && t->has_rows());
}

Ref has_any(SessionCore& core, PyObject* const* a) {
    const Table* t = core.find(a[0]);
    bool found = false;
    each_item(a[1], [&](PyObject* id) { found = found || find_row(t, id) >= 0; });
    return boolean(found);
}

Ref lookup(SessionCore& core, PyObject* const* a) {
    const Table* t = core.find(a[0]);
    std::vector<int> rows;
    Ref index_of = new_dict(), misses = new_list();
    each_item(a[1], [&](PyObject* id) {
        const int e = find_row(t, id);
        if (e < 0) {
            append(misses, Ref::borrow(id));
        } else if (t->entry(e).state != RowState::Delete) {
            t->each_row_of(e, [&](int r) { rows.push_back(r); });
        }
    });
    if (rows.empty()) return tuple(none(), index_of, misses);
    std::ranges::sort(rows);  // 按缓存里的先后
    rows.erase(std::unique(rows.begin(), rows.end()), rows.end());
    for (std::size_t i = 0; i < rows.size(); i++) put(index_of, integer(t->entry(t->entry_of(rows[i])).id), integer(static_cast<std::int64_t>(i)));
    return tuple(rows_object(*t, rows), index_of, misses);
}

// ---------------- 按值找行 ----------------

struct Condition {
    int field;
    PyObject* value;
};

// 这些行的一列里，哪些 == value。规则就是 numpy 的
std::vector<int> keep_equal(const Table& t, const std::vector<int>& rows, const Condition& c) {
    const Field& f = t.schema.fields[z(c.field)];
    npy_intp n = static_cast<npy_intp>(rows.size());
    Py_INCREF(f.descr);  // 下面这个调用会偷走一个引用
    Ref column = Ref::checked(PyArray_SimpleNewFromDescr(1, &n, f.descr));
    char* p = PyArray_BYTES(reinterpret_cast<PyArrayObject*>(column.get()));
    for (const int r : rows) {
        std::memcpy(p, t.row_data(r) + f.offset, f.size);
        p += f.size;
    }
    Ref equal = Ref::checked(PyObject_RichCompare(column.get(), c.value, Py_EQ));
    Ref mask = Ref::checked(PyArray_FROM_OTF(equal.get(), NPY_BOOL, NPY_ARRAY_IN_ARRAY));
    auto* array = reinterpret_cast<PyArrayObject*>(mask.get());
    const bool same_for_all = PyArray_NDIM(array) == 0;
    if (!same_for_all && PyArray_SIZE(array) != n) raise(PyExc_ValueError, "the value to compare with has a wrong shape");
    std::vector<int> kept;
    for (npy_intp i = 0; i < n; i++) {
        if (PyArray_BYTES(array)[same_for_all ? 0 : i]) kept.push_back(rows[static_cast<std::size_t>(i)]);
    }
    return kept;
}

// 没删掉的行里，每个条件都满足的，按缓存里的先后
std::vector<int> select(Table& t, const std::vector<Condition>& conditions) {
    Query q;
    q.probe.assign(t.schema.row_size, '\0');
    std::vector<int> exact;
    std::vector<Condition> odd;
    for (const Condition& c : conditions) {
        if (put_exact(t.schema, c.field, c.value, q)) exact.push_back(c.field);
        else odd.push_back(c);
    }
    std::vector<int> rows;
    std::ranges::sort(exact);
    // 条件正好是一个索引的各列（查 unique 冲突就是），行多时不用整个扫一遍
    const auto is_columns = [&](const Index& ix) {
        std::vector<int> columns = ix.groups;
        columns.push_back(ix.field);
        std::ranges::sort(columns);
        return columns == exact;
    };
    const auto ix = std::ranges::find_if(t.schema.indexes, is_columns);
    if (ix != t.schema.indexes.end()) {
        rows = t.match(static_cast<int>(ix - t.schema.indexes.begin()), q.probe.data());
    } else {
        for (int r = 0; r < static_cast<int>(t.rows().size()); r++) {
            const int e = t.entry_of(r);
            if (e < 0 || t.entry(e).state == RowState::Delete) continue;
            // 比的值不会是 NaN，值没变就是相等
            if (std::ranges::none_of(exact, [&](int field) { return t.schema.field_changed(field, t.row_data(r), q.probe.data()); })) rows.push_back(r);
        }
    }
    for (const Condition& c : odd) rows = keep_equal(t, rows, c);
    return rows;
}

int find_field(const Table& t, PyObject* name) {
    const int field = t.schema.find_field(name);
    if (field < 0) raise(PyExc_ValueError, "no field of name %S", name);
    return field;
}

Ref match(SessionCore& core, PyObject* const* a) {
    Table* t = core.find(a[0]);
    if (!t || !t->has_rows()) return none();
    std::vector<Condition> conditions = {{find_field(*t, a[1]), a[2]}};
    Ref group;  // 下面借用它里面的值
    if (a[3] && truth(a[3])) {
        group = Ref::checked(PySequence_Tuple(a[3]));
        const std::vector<int>& columns = t->schema.indexes[z(find_index(*t, a[1]))].groups;
        // 多给的不管，同 Python 版的 zip
        const std::size_t n = std::min(columns.size(), static_cast<std::size_t>(PyTuple_GET_SIZE(group.get())));
        for (std::size_t i = 0; i < n; i++) conditions.push_back({columns[i], PyTuple_GET_ITEM(group.get(), static_cast<Py_ssize_t>(i))});
    }
    const std::vector<int> rows = select(*t, conditions);
    return rows.empty() ? none() : rows_object(*t, rows);
}

// filter(表, 字段=值, …)
PyObject* filter(PyObject* self, PyObject* const* args, Py_ssize_t nargs, PyObject* names) noexcept {
    return guarded([&]() -> Ref {
        if (nargs != 1) raise(PyExc_TypeError, "filter(table_ref, **conditions)");
        Table& t = core_of(self).table(args[0]);
        std::vector<Condition> conditions;
        for (Py_ssize_t i = 0; t.cached() && names && i < PyTuple_GET_SIZE(names); i++) {
            conditions.push_back({find_field(t, PyTuple_GET_ITEM(names, i)), args[nargs + i]});
        }
        return rows_object(t, select(t, conditions));
    });
}

// ---------------- 读空记录 ----------------

Ref mark_absent(SessionCore& core, PyObject* const* a) {
    Table& t = core.table(a[0]);
    PyObject* seen = a[3] ? a[3] : Py_None;
    const int index = t.schema.find_index(a[1]);
    std::string value;
    if (index >= 0 && to_segment(t, index, a[2], value)) {
        t.mark_absent(index, value, seen == Py_None ? nullptr : std::make_unique<Observation>(observation_from(t, seen)));
        return none();
    }
    if (!t.odd_absents) t.odd_absents = new_dict();
    Ref key = odd_key(a[1], a[2]);
    PyObject* old = PyDict_GetItemWithError(t.odd_absents.get(), key.get());
    if (!old && PyErr_Occurred()) throw PyError{};
    if (!old || old == Py_None) put(t.odd_absents, key, Ref::borrow(seen));
    return none();
}

// 这条读空记录：没有返回空，有但没带观察返回 None
Ref find_absent(SessionCore& core, PyObject* const* a) {
    const Table* t = core.find(a[0]);
    if (!t) return {};
    const int index = t->schema.find_index(a[1]);
    std::string value;
    if (index >= 0 && to_segment(*t, index, a[2], value)) {
        const Table::Absent* found = t->find_absent(index, value);
        if (!found) return {};
        return found->seen ? observation_object(*t, *found->seen) : none();
    }
    if (!t->odd_absents) return {};
    PyObject* found = PyDict_GetItemWithError(t->odd_absents.get(), odd_key(a[1], a[2]).get());
    if (!found && PyErr_Occurred()) throw PyError{};
    return Ref::borrow(found);
}

Ref absent_observation(SessionCore& core, PyObject* const* a) {
    Ref found = find_absent(core, a);
    return found ? found : none();
}

Ref observed_absent(SessionCore& core, PyObject* const* a) { return boolean(static_cast<bool>(find_absent(core, a))); }

Ref mark_absent_id(SessionCore& core, PyObject* const* a) {
    Table& t = core.table(a[0]);
    Ref number = Ref::checked(PyNumber_Long(a[1]));
    std::int64_t id;
    if (to_id(number.get(), id)) {
        t.mark_absent_id(id);
        return none();
    }
    PyObject* args[] = {a[0], t.schema.indexes[z(t.id_index)].name.get(), number.get(), nullptr};
    mark_absent(core, args);
    t.mark_odd_absent_id(number.get());
    return none();
}

Ref absent_ids_to_check(SessionCore& core, PyObject* const*) {
    Ref out = new_dict();
    for (const Table* t : core.with_absent_ids()) {
        Ref ids = t->odd_absent_ids ? Ref::checked(PySequence_List(t->odd_absent_ids.get())) : new_list();
        for (const std::int64_t id : t->absent_ids_to_check()) append(ids, integer(id));
        if (t->odd_absent_ids) check(PyList_Sort(ids.get()));
        if (PyList_GET_SIZE(ids.get())) put(out, t->ref, ids);
    }
    return out;
}

Ref get_absent_unique_fields(SessionCore& core, PyObject* const*) {
    Ref out = new_dict();
    for (const Table* t : core.cached()) {
        Ref by_id = new_dict();
        for (int e = 0; e < static_cast<int>(t->entries().size()); e++) {
            if (t->entry(e).row < 0 || (t->entry(e).state != RowState::Insert && t->entry(e).state != RowState::Update)) continue;
            const std::vector<int> indexes = t->absent_indexes(e);
            if (indexes.empty()) continue;
            Ref names = Ref::checked(PySet_New(nullptr));
            for (const int i : indexes) check(PySet_Add(names.get(), t->schema.indexes[z(i)].name.get()));
            put(by_id, integer(t->entry(e).id), names);
        }
        if (PyDict_GET_SIZE(by_id.get())) put(out, t->ref, by_id);
    }
    return out;
}

// ---------------- 区间观察 ----------------

Ref add_range_observation(SessionCore& core, PyObject* const* a) {
    Table& t = core.table(a[0]);
    core.join(t);
    t.add_observation(observation_from(t, a[1]));
    return none();
}

Ref range_observations(SessionCore& core, PyObject* const*) {
    Ref out = new_dict();
    for (const Table* t : core.observed()) {
        Ref list = new_list();
        for (const Observation& o : t->observations()) append(list, observation_object(*t, o));
        put(out, t->ref, list);
    }
    return out;
}

Ref range_observations_to_check(SessionCore& core, PyObject* const*) {
    Ref out = new_dict();
    for (const Table* t : core.observed()) {
        Ref list = new_list();
        for (const Observation* o : t->observations_to_check()) append(list, observation_object(*t, *o));
        if (PyList_GET_SIZE(list.get())) put(out, t->ref, list);
    }
    return out;
}

Ref inconsistent_range(SessionCore& core, PyObject* const*) {
    for (const Table* t : core.observed()) {
        for (const Observation& o : t->observations()) {
            if (!o.missing.empty()) return tuple(to_str(t->schema.comp_name), t->schema.indexes[z(o.index)].name, integer(o.missing[0]));
        }
    }
    return none();
}

// ---------------- 提交 ----------------

// 整行、改动的字段转成文本，同 _row_to_db、get_commit_rows 里 update 的那一段。给 Python 看的少见，借 core.Schema 的方法
Ref to_db(const Table& t, const char* row) { return Ref::checked(PyObject_CallMethod(t.schema_object.get(), "row_to_db", "O", t.schema.make_record(row).get())); }

Ref get_commit_rows(SessionCore& core, PyObject* const*) {
    Ref dirties = new_dict(), read_versions = new_dict();
    for (const Table* t : core.cached()) {
        const Table::Writes writes = t->writes();
        Ref inserts = new_list(), old_rows = new_list(), new_rows = new_list(), deletes = new_list(), versions = new_dict();
        const auto add_version = [&](int e) {
            put(versions, integer(t->entry(e).id), Ref::checked(PyUnicode_FromFormat("%d", t->schema.row_version(t->clean(e)))));
        };
        for (int e = 0; e < static_cast<int>(t->entries().size()); e++) {
            if (t->entry(e).row >= 0 && t->entry(e).state == RowState::Clean) add_version(e);
        }
        for (const int r : writes.inserts) append(inserts, to_db(*t, t->row_data(r)));
        for (const int r : writes.updates) {
            const char* old = t->clean(t->entry_of(r));
            append(old_rows, to_db(*t, old));
            Ref now = t->schema.make_record(t->row_data(r)), before = t->schema.make_record(old);
            append(new_rows, Ref::checked(PyObject_CallMethod(t->schema_object.get(), "changes_to_db", "OO", now.get(), before.get())));
        }
        for (const int r : writes.reverted) add_version(t->entry_of(r));
        for (const int r : writes.deletes) append(deletes, to_db(*t, t->clean(t->entry_of(r))));
        put(dirties, t->ref, tuple(inserts, tuple(old_rows, new_rows), deletes));
        if (PyDict_GET_SIZE(versions.get())) put(read_versions, t->ref, versions);
    }
    return tuple(dirties, read_versions);
}

Ref get_dirty_rows(SessionCore& core, PyObject* const* a) { return Ref::borrow(PyTuple_GET_ITEM(get_commit_rows(core, a).get(), 0)); }
Ref get_clean_rows(SessionCore& core, PyObject* const* a) { return Ref::borrow(PyTuple_GET_ITEM(get_commit_rows(core, a).get(), 1)); }

Ref commit(SessionCore& core, PyObject* const*) { return build_commit(core); }

// ---------------- 只给测试用 ----------------
// C++ 的 repo 直接用的接口，SessionRepository 走不到，经这里和 Python 实现比对

// unique_conflict(表, 行, 改之前的行 | None) -> 索引名 | None
Ref unique_conflict(SessionCore& core, PyObject* const* a) {
    Table& t = core.table(a[0]);
    const int index = t.unique_conflict(t.schema.record_data(a[1]), a[2] == Py_None ? nullptr : t.schema.record_data(a[2]));
    return index < 0 ? none() : t.schema.indexes[z(index)].name;
}

// copy_observation(表, RangeObservation) -> 当成 C++ 里登记的，再造一个 RangeObservation 出来
Ref copy_observation(SessionCore& core, PyObject* const* a) {
    const Table& t = core.table(a[0]);
    Observation seen = observation_from(t, a[1]);
    seen.py.reset();
    return observation_object(t, seen);
}

// ---------------- 其他 ----------------

Ref first_reference(SessionCore& core, PyObject* const*) { return core.first() ? core.first()->ref : none(); }

Ref is_same_txn_group(SessionCore& core, PyObject* const* a) {
    if (!core.first()) return boolean(true);
    return Ref::checked(PyObject_CallMethod(core.first()->ref.get(), "is_same_txn_group", "O", a[0]));
}

PyObject* is_dirty(PyObject* self, void*) { return PyBool_FromLong(core_of(self).dirty()); }

// ---------------- LocalIndex ----------------

// 指向 SessionCore 里的 LocalIndex。它跟着 SessionCore 活，所以拿着 owner
struct LocalObject {
    PyObject_HEAD
    PyObject* owner;
    LocalIndex* local;
    bool moved;  // 只有 LocalRows 用：看的是 moved 还是 placed
};

LocalIndex& local_of(PyObject* self) { return *reinterpret_cast<LocalObject*>(self)->local; }

Ref new_local(PyTypeObject* type, PyObject* owner, LocalIndex* local, bool moved = false) {
    Ref self = Ref::checked(type->tp_alloc(type, 0));
    auto* o = reinterpret_cast<LocalObject*>(self.get());
    o->owner = Py_NewRef(owner);
    o->local = local;
    o->moved = moved;
    return self;
}

int local_traverse(PyObject* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(self));
    Py_VISIT(reinterpret_cast<LocalObject*>(self)->owner);
    return 0;
}

void local_dealloc(PyObject* self) {
    PyObject_GC_UnTrack(self);
    PyTypeObject* type = Py_TYPE(self);
    Py_XDECREF(reinterpret_cast<LocalObject*>(self)->owner);
    type->tp_free(self);
    Py_DECREF(type);
}

PyObject* local_index(PyObject* self, PyObject* const* args, Py_ssize_t nargs) noexcept {
    return guarded([&]() -> Ref {
        if (nargs != 2) raise(PyExc_TypeError, "local_index(table_ref, index_name)");
        Table* t = core_of(self).find(args[0]);
        LocalIndex* local = t && !t->write_log().empty() ? t->local_index(find_index(*t, args[1])) : nullptr;
        return local ? new_local(local_index_type, self, local) : none();
    });
}

PyObject* local_gone(PyObject* self, PyObject* id) noexcept {
    return guarded([&] {
        std::int64_t v;
        return boolean(to_id(id, v) && local_of(self).gone(v));
    });
}

struct Between {
    std::string_view lo, hi;
    PyObject* sort_keys;
};

Between between_args(PyObject* const* args, Py_ssize_t nargs) {
    if (nargs < 2 || nargs > 3 || !PyBytes_Check(args[0]) || !PyBytes_Check(args[1])) raise(PyExc_TypeError, "expected (lo, hi, sort_keys)");
    return {bytes_view(args[0]), bytes_view(args[1]), nargs == 3 ? args[2] : nullptr};
}

Ref sort_key_object(const LocalIndex::SortKey& key) { return tuple(to_bytes(key.bytes), integer(key.id)); }

PyObject* local_placed_between(PyObject* self, PyObject* const* args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        const Between range = between_args(args, nargs);
        LocalIndex& local = local_of(self);
        Ref out = new_list();
        for (const int k : local.placed_between(range.lo, range.hi, range.sort_keys)) append(out, sort_key_object(local.sort_key(k)));
        return out;
    });
}

PyObject* local_moved_between(PyObject* self, PyObject* const* args, Py_ssize_t nargs) noexcept {
    return guarded([&] {
        const Between range = between_args(args, nargs);
        return integer(static_cast<std::int64_t>(local_of(self).moved_between(range.lo, range.hi, range.sort_keys)));
    });
}

// placed、moved 只给看个数、整个比较的视图：Python 版那里是 dict，行多时每次都造一个太贵
PyObject* local_placed(PyObject* self, void*) {
    return guarded([&] { return new_local(local_rows_type, reinterpret_cast<LocalObject*>(self)->owner, &local_of(self), false); });
}

PyObject* local_moved(PyObject* self, void*) {
    return guarded([&] { return new_local(local_rows_type, reinterpret_cast<LocalObject*>(self)->owner, &local_of(self), true); });
}

PyObject* local_placed_keys(PyObject* self, void*) {
    return guarded([&] {
        Ref out = new_list();
        for (const int k : local_of(self).placed_order()) append(out, sort_key_object(local_of(self).sort_key(k)));
        return out;
    });
}

PyObject* local_moved_keys(PyObject* self, void*) {
    return guarded([&] {
        Ref out = new_list();
        for (const int k : local_of(self).moved_order()) append(out, to_bytes(local_of(self).sort_key(k).bytes));
        return out;
    });
}

// ---------------- LocalRows ----------------

Py_ssize_t local_rows_length(PyObject* self) {
    const LocalIndex& local = local_of(self);
    return static_cast<Py_ssize_t>(reinterpret_cast<LocalObject*>(self)->moved ? local.moved() : local.placed());
}

// {行 id: 排序键 | None}
Ref local_rows_dict(PyObject* self) {
    const LocalIndex& local = local_of(self);
    const bool moved = reinterpret_cast<LocalObject*>(self)->moved;
    Ref out = new_dict();
    for (const LocalIndex::Item& item : local.items()) {
        const LocalIndex::Mark& mark = moved ? item.moved : item.placed;
        if (mark.in) put(out, integer(item.id), mark.key < 0 ? none() : to_bytes(local.sort_key(mark.key).bytes));
    }
    return out;
}

PyObject* local_rows_compare(PyObject* self, PyObject* other, int op) {
    return guarded([&] { return Ref::checked(PyObject_RichCompare(local_rows_dict(self).get(), other, op)); });
}

PyObject* local_rows_repr(PyObject* self) {
    return guarded([&] { return Ref::checked(PyObject_Repr(local_rows_dict(self).get())); });
}

// ---------------- 类型 ----------------

PyObject* core_new(PyTypeObject* type, PyObject* args, PyObject* kwargs) noexcept {
    return guarded([&]() -> Ref {
        if (PyTuple_GET_SIZE(args) || (kwargs && PyDict_GET_SIZE(kwargs))) raise(PyExc_TypeError, "SessionCore() takes no arguments");
        Ref self = Ref::checked(type->tp_alloc(type, 0));
        new (&core_of(self.get())) SessionCore();
        return self;
    });
}

void core_dealloc(PyObject* self) {
    PyObject_GC_UnTrack(self);
    PyTypeObject* type = Py_TYPE(self);
    core_of(self).~SessionCore();
    type->tp_free(self);
    Py_DECREF(type);
}

// 只有 traverse，没有 tp_clear（和 tuple 一样）：经过这里的环一定也经过别的容器，在那边断开就行。这里要是提前清空，
// LocalObject 指着的 LocalIndex 就没了
int core_traverse(PyObject* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(self));
    return core_of(self).traverse(visit, arg);
}

// 只按位置收 least 到 most 个参数，没给的是 nullptr
template <Ref (*F)(SessionCore&, PyObject* const*), int Least, int Most>
PyObject* call(PyObject* self, PyObject* const* args, Py_ssize_t nargs) noexcept {
    return guarded([&]() -> Ref {
        if (nargs < Least || nargs > Most) raise(PyExc_TypeError, "expected %d to %d arguments, got %zd", Least, Most, nargs);
        PyObject* filled[Most + 1] = {};
        std::copy(args, args + nargs, filled);
        return F(core_of(self), filled);
    });
}

PyCFunction as_function(auto* f) { return reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(f)); }

template <Ref (*F)(SessionCore&, PyObject* const*), int Least, int Most = Least>
PyMethodDef method(const char* name) {
    return {name, as_function(call<F, Least, Most>), METH_FASTCALL, nullptr};
}

PyMethodDef core_methods[] = {
    method<first_reference, 0>("first_reference"),
    method<is_same_txn_group, 1>("is_same_txn_group"),
    method<add_clean, 2>("add_clean"),
    method<get, 2>("get"),
    method<add_insert, 2>("add_insert"),
    method<update, 2>("update"),
    method<mark_deleted, 2>("mark_deleted"),
    method<is_deleted, 2>("is_deleted"),
    method<row_state, 2>("row_state"),
    method<db_row, 2>("db_row"),
    method<has_rows, 1>("has_rows"),
    method<has_any, 2>("has_any"),
    method<lookup, 2>("lookup"),
    method<match, 3, 4>("match"),
    {"filter", as_function(filter), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {"local_index", as_function(local_index), METH_FASTCALL, nullptr},
    method<mark_absent, 3, 4>("mark_absent"),
    method<absent_observation, 3>("absent_observation"),
    method<observed_absent, 3>("observed_absent"),
    method<mark_absent_id, 2>("mark_absent_id"),
    method<absent_ids_to_check, 0>("absent_ids_to_check"),
    method<get_absent_unique_fields, 0>("get_absent_unique_fields"),
    method<add_range_observation, 2>("add_range_observation"),
    method<range_observations, 0>("range_observations"),
    method<range_observations_to_check, 0>("range_observations_to_check"),
    method<inconsistent_range, 0>("inconsistent_range"),
    method<get_commit_rows, 0>("get_commit_rows"),
    method<get_dirty_rows, 0>("get_dirty_rows"),
    method<get_clean_rows, 0>("get_clean_rows"),
    method<commit, 0>("build_commit"),
    method<unique_conflict, 3>("unique_conflict"),
    method<copy_observation, 2>("copy_observation"),
    {nullptr, nullptr, 0, nullptr},
};

PyGetSetDef core_getset[] = {
    {"is_dirty", is_dirty, nullptr, nullptr, nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr},
};

PyType_Slot core_slots[] = {
    {Py_tp_new, reinterpret_cast<void*>(core_new)},
    {Py_tp_dealloc, reinterpret_cast<void*>(core_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(core_traverse)},
    {Py_tp_methods, core_methods},
    {Py_tp_getset, core_getset},
    {0, nullptr},
};

PyMethodDef local_methods[] = {
    {"gone", local_gone, METH_O, nullptr},
    {"placed_between", as_function(local_placed_between), METH_FASTCALL, nullptr},
    {"moved_between", as_function(local_moved_between), METH_FASTCALL, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyGetSetDef local_getset[] = {
    {"placed", local_placed, nullptr, nullptr, nullptr},
    {"moved", local_moved, nullptr, nullptr, nullptr},
    {"placed_keys", local_placed_keys, nullptr, nullptr, nullptr},
    {"moved_keys", local_moved_keys, nullptr, nullptr, nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr},
};

PyType_Slot local_slots[] = {
    {Py_tp_dealloc, reinterpret_cast<void*>(local_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(local_traverse)},
    {Py_tp_methods, local_methods},
    {Py_tp_getset, local_getset},
    {0, nullptr},
};

PyType_Slot local_rows_slots[] = {
    {Py_tp_dealloc, reinterpret_cast<void*>(local_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(local_traverse)},
    {Py_tp_richcompare, reinterpret_cast<void*>(local_rows_compare)},
    {Py_tp_repr, reinterpret_cast<void*>(local_rows_repr)},
    {Py_mp_length, reinterpret_cast<void*>(local_rows_length)},
    {0, nullptr},
};

PyTypeObject* new_type(const char* name, std::size_t size, PyType_Slot* slots, unsigned int flags = 0) {
    PyType_Spec spec = {name, static_cast<int>(size), 0, static_cast<unsigned int>(Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_IMMUTABLETYPE) | flags, slots};
    return reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromSpec(&spec)).release());
}

}  // namespace

SessionCore& session_from(PyObject* o) {
    if (!Py_IS_TYPE(o, core_type)) raise(PyExc_TypeError, "expected core.SessionCore, not %s", Py_TYPE(o)->tp_name);
    return core_of(o);
}

void init_session(PyObject* module) {
    core_type = new_type("hetu._native.SessionCore", sizeof(CoreObject), core_slots);
    local_index_type = new_type("hetu._native.LocalIndex", sizeof(LocalObject), local_slots, Py_TPFLAGS_DISALLOW_INSTANTIATION);
    local_rows_type = new_type("hetu._native.LocalRows", sizeof(LocalObject), local_rows_slots, Py_TPFLAGS_DISALLOW_INSTANTIATION);
    check(PyModule_AddObjectRef(module, "SessionCore", reinterpret_cast<PyObject*>(core_type)));
}

}  // namespace hetu
