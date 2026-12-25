#include "query.hpp"

#include <charconv>
#include <cmath>
#include <limits>

namespace hetu {

namespace {

struct Number {
    bool is_int;
    std::int64_t i;
    double d;

    double as_double() const { return is_int ? static_cast<double>(i) : d; }
};

// 比它小的整数 double 都能精确表示
constexpr double kExactDouble = 9007199254740992.0;  // 2^53

bool parse_int64(std::string_view s, std::int64_t& v) {
    auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    return ec == std::errc{} && end == s.data() + s.size();
}

// str 的内容。落单的代理字符编不成 UTF-8，拒收
bool str_view(PyObject* value, std::string_view& out) {
    Py_ssize_t n;
    const char* p = PyUnicode_AsUTF8AndSize(value, &n);
    if (!p) {
        PyErr_Clear();
        return false;
    }
    out = {p, static_cast<std::size_t>(n)};
    return true;
}

// 剥掉开头的 ( / [，返回是不是闭区间
bool peel(std::string_view& s) {
    if (s.empty() || (s[0] != '(' && s[0] != '[')) return true;
    const bool inclusive = s[0] == '[';
    s.remove_prefix(1);
    return inclusive;
}

// 数值：int（含 bool）、float、numpy 的整数和浮点标量
bool plain_number(PyObject* value, Number& out) {
    if (PyLong_Check(value)) {
        int overflow;
        out = {true, PyLong_AsLongLongAndOverflow(value, &overflow), 0};
        return !overflow;
    }
    if (PyFloat_Check(value)) {
        out = {false, 0, PyFloat_AS_DOUBLE(value)};
        return !std::isnan(out.d);
    }
    if (PyArray_IsScalar(value, Integer)) {
        Ref i = Ref::steal(PyNumber_Index(value));
        if (i) return plain_number(i.get(), out);
    } else if (PyArray_IsScalar(value, Floating)) {
        Ref d = Ref::steal(PyNumber_Float(value));
        if (d) return plain_number(d.get(), out);
    }
    PyErr_Clear();
    return false;
}

// 区间的一个边界
struct Bound {
    Number number;
    std::string_view text;
    bool inclusive = true;
};

bool is_integer(Kind k) { return k <= Kind::U64; }

template <class T>
void put(char* p, T v) {
    std::memcpy(p, &v, sizeof v);
}

struct Limits {
    std::int64_t min, max;
};

// U64 的上半截超出 int64，那样的列、那样的值少见，拒收
bool limits_of(Kind k, Limits& out) {
    switch (k) {
        case Kind::I8: out = {INT8_MIN, INT8_MAX}; return true;
        case Kind::I16: out = {INT16_MIN, INT16_MAX}; return true;
        case Kind::I32: out = {INT32_MIN, INT32_MAX}; return true;
        case Kind::I64: out = {INT64_MIN, INT64_MAX}; return true;
        case Kind::U8: out = {0, UINT8_MAX}; return true;
        case Kind::U16: out = {0, UINT16_MAX}; return true;
        case Kind::U32: out = {0, UINT32_MAX}; return true;
        default: return false;
    }
}

void put_int(const Field& f, std::int64_t v, char* row) {
    char* p = row + f.offset;
    switch (f.size) {  // 补码，低位的几个字节就是窄类型的值
        case 1: put(p, static_cast<std::int8_t>(v)); break;
        case 2: put(p, static_cast<std::int16_t>(v)); break;
        case 4: put(p, static_cast<std::int32_t>(v)); break;
        default: put(p, v); break;
    }
}

// 字符串放进列里。超过列宽的、结尾有 \x00 的拒收：存储时会截掉，比较时却不截。落单的代理字符编不成 UTF-8，也拒收
bool put_string(const Field& f, PyObject* value, char* row) {
    char* p = row + f.offset;
    std::memset(p, 0, f.size);
    if (f.kind == Kind::Str) {
        if (!PyUnicode_Check(value)) return false;
        const Py_ssize_t n = PyUnicode_GET_LENGTH(value);
        if (static_cast<std::size_t>(n) > f.size / 4) return false;
        if (n > 0 && PyUnicode_READ_CHAR(value, n - 1) == 0) return false;
        for (Py_ssize_t i = 0; i < n; i++) {
            const Py_UCS4 c = PyUnicode_READ_CHAR(value, i);
            if (Py_UNICODE_IS_SURROGATE(c)) return false;
            put(p + 4 * i, c);
        }
        return true;
    }
    if (!PyBytes_Check(value)) return false;
    const std::string_view s = bytes_view(value);
    if (s.size() > f.size || (!s.empty() && s.back() == '\0')) return false;
    std::memcpy(p, s.data(), s.size());
    return true;
}

// 同 normalize_int_bounds_ 的 edge，不含 ±inf：小数往区间里取整，开区间收进一格。inward 是 +1（下界）或 -1（上界）
bool int_edge(const Bound& b, int inward, std::int64_t& out) {
    if (!b.number.is_int && b.number.d != std::floor(b.number.d)) {
        out = static_cast<std::int64_t>(inward > 0 ? std::ceil(b.number.d) : std::floor(b.number.d));
        return true;
    }
    out = b.number.is_int ? b.number.i : static_cast<std::int64_t>(b.number.d);
    if (b.inclusive) return true;
    if (inward > 0 ? out == INT64_MAX : out == INT64_MIN) return false;
    out += inward;
    return true;
}

// 整数列的边界是浮点数时，只收 ±inf 和绝对值小于 2^53 的。这样和 int64 比大小、判相等时转成 double 比就是准的：
// 对面的整数要是大到会舍入，也舍入不到 2^53 以内来
bool exact_number(const Number& n) { return n.is_int || std::isinf(n.d) || std::fabs(n.d) < kExactDouble; }

bool less(const Number& a, const Number& b) { return a.is_int && b.is_int ? a.i < b.i : a.as_double() < b.as_double(); }

bool equal(const Number& a, const Number& b) { return a.is_int && b.is_int ? a.i == b.i : a.as_double() == b.as_double(); }

void close_interval(Query& q, const std::string& prefix, bool lower_inclusive, bool upper_inclusive) {
    // member 是 值段 + 0x00 + id 段：值段后面跟 0x00 在这个值的所有行之前，跟 0x00 0xff 在它们之后
    q.lo.insert(0, prefix);
    q.hi.insert(0, prefix);
    q.lo.append(lower_inclusive ? std::string_view("\x00", 1) : std::string_view("\x00\xff", 2));
    q.hi.append(upper_inclusive ? std::string_view("\x00\xff", 2) : std::string_view("\x00", 1));
    q.empty = q.hi <= q.lo;
}

// 子类（enum.StrEnum）不收，range_normalize_ 也不收
bool is_plain_str(PyObject* o) { return PyUnicode_CheckExact(o) || Py_IS_TYPE(o, &PyUnicodeArrType_Type); }
bool is_plain_bytes(PyObject* o) { return PyBytes_CheckExact(o) || Py_IS_TYPE(o, &PyStringArrType_Type); }

bool parse_bound(const Field& f, PyObject* value, bool literal, Bound& b) {
    if (f.kind == Kind::Str || f.kind == Kind::Bytes) {
        if (f.kind == Kind::Str ? !is_plain_str(value) : !is_plain_bytes(value)) return false;
        if (f.kind == Kind::Bytes) b.text = bytes_view(value);
        else if (!str_view(value, b.text)) return false;
        if (!literal) b.inclusive = peel(b.text);
        return b.text.empty() || b.text.back() != '\0';
    }
    if (!PyUnicode_Check(value)) return plain_number(value, b.number);
    // 数字写成字符串，多半是为了带开区间标记：f"({score}"。点查时 "10" 也当 10 查
    std::string_view s;
    if (!is_plain_str(value) || !str_view(value, s)) return false;
    if (!literal) b.inclusive = peel(s);
    std::int64_t i;
    if (parse_int64(s, i)) {
        b.number = {true, i, 0};
        return true;
    }
    if (is_integer(f.kind)) return false;
    Ref d = Ref::steal(PyFloat_FromString(to_str(s).get()));
    if (!d) {
        PyErr_Clear();
        return false;
    }
    return plain_number(d.get(), b.number);
}

bool set_interval(const Schema& s, PyObject* left, PyObject* right, bool literal, Query& q) {
    const Index& ix = s.indexes[static_cast<std::size_t>(q.index)];
    const Field& f = s.fields[static_cast<std::size_t>(ix.field)];
    if (f.kind == Kind::Other) return false;
    Bound a, b;
    if (!parse_bound(f, left, literal, a)) return false;
    if (!right || right == Py_None || right == left) b = a;
    else if (!parse_bound(f, right, literal, b)) return false;

    std::string prefix;
    s.append_group_prefix(q.index, q.probe.data(), prefix);
    char* const probe = q.probe.data();
    q.lo.clear();
    q.hi.clear();
    q.key.clear();
    q.point = false;

    if (f.kind == Kind::Str || f.kind == Kind::Bytes) {
        // 比较、编码用的是没截断的原值，所以不经过 probe
        const auto encode = [](std::string_view v, std::string& out) {
            for (const char c : v) {
                out += c;
                if (c == '\0') out += '\xff';
            }
        };
        encode(a.text, q.lo);
        encode(b.text, q.hi);
        if (q.hi < q.lo) return false;  // 传反了，由 range_normalize_ 报错
        if (a.inclusive && b.inclusive && a.text == b.text) {
            // 没剥过前缀的就是 left 本身，不用再造一个
            const std::string_view whole = f.kind == Kind::Str ? utf8_view(left) : bytes_view(left);
            Ref value = a.text.size() == whole.size() ? Ref::borrow(left) : f.kind == Kind::Str ? to_str(a.text) : to_bytes(a.text);
            if (!put_string(f, value.get(), probe)) return false;
            q.point = true;
        }
    } else if (is_integer(f.kind)) {
        Limits range;
        if (!limits_of(f.kind, range)) return false;
        if (!exact_number(a.number) || !exact_number(b.number) || less(b.number, a.number)) return false;
        const double left_value = a.number.as_double(), right_value = b.number.as_double();
        std::int64_t lo = range.min, hi = range.max;
        if (!std::isinf(left_value)) {
            if (!int_edge(a, 1, lo)) return false;
            lo = std::max(lo, range.min);
        }
        if (!std::isinf(right_value)) {
            if (!int_edge(b, -1, hi)) return false;
            hi = std::min(hi, range.max);
        }
        // 区间里没有整数：下界是 +inf、上界是 -inf、整个在列的范围外、(1.2, 1.8) 这样的
        const bool none = lo > hi || (std::isinf(left_value) && left_value > 0) || (std::isinf(right_value) && right_value < 0);
        // 点查：两端是同一个整数、都闭、在列的范围里
        q.point = !none && a.inclusive && b.inclusive && equal(a.number, b.number) && !std::isinf(left_value);
        if (none) {
            // 同 range_normalize_，给交叉的两端
            lo = range.max;
            hi = range.min;
        }
        a.inclusive = b.inclusive = true;
        // 借 probe 编码两端，最后留下的是下界：点查时它就是要查的值
        put_int(f, hi, probe);
        s.append_sortable(ix.field, probe, q.hi);
        put_int(f, lo, probe);
        s.append_sortable(ix.field, probe, q.lo);
    } else {
        const auto encode = [&](const Number& n, std::string& out) {
            if (n.is_int && std::fabs(static_cast<double>(n.i)) > kExactDouble) return false;
            const double d = n.as_double();
            if (f.kind == Kind::F64) {
                put(probe + f.offset, d);
            } else {
                const float v = static_cast<float>(d);
                if (std::isinf(v) && !std::isinf(d)) return false;  // 溢出，numpy 会发警告
                put(probe + f.offset, v);
            }
            s.append_sortable(ix.field, probe, out);
            return true;
        };
        if (!encode(b.number, q.hi) || !encode(a.number, q.lo)) return false;
        if (q.hi < q.lo) return false;
        q.point = a.inclusive && b.inclusive && q.lo == q.hi;
    }
    if (q.point) {
        q.key = prefix + q.lo;
    } else {
        std::memset(probe + f.offset, 0, f.size);
    }
    close_interval(q, prefix, a.inclusive, b.inclusive);
    return true;
}

}  // namespace

void reset_query(const Schema& schema, int index, Query& q) {
    q.index = index;
    q.probe.assign(schema.row_size, '\0');
}

bool put_group_value(const Schema& schema, int field, PyObject* value, Query& q) {
    const Field& f = schema.fields[static_cast<std::size_t>(field)];
    if (f.kind == Kind::Str || f.kind == Kind::Bytes) return put_string(f, value, q.probe.data());
    Limits range;
    Number n;
    if (!limits_of(f.kind, range) || !plain_number(value, n) || !n.is_int) return false;
    if (n.i < range.min || n.i > range.max) return false;
    put_int(f, n.i, q.probe.data());
    return true;
}

bool set_point(const Schema& schema, PyObject* value, Query& q) { return set_interval(schema, value, nullptr, true, q) && q.point; }

bool set_range(const Schema& schema, PyObject* left, PyObject* right, Query& q) { return set_interval(schema, left, right, false, q); }

void set_keys(const Schema& schema, int index, std::string_view lo, std::string_view hi, const char* row, bool point, Query& q) {
    using namespace std::string_view_literals;
    q.index = index;
    q.probe.assign(row, schema.row_size);
    q.lo = lo;
    q.hi = hi;
    q.empty = hi <= lo;
    q.key.clear();
    // 不能只看区间和 row 对不对得上：区间里只剩列的默认值时，没填值的 row 也对得上
    if (point) schema.append_index_value(index, row, q.key);
    q.point = point && lo == q.key + std::string("\x00"sv) && hi == q.key + std::string("\x00\xff"sv);
    if (!q.point) q.key.clear();
}

namespace {

// normalize_query(schema, 索引名, 分组值的元组, left, right, 是不是点查)
//   -> None（拒收）| (lo, hi, empty, key | None, probe)
// 只给测试用：和 range_normalize_、point_query_value_、resolve_group_ 比对
PyObject* normalize_query(PyObject*, PyObject* const* args, Py_ssize_t nargs) noexcept {
    return guarded([&]() -> Ref {
        if (nargs != 6 || !PyTuple_Check(args[2])) raise(PyExc_TypeError, "normalize_query(schema, index, groups, left, right, is_point)");
        const Schema& s = schema_from(args[0]);
        const int index = s.find_index(args[1]);
        if (index < 0) raise(PyExc_KeyError, "%S", args[1]);
        Query q;
        reset_query(s, index, q);
        const auto& groups = s.indexes[static_cast<std::size_t>(index)].groups;
        if (static_cast<std::size_t>(PyTuple_GET_SIZE(args[2])) != groups.size()) return Ref::borrow(Py_None);
        for (std::size_t i = 0; i < groups.size(); i++) {
            if (!put_group_value(s, groups[i], PyTuple_GET_ITEM(args[2], static_cast<Py_ssize_t>(i)), q)) return Ref::borrow(Py_None);
        }
        const bool taken = args[5] == Py_True ? set_point(s, args[3], q) : set_range(s, args[3], args[4], q);
        if (!taken) return Ref::borrow(Py_None);
        Ref key = q.point ? to_bytes(q.key) : Ref::borrow(Py_None);
        return Ref::checked(PyTuple_Pack(5, to_bytes(q.lo).get(), to_bytes(q.hi).get(), q.empty ? Py_True : Py_False, key.get(), to_bytes(q.probe).get()));
    });
}

PyMethodDef functions[] = {
    {"normalize_query", reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(normalize_query)), METH_FASTCALL, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

}  // namespace

void init_query(PyObject* module) { check(PyModule_AddFunctions(module, functions)); }

}  // namespace hetu
