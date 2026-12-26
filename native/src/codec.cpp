// 一行数据与 Redis 里的文本、索引编码之间的转换。Python 里还有一份给不经过事务的读写用：rows_decode_、to_sortable_bytes、
// row_group_prefix_ 等（redis_model.py、base.py），两边必须一致，tests/test_native_codec.py 比对。
//
// 库里正常写入的都是规范的文本，这里只认规范的写法；别的（手工改过的值、越界、少见的类型）交给 hetu/data/rows.py 里的
// slow_* 用 numpy 转，结果和报错自然和 Python 版一样。
#include "schema.hpp"

#include <algorithm>
#include <bit>
#include <charconv>
#include <cmath>
#include <limits>

static_assert(std::endian::native == std::endian::little, "行数据按小端存放");

namespace hetu {

namespace {

template <class T>
T load(const char* p) {
    T v;
    std::memcpy(&v, p, sizeof v);
    return v;
}

template <class T>
void store(char* p, T v) {
    std::memcpy(p, &v, sizeof v);
}

PyObject* slow(const char* name) {
    // 这几个函数一辈子不变，取一次就留着
    struct Cached {
        const char* name;
        PyObject* fn;
    };
    static Cached cache[] = {{"slow_decode", nullptr}, {"slow_text", nullptr}, {"slow_sortable", nullptr}, {"slow_differs", nullptr}};
    for (Cached& c : cache) {
        if (std::strcmp(c.name, name) == 0) {
            if (!c.fn) c.fn = import_attr("hetu.data.rows", name).release();
            return c.fn;
        }
    }
    raise(PyExc_SystemError, "hetu._native: unknown helper %s", name);
}

// ---------------- 文本 → 二进制 ----------------

template <class T>
bool parse_int(std::string_view s, char* dst) {
    // from_chars 只认可选的负号加数字，正好是规范写法；越界（比如 int8 列里的 300）也返回失败，由 numpy 报错
    T v;
    auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    if (ec != std::errc{} || end != s.data() + s.size()) return false;
    store(dst, v);
    return true;
}

bool parse_double(std::string_view s, double& v) {
#if defined(__cpp_lib_to_chars) && __cpp_lib_to_chars >= 201611L
    auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    return ec == std::errc{} && end == s.data() + s.size();
#else
    // macOS 的 libc++ 没有浮点的 from_chars
    char buf[64];
    if (s.empty() || s.size() >= sizeof buf) return false;
    std::memcpy(buf, s.data(), s.size());
    buf[s.size()] = 0;
    char* end = nullptr;
    v = PyOS_string_to_double(buf, &end, nullptr);
    if (v == -1.0 && PyErr_Occurred()) {
        PyErr_Clear();
        return false;
    }
    return end == buf + s.size();
#endif
}

bool parse_float(std::string_view s, char* dst) {
    // 同 numpy：先按 double 解析、再转 float。两步舍入和直接解析成 float 的结果可能差一位
    double d;
    if (!parse_double(s, d)) return false;
    const float f = static_cast<float>(d);
    if (std::isinf(f) && !std::isinf(d)) return false;  // 溢出时 numpy 会发警告
    store(dst, f);
    return true;
}

// UTF-8 → UCS4，最多 width 个字符，剩下的补 0。遇到不合法的字节返回 false
bool decode_utf8(std::string_view s, char* dst, std::size_t width) {
    const auto* p = reinterpret_cast<const unsigned char*>(s.data());
    const auto* const end = p + s.size();
    std::size_t i = 0;
    while (p < end) {
        std::uint32_t c = *p;
        int extra;
        if (c < 0x80) {
            extra = 0;
        } else if (c >= 0xC2 && c < 0xE0) {
            extra = 1;
            c &= 0x1F;
        } else if (c >= 0xE0 && c < 0xF0) {
            extra = 2;
            c &= 0x0F;
        } else if (c >= 0xF0 && c < 0xF5) {
            extra = 3;
            c &= 0x07;
        } else {
            return false;
        }
        if (end - p <= extra) return false;
        for (int k = 1; k <= extra; k++) {
            if ((p[k] & 0xC0) != 0x80) return false;
            c = c << 6 | (p[k] & 0x3F);
        }
        // 过长编码、代理区、超出范围
        if ((extra == 2 && (c < 0x800 || (c >= 0xD800 && c < 0xE000))) || (extra == 3 && (c < 0x10000 || c > 0x10FFFF))) return false;
        p += extra + 1;
        // 超出列宽的截掉，但后面还要看完：有不合法的字节时要按 Python 的规则重来
        if (i < width) store(dst + 4 * i++, c);
    }
    std::memset(dst + 4 * i, 0, 4 * (width - i));
    return true;
}

// ---------------- 二进制 → 文本 ----------------

template <class T>
void append_int(T v, std::string& out) {
    char buf[24];
    auto [end, ec] = std::to_chars(buf, buf + sizeof buf, v);
    out.append(buf, end);
}

// 同 Python 的 repr(float)：最短的、能原样读回来的表示，[1e-4, 1e16) 里用十进制，之外用科学计数法。传 float 进来时
// 按 float32 取最短的
template <class T>
void append_float(T v, std::string& out) {
    if (std::isnan(v)) {
        out += "nan";
        return;
    }
    if (std::isinf(v)) {
        out += v < 0 ? "-inf" : "inf";
        return;
    }
    if (std::signbit(v)) {
        out += '-';
        v = -v;
    }
    if (v == 0) {
        out += "0.0";
        return;
    }
#if defined(__cpp_lib_to_chars) && __cpp_lib_to_chars >= 201611L
    char buf[40];
    auto [end, ec] = std::to_chars(buf, buf + sizeof buf, v, std::chars_format::scientific);
    // d[.ddd]e±XX → 各位数字与指数
    char digits[24];
    int n = 0;
    const char* p = buf;
    for (; p < end && *p != 'e'; p++) {
        if (*p != '.') digits[n++] = *p;
    }
    int exp = 0;
    const char* q = p + 1;
    const bool negative = *q == '-';
    std::from_chars(q + 1, end, exp);
    if (negative) exp = -exp;
    if (exp >= -4 && exp < 16) {
        if (exp < 0) {
            out += "0.";
            out.append(static_cast<std::size_t>(-exp - 1), '0');
            out.append(digits, static_cast<std::size_t>(n));
        } else if (n <= exp + 1) {
            out.append(digits, static_cast<std::size_t>(n));
            out.append(static_cast<std::size_t>(exp + 1 - n), '0');
            out += ".0";
        } else {
            out.append(digits, static_cast<std::size_t>(exp + 1));
            out += '.';
            out.append(digits + exp + 1, static_cast<std::size_t>(n - exp - 1));
        }
    } else {
        out += digits[0];
        if (n > 1) {
            out += '.';
            out.append(digits + 1, static_cast<std::size_t>(n - 1));
        }
        out += exp < 0 ? "e-" : "e+";
        const int e = exp < 0 ? -exp : exp;
        if (e < 10) out += '0';
        append_int(e, out);
    }
#else
    if constexpr (std::is_same_v<T, double>) {
        char* s = PyOS_double_to_string(v, 'r', 0, Py_DTSF_ADD_DOT_0, nullptr);
        if (!s) throw PyError{};
        out += s;
        PyMem_Free(s);
    } else {
        // 逐步加位数，直到能原样读回来，就是最短的
        for (int precision = 1; precision <= 9; precision++) {
            char* s = PyOS_double_to_string(v, 'g', precision, 0, nullptr);
            if (!s) throw PyError{};
            const float back = static_cast<float>(PyOS_string_to_double(s, nullptr, nullptr));
            if (back == v) {
                const double shortest = PyOS_string_to_double(s, nullptr, nullptr);
                PyMem_Free(s);
                append_float(shortest, out);
                return;
            }
            PyMem_Free(s);
        }
        raise(PyExc_SystemError, "hetu._native: float32 has no short representation");
    }
#endif
}

// 补齐用的结尾 0 不算内容
std::size_t trimmed_chars(const char* p, std::size_t width) {
    while (width > 0 && load<std::uint32_t>(p + 4 * (width - 1)) == 0) width--;
    return width;
}

std::size_t trimmed_bytes(const char* p, std::size_t width) {
    while (width > 0 && p[width - 1] == 0) width--;
    return width;
}

void append_utf8(const char* p, std::size_t width, std::string& out) {
    const std::size_t n = trimmed_chars(p, width);
    for (std::size_t i = 0; i < n; i++) {
        const auto c = load<std::uint32_t>(p + 4 * i);
        if (c < 0x80) {
            out += static_cast<char>(c);
        } else if (c < 0x800) {
            out += static_cast<char>(0xC0 | c >> 6);
            out += static_cast<char>(0x80 | (c & 0x3F));
        } else if (c < 0x10000) {
            if (c >= 0xD800 && c < 0xE000) {
                // 落单的代理字符编不成 UTF-8，借 Python 的编码器报 UnicodeEncodeError
                Ref s = Ref::checked(PyUnicode_FromKindAndData(PyUnicode_2BYTE_KIND, &c, 1));
                utf8_view(s.get());
            }
            out += static_cast<char>(0xE0 | c >> 12);
            out += static_cast<char>(0x80 | (c >> 6 & 0x3F));
            out += static_cast<char>(0x80 | (c & 0x3F));
        } else {
            out += static_cast<char>(0xF0 | c >> 18);
            out += static_cast<char>(0x80 | (c >> 12 & 0x3F));
            out += static_cast<char>(0x80 | (c >> 6 & 0x3F));
            out += static_cast<char>(0x80 | (c & 0x3F));
        }
    }
}

// ---------------- 索引编码 ----------------

void append_big_endian(std::uint64_t v, std::string& out) {
    char buf[8];
    for (int i = 7; i >= 0; i--, v >>= 8) buf[i] = static_cast<char>(v & 0xFF);
    out.append(buf, 8);
}

void append_sortable_double(double d, std::string& out) {
    // NaN 不论符号位一律按正 NaN 编码（见 to_sortable_bytes）
    if (std::isnan(d)) d = std::numeric_limits<double>::quiet_NaN();
    const auto bits = std::bit_cast<std::uint64_t>(d);
    append_big_endian(d >= 0 ? bits | 1ULL << 63 : ~bits, out);
}

// from 之后的内容里，0x00 转义成 0x00 0xff：变长的值要能用单个 0x00 自己分隔开
void escape_zeros(std::string& out, std::size_t from) {
    std::size_t at = out.find('\0', from);
    if (at == std::string::npos) return;
    std::string escaped;
    for (std::size_t i = at; i < out.size(); i++) {
        escaped += out[i];
        if (out[i] == '\0') escaped += '\xff';
    }
    out.replace(at, std::string::npos, escaped);
}

Ref raw_bytes(const Field& f, const char* row) { return to_bytes({row + f.offset, f.size}); }

std::uint64_t take_big_endian(std::string_view& in) {
    std::uint64_t v = 0;
    for (const char c : in.substr(0, 8)) v = v << 8 | static_cast<unsigned char>(c);
    in.remove_prefix(std::min<std::size_t>(in.size(), 8));
    return v;
}

// 变长的值：还原 escape_zeros，到组终止符或者末尾为止
std::string take_text(std::string_view& in) {
    std::string text;
    while (!in.empty()) {
        const bool zero = in[0] == '\0', end = zero && in.substr(1, 1) == "\x01";
        if (!end) text += in[0];
        in.remove_prefix(std::min<std::size_t>(in.size(), zero ? 2 : 1));
        if (end) break;
    }
    return text;
}

// Schema::append_sortable 的反过来：取出 in 开头的一个值，in 移到它后面。NaN 编不回来，点查里也没有它
Ref take_sortable(Kind kind, std::string_view& in) {
    switch (kind) {
        case Kind::I8:
        case Kind::I16:
        case Kind::I32:
        case Kind::I64: return Ref::checked(PyLong_FromLongLong(static_cast<std::int64_t>(take_big_endian(in) ^ 1ULL << 63)));
        case Kind::U8:
        case Kind::U16:
        case Kind::U32:
        case Kind::U64: return Ref::checked(PyLong_FromUnsignedLongLong(take_big_endian(in)));
        case Kind::F32:
        case Kind::F64: {
            const std::uint64_t v = take_big_endian(in);
            return Ref::checked(PyFloat_FromDouble(std::bit_cast<double>(v >> 63 ? v ^ 1ULL << 63 : ~v)));
        }
        case Kind::Str: return to_str(take_text(in));
        case Kind::Bytes: return to_bytes(take_text(in));
        case Kind::Other: break;
    }
    return {};
}

}  // namespace

void Schema::decode_row(const Elem* pairs, std::size_t n, char* dst) const {
    // HSET 按 dtype 的顺序写、listpack 编码的 hash 保持这个顺序，所以先猜下一个就是它；猜不中再查表
    std::size_t next = 0, found = 0;
    for (std::size_t i = 0; i + 1 < n; i += 2) {
        const std::string_view name = pairs[i].view();
        if (next >= fields.size() || fields[next].name8 != name) {
            const int at = field_by_name8(name);
            if (at < 0) continue;  // 库里多出来的字段（旧结构留下的）不管
            next = static_cast<std::size_t>(at);
        }
        decode_field(static_cast<int>(next), pairs[i + 1].view(), dst);
        next++;
        found++;
    }
    if (found >= fields.size()) return;
    // 少了字段：报第一个缺的，同 rows_decode_
    for (const Field& f : fields) {
        bool present = false;
        for (std::size_t i = 0; i + 1 < n; i += 2) present = present || pairs[i].view() == f.name8;
        if (!present) {
            PyErr_SetObject(PyExc_KeyError, to_bytes(f.name8).get());
            throw PyError{};
        }
    }
}

void Schema::decode_field(int field, std::string_view s, char* row) const {
    const Field& f = fields[static_cast<std::size_t>(field)];
    char* dst = row + f.offset;
    bool ok = false;
    switch (f.kind) {
        case Kind::I8: ok = parse_int<std::int8_t>(s, dst); break;
        case Kind::I16: ok = parse_int<std::int16_t>(s, dst); break;
        case Kind::I32: ok = parse_int<std::int32_t>(s, dst); break;
        case Kind::I64: ok = parse_int<std::int64_t>(s, dst); break;
        case Kind::U8: ok = parse_int<std::uint8_t>(s, dst); break;
        case Kind::U16: ok = parse_int<std::uint16_t>(s, dst); break;
        case Kind::U32: ok = parse_int<std::uint32_t>(s, dst); break;
        case Kind::U64: ok = parse_int<std::uint64_t>(s, dst); break;
        case Kind::F32: ok = parse_float(s, dst); break;
        case Kind::F64: {
            double d;
            if ((ok = parse_double(s, d))) store(dst, d);
            break;
        }
        case Kind::Str: ok = decode_utf8(s, dst, f.size / 4); break;
        case Kind::Bytes: {
            const std::size_t n = std::min(s.size(), f.size);
            std::memcpy(dst, s.data(), n);
            std::memset(dst + n, 0, f.size - n);
            ok = true;
            break;
        }
        case Kind::Other: break;
    }
    if (ok) return;
    PyObject* args[] = {reinterpret_cast<PyObject*>(f.descr), nullptr};
    Ref text = to_bytes(s);
    args[1] = text.get();
    Ref raw = Ref::checked(PyObject_Vectorcall(slow("slow_decode"), args, 2, nullptr));
    if (!PyBytes_Check(raw.get()) || static_cast<std::size_t>(PyBytes_GET_SIZE(raw.get())) != f.size) {
        raise(PyExc_SystemError, "hetu._native: slow_decode returned a wrong size");
    }
    std::memcpy(dst, PyBytes_AS_STRING(raw.get()), f.size);
}

void Schema::append_text(int field, const char* row, bool whole_row, std::string& out) const {
    const Field& f = fields[static_cast<std::size_t>(field)];
    const char* p = row + f.offset;
    switch (f.kind) {
        case Kind::I8: append_int(static_cast<int>(load<std::int8_t>(p)), out); return;
        case Kind::I16: append_int(load<std::int16_t>(p), out); return;
        case Kind::I32: append_int(load<std::int32_t>(p), out); return;
        case Kind::I64: append_int(load<std::int64_t>(p), out); return;
        case Kind::U8: append_int(static_cast<int>(load<std::uint8_t>(p)), out); return;
        case Kind::U16: append_int(load<std::uint16_t>(p), out); return;
        case Kind::U32: append_int(load<std::uint32_t>(p), out); return;
        case Kind::U64: append_int(load<std::uint64_t>(p), out); return;
        case Kind::F32: {
            const float v = load<float>(p);
            if (whole_row) {
                append_float(static_cast<double>(v), out);
                return;
            }
            // str(np.float32) 从多大、多小开始用科学计数法，numpy 各版本不一样。这个区间里都是十进制
            const float abs = std::fabs(v);
            if (v == 0 || (abs >= 1e-3f && abs < 1e6f)) {
                append_float(v, out);
                return;
            }
            break;
        }
        case Kind::F64: append_float(load<double>(p), out); return;
        case Kind::Str: append_utf8(p, f.size / 4, out); return;
        case Kind::Bytes: out.append(p, trimmed_bytes(p, f.size)); return;
        case Kind::Other: break;
    }
    Ref raw = raw_bytes(f, row);
    PyObject* args[] = {reinterpret_cast<PyObject*>(f.descr), raw.get(), whole_row ? Py_True : Py_False};
    Ref text = Ref::checked(PyObject_Vectorcall(slow("slow_text"), args, 3, nullptr));
    out += utf8_view(text.get());
}

Ref Schema::make_dict(const char* row) const {
    Ref out = Ref::checked(PyDict_New());
    const auto from_int = [](auto v) { return Ref::checked(PyLong_FromLongLong(v)); };
    for (const Field& f : fields) {
        const char* p = row + f.offset;
        Ref value;
        switch (f.kind) {
            case Kind::I8: value = from_int(load<std::int8_t>(p)); break;
            case Kind::I16: value = from_int(load<std::int16_t>(p)); break;
            case Kind::I32: value = from_int(load<std::int32_t>(p)); break;
            case Kind::I64: value = from_int(load<std::int64_t>(p)); break;
            case Kind::U8: value = from_int(load<std::uint8_t>(p)); break;
            case Kind::U16: value = from_int(load<std::uint16_t>(p)); break;
            case Kind::U32: value = from_int(load<std::uint32_t>(p)); break;
            case Kind::U64: value = Ref::checked(PyLong_FromUnsignedLongLong(load<std::uint64_t>(p))); break;
            case Kind::F32: value = Ref::checked(PyFloat_FromDouble(load<float>(p))); break;
            case Kind::F64: value = Ref::checked(PyFloat_FromDouble(load<double>(p))); break;
            case Kind::Bytes: value = to_bytes({p, trimmed_bytes(p, f.size)}); break;
            case Kind::Str: {
                const std::size_t n = trimmed_chars(p, f.size / 4);
                // 字段不对齐，先拷出来
                std::u32string text(n, U'\0');
                std::memcpy(text.data(), p, 4 * n);
                value = Ref::checked(PyUnicode_FromKindAndData(PyUnicode_4BYTE_KIND, text.data(), static_cast<Py_ssize_t>(n)));
                break;
            }
            case Kind::Other: {
                Ref scalar = Ref::checked(PyArray_Scalar(const_cast<char*>(p), f.descr, nullptr));
                value = Ref::checked(PyObject_CallMethod(scalar.get(), "item", nullptr));
                break;
            }
        }
        check(PyDict_SetItem(out.get(), f.name.get(), value.get()));
    }
    return out;
}

void Schema::append_sortable(int field, const char* row, std::string& out) const {
    const Field& f = fields[static_cast<std::size_t>(field)];
    const char* p = row + f.offset;
    // 有符号整数加 2^63，就是翻转 int64 的符号位
    const auto put_signed = [&](std::int64_t v) { append_big_endian(static_cast<std::uint64_t>(v) ^ 1ULL << 63, out); };
    switch (f.kind) {
        case Kind::I8: put_signed(load<std::int8_t>(p)); return;
        case Kind::I16: put_signed(load<std::int16_t>(p)); return;
        case Kind::I32: put_signed(load<std::int32_t>(p)); return;
        case Kind::I64: put_signed(load<std::int64_t>(p)); return;
        case Kind::U8: append_big_endian(load<std::uint8_t>(p), out); return;
        case Kind::U16: append_big_endian(load<std::uint16_t>(p), out); return;
        case Kind::U32: append_big_endian(load<std::uint32_t>(p), out); return;
        case Kind::U64: append_big_endian(load<std::uint64_t>(p), out); return;
        case Kind::F32: append_sortable_double(load<float>(p), out); return;
        case Kind::F64: append_sortable_double(load<double>(p), out); return;
        case Kind::Str: {
            const std::size_t from = out.size();
            append_utf8(p, f.size / 4, out);
            escape_zeros(out, from);
            return;
        }
        case Kind::Bytes: {
            const std::size_t from = out.size();
            out.append(p, trimmed_bytes(p, f.size));
            escape_zeros(out, from);
            return;
        }
        case Kind::Other: break;
    }
    Ref raw = raw_bytes(f, row);
    PyObject* args[] = {reinterpret_cast<PyObject*>(f.descr), raw.get()};
    Ref encoded = Ref::checked(PyObject_Vectorcall(slow("slow_sortable"), args, 2, nullptr));
    out += bytes_view(encoded.get());
}

void Schema::append_group_prefix(int index, const char* row, std::string& out) const {
    for (const int g : indexes[static_cast<std::size_t>(index)].groups) {
        append_sortable(g, row, out);
        // 变长的分组列后面跟终止符（GROUP_TERMINATOR）。看 dtype：大端的字符串列是 Kind::Other
        const char kind = fields[static_cast<std::size_t>(g)].descr->kind;
        if (kind == 'U' || kind == 'S') out.append("\x00\x01", 2);
    }
}

void Schema::append_index_value(int index, const char* row, std::string& out) const {
    append_group_prefix(index, row, out);
    append_sortable(indexes[static_cast<std::size_t>(index)].field, row, out);
}

Ref Schema::index_value_key(int index, std::string_view value) const {
    const Index& ix = indexes[static_cast<std::size_t>(index)];
    const auto take = [&](int field) { return take_sortable(fields[static_cast<std::size_t>(field)].kind, value); };
    if (ix.groups.empty()) return take(ix.field);
    Ref key = Ref::checked(PyTuple_New(static_cast<Py_ssize_t>(ix.groups.size()) + 1));
    for (std::size_t i = 0; i <= ix.groups.size(); i++) {
        Ref part = take(i < ix.groups.size() ? ix.groups[i] : ix.field);
        if (!part) return {};
        PyTuple_SET_ITEM(key.get(), static_cast<Py_ssize_t>(i), part.release());
    }
    return key;
}

bool Schema::field_changed(int field, const char* a, const char* b) const {
    const Field& f = fields[static_cast<std::size_t>(field)];
    const char *pa = a + f.offset, *pb = b + f.offset;
    if (std::memcmp(pa, pb, f.size) == 0) return false;
    switch (f.kind) {
        case Kind::F32: return load<float>(pa) != load<float>(pb);
        case Kind::F64: return load<double>(pa) != load<double>(pb);
        case Kind::Other: {
            Ref ra = raw_bytes(f, a), rb = raw_bytes(f, b);
            PyObject* args[] = {reinterpret_cast<PyObject*>(f.descr), ra.get(), rb.get()};
            Ref r = Ref::checked(PyObject_Vectorcall(slow("slow_differs"), args, 3, nullptr));
            return r.get() == Py_True;
        }
        default: return true;  // 整数、字符串：字节不同值就不同
    }
}

std::int64_t Schema::row_id(const char* row) const { return load<std::int64_t>(row + fields[static_cast<std::size_t>(id_field)].offset); }

std::int32_t Schema::row_version(const char* row) const {
    return load<std::int32_t>(row + fields[static_cast<std::size_t>(version_field)].offset);
}

void append_row_id_token(std::int64_t row_id, std::string& out) {
    static constexpr char hex[] = "0123456789abcdef";
    std::uint64_t v = static_cast<std::uint64_t>(row_id) ^ 1ULL << 63;
    char buf[16];
    for (int i = 15; i >= 0; i--, v >>= 4) buf[i] = hex[v & 15];
    out.append(buf, 16);
}

std::int64_t member_row_id(std::string_view member) {
    std::uint64_t v = 0;
    const std::string_view token = member.size() >= 16 ? member.substr(member.size() - 16) : member;
    auto [end, ec] = std::from_chars(token.data(), token.data() + token.size(), v, 16);
    if (token.size() != 16 || ec != std::errc{} || end != token.data() + token.size()) {
        Ref bad = to_bytes(member);
        raise(PyExc_ValueError, "malformed row id in index member %R", bad.get());
    }
    return static_cast<std::int64_t>(v ^ 1ULL << 63);
}

std::string_view member_value(std::string_view member) { return member.substr(0, member.size() < 17 ? 0 : member.size() - 17); }

void append_sortable_token(std::string_view sortable, std::string& out) {
    if (sortable.size() <= 32) {
        static constexpr char hex[] = "0123456789abcdef";
        for (const char c : sortable) {
            out += hex[static_cast<unsigned char>(c) >> 4];
            out += hex[c & 15];
        }
        return;
    }
    // 长字符串取 blake2b 摘要，少见，用 Python 的 hashlib
    static PyObject* fn = nullptr;
    if (!fn) fn = import_attr("hetu.data.backend.base", "sortable_token").release();
    Ref arg = to_bytes(sortable);
    Ref token = Ref::checked(PyObject_CallOneArg(fn, arg.get()));
    out += utf8_view(token.get());
}

}  // namespace hetu
