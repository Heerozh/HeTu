// C++ 内核各文件共用的基础设施：Python 对象的所有权、异常的传递、模块初始化的登记。
//
// 约定（所有文件都要守）：
// - 持有 PyObject* 一律用 Ref，不写裸的 Py_DECREF；借用的引用用裸指针，不跨越会执行 Python 代码的调用。
// - C++ 函数内部出错就抛 PyError（此时 Python 异常已经设好），由入口处的 guarded() 接住、返回 nullptr。
//   交给 Python 的函数、类型的槽位、事件循环的回调都是入口，一律包 guarded()：异常不能穿过 C 的栈帧。
// - 只在持有 GIL 的事件循环线程里用，不加锁。模块不支持子解释器。
#pragma once

#define PY_SSIZE_T_CLEAN
#include <Python.h>

#define NPY_NO_DEPRECATED_API NPY_2_0_API_VERSION
#define NPY_TARGET_VERSION NPY_2_0_API_VERSION
#define PY_ARRAY_UNIQUE_SYMBOL hetu_native_array_api
#ifndef HETU_NATIVE_MODULE  // 只有 module.cpp 定义它，由它导入 numpy 的 C API
#define NO_IMPORT_ARRAY
#endif
#include <numpy/arrayobject.h>
#include <numpy/arrayscalars.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <new>
#include <string>
#include <string_view>
#include <utility>

namespace hetu {

// Python 异常已经设好，只管往外退
struct PyError {};

// 拥有一个引用。默认为空
class Ref {
public:
    Ref() = default;
    static Ref steal(PyObject* o) { return Ref(o); }
    static Ref borrow(PyObject* o) {
        Py_XINCREF(o);
        return Ref(o);
    }
    // 接住 C API 返回的新引用；返回了 nullptr 就抛 PyError
    static Ref checked(PyObject* o) {
        if (!o) throw PyError{};
        return Ref(o);
    }
    Ref(const Ref& r) : o_(r.o_) { Py_XINCREF(o_); }
    Ref(Ref&& r) noexcept : o_(std::exchange(r.o_, nullptr)) {}
    Ref& operator=(Ref r) noexcept {
        std::swap(o_, r.o_);
        return *this;
    }
    ~Ref() { Py_XDECREF(o_); }

    PyObject* get() const { return o_; }
    PyObject* release() { return std::exchange(o_, nullptr); }
    PyObject* new_ref() const { return Py_XNewRef(o_); }
    void reset() { Ref().swap(*this); }
    void swap(Ref& r) noexcept { std::swap(o_, r.o_); }
    explicit operator bool() const { return o_ != nullptr; }

private:
    explicit Ref(PyObject* o) : o_(o) {}
    PyObject* o_ = nullptr;
};

// C API 返回 -1 表示出错的
inline void check(int rc) {
    if (rc < 0) throw PyError{};
}

// PyErr_Format 的格式串只能是 ASCII，写中文的话抛出来的是 ValueError。这里在编译时查，写了就编不过。
// 用户能看到的文案本来就该在 Python 里、包 _()
struct AsciiFormat {
    const char* text;
    consteval AsciiFormat(const char* s) : text(s) {
        for (; *s; s++) {
            if (static_cast<unsigned char>(*s) > 127) throw "the format string must be ASCII";
        }
    }
};

template <class... Args>
[[noreturn]] void raise(PyObject* type, AsciiFormat format, Args... args) {
    PyErr_Format(type, format.text, args...);
    throw PyError{};
}

// 把正在处理的 C++ 异常变成 Python 异常。只在 catch (...) 里调用
void translate_exception() noexcept;

// 入口：f 返回新引用（或 Ref）。出错时返回 nullptr，Python 异常已设好
template <class F>
PyObject* guarded(F&& f) noexcept {
    try {
        if constexpr (std::is_same_v<decltype(f()), Ref>) {
            return f().release();
        } else {
            return f();
        }
    } catch (...) {
        translate_exception();
        return nullptr;
    }
}

// 返回 int 的入口（setter、traverse 之外的槽位），出错返回 -1
template <class F>
int guarded_int(F&& f) noexcept {
    try {
        return f();
    } catch (...) {
        translate_exception();
        return -1;
    }
}

inline std::string_view bytes_view(PyObject* o) {
    return {PyBytes_AS_STRING(o), static_cast<std::size_t>(PyBytes_GET_SIZE(o))};
}

// str 的 UTF-8。返回的内存归这个 str 所有，和它活得一样久
inline std::string_view utf8_view(PyObject* o) {
    Py_ssize_t n;
    const char* p = PyUnicode_AsUTF8AndSize(o, &n);
    if (!p) throw PyError{};
    return {p, static_cast<std::size_t>(n)};
}

inline Ref to_str(std::string_view s) {
    return Ref::checked(PyUnicode_DecodeUTF8(s.data(), static_cast<Py_ssize_t>(s.size()), nullptr));
}

inline Ref to_bytes(std::string_view s) {
    return Ref::checked(PyBytes_FromStringAndSize(s.data(), static_cast<Py_ssize_t>(s.size())));
}

// 从 Python 模块里取一个属性，比如 import_attr("hetu.data.backend.base", "RaceCondition")。用到时才调，
// 不要在模块初始化时调：那时 hetu 的包还没导入完
Ref import_attr(const char* module, const char* name);

// 各文件的初始化：往模块里加类型、函数。定义在各自的 .cpp 里，module.cpp 依次调用
void init_schema(PyObject* module);
void init_query(PyObject* module);
void init_net(PyObject* module);
void init_session(PyObject* module);
void init_repo(PyObject* module);
void init_pipeline(PyObject* module);
void init_ws(PyObject* module);

}  // namespace hetu
