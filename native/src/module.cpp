// hetu._native 的入口。Python 侧经 hetu/native.py 加载，不要直接 import。
#define HETU_NATIVE_MODULE
#include "common.hpp"

namespace hetu {

void translate_exception() noexcept {
    try {
        throw;
    } catch (const PyError&) {
        if (!PyErr_Occurred()) PyErr_SetString(PyExc_SystemError, "hetu._native: PyError without a Python exception");
    } catch (const std::bad_alloc&) {
        PyErr_NoMemory();
    } catch (const std::exception& e) {
        PyErr_Format(PyExc_RuntimeError, "hetu._native: %s", e.what());
    } catch (...) {
        PyErr_SetString(PyExc_RuntimeError, "hetu._native: unknown C++ exception");
    }
}

Ref import_attr(const char* module, const char* name) {
    Ref m = Ref::checked(PyImport_ImportModule(module));
    return Ref::checked(PyObject_GetAttrString(m.get(), name));
}

namespace {

// Python 侧（hetu/native.py 的 API_VERSION）和这里对不上就报错：多半是源码更新了、扩展没重新编译。
// 改了两边之间的接口就一起加一
constexpr int kApiVersion = 2;

int import_numpy() {
    import_array1(-1);
    return 0;
}

int exec_module(PyObject* m) {
    if (import_numpy() < 0) return -1;
    return guarded_int([&] {
        check(PyModule_AddIntConstant(m, "API_VERSION", kApiVersion));
        init_schema(m);
        init_query(m);
        init_net(m);
        init_session(m);
        init_repo(m);
        init_pipeline(m);
        init_ws(m);
        return 0;
    });
}

PyModuleDef_Slot slots[] = {
    {Py_mod_exec, reinterpret_cast<void*>(exec_module)},
    {Py_mod_multiple_interpreters, Py_MOD_MULTIPLE_INTERPRETERS_NOT_SUPPORTED},
    {0, nullptr},
};

PyModuleDef definition = {
    PyModuleDef_HEAD_INIT, "hetu._native", "HeTu C++ core", 0, nullptr, slots, nullptr, nullptr, nullptr,
};

}  // namespace
}  // namespace hetu

PyMODINIT_FUNC PyInit__native() { return PyModuleDef_Init(&hetu::definition); }
