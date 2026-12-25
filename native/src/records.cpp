// 行对象：每个组件一个 np.record 的子类，字段是 C 的描述符。
//
// np.record 的字段读写是 Python 写的 __getattribute__ / __setattr__，读一次约 1 µs；换成描述符是 20 ns 左右。别的都继承
// np.record：下标、copy、item、比较、打印，用户代码看不出区别。组件的 dtype.type 就是这个子类，numpy 自己造出来的元素也是它。
//
// 读到的仍是 numpy 标量，不是 python 的 int / float：运算规则（溢出、float32 的精度）、.item() 这些都不能变。
// 写入只有值肯定放得下、不用转换时才直接写，其余交给 np.void.setfield，越界、截断、报错都和原来一样。
//
// 行类型不等于布局：numpy 从一个 dtype 造另一个时会把行类型一起传过去，只取部分列、重排（repack_fields）、换字节序之后，元素还是
// 这个类型，偏移却变了。所以按偏移读写之前都要先核对 same_layout，对不上的按名字走 numpy 原来的路，不然就是读写别处的内存。
#include "schema.hpp"

#include <cmath>
#include <limits>
#include <type_traits>

namespace hetu {

namespace {

struct Slot {
    PyObject* name;
    PyObject* fields;  // 组件 dtype 的 fields。布局相同的 dtype 共用同一个对象
    npy_intp offset;
    npy_intp size;
    PyArray_Descr* descr;
    PyTypeObject* scalar;  // 这个字段读出来的 numpy 标量类型
};

// numpy 的数值标量都是对象头后面跟一个值
template <class T>
struct ScalarObject {
    PyObject_HEAD
    T value;
};

const Slot& slot_of(void* closure) { return *static_cast<const Slot*>(closure); }

PyObject* fields_of(PyObject* self) {
    return PyDataType_FIELDS(reinterpret_cast<PyArray_Descr*>(reinterpret_cast<PyVoidScalarObject*>(self)->descr));
}

bool same_layout(PyObject* self, const Slot& slot) { return fields_of(self) == slot.fields; }

PyMappingMethods* void_mapping() { return PyVoidArrType_Type.tp_as_mapping; }

PyObject* numpy_record() {
    static PyObject* type = nullptr;
    if (!type) type = import_attr("numpy", "record").release();
    return type;
}

// np.void 对没有的字段报 KeyError 或 ValueError，访问属性要报 AttributeError
void as_attribute_error(PyObject* name) {
    if (!PyErr_ExceptionMatches(PyExc_KeyError) && !PyErr_ExceptionMatches(PyExc_ValueError)) return;
    PyErr_Clear();
    PyErr_Format(PyExc_AttributeError, "'record' object has no attribute '%U'", name);
}

// 布局对不上时的读、写
PyObject* get_by_name(PyObject* self, PyObject* name) {
    PyObject* value = void_mapping()->mp_subscript(self, name);
    if (!value) as_attribute_error(name);
    return value;
}

int set_by_name(PyObject* self, PyObject* name, PyObject* value) {
    PyObject* fields = fields_of(self);
    const int known = fields ? PyDict_Contains(fields, name) : 0;
    if (known > 0) return void_mapping()->mp_ass_subscript(self, name, value);
    if (!known) PyErr_Format(PyExc_AttributeError, "'record' object has no attribute '%U'", name);
    return -1;
}

// 要先核对过 same_layout
char* field_data(PyObject* self, const Slot& slot) {
    return static_cast<char*>(static_cast<void*>(reinterpret_cast<PyVoidScalarObject*>(self)->obval)) + slot.offset;
}

template <class T>
PyObject* get_number(PyObject* self, void* closure) {
    const Slot& slot = slot_of(closure);
    if (!same_layout(self, slot)) return get_by_name(self, slot.name);
    PyObject* o = slot.scalar->tp_alloc(slot.scalar, 0);
    if (o) std::memcpy(&reinterpret_cast<ScalarObject<T>*>(o)->value, field_data(self, slot), sizeof(T));
    return o;
}

PyObject* get_any(PyObject* self, void* closure) {
    const Slot& slot = slot_of(closure);
    if (!same_layout(self, slot)) return get_by_name(self, slot.name);
    return PyArray_Scalar(field_data(self, slot), slot.descr, nullptr);
}

// 原来的写法：np.void.setfield(值, dtype, 偏移)
int set_any(PyObject* self, PyObject* value, void* closure) {
    static PyObject* setfield = PyUnicode_InternFromString("setfield");
    const Slot& slot = slot_of(closure);
    Ref offset = Ref::steal(PyLong_FromSsize_t(slot.offset));
    if (!offset) return -1;
    PyObject* args[] = {self, value, reinterpret_cast<PyObject*>(slot.descr), offset.get()};
    Ref done = Ref::steal(PyObject_VectorcallMethod(setfield, args, 4, nullptr));
    return done ? 0 : -1;
}

// 各种写法开头都要过的：删除字段、布局对不上、只读的行。返回 true 就是处理完了，result 是结果
bool set_unusual(PyObject* self, PyObject* value, void* closure, int& result) {
    const Slot& slot = slot_of(closure);
    if (value && same_layout(self, slot)) {
        if (reinterpret_cast<PyVoidScalarObject*>(self)->flags & NPY_ARRAY_WRITEABLE) return false;
        result = set_any(self, value, closure);  // 由 numpy 报错
    } else if (value) {
        result = set_by_name(self, slot.name, value);
    } else {
        PyErr_Format(PyExc_AttributeError, "cannot delete a field of '%s'", Py_TYPE(self)->tp_name);
        result = -1;
    }
    return true;
}

template <class T>
int set_number(PyObject* self, PyObject* value, void* closure) {
    const Slot& slot = slot_of(closure);
    if (int result; set_unusual(self, value, closure, result)) return result;
    char* dst = field_data(self, slot);
    // 同类型的标量：row.a = row.b、row.gold += 1 的结果
    if (Py_IS_TYPE(value, slot.scalar)) {
        std::memcpy(dst, &reinterpret_cast<ScalarObject<T>*>(value)->value, sizeof(T));
        return 0;
    }
    if constexpr (std::is_integral_v<T>) {
        if (PyLong_CheckExact(value)) {
            int overflow;
            const long long v = PyLong_AsLongLongAndOverflow(value, &overflow);
            if (!overflow && std::in_range<T>(v)) {
                const T t = static_cast<T>(v);
                std::memcpy(dst, &t, sizeof t);
                return 0;
            }
        }
    } else {
        // np.float64 是 float 的子类，也走这里
        if (PyFloat_Check(value)) {
            const double v = PyFloat_AS_DOUBLE(value);
            const T t = static_cast<T>(v);
            if (std::isfinite(t) || !std::isfinite(v)) {  // float32 溢出时 numpy 会发警告
                std::memcpy(dst, &t, sizeof t);
                return 0;
            }
        } else if (PyLong_CheckExact(value)) {
            int overflow;
            const long long v = PyLong_AsLongLongAndOverflow(value, &overflow);
            if (!overflow && v >= -(1LL << 53) && v <= 1LL << 53) {  // 再大的整数转成浮点要舍入
                const T t = static_cast<T>(static_cast<double>(v));
                std::memcpy(dst, &t, sizeof t);
                return 0;
            }
        }
    }
    return set_any(self, value, closure);
}

int set_str(PyObject* self, PyObject* value, void* closure) {
    const Slot& slot = slot_of(closure);
    if (int result; set_unusual(self, value, closure, result)) return result;
    if (!PyUnicode_Check(value)) return set_any(self, value, closure);
    char* dst = field_data(self, slot);
    const Py_ssize_t width = slot.size / 4, length = PyUnicode_GET_LENGTH(value);
    const Py_ssize_t n = length < width ? length : width;
    const int kind = PyUnicode_KIND(value);
    const void* data = PyUnicode_DATA(value);
    for (Py_ssize_t i = 0; i < n; i++) {
        const Py_UCS4 c = PyUnicode_READ(kind, data, i);
        std::memcpy(dst + 4 * i, &c, 4);
    }
    std::memset(dst + 4 * n, 0, static_cast<std::size_t>(4 * (width - n)));
    return 0;
}

int set_bytes(PyObject* self, PyObject* value, void* closure) {
    const Slot& slot = slot_of(closure);
    if (int result; set_unusual(self, value, closure, result)) return result;
    if (!PyBytes_Check(value)) return set_any(self, value, closure);
    char* dst = field_data(self, slot);
    const Py_ssize_t length = PyBytes_GET_SIZE(value);
    const Py_ssize_t n = length < slot.size ? length : slot.size;
    std::memcpy(dst, PyBytes_AS_STRING(value), static_cast<std::size_t>(n));
    std::memset(dst + n, 0, static_cast<std::size_t>(slot.size - n));
    return 0;
}

int set_other(PyObject* self, PyObject* value, void* closure) {
    if (int result; set_unusual(self, value, closure, result)) return result;
    return set_any(self, value, closure);
}

template <class T>
PyGetSetDef number(const char* name, Slot* slot) {
    return {name, get_number<T>, set_number<T>, nullptr, slot};
}

PyGetSetDef descriptor(const Field& f, const char* name, Slot* slot) {
    switch (f.kind) {
        case Kind::I8: return number<std::int8_t>(name, slot);
        case Kind::I16: return number<std::int16_t>(name, slot);
        case Kind::I32: return number<std::int32_t>(name, slot);
        case Kind::I64: return number<std::int64_t>(name, slot);
        case Kind::U8: return number<std::uint8_t>(name, slot);
        case Kind::U16: return number<std::uint16_t>(name, slot);
        case Kind::U32: return number<std::uint32_t>(name, slot);
        case Kind::U64: return number<std::uint64_t>(name, slot);
        case Kind::F32: return number<float>(name, slot);
        case Kind::F64: return number<double>(name, slot);
        case Kind::Str: return {name, get_any, set_str, nullptr, slot};
        case Kind::Bytes: return {name, get_any, set_bytes, nullptr, slot};
        case Kind::Other: break;
    }
    return {name, get_any, set_other, nullptr, slot};
}

// name 是这个类型自己的字段、布局也对得上，就返回它的描述符（新引用），否则为空、不设异常
Ref own_field(PyObject* self, PyObject* name) {
    PyTypeObject* type = Py_TYPE(self);
    Ref d = Ref::steal(PyObject_GetAttr(reinterpret_cast<PyObject*>(type), name));
    if (!d) {
        PyErr_Clear();
        return {};
    }
    if (!Py_IS_TYPE(d.get(), &PyGetSetDescr_Type) || PyDescr_TYPE(d.get()) != type) return {};
    const PyGetSetDef* def = reinterpret_cast<PyGetSetDescrObject*>(d.get())->d_getset;
    if (!same_layout(self, slot_of(def->closure))) return {};
    return d;
}

PyObject* record_getattro(PyObject* self, PyObject* name) {
    PyObject* value = PyObject_GenericGetAttr(self, name);
    if (value || !PyErr_ExceptionMatches(PyExc_AttributeError)) return value;
    // 改过名、多出来的列，组件的行类型上没有
    PyObject* fields = fields_of(self);
    if (!fields) return nullptr;
    PyObject* error = PyErr_GetRaisedException();
    const int known = PyDict_Contains(fields, name);
    if (known) {
        Py_DECREF(error);
        return known > 0 ? void_mapping()->mp_subscript(self, name) : nullptr;
    }
    PyErr_SetRaisedException(error);
    return nullptr;
}

// np.record 的 __setattr__：写不存在的字段要报 AttributeError。直接用 PyObject_GenericSetAttr 的话，
// 写错的字段名会悄悄进实例的 __dict__
int record_setattro(PyObject* self, PyObject* name, PyObject* value) {
    if (Ref d = own_field(self, name)) return Py_TYPE(d.get())->tp_descr_set(d.get(), self, value);
    if (!value) {
        PyErr_Format(PyExc_AttributeError, "'%s' object has no attribute '%U'", Py_TYPE(self)->tp_name, name);
        return -1;
    }
    // 直接叫 np.record 的那个函数。经它的 tp_setattro 会按 type(self) 再查一遍 __setattr__，又回到这里
    static PyObject* base_setattr = nullptr;
    return guarded_int([&] {
        if (!base_setattr) base_setattr = Ref::checked(PyObject_GetAttrString(numpy_record(), "__setattr__")).release();
        PyObject* args[] = {self, name, value};
        Ref::checked(PyObject_Vectorcall(base_setattr, args, 3, nullptr));
        return 0;
    });
}

PyObject* record_subscript(PyObject* self, PyObject* key) {
    if (PyUnicode_CheckExact(key)) {
        if (Ref d = own_field(self, key)) return Py_TYPE(d.get())->tp_descr_get(d.get(), self, reinterpret_cast<PyObject*>(Py_TYPE(self)));
    }
    PyObject* got = void_mapping()->mp_subscript(self, key);
    if (!got || !PyObject_TypeCheck(got, &PyVoidArrType_Type) || !fields_of(got)) return got;
    // 取几列，numpy 给的是 np.void。换成 np.record，还能按属性读
    Ref part = Ref::steal(got);
    return guarded([&]() -> Ref {
        PyObject* dtype = reinterpret_cast<PyObject*>(reinterpret_cast<PyVoidScalarObject*>(got)->descr);
        Ref as = Ref::checked(PyTuple_Pack(2, numpy_record(), dtype));
        return Ref::checked(PyObject_CallMethod(got, "view", "(O)", as.get()));
    });
}

int record_ass_subscript(PyObject* self, PyObject* key, PyObject* value) {
    if (value && PyUnicode_CheckExact(key)) {
        if (Ref d = own_field(self, key)) return Py_TYPE(d.get())->tp_descr_set(d.get(), self, value);
    }
    return void_mapping()->mp_ass_subscript(self, key, value);
}

PyObject* record_copy(PyObject* self, PyObject* const*, Py_ssize_t, PyObject*) noexcept {
    // 参数（order）对标量没有意义，和 np.generic.copy 一样不看
    const auto* scalar = reinterpret_cast<PyVoidScalarObject*>(self);
    return guarded([&] {
        return new_record(reinterpret_cast<PyArray_Descr*>(scalar->descr), static_cast<const char*>(static_cast<const void*>(scalar->obval)));
    });
}

PyMethodDef record_methods[] = {
    {"copy", reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(record_copy)), METH_FASTCALL | METH_KEYWORDS, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

}  // namespace

// 数据放在一个 bytes 里，标量指向它、把它当 base 拿着。不能让标量自己拥有内存（PyArray_Scalar 的 base 给空就是这样）：
// numpy 的 setfield 等操作会先把标量变成 0 维数组，不拥有内存的得到视图，拥有内存的得到一份拷贝，写进拷贝就丢了。
// numpy 自己造的结构化标量都挂着底层数组，不会碰到
Ref new_record(PyArray_Descr* dtype, const char* data) {
    const npy_intp size = PyDataType_ELSIZE(dtype);
    Ref memory = Ref::checked(PyBytes_FromStringAndSize(data, size));
    PyTypeObject* type = dtype->typeobj;
    Ref record = Ref::checked(type->tp_alloc(type, 0));
    auto* scalar = reinterpret_cast<PyVoidScalarObject*>(record.get());
    Py_SET_SIZE(scalar, size);
    scalar->obval = decltype(scalar->obval)(PyBytes_AS_STRING(memory.get()));
    scalar->descr = decltype(scalar->descr)(Py_NewRef(reinterpret_cast<PyObject*>(dtype)));
    scalar->flags = NPY_ARRAY_CARRAY | NPY_ARRAY_F_CONTIGUOUS;
    scalar->base = memory.release();
    return record;
}

// RowArray.__array_finalize__：numpy 每造一个数组都调它。元素是普通结构化类型的（astype、改过列名）换成 np.record，取出来的
// 行才能按属性读，同 np.recarray；np.recarray 自己的会把组件的行类型也换掉。写成 C 是因为取一列、切片都要经过这里
int finalize_rows(PyArrayObject* array, PyObject*) noexcept {
    PyArray_Descr* dtype = PyArray_DESCR(array);
    if (dtype->typeobj != &PyVoidArrType_Type || !PyDataType_HASFIELDS(dtype)) return 0;
    static PyObject* original = nullptr;
    return guarded_int([&] {
        if (!original) original = Ref::checked(PyObject_GetAttrString(import_attr("numpy", "recarray").get(), "__array_finalize__")).release();
        Ref::checked(PyObject_CallFunctionObjArgs(original, reinterpret_cast<PyObject*>(array), Py_None, nullptr));
        return 0;
    });
}

PyObject* record_type(PyObject*, PyObject* args) noexcept {
    return guarded([&]() -> Ref {
        const char* name;
        PyObject *dtype, *metaclass;
        if (!PyArg_ParseTuple(args, "sO!O!:record_type", &name, &PyArrayDescr_Type, &dtype, &PyType_Type, &metaclass)) throw PyError{};
        refuse_objects(reinterpret_cast<PyArray_Descr*>(dtype));
        PyObject* names = PyDataType_NAMES(reinterpret_cast<PyArray_Descr*>(dtype));
        PyObject* fields = PyDataType_FIELDS(reinterpret_cast<PyArray_Descr*>(dtype));
        if (!names || names == Py_None) raise(PyExc_TypeError, "record_type needs a structured dtype");
        const Py_ssize_t n = PyTuple_GET_SIZE(names);

        // 下面这些和类型活得一样久。组件只在定义时造一次类型，数量有限，不回收
        auto* slots = new Slot[static_cast<std::size_t>(n)];
        auto* getset = new PyGetSetDef[static_cast<std::size_t>(n) + 1]();
        for (Py_ssize_t i = 0; i < n; i++) {
            PyObject* field_name = PyTuple_GET_ITEM(names, i);
            PyObject* item = PyDict_GetItemWithError(fields, field_name);
            if (!item) throw PyError{};
            Field f;
            f.descr = reinterpret_cast<PyArray_Descr*>(PyTuple_GET_ITEM(item, 0));
            f.kind = kind_of(f.descr);
            slots[i] = {
                Py_NewRef(field_name),
                Py_NewRef(fields),
                PyLong_AsSsize_t(PyTuple_GET_ITEM(item, 1)),
                PyDataType_ELSIZE(f.descr),
                reinterpret_cast<PyArray_Descr*>(Py_NewRef(reinterpret_cast<PyObject*>(f.descr))),
                f.descr->typeobj,
            };
            const char* field_name8 = PyUnicode_AsUTF8(field_name);
            if (!field_name8) throw PyError{};
            getset[i] = descriptor(f, field_name8, &slots[i]);
        }
        PyType_Slot type_slots[] = {
            {Py_tp_getset, getset},
            {Py_tp_methods, record_methods},
            {Py_tp_getattro, reinterpret_cast<void*>(record_getattro)},
            {Py_tp_setattro, reinterpret_cast<void*>(record_setattro)},
            {Py_mp_subscript, reinterpret_cast<void*>(record_subscript)},
            {Py_mp_ass_subscript, reinterpret_cast<void*>(record_ass_subscript)},
            {0, nullptr},
        };
        const std::string full_name = std::string("hetu.row.") + name;
        PyType_Spec spec = {full_name.c_str(), 0, 0, Py_TPFLAGS_DEFAULT, type_slots};
        Ref base = import_attr("numpy", "record");
        return Ref::checked(PyType_FromMetaclass(reinterpret_cast<PyTypeObject*>(metaclass), nullptr, &spec, base.get()));
    });
}

}  // namespace hetu
