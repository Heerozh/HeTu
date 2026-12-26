#include "schema.hpp"

#include <algorithm>

namespace hetu {

Kind kind_of(PyArray_Descr* d) {
    if (!PyArray_ISNBO(d->byteorder)) return Kind::Other;  // 大端的，少见
    const npy_intp size = PyDataType_ELSIZE(d);
    switch (d->kind) {
        case 'i':
            return size == 1 ? Kind::I8 : size == 2 ? Kind::I16 : size == 4 ? Kind::I32 : size == 8 ? Kind::I64 : Kind::Other;
        case 'u':
            return size == 1 ? Kind::U8 : size == 2 ? Kind::U16 : size == 4 ? Kind::U32 : size == 8 ? Kind::U64 : Kind::Other;
        case 'f':
            // longdouble 在 Windows 上也是 8 字节，但它是另一种类型，标量不是 np.float64
            return d->type_num == NPY_FLOAT ? Kind::F32 : d->type_num == NPY_DOUBLE ? Kind::F64 : Kind::Other;
        case 'U': return Kind::Str;
        case 'S': return Kind::Bytes;
        default: return Kind::Other;
    }
}

namespace {

Ref attr(PyObject* o, const char* name) { return Ref::checked(PyObject_GetAttrString(o, name)); }

bool contains(PyObject* container, PyObject* item) {
    const int r = PySequence_Contains(container, item);
    check(r);
    return r == 1;
}

Ref interned(PyObject* name) {
    PyObject* s = Py_NewRef(name);
    PyUnicode_InternInPlace(&s);
    return Ref::steal(s);
}

struct SchemaObject {
    PyObject_HEAD
    Schema* schema;
};

PyTypeObject* schema_type = nullptr;
PyObject* row_array_type = nullptr;  // hetu.data.rows.RowArray

}  // namespace

void refuse_objects(PyArray_Descr* dtype) {
    if (PyDataType_REFCHK(dtype)) raise(PyExc_TypeError, "columns of Python objects are not supported: %S", dtype);
}

Schema::Schema(PyObject* comp_cls) {
    comp_name = utf8_view(attr(comp_cls, "name_").get());
    Ref dtype = attr(comp_cls, "dtypes");
    if (!PyArray_DescrCheck(dtype.get())) raise(PyExc_TypeError, "dtypes must be a np.dtype");
    refuse_objects(reinterpret_cast<PyArray_Descr*>(dtype.get()));
    dtype_ = reinterpret_cast<PyArray_Descr*>(dtype.new_ref());
    row_size = static_cast<std::size_t>(PyDataType_ELSIZE(dtype_));

    PyObject* names = PyDataType_NAMES(dtype_);
    PyObject* by_name = PyDataType_FIELDS(dtype_);
    for (Py_ssize_t i = 0; i < PyTuple_GET_SIZE(names); i++) {
        Field f;
        f.name = interned(PyTuple_GET_ITEM(names, i));
        f.name8 = utf8_view(f.name.get());
        PyObject* item = PyDict_GetItemWithError(by_name, f.name.get());  // (descr, 偏移[, 标题])
        if (!item) throw PyError{};
        f.descr = reinterpret_cast<PyArray_Descr*>(Py_NewRef(PyTuple_GET_ITEM(item, 0)));
        f.kind = kind_of(f.descr);
        f.offset = static_cast<std::size_t>(PyLong_AsSsize_t(PyTuple_GET_ITEM(item, 1)));
        f.size = static_cast<std::size_t>(PyDataType_ELSIZE(f.descr));
        fields.push_back(std::move(f));
    }
    id_field = field_by_name8("id");
    version_field = field_by_name8("_version");
    if (id_field < 0 || version_field < 0) raise(PyExc_ValueError, "component has no id or _version field");
    if (fields[static_cast<std::size_t>(id_field)].kind != Kind::I64 || fields[static_cast<std::size_t>(version_field)].kind != Kind::I32) {
        raise(PyExc_TypeError, "id must be int64 and _version must be int32");
    }

    Ref uniques = attr(comp_cls, "uniques_"), point_subs = attr(comp_cls, "point_subs_");
    Ref groups = attr(comp_cls, "index_groups_"), seq = attr(comp_cls, "commit_seq_");
    Ref index_names = Ref::checked(PySequence_List(attr(comp_cls, "indexes_").get()));
    for (Py_ssize_t i = 0; i < PyList_GET_SIZE(index_names.get()); i++) {
        PyObject* name = PyList_GET_ITEM(index_names.get(), i);
        Index ix;
        ix.name = interned(name);
        ix.name8 = utf8_view(name);
        ix.field = field_by_name8(ix.name8);
        ix.unique = contains(uniques.get(), name);
        PyObject* cols = PyDict_GetItemWithError(groups.get(), name);
        if (!cols) throw PyError{};
        ix.label = comp_name + "." + ix.name8;
        for (Py_ssize_t g = 0; g < PyTuple_GET_SIZE(cols); g++) {
            const std::string_view col = utf8_view(PyTuple_GET_ITEM(cols, g));
            ix.groups.push_back(field_by_name8(col));
            ix.label += g == 0 ? "(" : ",";
            ix.label += col;
        }
        if (!ix.groups.empty()) ix.label += ")";
        ix.point_sub = ix.groups.empty() && contains(point_subs.get(), name);
        const int is_seq = PyObject_RichCompareBool(seq.get(), name, Py_EQ);
        check(is_seq);
        ix.commit_seq = is_seq == 1;
        const int at = static_cast<int>(indexes.size());
        if (ix.commit_seq) seq_index = at;
        fields[static_cast<std::size_t>(ix.field)].indexes.push_back(at);
        for (const int g : ix.groups) fields[static_cast<std::size_t>(g)].indexes.push_back(at);
        indexes.push_back(std::move(ix));
    }

    table_sub = PyObject_IsTrue(attr(comp_cls, "table_sub_").get()) == 1;
    // hidden_fields_ 恒含 _version，只有它时（没有 hidden 列）不用判断。RLS 判定用的列例外：改了它，行会对订阅者变得可见 / 不可见
    Ref hidden = attr(comp_cls, "hidden_fields_");
    if (PyTuple_GET_SIZE(hidden.get()) > 1) {
        quiet_fields.assign(fields.size(), false);
        for (Py_ssize_t i = 0; i < PyTuple_GET_SIZE(hidden.get()); i++) {
            quiet_fields[static_cast<std::size_t>(field_by_name8(utf8_view(PyTuple_GET_ITEM(hidden.get(), i))))] = true;
        }
        Ref rls = attr(comp_cls, "rls_compare_");
        if (PyObject_IsTrue(rls.get()) == 1) {
            Ref column = Ref::checked(PySequence_GetItem(rls.get(), 1));
            const int at = field_by_name8(utf8_view(column.get()));
            if (at >= 0) quiet_fields[static_cast<std::size_t>(at)] = false;
        }
    }
}

Schema::~Schema() {
    for (Field& f : fields) Py_DECREF(f.descr);
    Py_XDECREF(dtype_);
}

int Schema::field_by_name8(std::string_view name) const {
    for (std::size_t i = 0; i < fields.size(); i++) {
        if (fields[i].name8 == name) return static_cast<int>(i);
    }
    return -1;
}

int Schema::find_field(PyObject* name) const {
    for (std::size_t i = 0; i < fields.size(); i++) {
        if (fields[i].name.get() == name) return static_cast<int>(i);
    }
    // 驻留过的 str 相等就是同一个对象，指针没对上就是没有
    if (!PyUnicode_Check(name) || PyUnicode_CHECK_INTERNED(name)) return -1;
    return field_by_name8(utf8_view(name));
}

int Schema::find_index(PyObject* name) const {
    for (std::size_t i = 0; i < indexes.size(); i++) {
        if (indexes[i].name.get() == name) return static_cast<int>(i);
    }
    if (!PyUnicode_Check(name) || PyUnicode_CHECK_INTERNED(name)) return -1;
    const std::string_view name8 = utf8_view(name);
    for (std::size_t i = 0; i < indexes.size(); i++) {
        if (indexes[i].name8 == name8) return static_cast<int>(i);
    }
    return -1;
}

Ref Schema::make_record(const char* row) const { return new_record(dtype_, row); }

Ref Schema::make_rows(const char* rows, std::size_t count) const {
    if (!row_array_type) row_array_type = import_attr("hetu.data.rows", "RowArray").release();
    npy_intp dims[] = {static_cast<npy_intp>(count)};
    Py_INCREF(dtype_);  // NewFromDescr 会偷走一个引用
    Ref arr = Ref::checked(PyArray_NewFromDescr(reinterpret_cast<PyTypeObject*>(row_array_type), dtype_, 1, dims, nullptr, nullptr, 0, nullptr));
    if (count) std::memcpy(PyArray_DATA(reinterpret_cast<PyArrayObject*>(arr.get())), rows, count * row_size);
    return arr;
}

bool Schema::same_layout(PyArray_Descr* descr) const {
    // 切片、取过视图的 dtype 是另一个对象，字段表还是同一个；内容相等的也收
    return descr == dtype_ || PyDataType_FIELDS(descr) == PyDataType_FIELDS(dtype_) || PyArray_EquivTypes(descr, dtype_);
}

const char* Schema::record_data_if_match(PyObject* record) const {
    if (!PyObject_TypeCheck(record, &PyVoidArrType_Type)) return nullptr;
    const auto* scalar = reinterpret_cast<PyVoidScalarObject*>(record);
    if (!same_layout(reinterpret_cast<PyArray_Descr*>(scalar->descr))) return nullptr;
    return static_cast<const char*>(static_cast<const void*>(scalar->obval));
}

const char* Schema::record_data(PyObject* record) const {
    PyArray_Descr* descr = nullptr;
    const char* data = nullptr;
    Ref held;
    if (PyObject_TypeCheck(record, &PyVoidArrType_Type)) {
        const auto* scalar = reinterpret_cast<PyVoidScalarObject*>(record);
        descr = reinterpret_cast<PyArray_Descr*>(scalar->descr);
        data = static_cast<const char*>(static_cast<const void*>(scalar->obval));
    } else if (PyArray_Check(record) && PyArray_NDIM(reinterpret_cast<PyArrayObject*>(record)) == 0) {
        auto* arr = reinterpret_cast<PyArrayObject*>(record);
        descr = PyArray_DESCR(arr);
        data = PyArray_BYTES(arr);
    } else {
        raise(PyExc_TypeError, "a row must be a np.record, not %s", Py_TYPE(record)->tp_name);
    }
    if (!same_layout(descr)) {
        raise(PyExc_AssertionError, "row dtype(%S) does not match component class (%s, %S)", descr, comp_name.c_str(), dtype_);
    }
    return data;
}

const Schema& schema_from(PyObject* o) {
    if (!Py_IS_TYPE(o, schema_type)) raise(PyExc_TypeError, "expected core.Schema, not %s", Py_TYPE(o)->tp_name);
    return *reinterpret_cast<SchemaObject*>(o)->schema;
}

namespace {

const Schema& self_schema(PyObject* self) { return *reinterpret_cast<SchemaObject*>(self)->schema; }

PyObject* schema_new(PyTypeObject* type, PyObject* args, PyObject* kwargs) noexcept {
    return guarded([&]() -> Ref {
        PyObject* comp_cls;
        static const char* keywords[] = {"comp_cls", nullptr};
        if (!PyArg_ParseTupleAndKeywords(args, kwargs, "O:Schema", const_cast<char**>(keywords), &comp_cls)) throw PyError{};
        Ref self = Ref::checked(type->tp_alloc(type, 0));
        reinterpret_cast<SchemaObject*>(self.get())->schema = new Schema(comp_cls);
        return self;
    });
}

void schema_dealloc(PyObject* self) {
    delete reinterpret_cast<SchemaObject*>(self)->schema;
    PyTypeObject* type = Py_TYPE(self);
    type->tp_free(self);
    Py_DECREF(type);
}

// decode_rows([{字段名: 值}, …]) -> RowArray，同 rows_decode_
PyObject* decode_rows(PyObject* self, PyObject* rows) noexcept {
    return guarded([&]() -> Ref {
        const Schema& s = self_schema(self);
        Ref list = Ref::checked(PySequence_Fast(rows, "rows must be an iterable of dicts"));
        const Py_ssize_t n = PySequence_Fast_GET_SIZE(list.get());
        std::string buf(static_cast<std::size_t>(n) * s.row_size, '\0');
        std::vector<Elem> pairs;
        for (Py_ssize_t i = 0; i < n; i++) {
            PyObject* row = PySequence_Fast_GET_ITEM(list.get(), i);
            if (!PyDict_Check(row)) raise(PyExc_TypeError, "each row must be a dict");
            pairs.clear();
            PyObject *key, *value;
            Py_ssize_t pos = 0;
            while (PyDict_Next(row, &pos, &key, &value)) {
                if (!PyBytes_Check(key) || !PyBytes_Check(value)) raise(PyExc_TypeError, "field names and values must be bytes");
                pairs.push_back({Elem::Bulk, PyBytes_GET_SIZE(key), PyBytes_AS_STRING(key)});
                pairs.push_back({Elem::Bulk, PyBytes_GET_SIZE(value), PyBytes_AS_STRING(value)});
            }
            s.decode_row(pairs.data(), pairs.size(), buf.data() + static_cast<std::size_t>(i) * s.row_size);
        }
        return s.make_rows(buf.data(), static_cast<std::size_t>(n));
    });
}

// index_values(索引名, 行数组) -> [bytes]，同 index_value_bytes_list_
PyObject* index_values(PyObject* self, PyObject* const* args, Py_ssize_t nargs) noexcept {
    return guarded([&]() -> Ref {
        const Schema& s = self_schema(self);
        if (nargs != 2 || !PyArray_Check(args[1])) raise(PyExc_TypeError, "index_values(index_name, rows)");
        const int index = s.find_index(args[0]);
        if (index < 0) raise(PyExc_KeyError, "%S", args[0]);
        auto* arr = reinterpret_cast<PyArrayObject*>(args[1]);
        if (PyArray_NDIM(arr) != 1 || !s.same_layout(PyArray_DESCR(arr))) {
            raise(PyExc_ValueError, "rows has a wrong shape or dtype");
        }
        const npy_intp n = PyArray_DIM(arr, 0);
        Ref out = Ref::checked(PyList_New(n));
        std::string value;
        for (npy_intp i = 0; i < n; i++) {
            value.clear();
            s.append_index_value(index, static_cast<const char*>(PyArray_GETPTR1(arr, i)), value);
            PyList_SET_ITEM(out.get(), i, to_bytes(value).release());
        }
        return out;
    });
}

Ref text_object(const Schema& s, int field, const char* row, bool whole_row) {
    std::string text;
    s.append_text(field, row, whole_row, text);
    return s.fields[static_cast<std::size_t>(field)].kind == Kind::Bytes ? to_bytes(text) : to_str(text);
}

// row_to_db(row) -> {字段: 文本}，insert 时写进库里的样子。bytes 列是原样的 bytes
PyObject* row_to_db(PyObject* self, PyObject* record) noexcept {
    return guarded([&]() -> Ref {
        const Schema& s = self_schema(self);
        const char* row = s.record_data(record);
        Ref out = Ref::checked(PyDict_New());
        for (std::size_t i = 0; i < s.fields.size(); i++) {
            check(PyDict_SetItem(out.get(), s.fields[i].name.get(), text_object(s, static_cast<int>(i), row, true).get()));
        }
        return out;
    });
}

// changes_to_db(new, old) -> {值变了的字段: 新值的文本}，update 时写进库里的样子
PyObject* changes_to_db(PyObject* self, PyObject* const* args, Py_ssize_t nargs) noexcept {
    return guarded([&]() -> Ref {
        const Schema& s = self_schema(self);
        if (nargs != 2) raise(PyExc_TypeError, "changes_to_db(new, old)");
        const char *now = s.record_data(args[0]), *old = s.record_data(args[1]);
        Ref out = Ref::checked(PyDict_New());
        for (std::size_t i = 0; i < s.fields.size(); i++) {
            const int field = static_cast<int>(i);
            if (!s.field_changed(field, now, old)) continue;
            check(PyDict_SetItem(out.get(), s.fields[i].name.get(), text_object(s, field, now, false).get()));
        }
        return out;
    });
}

PyObject* to_dict(PyObject* self, PyObject* record) noexcept {
    return guarded([&] {
        const Schema& s = self_schema(self);
        return s.make_dict(s.record_data(record));
    });
}

PyMethodDef schema_methods[] = {
    {"to_dict", to_dict, METH_O, nullptr},
    {"decode_rows", decode_rows, METH_O, nullptr},
    {"index_values", reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(index_values)), METH_FASTCALL, nullptr},
    {"row_to_db", row_to_db, METH_O, nullptr},
    {"changes_to_db", reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(changes_to_db)), METH_FASTCALL, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

PyType_Slot schema_slots[] = {
    {Py_tp_new, reinterpret_cast<void*>(schema_new)},
    {Py_tp_dealloc, reinterpret_cast<void*>(schema_dealloc)},
    {Py_tp_methods, schema_methods},
    {0, nullptr},
};

PyType_Spec schema_spec = {"hetu._native.Schema", sizeof(SchemaObject), 0, Py_TPFLAGS_DEFAULT | Py_TPFLAGS_IMMUTABLETYPE, schema_slots};

PyMethodDef functions[] = {
    {"record_type", record_type, METH_VARARGS, nullptr},
    {nullptr, nullptr, 0, nullptr},
};

}  // namespace

void init_schema(PyObject* module) {
    schema_type = reinterpret_cast<PyTypeObject*>(Ref::checked(PyType_FromSpec(&schema_spec)).release());
    check(PyModule_AddObjectRef(module, "Schema", reinterpret_cast<PyObject*>(schema_type)));
    check(PyModule_AddFunctions(module, functions));
    // numpy 认得放在胶囊里的 C 函数（PyArray_FinalizeFunc），比调一个 Python 对象快得多
    check(PyModule_Add(module, "finalize_rows", PyCapsule_New(reinterpret_cast<void*>(&finalize_rows), nullptr, nullptr)));
}

}  // namespace hetu
