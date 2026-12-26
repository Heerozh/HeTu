// 组件定义在 C++ 侧的样子，以及一行数据的解码、编码。一个组件类一份（Python 侧的 core.Schema，挂在组件类上），
// 建好就不变。别的模块只读它，不再碰组件类。
//
// 一行在内存里就是组件 dtype 的那块字节：各字段紧挨着、不对齐，读写都用 memcpy。
#pragma once

#include "common.hpp"
#include "resp.hpp"

#include <string>
#include <string_view>
#include <vector>

namespace hetu {

enum class Kind : std::uint8_t {
    I8, I16, I32, I64, U8, U16, U32, U64, F32, F64,
    Str,    // U 列：UCS4，不足的补 0
    Bytes,  // S 列：原始字节，不足的补 0
    Other,  // float16、复数、时间等少见的类型：编码、解码都退回 Python 做
};

// 字段的 dtype 属于哪一类
Kind kind_of(PyArray_Descr* descr);

struct Field {
    Ref name;  // 驻留的 str，可以直接比指针
    std::string name8;
    Kind kind;
    std::size_t offset, size;  // 字节
    PyArray_Descr* descr;      // 归 Schema 所有
    std::vector<int> indexes;  // 改了这一列会影响到的索引（下标），复合索引的分组列也算
};

struct Index {
    Ref name;
    std::string name8;
    int field;
    bool unique;
    bool point_sub;           // commit 要发它的值频道。复合索引恒为 false
    bool commit_seq;          // 提交序号列
    std::vector<int> groups;  // 复合索引的分组列（字段下标），单列索引为空
    std::string label;        // 冲突信息里的名字：Comp.name，复合索引是 Comp.name(分组列,…)
};

class Schema {
public:
    explicit Schema(PyObject* comp_cls);
    ~Schema();
    Schema(const Schema&) = delete;
    Schema& operator=(const Schema&) = delete;

    std::string comp_name;
    std::vector<Field> fields;    // 顺序同 dtype
    std::vector<Index> indexes;   // 顺序同 comp_cls.indexes_，提交里命令的先后按它
    std::size_t row_size = 0;
    int id_field = -1, version_field = -1;
    int seq_index = -1;           // 提交序号列的索引下标，没有是 -1
    bool table_sub = false;
    // 只改了这些列的 update 不叫醒整表订阅（hidden 列，不含 RLS 判定列）。是空的就不用判断
    std::vector<bool> quiet_fields;

    // 按名字找，找不到返回 -1。name 是 str，驻留过的只比指针
    int find_field(PyObject* name) const;
    int find_index(PyObject* name) const;
    int field_by_name8(std::string_view name) const;

    // ---- 行 ----
    std::int64_t row_id(const char* row) const;
    std::int32_t row_version(const char* row) const;
    // HGETALL 的回复：字段名、值交替的 n 个 Bulk，解码进 dst（row_size 字节）。规则同 rows_decode_：
    // 缺字段抛 KeyError，多出来的字段不管
    void decode_row(const Elem* pairs, std::size_t n, char* dst) const;
    // 一个字段的文本解码进这一行
    void decode_field(int field, std::string_view text, char* row) const;
    // 拷一份，做成 np.record / RowArray
    Ref make_record(const char* row) const;
    Ref make_rows(const char* rows, std::size_t count) const;
    // {字段名: python 原生值}，同 BaseComponent.struct_to_dict
    Ref make_dict(const char* row) const;
    // 这个 dtype 的行是不是组件整行的布局。不能只看行类型，见 records.cpp 开头
    bool same_layout(PyArray_Descr* descr) const;
    // np.record（或长度为 1 的结构化标量）的数据。dtype 对不上抛 AssertionError
    const char* record_data(PyObject* record) const;
    // 同上，但 dtype 对不上、不是行对象时返回 nullptr。副本组件的行类型和主组件不同，dtype 等价，照收
    const char* record_data_if_match(PyObject* record) const;
    // 两行之间这个字段的值变没变。先按字节比，相同就算没变，所以没动过的 NaN 不算改动（按值比 NaN != NaN，没改的行也会发一次
    // 更新）；字节不同再比值，0.0 与 -0.0 也算没变
    bool field_changed(int field, const char* a, const char* b) const;

    // ---- 提交用的文本，就是 numpy 的 str() ----
    // whole_row（insert 的行）与否（update 改了的字段）只有 float32 不同：前者写的是转成 double 之后的 repr，同 str(row.item()[i])；
    // 后者是 str(np.float32)
    void append_text(int field, const char* row, bool whole_row, std::string& out) const;

    // ---- 索引编码，规则见 base.py ----
    void append_sortable(int field, const char* row, std::string& out) const;      // to_sortable_bytes
    void append_group_prefix(int index, const char* row, std::string& out) const;  // row_group_prefix_
    void append_index_value(int index, const char* row, std::string& out) const;   // index_value_bytes_
    // append_index_value 的反过来：值段 → 值，单列索引是 python 原生值，复合索引是 (分组值…, 值)。
    // 有 Kind::Other 的列返回空
    Ref index_value_key(int index, std::string_view value) const;

private:
    PyArray_Descr* dtype_ = nullptr;  // 元素类型是这个组件自己的 np.record 子类
};

// 索引 member 末尾的 id 段：id + 2^63 的 16 位 hex（row_id_token_）
void append_row_id_token(std::int64_t row_id, std::string& out);
// member → 行 id、值段（member_row_id_、member_value_）
std::int64_t member_row_id(std::string_view member);
std::string_view member_value(std::string_view member);
// 频道名、组 key 里的 token（sortable_token）
void append_sortable_token(std::string_view sortable, std::string& out);

// Python 侧的 core.Schema 对象里的 Schema。不是这个类型抛 TypeError。返回的引用和 o 活得一样久
const Schema& schema_from(PyObject* o);

// 造一个行对象，内容拷自 data（records.cpp）。不要用 PyArray_Scalar(data, descr, nullptr)，见那里的说明
Ref new_record(PyArray_Descr* dtype, const char* data);

// 有 Python 对象列的一律不收：内核按字节拷行，会乱了它们的引用计数
void refuse_objects(PyArray_Descr* dtype);

// core.record_type(name, dtype, metaclass)：给一个组件造它自己的 np.record 子类（records.cpp）
PyObject* record_type(PyObject* module, PyObject* args) noexcept;
// core.finalize_rows，RowArray 的 __array_finalize__（records.cpp）
int finalize_rows(PyArrayObject* array, PyObject* from) noexcept;

}  // namespace hetu
