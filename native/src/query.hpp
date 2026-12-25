// 查询条件（get / range / count / upsert 的参数）→ 索引上的区间。
//
// 只收常见的写法：值的类型和列对得上、不用转换、放得下。别的一律「拒收」（返回 false，不设异常、没有副作用），由调用方把
// 整个调用交给 SessionRepository 的原方法：少见写法的结果、报错自然和 Python 版一样，这里不用再写一遍。
#pragma once

#include "schema.hpp"

namespace hetu {

struct Query {
    int index = -1;
    std::string probe;   // 一行大小：分组列、点查的本字段已经填好，其余是 0。拿它和缓存里的行比就知道匹不匹配
    std::string lo, hi;  // 匹配的排序键闭区间，同 RangeObservation.query。ZRANGE 的两端就是前面加 "["
    bool empty = false;  // 区间里不可能有行，不用去查
    bool point = false;  // 等值点查
    std::string key;     // 点查的值在索引上的值段（带组前缀），读空记录按它记。不是点查时为空
};

// 换一个索引重新开始填
void reset_query(const Schema& schema, int index, Query& q);

// 把一个分组值填进 q.probe。规则同 resolve_group_value_
bool put_group_value(const Schema& schema, int field, PyObject* value, Query& q);

// 下面两个在分组值都填好之后调。
// 点查：值按字面比，字符串开头的 ( / [ 没有特殊含义
bool set_point(const Schema& schema, PyObject* value, Query& q);
// 区间：字符串开头的 ( / [ 是开、闭区间标记，规则同 range_normalize_。right 为 nullptr 或 None 时等于 left
bool set_range(const Schema& schema, PyObject* left, PyObject* right, Query& q);

}  // namespace hetu
