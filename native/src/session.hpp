// 事务缓存：一个事务里读过、写过的行，读空过的值，读过的区间。顶替 Python 的 IdentityMap
// （hetu/data/backend/idmap.py）：语义以它为准，每一项为什么要记也写在那里，这里只写和它不一样的考虑。
//
// repo 和提交组装直接用这里的类；给 Python 的方法（session_object.cpp）只是薄薄一层。
//
// 行指针指进一块会搬家的缓冲，再放入、改动行之后就失效，不要留着。Table、LocalIndex 的地址一直不变。
#pragma once

#include "schema.hpp"

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace hetu {

class SessionCore;
class Table;

enum class RowState : std::uint8_t { Clean, Insert, Update, Delete };  // 值同 idmap.RowState

// 条目按 64 位的 key 串起来：条目从 0 起编号，同 key 的从新到旧。一个事务里通常只有几个条目，逐个比最快，
// 多了才建散列表
class KeyChain {
public:
    int add(std::uint64_t key);         // 返回新条目的编号
    int find(std::uint64_t key) const;  // 最后加入的那个，没有是 -1
    int next(int item) const;           // 同 key 的、更早加入的下一个，没有是 -1

private:
    void link(int item);

    std::vector<std::uint64_t> keys_;
    std::vector<int> slots_;  // 散列表，存条目的编号，-1 是空位。条目不多时不建
    std::vector<int> next_;
};

// 一串排序键，首尾相接放在一块内存里
class KeyList {
public:
    std::size_t size() const { return ends_.size(); }
    std::string_view operator[](std::size_t i) const {
        const std::size_t from = i == 0 ? 0 : ends_[i - 1];
        return std::string_view(bytes_).substr(from, ends_[i] - from);
    }
    void push_back(std::string_view key) {
        bytes_ += key;
        ends_.push_back(bytes_.size());
    }
    // 只留前 n 个
    void truncate(std::size_t n) {
        ends_.resize(n);
        bytes_.resize(n == 0 ? 0 : ends_[n - 1]);
    }
    bool operator==(const KeyList&) const = default;

private:
    std::string bytes_;
    std::vector<std::size_t> ends_;
};

// 一次 range / count 读的观察，各项的意思见 idmap.RangeObservation。区间都是排序键的闭区间，ZLEXCOUNT 的两端
// （Python 那边的 bounds）就是前面加 "["
struct Observation {
    int index = -1;
    std::string key;                    // 读的那个 zset
    std::string lo, hi;                 // 观察的区间，截断读只到看到的最后一行为止
    std::string query_lo, query_hi;     // 这次查询匹配的区间，截断了也不变
    std::vector<std::int64_t> ids;      // 读到的行，按索引顺序
    KeyList members;                    // 各行的排序键，和 ids 一一对应
    std::vector<std::int64_t> missing;  // 取行时已经读不到的
    std::int64_t count = -1;            // count 读数到的行数；range 读是 -1，行数看 ids
    bool point = false;                 // 等值点查，value 是查的值段
    std::string value;
    bool rows_only = false, absent = false;
    Ref py;  // 从 Python 登记来的原对象，absent_observation、range_observations 要原样还回去

    std::int64_t expected_rows() const { return count < 0 ? static_cast<std::int64_t>(ids.size()) : count; }
};

// 本事务在一个索引上的改动，见 idmap.LocalIndex
class LocalIndex {
public:
    struct SortKey {
        std::string bytes;  // 同索引里的 member
        std::int64_t id;
        auto operator<=>(const SortKey&) const = default;
    };
    // 一行在不在一组（placed 或 moved）里，它是第几个排序键。排序键用到时才算，没算的是 -1
    struct Mark {
        bool in = false;
        int key = -1;
    };
    struct Item {
        std::int64_t id;
        Mark placed, moved;
    };
    struct Group {
        std::size_t count = 0;
        std::vector<int> order;    // 算过的排序键，按大小排好
        std::vector<int> unkeyed;  // 还没算的条目，里面可能有后来又拿掉了的
    };

    LocalIndex(const Table& table, int index) : table_(table), index_(index) {}

    std::size_t placed() const { return placed_.count; }  // 要按当前值放进结果的有几行
    std::size_t moved() const { return moved_.count; }    // 库里还在原值上、本事务眼里已经不在那儿的有几行
    // 数据库读到的这一行要从结果里拿掉
    bool gone(std::int64_t id) const;

    // placed 里排序键落在 [lo, hi] 的，按排序键升序，用 sort_key 取。sort_keys 是 Python 版 repo 传来的编码函数；
    // C++ 里不用给，按这个索引的编码算，结果一样
    std::span<const int> placed_between(std::string_view lo, std::string_view hi, PyObject* sort_keys = nullptr) {
        return between(placed_, &Item::placed, lo, hi, sort_keys);
    }
    // moved 里排序键落在 [lo, hi] 的有几行
    std::size_t moved_between(std::string_view lo, std::string_view hi, PyObject* sort_keys = nullptr) {
        return between(moved_, &Item::moved, lo, hi, sort_keys).size();
    }
    const SortKey& sort_key(int i) const { return keys_[static_cast<std::size_t>(i)]; }

    // 处理上次之后写过的行
    void sync();

    // 给 Python 看内容用
    const std::vector<Item>& items() const { return items_; }
    const std::vector<int>& placed_order() const { return placed_.order; }
    const std::vector<int>& moved_order() const { return moved_.order; }

private:
    void add(Group& group, Mark Item::* mark, int item);
    void remove(Group& group, Mark Item::* mark, const std::vector<int>& items);
    std::span<const int> between(Group& group, Mark Item::* mark, std::string_view lo, std::string_view hi, PyObject* sort_keys);
    void add_sort_keys(Group& group, Mark Item::* mark, PyObject* sort_keys);
    std::vector<std::string> encode(const std::vector<const char*>& rows, PyObject* sort_keys) const;

    const Table& table_;
    const int index_;
    std::size_t synced_ = 0;  // 处理到了写入记录的哪个位置
    KeyChain ids_;
    std::vector<Item> items_;
    Group placed_, moved_;
    std::vector<SortKey> keys_;
};

// 一张表在这个事务里的缓存
class Table {
public:
    // 一个 id
    struct Entry {
        std::int64_t id;
        int row;    // 在 rows() 里的位置。本事务 insert 又删掉的是 -1，当它没插过
        int clean;  // 数据库态在第几格。本事务 insert 的没有，是 -1
        RowState state;
        // rows() 里不止一行是它：索引里有残留时一批读到两次，或者删掉的行又用同一个 id insert。row 是最前面那行，
        // 数据库态是最后读到的那份
        bool repeated;
    };
    // 缓存里的一行，先后就是放进来的先后。拿掉了的 entry 是 -1
    struct Row {
        int cell;  // 当前值在第几格
        int entry;
    };
    // 读空过的一个值
    struct Absent {
        int index;
        std::string value;                  // 值段
        std::unique_ptr<Observation> seen;  // 那次读空的观察，按 id 读空的没有
        bool by_id = false;                 // 按 id 读空的，提交时要确认它仍然不存在
    };
    // 提交时要写的行（在 rows() 里的位置），各自按先后
    struct Writes {
        std::vector<int> inserts, updates, deletes;
        std::vector<int> reverted;  // 改过又改回了原值，不写，只校验版本
    };

    Table(SessionCore& owner, PyObject* ref, PyObject* comp_cls);
    Table(const Table&) = delete;
    Table& operator=(const Table&) = delete;

    const Ref ref;  // TableReference
    const Ref comp_cls;
    const Ref instance, cluster;
    const Ref schema_object;  // core.Schema
    const Schema& schema;
    const int id_index;
    // 这张表所有 key 的前缀：实例:组件:{CLU簇}
    const std::string& key_prefix();

    // ---- 行 ----
    // 返回的编号一直不变；不在缓存里是 -1
    int find(std::int64_t id) const;
    const Entry& entry(int e) const { return entries_[static_cast<std::size_t>(e)]; }
    const char* current(int e) const { return row_data(entry(e).row); }
    // 数据库态，没有是 nullptr
    const char* clean(int e) const { return entry(e).clean < 0 ? nullptr : cell(entry(e).clean); }

    const std::vector<Entry>& entries() const { return entries_; }  // 先后同 IdentityMap 的状态字典
    const std::vector<Row>& rows() const { return rows_; }
    int entry_of(int row) const { return rows_[static_cast<std::size_t>(row)].entry; }
    const char* row_data(int row) const { return cell(rows_[static_cast<std::size_t>(row)].cell); }
    // 这个 id 在 rows() 里的各个位置，从前往后。通常只有一个，见 Entry::repeated
    template <class F>
    void each_row_of(int e, F&& f) const {
        f(entry(e).row);
        if (!entry(e).repeated) return;
        for (int r = entry(e).row + 1; r < static_cast<int>(rows_.size()); r++) {
            if (entry_of(r) == e) f(r);
        }
    }
    bool cached() const { return cached_; }  // 放过行，读到零行的也算
    bool has_rows() const { return rows_.size() > dropped_; }
    bool dirty() const { return dirty_ > 0; }

    // 放入从库里读到的 n 行，挨着放的。都不能已经在缓存里
    void add_clean(const char* data, std::size_t n);
    void add_insert(const char* row);
    // row 的 id、_version 要和缓存里的一样，这一行不能是删掉的。row 不能指进缓存里
    void update(int e, const char* row);
    void mark_deleted(int e);
    Writes writes() const;

    // ---- 按索引上的值找行 ----
    // value 是一行大小的缓冲，只看这个索引的分组列、本字段（Query::probe，或者就是一行）。删掉的行不算；NaN 和谁
    // 都不等
    std::vector<int> match(int index, const char* value);  // 在 rows() 里的位置，按先后
    bool same_value(int index, const char* a, const char* b) const;
    // 同一事务里有没有别的行占着 row 的某个 unique 值，返回那个索引，没有是 -1。old 是改之前的当前值，只查改动影响
    // 到的索引；insert 时为 nullptr，全查。主键不查：调用方已经确认缓存里没有这个 id
    int unique_conflict(const char* row, const char* old);

    // 本事务在这个索引上的改动，这张表没写过是 nullptr
    LocalIndex* local_index(int index);
    // insert / update / delete 过的行 id，按先后，会重复
    const std::vector<std::int64_t>& write_log() const { return write_log_; }

    // ---- 读空记录，按索引和值段记 ----
    // 已经记过的，只在原来没带观察时补上，见 IdentityMap.mark_absent
    void mark_absent(int index, std::string_view value, std::unique_ptr<Observation> seen = nullptr);
    void mark_absent_id(std::int64_t id);
    bool observed_absent_id(std::int64_t id) const;
    const Absent* find_absent(int index, std::string_view value) const;
    // 这一行在哪些 unique 索引上的值是本事务读空过的
    std::vector<int> absent_indexes(int e) const;
    // 提交时要确认仍然不存在的 id，升序
    std::vector<std::int64_t> absent_ids_to_check() const;
    // 放不进列里的值（get(time=1.5)、超长的字符串……）读空的记录 {(索引名, 值): 观察 | None}，还有按 id 读空过的、
    // 超出 int64 的 id 的集合。没有行会等于它们，只有 Python 那边会登记、会用
    Ref odd_absents, odd_absent_ids;
    void mark_odd_absent_id(PyObject* id);

    // ---- 区间观察 ----
    void add_observation(Observation seen);  // 完全相同的只留一条
    const std::vector<Observation>& observations() const { return observations_; }
    // 要单独校验区间的，见 IdentityMap.range_observations_to_check
    std::vector<const Observation*> observations_to_check() const;

    int traverse(visitproc visit, void* arg) const;

private:
    friend class SessionCore;

    // 按值找行用的散列表，行多了才建。值改了的行重新登记一次，旧的留着，找到时再核对
    struct ValueIndex {
        KeyChain values;
        std::vector<int> rows;
        int synced = 0;
    };
    // 本事务在一个 unique 索引上写进去的、腾出来的值段，都排好序
    struct UniqueWrites {
        std::vector<std::string> written, freed;
    };

    const char* cell(int i) const { return cells_.data() + static_cast<std::size_t>(i) * schema.row_size; }
    int add_cell(const char* row);
    void open();
    void note_absent_id();
    std::string id_value(std::int64_t id) const;
    std::uint64_t value_hash(int index, const char* row) const;
    template <class F>
    bool any_match(int index, const char* value, F&& found);
    UniqueWrites unique_writes(int index) const;

    SessionCore& owner_;
    std::string key_prefix_;
    bool cached_ = false;
    bool joined_ = false;

    std::vector<char> cells_;  // 一格一行。没改过的行，数据库态和当前值是同一格
    std::vector<Row> rows_;
    std::size_t dropped_ = 0;
    KeyChain ids_;
    std::vector<Entry> entries_;
    std::size_t dirty_ = 0;  // 状态不是 Clean 的有几个
    std::vector<std::unique_ptr<ValueIndex>> value_indexes_;

    std::vector<std::int64_t> write_log_;
    std::vector<std::unique_ptr<LocalIndex>> local_indexes_;

    KeyChain absent_values_;
    std::vector<Absent> absents_;
    std::vector<std::int64_t> absent_ids_;
    bool has_absent_ids_ = false;  // 见 SessionCore::with_absent_ids

    KeyChain observation_hashes_;
    std::vector<Observation> observations_;
};

// 一个事务的缓存。事务结束、重试时 Session 换一份新的；读库期间换掉的，读回来的行要放进开始读时的那份，不能混进新的
class SessionCore {
public:
    SessionCore() = default;
    // 每份一个，不重复。记着它就认得出还是不是同一份，不用拿着整份缓存。不能比地址：旧的释放之后，新的可能正好在同一个地方
    const std::uint64_t serial = ++last_serial_;
    SessionCore(const SessionCore&) = delete;
    SessionCore& operator=(const SessionCore&) = delete;

    // 这张表的缓存，没用过的是 nullptr。内容相等的 TableReference 是同一张表
    Table* find(PyObject* ref) const;
    // 同上，没有就建一个空的
    Table& table(PyObject* ref);
    // 断言它和已经在用的表属于同一个事务组。放入行、登记观察之前调
    void join(Table& t) const;

    bool dirty() const;
    const Table* first() const;  // 见 IdentityMap.first_reference

    // 放过行的、登记过观察的、按 id 读空过的表，都按先后：提交里各表的次序由它们定
    const std::vector<Table*>& cached() const { return cached_; }
    const std::vector<Table*>& observed() const { return observed_; }
    const std::vector<Table*>& with_absent_ids() const { return with_absent_ids_; }

    int traverse(visitproc visit, void* arg) const;

private:
    friend class Table;

    static inline std::uint64_t last_serial_ = 0;

    std::vector<std::unique_ptr<Table>> tables_;
    std::vector<Table*> cached_, observed_, with_absent_ids_;
};

// Python 侧的 core.SessionCore 对象里的缓存。不是这个类型抛 TypeError。返回的引用和 o 活得一样久
SessionCore& session_from(PyObject* o);

// idmap.RangeObservation 对象与 Observation 互转。从 Python 来的转回去还是原来那个对象；C++ 里造的不还原 point（是
// None），它只在判定要不要校验区间时用，那一步已经在 C++ 里做了
Observation observation_from(const Table& t, PyObject* o);
Ref observation_object(const Table& t, const Observation& seen);

}  // namespace hetu
