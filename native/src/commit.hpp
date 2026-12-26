// 把事务缓存里的改动和读过的东西组装成提交脚本（redis/commit_v2.lua，SQLite 是 sqlite/commit.py）的输入。
#pragma once

#include "session.hpp"

namespace hetu {

// 返回 (keys, 打包好的 payload, seq_rows)，没有放过行时返回 None。
// - payload 是 [checks, pushes, deleted, table_pubs, value_chans, seq_allocs]，各项的格式见 commit_v2.lua。没有号要发时不带
//   最后的 seq_allocs
// - seq_rows 和 seq_allocs 一一对应：(组件类, 这个计数器发号的行 id)。提交脚本返回各计数器发完之后的值，RedisModelClient.commit
//   据此算出每一行拿到的号
//
// 读取本身就不一致时抛 InconsistentRangeRead，不用去数据库
Ref build_commit(const SessionCore& core);

}  // namespace hetu
