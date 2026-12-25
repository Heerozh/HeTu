// 把事务缓存里的改动组装成提交脚本的输入，同 RedisModelClient.build_commit_payload_ 再用 msg_packer 打包
// （redis_model.py）。逐字节相同，只有新行随机起步的版本号不同。
#pragma once

#include "session.hpp"

namespace hetu {

// 返回 (keys, 打包好的 payload, seq_rows)。要报错的（没有东西可提交、改了提交序号列……）和少见的情况返回 None，由调用方
// 交给 Python 版：它读的是同一份缓存，报的错、组装的结果自然一样。读取本身就不一致时抛 InconsistentRangeRead
Ref build_commit(const SessionCore& core);

}  // namespace hetu
