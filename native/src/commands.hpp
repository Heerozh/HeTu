// core.Pool 的命令：每条命令一个方法，返回可等待对象。
#pragma once

#include "common.hpp"

namespace hetu {

// 以空项结尾，init_net 把它们加进 Pool 类型
extern PyMethodDef command_methods[];

void init_commands();

}  // namespace hetu
