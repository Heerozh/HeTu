// <copyright>
// Copyright 2024, Heerozh. All rights reserved.
// </copyright>
// <summary>河图客户端SDK的Unity序列化层</summary>

using System;
using System.Collections.Generic;
using MessagePack;

namespace HeTu
{
    /// <summary>
    ///     延迟反序列化的 MessagePack 数据包装器。
    ///     用于在不知道目标类型时先保留原始片段，再按需 <see cref="To{T}" /> 转换。
    /// </summary>
    public class JsonObject
    {
        private readonly byte[] _rawData;

        /// <summary>
        ///     从当前 reader 所在位置截取一个完整 MessagePack 节点的数据。
        /// </summary>
        /// <param name="reader">MessagePack 读取器。</param>
        /// <param name="memory">原始字节切片。</param>
        public JsonObject(ref MessagePackReader reader, ReadOnlyMemory<byte> memory)
        {
            // 记录当前 Data 开始的字节位置
            var startOffset = reader.BytesConsumed;

            // 跳过当前的数据块（不进行反序列化）
            reader.Skip();

            // 记录结束位置
            var endOffset = reader.BytesConsumed;

            // 计算长度并切片
            var dataLength = (int)(endOffset - startOffset);
            _rawData = new byte[dataLength];

            // 将这部分字节从原始切片中拷贝出来
            memory.Slice((int)startOffset, dataLength).Span.CopyTo(_rawData);
        }

        /// <summary>
        ///     原始 MessagePack 片段字节长度。
        /// </summary>
        public int RawSize => _rawData?.Length ?? 0;

        /// <summary>
        ///     <![CDATA[
        /// 转换为c#变量。
        ///
        ///  - 如果值是Hetu的组件，建议使用“hetu build”命令生成的客户端强类型Struct，比如To<Item>()。
        ///    如果没有生成强类型，可使用通用的DictComponent类型。
        ///  - 如果是列表类型，可以使用`To<List<DictComponent>>()`，或使用简写`ToList<DictComponent>()`。
        ///  - 如果是Map类型，服务器端传过来的键必须为同一类型，然后可以使用
        ///    `To<Dictionary<string, DictComponent>>()`，或是用简写：`ToDict<string, DictComponent>()`。
        ///  - 如果是混合类型，使用`To<object>()`可转换为动态类型，之后通过强制转换为具体类型。
        ///  ]]>
        /// </summary>
        /// <typeparam name="T">目标类型。</typeparam>
        /// <returns>反序列化结果；若数据为空则返回默认值。</returns>
        public T To<T>()
        {
            if (_rawData == null || _rawData.Length == 0) return default;
            return MessagePackSerializer.Deserialize<T>(_rawData);
        }

        /// <summary>
        ///     转换为Dict
        /// </summary>
        /// <typeparam name="T1">字典键类型。</typeparam>
        /// <typeparam name="T2">字典值类型。</typeparam>
        /// <returns>字典对象；若数据为空返回 <see langword="null" />。</returns>
        public Dictionary<T1, T2> ToDict<T1, T2>()
        {
            if (_rawData == null || _rawData.Length == 0) return null;
            return MessagePackSerializer.Deserialize<Dictionary<T1, T2>>(_rawData);
        }

        /// <summary>
        ///     转换为列表
        /// </summary>
        /// <typeparam name="T">元素类型。</typeparam>
        /// <returns>列表对象；若数据为空返回 <see langword="null" />。</returns>
        public List<T> ToList<T>()
        {
            if (_rawData == null || _rawData.Length == 0) return null;
            return MessagePackSerializer.Deserialize<List<T>>(_rawData);
        }

        /// <summary>
        ///     转换为动态对象（Dictionary/List/基础类型）。
        /// </summary>
        /// <returns>反序列化对象；若数据为空返回 <see langword="null" />。</returns>
        public object ToUntyped()
        {
            if (_rawData == null || _rawData.Length == 0) return null;
            return MessagePackSerializer.Deserialize<object>(_rawData);
        }
    }

    /// <summary>
    ///     MessagePack 编解码层。
    ///     对服务器标准协议（<c>rsp/sub/updt</c>）进行轻量解析，复杂负载使用 <see cref="JsonObject" /> 延迟反序列化。
    /// </summary>
    public class JsonbLayer : MessageProcessLayer
    {
        public override void Dispose()
        {
        }

        public override byte[] ClientHello() => Array.Empty<byte>();

        public override bool IsHandshakeRequired() => false;

        public override void Handshake(byte[] message)
        {
        }

        public override object Encode(object message) =>
            MessagePackSerializer.Serialize(message);

        /// <summary>
        ///     尝试按 HeTu 标准消息格式解析数据包。
        /// </summary>
        /// <param name="memory">原始 MessagePack 字节切片。</param>
        /// <returns>统一结构的对象数组。</returns>
        private static object TryDecodeStandardMessage(ReadOnlyMemory<byte> memory)
        {
            var reader = new MessagePackReader(memory);
            // 1. 读取数组长度 (对应 Python 的 list 长度)
            var count = reader.ReadArrayHeader();
            if (count < 2) throw new Exception("数据包格式错误，长度不足2");
            // 2. 读取 Cmd (int)
            var cmd = reader.ReadString();
            // 服务器标准消息：rsp / sub / updt / rej / err / sync
            // ["rsp", json_data]
            // ["sub", sub_id, struct_data | list[struct_data]]
            // ["updt", sub_id, dict[id, struct_data]]
            // ["rej", system_name, code]    —— 业务软拒绝（如限流），连接保持
            // ["err", system_name, reason]  —— 服务端执行失败（仅 debug 模式回传原因）
            // ["sync", sync_id]             —— 等推送的调用（rpcs）引起的推送都已发出
            switch (cmd)
            {
                case HeTuClientBase.MessageResponse: // list[Any] | dict[Any, Any]
                    {
                        var jsonData = new JsonObject(ref reader, memory);
                        return new object[] { cmd, jsonData };
                    }
                case HeTuClientBase.MessageSubed: // dict[str, Any] | list[dict[str, Any]]
                case HeTuClientBase.MessageUpdate: // dict[str, dict[str, Any]]
                    {
                        var subId = reader.ReadString();
                        var jsonData = new JsonObject(ref reader, memory);
                        return new object[] { cmd, subId, jsonData };
                    }
                case HeTuClientBase.MessageReject: // ["rej", system_name, code]
                case HeTuClientBase.MessageError: // ["err", system_name, reason]
                    {
                        var sysName = reader.ReadString();
                        var detail = reader.ReadString();
                        return new object[] { cmd, sysName, detail };
                    }
                case HeTuClientBase.MessageSync: // ["sync", sync_id]
                    {
                        var syncId = reader.ReadInt64();
                        return new object[] { cmd, syncId };
                    }
                default:
                    throw new Exception($"未知的命令类型: {cmd}");
            }
        }

        public override object Decode(object message)
        {
            var memory = message switch
            {
                byte[] bytes => new ReadOnlyMemory<byte>(bytes),
                PipelineBuffer buf => buf.Memory,
                _ => throw new InvalidOperationException(
                    "JsonbLayer只能Decode byte[]或PipelineBuffer类型数据")
            };

            try
            {
                return TryDecodeStandardMessage(memory);
            }
            catch (Exception)
            {
                return MessagePackSerializer.Deserialize<object>(memory.Span);
            }
        }
    }
}
