"""
测试跑在容器里时（scripts/native_asan.sh），让夹具起的 Redis 在 127.0.0.1 上连得到。

夹具把 Redis 的端口发布在宿主机的 127.0.0.1 上，测试照着连；容器里的 127.0.0.1 是容器自己（Docker Desktop
上 --network host 也不行，那是虚拟机的）。测试容器和它们同在默认 bridge 网络上，能直接连它们的 IP，所以在本
容器里开出同样的端口转过去，测试和夹具都不用区分自己在哪跑。

收到 SIGTERM 时把本容器里的测试起的、还没删的容器删掉再退出：测试进程崩了，夹具来不及清理。
"""

import asyncio
import signal
import sys
from functools import partial

import docker
from docker.errors import APIError
from fixtures.docker_infra import LABEL, OWNER

FILTERS = {"label": f"{LABEL}.owner={OWNER}"}


async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()


async def serve(
    ip: str, port: int, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    try:
        upstream_reader, upstream_writer = await asyncio.open_connection(ip, port)
    except OSError:
        writer.close()
        return
    await asyncio.gather(pipe(reader, upstream_writer), pipe(upstream_reader, writer))


async def main() -> None:
    api = docker.from_env().api
    stopped = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stopped.set)
    # {(容器 id, 宿主机端口): 监听}
    servers: dict[tuple[str, int], asyncio.Server] = {}
    while not stopped.is_set():
        found = set()
        for container in await asyncio.to_thread(api.containers, filters=FILTERS):
            ip = container["NetworkSettings"]["Networks"]["bridge"]["IPAddress"]
            for port in container["Ports"]:
                if "PublicPort" not in port:
                    continue
                found.add(key := (container["Id"], port["PublicPort"]))
                if key in servers:
                    continue
                try:
                    servers[key] = await asyncio.start_server(
                        partial(serve, ip, port["PrivatePort"]), "127.0.0.1", key[1]
                    )
                except OSError:
                    pass  # 端口正好被本容器里的什么临时占着，下一轮再试
        # 容器没了就把端口让出来，后面起的容器可能分到同一个
        for key in servers.keys() - found:
            servers.pop(key).close()
        await asyncio.sleep(0.1)
    for container in api.containers(all=True, filters=FILTERS):
        try:
            api.remove_container(container["Id"], force=True, v=True)
        except APIError as e:
            print(f"删除容器 {container['Names']} 失败: {e}", file=sys.stderr)


if __name__ == "__main__":
    asyncio.run(main())
