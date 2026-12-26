"""测试用的 Redis 代理（fixtures/redis_tap.py）自己的测试：别的用例靠它数命令、插交错，它错了那些用例就都不算数"""

import asyncio
from urllib.parse import urlsplit

import pytest
import redis.asyncio
from fixtures.redis_tap import Command, Disconnect, Meeting, RedisTap, _reply_end
from redis.exceptions import ConnectionError as RedisConnectionError


@pytest.fixture
async def tapped(redis_tap: RedisTap, ses_redis_service):
    """(经过代理的 redis-py 客户端, 直连的)，各自不限连接数。库里只有 tap:a、tap:b 两个 key"""
    async with (
        redis.asyncio.Redis.from_url(ses_redis_service[0]) as direct,
        redis.asyncio.Redis.from_url(
            await redis_tap.listen("master", ses_redis_service[0])
        ) as client,
    ):
        await direct.mset({"tap:a": "1", "tap:b": "2"})
        yield client, direct
        await direct.delete("tap:a", "tap:b")


async def test_commands_and_replies_in_pieces(redis_tap, ses_redis_service):
    """
    一次发来几条、一条分几次到，都要认出每一条命令，回复一个字节不差地转回去。参数里可以有 \\r\\n
    """
    target = urlsplit(await redis_tap.listen("master", ses_redis_service[0]))
    reader, writer = await asyncio.open_connection(target.hostname, target.port)
    args = [[b"SET", b"tap:\r\n", b"*1\r\n$4\r\nPING\r\n"], [b"get", b"tap:\r\n"]]
    args += [[b"DEL", b"tap:\r\n"], [b"GET", b"tap:\r\n"]]
    raw = b"".join(
        b"*%d\r\n" % len(command)
        + b"".join(b"$%d\r\n%s\r\n" % (len(arg), arg) for arg in command)
        for command in args
    )
    replies = b"+OK\r\n$14\r\n*1\r\n$4\r\nPING\r\n\r\n:1\r\n$-1\r\n"

    async with asyncio.timeout(10):
        writer.write(raw)  # 一次全到
        assert await reader.readexactly(len(replies)) == replies
        for i in range(len(raw)):  # 一个字节一个字节地到
            writer.write(raw[i : i + 1])
            await writer.drain()
            await asyncio.sleep(0)
        assert await reader.readexactly(len(replies)) == replies
    assert [command.args for command in redis_tap.log] == args * 2
    assert redis_tap.names() == ["SET", "GET", "DEL", "GET"] * 2
    # 一次发来的一批是一次往返
    assert len({command.trip for command in redis_tap.log[:4]}) == 1
    writer.close()


@pytest.mark.parametrize(
    "reply",
    [b"+OK\r\n", b"-ERR x\r\n", b":1\r\n", b"$-1\r\n", b"$0\r\n\r\n", b"$2\r\n\r\n\r\n",
     b"*-1\r\n", b"*0\r\n", b"*2\r\n*1\r\n$1\r\na\r\n:2\r\n", b"%1\r\n$1\r\nk\r\n*1\r\n#t\r\n",
     b"%0\r\n", b"~2\r\n,1.5\r\n_\r\n", b"=5\r\ntxt:a\r\n",
     b"|1\r\n+ttl\r\n:3\r\n$1\r\nv\r\n", b">2\r\n+message\r\n$1\r\nv\r\n"],
)  # fmt: skip
def test_reply_end(reply):
    """RESP2、RESP3 的各种回复，没收全时要接着等，收全了要正好停在末尾"""
    for size in range(len(reply)):
        assert _reply_end(bytearray(reply[:size])) is None
    assert _reply_end(bytearray(reply + b"+next\r\n")) == len(reply)


async def test_hook_before_and_after(redis_tap, tapped):
    """before 时命令还没执行，after 时执行完了、客户端还没收到；拦住一条连接不影响别的"""
    client, direct = tapped
    seen = []

    async def look(command: Command):
        assert await client.get("tap:b") == b"2"  # 别的连接照常走，也不会再进这个钩子
        seen.append((command.name, await direct.get("tap:a")))

    redis_tap.before("INCRBY", look)
    redis_tap.after("INCRBY", look)
    assert await client.incr("tap:a") == 2
    assert seen == [("INCRBY", b"1"), ("INCRBY", b"2")]
    assert await client.incr("tap:a") == 3  # 默认只拦一次
    assert len(seen) == 2


async def test_hook_rewrites_command_and_reply(redis_tap, tapped):
    """钩子改了 args、reply，转发的就是改过的"""
    client, _direct = tapped

    async def other_key(command: Command):
        command.args[1] = b"tap:b"

    async def other_reply(command: Command):
        assert command.reply == b"$1\r\n1\r\n"
        command.reply = b"$5\r\nhello\r\n"

    redis_tap.before("GET", other_key)
    assert await client.get("tap:a") == b"2"
    redis_tap.after("GET", other_reply)
    assert await client.get("tap:a") == b"hello"
    assert await client.get("tap:a") == b"1"


async def test_hook_match_skip_times(redis_tap, tapped):
    """match 挑命令，skip 放过前几条，times 限定拦几条"""
    client, _direct = tapped
    caught = []

    async def catch(command: Command):
        caught.append(len(redis_tap.log))

    trap = redis_tap.before(
        "GET", catch, match=lambda c: c.args[1] == b"tap:a", skip=1, times=2
    )
    for key in ("tap:b", "tap:a", "tap:b", "tap:a", "tap:a", "tap:a"):
        await client.get(key)
    assert caught == [4, 5] and trap.fired == 2


async def test_disconnect(redis_tap, tapped):
    """before 时断开，命令没有执行；after 时断开，执行了但没有回复；断开前可以先发半条回复"""
    client, direct = tapped

    async def cut(_command: Command):
        raise Disconnect

    async def cut_in_the_middle(command: Command):
        raise Disconnect(command.reply[:2])

    for trap, hook, value in (
        (redis_tap.before, cut, b"1"),
        (redis_tap.after, cut, b"2"),
        (redis_tap.after, cut_in_the_middle, b"3"),
    ):
        # 只管单条命令：redis-py 的客户端遇到断线会自己重发，这里直接用一条连接
        trap("INCR", hook)
        connection = client.connection_pool.make_connection()
        await connection.connect()
        await connection.send_command("INCR", "tap:a")
        with pytest.raises(RedisConnectionError):
            await connection.read_response()
        assert await direct.get("tap:a") == value
        await connection.disconnect()


async def test_hold(redis_tap, tapped):
    """扣住的命令、回复由用例放行；客户端等不及断开了，再放行也不出错"""
    client, direct = tapped
    held = redis_tap.hold_command("INCRBY")
    task = asyncio.create_task(client.incr("tap:a"))
    await held.reached()
    assert await direct.get("tap:a") == b"1"
    held.release()
    assert await task == 2

    held = redis_tap.hold_reply("INCRBY")
    task = asyncio.create_task(client.incr("tap:a"))
    await held.reached()
    assert await direct.get("tap:a") == b"3"
    task.cancel()
    await asyncio.wait([task])
    held.release()
    assert await client.get("tap:a") == b"3"


async def test_meeting(redis_tap, tapped):
    """两条连接都到了才一起放行；同一条连接来几次只算一个"""
    client, _direct = tapped

    async def get_twice():
        async with client.pipeline(transaction=False) as pipe:
            return await pipe.get("tap:a").get("tap:a").execute()

    redis_tap.before("GET", Meeting(2), times=3)
    first = asyncio.create_task(get_twice())
    await asyncio.wait([first], timeout=0.2)
    assert not first.done()
    assert await client.get("tap:b") == b"2"
    assert await first == [b"1", b"1"]


async def test_wrong_hook_does_not_hide(ses_redis_service):
    """钩子自己出错、钩子根本没触发，都要在收尾时报出来，不能悄悄过去"""

    async def broken(_command: Command):
        raise AssertionError("钩子里的断言")

    tap = RedisTap()
    url = await tap.listen("master", ses_redis_service[0])
    async with redis.asyncio.Redis.from_url(url, retry=None) as client:
        tap.before("GET", broken)
        with pytest.raises(RedisConnectionError):
            await client.get("tap:a")
    with pytest.raises(ExceptionGroup, match="钩子") as raised:
        await tap.close()
    assert "钩子里的断言" in str(raised.value.exceptions[0])

    tap = RedisTap()
    tap.before("GET", broken)
    with pytest.raises(AssertionError, match="before GET"):
        await tap.close()


async def test_backend_through_the_tap(redis_tap, ses_redis_service):
    """经过代理的 Backend 能读写，命令分得清发给了哪个节点；建连接、载入脚本的命令不留在 log 里"""
    backend = await redis_tap.backend(*ses_redis_service, master_weight=0)
    assert redis_tap.log == []
    await backend.master.kv_get_many_(["tap:nope"])  # type: ignore[attr-defined]
    await backend.master_or_servant.kv_get_many_(["tap:nope"])  # type: ignore[attr-defined]
    assert [(c.node, c.name) for c in redis_tap.log] == [
        ("master", "MGET"),
        ("servant", "MGET"),
    ]
