"""
录下来的答案：对固定的一批用例，把每一步的输出录成 tests/data/ 里的文本，以后拿现在的输出去比。用来守住朴素模型（txn_model.py）
说不上来的细节：发了哪些命令、几次往返、提交的 payload、SessionCore 各方法返回什么、报错怎么说。最早的一份是照着纯 Python 的
实现录的，那份实现已经删掉了。

有意改了行为，就重新录，再看 git diff 变了什么、该不该变::

    HETU_RECORD=1 uv run pytest tests/test_native_repo.py tests/test_native_session.py

只录跑到的用例，别的段不动；不要带 -n，几个进程会同时写一个文件。删了用例的话，先删掉整个文件再录。CI 里不许录。
"""

import difflib
import itertools
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from functools import cache
from pathlib import Path

import pytest

DATA = Path(__file__).parent.parent / "data"
RECORDING = bool(os.environ.get("HETU_RECORD"))
INDENT = "    "
RULE = "=" * 8


# Python、numpy 自己的报错。它们换个版本就可能换说法，录下来的话以后升级时会无缘无故地对不上
_NOT_OURS = re.compile(
    "invalid literal for int|could not convert string to float|cannot convert float"
    "|out of bounds for u?int|argument must be a string|codec can't encode"
    "|positional arguments? but"
)


def error_line(error: Exception) -> str:
    """异常写成一行。不是 HeTu 写的文案不记，只记抛的是哪种"""
    if _NOT_OURS.search(str(error)):
        return f"{type(error).__name__}（文案不是 HeTu 的）"
    return f"{type(error).__name__}: {error}"


@cache
def _parse(path: Path) -> dict[str, list[tuple[int, str]]]:
    """文件 → {段的名字: [(第几行, 一步的文字)]}。一步是顶格的一行，和它后面缩进的几行"""
    sections: dict[str, list[tuple[int, str]]] = {}
    steps: list[tuple[int, str]] = []
    if not path.exists():
        return sections
    for number, line in enumerate(path.read_text("utf-8").split("\n"), 1):
        if line.startswith(RULE):
            steps = sections.setdefault(line.strip("= "), [])
        elif line.startswith(INDENT):
            start, text = steps[-1]
            steps[-1] = start, f"{text}\n{line}"
        elif line:
            steps.append((number, line))
    return sections


class Recording:
    """一个用例录下来的那一段，一步一步往下比"""

    def __init__(self, path: Path, name: str) -> None:
        self.path = path
        self.name = name
        self.steps: list[str] = []
        self.wanted = _parse(path).get(name, [])
        if not RECORDING:
            assert self.wanted, f"{path.name} 里没有 {name} 这一段，还没录过"

    def step(self, what: str, *results: str) -> None:
        """做了 what，得到 results，一项一行"""
        lines = [what, *(INDENT + line for line in results)]
        text = "\n".join(line.replace("\n", "\\n") for line in lines)
        at = len(self.steps)
        self.steps.append(text)
        if RECORDING:
            return
        line, want = self.wanted[at] if at < len(self.wanted) else (0, "（到此为止）")
        if text != want:
            before = [step.partition("\n")[0] for step in self.steps[-7:-1]]
            changes = difflib.unified_diff(want.split("\n"), text.split("\n"), n=2)
            report = [
                f"和录下来的不一样：{self.path.name} 第 {line} 行，{self.name} 的第 {at + 1} 步",
                "前面几步：",
                *before,
                "这一步（- 录下来的，+ 现在的）：",
                *itertools.islice(changes, 3, 63),
            ]
            raise AssertionError("\n".join(report))

    def finish(self) -> None:
        if not RECORDING:
            missing = self.wanted[len(self.steps) :]
            assert not missing, f"还有 {len(missing)} 步没做，下一步是 {missing[0]}"
            return
        sections = {
            name: [text for _line, text in steps]
            for name, steps in _parse(self.path).items()
        }
        sections[self.name] = self.steps
        text = "\n\n".join(
            "\n".join((f"{RULE} {name} {RULE}", *steps))
            for name, steps in sections.items()
        )
        self.path.parent.mkdir(exist_ok=True)
        self.path.write_text(text + "\n", "utf-8", newline="\n")
        _parse.cache_clear()


@contextmanager
def recorded(file: str, name: str) -> Iterator[Recording]:
    """tests/data/{file}.txt 里 name 那一段。做完了，录下来的也要正好走完"""
    if RECORDING and (os.environ.get("CI") or os.environ.get("PYTEST_XDIST_WORKER")):
        pytest.fail("HETU_RECORD 只能在本机、不带 -n 的时候用")
    recording = Recording(DATA / f"{file}.txt", name)
    yield recording
    recording.finish()
