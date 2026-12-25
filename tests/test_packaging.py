"""
打包：

- Docker 镜像（Dockerfile 里 pip wheel .）构建时没有 .git，setuptools-scm 列不出受版本控制的文件，包里只有
  pyproject.toml 的 package-data 显式列出的数据文件。漏列的文件镜像里没有：commit_v2.lua 漏过，官方镜像跑
  Redis 后端时开服就报 FileNotFoundError。
- C++ 内核是可选的，出错时很容易悄悄退回纯 Python：发出去的 wheel 里没有内核，或者 sdist 里少了源码，谁也不会
  发现。所以真的打一遍包来查。
"""

import os
import shutil
import subprocess
import sys
import tarfile
import tomllib
import zipfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

import pytest

ROOT = Path(__file__).resolve().parents[1]
# 不进包的：翻译用的提示词只给 autolang 用；.po 由 setup.py 在打包时编成 .mo
NOT_SHIPPED = {"i18n/PROMPT.md"}
CODE_SUFFIXES = {".py", ".po"}


def tracked_package_files() -> list[str]:
    try:
        out = subprocess.run(
            ["git", "ls-files", "hetu"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        ).stdout
    except OSError, subprocess.SubprocessError:
        pytest.skip("没有 git，列不出受版本控制的文件")
    return [line.removeprefix("hetu/") for line in out.splitlines() if line]


def test_patterns_match_like_setuptools_globs():
    """* 不跨目录：skills/*/* 匹配不到 skills/x/references/y.md，镜像里就没有它"""
    assert PurePosixPath("skills/x/SKILL.md").full_match("skills/*/*")
    assert not PurePosixPath("skills/x/references/y.md").full_match("skills/*/*")


def test_every_data_file_is_declared_as_package_data():
    config = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    patterns = config["tool"]["setuptools"]["package-data"]["hetu"]
    missing = [
        path
        for path in tracked_package_files()
        if Path(path).suffix not in CODE_SUFFIXES
        and path not in NOT_SHIPPED
        and path != "py.typed"  # setuptools 自己会带上
        # 同 setuptools 的 glob：* 不跨目录，** 才跨（fnmatch 的 * 会跨，放过嵌套的文件）
        and not any(PurePosixPath(path).full_match(pattern) for pattern in patterns)
    ]
    assert missing == [], f"这些文件要加进 pyproject.toml 的 package-data：{missing}"


def start_uv_build(*args: str | Path, mode: str, log: Path) -> subprocess.Popen:
    """
    后台跑 uv build，mode 是 HETU_NATIVE_BUILD。优先级调低：编译会占满所有核，同时在别的 xdist worker 里跑的
    用例有些对时序敏感
    """
    cmd = ["uv", "build", *args]
    flags = 0
    if sys.platform == "win32":
        flags = subprocess.BELOW_NORMAL_PRIORITY_CLASS
    else:
        cmd = ["nice", *cmd]
    with log.open("wb") as out:
        return subprocess.Popen(
            cmd,
            env={**os.environ, "HETU_NATIVE_BUILD": mode},
            stdout=out,
            stderr=subprocess.STDOUT,
            creationflags=flags,
        )


@dataclass
class Build:
    """一次 uv build --wheel 的结果"""

    ok: bool
    log: Path
    unpacked: Path

    def native_files(self) -> list[str]:
        assert self.ok, self.log.read_text(encoding="utf-8", errors="replace")
        return [p.name for p in (self.unpacked / "hetu").glob("_native.*")]

    def run(self, code: str, **env: str) -> str:
        """
        在另一个进程里用这个 wheel 里的 hetu 跑一段代码，依赖用当前环境的。-S 不处理 .pth：hetu 在当前
        环境里多半是 editable 安装，它的导入钩子会把 wheel 里没有的 hetu._native 指回源码树里那份
        """
        path = os.pathsep.join([str(self.unpacked), *sys.path])
        return subprocess.run(
            [sys.executable, "-S", "-c", code],
            cwd=self.unpacked,
            env={**os.environ, "PYTHONPATH": path, **env},
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()


@pytest.fixture(scope="module")
def sdist(tmp_path_factory) -> Path:
    """
    只用 Dockerfile 里 COPY 的那些文件打，没有 .git：Dockerfile 漏拷了什么、包里漏声明了什么，后面都会缺
    """
    if shutil.which("uv") is None:
        pytest.skip("没有 uv，打不了包")
    tmp = tmp_path_factory.mktemp("sdist")
    (src := tmp / "src").mkdir()
    ignore = shutil.ignore_patterns("__pycache__", "_native.*")
    for line in (ROOT / "Dockerfile").read_text(encoding="utf-8").splitlines():
        if not line.startswith("COPY "):
            continue
        for name in line.split()[1:-1]:
            if (ROOT / name).is_dir():
                shutil.copytree(ROOT / name, src / name, ignore=ignore)
            else:
                shutil.copy(ROOT / name, src / name)
    log = tmp / "log"
    build = start_uv_build("--sdist", "--out-dir", tmp / "out", src, mode="", log=log)
    assert build.wait() == 0, log.read_text(encoding="utf-8", errors="replace")
    (path,) = (tmp / "out").glob("*.tar.gz")
    return path


@pytest.fixture(scope="module")
def wheels(sdist: Path, tmp_path_factory) -> dict[str, Build]:
    """从 sdist 打出的几种 wheel。每种几秒到十几秒，一起打"""
    tmp = tmp_path_factory.mktemp("wheels")
    variants = {
        # {名字: (HETU_NATIVE_BUILD, 源码编不编得过)}
        "native": ("1", True),
        "pure": ("0", True),
        "fallback": ("", False),
        "strict": ("1", False),
    }
    running = {}
    for name, (mode, compiles) in variants.items():
        with tarfile.open(sdist) as tar:
            tar.extractall(tmp / name, filter="data")
        (src,) = (tmp / name).iterdir()
        if not compiles:
            for path in (src / "native").rglob("*.cpp"):
                path.write_text("#error broken on purpose\n")
        out, log = tmp / name / "out", tmp / f"{name}.log"
        running[name] = start_uv_build(
            "--wheel", "--out-dir", out, src, mode=mode, log=log
        )
    builds = {}
    for name, process in running.items():
        ok, unpacked = process.wait() == 0, tmp / name / "unpacked"
        if ok:
            (wheel,) = (tmp / name / "out").glob("*.whl")
            with zipfile.ZipFile(wheel) as archive:
                archive.extractall(unpacked)
        builds[name] = Build(ok, tmp / f"{name}.log", unpacked)
    return builds


def test_sdist_has_all_native_sources(sdist: Path):
    """没有对应 wheel 的平台从 sdist 装：头文件也要在里面，否则一律编不过、悄悄退回纯 Python"""
    with tarfile.open(sdist) as tar:
        names = {PurePosixPath(*PurePosixPath(n).parts[1:]) for n in tar.getnames()}
    sources = {
        PurePosixPath(p.relative_to(ROOT).as_posix())
        for p in (ROOT / "native").rglob("*")
        if p.is_file()
    }
    assert sources
    assert sources - names == set()


def test_wheel_has_native_core(wheels: dict[str, Build]):
    from hetu.native import core

    wheel = wheels["native"]
    if not wheel.ok and core is None:
        pytest.skip("这台机器编译不了 C++ 内核")
    assert len(wheel.native_files()) == 1
    loaded = wheel.run(
        "from hetu.native import core; print(core.__file__)", HETU_NATIVE="1"
    )
    assert Path(loaded).is_relative_to(wheel.unpacked)


@pytest.mark.parametrize("name", ["pure", "fallback"])
def test_wheel_without_native_core_works(wheels: dict[str, Build], name: str):
    """不编译内核（HETU_NATIVE_BUILD=0）、编译失败时照样能装能用"""
    wheel = wheels[name]
    assert wheel.native_files() == []
    code = "import hetu.native, hetu.__main__; print(hetu.native.core, hetu.__file__)"
    core, path = wheel.run(code, HETU_NATIVE="").split(" ", 1)
    assert core == "None"
    assert Path(path).is_relative_to(wheel.unpacked)


def test_native_build_is_mandatory_when_asked(wheels: dict[str, Build]):
    """HETU_NATIVE_BUILD=1（发版、镜像、CI）：编译失败就是打包失败"""
    assert not wheels["strict"].ok
