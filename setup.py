"""
只为构建钩子存在，包的元数据都在 pyproject.toml。

C++ 内核（native/src，编译成 hetu._native）是必需的，编译失败就是安装失败。常见平台有编译好的 wheel，别的从源码
装要有支持 C++20 的编译器。环境变量 HETU_NATIVE_SANITIZE=address 编带 ASan 的（只支持 GCC / Clang）。

.mo 不进 git（.gitignore），打 wheel 时由这里把 hetu/i18n 下各语言的 messages.po
编译进包；没有 .mo 时 hetu.i18n 的 gettext 静默回落成原文（中文），译文等于没发出去。
"""

import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from setuptools import Extension, setup
from setuptools.command.build_ext import build_ext
from setuptools.command.build_py import build_py
from setuptools.errors import CCompilerError, CompileError, PlatformError


class BuildPyWithCatalogs(build_py):
    """build_py 跑完后把 .po 编译成 .mo 写进 build_lib。

    读源码树里的 .po 而不是 build_lib 里的：Docker 镜像构建时没有 .git，
    setuptools-scm 列不出受版本控制的文件，.po 未必会被拷进 build_lib。
    只写 build_lib、不碰源码树。editable 安装（uv sync，本地开发和 CI 跑测试）
    不编：测试固定按 zh_CN 跑、断言的是中文原文，编了 zh 的 .mo 会被译文顶掉。
    """

    def run(self):
        super().run()
        if self.editable_mode or self.dry_run:
            return
        from babel.messages.mofile import write_mo
        from babel.messages.pofile import read_po

        for po, mo in self._catalogs():
            with po.open("rb") as f:
                catalog = read_po(f, locale=po.parent.parent.name)
            mo.parent.mkdir(parents=True, exist_ok=True)
            with mo.open("wb") as f:
                write_mo(f, catalog)

    def get_outputs(self, include_bytecode=True):
        outputs = super().get_outputs(include_bytecode)
        if self.editable_mode:
            return outputs
        return outputs + [str(mo) for _, mo in self._catalogs()]

    def _catalogs(self):
        src = Path(self.get_package_dir("hetu"), "i18n")
        dst = Path(self.build_lib, "hetu", "i18n")
        for po in sorted(src.glob("*/LC_MESSAGES/*.po")):
            yield po, dst / po.relative_to(src).with_suffix(".mo")


class ParallelBuildExt(build_ext):
    """
    同时编译各个 .cpp。setuptools 只会并行编不同的扩展，而我们只有一个扩展、十来个源文件，逐个编要多等几倍的
    时间（arm64 的镜像在模拟器里编，慢十倍）
    """

    def build_extensions(self):
        compile_ = self.compiler.compile

        def compile_parallel(sources, **kwargs):
            # MSVC 的编译器对象到第一次编译才初始化，几个线程同时进去会重复初始化
            if not getattr(self.compiler, "initialized", True):
                self.compiler.initialize()
            with ThreadPoolExecutor(os.cpu_count()) as pool:
                done = list(pool.map(lambda s: compile_([s], **kwargs), sources))
            return [obj for objects in done for obj in objects]

        self.compiler.compile = compile_parallel
        try:
            super().build_extensions()
        except (CCompilerError, PlatformError) as e:
            raise CompileError(
                f"{e}\n\n编译 HeTu 的 C++ 内核失败。从源码安装需要支持 C++20 的编译器：Linux 上的 g++、macOS 的 "
                "Xcode 命令行工具、Windows 的 Visual Studio 生成工具。\n"
                "Failed to build HeTu's C++ core: installing from source needs a C++20 "
                "compiler."
            ) from e


def native_extension() -> Extension:
    import numpy

    src = Path("native", "src")
    if sys.platform == "win32":
        compile_args = ["/std:c++20", "/O2", "/utf-8", "/EHsc", "/W3", "/permissive-"]
        link_args, libraries = [], ["ws2_32"]
    else:
        compile_args = ["-std=c++20", "-O2", "-fvisibility=hidden", "-Wall", "-Wextra"]
        # Python 默认带 -g，扩展有好几 MB，绝大部分是用不着的调试信息。-g1 小三倍多，崩溃时的调用栈仍有文件名和
        # 行号
        compile_args += ["-g1"]
        # CPython 的结构体、方法表就是这么写的
        compile_args += ["-Wno-missing-field-initializers", "-Wno-cast-function-type"]
        link_args, libraries = [], []
        if sanitize := os.environ.get("HETU_NATIVE_SANITIZE", "").strip():
            flags = [f"-fsanitize={sanitize}", "-fno-omit-frame-pointer", "-g", "-O1"]
            compile_args += flags
            link_args += flags
    return Extension(
        "hetu._native",
        # 用相对路径、正斜杠：setuptools 不收绝对路径
        sources=sorted(p.as_posix() for p in src.glob("*.cpp")),
        depends=sorted(p.as_posix() for p in src.glob("*.hpp")),
        include_dirs=[src.as_posix(), numpy.get_include()],
        extra_compile_args=compile_args,
        extra_link_args=link_args,
        libraries=libraries,
        language="c++",
    )


setup(
    cmdclass={"build_py": BuildPyWithCatalogs, "build_ext": ParallelBuildExt},
    ext_modules=[native_extension()],
)
