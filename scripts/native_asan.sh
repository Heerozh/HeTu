#!/usr/bin/env bash
# 在 Linux 容器里编一份带内存检查的 C++ 内核，跑测试，有内存错误就失败。本机和 CI 都用它：
#
#   scripts/native_asan.sh                                      # 跑 tests/test_native_*.py
#   scripts/native_asan.sh tests/test_backend_idmap.py -k get   # 参数原样交给 pytest
#   HETU_TEST_BACKENDS=redis scripts/native_asan.sh tests/test_backend_session_basic.py
#
# 只要有 Docker 就能跑（Windows 上在 Git Bash 里）。工作树只读挂进容器，拷一份再编，不会留下 Linux 的产物。
# 要加编译参数用 CPPFLAGS（CI 上是 -Werror）；CXXFLAGS 会把 Python 默认的参数顶掉，别用。
set -euo pipefail

in_container() {
    # 每次都拷一份：编译产物、测试写的文件都留在容器里
    mkdir /work
    tar -C /src -cf - --exclude-vcs --exclude=.venv --exclude=node_modules --exclude=__pycache__ \
        --exclude=./build --exclude='./hetu/_native.*' . | tar -C /work -xf -
    cd /work
    export PYTHONPATH=/work:/work/tests:/work/ClientSDK/python/src

    # 除了 AddressSanitizer，再开两样它管不到的：
    # - undefined：没对齐的读写。行里的字段是紧挨着的，忘了用 memcpy 在 x86 上平时没事，编译器用上对齐的
    #   向量指令才崩
    # - 标准库的断言：vector、string_view 的下标超过了长度、但还在它底下那块内存里
    HETU_NATIVE_BUILD=1 HETU_NATIVE_SANITIZE=address,undefined \
        CPPFLAGS="-D_GLIBCXX_ASSERTIONS ${CPPFLAGS-}" python setup.py -q build_ext --inplace

    python scripts/docker_test_ports.py &
    local ports=$!

    # ASan 的运行库要比 python 先加载。libstdc++ 也要：ASan 启动时去找 __cxa_throw，这时还没有加载任何
    # C++ 库就找不到，之后第一次抛 C++ 异常就崩
    local preload
    preload="$(gcc -print-file-name=libasan.so) $(gcc -print-file-name=libstdc++.so)"
    # - 报告写进文件：测试起的子进程、xdist 的 worker 的 stderr 不一定看得到
    # - 另外两样检查出了错是 abort()，由 ASan 接住，才有调用栈
    # - 不查泄漏：CPython 退出时本来就不全还内存，全是误报
    # - PYTHONMALLOC=malloc：Python 自己的内存池会把小对象的越界、释放后使用盖住
    # - hiredis 的不算：3.5.0 收 RESP3 的 verbatim string（INFO 的回复）时多读 2 个字节（src/reader.c 的 memmove
    #   忘了减去类型前缀的长度），没有后果，只在缓冲正好用满时才被抓到，会让这里偶尔失败
    echo "interceptor_via_lib:hiredis" >/tmp/asan.supp
    local -a checks=(
        LD_PRELOAD="$preload"
        ASAN_OPTIONS=log_path=/tmp/asan:handle_abort=1:detect_leaks=0:suppressions=/tmp/asan.supp
        UBSAN_OPTIONS=halt_on_error=1:abort_on_error=1
        PYTHONMALLOC=malloc
        HETU_NATIVE=1
    )
    local status=0
    env "${checks[@]}" python -c 'from hetu.native import core; print("已加载", core.__file__)' \
        || status=$?
    if ((status == 0)); then
        if (($# == 0)); then
            shopt -s nullglob
            set -- tests/test_native_*.py
        fi
        if (($# == 0)); then
            echo "没有 tests/test_native_*.py，只检查了能编译、能加载"
        else
            # faulthandler 会抢走 ASan 的 SIGSEGV 处理，空指针之类就没有 C++ 的调用栈了；
            # capture=sys：上面两样检查的说明直接写 stderr，按默认的方式会被 pytest 收走，进程一崩就没了；
            # max-worker-restart=0：-n 时默认会起新的 worker 把崩了的用例反复重跑
            env "${checks[@]}" python -m pytest -p no:faulthandler --capture=sys \
                --max-worker-restart=0 -v "$@" || status=$?
        fi
    fi

    # 进程被中止时夹具来不及清理，这里把它们起的容器删掉
    kill "$ports" && wait "$ports" || true

    # 子进程、xdist 的 worker 里的错误不一定体现在 pytest 的退出码上，有报告就算失败
    if compgen -G '/tmp/asan.*' >/dev/null; then
        cat /tmp/asan.*
        ((status)) || status=1
    fi
    return "$status"
}

if [[ ${1-} == --in-container ]]; then
    shift
    in_container "$@"
    exit
fi

cd "$(dirname "${BASH_SOURCE[0]}")/.."
root=$(pwd)
if [[ $OSTYPE == msys* || $OSTYPE == cygwin* ]]; then
    root=$(pwd -W)
    export MSYS_NO_PATHCONV=1 # 别把容器里的路径当成 Windows 路径改掉
fi

# 依赖装进镜像，pyproject.toml / uv.lock 没变就不用重装。
# pytest 9.2 会让 xdist 的 loadgroup 失效（-n 时同一个模块的用例被拆到几个 worker 上）
image=$(docker build --quiet --tag hetu-native-asan --file - "$root" <<'EOF'
FROM python:3.14
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/venv VIRTUAL_ENV=/venv UV_PYTHON_DOWNLOADS=never PATH=/venv/bin:$PATH
WORKDIR /deps
COPY pyproject.toml uv.lock ./
COPY benchmark/pyproject.toml benchmark/
COPY ClientSDK/python/pyproject.toml ClientSDK/python/
RUN uv sync --frozen --no-cache --no-install-workspace \
    && uv pip install --no-cache "setuptools>=80" pytest==9.1.1
EOF
)

# 测试用宿主机的 Docker 起 Redis，所以要把 Docker 的接口给进去。
# TINI_KILL_PROCESS_GROUP：按 Ctrl+C 时信号要传到 pytest，默认只传给最外层的 bash。
# ip_local_port_range：本容器里的临时端口避开 Docker 给 Redis 随机分配的（32768 以上），不然 docker_test_ports.py
# 要开同样的端口时会撞上
exec docker run --rm --init --env TINI_KILL_PROCESS_GROUP=1 \
    --sysctl "net.ipv4.ip_local_port_range=10000 32000" \
    --volume "$root:/src:ro" --volume /var/run/docker.sock:/var/run/docker.sock \
    --env HETU_TEST_BACKENDS --env HETU_TEST_NO_PULL=1 --env CPPFLAGS \
    "$image" bash /src/scripts/native_asan.sh --in-container "$@"
