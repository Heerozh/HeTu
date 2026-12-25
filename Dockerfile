# 河图的image

# 第一段：打包Hetu。编译 C++ 内核要编译器，编译器只留在这一段里
FROM python:3.14 AS build
WORKDIR /src/hetu
# setup.py 是构建钩子：编译 C++ 内核，把 hetu/i18n 的 .po 编译成 .mo，都装进包
COPY ./pyproject.toml ./README.md ./setup.py ./
COPY ./native ./native
COPY ./hetu ./hetu
# HETU_NATIVE_BUILD=1：内核编译失败就是构建失败，不要悄悄做出一个没有内核的镜像
RUN HETU_NATIVE_BUILD=1 pip wheel --no-cache-dir --no-deps --wheel-dir /wheels .

# 第二段：运行用的镜像。装完确认内核在这里能加载（HETU_NATIVE=1，加载不了就报错）
FROM python:3.14-slim
RUN --mount=from=build,source=/wheels,target=/wheels \
    pip install --no-cache-dir /wheels/*.whl && HETU_NATIVE=1 python -c "import hetu.native"

# 创建一个非 root 用户和工作目录
RUN addgroup --system --gid 1001 hetu
RUN adduser --system --uid 1001 hetu

# 用户应用目录
RUN mkdir /app /logs
VOLUME /app /logs
RUN chown -R hetu:hetu /app /logs
WORKDIR /

# 切换用户
USER hetu

# 配置文件：hetu start / upgrade / call / get / range / shell 没给 --config 时都用它，
# 所以 docker exec <容器> hetu call ... 开箱即用
ENV HETU_CONFIG=/app/config.yml

# 入口
EXPOSE 2466/tcp

ENTRYPOINT ["python", "-m", "hetu"]
#ENTRYPOINT ["python", "-O", "-m", "hetu"]  项目成熟后再开-O
CMD ["start"]