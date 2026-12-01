# NexusKV 多阶段生产镜像：编译期构建 C++17 Release，运行期仅保留最小运行时依赖。

# ==================== Stage 1: Builder ====================
FROM ubuntu:22.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ \
    cmake \
    make \
    ca-certificates \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# 先复制构建脚本与源码，利用 Docker 层缓存加速增量构建。
COPY CMakeLists.txt ./
COPY include ./include
COPY src ./src
COPY benchmarks ./benchmarks

# 严格开启 -Werror 与 Release (-O3)，容器镜像仅编译服务端可执行文件。
RUN cmake -S . -B build-release \
      -DCMAKE_BUILD_TYPE=Release \
      -DNEXUSKV_BUILD_TESTS=OFF \
      -DNEXUSKV_BUILD_BENCHMARKS=OFF \
      -DNEXUSKV_WERROR=ON \
  && cmake --build build-release --target nexuskv_server -j"$(nproc)"

# ==================== Stage 2: Runtime ====================
FROM ubuntu:22.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    libstdc++6 \
    ca-certificates \
  && rm -rf /var/lib/apt/lists/* \
  && useradd --system --create-home --shell /usr/sbin/nologin nexuskv \
  && mkdir -p /var/lib/nexuskv \
  && chown -R nexuskv:nexuskv /var/lib/nexuskv

COPY --from=builder /src/build-release/nexuskv_server /usr/local/bin/nexuskv_server

USER nexuskv
WORKDIR /var/lib/nexuskv

# 默认暴露 Redis RESP 业务端口与 Raft 内部共识端口（可通过启动参数覆盖）。
EXPOSE 6379 7379

ENTRYPOINT ["/usr/local/bin/nexuskv_server"]
CMD ["--host=0.0.0.0", "--port=6379", "--data-dir=/var/lib/nexuskv"]
