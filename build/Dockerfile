# syntax=docker/dockerfile:1
# Build environment for every component of this repo. The source is not copied
# in: build/docker.sh bind-mounts it. The build context is this directory.
FROM ubuntu:24.04

ARG DUCKDB_VERSION=1.5.6
ARG RUST_VERSION=1.100.1
ARG CMAKE_VERSION=4.5.1
ARG MAVEN_VERSION=3.9.16
ARG MAVEN_SHA512=831a8591fe20c8243b1dbe7d71e3244f31d1665b0804b2e825e38cbbe5ce0cafb8338851f90780735568773e0a6cd07bbec107cda0b896b008b861075358b6f6
ARG TPCHGEN_VERSION=4.0.0
# The version sql_engine_zig is pinned to (see VERSIONS.md), not the latest.
ARG ZIG_VERSION=0.16.0
ARG ZIG_SHA256=70e49664a74374b48b51e6f3fdfbf437f6395d42509050588bd49abe52ba3d00
# Keep equal to third_party/velox.commit; build/docker.sh passes it.
ARG VELOX_COMMIT=844c77cc96c154581efcbc76339179adf76a5963

ENV DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC LANG=C.UTF-8
SHELL ["/bin/bash", "-euo", "pipefail", "-c"]

# Compilers, JDK 17 (the newest Spark 3.5 supports), and the libraries Velox
# takes from the system. protobuf must stay the distro's: Arrow links it.
RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential ca-certificates ccache curl file git lsb-release \
      ninja-build patch pkg-config python3 python3-pip sudo tzdata unzip wget xz-utils \
      openjdk-17-jdk-headless \
      libprotobuf-dev protobuf-compiler \
      bison flex libfl-dev \
      libabsl-dev libboost-all-dev libbz2-dev libc-ares-dev libcurl4-openssl-dev \
      libdouble-conversion-dev libdwarf-dev libelf-dev libevent-dev libgflags-dev \
      libgmock-dev libgoogle-glog-dev libgtest-dev libicu-dev liblz4-dev libre2-dev \
      libsnappy-dev libsodium-dev libssl-dev libunwind-dev libxxhash-dev libzstd-dev \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir --break-system-packages "cmake==${CMAKE_VERSION}"

# Arrow C++ with Flight: latest release from the Apache apt repository.
COPY install_arrow /tmp/arrow/install_arrow
RUN cd /tmp/arrow && bash -eux ./install_arrow \
    && rm -rf /tmp/arrow /var/lib/apt/lists/*

# Velox dependencies that it neither bundles nor finds in the distro, built by
# Velox's own scripts at the pinned commit. Its Arrow, protobuf and gRPC are
# deliberately skipped: they would shadow the system ones Arrow Flight links.
RUN mkdir -p /tmp/velox/src && cd /tmp/velox/src && git init -q . \
    && git fetch -q --depth 1 https://github.com/facebookincubator/velox.git "${VELOX_COMMIT}" \
    && git checkout -q FETCH_HEAD \
    && DEPENDENCY_DIR=/tmp/velox/deps INSTALL_PREFIX=/usr/local PROMPT_ALWAYS_RESPOND=n \
       CMAKE_POLICY_VERSION_MINIMUM=3.5 \
       bash scripts/setup-ubuntu.sh install_fmt install_fast_float install_folly \
         install_fizz install_wangle install_mvfst install_fbthrift \
    && rm -rf /tmp/velox && ldconfig

# DuckDB plus the substrait extension prebuilt for exactly that version.
# amd64 only, like the Zig download below.
RUN mkdir -p /opt/duckdb && cd /opt/duckdb \
    && curl -fsSLO "https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}/libduckdb-linux-amd64.zip" \
    && unzip -q libduckdb-linux-amd64.zip duckdb.h libduckdb.so && rm libduckdb-linux-amd64.zip \
    && curl -fsSL "https://community-extensions.duckdb.org/v${DUCKDB_VERSION}/linux_amd64/substrait.duckdb_extension.gz" \
       | gunzip > substrait.duckdb_extension
ENV DUCKDB_DIR=/opt/duckdb

RUN curl -fsSL -o /tmp/maven.tgz "https://repo1.maven.org/maven2/org/apache/maven/apache-maven/${MAVEN_VERSION}/apache-maven-${MAVEN_VERSION}-bin.tar.gz" \
    && echo "${MAVEN_SHA512}  /tmp/maven.tgz" | sha512sum -c - \
    && mkdir /opt/maven && tar -xzf /tmp/maven.tgz -C /opt/maven --strip-components=1 \
    && curl -fsSL -o /tmp/zig.txz "https://ziglang.org/download/${ZIG_VERSION}/zig-x86_64-linux-${ZIG_VERSION}.tar.xz" \
    && echo "${ZIG_SHA256}  /tmp/zig.txz" | sha256sum -c - \
    && mkdir /opt/zig && tar -xJf /tmp/zig.txz -C /opt/zig --strip-components=1 \
    && rm /tmp/maven.tgz /tmp/zig.txz

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 RUSTUP_HOME=/opt/rustup \
    PATH=/opt/cargo/bin:/opt/maven/bin:/opt/zig:$PATH
RUN curl -fsSL https://sh.rustup.rs | CARGO_HOME=/opt/cargo sh -s -- -y --no-modify-path \
      --profile minimal -c clippy,rustfmt --default-toolchain "${RUST_VERSION}" \
    && CARGO_HOME=/tmp/cargo cargo install --locked --root /usr/local "tpchgen-cli@${TPCHGEN_VERSION}" \
    && rm -rf /tmp/cargo

# Match the host user so files written to the bind mount are not root's. The
# cache directories must exist here for named volumes to inherit the owner.
ARG UID=1000
ARG GID=1000
RUN if getent passwd ubuntu >/dev/null; then userdel -r ubuntu 2>/dev/null; fi; \
    getent group "${GID}" >/dev/null || groupadd -g "${GID}" builder; \
    useradd -m -u "${UID}" -g "${GID}" -s /bin/bash builder; \
    install -d -o "${UID}" -g "${GID}" /home/builder/.cargo /home/builder/.m2 /home/builder/.cache
USER builder
ENV CARGO_HOME=/home/builder/.cargo
CMD ["bash"]
