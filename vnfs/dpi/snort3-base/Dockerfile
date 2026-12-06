# Snort 3 built from source (there is no apt package for Snort 3 on Ubuntu 22.04).
# Build recipe follows the Snort 3 README and Arm's tested Ubuntu 22.04 build script:
#   libdaq (packet I/O) first, then snort3 with configure_cmake.sh.
FROM ubuntu:22.04 AS builder
ARG DEBIAN_FRONTEND=noninteractive
ARG SNORT_VERSION=3.13.2.0
ARG LIBDAQ_REF=v3.0.29

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential cmake pkg-config git ca-certificates \
        autoconf automake libtool bison flex libfl-dev \
        libpcap-dev libdumbnet-dev libluajit-5.1-dev zlib1g-dev libhwloc-dev \
        liblzma-dev libssl-dev libpcre2-dev libhyperscan-dev libunwind-dev \
        libmnl-dev libnetfilter-queue-dev libsqlite3-dev libgoogle-perftools-dev uuid-dev libnuma-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# libdaq: pinned (Snort 3.13.2.0 needs libdaq >= 3.0.29). Pass LIBDAQ_REF=auto to take the newest v3.* tag.
RUN set -eux; \
    if [ "$LIBDAQ_REF" = "auto" ]; then \
        LIBDAQ_REF=$(git ls-remote --tags --refs https://github.com/snort3/libdaq.git 'v3.*' \
            | sed 's|.*refs/tags/||' | sort -V | tail -1); \
    fi; \
    echo "libdaq ref: $LIBDAQ_REF" | tee /src/versions.txt; \
    git clone --depth 1 --branch "$LIBDAQ_REF" https://github.com/snort3/libdaq.git; \
    cd libdaq && ./bootstrap && ./configure && make -j"$(nproc)" && make install && ldconfig

RUN set -eux; \
    echo "snort ref: $SNORT_VERSION" | tee -a /src/versions.txt; \
    git clone --depth 1 --branch "$SNORT_VERSION" https://github.com/snort3/snort3.git; \
    cd snort3 && bash ./configure_cmake.sh --prefix=/usr/local --build-type=Release --enable-tcmalloc; \
    cd build && make -j"$(nproc)" && make install && ldconfig

# Work out which distro packages the runtime image needs, from the real binaries.
# Libraries are looked up by file name: ldd prints /lib/... while newer packages register /usr/lib/...
RUN set -eux; \
    ldd /usr/local/bin/snort /usr/local/lib/daq/*.so \
        | awk '/=> \//{print $3}' | xargs -n1 basename | sort -u > /src/needed-libs.txt; \
    while read -r lib; do dpkg -S "*/$lib" 2>/dev/null || true; done < /src/needed-libs.txt \
        | cut -d: -f1 | sort -u > /src/runtime-pkgs.txt; \
    echo "runtime packages:"; cat /src/runtime-pkgs.txt; \
    /usr/local/bin/snort -V | tee -a /src/versions.txt

FROM ubuntu:22.04
ARG DEBIAN_FRONTEND=noninteractive
COPY --from=builder /src/runtime-pkgs.txt /tmp/runtime-pkgs.txt
RUN apt-get update \
    && xargs -a /tmp/runtime-pkgs.txt apt-get install -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/* /tmp/runtime-pkgs.txt
COPY --from=builder /usr/local /usr/local
COPY --from=builder /src/versions.txt /usr/local/share/snort3-versions.txt
RUN echo /usr/local/lib > /etc/ld.so.conf.d/usr-local.conf && ldconfig

# Fail the build if anything Snort needs is missing, instead of finding out at runtime
RUN ! (ldd /usr/local/bin/snort /usr/local/lib/daq/*.so | grep "not found") \
    && snort -V
