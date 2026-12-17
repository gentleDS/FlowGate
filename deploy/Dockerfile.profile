FROM flowgate-dev:local
RUN apt-get update && apt-get install -y --no-install-recommends \
    google-perftools libgoogle-perftools4 linux-perf binutils \
    && rm -rf /var/lib/apt/lists/*
ARG FLAMEGRAPH_REF=a8d807a11c0f22871134324bda709618ca482b58
RUN git clone https://github.com/brendangregg/FlameGraph.git /opt/flamegraph \
    && git -C /opt/flamegraph checkout "$FLAMEGRAPH_REF"
