FROM docker:28.3.2-cli@sha256:a07d3db92e0ca51de11fd47c9b45257a7c3d64a5b6dae2393382a86a100f42a5 AS docker-cli
FROM python:3.11.14-slim@sha256:c8271b1f627d0068857dce5b53e14a9558603b527e46f1f901722f935b786a39
ARG TARGETARCH
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 KIND_EXPERIMENTAL_PROVIDER=docker
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
WORKDIR /opt/tools
RUN --mount=type=secret,id=netpol_ca,target=/usr/local/share/ca-certificates/netpol-build-proxy.crt \
    update-ca-certificates \
    && curl --retry 3 -fsSLo kind-linux-${TARGETARCH} https://github.com/kubernetes-sigs/kind/releases/download/v0.29.0/kind-linux-${TARGETARCH} \
    && curl --retry 3 -fsSLo kind.sha256sum https://github.com/kubernetes-sigs/kind/releases/download/v0.29.0/kind-linux-${TARGETARCH}.sha256sum \
    && sha256sum -c kind.sha256sum \
    && install -m 0755 kind-linux-${TARGETARCH} /usr/local/bin/kind \
    && curl --retry 3 -fsSLo kubectl https://dl.k8s.io/release/v1.33.1/bin/linux/${TARGETARCH}/kubectl \
    && curl --retry 3 -fsSLo kubectl.sha256 https://dl.k8s.io/release/v1.33.1/bin/linux/${TARGETARCH}/kubectl.sha256 \
    && echo "$(cat kubectl.sha256)  kubectl" | sha256sum -c - \
    && install -m 0755 kubectl /usr/local/bin/kubectl \
    && curl --retry 3 -fsSLo calico.yaml https://raw.githubusercontent.com/projectcalico/calico/v3.30.3/manifests/calico.yaml \
    && echo '9382d2b27a76f40c170454b408653e6d71e2205ef0aef069e942bb690e7381d0  calico.yaml' | sha256sum -c -
RUN python -m pip install --no-cache-dir PyYAML==6.0.3 pytest==9.0.2
COPY . /suite/network_policy_stand/
WORKDIR /suite
RUN mkdir -p /out /work
ENTRYPOINT ["python", "-m", "network_policy_stand.run"]
