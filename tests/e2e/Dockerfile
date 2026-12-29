# The image the e2e suite runs in (the e2e-runner service of docker-compose.yml):
# Go and the docker command from continuo-base, kubectl, and a filled Go build
# cache. docker-compose.yml mounts the source of this checkout over the copies
# below, so the suite that runs is the checkout's, and the cache saves the
# compile of what has not changed since the image was built.
#
# It runs as root: the tests use the host's Docker socket, and the mounted
# folders belong to the host's user.
FROM continuo-base:latest

# kubectl at the kind cluster's Kubernetes version, checked against the sha256
# file published beside it.
COPY scripts/lib/versions.sh /tmp/versions.sh
RUN . /tmp/versions.sh \
    && url="https://dl.k8s.io/release/${KUBERNETES_VERSION}/bin/linux/$(dpkg --print-architecture)/kubectl" \
    && curl -fsSLo /usr/local/bin/kubectl "${url}" \
    && echo "$(curl -fsSL "${url}.sha256")  /usr/local/bin/kubectl" | sha256sum -c - \
    && chmod +x /usr/local/bin/kubectl \
    && rm /tmp/versions.sh

WORKDIR /app

# go.work names every module, so each go.mod must be there. The modules the
# suite does not import are here as their go.mod alone.
COPY go.work go.work.sum ./
COPY agent-chat/go.mod agent-chat/go.sum ./agent-chat/
COPY egress-proxy/go.mod egress-proxy/go.sum ./egress-proxy/
COPY execution-controller/go.mod execution-controller/go.sum ./execution-controller/
COPY release-controller/go.mod release-controller/go.sum ./release-controller/
COPY remediation/go.mod remediation/go.sum ./remediation/

# The modules the suite imports, and the CLI, which two of its tests build.
COPY pkg/go.mod pkg/go.sum ./pkg/
COPY agent-remediation/go.mod agent-remediation/go.sum ./agent-remediation/
COPY catalog/go.mod catalog/go.sum ./catalog/
COPY dead-letter-controller/go.mod dead-letter-controller/go.sum ./dead-letter-controller/
COPY run-controller/go.mod run-controller/go.sum ./run-controller/
COPY worker/go.mod worker/go.sum ./worker/
COPY cli/go.mod cli/go.sum ./cli/
COPY tests/e2e/go.mod tests/e2e/go.sum ./tests/e2e/
RUN go mod download && cd cli && GOWORK=off go mod download

COPY pkg/ ./pkg/
COPY agent-remediation/ ./agent-remediation/
COPY catalog/ ./catalog/
COPY dead-letter-controller/ ./dead-letter-controller/
COPY run-controller/ ./run-controller/
COPY worker/ ./worker/
COPY cli/ ./cli/
COPY tests/e2e/ ./tests/e2e/

# Fills the build cache: compiles, vets and links the suite without running a
# test, and builds the CLI as the tests build it.
RUN (cd tests/e2e && go test -run '^$' .) \
    && (cd cli && GOWORK=off go build -o /dev/null ./cmd/continuo)

# The container idles; each run of the suite is a docker exec.
CMD ["sleep", "infinity"]
