#!/usr/bin/env bash
# Chart lint gate for deploy/continuo-worker, the chart of the worker alone:
# helm lint and helm template across its values topologies, kube-linter over
# each render, the render held to the chart continuo's own worker
# (assert-worker-chart.py), the values it needs and the ones it refuses, and
# its install notes. lint.sh runs it; it renders offline and needs Helm, Go
# (kube-linter) and uv, as lint.sh does.
set -euo pipefail
cd "$(dirname "$0")/../.."

CHART=deploy/continuo-worker
MAIN=deploy/continuo
KUBE_VERSION="${KUBE_VERSION:-1.29.0}"
KUBE_LINTER=(go run golang.stackrox.io/kube-linter/cmd/kube-linter@v0.7.1)
EXAMPLE="${CHART}/values.example.yaml"
SETTINGS=scripts/install-test/values-worker-settings.yaml

tmp="$(mktemp -d "${TMPDIR:-/tmp}/lint-worker-chart.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT

# render NAME HELM-ARGS...: renders the chart into $tmp/NAME.yaml.
render() {
  local name=$1; shift
  helm template continuo "$CHART" --namespace acme "$@" > "${tmp}/${name}.yaml"
}
# refuse_in CHART WANT HELM-ARGS...: the render of CHART fails, and its error holds
# WANT; refuse WANT HELM-ARGS... is that of continuo-worker.
refuse() { refuse_in "$CHART" "$@"; }
refuse_in() {
  local chart="$1" want="$2"; shift 2
  if helm template continuo "$chart" --namespace acme "$@" > /dev/null 2> "${tmp}/refuse.err"; then
    echo "FAIL: rendering ${chart} with $* must fail: ${want}"; exit 1
  fi
  grep -qF -- "$want" "${tmp}/refuse.err" || { echo "FAIL: unexpected error for $*:"; cat "${tmp}/refuse.err"; exit 1; }
}
# has FILE WANT...: FILE holds each WANT.
has() {
  local file=$1; shift
  for want in "$@"; do
    grep -qF -- "$want" "$file" || { echo "FAIL: $(basename "$file") lacks '${want}':"; cat "$file"; exit 1; }
  done
}

# name:kube-version:values... — one entry per topology.
renders=(
  "example:${KUBE_VERSION}:${EXAMPLE}"
  "settings:1.31.0:${EXAMPLE} ${SETTINGS}"
  "existing-secret:1.31.0:${EXAMPLE} scripts/install-test/values-worker-existing-secret.yaml"
)
for entry in "${renders[@]}"; do
  IFS=: read -r name kube values <<<"$entry"
  args=(--kube-version "$kube")
  for f in $values; do args+=(-f "$f"); done
  echo "--- helm lint continuo-worker (${name})"
  helm lint "$CHART" "${args[@]}"
  echo "--- helm template continuo-worker (${name})"
  render "$name" "${args[@]}"
  echo "--- kube-linter continuo-worker (${name})"
  "${KUBE_LINTER[@]}" lint --config "${MAIN}/.kube-linter.yaml" "${tmp}/${name}.yaml"
done

echo "--- continuo-worker renders the worker's objects alone, each as continuo renders its own worker"
# The checker's own tests run on hand-made renders.
uv run --project scripts scripts/install-test/test-assert-worker-chart.py
# The admission policy renders in both (mode on), and every worker setting
# both charts take is set (values-worker-settings.yaml), the metrics scrapers
# included; continuo-worker adds its connection, continuo its bundled
# datastores.
render agree --kube-version 1.31.0 -f "$EXAMPLE" -f "$SETTINGS" --set worker.admissionPolicy.mode=on
"${KUBE_LINTER[@]}" lint --config "${MAIN}/.kube-linter.yaml" "${tmp}/agree.yaml"
helm template continuo "$MAIN" --namespace acme --kube-version 1.31.0 -f "$SETTINGS" --set worker.admissionPolicy.mode=on \
  > "${tmp}/main-agree.yaml"
uv run --project scripts scripts/install-test/assert-worker-chart.py "${tmp}/agree.yaml" "${tmp}/main-agree.yaml"
render agree-default --kube-version "$KUBE_VERSION" -f "$EXAMPLE"
helm template continuo "$MAIN" --namespace acme --kube-version "$KUBE_VERSION" \
  --set-json 'networkPolicy.jobs.destinations=[{"cidr":"10.20.0.0/16","ports":[5432]}]' \
  --set-json 'worker.secretRoles={"sales":{"warehouse":{"secret":"warehouse-sales"},"warehouse_verify":{"secret":"warehouse-verify-sales"}}}' \
  --set worker.logBucket.bucket=acme-continuo-logs --set worker.logBucket.region=eu-central-1 \
  --set worker.logBucket.existingSecret=continuo-logs-bucket > "${tmp}/main-agree-default.yaml"
uv run --project scripts scripts/install-test/assert-worker-chart.py "${tmp}/agree-default.yaml" "${tmp}/main-agree-default.yaml"

echo "--- both charts give the worker its file folder's size limit"
# The worker measures its file folder against WORKER_FILE_DIR_SIZE_LIMIT,
# which each chart renders from worker.files.diskSizeLimit as the same amount
# as the folder's emptyDir: values-worker-settings.yaml sets 9Gi, and the
# default is 6Gi.
for render in agree main-agree; do
  uv run --project scripts scripts/install-test/assert-worker-chart.py --file-folder 9Gi "${tmp}/${render}.yaml"
done
for render in agree-default main-agree-default; do
  uv run --project scripts scripts/install-test/assert-worker-chart.py --file-folder 6Gi "${tmp}/${render}.yaml"
done

echo "--- in both charts the pods of the worker's Jobs reach its file port and its telemetry port"
for render in agree main-agree agree-default main-agree-default; do
  uv run --project scripts scripts/install-test/assert-worker-chart.py --job-ports "${tmp}/${render}.yaml"
done
# Each of the two moves off a metrics port of the same number.
for port in 8099 8101; do
  render "metrics-${port}" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set "metrics.port=${port}"
  uv run --project scripts scripts/install-test/assert-worker-chart.py --job-ports "${tmp}/metrics-${port}.yaml"
done

echo "--- node telemetry export in both charts"
# values-worker-settings.yaml sets an address and a Secret, and the default is
# neither. A release from before the setting (helm upgrade --reuse-values) has no
# such block.
for render in agree main-agree; do
  uv run --project scripts scripts/install-test/assert-worker-chart.py --export https://otlp.acme.example/otlp otel-headers "${tmp}/${render}.yaml"
done
render export-unset --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.nodeTelemetryExport=null
render export-no-headers --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.nodeTelemetryExport.endpoint=http://collector:4318
uv run --project scripts scripts/install-test/assert-worker-chart.py --export http://collector:4318 "" "${tmp}/export-no-headers.yaml"
for render in agree-default main-agree-default export-unset; do
  uv run --project scripts scripts/install-test/assert-worker-chart.py --export "" "" "${tmp}/${render}.yaml"
done
main_example=(--set-json 'networkPolicy.jobs.destinations=[{"cidr":"10.20.0.0/16","ports":[5432]}]')
for chart in "$CHART" "$MAIN"; do
  example=(-f "$EXAMPLE")
  if [ "$chart" = "$MAIN" ]; then example=("${main_example[@]}"); fi
  # An address the worker would refuse at its start, and a Secret with no address.
  refuse_in "$chart" "worker.nodeTelemetryExport.headersSecret is set without worker.nodeTelemetryExport.endpoint" "${example[@]}" \
    --set worker.nodeTelemetryExport.headersSecret=otel-headers
  for bad in collector:4318 grpc://collector:4317 http://collector:4318/v1/traces http://collector:70000 'https://key@otlp.acme.example' \
    'https://otlp.acme.example?key=1'; do
    refuse_in "$chart" "/worker/nodeTelemetryExport/endpoint'" "${example[@]}" --set-string "worker.nodeTelemetryExport.endpoint=${bad}"
  done
  refuse_in "$chart" 'worker.nodeTelemetryExport.headersSecret="continuo-api-otel" is inside the reserved "continuo-api-" prefix' "${example[@]}" \
    --set worker.nodeTelemetryExport.endpoint=http://collector:4318 --set worker.nodeTelemetryExport.headersSecret=continuo-api-otel
done

echo "--- the worker's connection, its registration and its settings"
# The registration Secret holds the example's token, base64-encoded.
has "${tmp}/settings.yaml" \
  'name: EXECUTION_CONTROLLER_ADDR' 'value: "workers.continuo.example.com:443"' \
  'name: EXECUTION_CONTROLLER_SERVER_NAME' 'value: "execution-controller"' \
  'name: HTTPS_PROXY' 'value: "http://proxy.acme.internal:3128"' \
  'name: WORKER_ID' 'value: "acme-eu"' \
  'name: WORKER_LOG_BUCKET' 'value: "acme-continuo-logs"' \
  'name: WORKER_JOB_NETWORK_POLICY' 'value: "on"' \
  'name: WORKER_KUBE_CLIENT_QPS' 'value: "30"' \
  'name: WORKER_KUBE_CLIENT_BURST' 'value: "60"' \
  'name: continuo-worker-registration' \
  "token: \"$(printf '%s' "$(sed -nE 's/^    token: (.+)$/\1/p' "$EXAMPLE")" | base64)\"" \
  'paused: "true"'
# The namespaces metrics.scrapeNamespaceSelector names reach the worker's
# metrics port.
has "${tmp}/settings.yaml" 'name: continuo-allow-metrics-scrape' 'values: ["worker"]' 'kubernetes.io/metadata.name: monitoring'

echo "--- a release whose name YAML reads as a number or a boolean"
# Kubernetes takes a label or selector value only as a string.
for release in 123 true; do
  helm template "$release" "$CHART" --namespace 123 --kube-version 1.31.0 -f "$EXAMPLE" -f "$SETTINGS" \
    --set worker.admissionPolicy.mode=on > "${tmp}/release-${release}.yaml"
  uv run --project scripts scripts/install-test/assert-worker-chart.py --labels "${tmp}/release-${release}.yaml"
done

echo "--- the admission policy by worker.admissionPolicy.mode"
# auto leaves it out below 1.30, and on 1.30 or later with a chart that
# records no digest (the source tree's); on and a chart that records digests
# install it; off leaves it out.
no_policy() {
  grep -qF 'kind: ValidatingAdmissionPolicy' "$1" && { echo "FAIL: $(basename "$1") renders the admission policy: $2"; exit 1; }
  return 0
}
no_policy "${tmp}/example.yaml" "Kubernetes ${KUBE_VERSION} serves none"
no_policy "${tmp}/settings.yaml" "mode auto with a chart that records no digest"
render mode-off --kube-version 1.31.0 -f "$EXAMPLE" --set worker.admissionPolicy.mode=off
no_policy "${tmp}/mode-off.yaml" "mode off"
has "${tmp}/agree.yaml" 'kind: ValidatingAdmissionPolicy' 'kind: ValidatingAdmissionPolicyBinding' 'name: continuo-worker-jobs.acme'
pinned="${tmp}/pinned-chart"
cp -RL "$CHART" "$pinned"
{
  echo "images:"
  for name in worker dbt s3-sidecar; do printf '  %s:\n    tag: v9.9.9\n    digest: sha256:%064d\n' "$name" 1; done
  printf '  python-runtime-postgres:\n    tag: %s\n    digest: sha256:%064d\n' "$(sed -nE 's/^  imageTag: "?([^"]+)"?$/\1/p' "${CHART}/values.yaml")" 2
} > "${pinned}/files/image-digests.yaml"
helm template continuo "$pinned" --namespace acme --kube-version 1.31.0 -f "$EXAMPLE" --set global.imageTag=v9.9.9 > "${tmp}/auto-pinned.yaml"
has "${tmp}/auto-pinned.yaml" 'kind: ValidatingAdmissionPolicy' 'continuo-worker:v9.9.9@sha256:'
"${KUBE_LINTER[@]}" lint --config "${MAIN}/.kube-linter.yaml" "${tmp}/auto-pinned.yaml"
render server-name --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.executionController.serverName=continuo-workers.acme.example
has "${tmp}/server-name.yaml" 'value: "continuo-workers.acme.example"'
# With a Secret of the customer's own, the chart writes none, and the worker
# reads that one.
has "${tmp}/existing-secret.yaml" 'value: "acme-worker-registration"' 'resourceNames: ["acme-worker-registration"]'
grep -qF 'name: continuo-worker-registration' "${tmp}/existing-secret.yaml" \
  && { echo "FAIL: the chart writes a registration Secret beside worker.registration.existingSecret"; exit 1; }
# With networkPolicy off, no NetworkPolicy and no network policy check. Its
# pods are then isolated by nothing, as the operator chose, so kube-linter's
# non-isolated-pod check does not run on this render.
helm lint "$CHART" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" -f scripts/install-test/values-worker-netpol-off.yaml
render netpol-off --kube-version "$KUBE_VERSION" -f "$EXAMPLE" -f scripts/install-test/values-worker-netpol-off.yaml
grep -qF 'kind: NetworkPolicy' "${tmp}/netpol-off.yaml" && { echo "FAIL: networkPolicy.enabled=false still renders a NetworkPolicy"; exit 1; }
has "${tmp}/netpol-off.yaml" 'name: WORKER_JOB_NETWORK_POLICY' 'value: "off"'

echo "--- the values continuo-worker needs, and the ones it refuses"
refuse "worker.executionController.address is empty" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.executionController.address=
refuse 'is not a host and a port' --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.executionController.address=https://workers.example.com/x
refuse 'is not a host and a port' --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.executionController.address=workers.example.com:70000
refuse "the worker needs its registration token and the worker certificate authority" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.registration.token=
refuse "the worker needs its registration token and the worker certificate authority" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.registration.caCert=
refuse "worker.registration.caCert is not a PEM certificate" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.registration.caCert=abc
refuse "worker.registration.existingSecret is set together with worker.registration.token or caCert" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.registration.existingSecret=mine
refuse "worker.logBucket.bucket is empty" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.logBucket.bucket=
refuse "networkPolicy.jobs.destinations is empty" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set-json 'networkPolicy.jobs.destinations=[]'
refuse "lies inside 169.254.0.0/16" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set-json 'networkPolicy.jobs.destinations=[{"cidr":"169.254.169.254/32","ports":[80]}]'
refuse "worker.admissionPolicy.mode is on, and the cluster runs Kubernetes v1.29.0" --kube-version 1.29.0 -f "$EXAMPLE" --set worker.admissionPolicy.mode=on
refuse 'worker.jobServiceAccount.name="worker"' --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.jobServiceAccount.name=worker
refuse 'worker.jobServiceAccount.name="default" names the namespace'"'"'s default ServiceAccount' --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.jobServiceAccount.name=default
refuse 'worker.logBucket.existingSecret="continuo-api-logs" is inside the reserved "continuo-api-" prefix' --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.logBucket.existingSecret=continuo-api-logs
refuse 'is inside the reserved "continuo-api-" prefix' --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set fullnameOverride=continuo-api-x
refuse "/worker/jobTTLMinutes': minimum: got 0, want 1" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.jobTTLMinutes=0
refuse "/worker/kubeClientQPS': minimum: got 0, want 1" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.kubeClientQPS=0
refuse "/worker/kubeClientBurst': maximum: got 2,001, want 2,000" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.kubeClientBurst=2001
refuse 'worker.kubeClientBurst (200) is below worker.kubeClientQPS (300): the burst must be at least the QPS' --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.kubeClientQPS=300
refuse "/worker/jobSizes': additional properties 'seed' not allowed" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.jobSizes.seed.limits.memory=1Gi
refuse "/worker/projectJobSizes/sales/compile/limits/memory': 'lots' does not match" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.projectJobSizes.sales.compile.limits.memory=lots
refuse 'the compile size of project sales requests 512Mi of memory, over its limit of 256Mi' --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.projectJobSizes.sales.compile.limits.memory=256Mi
refuse "/worker/maxJobSize/projects/ml/memory': 'lots' does not match" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.maxJobSize.projects.ml.memory=lots
refuse 'worker.maxJobSize.default sets no cpu' --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.maxJobSize.default.cpu=null
refuse "additional properties 'pki' not allowed" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.pki.existingSecret=x
refuse "additional properties 'postgresql' not allowed" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set postgresql.enabled=false
refuse "/worker/paused': got string, want boolean" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set-string worker.paused=yes
refuse "/worker/files/diskSizeLimit': '0Gi' does not match" --kube-version "$KUBE_VERSION" -f "$EXAMPLE" --set worker.files.diskSizeLimit=0Gi

echo "--- continuo-worker's install notes name the warehouse grant"
# helm template prints no notes, so a copy of the chart, its links followed,
# renders NOTES.txt as a ConfigMap (as lint.sh does for continuo's notes).
notes_chart="${tmp}/notes-chart"
cp -RL "$CHART" "$notes_chart"
{
  printf '{{- define "probe.notes" -}}\n'
  cat "${notes_chart}/templates/NOTES.txt"
  printf '\n{{- end -}}\n'
} > "${notes_chart}/templates/_probe.tpl"
rm "${notes_chart}/templates/NOTES.txt"
printf 'apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: notes-probe\ndata:\n  notes.txt: |\n{{ include "probe.notes" . | indent 4 }}\n' \
  > "${notes_chart}/templates/probe.yaml"
helm template continuo "$notes_chart" --namespace acme --kube-version "$KUBE_VERSION" -f "$EXAMPLE" \
  -f "$SETTINGS" --show-only templates/probe.yaml > "${tmp}/notes.txt"
has "${tmp}/notes.txt" 'workers.continuo.example.com:443' \
  "Let every warehouse and warehouse_verify login create and read tables" 'in every candidate schema' \
  'deploy/WAREHOUSE-LOGINS.md' 'WORKER ADMISSION POLICY LEFT OUT' 'through the proxy of worker.proxy'
grep -qF 'proxy.acme.internal' "${tmp}/notes.txt" && { echo "FAIL: the notes print the proxy's address, which may hold its password"; exit 1; }
helm template continuo "$notes_chart" --namespace acme --kube-version "$KUBE_VERSION" -f "$EXAMPLE" \
  --set-json 'worker.secretRoles={}' --show-only templates/probe.yaml > "${tmp}/notes-no-roles.txt"
has "${tmp}/notes-no-roles.txt" 'worker.secretRoles is empty'

echo "continuo-worker lint OK across ${#renders[@]} topologies."
