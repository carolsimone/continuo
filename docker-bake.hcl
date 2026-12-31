# Every image of the local stack, built with `docker buildx bake` on top of
# docker-compose.yml, whose build services bake reads as targets of the same
# name. scripts/lib/stack-images.sh runs it; scripts/check-stack-images.sh
# (make guards) holds this file to docker-compose.yml and to the images
# .github/workflows/deploy.yml publishes.
#
# Groups:
#   - provision: the images tests/e2e/provision-k8s-test-env.sh loads into
#     kind and pushes to the local registry.
#   - e2e: every image the running stack and its e2e suite use. ci-sharded's
#     images job builds and pushes it once per run; each e2e shard pulls it
#     (stack_build_images in scripts/lib/stack-images.sh).
#   - chart: the images of e2e that the chart deploy/continuo names, one for
#     each image .github/workflows/deploy.yml publishes. ci-sharded's install
#     job installs the chart on them (scripts/install-test/load-chart-images.sh).
#   - stack: e2e and the base images the others build on. scripts/setup.sh
#     builds and loads it.
#   - container-tests: the test images of the two services of docker-compose.yml's
#     profile of that name, which only `make test-containers` runs. ci-sharded's
#     images job builds and pushes it too, and the first e2e shard, the one that
#     runs those tests, pulls it.
#
# An image built on another target names it as a build context
# (`contexts = { continuo-base = "target:continuo-base" }`), so a
# `FROM continuo-base:latest` builds that target in the same run instead of
# looking the tag up in an image store or a registry.

# compose's project name; scripts/lib/stack-images.sh sets it. A build service
# with no image of its own is tagged <project>-<service> locally, as compose
# names it.
variable "STACK_PROJECT" {
  default = "continuo"
}

# When set, every image is tagged <STACK_REGISTRY>:<target>-<STACK_TAG>
# instead of its local name: ci-sharded's images job pushes these tags.
variable "STACK_REGISTRY" {
  default = ""
}

variable "STACK_TAG" {
  default = ""
}

# When set, every target reads and writes a registry cache at
# <STACK_CACHE>:<target>.
variable "STACK_CACHE" {
  default = ""
}

# The local tag of the dbt project images (service-1, service-2, service-3),
# which scripts/setup.sh pushes to the local registry.
variable "STACK_DBT_TAG" {
  default = "e2e-local"
}

function "tags" {
  params = [name, local]
  result = STACK_REGISTRY == "" ? [local] : ["${STACK_REGISTRY}:${name}-${STACK_TAG}"]
}

function "cache_from" {
  params = [name]
  result = STACK_CACHE == "" ? [] : ["type=registry,ref=${STACK_CACHE}:${name}"]
}

# The cache only makes the next build faster, so an export the registry refuses
# is an ERROR line of the build log and not a failed build (ignore-error). An
# image that cannot be pushed still fails it.
function "cache_to" {
  params = [name]
  result = STACK_CACHE == "" ? [] : ["type=registry,ref=${STACK_CACHE}:${name},mode=max,ignore-error=true"]
}

# In the registry, each image is labelled with the run that pushed it, so no
# two runs push the same image version and scripts/ci-expire-images.sh can
# expire a run's images by age without touching a newer run's.
target "_run-label" {
  labels = STACK_REGISTRY == "" ? {} : { "org.continuo.ci-run" = STACK_TAG }
}

group "stack" {
  targets = ["continuo-base", "dbt-base", "e2e"]
}

# The images tests/e2e/provision-k8s-test-env.sh loads into kind and pushes
# to the local registry.
group "provision" {
  targets = [
    "worker-prod",
    "s3-sidecar",
    "continuo-dbt",
    "e2e-py-probe",
    "e2e-py-mismatch",
    "e2e-named-user",
    "e2e-seed-defects",
    "e2e-seed-own-load",
    "dbt-service-1",
    "dbt-service-2",
    "dbt-service-3",
  ]
}

# The images deploy.yml publishes, each built from the Dockerfile and folder
# deploy.yml builds it from. stack_chart_target in scripts/lib/stack-images.sh
# names the target of each published image.
group "chart" {
  targets = [
    "agent-chat",
    "agent-remediation",
    "catalog",
    "continuo-dbt",
    "dead-letter-controller",
    "egress-proxy",
    "execution-controller",
    "migrations",
    "release-controller",
    "remediation",
    "run-controller",
    "s3-sidecar",
    "topology-controller",
    "ui",
    "worker-prod",
  ]
}

group "container-tests" {
  targets = ["agent-remediation-tests", "topology-controller-tests"]
}

group "e2e" {
  targets = [
    # The build services of docker-compose.yml, each component from its
    # Dockerfile.prod, and the container the suite runs in.
    "agent-chat",
    "agent-remediation",
    "catalog",
    "dbt-compile-and-load",
    "dead-letter-controller",
    "e2e-runner",
    "egress-proxy",
    "execution-controller",
    "migrations",
    "release-controller",
    "remediation",
    "run-controller",
    "streams-init",
    "stub-github",
    "stub-llm",
    "stub-otlp",
    "topology-controller",
    "ui",
    "worker-proxy",
    # The images a Job or the kind cluster runs.
    "s3-sidecar",
    "continuo-dbt",
    "worker-prod",
    "e2e-named-user",
    "e2e-py-probe",
    "e2e-py-mismatch",
    "e2e-seed-defects",
    "e2e-seed-own-load",
    "dbt-service-1",
    "dbt-service-2",
    "dbt-service-3",
  ]
}

# ── Base images ──────────────────────────────────────────────────────────────

target "continuo-base" {
  inherits   = ["_run-label"]
  context    = "."
  dockerfile = "Dockerfile.base"
  tags       = tags("continuo-base", "continuo-base:latest")
  cache-from = cache_from("continuo-base")
  cache-to   = cache_to("continuo-base")
}

target "dbt-base" {
  inherits   = ["_run-label"]
  context    = "dbt/base"
  tags       = tags("dbt-base", "dbt-base:latest")
  cache-from = cache_from("dbt-base")
  cache-to   = cache_to("dbt-base")
}

# The images built FROM continuo-base:latest: the Go components, whose
# Dockerfile.prod takes it as BASE_IMAGE from docker-compose.yml's build args,
# the e2e runner and agent-remediation's test image.
target "_on-continuo-base" {
  inherits = ["_run-label"]
  contexts = { continuo-base = "target:continuo-base" }
}

# ── The build services of docker-compose.yml ─────────────────────────────────

target "agent-chat" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("agent-chat", "${STACK_PROJECT}-agent-chat")
  cache-from = cache_from("agent-chat")
  cache-to   = cache_to("agent-chat")
}

target "agent-remediation" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("agent-remediation", "${STACK_PROJECT}-agent-remediation")
  cache-from = cache_from("agent-remediation")
  cache-to   = cache_to("agent-remediation")
}

# The image of agent-remediation's packaging tests, not of the component.
target "agent-remediation-tests" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("agent-remediation-tests", "${STACK_PROJECT}-agent-remediation-tests")
  cache-from = cache_from("agent-remediation-tests")
  cache-to   = cache_to("agent-remediation-tests")
}

target "catalog" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("catalog", "${STACK_PROJECT}-catalog")
  cache-from = cache_from("catalog")
  cache-to   = cache_to("catalog")
}

# Copies continuo's s3-sidecar scripts and continuo-dbt onto dbt-base.
target "dbt-compile-and-load" {
  inherits   = ["_run-label"]
  contexts = {
    s3-sidecar   = "target:s3-sidecar"
    continuo-dbt = "target:continuo-dbt"
    dbt-base     = "target:dbt-base"
  }
  tags       = tags("dbt-compile-and-load", "${STACK_PROJECT}-dbt-compile-and-load")
  cache-from = cache_from("dbt-compile-and-load")
  cache-to   = cache_to("dbt-compile-and-load")
}

target "dead-letter-controller" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("dead-letter-controller", "${STACK_PROJECT}-dead-letter-controller")
  cache-from = cache_from("dead-letter-controller")
  cache-to   = cache_to("dead-letter-controller")
}

# The container the e2e suite runs in (tests/e2e/Dockerfile).
target "e2e-runner" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("e2e-runner", "${STACK_PROJECT}-e2e-runner")
  cache-from = cache_from("e2e-runner")
  cache-to   = cache_to("e2e-runner")
}

target "egress-proxy" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("egress-proxy", "${STACK_PROJECT}-egress-proxy")
  cache-from = cache_from("egress-proxy")
  cache-to   = cache_to("egress-proxy")
}

# docker-compose.yml names this image, for execution-controller and
# execution-controller-2, its second instance.
target "execution-controller" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("execution-controller", "continuo-execution-controller:latest")
  cache-from = cache_from("execution-controller")
  cache-to   = cache_to("execution-controller")
}

target "migrations" {
  inherits   = ["_run-label"]
  tags       = tags("migrations", "${STACK_PROJECT}-migrations")
  cache-from = cache_from("migrations")
  cache-to   = cache_to("migrations")
}

target "release-controller" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("release-controller", "${STACK_PROJECT}-release-controller")
  cache-from = cache_from("release-controller")
  cache-to   = cache_to("release-controller")
}

target "remediation" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("remediation", "${STACK_PROJECT}-remediation")
  cache-from = cache_from("remediation")
  cache-to   = cache_to("remediation")
}

target "run-controller" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("run-controller", "${STACK_PROJECT}-run-controller")
  cache-from = cache_from("run-controller")
  cache-to   = cache_to("run-controller")
}

target "streams-init" {
  inherits   = ["_on-continuo-base"]
  tags       = tags("streams-init", "${STACK_PROJECT}-streams-init")
  cache-from = cache_from("streams-init")
  cache-to   = cache_to("streams-init")
}

target "stub-github" {
  inherits   = ["_run-label"]
  tags       = tags("stub-github", "${STACK_PROJECT}-stub-github")
  cache-from = cache_from("stub-github")
  cache-to   = cache_to("stub-github")
}

target "stub-llm" {
  inherits   = ["_run-label"]
  tags       = tags("stub-llm", "${STACK_PROJECT}-stub-llm")
  cache-from = cache_from("stub-llm")
  cache-to   = cache_to("stub-llm")
}

target "stub-otlp" {
  inherits   = ["_run-label"]
  tags       = tags("stub-otlp", "${STACK_PROJECT}-stub-otlp")
  cache-from = cache_from("stub-otlp")
  cache-to   = cache_to("stub-otlp")
}

target "topology-controller" {
  inherits   = ["_run-label"]
  tags       = tags("topology-controller", "${STACK_PROJECT}-topology-controller")
  cache-from = cache_from("topology-controller")
  cache-to   = cache_to("topology-controller")
}

# The image of topology-controller's tests, not of the component.
target "topology-controller-tests" {
  inherits   = ["_run-label"]
  tags       = tags("topology-controller-tests", "${STACK_PROJECT}-topology-controller-tests")
  cache-from = cache_from("topology-controller-tests")
  cache-to   = cache_to("topology-controller-tests")
}

target "ui" {
  inherits   = ["_run-label"]
  tags       = tags("ui", "${STACK_PROJECT}-ui")
  cache-from = cache_from("ui")
  cache-to   = cache_to("ui")
}

# The forward proxy between the worker in kind and execution-controller
# (tests/e2e/worker-proxy): one port tunnels, one inspects.
target "worker-proxy" {
  inherits   = ["_run-label"]
  context    = "tests/e2e/worker-proxy"
  tags       = tags("worker-proxy", "continuo-worker-proxy:latest")
  cache-from = cache_from("worker-proxy")
  cache-to   = cache_to("worker-proxy")
}

# ── The images a Job or the kind cluster runs ────────────────────────────────

# A Job's sidecar; scripts/setup.sh pushes it to the local registry.
target "s3-sidecar" {
  inherits   = ["_run-label"]
  context    = "s3-sidecar"
  tags       = tags("s3-sidecar", "s3-sidecar:latest")
  cache-from = cache_from("s3-sidecar")
  cache-to   = cache_to("s3-sidecar")
}

# The program a dbt Job's setup step copies into the pod; scripts/setup.sh
# pushes it to the local registry.
target "continuo-dbt" {
  inherits   = ["_on-continuo-base"]
  context    = "."
  dockerfile = "execution-controller/Dockerfile.continuo-dbt"
  args       = { BASE_IMAGE = "continuo-base:latest" }
  tags       = tags("continuo-dbt", "continuo-dbt:latest")
  cache-from = cache_from("continuo-dbt")
  cache-to   = cache_to("continuo-dbt")
}

# The worker the e2e suite runs in kind: its prod image (a static binary on
# alpine), as a customer's cluster runs it.
target "worker-prod" {
  inherits   = ["_on-continuo-base"]
  context    = "."
  dockerfile = "worker/Dockerfile.prod"
  args       = { BASE_IMAGE = "continuo-base:latest" }
  tags       = tags("worker-prod", "continuo-worker:latest")
  cache-from = cache_from("worker-prod")
  cache-to   = cache_to("worker-prod")
}

# A dbt image that runs as a named user, built on continuo-dbt.
target "e2e-named-user" {
  inherits   = ["_run-label"]
  context    = "tests/e2e/fixtures/named-user"
  contexts   = { continuo-dbt = "target:continuo-dbt" }
  tags       = tags("e2e-named-user", "continuo-e2e-named-user:latest")
  cache-from = cache_from("e2e-named-user")
  cache-to   = cache_to("e2e-named-user")
}

# The python e2e fixture: the published runtime base plus a project's
# contracts and scripts. The Dockerfile has two targets, one image each.
target "e2e-py-probe" {
  inherits   = ["_run-label"]
  context    = "tests/e2e/fixtures/py-probe"
  target     = "probe"
  tags       = tags("e2e-py-probe", "continuo-e2e-py-probe:latest")
  cache-from = cache_from("e2e-py-probe")
  cache-to   = cache_to("e2e-py-probe")
}

target "e2e-py-mismatch" {
  inherits   = ["_run-label"]
  context    = "tests/e2e/fixtures/py-probe"
  target     = "mismatch"
  tags       = tags("e2e-py-mismatch", "continuo-e2e-py-probe:mismatch")
  cache-from = cache_from("e2e-py-mismatch")
  cache-to   = cache_to("e2e-py-mismatch")
}

# The seed check e2e fixture: service-1's project with seeds a release check's
# seed check judges, built on service-1's image. The Dockerfile has two
# targets, one image each, which the e2e releases as service-1.
target "e2e-seed-defects" {
  inherits   = ["_run-label"]
  context    = "tests/e2e/fixtures/seed-check"
  contexts   = { project = "target:dbt-service-1" }
  target     = "defects"
  tags       = tags("e2e-seed-defects", "service-1:seed-defects")
  cache-from = cache_from("e2e-seed-defects")
  cache-to   = cache_to("e2e-seed-defects")
}

target "e2e-seed-own-load" {
  inherits   = ["_run-label"]
  context    = "tests/e2e/fixtures/seed-check"
  contexts   = { project = "target:dbt-service-1" }
  target     = "own-load"
  tags       = tags("e2e-seed-own-load", "service-1:seed-own-load")
  cache-from = cache_from("e2e-seed-own-load")
  cache-to   = cache_to("e2e-seed-own-load")
}

# The dbt project images, which scripts/setup.sh pushes to the local registry
# under STACK_DBT_TAG.
target "_dbt-project" {
  inherits   = ["_run-label"]
  dockerfile = "Dockerfile.local"
  contexts   = { dbt-base = "target:dbt-base" }
}

target "dbt-service-1" {
  inherits   = ["_dbt-project"]
  context    = "dbt/projects/service-1"
  tags       = tags("dbt-service-1", "service-1:${STACK_DBT_TAG}")
  cache-from = cache_from("dbt-service-1")
  cache-to   = cache_to("dbt-service-1")
}

target "dbt-service-2" {
  inherits   = ["_dbt-project"]
  context    = "dbt/projects/service-2"
  tags       = tags("dbt-service-2", "service-2:${STACK_DBT_TAG}")
  cache-from = cache_from("dbt-service-2")
  cache-to   = cache_to("dbt-service-2")
}

target "dbt-service-3" {
  inherits   = ["_dbt-project"]
  context    = "dbt/projects/service-3"
  tags       = tags("dbt-service-3", "service-3:${STACK_DBT_TAG}")
  cache-from = cache_from("dbt-service-3")
  cache-to   = cache_to("dbt-service-3")
}
