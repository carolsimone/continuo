# `egress-proxy`
One sentence per line, so git merges edits to different sentences.

`egress-proxy` — forward proxy for the outbound traffic of agent-chat and agent-remediation: docker-compose and the Helm chart (`egress.enabled`; the chart only while its allowlist is not empty) point both at it through `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY`, and the chart's egress NetworkPolicies drop every other outbound connection of the two.
Admits a `CONNECT` tunnel or an absolute-form plain-HTTP request only to a host and port on its allowlist (a YAML file the chart renders from `llm.*`, agent-remediation's `GITHUB_BASE_URL`, `s3.endpointUrl` and `egress.*`), resolves the name itself, and connects only to the addresses it checked: loopback, unspecified, link-local and cloud-metadata addresses are always refused, and a private address is refused unless the entry sets `allowPrivate`.
Counts every decision in `continuo_egress_requests_total`.

## Ports

`main` binds every port the component listens on before its first outgoing connection, and serves each one once what it serves exists (`docs/arch/04-component-ownership.md`, "Port Binding Convention").
