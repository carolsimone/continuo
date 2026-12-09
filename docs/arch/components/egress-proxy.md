# egress-proxy
One sentence per line, so git merges edits to different sentences.

## Purpose

`egress-proxy` is the forward proxy that `agent-chat` and `agent-remediation` reach the outside world through.
It admits a connection only to a host name and port on its allowlist, so a model that decides what happens next cannot talk to an address nobody listed.

It is responsible for:
- accepting `CONNECT host:port` tunnels (HTTPS) and absolute-form `GET|POST|... http://host:port/path` requests (plain HTTP) on one listener
- checking the target against the allowlist, resolving the name once, classifying every resolved address, and connecting only to the addresses it checked
- bounding its own resource use: a cap on concurrent tunnels and forwarded requests, a no-progress timeout on both, a request-header timeout, and a dial timeout
- logging every refusal and counting every decision as Prometheus series

It does not authenticate callers, inspect traffic, hold API keys, follow redirects, chain to another proxy, or cache anything.
It carries bytes for the destinations the allowlist names and refuses the rest.

**Runtime**: Go component, no database, no Redis, no S3, no Kubernetes API, no gRPC.
Proxy listener on port 3128 (`EGRESS_PROXY_LISTEN_PORT`), HTTP health on port 8093 (`EGRESS_PROXY_HEALTH_PORT`: `/health`, `/ready`, `/livez`), Prometheus on `METRICS_PORT` (default 9464).
The docker-compose stack and the Helm chart both run it, and both route `agent-chat` and `agent-remediation` through it (`HTTP_PROXY` and `HTTPS_PROXY` point at `http://egress-proxy:3128`).

## Package Structure

| Layer | Package | Contents |
|---|---|---|
| Domain | `egress-proxy/domain/allowlist` | `Entry` (host, port, `AllowPrivate`), `Allowlist` (`New`, `Match`, `Len`), `Normalize`. Exact entries beat wildcard entries; the longest `*.suffix` wins among wildcards. Standard library only. |
| Domain | `egress-proxy/domain/addressclass` | `Class` (`Public`, `Private`, `Loopback`, `Unspecified`, `Metadata`, `LinkLocal`) and `Of(netip.Addr)`. Standard library only. |
| Application ports | `egress-proxy/service/ports` | `Resolver`, `Dialer`, `Observer` |
| Use case | `egress-proxy/service/authorize` | `Authorizer` (`Allowed`, `Authorize`, `Connect`), the `Denied` error and its `Reason` values, `ErrDial` |
| Concrete implementations | `egress-proxy/adapters/httpproxy` | the listener, the `CONNECT` tunnel relay, the plain-HTTP forwarder, the shared slot cap and idle timer, shutdown |
| Concrete implementations | `egress-proxy/adapters/allowlistfile` | `Load`: reads and validates the allowlist YAML file |
| Concrete implementations | `egress-proxy/adapters/metrics` | the Prometheus `Observer` |
| Concrete implementations | `egress-proxy/adapters/http` | the health server (`Listen`, `Start`, `Shutdown`) |
| Wiring | `egress-proxy/main.go` | configuration, the closed reason list, shutdown order |

`domain/*` imports only the standard library, `service/*` imports no `adapters/*` package, and no package names a stream or consumer group.
The component has no `config.ComponentName`: it runs no stream consumer.

## Request Flow

For every request the proxy decides in this order, and the first failing step ends the request:

1. **Parse.**
   A `CONNECT` target is read from the request's authority form; a path-form target, a missing port, and a port outside 1-65535 answer `400` (`bad_request`).
   An absolute-form request must use the `http` scheme; any other request, and any request carrying an `Upgrade` header, answers `405` (`unsupported`).
   A target whose host is an IP address literal is refused as `not_allowed`, because allowlist entries name hosts.
2. **Name check.**
   The host, with ASCII case folded and one trailing dot removed, must match an entry's host and the request's port must equal that entry's port.
   `*.example.com` matches any name below `example.com`, not `example.com` itself.
   A name with a non-ASCII byte matches nothing.
   No match answers `403` (`not_allowed`) and no lookup happens.
3. **Capacity.**
   The request takes a slot from a pool of `EGRESS_MAX_TUNNELS`, shared by tunnels and forwarded requests.
   A full pool answers `503` (`capacity`).
4. **Lookup.**
   The name is resolved once, A and AAAA.
   A failure, an empty answer, or an invalid address answers `502` (`resolve_failed`).
5. **Address check.**
   Each resolved address is unwrapped (zone dropped, IPv4-mapped IPv6 to IPv4, the NAT64 prefix `64:ff9b::/96` to the embedded IPv4) and classified.
   Loopback, unspecified, link-local and cloud-metadata addresses are always refused, whatever the entry says (`private_address` or `metadata`, `403`).
   A private address is refused unless the entry allows private addresses.
   Every address must pass; one bad address in a mixed answer refuses the request before anything is dialed.
6. **Connect.**
   The proxy dials the checked addresses in order, with no second lookup.
   A failure answers `502` (`dial_failed`).
7. **Relay.**
   A tunnel answers `200 Connection established` only after the dial succeeded, then forwards the bytes the client sent behind the `CONNECT` request, then copies in both directions.
   A forwarded request goes through a reverse proxy whose transport dials only through `Authorizer.Connect`.

Responses to the client carry only `egress-proxy: <reason>`.
Resolved addresses appear in the log, never in a response.

### Address classes

| Class | Ranges | Outcome |
|---|---|---|
| `Metadata` | `169.254.169.254`, `100.100.100.200`, `168.63.129.16`, `fd20:ce::254`, `fd00:ec2::/32` | always refused (`metadata`) |
| `Unspecified` | `0.0.0.0`, `::`, an invalid address | always refused (`private_address`) |
| `Loopback` | `127.0.0.0/8`, `::1` | always refused (`private_address`) |
| `LinkLocal` | `169.254.0.0/16`, `fe80::/10` | always refused (`private_address`) |
| `Private` | `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10`, `172.16.0.0/12`, `192.0.0.0/24`, `192.168.0.0/16`, `198.18.0.0/15`, `224.0.0.0/4`, `240.0.0.0/4`, `fc00::/7`, `fec0::/10`, `ff00::/8`, `::/96`, `2002::/16`, `2001::/32`, `64:ff9b:1::/48` | refused unless the entry sets `allowPrivate` (`private_address`) |
| `Public` | everything else | allowed |

## Allowlist file

`EGRESS_ALLOWLIST_PATH` names a YAML file, mounted at `/etc/egress-proxy/allowlist.yaml` in compose and in the chart:

```yaml
entries:
  - host: api.anthropic.com
    port: 443
  - host: gpu-box.internal
    port: 8000
    allowPrivate: true
```

The file is read once at startup.
The proxy refuses to start on an unknown field, a second YAML document, an empty file, no entries, a port outside 1-65535, an IP address as a host, a bare `*`, a wildcard anywhere but the first label or with fewer than two labels after it, a label that is not 1-63 letters, digits and inner hyphens, a name over 253 bytes, a non-ASCII name, or a name whose last label is all digits or `0x` plus hex digits.
Two entries for one host and port merge, and `allowPrivate` is true if either sets it.

### How the chart builds it

`templates/egress-proxy/configmap.yaml` renders the file from:

| Source | Entries | `allowPrivate` |
|---|---|---|
| `llm.baseUrl` empty, `llm.provider: anthropic` | `api.anthropic.com:443` | false |
| `llm.baseUrl` empty, `llm.provider: openai` | `api.openai.com:443` | false |
| `llm.baseUrl` set | its host and port (443 for `https`, 80 for `http` when it names none) | true |
| agent-remediation's `GITHUB_BASE_URL` is `https://api.github.com` (or unset) | `api.github.com:443`, `codeload.github.com:443` | false |
| any other `GITHUB_BASE_URL` | its host and port, and `codeload.<host>` on the same port | true |
| `minio.enabled: false` | host and port of `s3.endpointUrl` | true |
| `egress.allowedDomains` | as written | false |
| `egress.privateDomains` | as written | true |

A URL whose host is an IP address is left out: the proxy admits names only, so the chart makes that address a direct destination.
A URL whose host the proxy would refuse as a name (an underscore, no host, a port outside 1-65535) fails the render naming the setting.
`egress.*Domains` entries are validated as written and fail the render when invalid.
The Deployment, Service and ConfigMap render only when `egress.enabled` is not false and the list has at least one entry.
The Deployment carries a digest of the ConfigMap, so a change to the list rolls the proxy.

### Agent environment and network policies (chart)

While the proxy renders, the chart sets `HTTP_PROXY` and `HTTPS_PROXY` (`http://egress-proxy:3128`) and `NO_PROXY` on `agent-chat` and `agent-remediation`.
A `components` entry for either agent that sets those variables, `LLM_BASE_URL`, `S3_ENDPOINT_URL` or a literal `LLM_PROVIDER` fails the render while `egress.enabled` is true, through `env` or `secretEnv`; `GITHUB_BASE_URL` is read from `env` only and fails through `secretEnv`.

`NO_PROXY` lists `localhost`, `127.0.0.1` and `::1`; the release's own Services in every form and on every port; every other in-cluster address the agents are given (the `global.*GrpcAddr` values and the addresses and URLs in their `env`) as `host:port`, left out only when the allowlist admits that host and port with private addresses allowed; and every direct destination.
An address written `<name>.<namespace>` without `.svc` is not treated as in-cluster and goes through the proxy.

Direct destinations are `egress.directDestinations`, every IP address the agents are given (a URL host, a host:port, a `global.*GrpcAddr`), and an external Postgres or Redis host that is a public IP address.
Loopback and listen addresses need no rule; link-local and cloud-metadata addresses, malformed addresses and ports outside 1-65535 fail the render.

With `networkPolicy.enabled` and `egress.enabled` the chart renders:

| Policy | Selects | Allows |
|---|---|---|
| `agents-egress` | `agent-chat`, `agent-remediation` | DNS (port 53) to any namespace and `169.254.0.0/16`; every port to the pods of the release namespace; per other namespace, the ports of the in-cluster addresses the agents are given there; an external Postgres or Redis port to the private ranges and to pods of any namespace; each direct destination on its ports. Always rendered while egress is on. |
| `egress-proxy-egress` | `egress-proxy` | DNS; the allowlisted ports to public addresses (private, loopback, link-local and metadata ranges excluded); the ports of `allowPrivate` entries to the private ranges and pods of any namespace. Rendered only while the proxy renders. |
| `allow-egress-proxy` | `egress-proxy` | ingress on port 3128 from the two agents. Rendered only while the proxy renders. |

A NetworkPolicy port is matched after Service address translation, so a rule for an address reached through a Service uses the pod's port.
With `networkPolicy.enabled` false the agents use the proxy but nothing stops a direct connection.

## Timeouts and limits

| Limit | Value |
|---|---|
| Request line and headers | 10 s |
| Dial | 10 s per address |
| No progress on a tunnel or a forwarded request (either direction) | `EGRESS_TUNNEL_IDLE_TIMEOUT`, default 10 minutes; a forwarded request cut before its reply headers answers `504` (`upstream_error`) and one cut later is aborted |
| Overall duration | none; a model reply may stream for minutes |
| Read of an unread request body when a request is refused | the header timeout (10 s); the refusal is answered at once with `Connection: close`, so a client that promises a body and never sends it holds its socket for at most that long |
| Concurrent tunnels and forwarded requests | `EGRESS_MAX_TUNNELS`, default 1024 |

A client that sends a clean end-of-stream still receives the destination's reply (half-close).
A client reset, a read or write error, an idle expiry and a shutdown close both sides at once.

## Observability

Series (see `docs/arch/metrics.md`): `continuo_egress_requests_total{decision,reason}`, `continuo_egress_bytes_total{direction}`, `continuo_egress_active_tunnels`.
Every `decision` x `reason` pair and both directions are exported at 0 from startup.
No series is labelled by host: refused hosts are unbounded, and the log names them.

Logs are JSON on stdout.
Every refusal is one `WARN egress denied` line with `host`, `port`, `client` (remote address), `method`, `reason` and `detail` (which may hold resolved addresses).
Each completed tunnel is an `INFO tunnel closed` line, each forwarded request an `INFO request forwarded` line, with duration and byte counts.
A request abandoned because its client left or the proxy is shutting down is an `INFO request cancelled` line and is not counted as a decision.

Requests that `net/http` rejects before the handler runs (a malformed request line, duplicate `Host` headers, an invalid authority such as `CONNECT host:+443`) answer `400`, tunnel nothing, and appear in neither the metrics nor the `egress denied` log.

## Decisions

| Decision | Behaviour | Reason |
|---|---|---|
| Names, not addresses | An IP literal target is refused; an IP literal entry is invalid. | The check is a host-name allowlist; a destination reached by address is configured as a direct destination instead. |
| Resolve once, connect to what was checked | `Connect` dials the addresses `Authorize` returned. | A name cannot change address between the check and the connection. |
| One bad address refuses the request | Every resolved address is classified before the first dial. | A name that answers one public and one private address is not partly trusted. |
| Link-local and metadata never reachable | No entry setting changes it. | Cloud credential services answer on those addresses. |
| Shared cap and idle bound | Tunnels and forwarded requests draw from one pool and share the no-progress rule. | A hung plain-HTTP destination cannot hold slots forever. |
| No redirects, no chaining | The forwarder returns a redirect to the client untouched and never reads `HTTP_PROXY`. | A redirect target is checked only when the client asks for it. |
| Upgrades refused | A request with `Upgrade` answers `405`; a `101` reply from a destination is refused. | A protocol switch would open an uncapped tunnel the proxy does not count. |

## Lifecycle

Startup: configuration is read and validated, the allowlist is loaded (any problem exits 1 before anything binds), then the health, metrics and proxy listeners bind (a taken port exits 1), and readiness turns true only when the proxy listens.
Shutdown, on SIGTERM: the proxy stops accepting, waits for tunnels and forwarded requests until `SHUTDOWN_GRACE` ends, then cancels request contexts and closes what is still open; the metrics and health servers stop after it.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `EGRESS_ALLOWLIST_PATH` | required | the allowlist YAML file |
| `EGRESS_PROXY_LISTEN_PORT` | `3128` | proxy listener |
| `EGRESS_PROXY_HEALTH_PORT` | `8093` | health probes |
| `METRICS_PORT` | `9464` | Prometheus |
| `EGRESS_MAX_TUNNELS` | `1024` | concurrent tunnels and forwarded requests; a value that is not a whole number stops startup, and so does one below 1 |
| `EGRESS_TUNNEL_IDLE_TIMEOUT` | `10m` | no-progress timeout for a tunnel or a forwarded request; a value that is not a Go duration, or is not positive, stops startup |
| `SHUTDOWN_GRACE` | `15s` | graceful-shutdown budget |
| `LOG_LEVEL` | `info` | log level: `debug`, `info`, `warn`/`warning` or `error`, any case; any other value stops startup |

The chart sets `EGRESS_MAX_TUNNELS` from `egress.proxy.maxTunnels` and sizes the pods from `egress.proxy.replicas` and `egress.proxy.resources`; the proxy and health ports are fixed in the Deployment.
