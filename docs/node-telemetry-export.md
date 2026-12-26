# Node telemetry export

continuo measures where the time of every attempt of a node goes, and shows it on
its own pages ([where-a-nodes-time-goes.md](where-a-nodes-time-goes.md)). With
node telemetry export, the same numbers also go to your own monitoring tool. The
worker sends them there itself, from the cluster it runs in, as OpenTelemetry
spans. OpenTelemetry is a common format that most monitoring tools read. A span is
one step with a name, a start and an end.

The export is off until you set an address.

This page says:

- [how to turn it on](#turn-it-on)
- [what the worker sends](#what-the-worker-sends), and what it never sends
- [how to use it with Prometheus](#prometheus) and [with Datadog](#datadog)
- [what happens when your receiver is slow or away](#when-your-receiver-is-slow-or-away)
- [what to check when nothing arrives](#when-nothing-arrives)

## Turn it on

You need the address of a receiver that takes OpenTelemetry over HTTP, such as an
OpenTelemetry Collector, a Datadog Agent or your vendor's own address.

1. When the receiver asks for a key, put it in a Kubernetes Secret in the
   namespace of the release. Each key of the Secret is the name of a header, and
   its value is the header's value:

   ```bash
   kubectl create secret generic otel-headers -n continuo \
     --from-literal=Authorization='Bearer <your key>'
   ```

2. Set the address, and the name of the Secret when you made one:

   ```yaml
   worker:
     nodeTelemetryExport:
       endpoint: https://otlp.example.com/otlp
       headersSecret: otel-headers
   ```

3. Run `helm upgrade`. Both charts take the two values: `continuo`, and
   `continuo-worker`, which installs a worker alone.

The next attempt that ends is the first one you receive. The worker's log says
`Node telemetry export is on` when it starts.

**The address.** It starts with `http://` or `https://`. Leave out `/v1/traces`,
which the worker adds. A host is a name or an IPv4 address. The address takes no
user name, no password and no query, because whoever reads the chart's values can
read it. The install stops with a message when the address breaks one of these
rules.

**The headers.** The worker reads the Secret again for each request, so a new
value needs no restart. Kubernetes takes a minute or two to hand a changed
Secret to a pod. The worker does not start when the Secret is missing, is empty,
holds something that is no header or names one header twice, such as
`Authorization` and `authorization`. Its log then names the key but never the
value. The worker or the connection sets some headers itself, so the Secret
cannot hold them: `Content-Type`, `Content-Encoding`, `Content-Length`, `Host`,
`Connection`, `Upgrade`, `Trailer` and `Transfer-Encoding`.

**The network.** The worker opens the connection, so your receiver never connects
to the cluster. Each request has a connection of its own.

- An `https://` address goes through the proxy of `worker.proxy.httpsProxy` when
  you set one. List the address's host in `worker.proxy.noProxy` to reach it
  directly. An `http://` address never goes through that proxy.
- The chart `continuo` blocks incoming connections to every pod of its own
  namespace (`networkPolicy.enabled`). A collector in that namespace therefore
  needs a NetworkPolicy of yours that admits the worker, whose pod has the labels
  `app.kubernetes.io/name: worker` and `app.kubernetes.io/instance: <release>`. A
  collector in another namespace needs none from continuo.
- The worker follows no redirect, so the headers reach the address you set and no
  other.

## What the worker sends

It sends one trace for each attempt of a task of a run, once continuo has stored
how the attempt ended. A trace is a group of spans that belong together. A release
check sends nothing.

A dbt node that took 12.5 seconds looks like this:

```
attempt                    12.5 s
├── continuo lease wait     1.5 s   another run was writing the same table
├── continuo wait           0.1 s
├── Kubernetes wait         0.4 s
├── Kubernetes start        2.3 s
├── dbt start               1.0 s
│   └── SELECT              0.2 s
├── dbt work                6.8 s
│   ├── CREATE              5.5 s
│   └── SELECT              0.3 s
└── continuo end            0.4 s
```

- **The attempt span** has the CPU time, the highest memory, the time spent
  waiting for the warehouse, the number of queries, the pod and the machine.
- **One span for each stage**, in the order they happen. A Python node has
  `Python start` and `Python work` in place of dbt's. An attempt that ended early
  has only the stages it reached. An attempt whose code start is not known has one
  span `runtime` in place of the two. When nobody saw a stage end, continuo's own
  pages say `unknown`. Here its span lasts until the next moment that is known.
- **One span for each query**, with its kind (its first SQL keyword), its rows, its
  place in the order, its table when the runtime names it, and an error status when
  it failed. An attempt that sent many queries has only its slowest ones, at most
  300, and `continuo.query.count` says how many there were.

Every span names the tenant, the project, the node's schema and table, the
schedule, the run, the task, the attempt's number and the release. So you can
filter by any of them. The first attempt of a task has the number 0. All times are
on the worker's clock.

[`pkg/nodetelemetry/spans.yaml`](../pkg/nodetelemetry/spans.yaml) lists every span
and every attribute: its name, its type, its meaning and when it is missing. Read
the entries whose `to` names `tenant`. A name on that list never changes its
meaning. If a meaning has to change, it gets a new name.

**What it never sends**

- No SQL and no message of dbt, Python or the warehouse.
- No line of a log.
- No metrics and no logs in OpenTelemetry's sense, only spans.
- Not whether the attempt succeeded. The run page and `continuo run attempts` say
  that.

continuo keeps no copy of what it sent. Who can read it and how long it stays is
up to your tool.

## Prometheus

Prometheus takes metrics, not spans. An OpenTelemetry Collector between the two
turns the lengths of the spans into metrics, with its connector `span_metrics`.
The connector is in the distribution `opentelemetry-collector-contrib`. These are
the collector's settings, tried with its version 0.167.0:

```yaml
receivers:
  otlp:
    protocols:
      http:
        endpoint: 0.0.0.0:4318

connectors:
  span_metrics:
    dimensions:
      - name: continuo.project.name
      - name: continuo.node.schema
      - name: continuo.node.table
    histogram:
      unit: s
      explicit:
        buckets: [1s, 5s, 15s, 30s, 1m, 2m, 5m, 15m, 1h]

exporters:
  prometheus:
    endpoint: 0.0.0.0:8889

service:
  pipelines:
    traces:
      receivers: [otlp]
      exporters: [span_metrics]
    metrics:
      receivers: [span_metrics]
      exporters: [prometheus]
```

Set `worker.nodeTelemetryExport.endpoint` to the collector, such as
`http://otel-collector.monitoring.svc:4318`, and let Prometheus read port 8889 of
the collector. You then have `traces_span_metrics_duration_seconds` for each span
name and each node. For example, this is the average time each node waited for
Kubernetes in the last day:

```promql
  sum by (continuo_node_table) (increase(traces_span_metrics_duration_seconds_sum{span_name="Kubernetes wait"}[1d]))
/ sum by (continuo_node_table) (increase(traces_span_metrics_duration_seconds_count{span_name="Kubernetes wait"}[1d]))
```

Do not make a dimension of the run, the task or the pod. Each has a new value every
time, so Prometheus would keep a new series for every attempt.

The metrics of continuo's own components are another thing. Prometheus reads those
from the components themselves ([OBSERVABILITY.md](../deploy/OBSERVABILITY.md)).

## Datadog

The Datadog Agent takes the spans directly, with no collector between. Turn on its
OpenTelemetry port for HTTP (`datadog.otlp.receiver.protocols.http.enabled: true`
in its Helm chart, port 4318 by default) and set the Agent's address as
`worker.nodeTelemetryExport.endpoint`. The Agent holds the Datadog key, so the
worker needs no header. Datadog's guide is
[OTLP Ingestion by the Datadog Agent](https://docs.datadoghq.com/opentelemetry/setup/otlp_ingest_in_the_agent/).

The spans arrive under the service `continuo`.

## When your receiver is slow or away

Your nodes are not affected. The worker puts the spans of an ended attempt in a
queue in its memory and goes on. Sending happens beside its other work.

- **The receiver does not answer, or answers 429, 502, 503 or 504.** The worker
  tries again, first after a second, then less and less often. After 5 minutes it
  drops that request's spans and goes on with the next.
- **The receiver asks to wait**, with the header `Retry-After`. The worker sends
  nothing until then, for an hour at most.
- **The receiver answers with another error**, such as 401. The worker drops the
  spans of that request, because a second try would get the same answer.
- **The queue is full.** It holds 10,000 spans. The spans of further attempts are
  dropped until there is room.
- **The worker stops.** It has 5 seconds to send what is in the queue. What it
  cannot send in that time is lost, and so is the queue of a worker that is killed.

The worker counts what it sent and what it dropped, on its own metrics port:

- `continuo_worker_node_telemetry_export_spans_sent_total`
- `continuo_worker_node_telemetry_export_spans_dropped_total`, with the `reason`
  `queue_full`, `refused`, `gave_up` or `stopping`

Its log says why it dropped spans, at most once a minute for each reason.

When an answer of your receiver gets lost, the worker sends the same spans again. A
worker that restarts just after an attempt ended can do so too. The spans have the same trace ID and span IDs as the first time, so most tools show them
once. The metrics of a collector count them twice.

## When nothing arrives

| What you see | What it means |
|---|---|
| The worker's log does not say `Node telemetry export is on` | No address is set for this worker. |
| The worker's pod stays in `ContainerCreating` | The Secret of `headersSecret` is not in the release's namespace. |
| `…_spans_dropped_total{reason="refused"}` grows | The receiver answered with an error. The worker's log has the status: 401 and 403 are about the key, 404 about the address, and 415 means that the receiver takes no binary protobuf. |
| `…_spans_dropped_total{reason="gave_up"}` grows | The worker cannot reach the receiver, or the receiver is overloaded. Look at the address, the proxy and the network policies. |
| `…_spans_sent_total` grows, and the tool shows nothing | The receiver took the spans. Look in your tool for the service `continuo`. |

An attempt has no trace when it never reached the worker, or when the worker
restarted just after it ended.
