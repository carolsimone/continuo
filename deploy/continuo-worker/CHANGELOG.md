# Changelog

All notable changes to the `continuo-worker` Helm chart (`deploy/continuo-worker/`) are
documented here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Each release publishes this chart with the same version as the chart `continuo`, whose
worker it installs alone. Its `version` follows semver against its own values contract —
see the "Helm chart versioning" section of the repository's `AGENTS.md`. A change to the
library chart both charts render the worker from (`deploy/continuo/charts/continuo-lib`)
is named here and in `deploy/continuo/CHANGELOG.md`.

## [Unreleased]

### Added

- The chart `continuo-worker`: continuo's worker alone, for the cluster where a customer's data lives. It connects out to an existing control plane (`worker.executionController.address`, `serverName`), registers with the tenant's token and the worker certificate authority (`worker.registration.token` and `caCert`, or `existingSecret`), and installs the same worker, Job network policy and admission policy as the chart `continuo`, from the library chart `continuo-lib`: the Deployment `worker`, its Service, ServiceAccount, Role and RoleBinding, its identity and registration Secrets, its policy, settings and config ConfigMaps, the Job ServiceAccount (`worker.jobServiceAccount`), the two NetworkPolicies of the Job network (`networkPolicy.jobs.destinations`, required while `networkPolicy.enabled`), the NetworkPolicy that admits the metrics scrapers of `metrics.scrapeNamespaceSelector` to the worker and, on Kubernetes 1.30 or later, the admission policy (`worker.admissionPolicy.mode`). Every value it shares with the chart `continuo` holds the same schema and default there. The render fails, naming the value, without an address, a registration, a logs bucket (`worker.logBucket.bucket`) or a Job destination. The install notes name the warehouse grant every project's logins need. `values.example.yaml` holds every value an install sets. A release whose name YAML reads as a number or a boolean (`123`, `true`) renders it as a string in every label and selector.
