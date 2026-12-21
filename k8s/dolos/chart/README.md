# dolos

A Helm chart for one serving [Dolos](https://github.com/txpipe/dolos) v2 node.
Each release is a StatefulSet whose pod:

1. prepares its volume with `dolos bootstrap`: restores a
   [Stelae snapshot](https://docs.txpipe.io/dolos/bootstrap) once and warms
   the cache namespaces declared in `[bootstrap.cache]`;
2. runs `dolos daemon`, following the chain and serving MiniBF, MiniKupo,
   gRPC (UTxO RPC) and TRP;
3. reports startup, liveness and readiness with `dolos health`.

The chart names no cluster, registry mirror or network: what a release must
supply is empty by default and refused at render when missing.

```sh
helm install dolos-mainnet oci://ghcr.io/txpipe/charts/dolos \
  --version 0.2.0 --namespace dolos --create-namespace \
  --values values.example.yaml
```

[`values.example.yaml`](values.example.yaml) is a complete mainnet release.
The minimum Dolos build is `ghcr.io/txpipe/dolos:sha-470e9e7` (from commit
`470e9e7e723713072f624c5dc408fe82f31f783f`) or any later build. That build
implements `v2-beta.6` and accepts both `v2-beta.6` and `v2-beta.1` for
`config.compatibility` and existing stores.

## What the pod does

### The init container

When `snapshot.enabled` is `true`, either `cacheWarm` list is non-empty, or a
verbatim `dolosToml` declares a `[bootstrap]` table, the pod runs a `bootstrap`
init container directly in the Dolos image with no shell wrapper and no marker
files:

```text
dolos -c /etc/config/dolos.toml bootstrap
```

`dolos bootstrap` converges the volume from the store's own state:

- an empty volume restores from `[bootstrap.stelae]`;
- an interrupted restore resumes from its restore records under `storage.path`;
- a finished node (including a 0.1.0 volume carrying a `v2-beta.1` store) skips
  the restore without needing any marker file;
- `[bootstrap.cache] once` namespaces are stamped in `cache.redb`'s
  `cache-warmed` table once warmed with zero failures (existing populated
  caches from older builds are adopted without re-warming; a failure stops the
  init container);
- `[bootstrap.cache] every_start` namespaces are warmed on every pod start
  without stamping (a failure is logged and the node starts without it).

The chart never passes `--force` and runs no trailing `sync status`. Any
refusal from `dolos bootstrap` keeps the pod in `Init:CrashLoopBackOff` until
you inspect its log.

### Probes

All three are exec probes running `dolos health` beside the daemon, with its
configuration and working directory:

| probe | command | default timing |
| ----- | ------- | -------------- |
| startup | `health --live` | every 10 s, 90 failures |
| liveness | `health --live` | every 30 s, 6 failures |
| readiness | `health --ready --max-lag-slots N [--check-ports]` | every 10 s, 3 failures |

A node that is catching up is live and not ready: it is never restarted for
being behind, and it takes no traffic until it is within `N` slots of its
upstream. `N` defaults to 300 on mainnet and 600 on other networks. Dolos's
[health checks](https://docs.txpipe.io/dolos/operations/health) page explains
each check.

## Values

### Node

| value | default | meaning |
| ----- | ------- | ------- |
| `fullnameOverride` | `""` | names the StatefulSet, ConfigMap and Services; empty uses the release name |
| `network` | `""` | **required**: `mainnet`, `preprod`, `preview`, or `custom` with a verbatim `dolosToml`; the data lives under `/var/data/<network>` |
| `image.repository` | `ghcr.io/txpipe/dolos` | |
| `image.digest` | `""` | `sha256:<64 hex>`; set this or `image.tag`. With both, the pod pulls by digest |
| `image.tag` | `""` | minimum Dolos build: `sha-470e9e7` (`v2-beta.6`, also accepts `v2-beta.1`) or later |
| `image.pullPolicy` | `IfNotPresent` | |
| `imagePullSecrets` | `[]` | |
| `replicas` | `1` | each replica is an independent node with its own volume, restore and sync |
| `podManagementPolicy` | `Parallel` | StatefulSet pod management policy (`Parallel` or `OrderedReady`) |
| `updateStrategy` | `RollingUpdate`, `partition: 0` | StatefulSet `updateStrategy`; `rollingUpdate` is omitted when `type` is `OnDelete` |
| `podDisruptionBudget.enabled` | `false` | create a `policy/v1` PodDisruptionBudget selecting this release's pods |
| `podDisruptionBudget.maxUnavailable` | `1` | max unavailable pods or percentage; set to `null` when using `minAvailable` |
| `podDisruptionBudget.minAvailable` | `null` | min available pods or percentage; cannot be set together with `maxUnavailable` |
| `terminationGracePeriodSeconds` | `180` | time for the daemon to flush its stores on shutdown |

### Configuration

The node reads `/etc/config/dolos.toml` from the release's ConfigMap. Either
give the whole file, or let the chart render it.

| value | default | meaning |
| ----- | ------- | ------- |
| `dolosToml` | `""` | the file, verbatim; when set, every `config.*` and `telemetry.*` value is ignored and `dolosToml` owns `[bootstrap]` (TOML-backed `snapshot.*` fields and non-empty `cacheWarm.*` lists are refused; `snapshot.existingSecret`, `bootstrapEnv`/`bootstrapEnvFrom` and `bootstrapResources` still apply when `dolosToml` holds `[bootstrap]`). Its `storage.path` must sit under `/var/data/<network>`, its listen addresses must match `serve.*.port`, and a `[health] max_lag_slots` that differs from `probes.maxLagSlots` is refused |
| `config.compatibility` | `""` | **required** when `dolosToml` is empty: the configuration contract the image accepts, e.g. `v2-beta.6` (`sha-470e9e7` or later accepts `v2-beta.6` or `v2-beta.1`; `dolos --version` prints it) |
| `config.upstreamPeer` | `""` | `host:port` of the upstream node; empty follows the network's default peer |
| `config.mempoolPersistent` | `true` | |
| `config.logLevel` | `info` | |
| `config.health` | `{}` | extra keys of the rendered `[health]` table (e.g. `max_stall_seconds`, `max_tip_age_seconds`). `max_lag_slots` is set by `probes.maxLagSlots` and refused here |
| `config.extra` | `""` | TOML appended to the rendered file, for tables the values above don't cover (`[storage.cache]`, `[history]`, …). Keys and tables the chart renders (`compatibility`, `[chain]`, `[upstream]`, `[storage] path`, `[mempool]`, `[serve]`, `[logging]`, `[health]`, `[telemetry]`, `[bootstrap]`) are refused |

A rendered file sets `storage.path = "/var/data/<network>/db"`, `[health] max_lag_slots` from `probes.maxLagSlots`, and one
`[serve.<api>]` table per enabled API, listening on `[::]:<port>`.

### Telemetry

Dolos pushes OTLP traces and metrics and exposes no scrape endpoint, so the
chart creates no `ServiceMonitor`. These values render a `[telemetry]` table
when `dolosToml` is empty; when disabled, no `[telemetry]` table is rendered.

| value | default | meaning |
| ----- | ------- | ------- |
| `telemetry.enabled` | `false` | render `[telemetry]` in `dolos.toml` |
| `telemetry.otlpEndpoint` | `""` | **required** when `telemetry.enabled` is `true`, e.g. `http://otel-collector:4317` |
| `telemetry.otlpProtocol` | `grpc` | OTLP transport: `grpc` or `http-protobuf` |
| `telemetry.serviceName` | `""` | service name reported to the collector; empty uses the release's fullname |
| `telemetry.metrics` | `true` | export metrics (can be turned off while traces stay on) |
| `telemetry.metricsIntervalSeconds` | `60` | metric export interval in seconds (must be at least `1`) |

### APIs and Services

| value | default | meaning |
| ----- | ------- | ------- |
| `serve.<api>.enabled` | `true` | serve the API: its `[serve.<api>]` table (in a rendered file) and its container port. `<api>` is `minibf`, `minikupo`, `grpc` or `trp` |
| `serve.<api>.port` | 3000, 1442, 50051, 8000 | |
| `serve.<api>.settings` | `{}` | extra keys of the API's table, e.g. `token_registry_url` or `max_scan_items` for MiniBF |
| `serve.<api>.service.enabled` | `true` | create a `<fullname>-<api>` Service for a served API |
| `serve.<api>.service.type` | `""` | overrides `service.type` for this API when set |
| `serve.<api>.service.annotations` | `{}` | merged over `service.annotations` for this API (these win) |
| `service.type` | `ClusterIP` | default type for per-API Services |
| `service.annotations` | `{}` | default annotations for per-API Services |
| `readyLabel.key` | `""` | when set, every per-API Service also selects pods carrying `key: value` |
| `readyLabel.value` | `"true"` | |

The chart renders a headless governing Service named `<fullname>`
(`clusterIP: None`, `publishNotReadyAddresses: true`) matching the
StatefulSet's `serviceName`, selecting only the release's selector labels (no
`readyLabel`) and exposing every served API's port, so
`<fullname>-<n>.<fullname>.<namespace>.svc` resolves. Each enabled API with
`serve.<api>.service.enabled` also gets `<fullname>-<api>`. The removed
`services.*` keys are refused with a message naming their replacements.

### Restore and cache

These values render `[bootstrap.stelae]` and `[bootstrap.cache]` in
`dolos.toml`, omitting default values, for `dolos bootstrap` (minimum build:
`ghcr.io/txpipe/dolos:sha-470e9e7`).

| value | default | meaning |
| ----- | ------- | ------- |
| `snapshot.enabled` | `true` | render `[bootstrap.stelae]` and run the `bootstrap` init container; ignored when `dolosToml` is set |
| `snapshot.source` | `""` | `oci://HOST/PATH` or `file:///DIR`; empty omits `source` and uses the known network's official Stelae root. A custom network needs one. The chart mounts nothing for a `file://` source: the snapshot must already sit on the data volume, outside `/var/data/<network>/db`, and counts toward `persistence.size` |
| `snapshot.point` | `latest` | `latest`, or `epoch-N` for the snapshot that opens epoch N; omitted when `latest`. Registry sources only |
| `snapshot.insecure` | `false` | plain HTTP to the registry; for a mirror inside the cluster only |
| `snapshot.scratchDir` | `""` | staging directory for pulled registry layers; empty uses `<storage.path>/scratch` |
| `snapshot.skipSpaceCheck` | `false` | skip the restore's disk-space preflight; only with a measured store size that justifies the volume |
| `snapshot.existingSecret` | `""` | optional Secret mounted via `envFrom` on the `bootstrap` init container only (for `DOLOS_STELAE_USER`, `DOLOS_STELAE_PASSWORD` or `DOLOS_STELAE_TOKEN`). Also usable with a verbatim `dolosToml` |
| `cacheWarm.oncePerVolume` | `[totals, assets]` | rendered into `[bootstrap.cache] once`; warmed once per volume and cache format version (recorded in `cache.redb`). A failure stops the init container |
| `cacheWarm.everyStart` | `[]` | rendered into `[bootstrap.cache] every_start`; warmed at every pod start with no stamp, e.g. `[pool-offchain, drep-offchain, proposal-offchain]`. A failure is logged and the node starts without it |

The schema restricts both warm lists to Dolos's known namespaces (`totals`,
`assets`, `pool-offchain`, `drep-offchain`, `proposal-offchain`) and the chart
refuses listing the same namespace in both. Semantic rules (such as cache
disabled, or archive-backed namespaces under `rolling`/`none` history) are
validated by Dolos (`dolos config check` and `dolos bootstrap`), not by the
chart. Removed keys from 0.1.0 are refused at render with a message naming
their replacement.

Registry credentials can also be passed through `bootstrapEnv` or
`bootstrapEnvFrom` on the `bootstrap` init container only.

### Probes

| value | default | meaning |
| ----- | ------- | ------- |
| `probes.maxLagSlots` | `null` | readiness lag bound in slots, applied to both `--max-lag-slots` and `[health] max_lag_slots`; `null` is 300 on mainnet, 600 elsewhere |
| `probes.checkPorts` | `false` | readiness also connects to each serving port; keep `probes.readiness.timeoutSeconds` above 2 s per listener |
| `probes.startup` | 10 s period, 5 s timeout, 90 failures | any of `initialDelaySeconds`, `periodSeconds`, `timeoutSeconds`, `failureThreshold`, `successThreshold` |
| `probes.readiness` | 10 s period, 5 s timeout, 3 failures | |
| `probes.liveness` | 30 s period, 5 s timeout, 6 failures | |

### Storage, resources and scheduling

| value | default | meaning |
| ----- | ------- | ------- |
| `persistence.size` | `""` | **required**: the data volume, e.g. `340Gi` on mainnet |
| `persistence.storageClassName` | `""` | empty uses the cluster's default class |
| `resources` | `{}` | the daemon's container |
| `bootstrapResources` | `{}` | the init container: restore and cache warm |
| `extraEnv` | `[]` | environment for both containers, as a Kubernetes env list |
| `envFrom` | `[]` | `envFrom` for both containers |
| `bootstrapEnv` | `[]` | environment for the `bootstrap` init container only, appended after `extraEnv` (e.g. `DOLOS_STELAE_*`) |
| `bootstrapEnvFrom` | `[]` | `envFrom` for the `bootstrap` init container only, appended after `envFrom` |
| `podLabels` | `{}` | |
| `podAnnotations` | `{}` | |
| `nodeSelector` | `{}` | |
| `tolerations` | `[]` | |
| `affinity` | `{}` | |
| `serviceAccount.create` | `false` | create a `ServiceAccount` for the pod (with `automountServiceAccountToken: false`) |
| `serviceAccount.name` | `""` | name of the created `ServiceAccount` (empty uses the fullname), or an existing `ServiceAccount` when `create` is `false` (empty leaves `serviceAccountName` unset) |
| `serviceAccount.annotations` | `{}` | annotations on the created `ServiceAccount` |
| `podSecurityContext` | non-root `10001`, `fsGroup: 10001`, `OnRootMismatch`, `RuntimeDefault` seccomp | pod-level `securityContext`; set to `null` to clear all defaults |
| `securityContext` | no privilege escalation, read-only root, drop `ALL` | container-level `securityContext` for both `bootstrap` and `dolos`; set to `null` to clear all defaults |

The volume claim is kept when the release is uninstalled or scaled down
(`persistentVolumeClaimRetentionPolicy: Retain`): reinstalling over it skips
the restore. Delete the claim yourself to start over.

`values.schema.json` checks every value, and an unknown key is refused.

## Sizing mainnet

| | |
| - | - |
| volume | `340Gi`. A restore peaks at about 290 GB before it settles; the volume must hold the peak |
| volume throughput | a restore at about 500 MB/s takes about 3.5 hours; slower volumes take proportionally longer |
| `resources` | 10Gi memory |
| `bootstrapResources` | at least 8Gi memory |

The startup probe starts counting only once the daemon runs, after the init
container, so a long restore does not need a longer startup budget.
Preprod and preview stores are a small fraction of mainnet's.

## Pooling releases behind shared Services

To spread traffic over several releases (say, two mainnet nodes on different
nodes or zones), manage the shared Services outside the chart and point them
at the releases' pods:

1. give every release the same `podLabels`, e.g. `example.org/pool: mainnet`;
2. set the same `readyLabel`, e.g. `key: example.org/serving`;
3. have your own tooling add `example.org/serving: "true"` to a pod to admit
   it to traffic, and remove it to drain the pod before maintenance;
4. select on both labels in the shared Services.

The chart never adds the ready label to a pod. With `readyLabel.key` set, the
chart's own Services select on it too, so each release's Services follow the
same admission; disable them with `serve.<api>.service.enabled: false` if the
shared Services are all you need.

## Security

Pods run hardened by default:

- **Pod security context (`podSecurityContext`):** `runAsNonRoot: true`,
  `runAsUser: 10001`, `runAsGroup: 10001`, `fsGroup: 10001`,
  `fsGroupChangePolicy: OnRootMismatch`, and
  `seccompProfile: {type: RuntimeDefault}`.
- **Container security context (`securityContext`, on both `bootstrap` and
  `dolos`):** `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`,
  and `capabilities: {drop: [ALL]}`.
- **Service account:** `automountServiceAccountToken` is always `false`. Set
  `serviceAccount.create: true` to create one, or `serviceAccount.name` to
  reference an existing one.

uid/gid `10001` is the `dolos` user in the Dolos image. Both containers mount
an `emptyDir` volume named `tmp` at `/tmp` so temporary files work under the
read-only root filesystem while the data volume remains at `/var/data`.

**Upgrading from a root pod.** When a pod starts for the first time under the
hardened defaults on a volume previously written as root, `fsGroup: 10001` with
`fsGroupChangePolicy: OnRootMismatch` updates the volume's group ownership
once. On a large volume (such as mainnet), that initial chown can take
noticeable time. To keep the previous unhardened root behaviour instead, set:

```yaml
podSecurityContext: null
securityContext: null
```

Use `null` rather than `{}`: Helm deep-merges `{}` into the chart's default
object instead of clearing it.

## Upgrades

- **A volume written by a root pod.** The hardened defaults apply `fsGroup:
  10001` once on first start; see [Security](#security) for the ownership
  change note and how to keep the previous root behaviour.

- **A new build.** Change `image.digest` (or `image.tag`) and
  `helm upgrade`. The pod rolls; `dolos bootstrap` inspects the store's own
  state, sees a finished node, skips the restore and any already-warmed
  `once` namespaces, and the daemon opens the existing stores. A volume
  created by chart `0.1.0` (`v2-beta.1` store) is recognized as a finished node
  by `sha-470e9e7` or later and upgrades in place without re-restoring or
  re-warming populated caches. A build that refuses the store's compatibility
  identity keeps the pod in `CrashLoopBackOff` with `IncompatibleStore` in its
  log, and needs one of the two paths below.
- **A cache namespace's format changes.** Dolos records warmed namespaces and
  their format version in `cache.redb`'s `cache-warmed` table (there are no
  marker files on the volume). When a namespace's format changes or is cleared
  with `dolos cache clear`, `dolos bootstrap` re-warms it on the next start
  when it is listed in `cacheWarm.oncePerVolume`.
- **A configuration change.** The pod template carries a checksum of
  `dolos.toml`, so any change to it rolls the pod on `helm upgrade`.
- **Values that change no file** (labels, resources, scheduling) roll the pod
  as Kubernetes does for any change to its template.

### Crossing to 2.0.0

A Dolos release whose compatibility identifier differs from the one a store
recorded refuses that store, and with it the volume of a prerelease node.
Moving a node to 2.0.0 takes one of:

- **A new volume.** Uninstall, delete the claim (`data-<fullname>-0`), set the
  new image and `config.compatibility`, and install: the pod restores a fresh
  snapshot. This is the supported path, and costs a full restore.
- **A store relabel**, keeping the data. `cargo xtask store relabel` from the
  Dolos repository rewrites the identity a stopped store recorded. It is a
  development tool that does not ship in the image:
  1. `kubectl scale statefulset <fullname> --replicas 0`;
  2. run a one-off pod with the new image that mounts the claim at
     `/var/data`, copy in an `xtask` built for the node's architecture, and run,
     for each of `/var/data/<network>/db/state` and
     `/var/data/<network>/db/archive`:
     `xtask store relabel <path> --contract <new identifier> --format <format> --yes`;
  3. delete the one-off pod, set the new image and `config.compatibility`, and
     `helm upgrade`. The init container skips the restore, and the daemon
     opens the relabelled stores.

  Relabel only between builds whose store layout is the same; the release
  notes say when a release changes it.

## Checks

`k8s/dolos/test.sh` lints the chart, checks the schema's and templates'
refusals, compares the render of `values.example.yaml` with
`k8s/dolos/tests/values.example.golden.yaml` (`UPDATE_GOLDEN=1` rewrites it),
verifies the `bootstrap` init container runs `dolos bootstrap` with no shell
wrapper, and runs `dolos config check` on rendered configurations when `dolos`
is on `PATH`. CI runs it on every change under `k8s/dolos/`.

A real restore is too heavy for CI. To check an install end to end, install a
preview release with a small volume on a test cluster and watch it:

```sh
helm install dolos-preview k8s/dolos/chart --namespace dolos-test --create-namespace \
  --set network=preview --set image.tag=sha-470e9e7 \
  --set config.compatibility=v2-beta.6 --set persistence.size=50Gi
kubectl -n dolos-test logs dolos-preview-0 -c bootstrap -f
kubectl -n dolos-test get pod dolos-preview-0 -w   # Running, then 1/1 Ready
kubectl -n dolos-test delete pod dolos-preview-0   # the new pod's bootstrap log skips the restore and once-warmed caches
```

## Releasing the chart

The chart is versioned on its own, with no `appVersion`: any build the
configuration's `compatibility` admits runs under it. To release, bump
`version` in `Chart.yaml` and push the tag `chart-dolos-v<version>`; the
[Chart workflow](../../../.github/workflows/chart.yml) checks that the tag
names that version, refuses a version already published, pushes the package
to `oci://ghcr.io/txpipe/charts/dolos`, and checks that it pulls
anonymously.

A package GitHub creates on its first push is private, so the first release
fails its last job, the anonymous pull. Set the `dolos` package's visibility
to public in its GitHub package settings, then re-run the failed jobs of that
workflow run: only the pull check runs again. Re-running the whole workflow
fails instead, because the version is already published.
