# rax

<p align="center">
<img alt="代理 (dairi, an agent: one who acts in another's place) brushed in its sixteen strokes, among stars, inside an orbit" src="docs/drawings/cosmos.svg" width="520"/>
<br/>
<sub>代理 · <i>dairi</i> · one who acts in another's place · <a href="docs/drawings/README.md">the drawing</a></sub>
</p>

Rustic Agentic Runtime: a pure-Rust port of AX,
the declarative orchestrator for running agentic tasks on
[Agent Substrate](https://github.com/agent-substrate/substrate).

RAX keeps AX's `ax.io/v1alpha1` API: the same gRPC service and the same
Task, Workspace and Model manifests, so a manifest written for AX works here.

## Status

The port lands in four steps, each its own pull request:

| Step | Scope | Status |
|---|---|---|
| 1 | Cargo workspace, API types generated from AX's protos, YAML manifests, validation | done |
| 2 | `rax-server`: gRPC API, in-memory and PostgreSQL stores, distributed locks | done |
| 3 | Substrate client, controller and reconciliation | done |
| 4 | `rax` CLI, `rax-task-runner`, tunnel, end-to-end parity tests | done |
| 5 | Parity with AX's current `main`: shared profile templates, runner push, workspace pre-warming, page tokens, `rax promote` | done |

## Layout

| Crate | Go counterpart | Role |
|---|---|---|
| `crates/rax-api` | `pkg/apis/v1alpha1`, `internal/apivalidation`, `internal/resources` | Generated types and gRPC service (with the Substrate messages a Gateway's egress rules use), YAML encoding, validation |
| `crates/rax-store` | `internal/store`, `internal/lock` | In-memory and PostgreSQL stores, in-memory and PostgreSQL locks |
| `crates/rax-substrate` | `internal/substrate` | The Substrate control API client (gRPC over rustls), actor templates, readiness probes, and an in-memory Substrate for tests |
| `crates/rax-otelenv` | `internal/telemetry/otelenv` | The `OTEL_*_EXPORTER` rules and the telemetry resource, shared by rax-server and the CLI |
| `crates/rax-server` | `internal/server`, `internal/controller`, `internal/telemetry`, `internal/axattr`, `cmd/ax-server` | The gRPC service and `/healthz` on one port, the task and workspace managers, OpenTelemetry setup and Prometheus `/metrics`, and the `rax-server` binary |
| `crates/rax-guest` | Substrate's `env/guest`, `internal/guest` | The guest data plane inside each task (process and filesystem services, which `ssh` uses) and its client |
| `crates/rax-task-runner` | `runner`, `internal/metadata`, `internal/workspace`, `cmd/ax-runner` | The process inside every task container: the pushed-work endpoints, workspace setup, the launcher contract, the probe, metadata and guest server, and the supervised task command |
| `crates/rax-claude-code-runner` | `cmd/runners/claude-code-runner` | A task runner that turns `spec.config` into a headless `claude --print` session; the runner of the Claude Code image (`Dockerfile.claude-code`) |
| `crates/rax-cli` | `cmd/ax`, `internal/tunnel` | The `rax` CLI: `create`, `get`, `describe`, `suspend`, `resume`, `promote`, `delete`, `logs`, `ssh`, `ctx`, `tunnel`, `version`, with kubectl tunnels, router mTLS and `--trace` |

The PostgreSQL store uses AX's schema and the same protobuf JSON documents,
so RAX and AX can read each other's records.

AX's protos are copied unchanged to `proto/pkg/apis/v1alpha1`, with the
Substrate proto that `gateway.proto` imports in `proto/substrate` (where AX
links Substrate's Go module to `.tmp/buf/substrate`), and compiled in
pure Rust with [protox](https://crates.io/crates/protox), so building needs no
`protoc`; `just proto-lint` runs AX's `buf format` and `buf lint` over them. [pbjson](https://crates.io/crates/pbjson-build)
generates serde impls that follow the protobuf JSON mapping, which is what
protojson gives the Go implementation, and YAML is bridged through it.

## Running the server

```sh
# Everything in memory, for a quick local run:
cargo run -p rax-server -- --store memory:// --addr 127.0.0.1:8080 \
  --router-url http://127.0.0.1:8081 \
  --runner-volume-image "$AX_RUNNER_VOLUME_IMAGE"

# Against PostgreSQL (the default store URL is postgres://ax@localhost:5432/ax):
AX_STORE=postgres://rax@localhost:5432/rax cargo run -p rax-server \
  --router-url http://127.0.0.1:8081 \
  --runner-volume-image "$AX_RUNNER_VOLUME_IMAGE"
```

`--router-url` is the base URL of the actor router through which the server
pushes work to each runner. In Substrate mode, set `AX_RUNNER_VOLUME_IMAGE`
to the digest of the runner volume image. Every Task gets its own task image
from `spec.profile` or from its Workspace.

`curl localhost:8080/healthz` answers `ok`, and `curl localhost:9090/metrics`
serves Prometheus metrics (`--metrics-addr`). Logs are JSON lines on stdout;
traces, metrics and events go over OTLP as in AX
([docs/observability.md](docs/observability.md)).

## Using the CLI

`rax` takes the same commands and flags as AX's `ax`, prints the same output,
and shares its tunnels in `~/.ax/tunnels`:

```sh
cargo install --path crates/rax-cli
rax --server localhost:8080 create -f task.yaml
rax resume task my-task   # new tasks start Suspended; resume pushes the task to its runner
rax get tasks
rax ssh my-task -- ls -la /workspace
```

Without `--server` or `$AX_SERVER`, it port-forwards to `svc/ax-server` in the
current Kubernetes context, as `ax` does. `--trace` traces the command and
prints its trace ID to stderr; its RPCs send a sampled W3C `traceparent`, and
the spans are exported over OTLP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set
([CLI traces](docs/observability.md#cli-traces)).

### Resource output and live logs

As of AX commit `d85f9e5`, `rax get` prints a table even for a single resource.
Use `rax get task my-task -o yaml` or `rax get tasks -o json` for full records.
Each document in a multi-document create gets its own 30-second RPC timeout.
Workspace setup commands have 30 minutes each. Git checkouts in a Workspace
must resolve to distinct directories.

`rax logs my-task -f` follows a running task without resuming it. Add
`-o json` for one record per line with the container and host timestamp.
Plain output is untrusted task text and can contain terminal control sequences.
The stream has no history, ends when the actor stops, and may miss lines
during a disconnect or worker move. If the actor is replaced, start a new stream.

**Enable only for trusted clients.** The experimental server feature is off
by default. In a Substrate cluster, check the service account and namespace in
[the optional RoleBinding](deploy/task-logs-rbac.yaml) before applying it with
`kubectl apply -n ate-workers -f deploy/task-logs-rbac.yaml`. This grants the
server access to **all pod logs** in that namespace. Worker labels filter
output by actor UID, but they do not provide tenant authorization. Logs can
contain secrets. Keep the API private and restrict who can reach it.

Start `rax-server` with `--enable-task-logs --task-logs-namespaces=ate-workers`.
The namespace list accepts commas and defaults to all namespaces allowed by
RBAC. The per-server limit is `--max-task-log-streams=64`. Monitor
`ax.task.logs.active_streams` and `ax.task.logs.dropped_lines` for open streams
and oversized worker lines.

### Preloaded Kind nodes

Run `hack/build-local-node-image.sh --print-name` to see the content-based
tag. To build locally, set `AX_NODE_IMAGE="$(hack/build-local-node-image.sh)"`
and export it before `rax local start`. The build uses a privileged container
and downloads the pinned Substrate images and gVisor assets. It leaves the
server and runner images separate. For publishing, set `NODE_IMAGE_REPO`
and `PUSH=true` on each architecture, then run the script with `--merge`
once to publish the multi-architecture manifest.

## The task-runner image

`Dockerfile.task-runner` builds the runner image: the same base image and
tools, with the runner at `/usr/local/bin/ax-runner`, where actor templates
expect it (with an `ax-task-runner` alias for older manifests). Set
`spec.profile.image` per task. `Dockerfile.runner-volume` builds the read-only
runner volume image that `--runner-volume-image` mounts into task containers,
so task images need no RAX binaries.

## Agent sessions

Set `AX_UNIHARNESS_IMAGE` to a digest-pinned image built from
`Dockerfile.uniharness` to enable `ax.v1alpha1.AgentService`. Each session has
a sandbox Task. The control plane resumes it on input, stores events in
PostgreSQL, and suspends it between turns. Clients can reconnect to
`StreamEvents` with the last sequence number they received.

The default Gateways inject provider credentials outside the Task. Create the
matching Secret in the default atespace namespace with the label
`ax.io/credential: "true"`, or pass a Gateway when creating a session.

| Harness | Default Secret | Key |
|---|---|---|
| Antigravity (`agy`) | `gemini-api-secret` | `GEMINI_API_KEY` |
| Claude Code (`claude`) | `anthropic-api-secret` | `ANTHROPIC_API_KEY` |
| Codex (`codex`) | `openai-api-secret` | `OPENAI_API_KEY` |

The harness keeps a healthy provider process warm for up to 10 idle minutes
when consecutive turns use the same permission mode. Set
`--agent-idle-timeout` in seconds to change that interval. After a process
restart, the harness resumes the provider's saved conversation.

`BYPASS` runs without approval prompts within the provider's existing
sandbox and automatic permissions. Requests that still require approval
are denied.

## Running on a local cluster

```sh
rax local start --server-image "$AX_SERVER_IMAGE" --runner-volume-image "$AX_RUNNER_VOLUME_IMAGE"
rax local status --output json
rax local stop
```

`rax local start` creates a Kind cluster with Agent Substrate or resumes a
stopped cluster. `rax local delete` removes the cluster and its data. For an
existing Substrate cluster, run `rax install --context CONTEXT` with the runner
volume configured. `rax uninstall` preserves the PostgreSQL volume and Secret.


`just` recipes bring up AX on a single-node minikube or MicroK8s cluster,
with Agent Substrate, AX's task-runner and `rax-server` all built from
source and deployed with AX's own manifests:

```sh
just minikube     # install minikube, create the cluster, deploy
just microk8s     # the same on MicroK8s (Linux)
just ax minikube get tasks
```

See [docs/local-kubernetes.md](docs/local-kubernetes.md) for the steps,
the settings, and the limitations: the server, task-runner and CLI are RAX's
by default (`SERVER=ax`, `RUNNER=ax` and `CLI=ax` swap in AX's), AX's E2E
suite is still Go, Substrate needs pod-certificate feature gates, and only
single-node clusters with gVisor sandboxes are supported. The setup has not
been run end to end on a cluster yet. For the cost (about 1.5 CPUs and 2 GiB
requested, 6 GB on the node and 10 GB of builds on the host), the minimum
node size and what you can try on minikube, see
[docs/minikube-footprint.md](docs/minikube-footprint.md); `just footprint
minikube` measures a running cluster.

The server reconciles tasks on Agent Substrate. Inside the cluster the
defaults find it (`api.ate-system.svc.cluster.local:443`, with the mounted
service account token and trust bundle). Elsewhere, point it at Substrate
with `--substrate-endpoint`, and `--substrate-ca-file`,
`--substrate-token-file`, `--substrate-insecure-tls` or
`--substrate-plaintext` as needed. Like AX, each task gets an actor named after it and runs from a shared
profile template named `ax-<digest>`. Setting `--router-url` lets the server
push each task to its runner and wait for `WorkspaceReady`; without it tasks
still suspend and resume, but readiness stays `Unknown` until the actor is
read back.

A published `rax-server` image (linux/amd64) is at
`ghcr.io/piabrota/rax-server`: every push to `main` that changes the server's
sources publishes `main` and `sha-<commit>` from `Dockerfile.server`
(`.github/workflows/image.yml`, whose run summary prints the digest to pin).
The image also has the `rax` CLI, for Jobs and CronJobs that create and resume
tasks in the cluster: `command: [rax, --server, ax-server.ax-system:8080, ...]`.

## Running without Substrate: the pod runner

`rax-server --runner=pod` runs tasks as plain Kubernetes pods instead of
actors on Agent Substrate, for clusters that cannot host Substrate (a small
single node, no gVisor). It is RAX's own mode, not AX's: there is no sandbox,
snapshot, workspace setup or `ssh`. Each resume runs the task once, in a new
pod in one namespace:

| Task | Pod |
|---|---|
| created, or suspended | no pod running; a running one is deleted |
| resumed | a new pod; the task's older pods are deleted first |
| `Running` | the pod is `Running` |
| `Running` (pod pending) | the pod is `Pending` |
| `Suspended` | the pod exited 0, or there is none |
| `Failed` | the pod exited non-zero or cannot start (its image, a root user), or the task binds a gateway, which pods cannot enforce (`GatewayBindingFailed`); the Ready condition says why |
| deleted | its pods are deleted |

A finished pod stays until the next resume, so `kubectl logs` reads its
output. The pod gets the task's `spec.env`, `AX_TASK_NAME`,
`AX_TASK_ATESPACE` and `AX_TASK_YAML`; its limits, with requests equal to
them, from `spec.profile.resources.limits` or the server's defaults; `restartPolicy:
Never`; no privilege escalation, no capabilities, the runtime's seccomp
profile, and `runAsNonRoot`, so task images set a non-root `USER`.

| Flag | Default | |
|---|---|---|
| `--runner` (`RAX_RUNNER`) | `substrate` | `pod` for this mode |
| `--pod-namespace` | `ax-tasks` | where task pods run |
| `--pod-env-from-secret` | none | a Secret in that namespace whose keys become every task's environment; repeat for more. Tasks cannot name Secrets themselves |
| `--pod-service-account` | none | the pods' service account; without one, no token is mounted |
| `--pod-cpu-limit`, `--pod-memory-limit` | `500m`, `256Mi` | limits for tasks that set none |

The server talks to the API as its own pod's service account, which needs
`get`, `list`, `create` and `delete` on `pods` in that namespace. A
`ResourceQuota` there bounds how many tasks run at once: a create the quota
refuses leaves the task `Pending`, to retry.

## Parity with AX

**RAX covers the control plane, the runner and the CLI** through the core
parity point `0167125` (2026-11-29): the `ax-server` gRPC API and its task and workspace
managers, the process inside each task container (`ax-runner`, including the
guest services `ax ssh` talks to), the Claude Code runner and its image, and
the CLI (`ax`, with its tunnels, `promote` and page tokens). The one AX package
not ported, `internal/model`, is a Gemini client library that no AX binary
uses. RAX also ports the part of Substrate's `env` module that AX's runner
embeds (`guest`), so no Go runs inside a RAX task.

The changes compared with AX commit `430781a` cover create-only resource
RPCs and the `rax create` command, bound Workspace and Gateway deletion
checks, missing-actor handling, synchronous runner pushes, task completion
markers and PostgreSQL migrations. Scripts using `rax apply` must switch to
`rax create`. RAX also implements AgentService and its session harness in Rust.

AX commit `f372704` adds the [research loop](examples/research-loop/README.md).
The RAX version uses `rax` to run workers and score their bin-packing solvers
in separate tasks.

RAX ships native `local`, `install`, and `uninstall` commands alongside
the existing `hack/local` scripts. The CLI's `ctx` lists and switches contexts,
and `promote` copies a task to another cluster.

The API, the manifests, the PostgreSQL records, the actor templates, the
task-runner's ports and endpoints, the guest gRPC services and the CLI's
output and tunnel files are the same, so the pieces mix: AX's `ax` works
against `rax-server` and RAX's runner, `rax` works against AX's `ax-server`
and runner, and so on (see [What is tested](#what-is-tested)).

### Feature by feature

| AX package | What it does | RAX | Status |
|---|---|---|---|
| `pkg/apis/v1alpha1`, `internal/apivalidation`, `internal/resources` | The per-resource protos (copied unchanged, linted with AX's `buf.yaml`), Task, Workspace, Gateway and Model types, YAML and JSON encoding, name and spec validation (a Gateway's egress rules: one kind per rule, no `*`, IP addresses or `localhost`, credential injection, ports on `tlsPassthrough`), `ObjectRef` templates, page requests, CPU and memory quantities | `rax-api` | done |
| `internal/store`, `store/memory`, `store/postgres` | Resource store; PostgreSQL with AX's schema, page-token paging and workspace status updates | `rax-store` | done (no TLS to PostgreSQL yet) |
| `internal/lock`, `store/postgres/lock.go` | Shared and exclusive per-resource locks; PostgreSQL leases with renewal and takeover | `rax-store` | done |
| `internal/server` | The `ax.v1alpha1.AX` gRPC API (all 18 core RPCs, create-only resources), page tokens, actor-owned status, bound workspaces and gateways checked before a task is stored, tasks stored only after their actor exists, workspace pre-warming, live actor UIDs, `/healthz` | `rax-server` | done |
| `cmd/ax-server` | Server binary, flags and environment, `--router-url` and `--runner-volume-image` | `rax-server` binary | done (same flags, `--metrics-addr` too) |
| `internal/telemetry`, `internal/telemetry/otelenv`, `internal/axattr` | OpenTelemetry: OTLP traces (10% of new traces, parent based), metrics and events (stdout unless `OTEL_LOGS_EXPORTER` selects otlp), Prometheus `/metrics` on `:9090`, server and client spans and duration histograms for every RPC, JSON logs with trace IDs, `OTEL_*` settings that keep the default when invalid; AX's attribute names | `rax-server::telemetry`, `rax-otelenv`, `rax-server::axattr` | done (same settings, ports and names) |
| `internal/substrate` | Substrate control API client (`substrate.ateapi.v1`, Substrate v1.1.0): TLS, token, retries, atespaces, templates with the cluster-wide snapshot location, actors, actor egress policies, tags | `rax-substrate` | done |
| `internal/controller` | Task and workspace managers: shared profile templates (task over workspace, never merged), runner push to `/runner/v1alpha1/{setup,task}`, workspace snapshot pre-warming and Tags, explicit `Suspend`, `Resume` and `Delete`, a bound gateway's rules as the actor's egress policy, the egress trust bundle, readiness, delete cleanup | `rax-server::controller` | done |
| `cmd/ax` | CLI: `create`, `get`, `describe`, `suspend`, `resume`, `promote`, `delete` (tasks, workspaces, gateways, models), `ssh`, `ctx`/`context` (list and switch), `tunnel list`/`stop`, `version`, `--trace` | `rax-cli` (`rax`) | done (same flags, output and exit codes) |
| `internal/tunnel` | CLI tunnels: per-context state, `kubectl port-forward`, router TLS through a PodCertificateRequest, cached no longer than the certificate is valid | `rax-cli::tunnel`, `rax-cli::router_tls` | done (same state and cache files) |
| `internal/guest` | Client for the in-actor guest daemon (`ax ssh`: exec, stdin, signals, Ctrl-C twice to leave) | `rax-guest::client` | done |
| Substrate `env/guest` (embedded by AX's runner) | Guest daemon: process service with spooled output, stdin, signals, limits; filesystem service; reflection | `rax-guest` | done |
| `cmd/ax-runner`, `runner` | The process inside each task container: accepts pushed tasks, writes the launcher contract files, runs setup, then supervises the task's commands or the image's launcher, with the egress CA bundle trusted and a placeholder `GIT_ASKPASS` | `rax-task-runner` | done (same flags, `-flag` spellings too) |
| `internal/metadata` | `/healthz`, `/readyz?check=workspace`, the push endpoints and guest gRPC on one port; task, workspace and goal on loopback | `rax-task-runner::metadata` | done |
| `internal/workspace` | Workspace setup on first run, failing the task on any error: git clones at a `ref` (branch, tag or commit) with retry, files, skills, setup commands with a 5-minute timeout, a first-run marker on the workspace volume (in `.git/.ax` or `.ax`, legacy markers migrated, symbolic links refused) | `rax-task-runner::workspace` | done |
| `cmd/runners/claude-code-runner`, `Dockerfile.claude-code` | Task runner that builds a headless `claude --print` invocation from `spec.config` and the Workspace's MCP servers; the image with Claude Code installed | `rax-claude-code-runner`, `Dockerfile.claude-code`, `examples/claude-code` | done (same arguments, byte for byte in the ported tests) |
| `internal/model` | Gemini client built from a Model resource (API key from secret or store) | none | not ported: no AX binary uses it |
| `Dockerfile.*`, `deploy/`, `hack/`, `test/e2e` | Images, Kubernetes manifests, kind-based end-to-end tests | `Dockerfile.server`, `Dockerfile.task-runner`, `Dockerfile.runner-volume`, `hack/local`, `tests/e2e_local.rs` | done, reusing AX's manifests and E2E suite: RAX images and a minikube/MicroK8s setup instead of kind, and a local replay of the suite. The `ax local`/`install`/`studio` helpers are not ported |

### Known differences

- Gateway credential injection follows the current API: HTTP rules are
  accepted, but credentials leave the egress gateway in cleartext unless
  another layer encrypts the connection.
- Deleting a Workspace or Gateway does not yet check whether a task still
  binds it.
- Launcher sessions are passed as `AX_SESSION_ID`; the runner no longer
  creates an `AX_SESSION_FILE`.

- PostgreSQL connections have no TLS: `sslmode=require` fails, `disable` works.
- YAML is written with 2-space indentation where Go writes 4: in `get`
  output, `rax promote`'s push bodies and the runner's metadata endpoints. The
  profile template digest is computed from the profile and runner image, so it
  is unaffected.
- The in-memory store lists newest first; AX's sorts by key. Tasks keep their
  place when saved again, as they are immutable.
- Conditions show `context: message` rather than gRPC's
  `rpc error: code = ... desc = ...` text. The CLI's own errors do use gRPC's
  text, so scripts matching `NotFound` and the like keep working.
- Deleting an actor stops waiting after 2 minutes instead of relying only on
  the request deadline.
- Without a CA file, the Substrate client trusts the Mozilla roots
  (webpki-roots) rather than the system roots.
- The CLI is called `rax`, prints `rax version <version> (API v1alpha1)`
  (`dev` unless built with `RAX_VERSION`), and names itself
  `rax` in usage and hints.
- `create` splits multi-document files on `---` lines rather than with a YAML
  stream parser; ordinary manifests, empty documents and comments behave as
  in AX.
- OTLP export has no TLS: the collector endpoint must be `http://`, as in
  AX's manifests.
- rax-server's telemetry resource is `service.name=rax-server`, and the
  CLI's is `service.name=rax`, with a root span named `rax <command>`.
  OpenTelemetry's own errors in the CLI are not printed as warnings; a failed
  export is. `/metrics`
  serves process metrics but no Go runtime metrics (`go_*`), and
  `OTEL_GO_X_CARDINALITY_LIMIT`, a Go SDK setting, is not read: the limit
  stays at 2000 attribute sets per instrument. Log lines have slog's keys but
  `RUST_LOG` chooses what is logged.
- The local E2E replay stands in for the atenet router with a small proxy
  that routes by the `ate-target-actor` header, and checks gateway rules
  in the in-memory Substrate's egress policies rather than through a real
  egress proxy. AX's `hack/hero-demo` harness is not ported.
- The task-runner gives `AX_METADATA_URL` and `spec.env` to the task command
  and to `ssh` processes directly rather than through its own environment,
  logs through `tracing` instead of `slog`, and waits at most 5 seconds for
  open connections on shutdown.
- `rax local`, `rax install`/`uninstall` and `rax studio` are not ported: the
  local cluster is still built by `hack/local`. The CLI's page tokens are the
  same shape as AX's; lists follow them automatically.

### What is tested

210 tests, all run in CI (`cargo test --all`, with a PostgreSQL 16 service).
They port the Go tests for the packages above and add some of their own.

| Suite | Tests | Covers |
|---|---|---|
| `rax-api` unit | 29 | YAML round trips and strict decoding (unknown fields rejected), lenient decoding, Workspace MCP and Model secret-key spellings, a Gateway's egress rules, task config, workspace and gateway binding, gateway egress validation, name/meta/task/file validation, resource validation, CPU and memory parsing |
| `rax-store` unit | 13 | One conformance suite run on both the memory and the PostgreSQL store (CRUD for every kind, newest first, defaults, paging, not-found), concurrent schema creation, records with unknown fields, lock serialization, cancellation, lease renewal and takeover of expired leases, a crashed server's tasks kept and its locks freed after a restart, URL redaction |
| `rax-server` unit | 21 | Telemetry sampler settings (kept on invalid values, described as Go describes them), slog-style times, event levels and attribute kinds; actor state to task phase and Ready, stored status keeps only AX's fields, `/healthz`, template naming and digest, the template name pattern, worker and router addresses, Go-style `:port` listen addresses; the pod runner's manifests, pod phases, retryable errors, one run per resume and label-scoped listing |
| `rax-server` `tests/service.rs` | 20 | gRPC round trip over the real router, page tokens, invalid names, profile-image requirements, workspace phase checks, tasks stored only after the actor exists, failed provisioning cleaning up, duplicate creates, suspend and resume, failed resume, delete terminating and cleanup failure, live actor state and UIDs, client identity ignored, immutable workspaces, setup steps requiring a profile, model and gateway NotFound, concurrent creates, gateway binding |
| `rax-server` `tests/controller.rs` | 3 | Per-task template naming and the template pattern, and which workspaces need a pre-warmed snapshot |
| `rax-server` `tests/telemetry.rs` | 9 | Ports of AX's telemetry tests against an in-process OTLP/gRPC collector: all signals exported with the resource, exporters turned off with `none`, events on stdout by default and on both with `otlp,console`, the 10% parent-based default sampler and invalid settings keeping it, trace-context-only propagation, `/metrics` with instruments and process metrics, JSON log lines with trace and span IDs and span fields |
| `rax-substrate` unit | 11 | Retry and backoff rules, transient errors, template building (no snapshot location unless given), resource limits, TLS config, HTTP readiness probe |
| `rax-substrate` `tests/client.rs` | 17 | Client against an in-memory Substrate: atespace, template and actor creation, revert or recreate of crashed actors, waiting out deleting actors, resume retries (`ResourceExhausted` not retried), delete polling, missing actors and timeout, template deletion retries, pagination, token re-read on every call |
| `rax-substrate` `tests/tls.rs` | 1 | A real TLS connection: CA file, authority override, wrong server name rejected, unreadable CA, skip-verify |
| `rax-guest` unit | 9 | Output spooling and replay from offsets, exit codes and signal exits (128+n), stdin writes and close, signals to the process group, the concurrency cap, log truncation, the default timeout, pruning, start failures, timeouts, path cleaning and confinement, the signal table |
| `rax-task-runner` unit | 18 | First-run marker on the workspace volume, the marker inside `.git` after a clone into the root, legacy markers migrated only for their own workspace, a linked marker directory refused, git clone into a subdirectory with depth, git errors withholding the marker, checkout of a branch, tag and commit, setup commands and their timeout killing the process group, skills paths, escaping paths refused, inlined files, marker names, clone destinations, spec loading with unknown fields and empty specs |
| `rax-task-runner` `tests/runner.rs` | 11 | Ports of AX's runner, metadata and guest client tests: command env, default CA and git env, the git askpass answer, setup failure stopping the command, working directory and exit code, serving after the command exits, stopping the command's process group, waiting without a command, bound workspace setup and readiness, metadata only on loopback, guest services only with `spec.debug`, exec with stdin, empty stdin, exit codes and forwarded signals |
| `rax-claude-code-runner` unit | 7 | Ports of AX's claude-code-runner tests: rejected configs, the minimal invocation, flags by value type in sorted order, the Workspace's MCP servers as `--mcp-config` byte for byte, Go-style JSON escaping and numbers, `spec.commands` left alone |
| `rax-otelenv` unit | 1 | Exporter lists: case, spaces, `none`, contradictions and unknown names keeping the default |
| `rax-otelenv` `tests/rpc.rs` | 1 | RPC server and client spans: parents, `traceparent` propagation, unsampled callers |
| `rax-cli` unit | 22 | Ports of AX's argument parsing (with `-n` over `$AX_SYSTEM_NAMESPACE`, and `--trace`), command spans and steps, `grpc-message` decoding, `ssh` argument and Ctrl-C escalation tests, tunnel context names and the port-forward pattern, AX's tunnel state files, tabwriter-style tables, Go `%v` values, document splitting, kinds, router TLS configs, router certificate expiry in the cache |
| `rax-cli` `tests/cli.rs` | 7 | Ports of AX's CLI tests, running the `rax` binary against rax-server: `create` atespaces for every kind, duplicate creates for all resource kinds, empty and invalid documents, `get` aliases and missing resources, exact `describe` and gateway list output, `delete`, the offline commands (`version`, `ctx`, `tunnel list`/`stop`, usage), and `--trace`: the trace ID, a sampled `traceparent` on each RPC and none without the flag, one OTLP export with `service.name=rax` and the command, lookup and RPC spans, and a warning when the collector is unreachable |
| `rax-cli` `tests/e2e_local.rs` | 10 | AX's E2E scenarios, replayed without Kubernetes through the CLI binary against rax-server, an in-memory Substrate and real task-runners: CLI version, workspace, gateway and model CRUD, task lifecycle and Substrate sync, metadata server and guest exec, workspace setup with files and git, suspend and resume persistence, describe and atespace isolation, gateway rules as the actor's egress policy, missing actors, and promotion across atespaces |

The local E2E replay can swap in AX's Go binaries (`RAX_E2E_CLI`,
`RAX_E2E_RUNNER`, `RAX_E2E_SERVER` with `RAX_E2E_STORE`; `just e2e-local`).
As of AX `dcdfd0a`, all seven scenarios passed with: RAX everywhere; AX's
`ax` against RAX; AX's `ax-task-runner` under RAX; AX's `ax-server`
(PostgreSQL) with RAX's CLI and runner; `rax-server` on PostgreSQL with AX's
CLI and runner; and AX's Go stack alone, which shows the replay asks what
AX's suite asks. The gateway steps added since have run with RAX everywhere
only.

Not tested yet: against a real Agent Substrate (only the in-memory one), the
`ssh` path through the atenet router with mTLS, the task-runner image
inside a gVisor sandbox, an AX and a RAX server sharing one database, and
AX's end-to-end suite on a cluster. `just e2e <distro>` runs that suite
against RAX on a local cluster ([docs/local-kubernetes.md](docs/local-kubernetes.md)),
but it has not been run yet: the environment RAX is developed in cannot run
nested Kubernetes.

## Development

```sh
cargo test                                   # or: just test
cargo clippy --all-targets -- -D warnings    # or: just lint (also runs just proto-lint)
cargo fmt --all --check
```

The PostgreSQL tests run when `RAX_TEST_POSTGRES_URL` points at a database
they may wipe, for example `postgres://rax@localhost:5432/rax_test`.

The README drawing is pure Nix (`drawings/`, see [docs/drawings](docs/drawings/README.md)):
`just drawing` writes it again, and `nix flake check` checks it.

## License

See [LICENSE](LICENSE) and [NOTICE](NOTICE). Parts derived from AX keep their
Apache 2.0 license ([LICENSE-APACHE](LICENSE-APACHE)). The drawing and its pen
(`drawings/pen.nix`, from piabrota/nix-os, ported there from
[pirsig](https://github.com/h0ffmann/pirsig)'s Rust pen) are under the same
MPL-2.0 as the rest of RAX.
