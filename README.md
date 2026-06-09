# Prober

A standalone Kubernetes operator that periodically probes cluster endpoints and workstation pods for reachability. Prober watches `NetWorkProber` CRDs, schedules diagnostic tasks via a heap-based priority queue, and exposes results through an HTTP API.

*[简体中文](README.zh-CN.md) | [繁體中文](README.zh-TW.md)*

## Features

- **Three Probe Types**: TCP connect, HTTP GET, ICMP ping with auto-detection
- **Scale Profiles**: Small (~100 targets), Medium (~1000), Large (~10000)
- **Priority Queues**: Zero-wait execution for critical probes
- **Heap Scheduler**: O(log N) complexity, scales to 100k+ tasks
- **Multi-Cluster**: Probe remote Kubernetes clusters via kubeconfig
- **HTTP API**: `/healthz`, `/readyz`, `/status` endpoints

## Installation

### Prerequisites

- Kubernetes cluster (v1.19+)
- kubectl configured
- Helm 3.x

### One-Click Deploy with Helm

```bash
# Add Helm repository (if published)
helm repo add prober https://tcherry.github.io/prober
helm repo update

# Install with default settings (medium scale, ~1000 targets)
helm install prober prober/prober \
  --namespace prober-system \
  --create-namespace

# Install with large scale profile (~10000 targets)
helm install prober prober/prober \
  --namespace prober-system \
  --create-namespace \
  --set prober.scaleProfile=large
```

### Deploy from Local Chart

```bash
# Clone repository
git clone https://github.com/tcherry/prober.git
cd prober

# Install Helm chart
helm install prober ./charts/prober \
  --namespace prober-system \
  --create-namespace

# Install with multi-cluster support
helm install prober ./charts/prober \
  --namespace prober-system \
  --create-namespace \
  --set prober.scaleProfile=large \
  --set prober.clusters[0].name=prod \
  --set prober.clusters[0].kubeconfigPath=/etc/prober/prod.kubeconfig \
  --set prober.clusters[1].name=staging \
  --set prober.clusters[1].kubeconfigPath=/etc/prober/staging.kubeconfig
```

### Verify Installation

```bash
# Check pods are running
kubectl get pods -n prober-system
# Expected: prober-xxx-xxx  1/1  Running  0  30s

# Check health endpoint
kubectl port-forward -n prober-system svc/prober 8090:8090 &
curl http://localhost:8090/healthz
# Expected: ok

# Check ready endpoint
curl http://localhost:8090/readyz
# Expected: ok (after first probe cycle)
```

### Configuration

| Parameter | Description | Default |
|-----------|-------------|---------|
| `prober.scaleProfile` | Scale profile: `small`, `medium`, `large` | `medium` |
| `prober.replicaCount` | Number of replicas (with leader election) | `1` |
| `prober.clusters` | List of clusters with kubeconfig paths | `[]` |
| `prober.resources` | CPU/Memory requests and limits | See values.yaml |
| `prober.nodeSelector` | Node selector for pod scheduling | `{}` |
| `prober.tolerations` | Tolerations for pod scheduling | `[]` |

See [charts/prober/values.yaml](charts/prober/values.yaml) for full configuration options.

## Usage

### Create Cluster Probe Target

```bash
# Create kubeconfig secret
kubectl create secret generic prod-kubeconfig \
  --from-file=kubeconfig=/path/to/prod.kubeconfig \
  -n prober-system

# Create NetWorkProber CR
cat <<EOF | kubectl apply -f -
apiVersion: workstation.workspacer.io/v1alpha1
kind: NetWorkProber
metadata:
  name: cluster-prod
spec:
  type: cluster
  kubeconfig: /etc/prober/prod.kubeconfig
  probe:
    timeout: 5s
EOF
```

### Create Workstation Probe Target

```bash
# TCP probe (auto-detected from host:port format)
cat <<EOF | kubectl apply -f -
apiVersion: workstation.workspacer.io/v1alpha1
kind: NetWorkProber
metadata:
  name: ws-database
spec:
  type: workstation
  targetAddress: mysql.default.svc:3306
EOF

# HTTP probe (auto-detected from http:// prefix)
cat <<EOF | kubectl apply -f -
apiVersion: workstation.workspacer.io/v1alpha1
kind: NetWorkProber
metadata:
  name: ws-api
spec:
  type: workstation
  targetAddress: http://api.default.svc:8080/health
  probe:
    strategy: HTTP
    timeout: 3s
    headers:
      Authorization: Bearer <token>
EOF

# ICMP probe (requires CAP_NET_RAW, auto-detected from plain IP)
cat <<EOF | kubectl apply -f -
apiVersion: workstation.workspacer.io/v1alpha1
kind: NetWorkProber
metadata:
  name: ws-gateway
spec:
  type: workstation
  targetAddress: 192.168.1.1
  probe:
    strategy: ICMP
    timeout: 2s
EOF

# Priority probe (zero-wait execution)
cat <<EOF | kubectl apply -f -
apiVersion: workstation.workspacer.io/v1alpha1
kind: NetWorkProber
metadata:
  name: prio-ws-critical
spec:
  type: workstation
  priority: true
  targetAddress: 10.0.0.10:443
EOF
```

### Check Probe Results

```bash
# View all probes
kubectl get nm

# View detailed status
kubectl describe nm ws-api

# Check probe result in status
kubectl get nm ws-api -o jsonpath='{.status.probeResult}'

# Example output:
# {"success":true,"latency":"12ms","timestamp":"2026-06-09T12:00:00Z"}
```

### Access Status API

```bash
# Port-forward to status endpoint
kubectl port-forward -n prober-system svc/prober 8090:8090

# Get all probe results
curl http://localhost:8090/status

# Example response:
# {
#   "targets": [
#     {
#       "name": "ws-api",
#       "type": "workstation",
#       "success": true,
#       "latency": "12ms",
#       "lastProbe": "2026-06-09T12:00:00Z"
#     }
#   ]
# }
```

## Uninstallation

```bash
# Remove Helm release
helm uninstall prober -n prober-system

# Remove namespace
kubectl delete namespace prober-system

# Remove CRDs (optional, will delete all NetWorkProber resources)
kubectl delete crd networkprobers.workstation.workspacer.io
```

## Architecture

```
                    ┌──────────────────────────────┐
                    │       ProberReconciler        │  ← Watches NetWorkProber CRDs
                    │     Routes by name prefix     │
                    └──────────┬──────────┬──────────┘
                               │          │
              ┌────────────────┘          └────────────────┐
              ▼                                            ▼
   ┌──────────────────┐                       ┌──────────────────────┐
   │ cluster.Reconciler│                       │workstation.Reconciler│
   │  Prefix: "cluster-"│                      │ Prefix: "ws-"/"prio-ws-"│
   └────────┬─────────┘                       └──────────┬───────────┘
            │                                            │
   ┌────────▼─────────┐                       ┌──────────▼───────────┐
   │  cluster.Prober  │                       │ workstation.Prober  │
   │                   │                       │                      │
   │    Scheduler      │                       │  Priority Scheduler  │
   │    (heap-based)   │                       │  Common Scheduler    │
   │       │           │                       │    │                 │
   │   RingHPQueue     │                       │  Priority RingHPQueue│
   │       │           │                       │  Common RingHPQueue  │
   │  N Workers        │                       │    │                 │
   └───────────────────┘                       │  N Workers           │
                                               └──────────────────────┘
```

### Scheduling Model (v2 — heap-based, O(log N))

1. **Scheduler** — Min-heap priority queue. Pops due tasks, enqueues them to the work queue, and immediately re-inserts at `now + interval`. Scales to 100k+ tasks.
2. **Worker** goroutines — Block on queue dequeue, acquire pool slots, execute diagnostics via `UpdateProberWithRetry`.
3. **Collector** — Single goroutine fan-in over `resultCh` for logging.

### Scale Profiles

| Profile   | Targets | Cluster Workers | WS Workers | Max Enqueue/Cycle |
|-----------|---------|:---------------:|:----------:|:-----------------:|
| `small`   | ~100    |        2        |     4      |        256        |
| `medium`  | ~1000   |        4        |     8      |        512        |
| `large`   | ~10000  |       16        |    32      |       1024        |

### Sub-packages

| Package | Purpose |
|---------|---------|
| `pkg/types` | Shared types: `ProberType`, `ProberHandler` interface, `ProbeResult` |
| `pkg/scheduler` | Heap-based task scheduler with burst control |
| `pkg/queue` | `RingHPQueue[T]` (generic ring-buffer, overflow drops oldest) and `TaskSet` (thread-safe key set) |
| `pkg/common` | Shared utilities: `RunTask`, `TryStartProcessing`, `UpdateProberWithRetry`, adaptive backoff |
| `pkg/probe` | TCP, HTTP, ICMP probe implementations with auto-detection |
| `pkg/cluster` | Cluster target: Prober, Worker Pool, Reconciler |
| `pkg/workstation` | Workstation target: dual-queue Prober (priority + common), Worker Pool, Reconciler |

## Development

### Build from Source

```bash
# Clone repository
git clone https://github.com/tcherry/prober.git
cd prober

# Build
make build

# Run tests
make test

# Run with race detection
make test-race
```

### Run Locally

```bash
# Run with default config (medium scale)
./bin/prober

# Run with large scale profile
./bin/prober --scale-profile=large

# Run with custom settings
./bin/prober \
  --scale-profile=large \
  --listen-addr=:8090 \
  --metrics-bind-address=:8082
```

### Makefile Commands

```bash
make build        # Build binary
make test         # Run tests
make test-race    # Run tests with race detection
make test-cover   # Run tests with coverage report
make lint         # Run golangci-lint
make fmt          # Run go fmt
make vet          # Run go vet
make clean        # Clean build artifacts
make docker-build # Build Docker image
make helm-lint    # Lint Helm chart
make helm-template # Render Helm templates locally
```

## Roadmap

- [ ] Prometheus metrics endpoint
- [ ] Webhook admission controller
- [ ] Custom probe plugins
- [ ] Distributed probe coordination
- [ ] Historical data storage (InfluxDB/Prometheus)
- [ ] Alert manager integration

## Contributing

We welcome contributions! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

### Reporting Issues

- Use [GitHub Issues](https://github.com/tcherry/prober/issues) for bug reports and feature requests
- Include Prober version, Kubernetes version, and relevant logs
- For security issues, see [SECURITY.md](SECURITY.md)

## License

Apache License 2.0 - see [LICENSE](LICENSE) for details.

## Acknowledgments

- Built on [controller-runtime](https://github.com/kubernetes-sigs/controller-runtime)
- Inspired by [Blackbox Exporter](https://github.com/prometheus/blackbox_exporter)
- ICMP implementation uses [golang.org/x/net/icmp](https://pkg.go.dev/golang.org/x/net/icmp)
