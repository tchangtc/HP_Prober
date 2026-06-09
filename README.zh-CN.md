# Prober

独立的 Kubernetes operator，定期对集群端点和工作站 Pod 进行可达性探测。Prober 监听 `NetWorkProber` CRD，通过基于堆的优先级队列调度诊断任务，并通过 HTTP API 暴露结果。

*[English](README.md) | [繁體中文](README.zh-TW.md)*

## 特性

- **三种探测类型**：TCP 连接、HTTP GET、ICMP ping，支持自动检测
- **规模配置**：Small（~100 目标）、Medium（~1000）、Large（~10000）
- **优先级队列**：关键探测零等待执行
- **堆调度器**：O(log N) 复杂度，可扩展到 100k+ 任务
- **多集群支持**：通过 kubeconfig 监控远程 Kubernetes 集群
- **HTTP API**：`/healthz`、`/readyz`、`/status` 端点

## 安装

### 前提条件

- Kubernetes 集群 (v1.19+)
- kubectl 已配置
- Helm 3.x

### 使用 Helm 一键部署

```bash
# 添加 Helm 仓库（如已发布）
helm repo add prober https://tcherry.github.io/prober
helm repo update

# 使用默认配置安装（medium 规模，~1000 目标）
helm install prober prober/prober \
  --namespace prober-system \
  --create-namespace

# 使用 large 规模配置安装（~10000 目标）
helm install prober prober/prober \
  --namespace prober-system \
  --create-namespace \
  --set prober.scaleProfile=large
```

### 从本地 Chart 部署

```bash
# 克隆仓库
git clone https://github.com/tcherry/prober.git
cd prober

# 安装 Helm chart
helm install prober ./charts/prober \
  --namespace prober-system \
  --create-namespace

# 安装并配置多集群支持
helm install prober ./charts/prober \
  --namespace prober-system \
  --create-namespace \
  --set prober.scaleProfile=large \
  --set prober.clusters[0].name=prod \
  --set prober.clusters[0].kubeconfigPath=/etc/prober/prod.kubeconfig \
  --set prober.clusters[1].name=staging \
  --set prober.clusters[1].kubeconfigPath=/etc/prober/staging.kubeconfig
```

### 验证安装

```bash
# 检查 Pod 是否运行
kubectl get pods -n prober-system
# 预期输出: prober-xxx-xxx  1/1  Running  0  30s

# 检查 health 端点
kubectl port-forward -n prober-system svc/prober 8090:8090 &
curl http://localhost:8090/healthz
# 预期输出: ok

# 检查 ready 端点
curl http://localhost:8090/readyz
# 预期输出: ok（首次探测周期后）
```

### 配置参数

| 参数 | 描述 | 默认值 |
|------|------|--------|
| `prober.scaleProfile` | 规模配置：`small`、`medium`、`large` | `medium` |
| `prober.replicaCount` | 副本数（支持 leader election） | `1` |
| `prober.clusters` | 集群列表及 kubeconfig 路径 | `[]` |
| `prober.resources` | CPU/内存请求和限制 | 见 values.yaml |
| `prober.nodeSelector` | Pod 调度的节点选择器 | `{}` |
| `prober.tolerations` | Pod 调度的容忍度 | `[]` |

完整配置选项请查看 [charts/prober/values.yaml](charts/prober/values.yaml)。

## 使用示例

### 创建集群探测目标

```bash
# 创建 kubeconfig secret
kubectl create secret generic prod-kubeconfig \
  --from-file=kubeconfig=/path/to/prod.kubeconfig \
  -n prober-system

# 创建 NetWorkProber CR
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

### 创建工作站探测目标

```bash
# TCP 探测（从 host:port 格式自动检测）
cat <<EOF | kubectl apply -f -
apiVersion: workstation.workspacer.io/v1alpha1
kind: NetWorkProber
metadata:
  name: ws-database
spec:
  type: workstation
  targetAddress: mysql.default.svc:3306
EOF

# HTTP 探测（从 http:// 前缀自动检测）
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

# ICMP 探测（需要 CAP_NET_RAW，从纯 IP 自动检测）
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

# 优先级探测（零等待执行）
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

### 查看探测结果

```bash
# 查看所有探测
kubectl get nm

# 查看详细状态
kubectl describe nm ws-api

# 查看 status 中的探测结果
kubectl get nm ws-api -o jsonpath='{.status.probeResult}'

# 示例输出:
# {"success":true,"latency":"12ms","timestamp":"2026-06-09T12:00:00Z"}
```

### 访问 Status API

```bash
# 端口转发到 status 端点
kubectl port-forward -n prober-system svc/prober 8090:8090

# 获取所有探测结果
curl http://localhost:8090/status

# 示例响应:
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

## 卸载

```bash
# 删除 Helm release
helm uninstall prober -n prober-system

# 删除 namespace
kubectl delete namespace prober-system

# 删除 CRDs（可选，会删除所有 NetWorkProber 资源）
kubectl delete crd networkprobers.workstation.workspacer.io
```

## 架构

```
                    ┌──────────────────────────────┐
                    │       ProberReconciler        │  ← 监听 NetWorkProber CRDs
                    │     按名称前缀路由             │
                    └──────────┬──────────┬──────────┘
                               │          │
              ┌────────────────┘          └────────────────┐
              ▼                                            ▼
   ┌──────────────────┐                       ┌──────────────────────┐
   │ cluster.Reconciler│                       │workstation.Reconciler│
   │  前缀: "cluster-" │                       │ 前缀: "ws-"/"prio-ws-"│
   └────────┬─────────┘                       └──────────┬───────────┘
            │                                            │
   ┌────────▼─────────┐                       ┌──────────▼───────────┐
   │  cluster.Prober  │                       │ workstation.Prober  │
   │                   │                       │                      │
   │    Scheduler      │                       │  Priority Scheduler  │
   │    (基于堆)        │                       │  Common Scheduler    │
   │       │           │                       │    │                 │
   │   RingHPQueue     │                       │  Priority RingHPQueue│
   │       │           │                       │  Common RingHPQueue  │
   │  N Workers        │                       │    │                 │
   └───────────────────┘                       │  N Workers           │
                                               └──────────────────────┘
```

### 调度模型 (v2 — 基于堆，O(log N))

1. **Scheduler** — 最小堆优先级队列。弹出到期任务，入队到工作队列，并在 `now + interval` 时立即重新插入。可扩展到 100k+ 任务。
2. **Worker** goroutine — 阻塞在队列出队，获取池槽位，通过 `UpdateProberWithRetry` 执行诊断。
3. **Collector** — 单个 goroutine 扇入 `resultCh` 用于日志记录。

### 规模配置

| 配置 | 目标数 | Cluster Workers | WS Workers | 最大入队/周期 |
|------|--------|:---------------:|:----------:|:-------------:|
| `small`   | ~100    |        2        |     4      |        256        |
| `medium`  | ~1000   |        4        |     8      |        512        |
| `large`   | ~10000  |       16        |    32      |       1024        |

### 子包说明

| 包 | 用途 |
|----|------|
| `pkg/types` | 共享类型：`ProberType`、`ProberHandler` 接口、`ProbeResult` |
| `pkg/scheduler` | 基于堆的任务调度器，带突发控制 |
| `pkg/queue` | `RingHPQueue[T]`（泛型环形缓冲区，溢出丢弃最旧）和 `TaskSet`（线程安全的键集合） |
| `pkg/common` | 共享工具：`RunTask`、`TryStartProcessing`、`UpdateProberWithRetry`、自适应退避 |
| `pkg/probe` | TCP、HTTP、ICMP 探测实现，支持自动检测 |
| `pkg/cluster` | 集群目标：Prober、Worker Pool、Reconciler |
| `pkg/workstation` | 工作站目标：双队列 Prober（优先级 + 普通）、Worker Pool、Reconciler |

## 开发

### 从源码构建

```bash
# 克隆仓库
git clone https://github.com/tcherry/prober.git
cd prober

# 构建
make build

# 运行测试
make test

# 使用竞态检测运行
make test-race
```

### 本地运行

```bash
# 使用默认配置运行（medium 规模）
./bin/prober

# 使用 large 规模配置运行
./bin/prober --scale-profile=large

# 使用自定义配置运行
./bin/prober \
  --scale-profile=large \
  --listen-addr=:8090 \
  --metrics-bind-address=:8082
```

### Makefile 命令

```bash
make build        # 构建二进制文件
make test         # 运行测试
make test-race    # 使用竞态检测运行测试
make test-cover   # 运行测试并生成覆盖率报告
make lint         # 运行 golangci-lint
make fmt          # 运行 go fmt
make vet          # 运行 go vet
make clean        # 清理构建产物
make docker-build # 构建 Docker 镜像
make helm-lint    # 检查 Helm chart
make helm-template # 本地渲染 Helm 模板
```

## 路线图

- [ ] Prometheus metrics 端点
- [ ] Webhook 准入控制器
- [ ] 自定义探测插件
- [ ] 分布式探测协调
- [ ] 历史数据存储 (InfluxDB/Prometheus)
- [ ] Alert manager 集成

## 贡献

欢迎贡献！请查看 [CONTRIBUTING.md](CONTRIBUTING.md) 了解指南。

### 报告问题

- 使用 [GitHub Issues](https://github.com/tcherry/prober/issues) 提交 bug 报告和功能请求
- 请包含 Prober 版本、Kubernetes 版本和相关日志
- 安全问题请查看 [SECURITY.md](SECURITY.md)

## 许可证

Apache License 2.0 - 详见 [LICENSE](LICENSE)。

## 致谢

- 基于 [controller-runtime](https://github.com/kubernetes-sigs/controller-runtime) 构建
- 灵感来自 [Blackbox Exporter](https://github.com/prometheus/blackbox_exporter)
- ICMP 实现使用 [golang.org/x/net/icmp](https://pkg.go.dev/golang.org/x/net/icmp)
