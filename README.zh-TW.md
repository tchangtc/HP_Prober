# Prober

獨立的 Kubernetes operator，定期對叢集端點和工作站 Pod 進行可達性探測。Prober 監聽 `NetWorkProber` CRD，透過基於堆的優先級佇列排程診斷任務，並透過 HTTP API 暴露結果。

*[English](README.md) | [简体中文](README.zh-CN.md)*

## 特性

- **三種探測類型**：TCP 連接、HTTP GET、ICMP ping，支援自動檢測
- **規模配置**：Small（~100 目標）、Medium（~1000）、Large（~10000）
- **優先級佇列**：關鍵探測零等待執行
- **堆排程器**：O(log N) 複雜度，可擴展到 100k+ 任務
- **多叢集支援**：透過 kubeconfig 監控遠端 Kubernetes 叢集
- **HTTP API**：`/healthz`、`/readyz`、`/status` 端點

## 安裝

### 前提條件

- Kubernetes 叢集 (v1.19+)
- kubectl 已配置
- Helm 3.x

### 使用 Helm 一鍵部署

```bash
# 添加 Helm 倉庫（如已發布）
helm repo add prober https://tcherry.github.io/prober
helm repo update

# 使用預設配置安裝（medium 規模，~1000 目標）
helm install prober prober/prober \
  --namespace prober-system \
  --create-namespace

# 使用 large 規模配置安裝（~10000 目標）
helm install prober prober/prober \
  --namespace prober-system \
  --create-namespace \
  --set prober.scaleProfile=large
```

### 從本地 Chart 部署

```bash
# 複製倉庫
git clone https://github.com/tcherry/prober.git
cd prober

# 安裝 Helm chart
helm install prober ./charts/prober \
  --namespace prober-system \
  --create-namespace

# 安裝並配置多叢集支援
helm install prober ./charts/prober \
  --namespace prober-system \
  --create-namespace \
  --set prober.scaleProfile=large \
  --set prober.clusters[0].name=prod \
  --set prober.clusters[0].kubeconfigPath=/etc/prober/prod.kubeconfig \
  --set prober.clusters[1].name=staging \
  --set prober.clusters[1].kubeconfigPath=/etc/prober/staging.kubeconfig
```

### 驗證安裝

```bash
# 檢查 Pod 是否運行
kubectl get pods -n prober-system
# 預期輸出: prober-xxx-xxx  1/1  Running  0  30s

# 檢查 health 端點
kubectl port-forward -n prober-system svc/prober 8090:8090 &
curl http://localhost:8090/healthz
# 預期輸出: ok

# 檢查 ready 端點
curl http://localhost:8090/readyz
# 預期輸出: ok（首次探測週期後）
```

### 配置參數

| 參數 | 描述 | 預設值 |
|------|------|--------|
| `prober.scaleProfile` | 規模配置：`small`、`medium`、`large` | `medium` |
| `prober.replicaCount` | 副本數（支援 leader election） | `1` |
| `prober.clusters` | 叢集列表及 kubeconfig 路徑 | `[]` |
| `prober.resources` | CPU/記憶體請求和限制 | 見 values.yaml |
| `prober.nodeSelector` | Pod 排程的節點選擇器 | `{}` |
| `prober.tolerations` | Pod 排程的容忍度 | `[]` |

完整配置選項請查看 [charts/prober/values.yaml](charts/prober/values.yaml)。

## 使用範例

### 建立叢集探測目標

```bash
# 建立 kubeconfig secret
kubectl create secret generic prod-kubeconfig \
  --from-file=kubeconfig=/path/to/prod.kubeconfig \
  -n prober-system

# 建立 NetWorkProber CR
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

### 建立工作站探測目標

```bash
# TCP 探測（從 host:port 格式自動檢測）
cat <<EOF | kubectl apply -f -
apiVersion: workstation.workspacer.io/v1alpha1
kind: NetWorkProber
metadata:
  name: ws-database
spec:
  type: workstation
  targetAddress: mysql.default.svc:3306
EOF

# HTTP 探測（從 http:// 前綴自動檢測）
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

# ICMP 探測（需要 CAP_NET_RAW，從純 IP 自動檢測）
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

# 優先級探測（零等待執行）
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

### 查看探測結果

```bash
# 查看所有探測
kubectl get nm

# 查看詳細狀態
kubectl describe nm ws-api

# 查看 status 中的探測結果
kubectl get nm ws-api -o jsonpath='{.status.probeResult}'

# 範例輸出:
# {"success":true,"latency":"12ms","timestamp":"2026-06-09T12:00:00Z"}
```

### 存取 Status API

```bash
# 端口轉發到 status 端點
kubectl port-forward -n prober-system svc/prober 8090:8090

# 獲取所有探測結果
curl http://localhost:8090/status

# 範例響應:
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

## 解除安裝

```bash
# 刪除 Helm release
helm uninstall prober -n prober-system

# 刪除 namespace
kubectl delete namespace prober-system

# 刪除 CRDs（可選，會刪除所有 NetWorkProber 資源）
kubectl delete crd networkprobers.workstation.workspacer.io
```

## 架構

```
                    ┌──────────────────────────────┐
                    │       ProberReconciler        │  ← 監聽 NetWorkProber CRDs
                    │     按名稱前綴路由             │
                    └──────────┬──────────┬──────────┘
                               │          │
              ┌────────────────┘          └────────────────┐
              ▼                                            ▼
   ┌──────────────────┐                       ┌──────────────────────┐
   │ cluster.Reconciler│                       │workstation.Reconciler│
   │  前綴: "cluster-" │                       │ 前綴: "ws-"/"prio-ws-"│
   └────────┬─────────┘                       └──────────┬───────────┘
            │                                            │
   ┌────────▼─────────┐                       ┌──────────▼───────────┐
   │  cluster.Prober  │                       │ workstation.Prober  │
   │                   │                       │                      │
   │    Scheduler      │                       │  Priority Scheduler  │
   │    (基於堆)        │                       │  Common Scheduler    │
   │       │           │                       │    │                 │
   │   RingHPQueue     │                       │  Priority RingHPQueue│
   │       │           │                       │  Common RingHPQueue  │
   │  N Workers        │                       │    │                 │
   └───────────────────┘                       │  N Workers           │
                                               └──────────────────────┘
```

### 排程模型 (v2 — 基於堆，O(log N))

1. **Scheduler** — 最小堆優先級佇列。彈出到期任務，入隊到工作佇列，並在 `now + interval` 時立即重新插入。可擴展到 100k+ 任務。
2. **Worker** goroutine — 阻塞在佇列出隊，獲取池槽位，透過 `UpdateProberWithRetry` 執行診斷。
3. **Collector** — 單個 goroutine 扇入 `resultCh` 用於日誌記錄。

### 規模配置

| 配置 | 目標數 | Cluster Workers | WS Workers | 最大入隊/週期 |
|------|--------|:---------------:|:----------:|:-------------:|
| `small`   | ~100    |        2        |     4      |        256        |
| `medium`  | ~1000   |        4        |     8      |        512        |
| `large`   | ~10000  |       16        |    32      |       1024        |

### 子包說明

| 包 | 用途 |
|----|------|
| `pkg/types` | 共享類型：`ProberType`、`ProberHandler` 介面、`ProbeResult` |
| `pkg/scheduler` | 基於堆的任務排程器，帶突發控制 |
| `pkg/queue` | `RingHPQueue[T]`（泛型環形緩衝區，溢出丟棄最舊）和 `TaskSet`（線程安全的鍵集合） |
| `pkg/common` | 共享工具：`RunTask`、`TryStartProcessing`、`UpdateProberWithRetry`、自適應退避 |
| `pkg/probe` | TCP、HTTP、ICMP 探測實現，支援自動檢測 |
| `pkg/cluster` | 叢集目標：Prober、Worker Pool、Reconciler |
| `pkg/workstation` | 工作站目標：雙佇列 Prober（優先級 + 普通）、Worker Pool、Reconciler |

## 開發

### 從原始碼構建

```bash
# 複製倉庫
git clone https://github.com/tcherry/prober.git
cd prober

# 構建
make build

# 運行測試
make test

# 使用競態檢測運行
make test-race
```

### 本地運行

```bash
# 使用預設配置運行（medium 規模）
./bin/prober

# 使用 large 規模配置運行
./bin/prober --scale-profile=large

# 使用自定義配置運行
./bin/prober \
  --scale-profile=large \
  --listen-addr=:8090 \
  --metrics-bind-address=:8082
```

### Makefile 命令

```bash
make build        # 構建二進位檔
make test         # 運行測試
make test-race    # 使用競態檢測運行測試
make test-cover   # 運行測試並生成覆蓋率報告
make lint         # 運行 golangci-lint
make fmt          # 運行 go fmt
make vet          # 運行 go vet
make clean        # 清理構建產物
make docker-build # 構建 Docker 映像檔
make helm-lint    # 檢查 Helm chart
make helm-template # 本地渲染 Helm 模板
```

## 路線圖

- [ ] Prometheus metrics 端點
- [ ] Webhook 准入控制器
- [ ] 自定義探測插件
- [ ] 分散式探測協調
- [ ] 歷史資料儲存 (InfluxDB/Prometheus)
- [ ] Alert manager 整合

## 貢獻

歡迎貢獻！請查看 [CONTRIBUTING.md](CONTRIBUTING.md) 了解指南。

### 報告問題

- 使用 [GitHub Issues](https://github.com/tcherry/prober/issues) 提交 bug 報告和功能請求
- 請包含 Prober 版本、Kubernetes 版本和相關日誌
- 安全問題請查看 [SECURITY.md](SECURITY.md)

## 許可證

Apache License 2.0 - 詳見 [LICENSE](LICENSE)。

## 致謝

- 基於 [controller-runtime](https://github.com/kubernetes-sigs/controller-runtime) 構建
- 靈感來自 [Blackbox Exporter](https://github.com/prometheus/blackbox_exporter)
- ICMP 實現使用 [golang.org/x/net/icmp](https://pkg.go.dev/golang.org/x/net/icmp)
