# Axis — AI Agent 协作指南

Axis 是部署在 K3s 上的声明式 IoT 数据平台。它不重建 Kubernetes 控制平面，而是通过 Operator 与少量领域 CRD 编排协议识别、解析、存储、转发和订阅。

---

## 1. 当前架构方向

### 1.1 平台模型

Axis 采用 **K3s-native Operator** 模型：

- Kubernetes 是控制平面，Axis Operator 只调和 Axis 领域资源。
- Gateway API 负责入口路由；GatewayClass 使用 **Agentgateway**。
- PostgreSQL 由 **CloudNativePG（CNPG）** 管理，Axis 不定义通用 `Store` CRD。
- 解析后的数据先进入事件队列/事件总线，默认倾向 **NATS JetStream**。
- PostgreSQL 成功写入后通过本地 outbox 发布持久化事件，下游投递可重试。
- MySQL、HTTP、消息队列等三方目标统一建模为 Pipeline sink，不再使用独立的临时同步进程。
- 凭据使用 Kubernetes Secret 或 ExternalSecret，不写入 CRD、Git 或日志。

### 1.2 隔离环境

Axis 必须能部署在多数节点没有公网的隔离环境：

- 所有镜像、Helm Chart 和 Flux OCI artifact 同步到内部 Registry。
- 可指定上游 Registry；隔离集群中联网节点运行本地 Registry，从上游同步内容。
- 隔离集群中的 `OCIRepository`、`HelmRepository` 和镜像引用只指向本地 Registry。
- 联网节点使用 taint/toleration、`nodeSelector` 和 NetworkPolicy 隔离，只允许特定组件访问公网。
- cert-manager 控制器本身离线运行；ACME DNS-01 challenge Pod 调度到联网节点。
- 内部证书使用 cert-manager CA/SelfSigned issuer；只有公网证书使用 Let’s Encrypt DNS-01。

### 1.3 架构边界

Axis 核心不实现具体工业协议或数据格式：

- 协议嗅探规则来自 `Protocol` CRD。
- 协议解析器是独立镜像和 Service，通过引用接入 Pipeline。
- Operator 负责 CRD 到 workload、路由、配置和状态对象的映射。
- 通用平台能力交给 Gateway API、CNPG、NATS、Flux、cert-manager 等 K8s 生态组件。

禁止把 Listener、Collector、Parser、Sink、Relay、Store 恢复为 Axis CRD，除非用户明确要求改变该架构决策。

---

## 2. 数据面设计

### 2.1 主链路

```text
Gateway Listener
  → TCPRoute / UDPRoute / HTTPRoute
  → Axis Ingress / ProtocolLookup
  → Protocol 嗅探
  → Parser Service
  → 事件 topic
  → PostgreSQL Sink
  → CNPG PostgreSQL + outbox
  → persisted topic
  → MySQL Sink / HTTP Sink / Subscription
```

固定端口能够唯一确定协议时，允许 Gateway Route 直接指向 Parser Service。默认路径仍建议经过 Axis Ingress，以统一缓冲、超时、tap、metrics 和 tracing。

### 2.2 ProtocolLookup 约束

- 共享端口需要嗅探前 N 字节。
- 未匹配结果进入死信 topic 或显式拒绝响应。
- TCP 嗅探后必须把缓冲字节和剩余流一起交给 Parser。
- TLS passthrough 无法做应用层识别；这类入口必须使用固定端口和显式 `Protocol`。

### 2.3 存储与投递语义

本地优先链路是默认设计：

```text
Parser → ingress topic
PostgreSQL Sink → 本地 PG + outbox
outbox → persisted topic
MySQL Sink / Subscription → persisted topic
```

这样可以避免三方 MySQL 先成功而本地 PostgreSQL 失败造成的不一致。PostgreSQL 写入和 outbox 写入必须同事务。每个 sink 必须声明投递语义、重试策略、超时和死信 topic。

### 2.4 原始转发 / 镜像流量

有些前端传感器不支持重复发送。平台收到一次报文后，需要把原始字节复制给第三方接收端：

- HTTP 原始请求优先使用 Gateway API 标准的 HTTPRoute request mirror。
- TCP/UDP 原始镜像由 Axis Ingress 根据 `Pipeline.spec.taps` 实现，因为 Gateway API 没有稳定的 TCP/UDP mirror filter。
- 解析后的数据转发不是 raw mirror，而是普通 sink。
- tap 必须支持 `Ignore`、`Buffer` 和显式 `Fail` 失败策略；不支持重发的传感器默认不应因 tap 阻塞主链路。

---

## 3. CRD 与 Kubernetes 资源分工

当前只保留两个核心领域 CRD；`Subscription` 是后续按需引入的第三个。

| Axis CRD | 职责 | 不承担的职责 |
|---|---|---|
| `Protocol` | 协议识别规则、Parser Service 引用、嗅探缓冲/超时约束 | workload 部署、端口暴露、协议实现 |
| `Pipeline` | ingress/route 引用、raw tap、解析结果 topic、PostgreSQL/MySQL 等 sink、投递语义 | 数据库实例管理、凭据保存、协议解析实现 |
| `Subscription`（后续） | 订阅 persisted topic，投递 HTTP/Webhook、消息队列或外部数据库 | 订阅方应用内部逻辑 |

### 3.1 Kubernetes 原生资源映射

| 需求 | 资源 |
|---|---|
| 入口监听和路由 | Gateway、HTTPRoute、TCPRoute、TLSRoute；UDPRoute 需验证 Agentgateway 支持 |
| 协议识别入口 | Axis Ingress Deployment + Service |
| Parser / Collector 组件 | Deployment、StatefulSet、Service |
| PostgreSQL 集群和业务数据库 | CNPG `Cluster`、`Database`、相关 Secret |
| MySQL 等三方凭据 | Secret 或 ExternalSecret |
| 持久化事件队列 | NATS JetStream；`deploy/nats/jetstream.yaml` 是从上游 Chart 生成的清单 |
| 部署与镜像分发 | Flux、Kustomize、Helm、OCI Registry |
| 证书 | cert-manager |

`Store` 已废弃。数据库实例、数据库、schema、账号由 CNPG 管理；字段映射和写入语义属于 Pipeline sink。

Pipeline 必须声明至少一个 sink；纯 raw tap Pipeline 不是当前支持的目标形态。如果后续需要只镜像不落库的场景，必须先显式调整该架构决策。

### 3.2 Pipeline 示例

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Pipeline
metadata:
  name: sensor-ingest
spec:
  ingress:
    gateway:
      apiGroup: gateway.networking.k8s.io
      kind: Gateway
      name: sensor-gateway
    route:
      apiGroup: gateway.networking.k8s.io
      kind: TCPRoute
      name: sensor-tcp
  taps:
    - name: vendor-raw-forward
      mode: Raw
      backend:
        apiGroup: core
        kind: Service
        name: vendor-receiver
        port: 9000
      failurePolicy: Ignore
      timeout: 2s
  parse:
    protocolRef: sl651
  sourceTopic: sensor.events
  sinks:
    - name: local-history
      type: PostgreSQL
      postgreSQL:
        database:
          apiGroup: postgresql.cnpg.io
          kind: Database
          name: axis-history
      publishesTopic: sensor.persisted
    - name: vendor-mysql
      type: MySQL
      sourceTopic: sensor.persisted
      mysql:
        secretRef:
          apiGroup: core
          kind: Secret
          name: vendor-mysql-credentials
        statement: |
          INSERT INTO device_metrics (...) VALUES (...)
          ON DUPLICATE KEY UPDATE ...
      delivery:
        mode: AtLeastOnce
        deadLetterTopic: sensor.mysql.dlq
```

示例只表达设计边界，最终 schema 以 `internal/apis` 和生成的 CRD 为准。

---

## 4. 目标代码结构

当前仓库仍处在新架构落地初期。新增代码必须放进目标结构，不要复活旧 CLI。

```text
axis/
├── cmd/axis/               # manager 入口和 version
├── internal/
│   ├── apis/               # Protocol / Pipeline / Subscription 类型
│   ├── controller/         # Operator reconcile 逻辑
│   ├── ingress/            # ProtocolLookup 和 raw tap 数据面入口
│   ├── event/              # topic / outbox / 投递语义抽象
│   └── sink/               # PostgreSQL、MySQL 等通用 sink 适配
├── sdk/                    # 独立 Go module，协议组件开发者使用
├── api/                    # CRD manifests、OpenAPI、协议组件接口定义
├── deploy/                 # Kustomize / Flux 安装材料
├── examples/               # 示例 Protocol 和 Pipeline
├── docs/                   # 架构和运维文档
├── go.mod
└── README.md
```

不要把具体工业协议实现放进 `internal/`。协议解析属于外部组件，Axis 只定义契约和引用方式。

---

## 5. 严格开发规则

### 5.1 语言与工具链

| 项目 | 要求 |
|---|---|
| Go 版本 | Go 1.22+（当前 `go.mod` 使用 1.27.0） |
| Module | `github.com/keveon/axis` |
| 依赖管理 | Go Modules |
| 格式 | `gofmt` 通过 |
| 静态检查 | `go vet ./...` 通过 |
| 测试 | `go test ./...` 通过 |

### 5.2 代码质量

- 所有新代码必须有测试。
- 行为变更必须同步更新 README、AGENTS.md、CRD 注释和示例。
- 错误必须包装上下文并可被 Controller 记录为可操作事件。
- 不引入密钥、密码、token、内部代号或公司专属信息。
- Operator reconcile 必须可重入；优先使用 ownerReference、status conditions 和幂等更新。

### 5.3 Conventional Commits

提交和 PR 标题使用 `<type>(<scope>): <description>`。

允许的 type：`feat`、`fix`、`docs`、`refactor`、`chore`、`test`、`ci`。

示例：

```text
feat(apis): add Protocol and Pipeline v1alpha1 types
feat(controller): reconcile Pipeline sinks
fix(ingress): preserve sniffed bytes for parser stream
docs(README): update K3s-native architecture
```

### 5.4 PR 检查重点

- 是否遵守 K3s-native 边界，避免重建自研 API Server、Scheduler、Agent 或 etcd 存储。
- 是否避免把基础能力硬编码进 Axis 核心。
- ProtocolLookup 的缓冲、超时、失败策略和背压是否明确。
- sink 的重试、幂等、死信和 outbox 语义是否正确。
- CRD 状态是否能反映实际健康和数据流状态。
- 数据面失败路径是否同时具备指标、日志或事件。
- 隔离环境是否只依赖内部 Registry。

---

## 6. 构建与测试

```bash
gofmt -w .
go vet ./...
go test ./...
go build -o bin/axis ./cmd/axis
```

引入 CRD 或 controller 后，还需要运行对应 manifest 生成、controller-gen 校验和集成测试。

---

## 7. 给 AI Agent 的执行要求

### 修改代码前

1. 先确认需求是否属于 Axis 领域语义，还是应交给 K8s 生态。
2. 先检查 `Protocol` / `Pipeline` / 目标组件的现有契约。
3. 不在核心中硬编码具体协议。
4. 不为临时同步需求重建 `Synclet` 或 `Store`；使用 Pipeline sink 和事件 topic。

### 落地功能时

1. 以“声明期望状态 → controller 调和”实现。
2. 状态必须包含 observed generation、conditions 和可诊断消息。
3. 数据面失败路径必须有指标、日志或事件可追踪。
4. 离线部署不能直连公网镜像或 Chart 源。

### 提交前

1. 运行第 6 节全部适用命令。
2. 为新逻辑添加单元测试；涉及 reconcile 或数据面时添加可重复集成测试。
3. 使用 Conventional Commits。

---

## 8. 参考资源

| 资源 | 链接 |
|---|---|
| 项目仓库 | https://github.com/keveon/axis |
| Go 文档 | https://go.dev/doc |
| Kubernetes Gateway API | https://gateway-api.sigs.k8s.io |
| Agentgateway | https://agentgateway.dev |
| CloudNativePG | https://cloudnative-pg.io |
| Conventional Commits | https://www.conventionalcommits.org |

---

*本文档是 Axis 架构决策和 AI 协作规则的唯一入口。其他文档与本文冲突时，以本文为准。*
