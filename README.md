<p align="center">
  <img src="https://raw.githubusercontent.com/keveon/axis/main/logo/logo-512.png" alt="Axis" width="128"/>
</p>

<p align="center">
  <strong>Axis（枢界）</strong>
</p>

<p align="center">
  部署在 K3s 上的声明式 IoT 数据平台。
</p>

<p align="center">
  <a href="https://golang.org" title="Go"><img src="https://img.shields.io/badge/Go-1.27-00ADD8?logo=go" alt="Go Version"/></a>
  <a href="https://www.mozilla.org/en-US/MPL/2.0/" title="License"><img src="https://img.shields.io/badge/License-MPL--2.0-orange" alt="License MPL-2.0"/></a>
  <a href="https://github.com/keveon/axis/releases" title="Release"><img src="https://img.shields.io/github/v/release/keveon/axis?color=green" alt="Release"/></a>
</p>

---

## Axis 是什么？

Axis 通过 Kubernetes Operator 编排 IoT 报文的接入、协议识别、解析、持久化和转发。它不再自建 API Server、调度器、节点 Agent、etcd 存储或 systemd 生命周期管理，而是复用 K3s 与云原生生态：

- **Gateway API + Agentgateway** 处理入口和路由。
- **CNPG** 管理 PostgreSQL。
- **NATS JetStream** 作为事件链路。
- **Flux + Kustomize + 内部 Registry** 支持隔离环境部署。
- Axis 只保留 `Protocol` 和 `Pipeline` 领域 CRD，后续按需增加 `Subscription`。

> Axis Operator 当前提供 alpha 数据面：启用 `--enable-sinks` 后，PostgreSQL Sink 会消费 Pipeline topic、写入目标表/语句，并在同一事务写入 outbox；outbox relay 按顺序发布到 `publishesTopic`。

## 架构

```mermaid
graph LR
    devices["传感器 / 前端设备"] --> gateway["Gateway API<br/>Agentgateway"]

    gateway --> ingress["Axis Ingress<br/>ProtocolLookup / raw tap"]
    gateway -- 固定端口已知协议 --> parser["Parser Service"]
    ingress -- 协议路由 --> parser

    parser --> events["sensor.events<br/>NATS JetStream"]

    events --> pgSink["PostgreSQL Sink"]
    pgSink --> pg[("CNPG PostgreSQL<br/>+ outbox")]
    pg --> persisted["sensor.persisted"]

    persisted --> mysql["MySQL Sink"]
    persisted --> notify["HTTP / Webhook / Subscription"]
    ingress -- raw tap --> vendor["第三方原始接收端"]
```

Axis Operator 调和 `Protocol` 与 `Pipeline`，把声明映射为 Gateway API route 引用、组件 Deployment/Service、配置和事件链路。

## 资源模型

| 资源 | 职责 |
|---|---|
| **Protocol** | 定义魔数字节、正则等识别规则，并引用协议解析器 Service |
| **Pipeline** | 声明入口 Route、raw tap、Parser、事件 topic、PostgreSQL/MySQL sink、投递语义和死信策略 |
| **Subscription**（规划） | 订阅持久化后的数据并投递到外部 HTTP、消息队列或数据库 |

Kubernetes 原生资源承担平台基础设施：

| 需求 | 资源 |
|---|---|
| 入口 | Gateway、HTTPRoute、TCPRoute、TLSRoute |
| 组件 | Deployment、StatefulSet、Service |
| PostgreSQL | CNPG `Cluster` 和 `Database` |
| 凭据 | Secret / ExternalSecret |
| 证书 | cert-manager |
| 部署 | Flux、Kustomize、Helm、内部 Registry |

`Store`、`Listener`、`Collector`、`Parser`、`Sink`、`Relay` 和 `Synclet` 不再是 Axis CRD。

## 数据流

### 协议识别与解析

```text
Gateway Listener
  → TCPRoute / UDPRoute / HTTPRoute
  → Axis Ingress / ProtocolLookup
  → Protocol 匹配
  → Parser Service
  → 事件 topic
```

共享端口由 Axis Ingress 缓冲前 N 字节并完成协议嗅探。`Protocol` 规则支持 Text/Base64 编码、Magic、Prefix、Regex、大小写和优先级。规则在进入数据面前预编译并校验，Base64 或正则写错会在加载 Protocol 时报错，而不是在连接处理中途失败。`requireBinary` 可在帧头规则命中后限定固定帧偏移的原始字节，用于区分共享帧头的协议变体。固定端口已经能唯一确定协议时，可以直接指向 Parser Service。

### 匹配语义

- 每条规则有一个最小匹配长度（Prefix/Magic 为偏移加值长度，Regex 为表达式可能匹配的最少字节数）。缓冲不足时该规则处于“待定”状态，不会判定为不匹配。
- 只要有任何规则处于待定状态，即使已有规则命中也会继续读取，避免较短的低优先级规则抢先。所有待定规则脱离待定后再按 `priority` 选择，数值小的优先；同优先级按 Protocol 列表顺序。
- Prefix/Magic 规则一旦缓冲前缀与期望值矛盾即被排除；当所有规则都被排除时立即拒绝，不再等待 `MatchTimeout`。Regex 规则无法做部分匹配判断，因此只要存在 Regex 规则，不匹配的流量会等待 `MatchTimeout`。Regex 规则应锚定完整帧头，避免写出 `^S` 这类会在首字节就命中的表达式。
- `MatchTimeout` 到期且没有规则命中时，连接进入显式拒绝路径（`ErrProtocolRejected`）。
- 超时和缓冲上限按当前 namespace 内参与匹配的 Protocol 计算：超时取最小值，缓冲取最大值。

TCP 嗅探产生的缓冲字节会与剩余流一起、按原始顺序交给 Parser。

### 原始 tap 失败策略

`Pipeline.spec.taps` 在嗅探前后都会收到完整原始流：

- `Ignore`：tap 连接或写入失败时静默丢弃，主链路不受影响。
- `Buffer`：写入失败时把待发数据暂存在内存，后续写入成功时一并补发；超过上限后丢弃并在流结束时报告错误，但不中断主链路。
- `Fail`：tap 连接、写入或关闭失败都会终止主链路并返回错误。

无论走哪条路径，tap 流都会在连接结束时关闭。

### 规约识别示例

`examples/protocols` 包含三个识别配置：

- HJ212-2017：ASCII 帧固定以 `##` 开头。
- SL651-2014 HEX/BCD 帧：固定以 `7E7E` 开头；示例限定标准水文站地址首字节 `00`。
- 农村污水监测 V1.2（SL651 变体）：同一 `7E7E` 帧头；示例按北京行政区划编码的地址首字节 `0xDD` 限定路由。

### 本地优先持久化

```text
Parser → ingress topic
PostgreSQL Sink → CNPG PostgreSQL + outbox
outbox → persisted topic
MySQL Sink / Subscription → persisted topic
```

PostgreSQL 写入和 outbox 写入同事务提交。relay 轮询 `axis_outbox_events` 表，按 `pipeline_name, sink_name, created_at, id` 顺序发布，并在成功后标记 `published_at`；事件 ID 同时作为 JetStream `Nats-Msg-Id` 幂等键。MySQL、HTTP 或订阅者只消费 `persisted` topic，并独立重试。三方数据库凭据保存在 Secret 中。

`--enable-sinks` 时可通过 `--event-system-url` 启用 NATS JetStream；留空使用内存实现。JetStream 默认创建 `AXIS_EVENTS` stream，subject 前缀为 `axis.`，并为每个 Pipeline sink 创建 durable pull consumer。

SinkRuntime 周期同步 `Pipeline`，新增、变更和删除都会更新 PostgreSQL consumer。运行状态通过 `SinksRunning` condition 与 Warning Event 上报，数据面失败使用 `axis_event_handler_failures_total`、`axis_event_dead_letters_total` 和 `axis_event_relay_failures_total` 指标记录。`deploy/nats/jetstream.yaml` 是由 NATS Chart `nats-2.15.3` 生成的 JetStream 清单；镜像已指向内部 Registry 占位符，隔离环境必须在同步时替换为实际内部 Registry。

### Outbox 表结构

`axis_outbox_events` 的核心字段如下：

| 字段 | 用途 |
|---|---|
| `id` | 持久化事件 ID，发布时作为 JetStream `Nats-Msg-Id` |
| `pipeline_name` / `sink_name` | 保证每个 Pipeline sink 的本地发布顺序 |
| `topic_name` / `payload` | persisted topic 和解析后的结构化记录 |
| `idempotency_key` | 下游消费或写入的幂等键 |
| `created_at` / `published_at` | 排序和 relay 完成标记 |

Schema 由 manager 启动时的 `EnsureSchema` 幂等创建。outbox DSN 通过 `--sink-outbox-dsn-file` 从挂载的 Secret 文件读取，不会出现在容器 args 或进程参数中；清单见 `examples/manager/outbox-credentials.yaml`，真实值由管理员或 ExternalSecret 填入，不要提交到 Git。NATS 地址不是凭据，由 `deploy/manager/nats.yaml` 中的 ConfigMap 提供。

### 原始转发

对于不支持重复发送的传感器，`Pipeline.spec.taps` 在 ingress 层复制原始字节流并转发给第三方接收端：

- HTTP 优先使用 Gateway API 标准的 request mirror。
- TCP/UDP raw tap 由 Axis Ingress 实现。
- tap 支持 `Ignore`、`Buffer` 和 `Fail` 失败策略，语义见「原始 tap 失败策略」。

`Pipeline` 必须声明至少一个 sink。纯 raw tap Pipeline 不是当前支持的目标形态。

解析后的数据转发不是 raw tap，而是普通 sink。

## 示例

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
      delivery:
        mode: AtLeastOnce
        deadLetterTopic: sensor.mysql.dlq
```

这是目标模型示例；CRD schema 定义在 `internal/apis` 中，manifests 位于 `api/crds`。

HTTP sink 允许 `http://`，以便在受控隔离内网中使用。启用 `secretRef` 时，凭据可能随请求进入明文链路；公网或不信任网络必须改用 `https://` 并另行审计传输安全策略。

## 隔离环境部署

Axis 面向多数节点没有公网的环境：

1. 所有镜像、Chart 和 Flux OCI artifact 同步到内部 Registry。
2. 可指定上游 Registry；隔离集群的联网节点运行本地 Registry 并从上游同步。
3. Flux `OCIRepository` 和 `HelmRepository` 只引用本地 Registry。
4. 联网节点通过 taint、`nodeSelector` 和 NetworkPolicy 限制。
5. cert-manager 控制器离线运行；ACME DNS-01 challenge Pod 调度到联网节点。
6. 内部证书使用 CA/SelfSigned issuer，公网证书使用 DNS-01。

## 开发

仓库目前处于架构迁移阶段：

```bash
gofmt -w .
go vet ./...
go test ./...
go build -o bin/axis ./cmd/axis
```

目标代码结构见 [AGENTS.md](./AGENTS.md)。

## 许可证

Axis（枢界）基于 [Mozilla Public License 2.0](https://www.mozilla.org/en-US/MPL/2.0/) 发布。
