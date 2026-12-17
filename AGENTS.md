# Axis — AI Agent 协作指南

Axis 是部署在 K3s 上的声明式 IoT 数据平台，以 Kubernetes Operator 的形式运行。设备通过 TCP 或 UDP 发送报文。Axis 接受连接，判断每个连接使用哪种协议，交给对应的解析器，再把解析结果写入数据库或转发到其他目标。

**本文档描述的是目标设计，代码正在按第 9 节的顺序迁移。** 当前代码实现的仍是旧设计（`Pipeline` 和 `Protocol` CRD、只校验引用的 Operator、尚未接入数据面的识别库、事件层和带事务性 outbox 的 PostgreSQL sink），还没有任何链路能端到端运行。`Receiver`、`Dispatcher` 和 `Sink` CRD 目前只存在于文档中，代码里尚未实现。本文中凡涉及这三个对象的描述，都是迁移完成后要达到的状态，不是现状。

---

## 1. 当前架构方向

### 1.1 平台模型

Axis 采用 **Kubernetes-native Operator** 模型：

- Kubernetes 是控制平面。Axis Operator 只调和 Axis 领域资源，并且必须真正创建和管理资源（Deployment、Service 等），不能只校验引用。
- Axis 不实现自研的 API Server、etcd 存储、调度器、节点 Agent 或 systemd 管理。
- 领域 CRD 只有三个：`Receiver`、`Protocol`、`Sink`。`Pipeline` 已取消。
- 设备流量通过普通的 Kubernetes `Service` 进入。Gateway API 是可选项，因为 Kubernetes 内置的 Ingress 只能路由 HTTP/HTTPS，不能路由 TCP/UDP。
- 组件之间只通过字节流和 topic 连接。没有任何一个 CR 负责编排另一个 CR。
- 解析结果写入 NATS JetStream topic，由 Sink 消费。
- 数据库不限定为某一种产品。后续要支持多种类型、多个实例的数据库；CloudNativePG（CNPG）只是 PostgreSQL 的一种可选管理方式，不是 Axis 的前提。
- 凭据保存在 Kubernetes `Secret` 或 ExternalSecret 中，不写入 CRD、Git 或日志。注入给组件时，采用 Kubernetes 的常规做法（见第 3.4 节）。
- HTTP 报文入口当前不支持，后续可以再增加。

### 1.2 隔离环境

Axis 必须能部署在多数节点没有公网的隔离环境：

- 所有镜像、Helm Chart 和 Flux OCI artifact 同步到内部 Registry。文档中的镜像地址统一使用占位符 `registry.internal.example.com`。
- 可指定上游 Registry；隔离集群中联网节点运行本地 Registry，从上游同步内容。
- 隔离集群中的 `OCIRepository`、`HelmRepository` 和镜像引用只指向本地 Registry。
- 联网节点使用 taint/toleration、`nodeSelector` 和 NetworkPolicy 隔离，只允许特定组件访问公网。
- cert-manager 控制器本身离线运行；ACME DNS-01 challenge Pod 调度到联网节点。
- 内部证书使用 cert-manager CA/SelfSigned issuer；只有公网证书使用 Let’s Encrypt DNS-01。

### 1.3 架构边界

Axis 核心不实现具体的工业协议或数据格式：

- 协议识别规则是 `Protocol` 对象中的数据，不由 Parser 进程提供识别接口。
- 协议解析由 `Protocol` 对象对应的 Parser 完成。Parser 是独立进程，可以用任何语言编写。
- Operator 负责把 CRD 映射为 Deployment、Service、注入的环境变量和 status。
- 通用平台能力交给 Kubernetes 原生资源、NATS、Flux、cert-manager 等生态组件。Gateway API 和 Agentgateway 是可选的入口方式。

识别规则必须是数据，不能设计成 Parser 的 API，原因有两点：

- Parser 进程不暴露识别接口，才能用任何语言编写，Axis 也不需要为每种语言定义并维护一套识别接口。
- 如果每条连接都要先调用一次 Parser 的识别接口，所有流量都会经过一个集中环节。这个环节位于热路径上，会成为性能瓶颈和单点故障。规则以数据形式存在时，Dispatcher 在本地内存中完成匹配。

| 允许的 CRD | 禁止恢复为 Axis CRD 的类型 |
|---|---|
| `Receiver`、`Protocol`、`Sink` | `Listener`、`Collector`、`Parser`、`Relay`、`Store`、`Synclet`、`Pipeline` |

`Parser` 不再是独立的对象或 CRD：一个 `Protocol` 就是它的 Parser。除非用户明确要求改变该架构决策，否则不得恢复右列中的任何类型。

Dispatcher 不是 CRD。它是 Axis 自带的内置组件，以 Deployment 和 Service 的形式随安装清单一起发布（见第 3.2 节），不由用户创建，也不是 Operator 运行后自己创建的。

---

## 2. 数据面设计

### 2.1 数据路径上的组件

所有组件只通过字节流和 topic 连接，没有 CR 编排另一个 CR。

| 组件 | 形态 | 职责 |
|---|---|---|
| Receiver | CRD，对应 Operator 生成的 Deployment 和 Service | 在一个端口上接受设备连接并转发。不包含协议知识，不做规则匹配 |
| Dispatcher | Axis 内置组件：Deployment（2 副本）和 ClusterIP Service，不是 CRD | 读取连接开头的字节，在 Receiver 所在命名空间内所有 `Protocol` 的全部规则中按优先级匹配，把整条连接交给获胜规则所属 `Protocol` 的 Service。没有匹配，或 Parser 无法连接时，自己把原始字节写入死信 topic |
| Protocol | CRD，同时也是部署单元 | 既声明如何识别协议，又声明 Parser 镜像并对应运行中的 Parser。用户只编写 `Protocol` 对象，Operator 生成它的 Deployment 和 Service |
| Sink | CRD | 读取 topic，写入数据库或其他目标 |

```text
(a) 设备 → Receiver → Service/<protocol> → Parser → 输出 topic → Sink
(b) 设备 → Receiver → Dispatcher → Service/<protocol> → Parser → 输出 topic → Sink
    无匹配，或 Parser 无法连接：Dispatcher → 死信 topic → Sink
```

没有单独的 Fallback 组件：Dispatcher 自己承担死信写入。

### 2.2 Receiver 的两种模式

| 模式 | 用户声明 | 行为 |
|---|---|---|
| 指定协议 | `spec.protocolRef` 指向一个 `Protocol` | 每条连接直接转发到该 `Protocol` 的 Service，不做识别 |
| 未指定协议 | 不设置 `spec.protocolRef` | 每条连接交给 Dispatcher 的 Service，由 Dispatcher 识别 |

Receiver 不包含协议知识，也不做规则匹配。路由规则不允许写进 Receiver。

`Receiver` 的 `spec.transport`（`TCP` 或 `UDP`）必须与它引用的 `Protocol` 的 `spec.transport` 一致，Operator 负责校验。

### 2.3 移交保证

交给 Parser 的连接必须是设备的字节流本身，逐字节一致、顺序不变：

- Receiver 与 Dispatcher 之间有一个固定长度的小头部：magic、version、length，随后是一段 JSON，包含 `receiver`、`namespace`、`transport`、`remoteAddr`、`receivedAt`。
- Dispatcher 在嗅探之前读取并消费这个头部，绝不把它发给 Parser。
- 在指定协议的模式下，Receiver 不写入这个头部。
- Receiver 和 Dispatcher 都必须双向转发，因为 SL651 这类协议需要回复帧，设备收不到回复会重发。

### 2.4 Dispatcher 路由规则

Dispatcher 维护一张路由表，其中是 Receiver 所在命名空间内所有 `Protocol` 的已编译规则。`Protocol` 变化时，Dispatcher 热加载路由表，不需要重启。

**匹配的单位是规则，不是 `Protocol`。** `priority` 是规则（`spec.rules[]`）上的字段，不是 `Protocol` 级别的字段：

- 命名空间内每个 `Protocol` 的每条规则都是候选。
- 多条规则命中时，`priority` 数值最小的规则获胜。
- `priority` 相同时，获胜的是所属 `Protocol` 的「命名空间/名称」排序靠前的规则；同一个 `Protocol` 内部，声明在前的规则获胜。

| 情况 | 处理方式 |
|---|---|
| 命名空间范围 | 只匹配 Receiver 所在命名空间内的 `Protocol` |
| 优先级 | 规则的 `priority` 数值越小优先级越高 |
| 不同 `Protocol` 的两条规则 `priority` 相同 | 两者都参与匹配；按上面的顺序确定性地选择。Operator 发出名为 `PriorityCollision` 的 Warning 事件，不拒绝对象 |
| 匹配成功但 Parser 未就绪、Service 无法连接 | 仍然参与匹配；连接以 `ParserUnreachable` 为原因写入死信 |
| 规则无法编译 | 该规则所属 `Protocol` 不进入路由表，status 报告 `RulesValid=False` |
| 没有任何规则匹配 | 连接以 `NoMatch` 或 `MatchTimeout` 为原因写入死信，见第 2.5 节 |

`PriorityCollision` 警告针对的是同一命名空间内、属于**不同** `Protocol`、`priority` 数值相同且 `kind` 可能重叠的两条规则。它只是警告：两条规则都照常参与匹配。

禁止跳过未就绪的 `Protocol`。滚动更新 nwjc 期间，它的报文会被错误地交给 sl651-2014 的 Parser。

每条连接遍历所有规则是可以接受的：目前只有三个协议，匹配耗时在微秒级。

#### 识别算法（目标行为）

**以下是修复已知缺陷之后的目标行为。当前代码还不按这种方式工作**：`internal/ingress/protocol.go` 中的 `matchBinaryQualifier` 在 `requireBinary` 所需的字节尚未到达时返回「不匹配」，而不是「待定」（缺陷说明和修复方法见第 9 节，修复是实施顺序的第 1 步）。在第 1 步完成之前，不要把现有识别代码复用到 Dispatcher。

1. **待定。** 一条规则在它所需的最少字节数到达之前处于「待定」状态。`Prefix` 和 `Magic` 的最少字节数是偏移量加上值的长度；带 `requireBinary` 的规则，最少字节数还要把各个限定条件的 `offset + length` 计算在内，取其中最大者；`Regex` 的最少字节数是表达式可能匹配的最少字节数。
2. **提前排除。** `Prefix` 和 `Magic` 规则把缓冲区与期望值逐字节比较，一旦出现不同的字节就排除，不再等待更多数据。
3. **`Regex` 不能提前排除。** `Regex` 规则在最少字节数到达之前无法判断，只能保持待定。因此只要路由表里有 `Regex` 规则，未匹配的流量通常会一直等到匹配超时。
4. **大小写。** `Magic` 始终区分大小写。`caseInsensitive` 只对 `Prefix` 和 `Regex` 生效。
5. **选定。** 一旦不再有待定的规则，就在已命中的规则中按上面的优先级顺序选定获胜规则。

规则字段保持现状：

- 规则（`spec.rules[]`）：`kind`（`Magic`、`Prefix`、`Regex`）、`value`、`encoding`（`Text`、`Base64`，默认 `Text`）、`offset`（仅 `Magic` 使用）、`caseInsensitive`、`priority`（默认 100）和 `requireBinary`（限定条件列表，每项包含 `offset`、`value`、`length`，`length` 默认 1）。
- `Protocol` 级别：`bufferSize`（默认 4096）和 `matchTimeout`（默认 5s）。

`bufferSize` 和 `matchTimeout` 按**命名空间内进入路由表的 `Protocol`** 计算，不是逐个 `Protocol` 各用各的：匹配超时取其中最小的值，缓冲区大小取其中最大的值；没有任何 `Protocol` 设置时，回落到默认值（匹配超时 5s，缓冲区 4096 字节）。

nwjc 是 SL651 的地区变体，两者的报文都以 `7E 7E` 开头。两者的规则都用 `requireBinary` 区分：nwjc 的规则在偏移量 2 处要求字节为 `0xDD`，`priority` 为 100；sl651-2014 的规则在偏移量 2 处要求字节为 `0x00`，`priority` 为 110。hj212 的规则 `priority` 同样是 100，它与其他两个协议不共享报文头，所以不冲突。

这样区分带来一个结果：以 `7E 7E` 开头、但地址首字节既不是 `0xDD` 也不是 `0x00` 的帧，不匹配任何规则，会以 `NoMatch` 为原因写入死信。

### 2.5 投递与死信语义

死信由 Dispatcher 写入一个专用的 JetStream stream：

- **写入方式**：Dispatcher 通过一个有界的内存队列写入，默认容量 1024 条。存储变慢或不可用时，不会阻塞已接受的流量。
- **语义**：尽力而为，不保证送达。队列已满、NATS 不可用或 stream 已满时，记录被丢弃并计数。
- **stream**：名为 `AXIS_DEADLETTER`，绑定通配 subject `axis-deadletter.>`，保留 7 天，最大 1 GiB，`DiscardOld`。
- **subject 不重叠**：现有的 `AXIS_EVENTS` stream 已经拥有 `axis.>`，两个 stream 的 subject 不能重叠，所以死信使用 `axis-deadletter.>`。
- **大小限制**：每条记录最多保存 8 KiB 原始字节，超出部分截断并标记。

Dispatcher 把每条记录发布到一个**具体的** subject，而不是通配模式：`axis-deadletter.<namespace>.<receiver>.<reason>`。

每条死信记录包含以下字段：`schemaVersion`、`id`、`reason`、`transport`、`receiver`、`namespace`、`remoteAddr`、`receivedAt`、`protocol`、`bytesTotal`、`bytesStored`、`truncated`、`payload`（base64）、`message`。

`reason` 的取值只有下面四个：

| 原因 | 含义 |
|---|---|
| `NoMatch` | 每条规则都在命中之前被排除；或者达到了缓冲区上限；或者匹配超时已到，并且没有任何规则还在待定 |
| `MatchTimeout` | 匹配超时已到，并且至少有一条规则仍在待定（等待更多字节） |
| `ParserUnreachable` | 有规则命中，但无法建立到该 `Protocol` 的 Service 的连接 |
| `ParserClosedMidStream` | 设备一侧还在发送时，Parser 关闭了连接。记录只保存 Parser 关闭之后从设备读到的字节（受单条记录上限限制），`bytesTotal` 是到目前为止收到的总字节数 |

原始报文可能包含设备地址，因此不得把 `payload` 写入日志。

Sink 读取死信 topic 的方式与读取普通 topic 相同：把 `sourceTopic` 设为一个具体的 subject（例如 `axis-deadletter.sensors.device-ingress.NoMatch`），或者 Sink 实现支持的通配模式。按 subject 过滤消费的 Sink 今天只支持具体 subject，所以示例中使用通配模式 `axis-deadletter.<namespace>.>`；对通配模式的支持属于实施顺序的第 8 步。

### 2.6 滚动更新与投递保证

- `Protocol` 或 Dispatcher 的滚动更新会中断正在处理的连接，这一点已被接受。
- Parser 的终止宽限期是 60 秒。Parser 必须在终止前至少发布一次它已经接收到的内容。

### 2.7 UDP 规则

- 一个数据报是自包含的，所以指定了 `Protocol` 的 Receiver 可以把数据报直接发送给该 `Protocol`，不经过 Dispatcher。
- 数据报通过 TCP 发送给 Parser，格式是 4 字节的大端长度值，后跟数据报的内容。Parser 不需要打开 UDP socket。
- 因为同一个 Parser 镜像可能同时服务 TCP 和 UDP 两种传输，Parser 必须读取 Operator 注入的 `AXIS_INPUT_FRAMING` 来判断输入的分帧方式，见第 3.4 节。

### 2.8 原始转发（tap）

原始转发是指把原始字节流复制给第三方接收端。有些前端传感器不支持重复发送，需要这种能力。

这项能力当前不可用，`Receiver`、`Protocol` 和 `Sink` 都不提供它。后续会基于 Dispatcher 重建。在重建完成之前，不要在文档或代码中把它描述为已有功能。

---

## 3. CRD 与 Kubernetes 资源分工

### 3.1 CRD 职责

| Axis CRD | 职责 | 不承担的职责 |
|---|---|---|
| `Receiver` | 声明监听端口、传输协议，以及可选的 `protocolRef` | 协议识别、规则匹配、协议解析、存储 |
| `Protocol` | 声明传输协议、Parser 镜像、识别规则（`rules`，`priority` 在每条规则上）和可选的 `outputTopic`，并对应运行中的 Parser；用户只写这个对象 | 管理其他 CR、数据库管理、凭据保存 |
| `Sink` | 读取 topic，写入数据库或其他目标 | 数据库实例管理、协议解析 |

`Protocol` 的 `spec` 字段（平铺在 `spec` 下，没有 `parser` 子块）：

| 字段 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `transport` | 是 | `TCP` | `TCP` 或 `UDP`。必须存在，Operator 据此告诉 Parser 输入如何分帧（第 3.4 节），并校验 `Receiver` 的传输协议是否一致 |
| `rules[]` | 是 | 无 | `kind`、`value`、`encoding`、`offset`、`caseInsensitive`、`priority`、`requireBinary[]`，与今天的字段相同 |
| `image` | 是 | 无 | Parser 镜像 |
| `replicas` | 否 | 1 | 最小值为 0 |
| `resources` | 否 | 无 | `corev1.ResourceRequirements` |
| `env` | 否 | 无 | `corev1.EnvVar` 列表，只放该协议特有的设置 |
| `outputTopic` | 否 | `axis.<namespace>.<protocol name>` | 输出 topic |
| `bufferSize` | 否 | 4096 | 与今天相同 |
| `matchTimeout` | 否 | 5s | 与今天相同 |

### 3.2 Kubernetes 原生资源映射

| 需求 | 资源 |
|---|---|
| 设备流量入口 | 普通 Kubernetes `Service`（TCP/UDP）；Gateway API 可选 |
| Dispatcher | Axis 内置的 Deployment（2 副本、`maxUnavailable: 0`）、ClusterIP Service 和 PodDisruptionBudget。这三者都属于安装清单，由安装过程创建，不由 Operator 创建 |
| 协议解析组件（Parser） | Operator 为每个 `Protocol` 生成的 Deployment 和 Service |
| 数据库集群和业务数据库 | 由外部系统管理；PostgreSQL 可以使用 CNPG 的 `Cluster`、`Database` 和相关 `Secret` |
| MySQL 等第三方凭据 | `Secret` 或 ExternalSecret |
| 持久化事件队列 | NATS JetStream；`deploy/nats/jetstream.yaml` 是从上游 Chart 生成的清单 |
| 死信队列 | 专用的 JetStream stream `AXIS_DEADLETTER` |
| 部署与镜像分发 | Flux、Kustomize、Helm、OCI Registry |
| 证书 | cert-manager |

`Store` 已废弃。数据库实例、数据库、schema 和账号由外部系统管理；`Sink` 只负责写入。

Operator 生成的对象按下面的规则命名：

- Parser：Deployment 名为 `<protocol>-parser`，Service 名为 `<protocol>`，端口 9000，`targetPort` 为 `parser`。
- Receiver：Deployment 名为 `<receiver>-receiver`，Service 名为 `<receiver>`，`port` 和 `targetPort` 都是 `spec.port`。
- Dispatcher：Deployment 和 Service 都名为 `axis-dispatcher`，位于 `axis-system` 命名空间，Service 端口 9100。

Sink 类型中，`PostgreSQL` 的实现在现有代码中已经存在。`MySQL`、`HTTP` 和 `NATS` 三种类型今天只在旧的 `Pipeline` CRD 中声明，没有实现；新的 `Sink` CRD 尚未编写，它是否包含这三种类型属于待实现项。迁移后，使用未实现类型的 Sink 必须报告 `Ready=False`，原因为 `SinkTypeNotImplemented`；它不能在什么都不做的情况下显示为健康。

### 3.3 Operator 生成的对象与 status

| CRD | Operator 生成的对象 | status 报告内容 |
|---|---|---|
| `Receiver` | Deployment、Service | `observedGeneration`；`conditions`：`ProtocolResolved`、`DispatcherAvailable`、`Ready` |
| `Protocol` | Deployment、Service，以及注入的环境变量 | `observedGeneration`；`conditions`：`RulesValid`、`Deployed`、`Ready` |
| `Sink` | Deployment、ServiceAccount，以及授权该 ServiceAccount 更新自己 status 的 Role | `observedGeneration`；`conditions`：`TargetResolved`、`Running`、`Ready` |

各条件的含义：

- `Receiver`
  - `ProtocolResolved`：未设置 `protocolRef` 时为 True，原因为 `NotRequired`。设置了 `protocolRef` 时，引用的 `Protocol` 不存在则为 False，原因为 `ProtocolNotFound`；引用的 `Protocol` 的 `RulesValid` 为 False，则原因为 `ProtocolInvalid`。
  - `DispatcherAvailable`：设置了 `protocolRef` 时为 True，原因为 `NotRequired`。否则反映 Dispatcher 的 Service 是否有就绪的端点，由 Operator 观察。
  - `Ready`：在指定协议的模式下，引用的 `Protocol` 规则无效会让 `Receiver` 变为不就绪。这是因为该模式的连接绕过 Dispatcher，没有别的环节能暴露这个问题。
- `Protocol`
  - `RulesValid`：规则能否编译。
  - `Deployed`：Deployment 和 Service 存在，并且与期望状态一致。
  - `Ready`：`Deployed` 为 True，并且至少有一个副本可用；否则原因为 `ParserNotAvailable`。
- `Sink`
  - `TargetResolved`：写入目标可以解析。
  - `Running`：由 Operator 根据 Sink Deployment 的可用副本写入，原因为 `SinkStarting` 或 `SinkRuntimeFailed`。
  - `Ready`：类型未实现时为 False，原因为 `SinkTypeNotImplemented`。

每个 Sink 使用自己的 ServiceAccount，它只能更新自己这个 Sink 的 status。Operator 通过 Role 授予这项权限，不让 Sink 共用 Operator 的 ServiceAccount。

Sink 的 PostgreSQL 实现要读取数据库凭据。凭据来自 `Secret`，不进入 CRD。

`Sink` 对象就是一个 Sink，没有 `sinks` 列表。PostgreSQL 类型的字段：

| 字段 | 必填 | 说明 |
|---|---|---|
| `spec.sourceTopic` | 是 | 读取的 topic |
| `spec.publishesTopic` | PostgreSQL 类型必填 | 写入成功后，在同一事务中写入 outbox 的事件发往的 topic |
| `spec.delivery.deadLetterTopic` | PostgreSQL 类型必填 | 投递失败记录的 topic（字段名 `deadLetterTopic`），与第 2.5 节的协议死信 stream 是两回事 |
| `spec.postgreSQL.database` | 是 | CNPG `Database` 的引用 |
| `spec.postgreSQL.secretRef` | 否 | 保存凭据的 `Secret` |
| `spec.postgreSQL.schema`、`table`、`statement` | 否 | 与今天的代码同名；`table` 和 `statement` 互斥 |

`spec.postgreSQL` 不包含 `host`、`port` 或数据库连接字符串字段。不经 CNPG 连接数据库是第 8 步的工作（见第 9 节）。

### 3.4 Parser 契约

Parser 通过环境变量接收配置，不暴露识别接口：

| 环境变量 | 内容 |
|---|---|
| `AXIS_PORT` | Parser 监听的端口。由 Operator 分配，当前为 9000 |
| `AXIS_INPUT_FRAMING` | 输入的分帧方式：`stream` 表示原始字节流，由 Parser 自己分帧（`transport: TCP`）；`lengthPrefix` 表示每一帧都是 4 字节的大端长度值后跟一个数据报（`transport: UDP`）。Parser **必须**读取这个变量，因为同一个镜像可能服务任一种传输 |
| `AXIS_NATS_URL` | NATS 地址 |
| `AXIS_NATS_USER` | NATS 用户名 |
| `AXIS_NATS_PASSWORD` | NATS 密码 |
| `AXIS_PROTOCOL_NAME` | 协议名称 |
| `AXIS_OUTPUT_SUBJECT` | 输出 topic |

Parser 只向自己的输出 topic 发布消息。输出 topic 默认是 `axis.<namespace>.<protocol name>`。

NATS 凭据通过环境变量传递，不挂载文件：这是对任何语言都最简单的约定。Operator 从一个 `Secret` 生成这几个环境变量，使用 `valueFrom.secretKeyRef`，所以凭据的值不会写进 `Protocol` 对象。

安全说明：通过 `valueFrom.secretKeyRef` 注入的环境变量，对于能读取 Pod spec 的人是可见的。这是 Kubernetes 对「来自 Secret 的环境变量」的常规行为，不是 Axis 额外引入的风险；需要避免这种情况时，应限制读取 Pod 的权限。

Receiver 的环境变量（`AXIS_LISTEN_PORT`、`AXIS_TRANSPORT`、`AXIS_UPSTREAM_MODE`、`AXIS_UPSTREAM_HOST`、`AXIS_UPSTREAM_PORT`、`AXIS_RECEIVER_NAME`、`AXIS_NAMESPACE`）以及 Dispatcher 的参数（`AXIS_DIAL_TIMEOUT` 默认 3s、`AXIS_IDLE_TIMEOUT` 默认 300s、`AXIS_DEADLETTER_QUEUE` 默认 1024）在 `docs/design.md` 中定义。

### 3.5 示例

以下示例不含 `Pipeline`，只使用三个 CRD。它表达设计边界，不是可直接应用的清单；字段名以最终的 `internal/apis` 和生成的 CRD 为准。

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Receiver
metadata:
  name: device-ingress
  namespace: sensors
spec:
  port: 9000
  transport: TCP
  # 未设置 protocolRef：连接交给 Dispatcher 识别。
---
apiVersion: axis.keveon.com/v1alpha1
kind: Receiver
metadata:
  name: hj212-ingress
  namespace: sensors
spec:
  port: 9201
  transport: TCP
  # 设置 protocolRef：连接直接交给该 Protocol 的 Service，不经过 Dispatcher。
  protocolRef: hj212
---
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: nwjc
  namespace: sensors
spec:
  transport: TCP
  image: registry.internal.example.com/parsers/nwjc:<tag>
  rules:
    - kind: Magic
      value: "fn4="            # 报文开头的两个字节 7E 7E
      encoding: Base64
      priority: 100
      requireBinary:
        - offset: 2
          value: "3Q=="        # 偏移量 2 处的字节为 DD
          length: 1
  # outputTopic 省略，默认为 axis.sensors.nwjc。
---
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: sl651-2014
  namespace: sensors
spec:
  transport: TCP
  image: registry.internal.example.com/parsers/sl651-2014:<tag>
  rules:
    - kind: Magic
      value: "fn4="            # 报文开头的两个字节 7E 7E
      encoding: Base64
      priority: 110
      requireBinary:
        - offset: 2
          value: "AAA="        # 偏移量 2 处的字节为 00；length 为 1，只比较第一个字节
          length: 1
  # outputTopic 省略，默认为 axis.sensors.sl651-2014。
---
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: hj212
  namespace: sensors
spec:
  transport: TCP
  image: registry.internal.example.com/parsers/hj212:<tag>
  rules:
    - kind: Prefix
      value: "##"              # 报文以两个 # 开头，与其他两个协议不共享报文头
      priority: 100            # 与 nwjc 相同的优先级，但两者不会同时命中
---
apiVersion: axis.keveon.com/v1alpha1
kind: Sink
metadata:
  name: nwjc-history
  namespace: sensors
spec:
  type: PostgreSQL
  # 读取 Parser 的输出 topic。
  sourceTopic: axis.sensors.nwjc
  # PostgreSQL 类型必须设置 publishesTopic。
  publishesTopic: axis.sensors.nwjc.persisted
  postgreSQL:
    # database 引用一个 CNPG Database；secretRef 指向保存凭据的 Secret。
    # 这些字段的写法与现有代码一致，具体取值由部署环境决定，本示例不给出。
    schema: public
    table: measurements
  delivery:
    # 投递失败记录的 topic（字段名 deadLetterTopic），与协议死信 stream 是两回事。
    # PostgreSQL 类型必须设置。
    deadLetterTopic: axis.sensors.nwjc-history.failed
```

上面的对象由用户编写。Operator 根据它们生成以下对象，用户不需要编写：

- `Receiver`：`device-ingress` 生成名为 `device-ingress-receiver` 的 Deployment 和名为 `device-ingress` 的 Service（端口 9000）；`hj212-ingress` 同样生成名为 `hj212-ingress-receiver` 的 Deployment 和名为 `hj212-ingress` 的 Service（端口 9201）。
- 每个 `Protocol`：名为 `<protocol name>-parser` 的 Deployment，以及名为 `<protocol name>` 的 Service（端口 9000，`targetPort` 为 `parser`），还有第 3.4 节列出的环境变量。
- `Sink`：名为 `nwjc-history` 的 Deployment，读取 `axis.sensors.nwjc`。

---

## 4. 目标代码结构

仓库目前仍处在架构迁移初期。新增代码必须放进目标结构，不要复活旧的 `Pipeline`、Axis Ingress 或 Synclet。

不要把具体工业协议的实现放进 `internal/`。协议解析属于 `Protocol` 对象对应的独立 Parser，Axis 只定义契约和移交方式。

```text
axis/
├── cmd/
│   ├── operator/           # [规划] Operator 入口；当前入口是 cmd/axis，待迁移
│   ├── receiver/           # [规划] Receiver 入口
│   └── dispatcher/         # [规划] Dispatcher 入口
├── internal/
│   ├── apis/               # [已有，待改] 当前是 Protocol / Pipeline 类型，目标为 Receiver / Protocol / Sink
│   ├── controller/         # [已有，待改] 当前只校验引用，目标为生成并管理 Deployment 和 Service
│   ├── identify/           # [已有] 共享识别库，Operator 校验和 Dispatcher 匹配共用
│   ├── receiver/           # [规划] Receiver 转发逻辑
│   ├── dispatcher/         # [规划] 路由表、热加载、连接移交和死信写入
│   ├── deadletter/         # [规划] 死信记录和写入
│   ├── event/              # [已有] topic / outbox / 投递语义抽象
│   └── sink/               # [已有，待改] 当前是 PostgreSQL sink，目标为按 Sink CRD 启动的 sink
├── sdk/                    # [已有] 独立 Go module，协议组件开发者使用
├── api/                    # [已有] CRD manifests、OpenAPI、协议组件接口定义
├── deploy/                 # [已有] Kustomize / Flux 安装材料
├── examples/               # [已有，待改] 当前是 Protocol 和 Pipeline 示例，目标为 Receiver / Protocol / Sink
├── docs/                   # [规划] 架构和运维文档
├── go.mod
└── README.md
```

识别代码在共享库 `internal/identify` 中。`internal/ingress` 只剩 TCP 转发代码（`tcp.go`），会在实施顺序第 6 步改造为 Dispatcher 中继的一部分。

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
feat(apis): add Receiver, Protocol and Sink v1alpha1 types
feat(controller): generate Deployment and Service for Protocol
fix(identify): report incomplete when qualifier bytes have not arrived
feat(dispatcher): hot-reload the routing table
feat(deadletter): write unmatched connections to the dead letter stream
docs(README): update K3s-native architecture
```

### 5.4 PR 检查重点

- 是否遵守 Kubernetes-native 边界，避免重建自研 API Server、Scheduler、Agent 或 etcd 存储。
- 是否避免把基础能力硬编码进 Axis 核心。
- Receiver 是否仍然不含协议知识；是否出现了写在 Receiver 里的路由规则。
- Dispatcher 的优先级、同优先级顺序、命名空间范围和对未就绪 `Protocol` 的处理，是否与第 2.4 节一致；`priority` 是否仍定义在规则上而不是 `Protocol` 上。
- 移交是否保持字节流不变；Receiver 与 Dispatcher 之间的头部是否没有被发给 Parser。
- 死信队列是否有界，丢弃是否计数，`payload` 是否没有出现在日志中。
- 是否记录指标、日志或事件，数据面失败路径是否可追踪。
- sink 的重试、幂等、死信和 outbox 语义是否正确。
- 未实现的 Sink 类型是否报告 `SinkTypeNotImplemented`，而不是显示为就绪。
- CRD 状态是否能反映实际健康和数据流状态。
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
2. 先检查 `Receiver` / `Protocol` / `Sink` / 目标组件的现有契约。代码中的 `Pipeline` 是待移除的旧设计，不要基于它添加功能，也不要复活它。
3. 不在核心中硬编码具体协议。
4. 不为临时同步需求重建 `Synclet` 或 `Store`；使用 Sink 和事件 topic。

### 落地功能时

1. 以“声明期望状态 → controller 调和”实现。Operator 必须创建并管理资源，不能只校验引用。
2. 状态必须包含 observed generation、conditions 和可诊断消息。
3. 数据面失败路径必须有指标、日志或事件可追踪。
4. 离线部署不能直连公网镜像或 Chart 源。
5. 遇到未实现的 Sink 类型（`MySQL`、`HTTP`、`NATS`）时，必须让该 Sink 报告 `Ready=False`、原因为 `SinkTypeNotImplemented`。不能静默接受，也不能让它看起来健康。
6. 不要把具体协议的实现放进核心。协议规则是 `Protocol` 对象中的数据，协议解析在独立的 Parser 中。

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
| Kubernetes Gateway API（可选） | https://gateway-api.sigs.k8s.io |
| Agentgateway（可选） | https://agentgateway.dev |
| CloudNativePG（可选） | https://cloudnative-pg.io |
| Conventional Commits | https://www.conventionalcommits.org |

---

## 9. 实施顺序

每一步完成并通过测试后，再开始下一步。

**第 1 步是首先必须完成的工作。** 在它完成之前，不要把现有识别代码复用到 Dispatcher。

| 步骤 | 内容 |
|---|---|
| 1 | 修复识别缺陷并添加回归测试，见下文。 |
| 2 | 把识别代码抽取为共享库，供 Operator 校验和 Dispatcher 匹配使用。 |
| 3 | 把 CRD 改为 Receiver、Protocol 和 Sink，移除 Pipeline；Operator 开始生成 Deployment 和 Service。 |
| 4 | 实现 Dispatcher 的路由表和热加载。 |
| 5 | 实现死信写入。 |
| 6 | 实现 Receiver 和 Dispatcher 的入口。 |
| 7 | 制作镜像和清单，在真实的 K3s 集群上跑通最小的端到端路径。 |
| 8 | 实现由 Sink CRD 启动的 Sink。 |

第 1 步的缺陷说明：嗅探器一次读取一个字节。`7E 7E DD ...` 这样的帧在读取 2 个字节后被拒绝，因为此时偏移量 2 处的字节还没有到达，`matchBinaryQualifier` 却返回了「不匹配」。同时加载 nwjc 和 sl651-2014 两个示例时，nwjc 的帧不会交给 nwjc 的 Parser：如果 sl651-2014 不带 `requireBinary` 限定，帧会被交给 sl651-2014 的 Parser；如果带上限定（即 `examples/protocols/sl651.yaml` 当前的写法），所有规则都被排除，帧被整体拒绝。两种结果都是错的。

第 1 步的修复方法：

- 编译规则时，把每个 `requireBinary` 限定条件的 `offset + length` 计入该规则的最少字节数。
- `matchBinaryQualifier` 和 `matchCompiledRule` 在所需字节尚未到达时都返回「未完成」（`ErrIncompletePayload`），而不是「不匹配」。
- 回归测试通过 `SniffProtocol` 逐字节输入 `7E 7E DD 11 22`，断言 nwjc 获胜；并且在同时加载带 `00` 限定的 sl651-2014 时，也要断言 nwjc 获胜。一次性传入完整报文的测试无法发现这个缺陷，不能作为回归测试。

第 8 步同时处理下面几件事：

- `internal/event` 的指标标签 `pipeline` 改为 `sink`。Pipeline 被移除后，这个标签不再有对应的对象。这是破坏性变更：依赖 `pipeline` 标签的仪表盘和告警规则都需要修改。
- Sink 对 `axis-deadletter.<namespace>.>` 这类通配 `sourceTopic` 的支持。
- PostgreSQL Sink 的连接方式与 CNPG 解耦（不经 CNPG 连接数据库）。在此之前，PostgreSQL Sink 只能通过 `spec.postgreSQL.database` 引用 CNPG `Database` 来连接。

### 迁移时删除的 Operator 参数

outbox relay 运行在每个 Sink 自己的进程内（每个 Sink 一个 relay），不在 Operator 中运行。Operator 不连接任何数据库。因此下面这些参数随 `Pipeline` 一起删除，`deploy/manager/deployment.yaml` 中的 `args` 同步修改：

- `--enable-sinks`
- `--sink-outbox-dsn-file`
- `--sink-outbox-dsn`
- `--event-system-url`：只有在 Operator 需要 NATS 时才保留。迁移后 Operator 不需要 NATS，所以一并删除。

Operator 的 RBAC 规则同步调整：

- 删除 `poddisruptionbudgets`。Dispatcher 的 PodDisruptionBudget 属于安装清单（第 3.2 节），不由 Operator 管理。
- 保留：`protocols`、`receivers`、`sinks` 及其 `status` 和 `finalizers`；`deployments`、`services`、`events`（`create` 和 `patch`）、`secrets`（`get`）、`leases`，以及需要时对命名空间的 watch。

---

*本文档是 Axis 架构决策和 AI 协作规则的唯一入口。其他文档与本文冲突时，以本文为准。*
