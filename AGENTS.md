# Axis — AI Agent 协作指南

Axis 是部署在 K3s 上的声明式 IoT 数据平台，以 Kubernetes Operator 的形式运行。设备通过 TCP 或 UDP 发送报文。Axis 接受连接，判断每个连接使用哪种协议，交给对应的解析器，再把解析结果写入数据库或转发到其他目标。

**本文档描述的是目标设计，代码正在按第 9 节的顺序迁移，第 1～5 步已完成。** 当前代码的状态：`internal/apis/v1alpha1` 是 `Receiver`、`Protocol`、`Parser`、`Sink` 四个类型，`Pipeline` 已删除；`internal/identify` 是共享识别库，含帧头声明的编译、预编译的 `CompiledRoutingTable` 和拒绝原因 `NoMatch`/`MatchTimeout`；`internal/dispatcher.RoutingTable` 用 informer 按命名空间维护路由表并热加载；`internal/protocolcore` 和 `cmd/protocol-core` 是 Protocol 核心进程：帧头预解析、Parser 注册、Detector 询问、按 priority 选择、连接移交，`NoParser` 和 `ParserClosedMidStream` 死信进入有界队列；`internal/deadletter` 有记录格式和队列，JetStream 写入尚未接入（第 6 步，当前是只记日志的 sink）；Operator 为 Protocol 生成核心进程的 Deployment 和 Service，为 Parser、Receiver 生成 Deployment 和 Service，为 Sink 生成 Deployment、ServiceAccount 和 Role。**还没有任何链路能端到端运行**：Receiver 和 Dispatcher 的镜像尚未实现（第 6～8 步），核心进程镜像也还没有制作（第 8 步），Operator 生成的 Deployment 引用这些镜像时会停在 `ImagePullBackOff`。本文中凡涉及数据面行为的描述，都是迁移完成后要达到的状态，不是现状。

---

## 1. 当前架构方向

### 1.1 平台模型

Axis 采用 **Kubernetes-native Operator** 模型：

- Kubernetes 是控制平面。Axis Operator 只调和 Axis 领域资源，并且必须真正创建和管理资源（Deployment、Service 等），不能只校验引用。
- Axis 不实现自研的 API Server、etcd 存储、调度器、节点 Agent 或 systemd 管理。
- 领域 CRD 只有四个：`Receiver`、`Protocol`、`Parser`、`Sink`。`Pipeline` 已取消。
- 设备流量通过普通的 Kubernetes `Service` 进入。Gateway API 是可选项，因为 Kubernetes 内置的 Ingress 只能路由 HTTP/HTTPS，不能路由 TCP/UDP。
- 组件之间只通过字节流、注册连接和 topic 连接。没有任何一个 CR 负责编排另一个 CR。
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

Axis 核心不实现具体的工业协议或数据格式。识别分成两层，两层的归属不同：

- **Protocol 之间**（不同帧头家族）的识别是 `Protocol` 对象中的数据：Dispatcher 按 `spec.rules` 在本地内存中匹配，不调用任何 Parser。
- **Protocol 内部**（同一帧头家族的变体）的识别由每个 `Parser` 的 Detector 完成：核心进程把预解析的帧头交给所有已注册的 Detector，按 `priority` 选出胜出的 Parser。
- 报文头布局是协议特征，作为数据声明在 `Protocol` 的 `spec.header` 中，由核心进程预解析。
- 协议解析由 `Parser` 完成。Parser 是独立进程，可以用任何语言编写。
- Operator 负责把 CRD 映射为 Deployment、Service、注入的环境变量和 status。
- 通用平台能力交给 Kubernetes 原生资源、NATS、Flux、cert-manager 等生态组件。Gateway API 和 Agentgateway 是可选的入口方式。

Protocol 之间的识别规则必须是数据，不能设计成 Parser 的 API，原因有两点：

- 如果每条连接都要向所有 Protocol 的所有 Parser 逐一询问，所有流量都会经过一个集中环节。这个环节位于热路径上，会成为性能瓶颈和单点故障。规则以数据形式存在时，Dispatcher 在本地内存中完成匹配。
- Detector 只在 Protocol 内部参与：只有 Dispatcher 已经选定 Protocol 之后，才会询问这个 Protocol 下已注册的几个 Parser。询问范围小、结果可以确定，所以它可以是代码。

| 允许的 CRD | 禁止恢复为 Axis CRD 的类型 |
|---|---|
| `Receiver`、`Protocol`、`Parser`、`Sink` | `Listener`、`Collector`、`Relay`、`Store`、`Synclet`、`Pipeline` |

一个 `Protocol` 对应一个帧头家族，可以有多个 `Parser`。`Parser` 是独立的 CRD，描述一个 Detector 和一个 Codec 的部署单元。除非用户明确要求改变该架构决策，否则不得恢复右列中的任何类型。

Dispatcher 不是 CRD。它是 Axis 自带的内置组件，以 Deployment 和 Service 的形式随安装清单一起发布（见第 3.2 节），不由用户创建，也不是 Operator 运行后自己创建的。

---

## 2. 数据面设计

### 2.1 数据路径上的组件

所有组件只通过字节流、注册连接和 topic 连接，没有 CR 编排另一个 CR。

| 组件 | 形态 | 职责 |
|---|---|---|
| Receiver | CRD，对应 Operator 生成的 Deployment 和 Service | 在一个端口上接受设备连接并转发。不包含协议知识，不做规则匹配 |
| Dispatcher | Axis 内置组件：Deployment（2 副本）和 ClusterIP Service，不是 CRD | 读取连接开头的字节，在 Receiver 所在命名空间内所有 `Protocol` 的全部规则中按优先级匹配，把整条连接交给获胜规则所属 `Protocol` 的 Service。没有匹配，或该 Service 无法连接时，自己把原始字节写入死信 topic |
| Protocol | CRD，对应 Operator 为核心进程生成的 Deployment 和 Service | 声明帧头布局、传输协议和 Dispatcher 用的识别规则。`Service/<protocol>` 后面是**核心进程**：它预解析帧头、询问已注册的 Detector、把整条连接交给胜出的 Parser。核心进程不含任何变体的解析逻辑 |
| Parser | CRD，对应 Operator 生成的 Deployment 和 Service | 一个 Parser 由两部分组成：**Detector** 回答「这帧是不是我的」，**Codec** 解析报文并发布结果。两者在同一个 Pod 里，独立于 `Protocol` 部署，启动后向所属 `Protocol` 的核心进程注册 |
| Sink | CRD | 读取 topic，写入数据库或其他目标 |

```text
(a) 设备 → Receiver → Service/<protocol>（核心进程）→ Parser（Codec）→ 输出 topic → Sink
(b) 设备 → Receiver → Dispatcher → Service/<protocol>（核心进程）→ Parser（Codec）→ 输出 topic → Sink
    无匹配，或 Protocol 的 Service 无法连接：Dispatcher → 死信 topic → Sink
    没有 Parser 认领：核心进程 → 死信 topic → Sink
```

没有单独的 Fallback 组件：Dispatcher 和 Protocol 核心进程各自承担自己这一层的死信写入，见第 2.5 节。

#### Protocol 核心进程

核心进程是 Axis 提供的通用镜像，每个 `Protocol` 一个 Deployment。它按 `Protocol` 对象工作，不包含任何具体协议的解析代码：

1. **预解析。** 连接到达后，核心进程只**查看**（peek）帧头声明所覆盖的字节，不消费它们，按 `spec.header` 解析出字段。Detector 拿到的是解析后的字段，加上连接开头的一段原文（上限见 `spec.detector.maxFrameBytes`）。Codec 收到的仍然是设备的第一个字节。
2. **询问 Detector。** 核心进程把预解析结果通过注册连接发给该 `Protocol` 下所有已注册的 Parser，等待应答。应答有三种：认领、不认领、超时（超时等同于不认领）。
3. **选择。** 在认领的 Parser 中，`priority` 数值最小的胜出；相同时按 Parser 的「命名空间/名称」排序靠前者胜出。没有 Parser 认领时，连接以 `NoParser` 为原因写入死信。
4. **移交。** 核心进程连接胜出 Parser 的 Codec 端口，把整条设备连接交给它，之后在两个方向上转发。

检测的单位是连接，每条连接只检测一次。设备先发心跳再发数据时，整条连接会绑到同一个 Parser；SL651 设备一条连接通常只属于一个站点，这个限制已被接受。

核心进程固定单副本（`replicas: 1`，`strategy: Recreate`）。Parser 通过 `Service/<protocol>` 注册，Service 会把注册连接负载均衡到某个核心进程 Pod；多副本时每个 Pod 的注册表不同，连接可能落到没有相应 Parser 注册的 Pod 上。

### 2.2 Receiver 的两种模式

| 模式 | 用户声明 | 行为 |
|---|---|---|
| 指定协议 | `spec.protocolRef` 指向一个 `Protocol` | 每条连接直接转发到该 `Protocol` 的 Service（核心进程），不经过 Dispatcher。核心进程仍然要在该 `Protocol` 内部选择 Parser |
| 未指定协议 | 不设置 `spec.protocolRef` | 每条连接交给 Dispatcher 的 Service，由 Dispatcher 识别 |

Receiver 不包含协议知识，也不做规则匹配。路由规则不允许写进 Receiver。

`Receiver` 的 `spec.transport`（`TCP` 或 `UDP`）必须与它引用的 `Protocol` 的 `spec.transport` 一致，Operator 负责校验。

### 2.3 移交保证

交给 Parser 的连接必须是设备的字节流本身，逐字节一致、顺序不变。路径上多了一个 Protocol 核心进程，它只查看帧头、不消费，所以 Codec 读到的第一个字节仍然是设备发出的第一个字节：

- Receiver 与 Dispatcher 之间有一个固定长度的小头部：magic、version、length，随后是一段 JSON，包含 `receiver`、`namespace`、`transport`、`remoteAddr`、`receivedAt`。
- Dispatcher 在嗅探之前读取并消费这个头部，匹配成功后把同一个头部原样再写给核心进程，由核心进程消费后丢弃（核心进程写 `NoParser` 死信时需要这些字段）。这个头部绝不会到达 Parser。
- 在指定协议的模式下，Receiver 不写入这个头部。
- Receiver、Dispatcher 和核心进程都必须双向转发，因为 SL651 这类协议需要回复帧，设备收不到回复会重发。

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
| 匹配成功但 `Protocol` 的 Service 无法连接（核心进程未就绪） | 仍然参与匹配；连接以 `ParserUnreachable` 为原因写入死信 |
| 规则无法编译 | 该规则所属 `Protocol` 不进入路由表，status 报告 `RulesValid=False` |
| 没有任何规则匹配 | 连接以 `NoMatch` 或 `MatchTimeout` 为原因写入死信，见第 2.5 节 |

`PriorityCollision` 警告针对的是同一命名空间内、属于**不同** `Protocol`、`priority` 数值相同且 `kind` 可能重叠的两条规则。它只是警告：两条规则都照常参与匹配。

禁止跳过未就绪的 `Protocol`。Dispatcher 只负责在 Protocol 之间选择，Protocol 内部选哪个 Parser 由核心进程决定，Dispatcher 不参与。

每条连接遍历所有规则是可以接受的：目前只有两个 Protocol（sl651 和 hj212），匹配耗时在微秒级。

#### 识别算法（目标行为）

下述算法已由 `internal/identify` 实现，Operator 校验和 Dispatcher 匹配共用这一个库。它描述的是 Dispatcher 在 **Protocol 之间**的选择；Protocol 内部的选择见第 2.1 节「Protocol 核心进程」。

Dispatcher 不逐条连接编译规则。`internal/dispatcher.RoutingTable` 用 informer 订阅 `Protocol`，按命名空间预编译成 `identify.CompiledRoutingTable`，`Protocol` 变化时在 50ms 内发布新的不可变快照；一条连接拿到的快照在整个嗅探期间不变。嗅探被拒绝时结果带有原因：所有规则都被排除、缓冲区写满且没有规则待定、或命名空间没有可用规则，是 `NoMatch`；超时或流结束时仍有规则待定，是 `MatchTimeout`。这个原因直接成为死信的 `reason`。

1. **待定。** 一条规则在它所需的最少字节数到达之前处于「待定」状态。`Prefix` 和 `Magic` 的最少字节数是偏移量加上值的长度；带 `requireBinary` 的规则，最少字节数还要把各个限定条件的 `offset + length` 计算在内，取其中最大者；`Regex` 的最少字节数是表达式可能匹配的最少字节数。
2. **提前排除。** `Prefix` 和 `Magic` 规则把缓冲区与期望值逐字节比较，一旦出现不同的字节就排除，不再等待更多数据。
3. **`Regex` 不能提前排除。** `Regex` 规则在最少字节数到达之前无法判断，只能保持待定。因此只要路由表里有 `Regex` 规则，未匹配的流量通常会一直等到匹配超时。最少字节数由表达式推出，其中 `.`、`\d` 和字符类各算 1 字节。
4. **大小写。** `Magic` 始终区分大小写。`caseInsensitive` 只对 `Prefix` 和 `Regex` 生效。
5. **选定。** 一旦不再有待定的规则，就在已命中的规则中按上面的优先级顺序选定获胜规则。

规则字段保持现状：

- 规则（`spec.rules[]`）：`kind`（`Magic`、`Prefix`、`Regex`）、`value`、`encoding`（`Text`、`Base64`，默认 `Text`）、`offset`（仅 `Magic` 使用）、`caseInsensitive`、`priority`（默认 100）和 `requireBinary`（限定条件列表，每项包含 `offset`、`value`、`length`，`length` 默认 1）。
- `Protocol` 级别：`bufferSize`（默认 4096）和 `matchTimeout`（默认 5s）。

`bufferSize` 和 `matchTimeout` 按**命名空间内进入路由表的 `Protocol`** 计算，不是逐个 `Protocol` 各用各的：匹配超时取其中最小的值，缓冲区大小取其中最大的值；没有任何 `Protocol` 设置时，回落到默认值（匹配超时 5s，缓冲区 4096 字节）。

nwjc 是 SL651 的地区变体，两者的帧头完全相同，只有报文体中数据要素的编码不同。它们属于同一个 `Protocol`（`sl651`），是它下面的两个 `Parser`。Dispatcher 只需要一条规则：帧以 `7E 7E` 开头。**不要用帧偏移量 2 处的字节区分 nwjc 和 sl651**：这个字节是中心站地址，每个站点都不一样，用它做规则会把真实的流量送进死信。两者的区别由 Detector 判断，见第 3.5 节的示例。

hj212 是另一个 `Protocol`，它的帧以 `##` 开头。它的规则 `priority` 与 sl651 的相同都是允许的：两者的帧头不重叠，不会同时命中。

### 2.5 投递与死信语义

死信写入一个专用的 JetStream stream。写入者有两个：**Dispatcher** 负责 `NoMatch`、`MatchTimeout`、`ParserUnreachable`、`ParserClosedMidStream`；**Protocol 核心进程**负责 `NoParser`。

- **写入方式**：Dispatcher 和每个核心进程各自通过一个有界的内存队列写入，默认容量都是 1024 条。存储变慢或不可用时，不会阻塞已接受的流量。
- **语义**：尽力而为，不保证送达。队列已满、NATS 不可用或 stream 已满时，记录被丢弃并计数。
- **stream**：名为 `AXIS_DEADLETTER`，绑定通配 subject `axis-deadletter.>`，保留 7 天，最大 1 GiB，`DiscardOld`。
- **subject 不重叠**：现有的 `AXIS_EVENTS` stream 已经拥有 `axis.>`，两个 stream 的 subject 不能重叠，所以死信使用 `axis-deadletter.>`。
- **大小限制**：每条记录最多保存 8 KiB 原始字节，超出部分截断并标记。

两个写入者都把每条记录发布到一个**具体的** subject，而不是通配模式：

- Dispatcher：`axis-deadletter.<namespace>.<receiver>.<reason>`。
- 核心进程：`axis-deadletter.<namespace>.<receiver>.NoParser`。`<receiver>` 取自 Dispatcher 转交的头部；模式 (a) 没有头部，此时用 Protocol 名：`axis-deadletter.<namespace>.<protocol>.NoParser`。

每条死信记录包含以下字段：`schemaVersion`、`id`、`reason`、`transport`、`receiver`、`namespace`、`remoteAddr`、`receivedAt`、`protocol`、`parser`、`bytesTotal`、`bytesStored`、`truncated`、`payload`（base64）、`message`。`parser` 是最终被选中的 Parser 名，没有选中时为空。模式 (a) 下 `receiver`、`remoteAddr`、`receivedAt` 为空，因为 Receiver 在这个模式下不写头部。

`reason` 的取值只有下面五个：

| 原因 | 含义 |
|---|---|
| `NoMatch` | 每条规则都在命中之前被排除；或者达到了缓冲区上限；或者匹配超时已到，并且没有任何规则还在待定 |
| `MatchTimeout` | 匹配超时已到，并且至少有一条规则仍在待定（等待更多字节） |
| `ParserUnreachable` | 有规则命中，但无法建立到该 `Protocol` 的 Service 的连接 |
| `ParserClosedMidStream` | 连接已交给某个 Parser 的 Codec，设备一侧还在发送时，Codec 关闭了连接。由核心进程记录。记录只保存 Codec 关闭之后从设备读到的字节（受单条记录上限限制），`bytesTotal` 是到目前为止收到的总字节数 |
| `NoParser` | 连接已到达某个 `Protocol` 的核心进程，但没有任何已注册的 Parser 认领它：所有 Detector 都回答不认领或超时，或者该 `Protocol` 下根本没有已注册的 Parser。由核心进程记录 |

原始报文可能包含设备地址，因此不得把 `payload` 写入日志。

Sink 读取死信 topic 的方式与读取普通 topic 相同：把 `sourceTopic` 设为一个具体的 subject（例如 `axis-deadletter.sensors.device-ingress.NoMatch`），或者 Sink 实现支持的通配模式。按 subject 过滤消费的 Sink 今天只支持具体 subject，所以示例中使用通配模式 `axis-deadletter.<namespace>.>`；对通配模式的支持属于实施顺序的第 9 步。

### 2.6 滚动更新与投递保证

- `Protocol` 核心进程、`Parser` 或 Dispatcher 的滚动更新会中断正在处理的连接，这一点已被接受。
- Parser 的终止宽限期是 60 秒。收到 `SIGTERM` 后，Parser **先断开注册连接**（核心进程随即不再给它新连接），再处理已经接受的连接。Parser 必须在终止前至少发布一次它已经接收到的内容。
- 核心进程重启后注册表是空的。Parser 发现注册连接断开必须自动重连；在重新注册完成之前到达的报文以 `NoParser` 进入死信。

### 2.7 UDP 规则

- 一个数据报是自包含的，所以指定了 `Protocol` 的 Receiver 可以把数据报直接发送给该 `Protocol` 的核心进程，不经过 Dispatcher。
- 数据报通过 TCP 发送给核心进程和 Parser，格式是 4 字节的大端长度值，后跟数据报的内容。Parser 不需要打开 UDP socket。
- 核心进程对**每个数据报**单独询问 Detector 并选择 Parser：数据报之间没有连接可以把它们绑在一起。核心进程读出长度前缀，把它原样保留在数据报前面转给 Codec。
- 因为同一个 Parser 镜像可能同时服务 TCP 和 UDP 两种传输，Parser 必须读取 Operator 注入的 `AXIS_INPUT_FRAMING` 来判断输入的分帧方式，见第 3.4 节。

### 2.8 原始转发（tap）

原始转发是指把原始字节流复制给第三方接收端。有些前端传感器不支持重复发送，需要这种能力。

这项能力当前不可用，`Receiver`、`Protocol`、`Parser` 和 `Sink` 都不提供它。后续会基于 Dispatcher 重建。在重建完成之前，不要在文档或代码中把它描述为已有功能。

---

## 3. CRD 与 Kubernetes 资源分工

### 3.1 CRD 职责

| Axis CRD | 职责 | 不承担的职责 |
|---|---|---|
| `Receiver` | 声明监听端口、传输协议，以及可选的 `protocolRef` | 协议识别、规则匹配、协议解析、存储 |
| `Protocol` | 声明一个帧头家族：帧头布局（`header`）、传输协议、Dispatcher 用的识别规则（`rules`，`priority` 在每条规则上）、Detector 的参数，以及核心进程的部署声明（`image`、`replicas`、`resources`、`env`） | 任何变体的解析逻辑、管理其他 CR、数据库管理、凭据保存 |
| `Parser` | 声明一个变体：所属的 `Protocol`、`priority`、Codec 的镜像和部署声明、可选的 `outputTopic`。一个 Parser 的进程里既有 Detector 也有 Codec | 帧头布局、Protocol 之间的识别规则、数据库管理、凭据保存 |
| `Sink` | 读取 topic，写入数据库或其他目标 | 数据库实例管理、协议解析 |

`Protocol` 的 `spec` 字段（平铺在 `spec` 下）：

| 字段 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `transport` | 是 | `TCP` | `TCP` 或 `UDP`。必须存在，Operator 据此告诉 Parser 输入如何分帧（第 3.4 节），并校验 `Receiver` 的传输协议是否一致 |
| `header` | 是 | 无 | 帧头布局声明，见下文 |
| `rules[]` | 是 | 无 | Dispatcher 用的识别规则：`kind`、`value`、`encoding`、`offset`、`caseInsensitive`、`priority`、`requireBinary[]`，与今天的字段相同。只用于在 Protocol 之间选择 |
| `image` | 是 | 无 | 核心进程的镜像 |
| `replicas` | 否 | 1 | 核心进程的副本数。**固定为 1**，原因见第 2.1 节；Operator 拒绝其他取值 |
| `resources` | 否 | 无 | 核心进程的 `corev1.ResourceRequirements` |
| `env` | 否 | 无 | `corev1.EnvVar` 列表，只放核心进程的设置。不要用它放变体特有的配置，那是 Parser 的事 |
| `detector.timeout` | 否 | 200ms | 核心进程等待 Detector 应答的时间，超时视为不认领 |
| `detector.maxFrameBytes` | 否 | 64 | 预解析时随字段一起交给 Detector 的原文上限（字节）。超过 `bufio` 默认缓冲的值没有意义，上限 4096 |
| `bufferSize` | 否 | 4096 | 与今天相同 |
| `matchTimeout` | 否 | 5s | 与今天相同 |

`header` 描述这个帧头家族中**所有变体共有**的报文头。报文头不同的协议就是另一个 `Protocol`。每个字段包含 `name`、`offset`、`length`，可选 `encoding`（`BCD`、`Hex`、`ASCII`，默认 `BCD`）。核心进程按声明查看并解析这些字节，不消费。

`Parser` 的 `spec` 字段：

| 字段 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `protocolRef` | 是 | 无 | 所属的 `Protocol` 名称，必须与 Parser 在同一个命名空间 |
| `priority` | 否 | 100 | 多个 Parser 都认领时，数值小的胜出；相同时按「命名空间/名称」排序 |
| `image` | 是 | 无 | Parser 镜像。同一个镜像里既有 Detector 也有 Codec |
| `port` | 否 | 9000 | Codec 监听的端口，Parser 在注册时上报 |
| `replicas` | 否 | 1 | 最小值为 0。副本数大于 1 时每个 Pod 各自注册，某一条注册断开只移除那个端点 |
| `resources` | 否 | 无 | `corev1.ResourceRequirements` |
| `env` | 否 | 无 | `corev1.EnvVar` 列表，只放这个变体特有的设置 |
| `outputTopic` | 否 | `axis.<namespace>.<protocol>.<parser>` | 输出 topic |
| `bufferSize` | 否 | 4096 | 与今天相同 |
| `matchTimeout` | 否 | 5s | 与今天相同 |

### 3.2 Kubernetes 原生资源映射

| 需求 | 资源 |
|---|---|
| 设备流量入口 | 普通 Kubernetes `Service`（TCP/UDP）；Gateway API 可选 |
| Dispatcher | Axis 内置的 Deployment（2 副本、`maxUnavailable: 0`）、ClusterIP Service 和 PodDisruptionBudget。这三者都属于安装清单，由安装过程创建，不由 Operator 创建 |
| Protocol 核心进程 | Operator 为每个 `Protocol` 生成的 Deployment 和 Service |
| Parser（Detector 和 Codec） | Operator 为每个 `Parser` 生成的 Deployment 和 Service |
| 数据库集群和业务数据库 | 由外部系统管理；PostgreSQL 可以使用 CNPG 的 `Cluster`、`Database` 和相关 `Secret` |
| MySQL 等第三方凭据 | `Secret` 或 ExternalSecret |
| 持久化事件队列 | NATS JetStream；`deploy/nats/jetstream.yaml` 是从上游 Chart 生成的清单 |
| 死信队列 | 专用的 JetStream stream `AXIS_DEADLETTER` |
| 部署与镜像分发 | Flux、Kustomize、Helm、OCI Registry |
| 证书 | cert-manager |

`Store` 已废弃。数据库实例、数据库、schema 和账号由外部系统管理；`Sink` 只负责写入。

Operator 生成的对象按下面的规则命名：

- Protocol 核心进程：Deployment 名为 `<protocol>-core`，Service 名为 `<protocol>`，端口 9000，`targetPort` 为 `core`。Receiver 和 Dispatcher 连接的都是这个 Service。
- Parser：Deployment 名为 `<protocol>-<parser>`，Service 名为 `<protocol>-<parser>`，端口 9000，`targetPort` 为 `codec`。核心进程不经过这个 Service 连接 Codec，而是直连 Parser Pod 的 IP（来自注册连接的对端地址）；Service 用于统一端口和调试。
- Receiver：Deployment 名为 `<receiver>-receiver`，Service 名为 `<receiver>`，`port` 和 `targetPort` 都是 `spec.port`。
- Dispatcher：Deployment 和 Service 都名为 `axis-dispatcher`，位于 `axis-system` 命名空间，Service 端口 9100。

Sink 类型中，`PostgreSQL` 的实现在现有代码中已经存在。`MySQL`、`HTTP` 和 `NATS` 三种类型今天只在旧的 `Pipeline` CRD 中声明，没有实现；新的 `Sink` CRD 尚未编写，它是否包含这三种类型属于待实现项。迁移后，使用未实现类型的 Sink 必须报告 `Ready=False`，原因为 `SinkTypeNotImplemented`；它不能在什么都不做的情况下显示为健康。

### 3.3 Operator 生成的对象与 status

| CRD | Operator 生成的对象 | status 报告内容 |
|---|---|---|
| `Receiver` | Deployment、Service | `observedGeneration`；`conditions`：`ProtocolResolved`、`DispatcherAvailable`、`Ready` |
| `Protocol` | 核心进程的 Deployment、Service，以及注入的环境变量 | `observedGeneration`；`conditions`：`RulesValid`、`HeaderValid`、`Deployed`、`Ready` |
| `Parser` | Deployment、Service，以及注入的环境变量 | `observedGeneration`；`conditions`：`ProtocolResolved`、`Deployed`、`Registered`、`Ready` |
| `Sink` | Deployment、ServiceAccount，以及授权该 ServiceAccount 更新自己 status 的 Role | `observedGeneration`；`conditions`：`TargetResolved`、`Running`、`Ready` |

各条件的含义：

- `Receiver`
  - `ProtocolResolved`：未设置 `protocolRef` 时为 True，原因为 `NotRequired`。设置了 `protocolRef` 时，引用的 `Protocol` 不存在则为 False，原因为 `ProtocolNotFound`；引用的 `Protocol` 的 `RulesValid` 或 `HeaderValid` 为 False，则原因为 `ProtocolInvalid`。
  - `DispatcherAvailable`：设置了 `protocolRef` 时为 True，原因为 `NotRequired`。否则反映 Dispatcher 的 Service 是否有就绪的端点，由 Operator 观察。
  - `Ready`：在指定协议的模式下，引用的 `Protocol` 规则或帧头声明无效会让 `Receiver` 变为不就绪。这是因为该模式的连接绕过 Dispatcher，没有别的环节能暴露这个问题。
- `Protocol`
  - `RulesValid`：规则能否编译。
  - `HeaderValid`：帧头声明能否编译（字段偏移和长度合法、不重叠、总长度不超过 `bufferSize`）。
  - `Deployed`：Deployment 和 Service 存在，并且与期望状态一致。
  - `Ready`：`RulesValid`、`HeaderValid`、`Deployed` 都为 True，并且至少有一个副本可用；否则原因为 `CoreNotAvailable`。`Ready` **不**要求有已注册的 Parser，因为注册表只在核心进程的内存里，Operator 观察不到。
- `Parser`
  - `ProtocolResolved`：`protocolRef` 指向的 `Protocol` 存在且在同一个命名空间；否则为 False，原因为 `ProtocolNotFound`。
  - `Deployed`：Deployment 和 Service 存在，并且与期望状态一致。
  - `Registered`：Parser 已向所属 `Protocol` 的核心进程注册。核心进程不写 CRD status，所以这个条件由 Operator 观察核心进程暴露的「已注册 Parser」指标得出；`replicas` 为 0 时为 False，原因 `ScaledToZero`。
  - `Ready`：`ProtocolResolved`、`Deployed`、`Registered` 都为 True。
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

`spec.postgreSQL` 不包含 `host`、`port` 或数据库连接字符串字段。不经 CNPG 连接数据库是第 9 步的工作（见第 9 节）。

### 3.4 Parser 契约

Parser 通过环境变量接收配置。它不提供 Protocol 之间的识别接口（那是 `Protocol.rules` 的事），但每个 Parser **必须**实现 Detector，回答核心进程的询问。

#### 注册连接

Parser 启动后，主动连接所属 `Protocol` 的核心进程（地址来自 `AXIS_CORE_ADDRESS`），发送一条注册消息，然后保持这条连接不断开：

```json
{"type":"register","parser":"nwjc","namespace":"sensors","priority":100,"codecPort":9000}
```

注册连接的生命周期就是 Parser 的注册状态：连接断开，核心进程就把这个 Parser 视为已下线。Parser 必须在连接断开后自动重连。`replicas` 大于 1 时每个 Pod 各自注册；核心进程用注册连接的对端地址（即该 Parser Pod 的 IP）加 `codecPort` 连接 Codec，所以多副本时各个 Pod 都能被独立访问。

注册连接和设备连接都到达核心进程的同一个端口。核心进程按开头区分三种连接：以 `AXIS` 魔数开头的是带 Receiver 头部的设备连接（模式 b），以 `{` 开头的是 Parser 注册连接，其余是不带头部的设备连接（模式 a）。线协议的完整定义在 `docs/design.md` 第 7.2 节。

#### Detector 询问

连接到达后，核心进程通过注册连接向该 `Protocol` 下每个已注册的 Parser 发送：

```json
{"type":"detect","id":"<请求 ID>","fields":{"centerAddress":"01","stationAddress":"0012345678","password":"0000","functionCode":"32","bodyLength":"001A"},"frame":"7e7e01..."}
```

`fields` 的键来自 `Protocol.spec.header[].name`，值是按声明的 `encoding` 解析后的字符串；`frame` 是连接开头最多 `detector.maxFrameBytes` 字节的 Base64。Parser 通过同一条连接应答：

```json
{"type":"detectResult","id":"<请求 ID>","claim":true}
```

在 `detector.timeout` 内没有应答，等同于 `claim: false`。Detector 只需要回答「这帧是不是我的」，不需要识别其他 Protocol：Dispatcher 已经选定了 Protocol。

心跳帧（SL651 功能码 `2F`）没有数据要素，任何 Detector 都认不出来。规定：**同一个 Protocol 下的每个 Codec 都必须能处理没有要素的帧并写回应答**。这样只要站点配置了某个 Detector 认领（见第 3.5 节），心跳也会交给正确的 Parser。没有任何 Detector 认领的心跳以 `NoParser` 进入死信。

#### 环境变量

| 环境变量 | 内容 |
|---|---|
| `AXIS_PORT` | Codec 监听的端口。由 Operator 按 `spec.port` 注入，默认 9000 |
| `AXIS_INPUT_FRAMING` | 输入的分帧方式：`stream` 表示原始字节流，由 Parser 自己分帧（`transport: TCP`）；`lengthPrefix` 表示每一帧都是 4 字节的大端长度值后跟一个数据报（`transport: UDP`）。Parser **必须**读取这个变量，因为同一个镜像可能服务任一种传输 |
| `AXIS_NATS_URL` | NATS 地址 |
| `AXIS_NATS_USER` | NATS 用户名 |
| `AXIS_NATS_PASSWORD` | NATS 密码 |
| `AXIS_PROTOCOL_NAME` | 协议名称 |
| `AXIS_PARSER_NAME` | Parser 名称，用于填写 `Message.parser` |
| `AXIS_OUTPUT_SUBJECT` | 输出 topic，默认 `axis.<namespace>.<protocol>.<parser>` |
| `AXIS_CORE_ADDRESS` | 所属 `Protocol` 核心进程的地址（`<protocol>.<namespace>.svc:9000`），Parser 向它注册 |
| `AXIS_PARSER_PRIORITY` | Parser 的 `priority`，注册时上报 |

Parser 只向自己的输出 topic 发布消息。输出 topic 默认是 `axis.<namespace>.<protocol>.<parser>`。

NATS 凭据通过环境变量传递，不挂载文件：这是对任何语言都最简单的约定。Operator 从一个 `Secret` 生成这几个环境变量，使用 `valueFrom.secretKeyRef`，所以凭据的值不会写进 `Parser` 对象。

安全说明：通过 `valueFrom.secretKeyRef` 注入的环境变量，对于能读取 Pod spec 的人是可见的。这是 Kubernetes 对「来自 Secret 的环境变量」的常规行为，不是 Axis 额外引入的风险；需要避免这种情况时，应限制读取 Pod 的权限。

Receiver 的环境变量（`AXIS_LISTEN_PORT`、`AXIS_TRANSPORT`、`AXIS_UPSTREAM_MODE`、`AXIS_UPSTREAM_HOST`、`AXIS_UPSTREAM_PORT`、`AXIS_RECEIVER_NAME`、`AXIS_NAMESPACE`）、Dispatcher 的参数（`AXIS_DIAL_TIMEOUT` 默认 3s、`AXIS_IDLE_TIMEOUT` 默认 300s、`AXIS_DEADLETTER_QUEUE` 默认 1024）以及核心进程的参数（`AXIS_PORT`、`AXIS_PROTOCOL_NAME`、`AXIS_NAMESPACE`、`AXIS_HEADER_TIMEOUT`、`AXIS_DIAL_TIMEOUT`、`AXIS_IDLE_TIMEOUT`、`AXIS_DEADLETTER_*`、`AXIS_NATS_*`）在 `docs/design.md` 中定义。核心进程从 `AXIS_PROTOCOL_NAME` 和 `AXIS_NAMESPACE` 找到自己的 `Protocol` 对象，帧头声明和 Detector 参数通过 informer 读取，不通过环境变量。

### 3.5 示例

以下示例不含 `Pipeline`，只使用四个 CRD。它表达设计边界，不是可直接应用的清单；字段名以最终的 `internal/apis` 和生成的 CRD 为准。`sl651` 这个 `Protocol` 下挂了两个 `Parser`；`hj212` 只有一个。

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
  name: sl651-ingress
  namespace: sensors
spec:
  port: 9201
  transport: TCP
  # 设置 protocolRef：连接直接交给该 Protocol 的 Service（核心进程），不经过 Dispatcher。
  # 核心进程仍然会在 sl651 内部选择 Parser。
  protocolRef: sl651
---
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: sl651
  namespace: sensors
spec:
  transport: TCP
  # 核心进程的镜像，由 Axis 提供，所有 Protocol 通用。
  image: registry.internal.example.com/axis/protocol-core:<tag>
  # 帧头布局：所有变体共有的前 14 个字节。
  header:
    - name: startMark        # 起始符 7E 7E
      offset: 0
      length: 2
      encoding: Hex
    - name: centerAddress    # 中心站地址，1 字节 BCD
      offset: 2
      length: 1
    - name: stationAddress   # 测站编码，5 字节 BCD
      offset: 3
      length: 5
    - name: password         # 密码，2 字节 BCD
      offset: 8
      length: 2
    - name: functionCode     # 功能码
      offset: 10
      length: 1
    - name: bodyLength       # 报文体长度，2 字节 BCD
      offset: 11
      length: 2
    - name: bodyStartMark    # 报文体起始符
      offset: 13
      length: 1
  rules:
    - kind: Magic
      value: "fn4="          # 报文开头的两个字节 7E 7E。不需要其他限定：
      encoding: Base64       # nwjc 和标准 SL651 的帧头完全相同，由 Detector 区分。
      priority: 100
  detector:
    timeout: 200ms
    maxFrameBytes: 64        # Detector 要看报文体偏移 8、9，前 24 个字节足够
---
apiVersion: axis.keveon.com/v1alpha1
kind: Parser
metadata:
  name: standard
  namespace: sensors
spec:
  protocolRef: sl651
  # 标准 SL651-2014。priority 较大，nwjc 优先认领。
  priority: 200
  image: registry.internal.example.com/parsers/sl651-standard:<tag>
  # outputTopic 省略，默认为 axis.sensors.sl651.standard。
---
apiVersion: axis.keveon.com/v1alpha1
kind: Parser
metadata:
  name: nwjc
  namespace: sensors
spec:
  protocolRef: sl651
  # nwjc 的 Detector 按站点配置认领：站点清单放在它自己的 env 里。
  priority: 100
  image: registry.internal.example.com/parsers/nwjc:<tag>
  env:
    - name: NWJC_STATIONS
      valueFrom:
        secretKeyRef:        # 站点清单不敏感，也可以用 ConfigMap
          name: nwjc-stations
          key: stations
  # outputTopic 省略，默认为 axis.sensors.sl651.nwjc。
---
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: hj212
  namespace: sensors
spec:
  transport: TCP
  image: registry.internal.example.com/axis/protocol-core:<tag>
  # hj212 的帧头是 ASCII，长度不固定，只声明固定部分。
  header:
    - name: startMark
      offset: 0
      length: 2
      encoding: ASCII
  rules:
    - kind: Prefix
      value: "##"            # 报文以两个 # 开头，与 sl651 不共享报文头
      priority: 100          # 与 sl651 的规则优先级相同，但两者不会同时命中
---
apiVersion: axis.keveon.com/v1alpha1
kind: Parser
metadata:
  name: hj212
  namespace: sensors
spec:
  protocolRef: hj212
  image: registry.internal.example.com/parsers/hj212:<tag>
  # outputTopic 省略，默认为 axis.sensors.hj212.hj212。
---
apiVersion: axis.keveon.com/v1alpha1
kind: Sink
metadata:
  name: nwjc-history
  namespace: sensors
spec:
  type: PostgreSQL
  # 读取 nwjc 这个 Parser 的输出 topic。
  sourceTopic: axis.sensors.sl651.nwjc
  # PostgreSQL 类型必须设置 publishesTopic。
  publishesTopic: axis.sensors.sl651.nwjc.persisted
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

- `Receiver`：`device-ingress` 生成名为 `device-ingress-receiver` 的 Deployment 和名为 `device-ingress` 的 Service（端口 9000）；`sl651-ingress` 同样生成名为 `sl651-ingress-receiver` 的 Deployment 和名为 `sl651-ingress` 的 Service（端口 9201）。
- 每个 `Protocol`：名为 `<protocol>-core` 的 Deployment（核心进程），以及名为 `<protocol>` 的 Service（端口 9000，`targetPort` 为 `core`）。示例中是 `sl651-core` / `sl651` 和 `hj212-core` / `hj212`。
- 每个 `Parser`：名为 `<protocol>-<parser>` 的 Deployment 和同名 Service（端口 9000，`targetPort` 为 `codec`），还有第 3.4 节列出的环境变量。示例中是 `sl651-standard`、`sl651-nwjc` 和 `hj212-hj212`。
- `Sink`：名为 `nwjc-history` 的 Deployment，读取 `axis.sensors.sl651.nwjc`。

nwjc 与标准 SL651 的区别在报文体的数据要素编码，帧头完全相同，所以 Detector 必须看报文体。参考实现验证过的判断方式有两种，可以单独用，也可以叠加：

| 方式 | 依据 | 说明 |
|---|---|---|
| 按站点配置 | `stationAddress` | 站点登记表中记录了每个站点的解析方式。这是主要依据，也是唯一能处理心跳帧的方式 |
| 按报文内容 | 报文体偏移 8、9（即帧偏移 22、23） | `F1 F1` 判为标准 SL651，`00 F1` 判为 nwjc，其他情况按标准处理。只对带数据要素的帧有效 |

上面 nwjc 的示例用的是第一种：站点清单通过 Parser 自己的 `env` 注入。两种数据要素的格式差别很大，Detector 拿到前 24 个字节就足够按第二种方式判断，所以 `detector.maxFrameBytes` 保持默认的 64 即可。

---

## 4. 目标代码结构

仓库目前仍处在架构迁移初期。新增代码必须放进目标结构，不要复活旧的 `Pipeline`、Axis Ingress 或 Synclet。

不要把具体工业协议的实现放进 `internal/`。协议解析属于独立部署的 Parser，Axis 只定义契约、帧头预解析和移交方式。

```text
axis/
├── cmd/
│   ├── axis/               # [已有] 当前入口，运行 Operator；[规划] 改名为 cmd/operator
│   ├── protocol-core/      # [已有] Protocol 核心进程入口；[规划] 第 8 步制作镜像和清单
│   ├── receiver/           # [规划] Receiver 入口
│   └── dispatcher/         # [规划] Dispatcher 入口
├── internal/
│   ├── apis/               # [已有] Receiver / Protocol / Parser / Sink 类型
│   ├── controller/         # [已有] 校验 CR 并生成 Deployment、Service、ServiceAccount、Role
│   ├── identify/           # [已有] 共享识别库：规则和帧头声明的编译、预编译路由表、嗅探，Operator 校验和 Dispatcher/核心进程共用
│   ├── protocolcore/       # [已有] 核心进程：帧头预解析、Parser 注册表、Detector 询问、连接移交，写 NoParser / ParserClosedMidStream 死信；[规划] 第 6 步接入 JetStream sink
│   ├── receiver/           # [规划] Receiver 转发逻辑
│   ├── dispatcher/         # [已有] 路由表和热加载；[规划] 连接中继和死信写入（第 6、7 步）
│   ├── deadletter/         # [已有] 死信记录格式和有界队列，日志 sink；[规划] 第 6 步增加 JetStream sink
│   ├── event/              # [已有] topic / outbox / 投递语义抽象
│   └── sink/               # [已有，待改] 当前是 PostgreSQL sink，目标为按 Sink CRD 启动的 sink
├── sdk/                    # [已有] 独立 Go module，协议组件开发者使用
├── api/                    # [已有] CRD manifests、OpenAPI、协议组件接口定义
├── deploy/                 # [已有] Kustomize / Flux 安装材料
├── examples/               # [已有] Receiver / Protocol / Parser / Sink 示例
├── docs/                   # [规划] 架构和运维文档
├── go.mod
└── README.md
```

识别代码在共享库 `internal/identify` 中。帧头声明的编译和预解析放在同一个库里，Operator 用它校验 `spec.header`，核心进程用它预解析。`internal/ingress` 只剩 TCP 转发代码（`tcp.go`），会在实施顺序第 7 步改造为 Dispatcher 中继的一部分。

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
- 核心进程是否只**查看**帧头而没有消费；Codec 收到的第一个字节是否仍是设备的第一个字节；Detector 是否只需要在 Protocol 内部判断。
- 移交是否保持字节流不变；Receiver 与 Dispatcher 之间的头部是否没有被发给 Parser。
- 新增变体是否只需要新建一个 `Parser`，不需要修改 `Protocol` 对象或任何已有组件。
- 死信队列是否有界，丢弃是否计数，`payload` 是否没有出现在日志中；`NoParser` 是否由核心进程写入。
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
2. 先检查 `Receiver` / `Protocol` / `Parser` / `Sink` / 目标组件的现有契约。代码中的 `Pipeline` 是待移除的旧设计，不要基于它添加功能，也不要复活它。
3. 不在核心中硬编码具体协议。
4. 不为临时同步需求重建 `Synclet` 或 `Store`；使用 Sink 和事件 topic。

### 落地功能时

1. 以“声明期望状态 → controller 调和”实现。Operator 必须创建并管理资源，不能只校验引用。
2. 状态必须包含 observed generation、conditions 和可诊断消息。
3. 数据面失败路径必须有指标、日志或事件可追踪。
4. 离线部署不能直连公网镜像或 Chart 源。
5. 遇到未实现的 Sink 类型（`MySQL`、`HTTP`、`NATS`）时，必须让该 Sink 报告 `Ready=False`、原因为 `SinkTypeNotImplemented`。不能静默接受，也不能让它看起来健康。
6. 不要把具体协议的实现放进核心。Protocol 之间的识别规则是 `Protocol` 对象中的数据；Protocol 内部的选择由 Parser 的 Detector 完成；协议解析在 Parser 的 Codec 中。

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

第 1～5 步已完成（PR #14、PR #15，以及第 3、4、5 步的 PR）。

| 步骤 | 内容 |
|---|---|
| 1 | 修复识别缺陷并添加回归测试。**已完成**（PR #14）。 |
| 2 | 把识别代码抽取为共享库 `internal/identify`。**已完成**（PR #15）。 |
| 3 | 把 CRD 改为 Receiver、Protocol、Parser 和 Sink，移除 Pipeline；Operator 为 Protocol 生成核心进程、为 Parser 生成 Deployment 和 Service。共享识别库加上帧头声明的编译和预解析。**已完成**。 |
| 4 | 实现 Dispatcher 的路由表和热加载。**已完成**。 |
| 5 | 实现核心进程：Parser 注册、Detector 询问、按 priority 选择、连接移交；帧头预解析只查看不消费；`NoParser` / `ParserClosedMidStream` 死信进入有界队列（JetStream 写入留到第 6 步）；`Protocol` 对象通过 informer 热加载；UDP 按数据报选择 Parser。**已完成**：`cmd/protocol-core` 和 `internal/protocolcore`，死信格式和队列在 `internal/deadletter`。Operator 给核心进程注入 `AXIS_NAMESPACE`。 |
| 6 | 实现死信写入：Dispatcher 和核心进程各自接入。 |
| 7 | 实现 Receiver 和 Dispatcher 的入口。 |
| 8 | 制作镜像和清单（含核心进程镜像），在真实的 K3s 集群上跑通最小的端到端路径。 |
| 9 | 实现由 Sink CRD 启动的 Sink。 |

第 3 步把 `internal/identify` 中那几条把 nwjc 和 sl651-2014 当成两个 Protocol、用偏移量 2 的字节区分它们的测试改掉了；第 5 步在 `internal/protocolcore` 里补上了 Protocol 核心进程的测试（Detector 应答、priority、按名称决胜、`NoParser`、`ParserClosedMidStream`、UDP 按数据报选择）。真实报文样本（`internal/identify/sniffer_regression_test.go` 中那帧 80 字节的 SL651 报文）保留，它现在用于验证「任何 `7E 7E` 帧都被识别为 Protocol sl651」。

第 9 步同时处理下面几件事：

- `internal/event` 的指标标签 `pipeline` 改为 `sink`。Pipeline 被移除后，这个标签不再有对应的对象。这是破坏性变更：依赖 `pipeline` 标签的仪表盘和告警规则都需要修改。
- Sink 对 `axis-deadletter.<namespace>.>` 这类通配 `sourceTopic` 的支持。
- PostgreSQL Sink 的连接方式与 CNPG 解耦（不经 CNPG 连接数据库）。在此之前，PostgreSQL Sink 只能通过 `spec.postgreSQL.database` 引用 CNPG `Database` 来连接。

### 迁移时删除的 Operator 参数

outbox relay 运行在每个 Sink 自己的进程内（每个 Sink 一个 relay），不在 Operator 中运行。Operator 不连接任何数据库。因此下面这些参数随 `Pipeline` 一起删除，`deploy/manager/deployment.yaml` 中的 `args` 同步修改：

- `--enable-sinks`
- `--sink-outbox-dsn-file`
- `--sink-outbox-dsn`
- `--event-system-url`：只有在 Operator 需要 NATS 时才保留。迁移后 Operator 不需要 NATS，所以一并删除。

取而代之的是下面这些参数，它们描述 Operator 要部署的 Axis 内置组件：

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--receiver-image` | `registry.internal.example.com/axis/receiver:alpha` | Receiver 的镜像 |
| `--dispatcher-image` | `registry.internal.example.com/axis/dispatcher:alpha` | Dispatcher 的镜像（供安装清单引用，Receiver 的 Deployment 不直接使用它） |
| `--sink-image` | `registry.internal.example.com/axis/sink:alpha` | Sink 的镜像 |
| `--dispatcher-name` / `--dispatcher-namespace` | `axis-dispatcher` / `axis-system` | Dispatcher 的 Service。未指定 `protocolRef` 的 Receiver 转发到这里 |
| `--nats-secret-namespace` / `--nats-secret-name` | `axis-system` / `axis-nats` | 保存 NATS 连接配置的 Secret，键为 `url`、`user`、`password`。Operator 只检查它存在，不读取内容 |

Operator 的 RBAC 规则同步调整：

- 删除 `poddisruptionbudgets`。Dispatcher 的 PodDisruptionBudget 属于安装清单（第 3.2 节），不由 Operator 管理。
- 保留并扩展：`protocols`、`parsers`、`receivers`、`sinks` 及其 `status` 和 `finalizers`；`deployments`、`services`、`serviceaccounts`、`roles`、`rolebindings` 的完整生命周期；`secrets`（`get`、`list`、`watch`，用于校验 Sink 引用的 Secret 和 NATS Secret）；`events`（`create` 和 `patch`）；`leases`。Gateway API 和 CNPG 的权限随 Pipeline 一起删除。RBAC 清单由 `controller-gen rbac` 从 `internal/controller` 的标记生成。

---

*本文档是 Axis 架构决策和 AI 协作规则的唯一入口。其他文档与本文冲突时，以本文为准。*
