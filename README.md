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

> **当前状态**：本文档描述的是目标设计，不是代码的现状。迁移的第 1～5 步已完成：`Receiver`、`Protocol`、`Parser`、`Sink` 四个 CRD 和生成工作负载的 Operator 已经在代码里，`Pipeline` 已删除，Dispatcher 的路由表和热加载已经实现，Protocol 核心进程（`internal/protocolcore`、`cmd/protocol-core`）已经实现注册、Detector 询问、选择和连接移交。Receiver 和 Dispatcher 的镜像尚未实现，核心进程镜像也还没有制作，目前还没有可以端到端运行的链路。文中凡与现有代码行为不同的地方，都会说明现状。迁移的步骤见 [AGENTS.md](./AGENTS.md)。

## Axis 是什么？

Axis 是一个运行在 K3s 上的 Kubernetes Operator。设备通过 TCP 或 UDP 发送遥测帧。Axis 接受这些连接，判断每个连接属于哪个协议家族，再判断由该家族的哪个解析器处理，把连接交给它，再把解析后的记录写入数据库或转发到其他目标。它的目标环境是多数节点没有互联网的集群，所有镜像都从内部 Registry 拉取。

Axis 不自建 API Server、调度器、节点 Agent、etcd 存储或 systemd 管理。它只保留四个领域 CRD，其余能力交给 Kubernetes 原生资源和生态组件。

数据路径上有五个组件。它们之间只通过字节流、注册连接和 topic 连接，没有任何一个 CR 负责编排另一个 CR。

- **Receiver**：在一个端口上接受设备连接并转发。它不含协议知识，也不做规则匹配。Receiver 指定了一个 Protocol 时，所有连接直接交给该 Protocol 的 Service；没有指定时，连接交给 Dispatcher。
- **Dispatcher**：Axis 内置的组件，以 Deployment（2 副本）加 ClusterIP Service 的形式提供，不是 CRD。它读取连接开头的字节，逐条评估同一命名空间下所有 Protocol 的规则，然后把整个连接交给胜出规则所属的 Protocol。没有规则胜出，或胜出的 Protocol 的 Service 无法连接时，由它把原始字节写入死信。
- **Protocol**：一个 CRD，对应一个「帧头家族」。它声明帧头的布局、Dispatcher 用的识别规则，以及一个**核心进程**的部署方式。`Service/<protocol>` 后面是核心进程：它预解析帧头，询问这个 Protocol 下所有已注册的 Parser「这帧是不是你的」，把连接交给胜出的那个。核心进程由 Axis 提供，不含任何具体协议的解析逻辑。
- **Parser**：一个 CRD，对应一个具体的协议变体。Parser 进程里有两部分：**Detector** 回答「这帧是不是我的」，**Codec** 解析报文并发布结果。Parser 独立部署，启动后向所属 Protocol 的核心进程注册。新增一个变体只需要新建一个 Parser 对象，Protocol 和已有的 Parser 都不用改。Parser 可以用任何语言编写。
- **Sink**：读取一个 topic，把记录写入数据库或其他目标。它是独立的 CRD。

设备流量通过普通的 Kubernetes Service 进入集群。Gateway API 是可选的。Kubernetes 内置的 Ingress 只能路由 HTTP/HTTPS，所以不能用它接入设备流量。HTTP 报文入口目前不支持。

## 架构

```mermaid
graph LR
    devices["设备"] --> receiver["Receiver"]
    receiver -- "指定 protocolRef<br/>模式 a" --> svcSL651["Service/sl651"]
    svcSL651 --> coreSL651["sl651 核心进程"]
    receiver -- "未指定 protocolRef<br/>模式 b" --> dispatcher["Dispatcher"]
    dispatcher -- "匹配 7E 7E" --> svcSL651
    dispatcher -- "匹配 ##" --> svcHJ212["Service/hj212"]
    svcHJ212 --> coreHJ212["hj212 核心进程"]
    dispatcher -- "无匹配<br/>或 Service 不可达" --> deadletter[("死信 stream<br/>AXIS_DEADLETTER")]
    coreSL651 -- "Detector 认领" --> parserNWJC["Parser nwjc<br/>Detector + Codec"]
    coreSL651 -- "Detector 认领" --> parserStd["Parser standard<br/>Detector + Codec"]
    coreSL651 -- "没有 Parser 认领" --> deadletter
    coreHJ212 --> parserHJ212["Parser hj212"]
    parserNWJC --> topicNWJC[["输出 topic<br/>axis.default.sl651.nwjc"]]
    parserStd --> topicStd[["输出 topic<br/>axis.default.sl651.standard"]]
    parserHJ212 --> topicHJ212[["输出 topic<br/>axis.default.hj212.hj212"]]
    topicNWJC --> sink["Sink"]
    topicStd --> sink
    topicHJ212 --> sink
    deadletter -- "由读取死信 topic 的 Sink 消费" --> sink
    sink --> db[("数据库或其他目标")]
```

图中 `sl651` 是一个 Protocol，下面挂了两个 Parser（`nwjc` 和 `standard`）；`hj212` 是另一个 Protocol，只有一个 Parser。示例使用的命名空间是 `default`。Parser 在启动后向所属 Protocol 的核心进程注册（图中未画出注册连接）。输出 topic 的默认名称是 `axis.<namespace>.<protocol>.<parser>`。

死信不会自动进入数据库。需要有 Sink 读取死信 topic，图中才成立，见「死信」一节。

Operator 负责调和 `Protocol`、`Parser`、`Receiver` 和 `Sink`，为每个 Protocol 生成核心进程的 Deployment 和 Service，为每个 Parser 生成 Deployment 和 Service。Operator 只管理 Kubernetes 资源，它不连接数据库，也不解析报文。

## 资源模型

| CRD | 职责 | 不承担的职责 |
|---|---|---|
| **Receiver** | 声明接受设备连接的端口和传输方式；可以指定一个 Protocol | 协议识别、规则匹配、报文解析 |
| **Protocol** | 声明一个帧头家族：帧头布局、Dispatcher 用的识别规则、核心进程的部署方式 | 任何变体的解析逻辑、数据库写入、凭据保存 |
| **Parser** | 声明一个变体：所属的 Protocol、优先级、Parser 镜像、输出 topic。一个 Parser 进程里既有 Detector 也有 Codec | 帧头布局、Protocol 之间的识别规则、数据库写入、凭据保存 |
| **Sink** | 声明读取哪个 topic、写入哪种目标，并作为该 Sink 自身的部署单元 | 数据库实例管理、协议解析 |

Dispatcher 不是 CRD，由 Axis 内置提供，名称固定为 `axis-dispatcher`，部署在 `axis-system` 命名空间。

Operator 为各组件生成的对象名称如下：

| 组件 | Deployment | Service | 端口 |
|---|---|---|---|
| Protocol 核心进程（每个 Protocol 一个） | `<protocol>-core` | `<protocol>` | port 9000，targetPort `core` |
| Parser（每个 Parser 一个） | `<protocol>-<parser>` | `<protocol>-<parser>` | port 9000，targetPort `codec` |
| Receiver（每个 Receiver 一个） | `<receiver>-receiver` | `<receiver>` | port 和 targetPort 都是 `spec.port` |
| Dispatcher（`axis-system` 命名空间） | `axis-dispatcher` | `axis-dispatcher` | port 9100 |

Kubernetes 原生资源承担平台基础设施：

| 需求 | 资源 |
|---|---|
| 入口 | Service，接收 TCP 和 UDP；Gateway API 可选 |
| 组件运行 | Deployment、Service；Dispatcher 另有 PodDisruptionBudget，它属于安装清单，不由 Operator 管理 |
| 数据库 | 由用户选择。CNPG 是 PostgreSQL 的一种选择，不是必需项 |
| 凭据 | Secret 或 ExternalSecret |
| 事件链路 | NATS JetStream |
| 部署 | Flux、Kustomize、Helm、内部 Registry |
| 证书 | cert-manager |

## 数据流

### Receiver 的两种模式

| 模式 | Receiver 的声明 | 连接的去向 | 是否识别协议 |
|---|---|---|---|
| a | `spec.protocolRef` 指定一个 Protocol | 直接交给该 Protocol 核心进程的 Service | 不经过 Dispatcher。核心进程仍然在该 Protocol 内部选择 Parser |
| b | 不指定 Protocol | 交给 Dispatcher 的 Service | 是，由 Dispatcher 在 Protocol 之间选择；Protocol 内部再由核心进程选择 Parser |

模式 a 适用于一个端口只接收一个协议家族的情况。模式 b 适用于多个协议家族共用一个端口的情况。

模式 a 下连接不经过 Dispatcher。因此 Receiver 指定的 Protocol 规则或帧头声明无效时，Receiver 自己的状态会变为 `Ready=False`（`ProtocolResolved` 条件为 `False`，原因是 `ProtocolInvalid`）。模式 b 下规则无效的 Protocol 不进入路由表，只在它自己的状态中报告。

### 识别语义

识别分两层。**Protocol 之间**（不同帧头家族）由 Dispatcher 按规则匹配，规则是 `Protocol` 对象中的数据。**Protocol 内部**（同一帧头家族的变体）由核心进程询问各 Parser 的 Detector 来选择。

#### Protocol 之间：Dispatcher 的规则

Dispatcher 读取连接开头的字节，用它们评估同一命名空间下所有 Protocol 的规则。规则沿用现有的字段：`Magic`、`Prefix`、`Regex` 三种类型，`Text` 或 `Base64` 编码，以及可选的 `offset`、`caseInsensitive`、`priority` 和 `requireBinary`。`requireBinary` 用来限定固定偏移处的原始字节。

`priority` 是规则（`spec.rules[]`）上的字段，不是 Protocol 上的字段。一个 Protocol 的多条规则可以各有不同的优先级。

- **最小匹配长度和待定状态**：每条规则有一个最小匹配长度。`Prefix` 和 `Magic` 的最小匹配长度是偏移量加上值的长度，`Regex` 是表达式可能匹配的最少字节数。规则带有 `requireBinary` 时，最小匹配长度还必须覆盖各个限定所需的字节，即所有限定中最大的「偏移量加长度」。已读取的字节少于这个长度时，规则处于“待定”状态，不会被判定为不匹配。
- **提前排除**：对 `Prefix` 和 `Magic` 规则，一旦已读取的字节与期望值矛盾，这条规则立即被排除。所有规则都被排除时，Dispatcher 不再等待，直接判定为无匹配。
- **Regex 需要超时**：`Regex` 规则在字节不足时既不能判定命中，也不能被提前排除。因此只要路由表里有 `Regex` 规则，没有命中的流量就会等到匹配超时。`Regex` 规则应当锚定完整的帧头，避免写出 `^S` 这类在第一个字节就命中的表达式。
- **大小写**：`Magic` 始终区分大小写。`caseInsensitive` 只作用于 `Prefix` 和 `Regex`，默认是 `false`。
- **选择胜出的规则**：只要还有规则处于待定状态，即使已经有规则命中，Dispatcher 也会继续读取，避免较短的低优先级规则抢先。不再有待定规则时，在已命中的规则中选择胜出者：`priority` 数值小的优先；数值相同时，所属 Protocol 的「命名空间/名称」排序靠前的优先；同一 Protocol 内数值相同的规则，声明在前的优先。
- **超时和缓冲上限**：匹配超时和缓冲上限按该命名空间路由表中的 Protocol 计算。超时取其中最小的值，没有 Protocol 设置时是 5 秒。缓冲取其中最大的值，没有 Protocol 设置时是 4096 字节。
- Dispatcher 只考虑与 Receiver 处于同一命名空间的 Protocol。
- 核心进程尚未就绪的 Protocol 仍然参与匹配。如果它匹配成功，而它的 Service 无法连接，连接以 `ParserUnreachable` 为原因写入死信。
- 不允许跳过未就绪的 Protocol。否则某个 Protocol 滚动更新期间，它的报文会被交给帧头相近的另一个 Protocol。
- 规则无法编译的 Protocol 不进入路由表，并在状态中以 `RulesValid=False` 报告。
- 没有任何规则胜出的连接会写入死信，原因是 `NoMatch` 或 `MatchTimeout`，见「死信」一节。
- Protocol 新增、修改或删除后，Dispatcher 重新加载路由表，不需要重启。
- 如果两个不同 Protocol 的规则在同一个命名空间里有相同的 `priority` 数值，而且它们的规则类型可能重叠，Operator 会发出名为 `PriorityCollision` 的 Warning 事件。这只是警告，Operator 不会拒绝这个对象。

Dispatcher 对每个连接都要遍历路由表中所有的规则。目前只有两个 Protocol，匹配的开销在微秒级。

#### Protocol 内部：Detector

Dispatcher 选定 Protocol 后，连接到达它的核心进程。核心进程做四件事：

1. **预解析帧头。** 按 `Protocol.spec.header` 的声明查看（peek）帧头字节并解析出字段，不消费它们。报文体不预解析，那是 Parser 的事。
2. **询问 Detector。** 把解析出的字段连同连接开头的一小段原文，通过注册连接发给这个 Protocol 下所有已注册的 Parser。每个 Parser 的 Detector 回答「认领」或「不认领」，超时视为不认领。
3. **选择。** 在认领的 Parser 中，`priority` 数值小的胜出；相同时按名称排序。没有 Parser 认领时，连接以 `NoParser` 为原因写入死信。
4. **移交。** 把整条设备连接交给胜出 Parser 的 Codec。

检测的单位是连接，一条连接只检测一次。

#### 同一帧头的变体：nwjc 和 SL651-2014

nwjc 是 SL651 的地区变体。两者的帧头完全相同，只有报文体中数据要素的编码不同。所以它们是同一个 Protocol（`sl651`）下的两个 Parser，Dispatcher 只需要一条「以 `7E 7E` 开头」的规则。

两者的区别由 nwjc 的 Detector 判断。参考实现验证过两种方式：按帧头中的测站编码查站点登记表（主要方式，也是唯一能处理心跳帧的方式），或者看报文体偏移 8、9 两个字节（`F1 F1` 是标准 SL651，`00 F1` 是 nwjc）。第二种方式需要看到第 24 个字节，所以核心进程交给 Detector 的原文默认取连接的前 64 字节。

**不要用帧偏移量 2 处的字节区分它们。** 早期文档用 `DD` 和 `00` 区分，并把这个字节叫「地址首字节」，这是错的：它是中心站地址，每个站点都不一样。

### 连接交接

交给 Parser 的连接就是设备的字节流，逐字节一致，顺序不变。连接先建立到 Protocol 核心进程的 Service（`<protocol>`，端口 9000），核心进程再连接 Parser 的 Codec。核心进程只查看帧头、不消费，所以 Codec 读到的第一个字节仍然是设备发出的第一个字节。

在 Receiver 和 Dispatcher 之间，字节流的前面有一个小头部：依次是魔数、版本和长度，后面是一段 JSON，包含 `receiver`、`namespace`、`transport`、`remoteAddr` 和 `receivedAt`。Dispatcher 在识别协议之前消费这个头部，把同一段 JSON 转交给核心进程（核心进程写死信时要用），不会把它发给 Parser。模式 a 下 Receiver 不写入头部。

Parser 收到的输入有两种分帧方式，由所属 Protocol 的 `spec.transport` 决定：

| `spec.transport` | `AXIS_INPUT_FRAMING` | Parser 收到的内容 |
|---|---|---|
| `TCP`（默认） | `stream` | 设备的原始字节流，分帧由 Parser 自己完成 |
| `UDP` | `lengthPrefix` | 每个 frame 是 4 字节的大端长度，后面跟着一个数据报 |

Operator 根据每个 Parser 所属 Protocol 的 `spec.transport` 注入 `AXIS_INPUT_FRAMING`。Parser 必须读取这个变量，因为同一个镜像可能用于任意一种传输方式。Receiver 的 `transport` 必须与它指定的 Protocol 的 `spec.transport` 一致，模式 a 下 Operator 会校验这一点。这也是 `spec.transport` 必须填写的原因。

### UDP

UDP 数据报是自包含的，因此指定了 Protocol 的 Receiver 可以不经过 Dispatcher，直接把数据报交给该 Protocol 核心进程的 Service。不指定 Protocol 的 UDP Receiver 仍然把数据报交给 Dispatcher 识别。核心进程对每个数据报单独询问 Detector 并选择 Parser。

数据报通过 TCP 交给核心进程和 Parser，格式是 4 字节的大端长度，后面跟着数据报本身（即 `AXIS_INPUT_FRAMING=lengthPrefix`）。因此 Parser 不需要打开 UDP socket。

### 回复方向

Receiver、Dispatcher 和核心进程都在两个方向上转发数据。SL651 这类协议需要回复帧，设备在收不到回复时会重发。

### 滚动更新

Protocol 核心进程、Parser 或 Dispatcher 的滚动更新会中断正在处理的连接，这是已经接受的取舍。Parser 有 60 秒的终止宽限期，必须把它已经收到的内容至少发布一次；它先断开注册连接，再处理已接受的连接。核心进程固定 1 个副本（原因见 [设计文档](./docs/design.md)），重启后 Parser 自动重新注册。Dispatcher 部署为 2 个副本，`maxUnavailable` 为 0，并配有 PodDisruptionBudget。

单个 Parser 的滚动更新不影响其他 Parser。

## 死信

没有任何规则胜出的流量、无法交给 Protocol 的流量，以及 Protocol 内部没有 Parser 认领的流量，都不能直接丢弃，所以 Axis 把这些连接的原始字节写入死信。写入者有两个：Dispatcher 负责「没有规则胜出」「匹配到的 Protocol 无法连接」；Protocol 核心进程负责「没有 Parser 认领」「Parser 中途关闭」。

死信通过一个有界的内存队列写入，所以存储变慢或不可用时，已经接受的流量不会被阻塞。代价是死信只能尽力而为，不保证每条记录都能保存下来。队列已满、NATS 不可用或 stream 已满时，记录会被丢弃并计数。

| 项目 | 默认值 |
|---|---|
| stream | `AXIS_DEADLETTER` |
| stream 绑定的 subject | `axis-deadletter.>` |
| 每条记录的 subject | Dispatcher：`axis-deadletter.<namespace>.<receiver>.<reason>`；核心进程：`axis-deadletter.<namespace>.<receiver>.NoParser`，模式 a 下没有 Receiver 名称，用 `axis-deadletter.<namespace>.<protocol>.NoParser` |
| 保留时间 | 7 天 |
| 最大容量 | 1 GiB |
| 容量超出时 | 丢弃最旧的记录（`DiscardOld`） |
| 每条记录的原始字节上限 | 8 KiB，超出的部分被截断并标记 |

死信使用单独的 stream，因为现有的 `AXIS_EVENTS` stream 已经拥有 `axis.>` 这个 subject，而两个 stream 的 subject 不能重叠。

每条记录发布到一个具体的 subject 上。Sink 需要读取死信时，把 `sourceTopic` 设为具体的 subject，或者设为 Sink 实现支持的通配符。现有的消费者按 subject 过滤来绑定，下面的示例使用 `axis-deadletter.default.>`；对通配符的支持在迁移的第 9 步实现。

每条记录包含以下字段：

| 字段 | 含义 |
|---|---|
| `schemaVersion` | 记录格式的版本 |
| `id` | 记录 ID |
| `reason` | 写入死信的原因 |
| `transport` | 传输方式 |
| `receiver` | 接收这个连接的 Receiver。模式 a 下为空 |
| `namespace` | 命名空间 |
| `remoteAddr` | 设备的地址。模式 a 下为空 |
| `receivedAt` | 接收时间。模式 a 下为空 |
| `protocol` | 匹配到的 Protocol，没有匹配时没有值 |
| `parser` | 选中的 Parser，没有选中时没有值 |
| `bytesTotal` | 收到的字节数 |
| `bytesStored` | 保存的字节数 |
| `truncated` | 原始字节是否被截断 |
| `payload` | 原始字节，Base64 编码 |
| `message` | 供人阅读的说明 |

`reason` 的取值：

| 原因 | 写入者 | 含义 |
|---|---|---|
| `NoMatch` | Dispatcher | 所有规则都在匹配之前被排除；或者达到了缓冲上限；或者匹配超时已到，并且没有规则处于待定状态 |
| `MatchTimeout` | Dispatcher | 匹配超时已到，并且至少还有一条规则处于待定状态，在等待更多的字节 |
| `ParserUnreachable` | Dispatcher | 有规则胜出，但无法建立到该 Protocol 核心进程的 Service 的连接 |
| `ParserClosedMidStream` | 核心进程 | 设备还在发送时，Parser 的 Codec 关闭了连接。记录只保存 Codec 关闭之后从设备读到的字节，最多到每条记录的上限；`bytesTotal` 是到目前为止收到的总字节数 |
| `NoParser` | 核心进程 | 连接已到达某个 Protocol 的核心进程，但没有任何已注册的 Parser 认领它：所有 Detector 都回答不认领或超时，或者这个 Protocol 下没有已注册的 Parser |

`NoMatch` 是 Dispatcher 层没有任何 Protocol 规则命中；`NoParser` 是 Protocol 已经选定，只是它下面没有 Parser 处理。

原始帧里可能带有设备地址，所以不要把 payload 写入日志。

## Parser 约定

一个 Parser 进程里有两个角色：**Detector** 回答「这帧是不是我的」，**Codec** 解析报文并发布结果。两者必须一起提供。Parser 的作者需要实现以下约定：

- **注册。** 启动后连接所属 Protocol 的核心进程（地址在 `AXIS_CORE_ADDRESS`），发送一条 register 消息，然后保持这条连接不断开。连接断开等于下线，必须自动重连。
- **Detector。** 通过注册连接应答核心进程的 detect 请求：认领或不认领。超时视为不认领。Detector 只需判断「这帧是不是我的」，不需要识别其他 Protocol。
- **Codec 监听。** 在 `AXIS_PORT` 指定的端口上监听 TCP。核心进程把设备连接交到这里。
- 读取环境变量 `AXIS_INPUT_FRAMING`，按它决定如何读取输入。输入可能是设备的原始 TCP 字节流（`stream`），也可能是带 4 字节大端长度前缀的 UDP 数据报（`lengthPrefix`），见上文「连接交接」和「UDP」两节。分帧始终由 Parser 完成。
- 只向自己的输出 topic 发布消息。输出 topic 默认是 `axis.<namespace>.<protocol>.<parser>`。
- 需要回复设备时，把回复帧写回同一条连接。核心进程、Dispatcher 和 Receiver 会把它转回设备。
- 同一 Protocol 下的每个 Codec 都要能处理没有数据要素的帧（例如心跳）并写回应答。
- 收到终止信号后，先断开注册连接，再在 60 秒的宽限期内把已经收到的内容至少发布一次。

注册连接上交换的是按行分隔的 JSON。选 JSON 是为了让任何语言都能实现，所以 Parser 仍然可以用任何语言编写。线协议的细节见 [设计文档](./docs/design.md) 第 7 节。

Operator 向 Parser 注入以下环境变量：

| 变量 | 含义 |
|---|---|
| `AXIS_CORE_ADDRESS` | 所属 Protocol 核心进程的地址，Parser 向它注册 |
| `AXIS_PARSER_NAME` | Parser 的名称，用于填写记录中的 `parser` 字段 |
| `AXIS_PARSER_PRIORITY` | Parser 的优先级，注册时上报 |
| `AXIS_PORT` | Codec 的监听端口 |
| `AXIS_INPUT_FRAMING` | 输入的分帧方式：`stream` 或 `lengthPrefix`。Parser 必须读取它，因为同一个镜像可能用于 TCP，也可能用于 UDP |
| `AXIS_NATS_URL` | NATS 地址 |
| `AXIS_NATS_USER` | NATS 用户名，来自 Secret |
| `AXIS_NATS_PASSWORD` | NATS 密码，来自 Secret |
| `AXIS_PROTOCOL_NAME` | 所属 Protocol 的名称 |
| `AXIS_OUTPUT_SUBJECT` | 输出 topic |

NATS 的凭据通过环境变量 `AXIS_NATS_USER` 和 `AXIS_NATS_PASSWORD` 传递，不挂载文件。对任何语言来说这都是最简单的约定。Operator 用 `valueFrom.secretKeyRef` 从 Secret 生成这两个环境变量，凭据的值不会写进 Parser 对象。能够读取 Pod spec 的人可以看到这两个变量的来源和取值方式，这是 Kubernetes 对「来自 Secret 的环境变量」的常规行为；如果需要更严格的隔离，应当限制读取 Pod 的权限。

Go 开发者可以使用 [`sdk`](./sdk) 模块里的 `sdk/parser.Message` 记录契约。

## 本地优先持久化

解析后的记录先写入本地数据库，写入成功后再通知下游。这样，第三方数据库写入成功而本地数据库写入失败所造成的不一致就可以避免。

```text
Parser → 输出 topic
PostgreSQL Sink → PostgreSQL + outbox
outbox → publishes topic
下游 Sink → publishes topic
```

PostgreSQL 的数据写入和 outbox 写入在同一个事务中提交。relay 轮询 `axis_outbox_events` 表，按顺序发布未发布的事件，成功后标记 `published_at`。事件 ID 同时作为 JetStream 的 `Nats-Msg-Id` 幂等键。数据库凭据保存在 Secret 中。

这部分逻辑已经实现在 `internal/sink` 和 `internal/event` 中，目前仍由旧的 Pipeline CRD 驱动。迁移后，它由 Sink CRD 驱动：outbox relay 运行在每个 Sink 自己的进程里，每个 Sink 一个 relay。Operator 不连接数据库。不依赖 CNPG 的连接方式是后续的工作，在迁移的第 9 步处理。后续还会支持其他类型的数据库。

### Sink 的状态

迁移后，Operator 为每个 Sink 写入以下状态条件：

| 条件 | 含义 |
|---|---|
| `TargetResolved` | Sink 引用的目标已经解析 |
| `Running` | 由 Operator 根据 Sink Deployment 的可用副本写入。正在启动时原因是 `SinkStarting`，运行失败时原因是 `SinkRuntimeFailed` |
| `Ready` | Sink 可以正常工作 |

`MySQL`、`HTTP` 和 `NATS` 类型目前只在旧的 Pipeline CRD 中有声明，没有实现。现有的代码遇到这些类型时会直接跳过，不启动任何消费者，Pipeline 的状态仍然显示为健康。

迁移后，使用这些类型的 Sink 会上报 `Ready=False`，原因是 `SinkTypeNotImplemented`，不会再在什么都不做的情况下显示为健康。由 Sink CRD 驱动的实现属于迁移的第 9 步。

每个 Sink 使用自己的 ServiceAccount，只能更新自己的 Sink 状态。Operator 通过 Role 授予这个权限，不与 Sink 共享 Operator 的 ServiceAccount。

### Outbox 表结构

`axis_outbox_events` 的核心字段：

| 字段 | 用途 |
|---|---|
| `id` | 事件 ID，发布时作为 JetStream 的 `Nats-Msg-Id` |
| `pipeline_name` / `sink_name` | 保证每个 sink 的本地发布顺序 |
| `topic_name` / `payload` | 目标 topic 和解析后的结构化记录 |
| `idempotency_key` | 下游消费或写入的幂等键 |
| `created_at` / `published_at` | 排序，以及 relay 完成的标记 |

Schema 由 Sink 启动时的 `EnsureSchema` 幂等创建。outbox 的 DSN 从挂载的 Secret 文件读取，不会出现在容器参数或进程参数中。

### 投递语义

topic 上的记录是至少投递一次的。Sink 的写入语句应当是幂等的，这样同一条记录被投递两次时不会重复写入。读取死信 topic 的 Sink 也需要遵守这一点。

### 指标

现有的投递指标（`axis_event_handler_failures_total`、`axis_event_dead_letters_total`）使用 `pipeline` 作为标签，表示记录属于哪个 Pipeline。Pipeline 移除后，这个标签改为 `sink`，表示记录属于哪个 Sink。这是一项破坏性变更：按 `pipeline` 标签筛选的仪表盘和告警规则都需要修改。

### 迁移说明

Pipeline 移除后，Operator 的以下启动参数会一并移除：

| 参数 | 原用途 | 移除后的替代 |
|---|---|---|
| `--enable-sinks` | 在 Operator 进程内启动 PostgreSQL sink 消费者和 outbox relay | 每个 Sink 的进程内运行自己的 relay |
| `--sink-outbox-dsn-file` | Operator 读取 outbox 的 DSN 文件 | Sink 自己读取连接信息，Operator 不连接数据库 |
| `--sink-outbox-dsn` | 直接给出 outbox 的 DSN | 同上 |
| `--event-system-url` | Operator 连接 NATS JetStream | Operator 不需要连接 NATS，参数一并移除 |

新增的参数描述 Operator 要部署的内置组件：`--receiver-image`、`--dispatcher-image`、`--sink-image`、`--dispatcher-name`、`--dispatcher-namespace`、`--nats-secret-namespace`、`--nats-secret-name`。完整说明见 [AGENTS.md](./AGENTS.md) 第 9 节。

## 示例

下面的示例表达目标设计。这些 CRD 还没有实现，示例中的字段是目标字段。

Protocol 描述一个帧头家族，字段平铺在 `spec` 下：

| 字段 | 是否必填 | 含义 |
|---|---|---|
| `spec.transport` | 必须填写 | `TCP` 或 `UDP`，默认值 `TCP`。决定注入给 Parser 的 `AXIS_INPUT_FRAMING`，并用于校验 Receiver 的传输方式是否一致 |
| `spec.header[]` | 必填 | 帧头布局声明，至少一项。每项包含 `name`、`offset`、`length`、`encoding`（`BCD`、`Hex` 或 `ASCII`，默认 `BCD`） |
| `spec.rules[]` | 必填 | Dispatcher 用的识别规则，至少一条。每条规则包含 `kind`、`value`、`encoding`、`offset`、`caseInsensitive`、`priority`、`requireBinary[]` |
| `spec.detector.timeout` | 可选 | 核心进程等待 Detector 应答的时间，默认 200ms |
| `spec.detector.maxFrameBytes` | 可选 | 交给 Detector 的原文上限，默认 64 字节 |
| `spec.bufferSize` | 可选 | 识别阶段缓冲的字节数 |
| `spec.matchTimeout` | 可选 | Dispatcher 的匹配超时 |
| `spec.image` | 必填 | 核心进程的镜像，由 Axis 提供，所有 Protocol 通用 |
| `spec.replicas` | 可选 | 核心进程的副本数，只能填 1 |
| `spec.resources` | 可选 | 核心进程的资源请求和限制，类型是 `corev1.ResourceRequirements` |
| `spec.env` | 可选 | 核心进程的设置，类型是 `corev1.EnvVar` 的列表。Operator 注入的变量不要写在这里 |

Parser 描述一个变体：

| 字段 | 是否必填 | 含义 |
|---|---|---|
| `spec.protocolRef` | 必填 | 所属的 Protocol |
| `spec.priority` | 可选 | 多个 Parser 都认领时，数值小的胜出。默认 100 |
| `spec.image` | 必填 | Parser 镜像，同一个镜像里既有 Detector 也有 Codec |
| `spec.port` | 可选 | Codec 的监听端口，默认 9000 |
| `spec.replicas` | 可选 | 副本数，默认 1，最小值 0 |
| `spec.resources` | 可选 | 资源请求和限制，类型是 `corev1.ResourceRequirements` |
| `spec.env` | 可选 | 这个变体专用的设置，类型是 `corev1.EnvVar` 的列表 |
| `spec.outputTopic` | 可选 | 输出 topic，默认 `axis.<namespace>.<protocol>.<parser>` |

一个 Protocol（`sl651`）和它下面的两个 Parser（`nwjc` 和 `standard`）：

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: sl651
spec:
  transport: TCP
  image: registry.internal.example.com/axis/protocol-core:1.0.0
  # 所有 SL651 变体共有的前 14 个字节。
  header:
    - name: startMark
      offset: 0
      length: 2
      encoding: Hex
    - name: centerAddress     # 中心站地址，每个站点不同，不能用来识别变体
      offset: 2
      length: 1
    - name: stationAddress    # 测站编码，Detector 按它查站点登记表
      offset: 3
      length: 5
    - name: password
      offset: 8
      length: 2
    - name: functionCode
      offset: 10
      length: 1
    - name: bodyLength
      offset: 11
      length: 2
    - name: bodyStartMark
      offset: 13
      length: 1
  rules:
    - kind: Magic
      value: "fn4="          # 7E 7E。nwjc 和标准 SL651 的帧头相同，不需要其他限定
      encoding: Base64
      priority: 100
  # Deployment（sl651-core）和 Service（sl651）由 Operator 生成。
---
apiVersion: axis.keveon.com/v1alpha1
kind: Parser
metadata:
  name: nwjc
spec:
  protocolRef: sl651
  # nwjc 的 Detector 按站点登记表认领，所以优先级高。
  priority: 100
  image: registry.internal.example.com/parsers/nwjc:1.0.0
  env:
    - name: NWJC_STATIONS
      valueFrom:
        configMapKeyRef:
          name: nwjc-stations
          key: stations
  # outputTopic 默认是 axis.<namespace>.sl651.nwjc，不需要填写。
  # Deployment 和 Service（sl651-nwjc）由 Operator 生成。
---
apiVersion: axis.keveon.com/v1alpha1
kind: Parser
metadata:
  name: standard
spec:
  protocolRef: sl651
  priority: 200
  image: registry.internal.example.com/parsers/sl651-standard:1.0.0
```

模式 a 的 Receiver。所有连接直接交给 sl651 核心进程的 Service，不经过 Dispatcher；核心进程再在 sl651 内部选择 Parser。Receiver 的 `transport` 必须与 Protocol 的 `spec.transport` 一致：

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Receiver
metadata:
  name: sl651-ingest
spec:
  port: 9201
  transport: TCP
  protocolRef: sl651
```

模式 b 的 Receiver。连接交给 Dispatcher 识别：

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Receiver
metadata:
  name: shared-ingest
spec:
  port: 9000
  transport: TCP
```

一个 Sink，读取 nwjc 的输出 topic 并写入 PostgreSQL：

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Sink
metadata:
  name: nwjc-history
spec:
  type: PostgreSQL
  # 与 nwjc 这个 Parser 的输出 topic 一致。
  sourceTopic: axis.default.sl651.nwjc
  # PostgreSQL 类型的 Sink 必须填写 publishesTopic。
  publishesTopic: axis.default.sl651.nwjc.persisted
  # 投递失败记录的 topic（字段名 deadLetterTopic）。它与协议死信的 stream 无关。
  # PostgreSQL 类型的 Sink 必须填写这一项。
  delivery:
    deadLetterTopic: axis.default.nwjc-history.failed
  postgreSQL:
    # CNPG Database 对象。
    database:
      name: nwjc-history
    # Secret 由管理员或 ExternalSecret 创建，不要把真实凭据提交到 Git。
    secretRef:
      name: nwjc-history-credentials
    schema: public
    table: measurements
```

Sink 中 PostgreSQL 专用的字段都在 `spec.postgreSQL` 下；`spec.sourceTopic`、`spec.publishesTopic` 和 `spec.delivery` 属于 Sink 本身。一个 Sink 对象就是一个 sink，不再有 `spec.sinks` 列表。

| 字段 | 是否必填（`type: PostgreSQL` 时） | 含义 |
|---|---|---|
| `spec.sourceTopic` | 必填 | 读取的 topic |
| `spec.publishesTopic` | 必填 | 写入成功的事件发布到这个 topic。现有的校验要求 PostgreSQL 类型必须填写 |
| `spec.delivery.deadLetterTopic` | 必填 | 投递失败记录的 topic（字段名 `deadLetterTopic`）。它与协议死信的 stream 是两回事：前者记录 Sink 没有投递成功的消息，后者记录 Dispatcher 无法交给任何 Parser 的原始字节。现有的校验要求 PostgreSQL 类型必须填写 |
| `spec.postgreSQL.database` | 必填 | CNPG `Database` 对象的引用 |
| `spec.postgreSQL.secretRef` | 可选 | 保存数据库凭据的 Secret。省略时使用 CNPG 为该 Database 创建的 Secret |
| `spec.postgreSQL.schema` | 可选 | 目标 schema |
| `spec.postgreSQL.table` | 与 `statement` 二选一 | 目标表 |
| `spec.postgreSQL.statement` | 与 `table` 二选一 | 参数化的 SQL 语句 |

凭据 Secret 需要包含 `username`，以及 `password` 或 `password-file` 中的一个。可选的键有 `host`、`port`、`dbname` 和 `sslmode`。在迁移的第 9 步之前，省略 `host` 和 `dbname` 时会按 CNPG 的命名约定回退（`<database>-rw` 和 Database 的名称），所以这一阶段的 PostgreSQL Sink 仍然依赖 CNPG。

一个读取协议死信的 Sink，把死因记录写入 PostgreSQL。这个示例依赖对通配符 `sourceTopic` 的支持，属于迁移的第 9 步：

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Sink
metadata:
  name: dead-letter-history
spec:
  type: PostgreSQL
  # 读取 default 命名空间下所有 Receiver、所有原因的死信。
  sourceTopic: axis-deadletter.default.>
  publishesTopic: axis.default.dead-letter-history.persisted
  delivery:
    deadLetterTopic: axis.default.dead-letter-history.failed
  postgreSQL:
    database:
      name: dead-letter-history
    secretRef:
      name: dead-letter-history-credentials
    table: protocol_dead_letters
```

## 状态条件

迁移后，Operator 为四种资源写入以下状态条件。

Receiver：

| 条件 | 为 `True` 时 | 为 `False` 时 |
|---|---|---|
| `ProtocolResolved` | 没有设置 `protocolRef`（原因 `NotRequired`），或者引用的 Protocol 有效 | 设置了 `protocolRef`，但 Protocol 不存在（`ProtocolNotFound`），或者它的 `RulesValid` 或 `HeaderValid` 为 `False`（`ProtocolInvalid`） |
| `DispatcherAvailable` | 设置了 `protocolRef`（原因 `NotRequired`），此时连接不经过 Dispatcher；否则表示 Operator 看到 Dispatcher 的 Service 有就绪的 endpoint | 没有设置 `protocolRef`，并且 Dispatcher 的 Service 没有就绪的 endpoint |
| `Ready` | 以上两个条件都是 `True` | 任一条件为 `False` |

Protocol：

| 条件 | 含义 |
|---|---|
| `RulesValid` | 规则可以编译 |
| `HeaderValid` | 帧头声明可以编译：字段不重叠、不超过 `bufferSize` |
| `Deployed` | 核心进程的 Deployment 和 Service 存在，并且与期望状态一致 |
| `Ready` | 以上三个条件都是 `True`，并且核心进程至少有一个副本可用；否则原因是 `CoreNotAvailable`。`Ready` 不要求有已注册的 Parser |

Parser：

| 条件 | 含义 |
|---|---|
| `ProtocolResolved` | `protocolRef` 指向的 Protocol 存在且在同一个命名空间；否则原因是 `ProtocolNotFound` |
| `Deployed` | Deployment 和 Service 存在，并且与期望状态一致 |
| `Registered` | 至少有一个 Pod 已向所属 Protocol 的核心进程注册。副本数为 0 时原因是 `ScaledToZero` |
| `Ready` | 以上三个条件都是 `True` |

模式 a 下，Receiver 指定的 Protocol 规则或帧头声明无效时，Receiver 不会变为 `Ready`。这是因为该模式的连接不经过 Dispatcher，问题没有其他途径暴露出来。Parser 没有注册不会让 Receiver 或 Protocol 变为不就绪，它只表现为 `NoParser` 死信。

## 隔离环境部署

Axis 面向多数节点没有公网的环境：

1. 所有镜像、Chart 和 Flux OCI artifact 同步到内部 Registry。
2. 可指定上游 Registry；隔离集群的联网节点运行本地 Registry 并从上游同步。
3. Flux `OCIRepository` 和 `HelmRepository` 只引用本地 Registry。
4. 联网节点通过 taint、`nodeSelector` 和 NetworkPolicy 限制。
5. cert-manager 控制器离线运行；ACME DNS-01 challenge Pod 调度到联网节点。
6. 内部证书使用 CA/SelfSigned issuer，公网证书使用 DNS-01。

需要同步到内部 Registry 的镜像：

| 镜像 | 用途 |
|---|---|
| `registry.internal.example.com/axis/operator` | Operator |
| `registry.internal.example.com/axis/receiver` | Receiver |
| `registry.internal.example.com/axis/dispatcher` | Dispatcher |
| `registry.internal.example.com/axis/protocol-core` | Protocol 核心进程，所有 Protocol 共用 |
| `registry.internal.example.com/nats` | NATS JetStream |
| 各个 Parser 的镜像 | 由协议开发者提供，在 Parser 对象中引用 |

`deploy/nats/jetstream.yaml` 是由 NATS Chart `nats-2.15.3` 生成的 JetStream 清单。清单里的镜像已经指向内部 Registry 占位符，部署前必须替换为实际的内部 Registry。

## 开发

仓库正处于架构迁移阶段，第 1～5 步已完成。代码里现在有四个 CRD（`Receiver`、`Protocol`、`Parser`、`Sink`）、共享识别库 `internal/identify`（含帧头声明的编译、预编译路由表和嗅探）、按命名空间热加载路由表的 `internal/dispatcher`、Protocol 核心进程 `internal/protocolcore`（Parser 注册、Detector 询问、按 priority 选择、连接移交、`NoParser` 死信）和 `internal/deadletter`（死信记录和有界队列），以及为这些 CRD 生成 Deployment、Service、ServiceAccount 和 Role 的 Operator。Receiver 和 Dispatcher 的入口、连接中继、JetStream 死信写入和核心进程镜像尚未实现（第 6～9 步），本文档中关于这些数据面行为的内容都是目标设计。

识别缺陷（`requireBinary` 所需字节未到达时被判为不匹配）已经修复，识别代码也已抽取到共享库 `internal/identify`。这两步是迁移的第 1、2 步。之后的步骤见 [AGENTS.md](./AGENTS.md) 第 9 节。

Operator 的权限也随之调整。Dispatcher 的 PodDisruptionBudget 属于安装清单，不由 Operator 创建，所以 Operator 的 RBAC 规则中不再包含 `poddisruptionbudgets`。Operator 保留的权限是：`protocols`、`parsers`、`receivers`、`sinks` 及它们的 `status` 和 `finalizers`，`deployments`，`services`，`events`（创建和更新），读取 `secrets`，`leases`，以及需要时对命名空间的 watch。

```bash
gofmt -w .
go vet ./...
go test ./...
go build -o bin/axis ./cmd/axis
```

迁移的步骤和目标代码结构见 [AGENTS.md](./AGENTS.md)。

## 许可证

Axis（枢界）基于 [Mozilla Public License 2.0](https://www.mozilla.org/en-US/MPL/2.0/) 发布。
