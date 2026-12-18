# Axis 详细设计

> **本文描述目标设计，代码正在按本文迁移。** 仓库中的代码仍按旧设计实现:`Pipeline` 和 `Protocol`
> 两个 CRD、只校验引用而不创建任何资源的 Operator、一个尚未接入数据面的识别库 `internal/identify`、
> 事件层,以及带事务性 outbox 的 PostgreSQL sink。`Receiver`、`Dispatcher`、`Parser` 和 `Sink` 这四个
> CRD、Dispatcher 组件和 Protocol 核心进程**目前都还没有实现**,代码中不存在,也没有任何链路可以端到端
> 运行。文中「Dispatcher 写入死信」「核心进程预解析帧头」「Operator 生成 Deployment」之类的表述,
> 描述的都是迁移完成后的行为。

本文是 Axis 的详细设计记录,面向实现和运维人员。架构边界和协作规则见 [AGENTS.md](../AGENTS.md),
概览见 [README](../README.md)。本文与 AGENTS.md 冲突时,以 AGENTS.md 为准。

## 1. 目标与范围

### 1.1 目标

- 设备通过 TCP 或 UDP 发送报文。Axis 接受连接,先判断它属于哪个帧头家族(`Protocol`),再在这个
  Protocol 内部判断由哪个 Parser 处理,交给该 Parser 的 Codec,再把解析结果写入数据库或转发出去。
- 终态是一个真正的 Kubernetes Operator。用户声明 `Receiver`、`Protocol`、`Parser`、`Sink` 四种资源,
  Operator 创建并管理它们背后的 Deployment、Service 和配置。
- 目标环境是多数节点没有互联网的 K3s 集群,所有镜像都从内部 Registry 拉取。
- 识别分两层:Protocol 之间的识别规则是数据,写在 `Protocol` 对象里,由 Dispatcher 在本地匹配;
  Protocol 内部的选择由各 Parser 的 Detector 完成。Detector 的询问和应答只约定线协议,不限定
  实现语言,Parser 仍然可以用任何语言编写。

### 1.2 非目标

| 非目标 | 说明 |
|---|---|
| 自研控制平面 | 不实现 API Server、etcd 存储、调度器、节点 Agent 或 systemd 管理,这些由 K3s 提供 |
| 在核心中实现协议 | Axis 不包含任何具体工业协议的解析代码。协议解析属于 Parser 镜像 |
| HTTP 报文入口 | 本次不支持,没有对应的 CRD 字段和代码 |
| 向第三方原始转发(tap) | 本次不做。以后在 Dispatcher 上重新设计,当前没有可用的 tap 功能 |
| MySQL、HTTP、NATS 类型的 Sink | 类型已在 CRD 中声明,但没有实现。创建后 `Ready=False`,原因 `SinkTypeNotImplemented` |

### 1.3 设计过程中改变的决定

| 原决定 | 现决定 | 原因 |
|---|---|---|
| Gateway API 是必选入口 | 流量通过普通 Kubernetes Service 进入,Gateway API 可选 | Kubernetes 内置的 Ingress 只路由 HTTP 和 HTTPS,不能路由 TCP 和 UDP。要求每个集群安装 Gateway API 和网关实现,会增加隔离环境的部署负担 |
| 入口组件叫 Axis Ingress | 拆成 Receiver 和 Dispatcher | 「Ingress」与 Kubernetes 内置资源重名且含义不同。接收不需要协议知识,识别需要,两者是不同的职责 |
| 用户分别编写 Parser 的 Deployment 和 Service,再用 `Protocol` 引用 | 用户只写 `Protocol`,Operator 生成 Deployment 和 Service | 一个协议的识别规则和它的 Parser 属于同一个部署单元,分开写要求用户重复维护名称和端口 |
| `Pipeline` CRD 编排入口、协议和 sink | 取消 `Pipeline`,改为 `Receiver`、`Protocol`、`Parser`、`Sink` 四个互相独立的 CRD | 组件之间只通过字节流、注册连接和 topic 连接,不需要一个 CR 去编排其他 CR。`Sink` 对象本身就是一个 sink,不再有 `spec.sinks` 列表 |
| 一个 `Protocol` 就是一个 Parser,Parser 不是 CRD | `Protocol` 是帧头家族的核心(帧头声明、规则和核心进程),`Parser` 是独立 CRD,一个 Protocol 可以有多个 Parser | 帧头相同、只有报文体编码不同的变体(例如 nwjc 相对于 SL651-2014)无法在 Protocol 之间用规则区分。让 Parser 独立部署后,新增变体只需要新建一个 `Parser`,不修改 `Protocol` 和任何已有组件 |
| Operator 只校验引用 | Operator 创建并管理资源 | 只校验引用的 Operator 不是完整的 Operator,用户仍然要手工部署 Parser |
| 死信由独立的 Fallback 组件写入 | Dispatcher 自己写死信 | 无匹配的连接已经在 Dispatcher 手里,交给另一个组件只是多一次转发 |
| PostgreSQL sink 通过 host、port 和数据库名连接 | PostgreSQL sink 只通过 CNPG `Database` 对象取得连接 | 当前代码只实现了 CNPG 这一种方式。不依赖 CNPG 的直连配置留到后续步骤,见第 11 节步骤 9 |

### 1.4 被否决的方案

| 方案 | 否决原因 |
|---|---|
| Parser 从共享队列认领报文 | 一条消息被某个 Parser 拒绝后,消息系统只会立即重投同一条消息,不会转交给其他消费者。识别结果因此取决于谁先取到消息,而不是取决于协议。另外,Receiver 在不了解协议的情况下无法对 TCP 字节流切帧,也就无法把字节流变成一条条独立的消息 |
| 在选定 Protocol 之前,逐个询问所有 Protocol 的所有 Parser 能否识别每一帧 | 每一帧都要在热路径上向所有 Parser 发起询问,形成瓶颈和单点。Protocol 之间的识别写成数据之后,Dispatcher 在本地就能完成。Protocol **内部**的 Detector 询问不在此列:它只发生在 Dispatcher 已经选定 Protocol 之后,询问范围是该 Protocol 下已注册的少数几个 Parser,并且有超时 |
| 独立的 Fallback 组件 | 无匹配的连接已经在 Dispatcher 中。再转交一次只增加一个部署单元和一次转发,没有换来隔离或复用 |
| 只用 Gateway API 作为入口 | 内置 Ingress 只路由 HTTP 和 HTTPS。TCP 和 UDP 需要网关实现加 TCPRoute、UDPRoute,而普通 Service 就能暴露 TCP 和 UDP 端口。Gateway API 仍可作为可选的前置层 |

## 2. 组件

Axis 的组件只通过字节流、注册连接和 topic 连接。没有任何 CR 编排另一个 CR。

```text
设备 ──TCP/UDP──> Service/<receiver> ──> Receiver
                                           │
              模式 (a):指定了 protocolRef    │   模式 (b):未指定 protocolRef
                 ┌─────────────────────────┴─────────────────────────┐
                 ▼                                                   ▼
     Service/<protocol> ──> 核心进程 ──> Parser ──> 输出 topic   Service/axis-dispatcher ──> Dispatcher
                 ▲           │                                           │
                 └────匹配───┴───────────────────────────────────────┤
                             │                                           ├── 无匹配或 Service/<protocol> 不可达
                             │                                           ▼
                             │                                     死信 topic ──> Sink
                             └── 没有 Parser 认领 ──> 死信 topic

Parser ──注册连接(启动后建立,保持不断开)──> 核心进程
```

Sink 从输出 topic 或死信 topic 读取记录。Parser 不直接连接任何数据库。Operator 不连接任何数据库,
outbox relay 运行在每个 Sink 自己的进程里。`Service/<protocol>` 后面是核心进程,不是 Parser。

### 2.1 Receiver

| 项目 | 内容 |
|---|---|
| 职责 | 在一个端口上接受设备连接或数据报,把字节转发到一个 Protocol 的 Service 或 Dispatcher |
| 必须知道 | 监听端口、传输层、上游地址 |
| 必须不知道 | 任何协议、任何识别规则、哪个 Parser 可用。它不读取报文内容 |
| Kubernetes 对象 | 每个 `Receiver` 一个 `Deployment`(名称 `<receiver name>-receiver`)和一个 `Service`(名称 `<receiver name>`)。Service 的类型取自 `spec.serviceType`,`port` 和 `targetPort` 都取 `spec.port` |
| 收到的配置 | 全部通过环境变量注入,见下表 |

| 环境变量 | 含义 |
|---|---|
| `AXIS_LISTEN_PORT` | 监听端口,来自 `spec.port` |
| `AXIS_TRANSPORT` | `TCP` 或 `UDP`,来自 `spec.transport` |
| `AXIS_UPSTREAM_MODE` | `protocol` 表示直连一个 Protocol,`dispatcher` 表示交给 Dispatcher |
| `AXIS_UPSTREAM_HOST` / `AXIS_UPSTREAM_PORT` | 上游 Service 的名称和端口 |
| `AXIS_RECEIVER_NAME` / `AXIS_NAMESPACE` | 自己的名字和命名空间,写进交给 Dispatcher 的头部 |

Receiver 不访问 NATS,也不需要数据库凭据。

### 2.2 Dispatcher

| 项目 | 内容 |
|---|---|
| 职责 | 读取每个连接的前几个字节,按优先级匹配 `Receiver` 所在命名空间中所有 `Protocol` 的规则,把整条连接交给匹配的 Protocol 的核心进程。没有匹配,或匹配的 Protocol 的 Service 不可达时,把原始字节写入死信 topic |
| 必须知道 | 所有 Protocol 的已编译规则(路由表)、每个 Protocol 的 Service 地址、死信 stream 和 NATS 地址 |
| 必须不知道 | 任何具体协议。规则全部来自 `Protocol` 对象 |
| Kubernetes 对象 | 内置的 `Deployment`(2 副本,`maxUnavailable: 0`)、一个 `PodDisruptionBudget` 和一个 ClusterIP `Service`。Service 名称为 `axis-dispatcher`,位于 `axis-system` 命名空间,端口 `9100`。这些对象属于安装清单,不属于任何 CR,Operator 不管理它们 |
| 收到的配置 | 通过环境变量注入,见下表 |

| 环境变量 | 默认值 | 含义 |
|---|---|---|
| `AXIS_NATS_URL` | 无 | NATS 服务器地址 |
| `AXIS_NATS_USER` / `AXIS_NATS_PASSWORD` | 无 | NATS 凭据,来自 Secret |
| `AXIS_DEADLETTER_STREAM` | `AXIS_DEADLETTER` | 死信 stream 名称 |
| `AXIS_DEADLETTER_SUBJECT_PREFIX` | `axis-deadletter` | 死信 subject 的前缀。Dispatcher 在后面拼上 `<namespace>.<receiver>.<reason>`,见 6.3 |
| `AXIS_DEADLETTER_MAX_BYTES` | `8192` | 每条死信记录最多保存的原始字节数 |
| `AXIS_DEADLETTER_QUEUE` | `1024` | 死信队列的容量,单位是记录数 |
| `AXIS_DIAL_TIMEOUT` | `3s` | 连接 Protocol 核心进程 Service 的超时 |
| `AXIS_IDLE_TIMEOUT` | `300s` | 一条已交接连接的两个方向都没有数据时的超时 |

Dispatcher 用 Kubernetes informer 订阅 `Protocol` 对象,在本地维护路由表。它不调用任何 Parser 的接口,
也不参与 Protocol 内部的 Parser 选择:那是核心进程的事。

### 2.3 Protocol 核心进程

| 项目 | 内容 |
|---|---|
| 职责 | 按 `Protocol.spec.header` 预解析帧头,询问该 Protocol 下已注册的 Parser 的 Detector,按 `priority` 选出一个 Parser,把整条连接交给它的 Codec。没有 Parser 认领时写 `NoParser` 死信。核心进程是 Axis 提供的通用镜像,不含任何变体的解析逻辑 |
| 必须知道 | 所属 `Protocol` 的帧头声明和 Detector 参数、已注册的 Parser 列表(只在内存里)、NATS 地址(写死信用) |
| 必须不知道 | 任何变体的报文体格式、其他 Protocol、Receiver 和 Dispatcher 的存在 |
| Kubernetes 对象 | 每个 `Protocol` 一个 `Deployment`(名称 `<protocol>-core`,固定 1 副本,`strategy: Recreate`)和一个 `Service`(名称 `<protocol>`,端口 `9000`,`targetPort` 为 `core`)。Dispatcher 和 Receiver 连接的都是这个 Service |
| 收到的配置 | 帧头声明和 Detector 参数通过 Kubernetes informer 读取所属 `Protocol` 对象得到,`Protocol` 变化时热加载。NATS 地址、凭据和端口由 Operator 注入 |

| 环境变量 | 默认值 | 含义 |
|---|---|---|
| `AXIS_PORT` | `9000` | 监听端口。设备连接和 Parser 注册共用这个端口,核心进程按开头区分三种连接:以 `AXIS` 魔数开头的是带 Receiver 头部的设备连接(模式 b);以 `{` 开头的是 Parser 注册连接;其余是不带头部的设备连接(模式 a)。帧头以 `AXIS` 或 `{` 开头的协议需要改用其他方式区分,目前没有这样的协议 |
| `AXIS_PROTOCOL_NAME` | 无 | 自己所属的 `Protocol` 名称,由 Operator 注入 |
| `AXIS_NAMESPACE` | 无 | 所属 `Protocol` 的命名空间。核心进程从这两个变量找到自己的 `Protocol` 对象,帧头声明和 Detector 参数通过 informer 读取,不通过环境变量 |
| `AXIS_NATS_URL` | 无 | NATS 服务器地址 |
| `AXIS_NATS_USER` / `AXIS_NATS_PASSWORD` | 无 | NATS 凭据,来自 Secret |
| `AXIS_DEADLETTER_STREAM` | `AXIS_DEADLETTER` | 死信 stream 名称 |
| `AXIS_DEADLETTER_SUBJECT_PREFIX` | `axis-deadletter` | 死信 subject 的前缀,见 6.3 |
| `AXIS_DEADLETTER_MAX_BYTES` | `8192` | 每条死信记录最多保存的原始字节数 |
| `AXIS_DEADLETTER_QUEUE` | `1024` | 死信队列的容量,单位是记录数 |
| `AXIS_HEADER_TIMEOUT` | `5s` | 等待帧头声明覆盖的字节到齐的时间 |
| `AXIS_DIAL_TIMEOUT` | `3s` | 连接 Parser Codec 的超时 |
| `AXIS_IDLE_TIMEOUT` | `300s` | 一条已交接连接的两个方向都没有数据时的超时 |

工作流程:

1. 接受连接。等待帧头声明覆盖的字节到齐,最多等 `AXIS_HEADER_TIMEOUT`。
2. 只**查看**这些字节,不消费。按声明解析字段,连同连接开头最多 `detector.maxFrameBytes` 字节的原文,组成 detect 请求。
3. 通过注册连接向每个已注册的 Parser 发送 detect 请求,等待 `Protocol.spec.detector.timeout`。
4. 在认领的 Parser 中选 `priority` 最小的;相同时按「命名空间/名称」排序。没有认领的,写 `NoParser` 死信并关闭连接。
5. 连接胜出 Parser 的 Codec 端口,把设备连接整体交给它,之后双向转发。设备连接上已经到达但还没被读走的字节(包括帧头)原样先写给 Codec。

核心进程固定单副本的原因:Parser 通过 `Service/<protocol>` 注册,Service 会把注册连接负载均衡到某个核心进程 Pod。多副本时每个 Pod 的注册表不同,设备连接可能落到没有相应 Parser 注册的 Pod 上,造成误报的 `NoParser`。

### 2.3.1 Parser

| 项目 | 内容 |
|---|---|
| 职责 | 一个 Parser 由两部分组成,在同一个进程里:**Detector** 回答「这帧是不是我的」;**Codec** 解析报文、发布记录、写回应答 |
| 必须知道 | 所属 `Protocol` 的核心进程地址、自己的名字和 `priority`、输出 topic、自己的报文格式 |
| 必须不知道 | 其他 Protocol、其他 Parser、Receiver 和 Dispatcher 的存在 |
| Kubernetes 对象 | 每个 `Parser` 一个 `Deployment`(名称 `<protocol>-<parser>`)和一个 `Service`(同名,端口 `9000`,`targetPort` 为 `codec`)。多副本时核心进程通过 Pod IP 直连各个副本,Service 主要用于调试和端口统一 |
| 收到的配置 | 全部通过环境变量注入,见第 7 节 |

Parser 之间互不感知。新增一个变体就是新建一个 `Parser` 对象,`Protocol` 对象和已有的 Parser 都不需要修改。

### 2.4 Operator

| 项目 | 内容 |
|---|---|
| 职责 | 调和 `Receiver`、`Protocol`、`Parser`、`Sink`,生成它们背后的 Kubernetes 对象,并写回 status |
| 必须知道 | 四个 CRD 的 schema、Parser 注册与 Detector 约定、Dispatcher 的部署方式、共享的规则和帧头声明编译代码 |
| 必须不知道 | 任何协议的解析逻辑、数据库中的数据。Operator 不连接任何数据库,outbox relay 不在 Operator 进程内运行,而是在每个 Sink 的进程内运行 |
| Kubernetes 对象 | `ServiceAccount`、`ClusterRole`、`ClusterRoleBinding`、一个 `Deployment`(1 副本,启用 leader election) |

Operator 通过命令行参数配置,只保留 `--leader-elect`、`--metrics-bind-address` 和 `--health-probe-bind-address`。
Operator 不连接 NATS,也不连接数据库,所以没有事件总线和数据库相关的参数,见 11.2。

### 2.5 事件总线

事件总线是 NATS JetStream。它承担两件事:传递 Parser 的输出,保存死信。

| stream | subjects | 用途 |
|---|---|---|
| `AXIS_EVENTS` | `axis.>` | Parser 输出和 Sink 持久化后的事件 |
| `AXIS_DEADLETTER` | `axis-deadletter.>` | 死信记录 |

一个 subject 只能属于一个 stream。`AXIS_EVENTS` 已经拥有 `axis.>`,而死信 subject
`axis-deadletter.>` 不匹配 `axis.>`,所以两者可以并存,创建 stream 时不会报 subject 重叠。

`axis-deadletter.>` 是 stream 绑定的通配模式,只能用来订阅,不能用作发布目标。Dispatcher 和核心进程
发布时必须给出具体的 subject,构成方式见 6.3。

### 2.6 Sink

| 项目 | 内容 |
|---|---|
| 职责 | 读取一个 topic,把记录写入数据库或其他目标。PostgreSQL 类型的 Sink 还在自己的进程内运行一个 outbox relay,每个 Sink 一个 |
| 必须知道 | 读取哪个 topic、写入哪个目标、使用哪个 Secret 中的凭据 |
| 必须不知道 | 协议、识别规则和 Parser。它只消费 topic 中的 JSON 记录 |
| Kubernetes 对象 | 每个 `Sink` 一个 `Deployment`。每个 Sink 使用自己的 `ServiceAccount`,该 `ServiceAccount` 只能更新自己这个 `Sink` 的 status,权限由 Operator 创建的 `Role` 授予,不与 Operator 共用 `ServiceAccount` |
| 收到的配置 | topic、目标类型、目标配置和凭据引用,由 Operator 注入 |

Sink 的 `Running` 条件由 Operator 根据 Sink 的 `Deployment` 的可用副本数写入,不是由 Sink 进程回写。
Sink 的 `ServiceAccount` 可以更新自己这个 `Sink` 的 status,这样 Sink 进程在需要时能报告自己的状态;
这个权限由 Operator 通过 `Role` 和 `RoleBinding` 授予,见 8.1。

### 2.7 现状

第 1～5 步已完成。控制面按目标设计工作;数据面里 Protocol 核心进程已经实现,Receiver 和 Dispatcher 的入口还没有。

| 组件 | 当前代码 |
|---|---|
| Receiver | 有 CRD。Operator 生成 Deployment 和 Service,注入第 2.1 节的环境变量。Receiver 镜像尚未实现 |
| Dispatcher | `internal/dispatcher` 有路由表:用 informer 订阅 `Protocol`,按命名空间维护已编译的规则,热加载,并在 `Protocol` 变化时发布新的不可变快照。`internal/identify` 有匹配代码。还没有可运行的入口、连接中继和死信写入(第 6、7 步) |
| Protocol 核心进程 | 有 CRD(含帧头声明)和生成的 Deployment、Service。`internal/protocolcore` 和 `cmd/protocol-core` 实现了帧头预解析(只查看不消费)、Parser 注册连接、Detector 询问与 priority 选择、TCP 双向中继和半关闭、UDP 按数据报选择、`NoParser` / `ParserClosedMidStream` 死信,以及通过 informer 热加载 `Protocol` 对象。死信目前进入 `internal/deadletter` 的有界队列后只记日志,JetStream 写入是第 6 步。镜像和清单尚未制作(第 8 步) |
| Parser | 有 CRD。Operator 生成 Deployment 和 Service,注入第 7.3 节的环境变量。Parser 由协议开发者提供 |
| Operator | `ProtocolReconciler`、`ParserReconciler`、`ReceiverReconciler`、`SinkReconciler` 校验配置并生成工作负载,写 status conditions。不再运行任何 Sink,也不连接 NATS 或数据库 |
| 事件总线 | `internal/event` 有 JetStream 和内存实现,只有一个 stream `AXIS_EVENTS`。`internal/deadletter` 有死信记录格式和有界队列,还没有 JetStream sink |
| Sink | 有 CRD。PostgreSQL 类型生成 Deployment、ServiceAccount 和 Role;MySQL、HTTP、NATS 报 `SinkTypeNotImplemented`。Sink 镜像尚未实现,`internal/sink` 里的 PostgreSQL 实现还没有接到 Sink CRD 上 |

## 3. 数据路径

本节描述一个字节从设备到 Parser 的完整路径。两种模式都会经过 Protocol 核心进程。

### 3.1 模式 (a):Receiver 指定了 Protocol

```text
设备 ──TCP──> Service/<receiver> ──> Receiver ──> Service/<protocol> ──> 核心进程 ──> Parser ──> 输出 topic
```

1. 设备建立 TCP 连接,目标是 `Receiver` 的 Service。
2. Receiver 接受连接,立即向 `Service/<protocol>`(核心进程)发起另一条 TCP 连接。
3. Receiver 在两个方向上复制字节。它不读取内容,不写头部,不做识别。
4. 核心进程查看帧头,询问 Detector,选定 Parser(见 2.3),把连接交给它的 Codec。
5. Parser 收到的就是设备发出的字节,逐字节相同,顺序相同。

Receiver 不缓冲整个报文。Parser 读取变慢时,压力通过内核缓冲区传回设备,见 3.7。这个模式下没有
Receiver 头部,所以核心进程写的 `NoParser` 死信里 `receiver`、`remoteAddr`、`receivedAt` 为空,subject
用 Protocol 名,见 6.3。

### 3.2 模式 (b):Receiver 没有指定 Protocol

```text
设备 ──TCP──> Receiver ──带头部──> Dispatcher ──匹配──> Service/<protocol> ──> 核心进程 ──> Parser
                                               │                                    │
                                               │ 无匹配或 Service 不可达              │ 没有 Parser 认领
                                               ▼                                    ▼
                                           死信 topic                             死信 topic
```

1. 设备建立 TCP 连接,目标是 `Receiver` 的 Service。
2. Receiver 接受连接,向 Dispatcher 的 Service(`axis-dispatcher.axis-system`,端口 `9100`)发起 TCP 连接。
3. Receiver 先发送固定头部(见 3.3),然后开始双向复制字节。
4. Dispatcher 读完头部,记下 receiver、namespace、transport、remoteAddr 和 receivedAt,然后开始嗅探。
5. Dispatcher 逐字节读取,每读到 1 个字节就执行一次匹配(见第 4 节)。
6. 匹配成功:Dispatcher 向 `Service/<protocol>`(核心进程)发起连接,**先把 3.3 的完整头部原样写一遍**(magic、version、length、json),再写入已缓冲的设备字节,然后开始双向中继。
7. 核心进程读到 `AXIS` 魔数,按 3.3 的格式读完整个头部并丢弃,记下其中的字段(用于写死信),然后按 2.3 的流程选择 Parser 并移交。
8. 没有匹配,或核心进程的 Service 不可达:Dispatcher 写入一条死信,然后关闭设备侧连接。

### 3.3 Receiver 与 Dispatcher 之间的头部

头部由 Receiver 在模式 (b) 中写入,Dispatcher 消费后**原样转交**给核心进程,核心进程消费后丢弃。模式 (a) 中 Receiver 不写头部,核心进程也就收不到头部。

| 字段 | 长度 | 含义 |
|---|---|---|
| magic | 4 字节 | 固定值 `AXIS`,用于发现配置错误,例如把其他流量直接发到了 Dispatcher |
| version | 1 字节 | 头部版本,当前为 `1` |
| length | 4 字节 | 后面 JSON 的字节数,大端序 |
| json | `length` 字节 | UTF-8 编码的 JSON 对象 |

```json
{
  "receiver": "sensors",
  "namespace": "default",
  "transport": "TCP",
  "remoteAddr": "10.0.0.12:51024",
  "receivedAt": "2026-12-17T08:00:00Z"
}
```

Dispatcher 读完头部后记下字段,并把同一个头部原样写给核心进程;核心进程消费后丢弃。头部不会到达 Parser。
Parser 收到的第一个字节就是设备发出的第一个字节。

Dispatcher 读到不匹配的 magic 或不支持的 version 时,立即关闭连接。这条连接不写死信,因为
Dispatcher 无法确认它来自哪个 Receiver。

### 3.4 UDP

UDP 数据报是自包含的,一个数据报就是一个完整的报文。

| 场景 | 路径 |
|---|---|
| Receiver 指定了 Protocol | Receiver 可以不经过 Dispatcher,直接把数据报发给该 Protocol 核心进程的 Service |
| Receiver 没有指定 Protocol | Receiver 把数据报交给 Dispatcher,Dispatcher 对第一个数据报做匹配,之后整条连接交给核心进程 |

数据报通过 TCP 送给核心进程和 Parser,前面加 4 字节大端序长度前缀:

```text
+----------------+--------------------------+
| 长度 (4 字节)   | 数据报 (长度指定的字节数) |
+----------------+--------------------------+
```

Parser 因此永远不需要打开 UDP socket。同一个 Parser 镜像可以同时处理 TCP 连接和 UDP 数据报,
同一条 TCP 连接上可以连续发送多个数据报。

长度前缀只出现在来自 UDP 的数据上。来自 TCP 的连接不带前缀,是原始字节流。Parser 无法从一条新连接
本身分辨它属于哪一种,所以 Operator 为每个 Parser 注入环境变量 `AXIS_INPUT_FRAMING`,取值为 `stream`
(所属 Protocol 的 `spec.transport` 为 `TCP`)或 `lengthPrefix`(为 `UDP`)。Parser **必须**读取
`AXIS_INPUT_FRAMING`,因为同一个镜像可能被任一种传输层使用。一个 Protocol 只有一种传输层,
所以每个 Parser Pod 的分帧方式是固定的,见 7.4。

核心进程对**每个数据报**单独选择 Parser:数据报之间没有关系,不能像 TCP 那样一条连接只检测一次。
核心进程读出长度前缀,查看数据报的帧头,询问 Detector,然后把「长度前缀 + 数据报」原样转给选中的 Codec。
同一条连接上相邻的两个数据报可能属于不同的 Parser;这时核心进程为每个数据报各开一条到 Codec 的连接。

模式 (a) 下 Operator 校验 Receiver 的传输层与 `Protocol.spec.transport` 是否一致,不一致时把 Receiver 的
`ProtocolResolved` 置为 False,见 5.1 和 8.4。

### 3.5 双向中继和半关闭

Receiver、Dispatcher 和核心进程都在两个方向上中继。SL651 这类协议需要平台回一帧应答,设备收不到应答会重发。

| 方向 | 内容 |
|---|---|
| 设备到 Parser | 设备发出的字节。经过核心进程时帧头只被查看,不被消费 |
| Parser 到设备 | Parser 写回的应答字节,经核心进程、Dispatcher(模式 b)和 Receiver 原样回去 |

两个方向各自独立复制。一个方向读到 EOF 时,中继对另一个方向的 socket 调用 `CloseWrite`,把 EOF
传下去,然后继续复制另一个方向,直到它也读到 EOF。这样 Parser 可以先读完设备发出的全部字节,再写回应答。

中继过程中 Parser 的 Codec 一侧先关闭连接,而设备一侧仍在发送时,**核心进程**记录一条原因为
`ParserClosedMidStream` 的死信。这条记录的 `payload` 只保存 Codec 关闭之后从设备侧读到的字节,最多保存到
每条记录的上限,`bytesTotal` 是到此刻为止从设备收到的字节总数。写完死信后,核心进程关闭设备侧的连接。
Dispatcher 一侧只会看到「上游关闭了」,它不重复写死信。

### 3.6 超时

| 超时 | 默认值 | 作用位置 | 到期后的行为 |
|---|---|---|---|
| 拨号超时 | 3s | Receiver、Dispatcher 或核心进程连接上游时 | 关闭连接。模式 (b) 下 Dispatcher 写一条 `ParserUnreachable` 死信;核心进程连不上 Codec 时写一条 `NoParser` 死信(该 Parser 视为不可用,从注册表移除) |
| 匹配超时 | 5s | Dispatcher 嗅探阶段 | 关闭连接并写一条死信。到期时仍有规则处于待定状态,原因记为 `MatchTimeout`;已经没有规则处于待定状态,原因记为 `NoMatch` |
| 帧头超时 | 5s | 核心进程等待帧头声明覆盖的字节到齐 | 关闭连接并写一条 `NoParser` 死信,`message` 说明帧头不完整 |
| Detector 应答超时 | 200ms(`Protocol.spec.detector.timeout`) | 核心进程等待每个 Detector 的应答 | 该 Parser 视为不认领。所有 Parser 都不认领时写 `NoParser` 死信 |
| 空闲超时 | 300s | 已交接的连接,两个方向都没有数据 | 关闭连接。连接已经交给 Parser,不写死信 |
| 头部读取超时 | 5s | Dispatcher 读取 Receiver 的头部 | 关闭连接,不写死信 |

匹配超时和缓冲区大小都按该命名空间路由表中的 Protocol 计算:匹配超时取其中**最小**的
`Protocol.spec.matchTimeout`,缓冲区大小取其中**最大**的 `Protocol.spec.bufferSize`。路由表中没有任何
Protocol 设置了这两个字段时,使用默认值:匹配超时 5s,缓冲区 4096 字节。规则无法编译的 Protocol 不进入
路由表,也不参与这两项计算。当前实现对超时的计算方式与此一致。

匹配过程中缓冲区写满时,匹配同样立即结束,连接以 `NoMatch` 进入死信,不再等待超时。

核心进程预解析阶段另有自己的缓冲上限:等待帧头到齐期间,以及等待 Detector 应答期间,它最多为这条连接
保留 `Protocol.spec.bufferSize` 字节(与 Dispatcher 共用这个字段,含义是「识别阶段最多保留多少字节」)。
超过上限时连接以 `NoParser` 进入死信。Detector 应答只有 200ms,正常情况下缓冲不会被填满。

### 3.7 背压

Axis 在数据路径上不设应用层缓冲队列。背压来自端到端的有界内核 socket 缓冲区。

```text
设备 socket ──> Receiver ──> Dispatcher ──> 核心进程 ──> Parser
 (有界)          (不缓冲)       (有界)     (不缓冲*)  读取速度决定整条链路
```

*核心进程在选定 Parser 之前会短暂缓冲已到达的字节,上限见 3.6;选定之后只做转发。

Parser 读取变慢时,它的接收缓冲区被填满,核心进程的写入被阻塞,核心进程停止从上游读取,压力一路
传回设备侧,TCP 窗口缩小,设备发送变慢。这条链路上没有任何一层会无限增长。

死信是唯一的例外,它经过一个有界的内存队列,见第 6 节。

### 3.8 滚动更新的影响

滚动更新 Protocol 核心进程、Parser 或 Dispatcher 会中断正在处理的连接。这一点已被接受。

| 对象 | 设置 | 效果 |
|---|---|---|
| Protocol 核心进程 Deployment | 1 副本,`strategy: Recreate` | 更新期间该 Protocol 短暂不可用,所有 Parser 的注册连接断开。Parser 必须自动重连,见 7.7 |
| Parser Deployment | `terminationGracePeriodSeconds: 60` | Parser 先断开注册连接,再处理已接受的连接并发布 |
| Dispatcher Deployment | 2 副本,`maxUnavailable: 0`,加 `PodDisruptionBudget` | 更新期间始终有可用的旧副本接收新连接 |

已经建立的连接跟随旧 Pod 一起结束,设备需要重新连接。

Parser 的滚动更新不影响其他 Parser:注册连接断开只把这一个 Parser 从注册表移除,核心进程继续把连接
交给其他仍认领的 Parser;没有其他 Parser 认领时写 `NoParser`。Dispatcher 对此没有任何感知。

### 3.9 现状

第 5 步之后,核心进程(`internal/protocolcore`)实现了 3.1、3.2 中「核心进程」一侧的全部内容:接收 `AXIS` 头部并消费、
只查看不消费地预解析帧头、UDP 数据报的长度前缀读取和按数据报选择、3.5 的双向中继和半关闭、3.6 中核心进程一侧的超时。
Receiver 和 Dispatcher 还没有入口,所以模式 (a) 的 Receiver 直连和模式 (b) 的 Dispatcher 转交目前只能用测试里的假组件验证。
`internal/ingress/tcp.go` 中的 `TCPHandler` 是模式 (b) 中「嗅探后交给上游」这一段的原型,第 7 步改造。

## 4. 识别规则

### 4.1 字段

规则写在 `Protocol.spec.rules` 中,至少一条,最多 64 条。

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `kind` | 字符串 | 无,必填 | `Magic`、`Prefix` 或 `Regex` |
| `value` | 字符串 | 无,必填 | 要比较的内容,按 `encoding` 解码 |
| `encoding` | 字符串 | `Text` | `Text` 把 `value` 当作 UTF-8 字节,`Base64` 按 Base64 解码 |
| `offset` | 整数 | `0` | `Magic` 比较的起始字节偏移,从 0 开始 |
| `caseInsensitive` | 布尔 | `false` | `Prefix` 和 `Regex` 是否忽略大小写。对 `Magic` 不生效 |
| `priority` | 整数 | `100` | 优先级,数值小的优先。`priority` 是**规则**级别的字段,不是 Protocol 级别的字段 |
| `requireBinary` | 列表 | 空 | 主规则命中后还要满足的限定,全部满足才算命中 |

`requireBinary` 的每一项:

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `offset` | 整数 | 无,必填 | 比较的字节偏移,从 0 开始 |
| `value` | 字符串 | 无,必填 | 期望的原始字节,Base64 编码 |
| `length` | 整数 | `1` | 比较 `value` 解码后的前几个字节 |

Protocol 级别的匹配设置:

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `bufferSize` | 整数 | `4096` | 为匹配最多保留的字节数 |
| `matchTimeout` | 时长 | `5s` | 匹配的超时时间 |

这两个字段是每个 Protocol 各自的声明,但 Dispatcher 不会为每个 Protocol 单独使用它们。同一命名空间内的
所有规则一起参与匹配,所以这两个值按该命名空间的路由表统一计算:超时取最小值,缓冲区取最大值,见 3.6。

### 4.2 匹配算法

本节描述 Dispatcher 在 **Protocol 之间**的选择。算法已由共享库 `internal/identify` 实现(PR #14、PR #15),
Operator 校验规则和 Dispatcher 匹配共用同一个库。Protocol **内部**选哪个 Parser 不在这里,见 2.3。

Dispatcher 每收到一个字节,就用当前缓冲区对路由表中**所有 Protocol 的所有规则**执行一次判断。每条规则处于
三种状态之一:

| 状态 | 含义 | 对匹配的影响 |
|---|---|---|
| 待定 | 字节还不够,目前既不能确认命中,也不能排除 | 继续读取 |
| 排除 | 已经读到与规则矛盾的字节 | 该规则不再参与 |
| 命中 | 规则的全部条件都满足 | 成为候选 |

判断顺序:

1. **待定的条件。** 一条规则在它所需的最少字节数到达之前处于待定状态。`Prefix` 和 `Magic` 规则的最少字节数是
   偏移量加上值的长度,`Regex` 规则是表达式可能匹配的最少字节数。带有 `requireBinary` 的规则,最少字节数还要
   包括各限定项中最大的 `offset + length`。
2. **提前排除。** `Prefix` 和 `Magic` 规则把缓冲区与期望值逐字节比较,一旦出现不同的字节就排除,不再等待
   更多数据。`Regex` 规则无法对不完整的输入做出判断,在最少字节数到达之前始终待定,不能提前排除;到达最少
   字节数后若不匹配才被排除。因此只要路由表中存在 `Regex` 规则,不匹配的流量通常要等到匹配超时。
3. **等待待定规则。** 只要还有规则处于待定状态,即使已经有规则命中,也继续读取。这样可以避免较短的
   低优先级规则抢先命中。一旦没有任何规则处于待定状态,就立即选出结果,不再等待超时。
4. **按优先级选择。** 在命中的规则中选 `priority` 数值最小的那条。比较的单位是规则,不是 Protocol:
   每个 Protocol 的每条规则都是一个独立的候选。
5. **确定性平局。** 多条命中的规则 `priority` 相同时,先比较它们所属的 Protocol,命名空间和名称的字典序靠前者
   胜出;同一条 Protocol 内的多条规则优先级相同时,先声明的胜出。结果可以重现。

`Magic` 始终区分大小写。`caseInsensitive` 只对 `Prefix` 和 `Regex` 生效。

所有规则都被排除时,立即结束匹配,不再等待超时。路由表中没有任何规则(所有 Protocol 的规则都无法编译)
的情况与此相同,这两种结果都记为 `NoMatch`。

核心进程未就绪的 Protocol 仍然参与匹配。如果它胜出而 Service 无法连接,这条连接以 `ParserUnreachable`
进入死信。不允许跳过未就绪的 Protocol:那样一来,某个 Protocol 滚动更新期间,它的报文会被交给帧头
相近的另一个 Protocol。某个 Parser 未就绪不影响 Protocol 参与匹配,那是核心进程内部的事。

### 4.3 同一帧头的变体:nwjc 和 SL651-2014

nwjc 是 SL651 的一个地区变体。两者的帧头**完全相同**,都以 `7E 7E` 开头,前 14 个字节的布局也相同;
区别只在报文体中数据要素的编码。所以它们不是两个 Protocol,而是同一个 Protocol(`sl651`)下面的两个
Parser。Dispatcher 只需要一条规则:帧以 `7E 7E` 开头。

#### 公共帧头

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 0 | 2 | 起始符 | 固定 `7E 7E` |
| 2 | 1 | 中心站地址 | **每个站点不同**,不是变体标识 |
| 3 | 5 | 测站编码 | BCD |
| 8 | 2 | 密码 | 协议规定的默认值是 `20 17`,入网后应修改,不能作为识别依据 |
| 10 | 1 | 功能码 | |
| 11 | 2 | 报文体长度 | BCD |
| 13 | 1 | 报文体起始符 | 固定 `02` |

报文体从第 14 个字节开始,各个变体的报文体格式不同,核心进程不预解析它。

**不要用偏移量 2 处的字节区分 nwjc 和 SL651-2014。** 旧版本的文档用 `DD` 和 `00` 区分,并把这个字节
称为「地址首字节」,这是错的:它是中心站地址。仓库中的真实报文样本
(`internal/identify/sniffer_regression_test.go` 中那帧 80 字节的 SL651-2014 报文)在这个位置上是 `01`。
按旧规则部署,真实的 SL651 流量会全部进入死信。

#### 两种数据要素格式

| | SL651-2014(标准) | nwjc |
|---|---|---|
| 要素标识符 | 1 字节;首字节为 `FF` 时是 2 字节 | 固定 2 字节 |
| 长度信息 | 1 字节:高 5 位是数据长度,低 3 位是小数位数 | 没有长度信息字节 |
| 数据 | 长度信息指定的字节数 | 固定 5 字节 |
| 小数位数 | 长度信息的低 3 位 | 固定 2 位 |

举例:标准 SL651 中的要素 `39 23 00 04 22 71` 表示标识符 `39`、数据长度 4 字节、小数 3 位、值 `00042271`;
nwjc 中同样这 6 个字节的含义完全不同。

#### Detector 如何区分

参考实现(`axis-telemetry`)验证过两种方式,Detector 可以单独使用一种,也可以叠加:

| 方式 | 依据 | 说明 |
|---|---|---|
| 按站点配置 | 帧头中的测站编码(偏移 3–7) | 站点登记表记录了每个站点使用哪种解析方式。这是主要依据。Detector 收到的 `fields.stationAddress` 就是要查表的键 |
| 按报文内容 | 报文体偏移 8、9,即帧偏移 22、23 | `F1 F1` 判为标准 SL651,`00 F1` 判为 nwjc,其他情况按标准处理。只对带数据要素的帧有效 |

第二种方式需要看到第 24 个字节,超出了 14 字节的公共帧头。所以核心进程在预解析字段之外,还把连接
开头最多 `detector.maxFrameBytes` 字节的原文一起交给 Detector(默认 64 字节,足够)。

#### 心跳帧

链路维持报(功能码 `2F`)只有流水号和发报时间,没有数据要素,任何 Detector 都无法从报文内容判断变体。
规定:

- 同一个 Protocol 下的每个 Codec **必须**能处理没有数据要素的帧并写回应答。
- 使用站点配置的 Detector 会认领本站点的心跳帧,所以心跳会交给正确的 Parser。
- 没有任何 Detector 认领的心跳帧以 `NoParser` 进入死信。设备收不到应答会重发,所以站点应当登记。

#### 示例对象

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: sl651
spec:
  transport: TCP
  image: registry.internal.example.com/axis/protocol-core:1.0.0
  header:
    - { name: startMark,      offset: 0,  length: 2, encoding: Hex }
    - { name: centerAddress,  offset: 2,  length: 1 }
    - { name: stationAddress, offset: 3,  length: 5 }
    - { name: password,       offset: 8,  length: 2 }
    - { name: functionCode,   offset: 10, length: 1 }
    - { name: bodyLength,     offset: 11, length: 2 }
    - { name: bodyStartMark,  offset: 13, length: 1 }
  rules:
    - kind: Magic
      value: "fn4="
      encoding: Base64
      priority: 100
  detector:
    timeout: 200ms
    maxFrameBytes: 64
---
apiVersion: axis.keveon.com/v1alpha1
kind: Parser
metadata:
  name: nwjc
spec:
  protocolRef: sl651
  priority: 100
  image: registry.internal.example.com/parsers/nwjc:1.0.0
  env:
    - name: NWJC_STATIONS
      valueFrom:
        configMapKeyRef:
          name: nwjc-stations
          key: stations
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

两个 Parser 的 `priority` 这样设置的含义:nwjc 的 Detector 按站点清单认领,清单里的站点它最有发言权,所以
优先级高;`standard` 兜底处理其余站点。要注意 `priority` 只在**多个 Parser 都认领**时才起作用:如果
nwjc 的 Parser 没有部署,而 `standard` 的 Detector 无条件认领所有帧,nwjc 站点的报文就会被交给
`standard`。所以使用站点清单时,`standard` 的 Detector 也应当查同一份清单,只认领标记为标准 SL651 的站点。
这是 Parser 自己的实现选择,Axis 不规定。

### 4.4 无法用规则表达的情况

Protocol 之间的识别只读取连接开头的一小段字节。有两种情况规则表达不了:

| 情况 | 处理方式 |
|---|---|
| 帧头相同、只有报文体不同的变体 | **同一个 Protocol,多个 Parser。** 由核心进程预解析帧头、询问 Detector 来选择,见 4.3。这是新设计解决的情况,不再需要专用端口 |
| 帧头本身就没有稳定特征, Detector 也无法判断 | 给它一个专用端口,并在 `Receiver` 中用 `spec.protocolRef` 直接指定,走模式 (a),Dispatcher 不做识别 |

帧头不同的协议永远是另一个 Protocol,给它写一条规则即可。

### 4.5 已修复的识别缺陷

旧版本的 `matchBinaryQualifier` 在 `requireBinary` 限定所需的字节还没有到达时返回「不匹配」,而不是
「待定」。嗅探器每次只读一个字节,所以带限定的规则在读到足够字节之前就被排除。这个缺陷已由 PR #14
修复:编译规则时把 `requireBinary` 各项的 `offset + length` 的最大值计入规则的最小长度,所需字节未到达时
返回 `ErrIncompletePayload`。逐字节读取的回归测试在 `internal/identify/sniffer_regression_test.go` 中。

第 4 步修复了第二个缺陷:`regexMinLen` 把 `.`、`\d` 和字符类这类「匹配一个字符」的原子算成 0 字节,所以
`^S.{20}` 这样的表达式报告的最少长度是 1 而不是 21。后果是带这类原子的 `Regex` 规则在字节不够时就被判定为
「不匹配」并排除,违反了 4.2 第 2 点「`Regex` 不能提前排除」。现在每个这样的原子按 1 字节计(多字节字符只会让真实
的最小值更大,取 1 是安全的下界)。回归测试在 `internal/identify/routingtable_test.go` 中。

第 3 步已经处理了 `internal/identify/sniffer_regression_test.go` 里把 nwjc 和 sl651-2014 当成两个 Protocol、用偏移量 2
的字节区分它们的用例:它们原本断言的是 4.3 已判定为错误的规则。现在这些用例用的是中性的合成数据(`high`/`low`),
只验证匹配算法本身;那帧 80 字节的真实报文样本保留,用来验证「只凭 `7E 7E` 就选中 Protocol sl651,与中心站地址无关」,
并且固定了「按偏移量 2 限定的旧规则会把这帧真实报文拒绝」这一事实。

## 5. CRD 参考

四个 CRD 都属于 `axis.keveon.com/v1alpha1`,作用域为命名空间。

### 5.1 Receiver

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `spec.port` | 整数 | 无,必填 | 监听端口,范围 1 到 65535。Service 的 `port` 和 `targetPort` 都取这个值 |
| `spec.transport` | 字符串 | `TCP` | `TCP` 或 `UDP` |
| `spec.protocolRef` | 字符串 | 空 | 直接交给的 Protocol 名称。为空时交给 Dispatcher |
| `spec.serviceType` | 字符串 | `ClusterIP` | Service 的类型:`ClusterIP`、`NodePort` 或 `LoadBalancer` |

`spec.protocolRef` 的约束:

- 引用的 Protocol 必须与 Receiver 在同一个命名空间。
- 引用的 Protocol 的规则和帧头声明必须有效。规则无法编译或帧头声明无效时 `ProtocolResolved=False`,原因
  `ProtocolInvalid`。模式 (a) 下连接不经过 Dispatcher,这个 Protocol 的规则不参与匹配,但它仍然会让
  Receiver 变为 NotReady,因为除此之外没有别的途径能暴露规则的问题。
- 引用的 Protocol 下应当至少有一个已注册的 Parser,否则到达的报文全部以 `NoParser` 进入死信。这一点
  Operator 不校验,Receiver 也不因此变为 NotReady。
- Receiver 的传输层必须与引用的 Protocol 的 `spec.transport` 一致。Parser 按固定的分帧方式读取输入,而分帧
  方式由 Protocol 的传输层决定,见 3.4。

Operator 生成的对象:Deployment 名称为 `<receiver name>-receiver`,Service 名称为 `<receiver name>`。

Receiver 的 status:

| 字段 | 类型 | 含义 |
|---|---|---|
| `status.observedGeneration` | 整数 | 最近一次调和看到的 generation |
| `status.conditions` | 列表 | 见下表 |
| `status.upstream` | 字符串 | 当前上游的 `Service/<namespace>/<name>`,由 Operator 填写。模式 (a) 下为 `Service/<namespace>/<protocol name>`,模式 (b) 下为 `Service/axis-system/axis-dispatcher` |

| 条件 | 含义 |
|---|---|
| `Ready` | 其他条件全部为 True |
| `ProtocolResolved` | 未设置 `protocolRef` 时为 True,原因 `NotRequired`。设置了 `protocolRef` 时:引用的 Protocol 不存在,原因 `ProtocolNotFound`;引用的 Protocol 的 `RulesValid` 或 `HeaderValid` 为 False,原因 `ProtocolInvalid`。这两种情况下为 False |
| `DispatcherAvailable` | 设置了 `protocolRef` 时为 True,原因 `NotRequired`。否则反映 Dispatcher 的 Service 是否有就绪的 endpoints,由 Operator 查看后填写 |
| `DeploymentAvailable` | Receiver 的 Deployment 有可用副本 |

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Receiver
metadata:
  name: sensors
spec:
  port: 9000
  transport: TCP
  # 不写 protocolRef,连接交给 Dispatcher 做识别
  # status 由 Operator 填写
```

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Receiver
metadata:
  name: sensors-sl651
spec:
  port: 9201
  transport: TCP
  # 连接直接交给 sl651 的核心进程,核心进程再在 sl651 内部选择 Parser
  protocolRef: sl651
```

### 5.2 Protocol

Protocol 描述一个帧头家族,并对应一个核心进程。

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `spec.transport` | 字符串 | `TCP` | `TCP` 或 `UDP`。必须存在,Operator 用它决定 Parser 的输入分帧方式(见 3.4),并校验引用它的 Receiver 的传输层 |
| `spec.header` | 列表 | 无,必填 | 帧头布局声明,见下表 |
| `spec.rules` | 列表 | 无,必填 | Dispatcher 用的识别规则,见第 4 节。只用于在 Protocol 之间选择 |
| `spec.detector.timeout` | 时长 | `200ms` | 核心进程等待 Detector 应答的时间 |
| `spec.detector.maxFrameBytes` | 整数 | `64` | 随预解析字段一起交给 Detector 的原文上限,最大 4096 |
| `spec.image` | 字符串 | 无,必填 | 核心进程的镜像 |
| `spec.replicas` | 整数 | `1` | 核心进程的副本数。只能是 1,原因见 2.3 |
| `spec.resources` | 对象 | 空 | 核心进程容器的资源请求和限制,类型是 `corev1.ResourceRequirements` |
| `spec.env` | 列表 | 空 | 附加到核心进程容器的环境变量,类型是 `corev1.EnvVar` 的列表 |
| `spec.bufferSize` | 整数 | `4096` | 识别阶段最多保留的字节数,Dispatcher 和核心进程共用 |
| `spec.matchTimeout` | 时长 | `5s` | Dispatcher 的匹配超时 |

`spec.header` 的每一项:

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `name` | 字符串 | 无,必填 | 字段名。Detect 请求的 `fields` 以它为键 |
| `offset` | 整数 | 无,必填 | 起始偏移,从 0 开始 |
| `length` | 整数 | 无,必填 | 长度,单位是字节 |
| `encoding` | 字符串 | `BCD` | `BCD`、`Hex` 或 `ASCII`。决定这个字段在 `fields` 里如何转成字符串 |

`header` 的约束:至少一项;各项的 `[offset, offset+length)` 不得重叠;`offset + length` 的最大值不得超过
`bufferSize`。核心进程只查看这些字节,不消费。

Protocol 的 `spec` 平铺在 `spec` 下,没有 `parser` 子块。Parser 的镜像、副本数等部署声明在 `Parser` 对象上,见 5.3。

由 Operator 填入核心进程的内容:

| 内容 | 值 |
|---|---|
| Service 名称和端口 | `<protocol name>`,端口 `9000`,`targetPort` 为 `core`。Deployment 名称为 `<protocol name>-core` |
| 协议名称 | `AXIS_PROTOCOL_NAME` |
| NATS 地址 | `AXIS_NATS_URL` |
| NATS 凭据 | `AXIS_NATS_USER`、`AXIS_NATS_PASSWORD`,来自 Secret |

Operator 用 `valueFrom.secretKeyRef` 从 Secret 中生成 `AXIS_NATS_USER` 和 `AXIS_NATS_PASSWORD` 这两个环境变量,
凭据的值不会写进 `Protocol` 对象。

Protocol 的 status:

| 字段 | 类型 | 含义 |
|---|---|---|
| `status.observedGeneration` | 整数 | 最近一次调和看到的 generation |
| `status.conditions` | 列表 | 见下表 |
| `status.serviceName` | 字符串 | Operator 生成的 Service 名称 |

| 条件 | 含义 |
|---|---|
| `RulesValid` | 规则可以编译。失败时为 False,原因 `RulesInvalid` |
| `HeaderValid` | 帧头声明满足上面的约束。失败时为 False,原因 `HeaderInvalid` |
| `Deployed` | Operator 生成的 Deployment 和 Service 存在,并且与期望状态一致 |
| `Ready` | `RulesValid`、`HeaderValid`、`Deployed` 都为 True,并且核心进程至少有一个副本可用。否则为 False,原因 `CoreNotAvailable` |

`Ready` 不要求有已注册的 Parser:注册表只在核心进程的内存里,Operator 观察不到。一个没有任何 Parser 的
Protocol 可以是 `Ready` 的,此时到达它的报文全部以 `NoParser` 进入死信。

规则无法编译的 Protocol 被排除在路由表之外,状态为 `RulesValid=False`。帧头声明无效的 Protocol 仍然进入路由表
(Dispatcher 不看帧头声明),但它的核心进程拒绝接受设备连接,`Ready=False`。

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: sl651
spec:
  transport: TCP
  image: registry.internal.example.com/axis/protocol-core:1.0.0
  header:
    - { name: startMark,      offset: 0,  length: 2, encoding: Hex }
    - { name: centerAddress,  offset: 2,  length: 1 }
    - { name: stationAddress, offset: 3,  length: 5 }
    - { name: password,       offset: 8,  length: 2 }
    - { name: functionCode,   offset: 10, length: 1 }
    - { name: bodyLength,     offset: 11, length: 2 }
    - { name: bodyStartMark,  offset: 13, length: 1 }
  rules:
    - kind: Magic
      value: "fn4="
      encoding: Base64
      priority: 100
  # detector 省略时使用默认值:timeout 200ms,maxFrameBytes 64
  # Service、端口、NATS 地址和凭据由 Operator 注入
```

### 5.3 Parser

Parser 描述一个变体,对应一个进程,进程里既有 Detector 也有 Codec。

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `spec.protocolRef` | 字符串 | 无,必填 | 所属的 Protocol 名称,必须与 Parser 在同一个命名空间 |
| `spec.priority` | 整数 | `100` | 多个 Parser 都认领一帧时,数值小的胜出;相同时按 Parser 的「命名空间/名称」排序 |
| `spec.image` | 字符串 | 无,必填 | Parser 镜像 |
| `spec.port` | 整数 | `9000` | Codec 监听的端口,注册时上报给核心进程 |
| `spec.replicas` | 整数 | `1` | 副本数,最小值 0。大于 1 时每个 Pod 各自注册,某一条注册断开只移除那个端点 |
| `spec.resources` | 对象 | 空 | Parser 容器的资源请求和限制,类型是 `corev1.ResourceRequirements` |
| `spec.env` | 列表 | 空 | 附加到 Parser 容器的环境变量,类型是 `corev1.EnvVar` 的列表,用于这个变体特有的配置 |
| `spec.outputTopic` | 字符串 | `axis.<namespace>.<protocol>.<parser>` | Parser 发布记录的 topic |

`spec.protocolRef` 的约束:

- 引用的 Protocol 必须与 Parser 在同一个命名空间。
- 引用的 Protocol 不存在时 `ProtocolResolved=False`,原因 `ProtocolNotFound`,不为这个 Parser 生成 Deployment 和 Service。

由 Operator 填入 Parser 的内容:

| 内容 | 值 |
|---|---|
| Service 名称和端口 | `<protocol>-<parser>`,端口 `9000`,`targetPort` 为 `codec`。Deployment 同名 |
| 核心进程地址 | `AXIS_CORE_ADDRESS`,值为 `<protocol>.<namespace>.svc:9000` |
| Parser 名称 | `AXIS_PARSER_NAME` |
| Parser 优先级 | `AXIS_PARSER_PRIORITY` |
| Codec 监听端口 | `AXIS_PORT`,取自 `spec.port` |
| 输入分帧方式 | `AXIS_INPUT_FRAMING`,取自所引用 Protocol 的 `spec.transport`:`TCP` 时是 `stream`,`UDP` 时是 `lengthPrefix` |
| 协议名称 | `AXIS_PROTOCOL_NAME`,所引用 Protocol 的名称 |
| 输出 topic | `AXIS_OUTPUT_SUBJECT`,未设置 `spec.outputTopic` 时为 `axis.<namespace>.<protocol>.<parser>` |
| NATS 地址 | `AXIS_NATS_URL` |
| NATS 凭据 | `AXIS_NATS_USER`、`AXIS_NATS_PASSWORD`,来自 Secret |
| 终止宽限期 | 60 秒 |

Operator 用 `valueFrom.secretKeyRef` 从 Secret 中生成 `AXIS_NATS_USER` 和 `AXIS_NATS_PASSWORD` 这两个环境变量,
凭据的值不会写进 `Parser` 对象。

Parser 的 status:

| 字段 | 类型 | 含义 |
|---|---|---|
| `status.observedGeneration` | 整数 | 最近一次调和看到的 generation |
| `status.conditions` | 列表 | 见下表 |
| `status.outputTopic` | 字符串 | 生效的输出 topic |

| 条件 | 含义 |
|---|---|
| `ProtocolResolved` | `protocolRef` 指向的 Protocol 存在且在同一个命名空间。否则为 False,原因 `ProtocolNotFound` |
| `Deployed` | Operator 生成的 Deployment 和 Service 存在,并且与期望状态一致 |
| `Registered` | 至少有一个 Pod 已向所属 Protocol 的核心进程注册。`replicas` 为 0 时为 False,原因 `ScaledToZero` |
| `Ready` | 其他三个条件都为 True |

`Registered` 的数据来源:核心进程不写 CRD status。Operator 通过核心进程暴露的
`axis_protocol_core_registered_parsers` 指标(带 `parser` 标签)得知哪些 Parser 已注册,见 9.1。

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Parser
metadata:
  name: nwjc
spec:
  protocolRef: sl651
  priority: 100
  image: registry.internal.example.com/parsers/nwjc:1.0.0
  # outputTopic 不写时默认为 axis.<namespace>.sl651.nwjc
  # Service、端口、核心进程地址、NATS 地址和凭据由 Operator 注入
```
### 5.4 Sink

Sink 读取一个 topic,把记录写入一个目标。目标类型由 `spec.type` 决定,同一时间只能配置一种目标。
一个 `Sink` 对象就是一个 sink,没有 `spec.sinks` 列表。

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `spec.sourceTopic` | 字符串 | 无,必填 | 读取的 topic |
| `spec.type` | 字符串 | 无,必填 | `PostgreSQL`、`MySQL`、`HTTP` 或 `NATS` |
| `spec.publishesTopic` | 字符串 | 空 | 写入成功后,在同一事务中写入 outbox 的事件发往的 topic。`type: PostgreSQL` 时**必填**,代码会拒绝没有它的 PostgreSQL sink |
| `spec.postgreSQL` | 对象 | 空 | `type: PostgreSQL` 时的目标配置,见下表 |
| `spec.delivery` | 对象 | 见下表 | 重试、超时和投递失败行为。`type: PostgreSQL` 时**必填**,并且必须设置 `deadLetterTopic` |

`spec.postgreSQL` 的字段:

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `database` | 对象 | 无,必填 | CNPG `Database` 对象的引用,包含 `apiGroup`、`kind`、`name` 和可选的 `namespace` |
| `secretRef` | 对象 | 空 | 保存数据库凭据的 Secret 的引用。省略时,必须能从 CNPG `Database` 找到它的所有者 Secret |
| `schema` | 字符串 | 空 | 目标表所在的 schema,空表示使用数据库的默认值 |
| `table` | 字符串 | 空 | 目标表。与 `statement` 互斥,两者必须写一个 |
| `statement` | 字符串 | 空 | 带参数的 SQL 语句。与 `table` 互斥 |

`spec.postgreSQL` 只能通过 CNPG `Database` 取得连接配置,没有主机、端口或连接字符串字段。不依赖 CNPG 的
连接方式是后续步骤,见第 11 节步骤 9。

`spec.delivery`:

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `mode` | 字符串 | `AtLeastOnce` | `AtLeastOnce` 或 `AtMostOnce` |
| `timeout` | 时长 | `30s` | 一次处理尝试的超时 |
| `retry.maxAttempts` | 整数 | `5` | 包括第一次在内的最大尝试次数 |
| `retry.initialBackoff` | 时长 | `100ms` | 第一次重试前的等待时间 |
| `retry.maxBackoff` | 时长 | `10s` | 重试等待时间的上限 |
| `deadLetterTopic` | 字符串 | 空 | 投递失败记录的 topic(字段名 `deadLetterTopic`)。`type: PostgreSQL` 时**必填** |

`delivery.deadLetterTopic` 接收的是 Sink 多次重试后仍然写入失败的记录,它属于 `AXIS_EVENTS` stream。
它与第 6 节的协议死信是两种不同的东西:协议死信保存的是无法交给任何 Parser 的原始字节,
位于 `AXIS_DEADLETTER` stream,subject 以 `axis-deadletter.` 开头。

MySQL、HTTP 和 NATS 类型的字段已经声明,但没有实现。这些 Sink 创建后 `Ready=False`,原因
`SinkTypeNotImplemented`,Operator 不会为它们启动任何进程。

Sink 的 status:

| 字段 | 类型 | 含义 |
|---|---|---|
| `status.observedGeneration` | 整数 | 最近一次调和看到的 generation |
| `status.conditions` | 列表 | 见下表 |

| 条件 | 含义 |
|---|---|
| `Ready` | 其他条件全部为 True。类型未实现时为 False,原因 `SinkTypeNotImplemented` |
| `TargetResolved` | 引用的 Secret 存在。不存在时为 False,原因 `SecretNotFound` |
| `Running` | 由 Operator 根据 Sink 的 Deployment 的可用副本数写入。没有可用副本、Deployment 仍在启动时为 False,原因 `SinkStarting`;Deployment 无法产生可用副本时为 False,原因 `SinkRuntimeFailed` |

每个 Sink 使用自己的 `ServiceAccount`,该 `ServiceAccount` 只能更新自己这个 `Sink` 的 status。

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Sink
metadata:
  name: nwjc-history
spec:
  sourceTopic: axis.default.sl651.nwjc
  type: PostgreSQL
  publishesTopic: axis.default.sl651.nwjc.persisted
  postgreSQL:
    database:
      apiGroup: postgresql.cnpg.io
      kind: Database
      name: axis-history
    secretRef:
      name: nwjc-history-credentials
    table: measurements
  delivery:
    mode: AtLeastOnce
    retry:
      maxAttempts: 5
      initialBackoff: 100ms
      maxBackoff: 10s
    timeout: 5s
    deadLetterTopic: axis.default.nwjc-history.postgres.dlq
  # 凭据来自引用的 Secret,不写在对象里
```

## 6. 死信

死信保存无法交给任何 Parser 的原始字节,用于事后排查和重放。写入者有两个:Dispatcher(没有匹配,或匹配到的
Protocol 的 Service 不可达)和 Protocol 核心进程(没有 Parser 认领,或 Codec 中途关闭)。

### 6.1 记录格式

每条死信是一条 JSON 记录。

| 字段 | 类型 | 含义 |
|---|---|---|
| `schemaVersion` | 字符串 | 记录格式的版本,当前为 `1` |
| `id` | 字符串 | 记录的唯一标识,同时作为 JetStream 的去重 ID |
| `reason` | 字符串 | 进入死信的原因,见 6.2 |
| `transport` | 字符串 | `TCP` 或 `UDP` |
| `receiver` | 字符串 | Receiver 的名称 |
| `namespace` | 字符串 | Receiver 的命名空间 |
| `remoteAddr` | 字符串 | 设备地址,格式为 `host:port` |
| `receivedAt` | 字符串 | Receiver 接受连接或数据报的时间,RFC 3339 格式 |
| `protocol` | 字符串 | 匹配到的 Protocol 名称。没有匹配时为空 |
| `parser` | 字符串 | 最终选中的 Parser 名称。没有选中时为空 |
| `bytesTotal` | 整数 | 这条连接或数据报收到的原始字节总数 |
| `bytesStored` | 整数 | 实际保存的字节数 |
| `truncated` | 布尔 | 是否被截断 |
| `payload` | 字符串 | 原始字节的 Base64 编码,最多 8192 字节 |
| `message` | 字符串 | 可读的说明,例如错误信息。不包含原始字节 |

```json
{
  "schemaVersion": "1",
  "id": "0b5f2c1e-6a3e-4d6b-9c1f-2a7d4e8b1c30",
  "reason": "NoMatch",
  "transport": "TCP",
  "receiver": "sensors",
  "namespace": "default",
  "remoteAddr": "10.0.0.12:51024",
  "receivedAt": "2026-12-17T08:00:00Z",
  "protocol": "",
  "parser": "",
  "bytesTotal": 13,
  "bytesStored": 13,
  "truncated": false,
  "payload": "7e7e0111223344556677889900",
  "message": ""
}
```

### 6.2 原因

| 原因 | 写入者 | 触发条件 |
|---|---|---|
| `NoMatch` | Dispatcher | 所有规则都在匹配之前就被排除,或者缓冲区达到上限,或者匹配超时到期时已经没有规则处于待定状态 |
| `MatchTimeout` | Dispatcher | 匹配超时到期时,至少还有一条规则处于待定状态,在等待更多字节 |
| `ParserUnreachable` | Dispatcher | 有规则命中,但无法建立到该 Protocol 的核心进程 Service 的连接 |
| `ParserClosedMidStream` | 核心进程 | 连接已交给某个 Parser 的 Codec,设备一侧仍在发送时 Codec 关闭了连接。记录只保存 Codec 关闭之后从设备侧读到的字节,最多到每条记录的上限;`bytesTotal` 是到目前为止收到的字节总数 |
| `NoParser` | 核心进程 | 连接已到达某个 Protocol 的核心进程,但没有任何已注册的 Parser 认领它:所有 Detector 都回答不认领或超时,该 Protocol 下没有已注册的 Parser,帧头在超时内没有到齐,或者选中的 Codec 无法连接 |

`NoMatch` 和 `NoParser` 的区别:`NoMatch` 是 Dispatcher 层没有任何 Protocol 规则命中;`NoParser` 是 Protocol
已经选定,只是它下面没有 Parser 处理。按 4.3 的例子,一帧 `7E 7E` 开头的报文永远不会是 `NoMatch`,最多是
`NoParser`。

### 6.3 限制

| 限制 | 值 |
|---|---|
| stream | `AXIS_DEADLETTER` |
| subjects | `axis-deadletter.>` |
| 保留时间 | 7 天 |
| 最大容量 | 1 GiB |
| 满了之后的策略 | `DiscardOld`,丢弃最旧的记录 |
| 每条记录的原始字节 | 最多 8 KiB,超出部分被截断,`truncated` 设为 `true` |

stream 绑定的 `axis-deadletter.>` 是通配模式,只用于订阅。Dispatcher 和核心进程发布每条记录时使用一个
**具体**的 subject,因为 NATS 不允许向带有通配符的 subject 发布:

```text
Dispatcher:  axis-deadletter.<namespace>.<receiver>.<reason>
核心进程:    axis-deadletter.<namespace>.<receiver>.NoParser
             模式 (a) 没有头部时:axis-deadletter.<namespace>.<protocol>.NoParser
```

例如命名空间 `default` 中的 Receiver `sensors` 产生的一条无匹配记录,发布到
`axis-deadletter.default.sensors.NoMatch`。
模式 (a) 下命名空间 `sensors` 中 Protocol `sl651` 产生的一条 `NoParser` 记录,发布到
`axis-deadletter.sensors.sl651.NoParser`。

模式 (a) 没有头部,所以这些记录的 `receiver`、`remoteAddr`、`receivedAt` 为空。模式 (b) 下核心进程从
Dispatcher 转交时写来的头部 JSON 中取得这三个字段(见 3.3)。

### 6.4 队列和丢弃策略

死信是尽力而为的,不保证每一条都能保存。Dispatcher 和每个核心进程各有一个队列,语义相同。

```text
连接处理 ──> 有界内存队列(默认 1024 条) ──> 写入协程 ──> JetStream
```

| 情况 | 行为 |
|---|---|
| 队列已满 | 丢弃这条记录,`axis_deadletter_dropped_total` 加 1 |
| NATS 不可用 | 写入失败,记录丢弃,`axis_deadletter_dropped_total` 加 1 |
| stream 已满 | 新记录挤掉最旧的记录(`DiscardOld`),不视为错误 |

写入协程是唯一接触 NATS 的地方。连接处理只做一次非阻塞入队,所以存储变慢或不可用时,已经接受的流量不会被阻塞。
核心进程的 `axis_deadletter_dropped_total` 带上 `component="core"` 标签,与 Dispatcher 的区分。

### 6.5 重放的限制

一条记录最多保存 8 KiB 的原始字节。只有 `truncated` 为 `false` 的记录保存了完整的报文,可以重放。
`truncated` 为 `true` 的记录只保存了前 8 KiB,不能用于重放,只能用于排查。

死信 topic 中的记录由 Sink 消费。保存死信的 Sink 把 `sourceTopic` 设置为一个具体的 subject,或者设置为
Sink 实现支持的通配模式。今天的消费者按 subject 过滤绑定,所以示例中使用通配模式
`axis-deadletter.<namespace>.>`,例如 `axis-deadletter.default.>`。通配符支持是实施顺序第 9 步的一部分,
见第 11 节。`sourceTopic` 这样写:

```yaml
# 片段：只展示 Sink 的 spec.sourceTopic 字段，不是可以单独应用的完整对象
spec:
  sourceTopic: axis-deadletter.default.>
```

一个完整的 Sink 还需要 `type`、目标配置,以及 PostgreSQL 类型必需的 `publishesTopic` 和
`delivery.deadLetterTopic`,见 5.4。

### 6.6 隐私

原始报文可能包含设备地址。因此:

- 不在日志中输出 `payload`。日志只记录 `id`、`reason`、字节数和 `remoteAddr`。
- 死信 stream 和事件 stream 使用相同的访问控制,只有被授权的 Sink 可以读取。

## 7. Parser 约定

Parser 是由协议开发者提供的独立镜像。Axis 不关心它的实现语言,只约定下面的线协议。一个 Parser 进程里有
两个角色:Detector 和 Codec。它们必须一起提供,因为核心进程是通过 Detector 的认领来决定把连接交给哪个
Codec 的。

```text
Parser 启动 ──注册连接──> 核心进程         (长连接,断开即视为下线)
设备连接到达 ──detect 请求──> Detector      (走注册连接,核心进程 → Parser)
             <──detectResult── Detector
核心进程 ──设备连接──> Codec                (新连接,到注册时上报的端口)
Codec ──应答字节──> 核心进程 ──> 设备
Codec ──记录──> AXIS_OUTPUT_SUBJECT
```

### 7.1 契约

| 项目 | 约定 |
|---|---|
| 注册 | 启动后连接 `AXIS_CORE_ADDRESS`,发送一条 register 消息,然后**保持这条连接不断开**。连接断开等于下线,Parser 必须自动重连 |
| Detector | 通过注册连接应答 detect 请求:`claim` 为 true 或 false。在 `Protocol.spec.detector.timeout` 内没有应答视为 false |
| Codec 监听 | 在 `AXIS_PORT` 指定的端口上监听 TCP。核心进程把设备连接交到这里 |
| 输入 | 由 `AXIS_INPUT_FRAMING` 决定,见 7.4。Parser 必须读取这个变量 |
| 输出 | 只向 `AXIS_OUTPUT_SUBJECT` 发布记录,不发布到其他 subject |
| 回复 | 需要应答的协议把应答字节写回同一条 TCP 连接 |
| 无要素帧 | 同一 Protocol 下的每个 Codec 都必须能处理没有数据要素的帧(例如心跳)并写回应答,见 4.3 |

Detector 只需回答「这帧是不是我的」。它**不需要**识别其他 Protocol:Dispatcher 已经选定了 Protocol,交给
Detector 的帧一定属于这个帧头家族。

### 7.2 注册连接协议

注册连接是一条普通的 TCP 连接,上面按行交换 JSON 对象(UTF-8,以 `\n` 结尾)。选 JSON 是为了让任何语言
都能实现,不需要额外的依赖。

Parser 连接核心进程的 `AXIS_PORT` 后,第一件事是发送 register:

```json
{"type":"register","parser":"nwjc","namespace":"sensors","priority":100,"codecPort":9000}
```

| 字段 | 含义 |
|---|---|
| `parser` | Parser 对象的名称,取自 `AXIS_PARSER_NAME` |
| `namespace` | Parser 对象的命名空间,取自 `AXIS_NAMESPACE`。与所属 Protocol 的命名空间不同时,核心进程拒绝注册并关闭连接 |
| `priority` | 取自 `AXIS_PARSER_PRIORITY` |
| `codecPort` | Codec 监听的端口,取自 `AXIS_PORT`。核心进程用「注册连接的对端 IP + 这个端口」连接 Codec,所以多副本时每个 Pod 各自注册即可 |

核心进程不回复 register。Parser 发送后保持连接,等待 detect 请求。

核心进程如何区分到达 `AXIS_PORT` 的三种连接:看开头。以 `AXIS` 魔数开头的是带 Receiver 头部的设备连接
(模式 b,见 3.3);以 `{` 开头的是 Parser 注册连接;其余是不带头部的设备连接(模式 a),第一个字节就是帧头的
起始字节,SL651 是 `7E`,HJ212 是 `#`。如果一个 Protocol 的帧头以 `AXIS` 或 `{` 开头,需要另外设计区分方式;
目前没有这样的 Protocol。

连接到达后,核心进程通过注册连接向每个已注册的 Parser 发送 detect:

```json
{"type":"detect","id":"c0a80102-0001","fields":{"startMark":"7e7e","centerAddress":"01","stationAddress":"0012345678","password":"0000","functionCode":"32","bodyLength":"001A","bodyStartMark":"02"},"frame":"7e7e010012345678000032003f02..."}
```

| 字段 | 含义 |
|---|---|
| `id` | 请求 ID。核心进程为每条设备连接生成一个,应答必须原样带回 |
| `fields` | 按 `Protocol.spec.header` 预解析出的字段。键是 `name`,值是按 `encoding` 转成字符串后的内容 |
| `frame` | 连接开头最多 `detector.maxFrameBytes` 字节的 Base64。Detector 需要看帧头以外的字节时用它 |

Parser 应答:

```json
{"type":"detectResult","id":"c0a80102-0001","claim":true}
```

核心进程收集所有应答,或等到超时。`claim: true` 的 Parser 按 `priority` 选出一个,连接交给它的 Codec。
没有认领的写 `NoParser` 死信。

detect 请求是串行发送、并行等待的:核心进程先把请求写给所有 Parser,再统一等 `detector.timeout`。
Parser 应当尽快应答,不要在 Detector 里做耗时的操作(例如查询远程数据库)。站点清单应当在启动时加载到内存。

### 7.3 环境变量

| 环境变量 | 含义 | 由谁填写 |
|---|---|---|
| `AXIS_CORE_ADDRESS` | 所属 Protocol 核心进程的地址,`<protocol>.<namespace>.svc:9000` | Operator,来自 `protocolRef` |
| `AXIS_PARSER_NAME` | Parser 对象的名称 | Operator |
| `AXIS_PARSER_PRIORITY` | Parser 的 `priority` | Operator |
| `AXIS_NAMESPACE` | Parser 对象的命名空间,注册时上报 | Operator |
| `AXIS_PORT` | Codec 监听端口,当前为 `9000` | Operator |
| `AXIS_INPUT_FRAMING` | 输入分帧方式:`stream` 或 `lengthPrefix`,见 7.4 | Operator,来自所引用 Protocol 的 `spec.transport` |
| `AXIS_PROTOCOL_NAME` | 所属 Protocol 的名称,用于填写 `Message.protocol` | Operator,来自 `protocolRef` |
| `AXIS_OUTPUT_SUBJECT` | 输出 topic | Operator |
| `AXIS_NATS_URL` | NATS 服务器地址 | Operator |
| `AXIS_NATS_USER` / `AXIS_NATS_PASSWORD` | NATS 凭据 | Operator,来自 Secret |

NATS 凭据通过环境变量传递,不通过挂载文件传递。这是对任何语言都最简单的约定。Operator 用
`valueFrom.secretKeyRef` 从 Secret 中生成 `AXIS_NATS_USER` 和 `AXIS_NATS_PASSWORD`,所以凭据的值不会写进
`Parser` 对象。安全上要知道:能读取 Pod spec 的人都能看到这两个变量的值,这是 Kubernetes 中
「环境变量引用 Secret」的正常行为。Parser 不得把凭据写进日志。

### 7.4 输入格式

Parser 无法从一条新连接本身分辨它来自 TCP 还是 UDP,所以必须读取 `AXIS_INPUT_FRAMING` 并按它解析输入。
同一个镜像可能被任一种传输层使用。

| `AXIS_INPUT_FRAMING` | 对应的 `Protocol.spec.transport` | 格式 |
|---|---|---|
| `stream` | `TCP` | 设备发出的原始字节流,Parser 自己负责切帧 |
| `lengthPrefix` | `UDP` | 每个数据报前面有 4 字节大端序长度前缀,见 3.4 |

### 7.5 发布的内容

Parser 解析一帧后,把结果作为一条 JSON 记录发布到输出 topic。记录的类型是 `sdk/parser` 模块中的 `Message`。

| 字段 | 类型 | 含义 |
|---|---|---|
| `messageId` | 字符串 | 这一帧的标识。Parser 能从帧中提取时填写 |
| `protocol` | 字符串 | 所属 Protocol 的名称,必填。同一个 Protocol 下的所有 Parser 填相同的值 |
| `parser` | 字符串 | Parser 的名称,必填。同一个 Protocol 下有多个 Parser 时,用它区分记录由谁产出 |
| `deviceCode` | 字符串 | 设备地址 |
| `functionCode` | 字符串 | 协议消息类型 |
| `reportTime` | 时间 | 设备发报时间 |
| `observedTime` | 时间 | 观测值对应的时间 |
| `parserVersion` | 字符串 | Parser 的版本 |
| `observations` | 列表 | 解码出的要素,每项包含 `elementCode`、`rawValue`、`value`、`decimalPlaces`、`rawSegment` 和 `quality` |

`Message` 只包含协议层的事实,不包含业务字段名和单位。`observations` 可以为空,表示这一帧没有解码出
任何要素,例如心跳帧。`sdk/README.md` 对此有进一步说明。

### 7.6 至少一次发布

滚动更新会中断连接,Parser 可能在处理中途被终止。

| 要求 | 说明 |
|---|---|
| 发布确认 | 只有收到 JetStream 的确认后,这条记录才算发布成功 |
| 幂等 | 同一条记录可能被发布两次。`messageId` 用作 JetStream 的消息 ID,由去重窗口去除重复 |
| 重试 | 发布失败时重试,直到成功或进程被强制终止 |

### 7.7 优雅关闭

Parser 收到 `SIGTERM` 后:

1. **先断开注册连接。** 核心进程随即把这个 Parser 从注册表移除,不再给它新的设备连接。
2. 停止接受新的 Codec 连接。
3. 继续处理已经接受的连接,把已收到的字节解析并发布。
4. 在 60 秒的终止宽限期内完成。超时后进程被强制终止,未发布的记录会丢失。

先断开注册连接是为了缩小「核心进程认为 Parser 还在、把连接交给它、它却已经在关闭」这个窗口。

Operator 为 Parser 的 Deployment 设置 `terminationGracePeriodSeconds: 60`。

注册连接因为其他原因断开(网络抖动、核心进程重启)时,Parser 必须立即重连并重新发送 register。重连完成
之前,该 Parser 视为未注册。

## 8. Operator 行为

Operator 调和四个 CRD,并为每个 CRD 创建资源。

### 8.1 为每个 CRD 生成的资源

| CRD | 生成的资源 |
|---|---|
| `Receiver` | `Deployment`、`Service` |
| `Protocol` | 核心进程的 `Deployment`、`Service` |
| `Parser` | `Deployment`、`Service` |
| `Sink` | `Deployment`、`ServiceAccount`、`Role`、`RoleBinding` |

每个 `Sink` 的 `ServiceAccount` 通过 `Role` 和 `RoleBinding` 获得的权限只有一项:更新自己这个 `Sink` 的 status。
Sink 不使用 Operator 的 `ServiceAccount`。

Dispatcher 自身的 `Deployment`、`PodDisruptionBudget` 和 `Service` 属于安装清单,不属于任何 CR,也不由 Operator 创建。

### 8.2 ownerReference 和级联删除

所有生成的资源都带有指向所属 CR 的 `ownerReference`,`blockOwnerDeletion` 为 `true`,`controller` 为 `true`。
删除 CR 时,Kubernetes 的垃圾回收会删除这些资源。Operator 不使用 finalizer。

删除 `Protocol` 对象时,它的 Deployment 和 Service 一起被删除,正在处理的连接随之中断。引用它的
`Parser` 对象不受影响(它们不会被级联删除),但会变成 `ProtocolResolved=False`。删除 `Parser` 对象时,
它的 Deployment 和 Service 一起被删除,注册连接随之中断。

### 8.3 状态条件

| CRD | 条件 |
|---|---|
| `Receiver` | `Ready`、`ProtocolResolved`、`DispatcherAvailable`、`DeploymentAvailable` |
| `Protocol` | `RulesValid`、`HeaderValid`、`Deployed`、`Ready` |
| `Parser` | `ProtocolResolved`、`Deployed`、`Registered`、`Ready` |
| `Sink` | `Ready`、`TargetResolved`、`Running` |

每个条件的含义见第 5 节。`Ready` 由其他条件推导:其他条件全部为 True 时 `Ready` 才为 True。

### 8.4 校验

| 校验 | 失败时的结果 |
|---|---|
| 同一命名空间内,属于**不同** Protocol 的两条规则 `priority` 数值相同,并且两者的类型可能重叠 | 两条规则都继续参与匹配。Operator 发出 Warning 事件 `PriorityCollision`,不拒绝这个对象。平局按 4.2 的规则解决 |
| Receiver 的 `protocolRef` 指向的 Protocol 不存在,或不在同一个命名空间 | `ProtocolResolved=False`,原因 `ProtocolNotFound` |
| Receiver 的 `protocolRef` 指向的 Protocol 规则无法编译,或帧头声明无效 | `ProtocolResolved=False`,原因 `ProtocolInvalid` |
| Receiver 的传输层与 `protocolRef` 指向的 Protocol 的 `spec.transport` 不一致 | `ProtocolResolved=False` |
| Protocol 的规则无法编译 | `RulesValid=False`,原因 `RulesInvalid`。该 Protocol 不进入路由表 |
| Protocol 的帧头声明无效(字段重叠、超过 `bufferSize`、为空) | `HeaderValid=False`,原因 `HeaderInvalid`。核心进程拒绝接受设备连接 |
| Protocol 的 `replicas` 不是 1 | 对象被拒绝(CRD 校验) |
| Parser 的 `protocolRef` 指向的 Protocol 不存在,或不在同一个命名空间 | `ProtocolResolved=False`,原因 `ProtocolNotFound`。不为这个 Parser 生成 Deployment 和 Service |
| Parser 的 `protocolRef` 指向的 Protocol 帧头声明无效 | `ProtocolResolved=True`,但核心进程不接受连接,报文以 `NoParser` 进入死信。问题在 Protocol 自己的 status 中报告 |
| Sink 的类型未实现 | `Ready=False`,原因 `SinkTypeNotImplemented`。不启动任何进程 |
| Sink 引用的 Secret 不存在 | `TargetResolved=False`,原因 `SecretNotFound` |
| `type: PostgreSQL` 的 Sink 缺少必填字段 | 按 5.4 的字段表,`publishesTopic` 和 `delivery.deadLetterTopic` 是必填的。缺少时 Sink 不会启动 |

`PriorityCollision` 是迁移中新增的事件,当前代码中没有。Operator 检查的是一个 Protocol 的**全部**规则,不是只
检查优先级数值最小的那条,因为任何一条规则都可能参与平局。同一个 Protocol 内部的两条规则优先级相同不会触发
这个事件,它们按声明顺序决定胜负。

### 8.5 RBAC

| 资源 | 权限 |
|---|---|
| `protocols`、`parsers`、`receivers`、`sinks` | `get`、`list`、`watch` |
| `protocols/status`、`parsers/status`、`receivers/status`、`sinks/status` | `get`、`update`、`patch` |
| `protocols/finalizers`、`parsers/finalizers`、`receivers/finalizers`、`sinks/finalizers` | `get`、`update`、`patch` |
| `deployments`、`services` | `get`、`list`、`watch`、`create`、`update`、`patch`、`delete` |
| `serviceaccounts`、`roles`、`rolebindings` | `get`、`list`、`watch`、`create`、`update`、`patch`、`delete` |
| `secrets` | `get` |
| `events` | `create`、`patch` |
| `leases` | `get`、`list`、`watch`、`create`、`update`、`patch`、`delete` |

Operator 不需要 Gateway API 和 CNPG 资源的权限。Operator 也不需要 `poddisruptionbudgets` 的权限:Dispatcher 的
`PodDisruptionBudget` 属于安装清单,不由 Operator 管理。

## 9. 可观测性

### 9.1 指标

所有组件都通过 Prometheus 格式暴露指标。

| 指标 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `axis_receiver_connections_total` | 计数 | `receiver`、`namespace` | 接受的连接或数据报总数 |
| `axis_receiver_upstream_errors_total` | 计数 | `receiver`、`namespace` | 连接上游失败或向上游写入失败的次数 |
| `axis_dispatcher_connections_total` | 计数 | `namespace`、`result` | 处理的连接总数,`result` 为 `matched`、`deadletter` 或 `error` |
| `axis_dispatcher_match_duration_seconds` | 直方图 | `namespace` | 从第一个字节到匹配成功所花的时间 |
| `axis_dispatcher_parser_dial_errors_total` | 计数 | `namespace`、`protocol` | 连接 Protocol 核心进程的 Service 失败的次数。指标名沿用旧名,含义自本版起改变 |
| `axis_dispatcher_relay_errors_total` | 计数 | `namespace`、`protocol` | 双向中继中发生的错误次数 |
| `axis_dispatcher_routes` | 仪表 | `namespace` | 当前路由表中的 Protocol 数量(不含变体,变体在核心进程的注册表里) |
| `axis_protocol_core_connections_total` | 计数 | `namespace`、`protocol`、`result` | 核心进程处理的连接数,`result` 为 `forwarded`、`deadletter` 或 `error` |
| `axis_protocol_core_detect_duration_seconds` | 直方图 | `namespace`、`protocol` | 从帧头到齐到选定 Parser 所花的时间,含 Detector 应答 |
| `axis_protocol_core_detector_answers_total` | 计数 | `namespace`、`protocol`、`parser`、`result` | Detector 的应答数,`result` 为 `claim`、`decline` 或 `timeout` |
| `axis_protocol_core_registered_parsers` | 仪表 | `namespace`、`protocol`、`parser` | 当前已注册的 Parser 端点数。Operator 用它写 Parser 的 `Registered` 条件 |
| `axis_protocol_core_parser_dial_errors_total` | 计数 | `namespace`、`protocol`、`parser` | 连接选中 Parser 的 Codec 失败的次数 |
| `axis_deadletter_records_total` | 计数 | `component`、`namespace`、`reason` | 写入死信的记录数。`component` 为 `dispatcher` 或 `core` |
| `axis_deadletter_dropped_total` | 计数 | `component`、`namespace`、`reason` | 因队列满或 NATS 不可用而丢弃的记录数 |
| `axis_event_handler_failures_total` | 计数 | `sink`、`topic` | Sink 处理失败的尝试次数 |
| `axis_event_dead_letters_total` | 计数 | `sink`、`topic`、`dead_letter_topic` | Sink 重试耗尽后转入投递失败 topic 的记录数 |
| `axis_event_relay_failures_total` | 计数 | 无 | outbox relay 轮询失败的次数 |

Parser 发布的记录数、Detector 的处理耗时由 Parser 镜像自行暴露,Axis 不统一约定。

`axis_event_*` 这三个指标由 Sink 进程暴露,因为 outbox relay 运行在每个 Sink 的进程内。现有代码
(`internal/event/metrics.go`)中这两个带标签的指标使用的标签名是 `pipeline`。`Pipeline` 被删除后,标签名改为
`sink`。**这是一次破坏性变更**:引用 `pipeline` 标签的仪表盘和告警规则都需要同步修改。

### 9.2 Kubernetes 事件

| 事件 | 级别 | 触发条件 |
|---|---|---|
| `PriorityCollision` | Warning | 同一命名空间内,属于不同 Protocol 的两条规则 `priority` 数值相同,并且两者的类型可能重叠 |
| `RulesInvalid` | Warning | Protocol 的规则无法编译 |
| `HeaderInvalid` | Warning | Protocol 的帧头声明无效 |
| `ProtocolNotFound` | Warning | Receiver 或 Parser 的 `protocolRef` 指向不存在的 Protocol,或不在同一个命名空间 |
| `ProtocolInvalid` | Warning | Receiver 的 `protocolRef` 指向规则无法编译或帧头声明无效的 Protocol |
| `ParserUnregistered` | Warning | Parser 的 Deployment 有可用副本,但核心进程没有它的注册(启动后超过 30 秒仍未注册,或注册后丢失) |
| `SinkTypeNotImplemented` | Warning | Sink 的类型已声明但未实现 |
| `SecretNotFound` | Warning | Sink 引用的 Secret 不存在 |
| `SinkRuntimeFailed` | Warning | Sink 的 Deployment 无法产生可用副本,`Running=False` |

事件中不包含报文内容和凭据。

### 9.3 就绪的含义

| 组件 | 就绪条件 |
|---|---|
| Receiver | 监听端口已打开 |
| Dispatcher | 已完成路由表的第一次加载,也就是 informer 对 `Protocol` 的 list 操作已经返回一次。此时路由表可以是空的,所以命名空间中还没有任何 `Protocol` 时 Dispatcher 也能就绪。不要求 NATS 可用 |
| Protocol 核心进程 | 监听端口已打开,并且已完成所属 `Protocol` 对象的第一次加载(帧头声明已编译)。不要求有任何 Parser 注册,也不要求 NATS 可用 |
| Parser | 由 Parser 镜像自己定义,但**必须**包含「已连接 NATS」和「已向核心进程注册成功」两项。只监听端口不算就绪:核心进程不会把连接交给未注册的 Parser |
| Operator | 可连接 Kubernetes API |
| Sink | 已连接 NATS,并且目标可以连接 |

Dispatcher 的就绪不要求 NATS 中的死信 stream 存在。NATS 不可用时 Dispatcher 仍然接受连接,死信被丢弃并计数,
因为死信是尽力而为的。

核心进程就绪同理,不要求 NATS 可用。

## 10. 隔离环境部署

### 10.1 需要同步的镜像

| 用途 | 镜像 |
|---|---|
| Operator | `registry.internal.example.com/axis/operator:<tag>` |
| Receiver | `registry.internal.example.com/axis/receiver:<tag>` |
| Dispatcher | `registry.internal.example.com/axis/dispatcher:<tag>` |
| Protocol 核心进程 | `registry.internal.example.com/axis/protocol-core:<tag>`。所有 Protocol 共用这一个镜像 |
| Sink | `registry.internal.example.com/axis/sink:<tag>` |
| Parser | 由协议开发者提供,在 `Parser` 对象中引用,例如 `registry.internal.example.com/parsers/nwjc:<tag>` |
| NATS | 以 `deploy/nats/jetstream.yaml` 中的镜像和版本为准 |
| CNPG(可选) | 若使用 CNPG 管理 PostgreSQL,同步 CNPG operator 镜像和 PostgreSQL 镜像 |
| Flux、cert-manager(可选) | 按集群现有方式同步 |

### 10.2 安装顺序

1. 把上表中的镜像和 Chart 同步到内部 Registry。
2. 安装 NATS JetStream。
3. 安装 Axis:CRD、RBAC、Operator 和 Dispatcher。
4. 创建一个 `Protocol`,等待它变为 `Ready`。
5. 为这个 Protocol 创建至少一个 `Parser`,等待它变为 `Ready`(即已注册)。
6. 创建一个 `Sink`,等待它变为 `Ready`。
7. 创建一个 `Receiver`,把设备流量指向它。
8. 向 Receiver 的端口发送一帧报文,确认 Sink 的目标表中出现一条记录。

## 11. 实施顺序与迁移

迁移按下面的顺序进行,每一步都应当可以独立合并。第 1～5 步已完成(PR #14、PR #15,以及第 3、4、5 步的 PR)。

| 步骤 | 内容 | 现有代码的去向 |
|---|---|---|
| 1 | **已完成。** 修复识别缺陷,并添加回归测试 | `requireBinary` 所需字节未到达时返回 `ErrIncompletePayload`,见 4.5 |
| 2 | **已完成。** 把识别代码提取成共享库 | 匹配代码在 `internal/identify`。Operator 用它校验规则,Dispatcher 用它做匹配 |
| 3 | **已完成。** 把 CRD 改为 `Receiver`、`Protocol`、`Parser`、`Sink`,删除 `Pipeline`;Operator 为 Protocol 生成核心进程的 Deployment 和 Service,为 Parser、Receiver 生成 Deployment 和 Service,为 Sink 生成 Deployment、ServiceAccount 和 Role;共享识别库加上帧头声明的编译和预解析 | `internal/apis/v1alpha1/pipeline_types.go`、`internal/controller/pipeline_controller.go` 和 `internal/controller/sink_runtime.go` 已删除。`internal/controller` 保留 status 辅助函数和规则校验,新增四个 reconciler。`internal/identify` 里把 nwjc 和 sl651-2014 当成两个 Protocol 的用例已改写,见 4.5。Operator 的 `--enable-sinks`、outbox DSN 和 event-system 参数已删除 |
| 4 | **已完成。** Dispatcher 的路由表和热加载 | `internal/identify` 增加预编译的 `CompiledRoutingTable` 和拒绝原因 `NoMatch`/`MatchTimeout`;`internal/dispatcher.RoutingTable` 用 informer 按命名空间维护它。顺手修复了 `regexMinLen` 低估 Regex 最少长度的问题,见 4.5 |
| 5 | **已完成。** Protocol 核心进程:Parser 注册、Detector 询问、按 priority 选择、连接移交、帧头预解析(只查看)、UDP 按数据报选择、`NoParser` / `ParserClosedMidStream` 死信入队、`Protocol` 对象热加载 | 新增 `cmd/protocol-core`、`internal/protocolcore` 和 `internal/deadletter`(记录格式、有界队列、日志 sink)。预解析复用 `internal/identify`。Operator 给核心进程注入 `AXIS_NAMESPACE`。JetStream sink 留到第 6 步 |
| 6 | 死信写入 | 新增代码。`internal/event` 的 JetStream 连接代码可以复用,新增 `AXIS_DEADLETTER` stream。Dispatcher 和核心进程各自接入 |
| 7 | Receiver 和 Dispatcher 的入口程序 | `internal/ingress/tcp.go` 的转发代码改造为 Dispatcher 中继的一部分,去掉 tap 相关代码 |
| 8 | 镜像、清单,以及在真实 K3s 集群上的最小端到端链路 | 新增 Receiver、Dispatcher 和核心进程的入口程序,以及 `deploy/` 下对应的清单 |
| 9 | 由 `Sink` CRD 启动 Sink | Operator 已经调和 `Sink` 对象并生成 Deployment;这一步实现 Sink 镜像本身。outbox relay 从 Operator 进程移到每个 Sink 的进程内。`internal/event` 的指标标签 `pipeline` 改为 `sink`,属于破坏性变更,见 9.1。`sourceTopic` 的通配符支持也在这一步实现,见 6.5。PostgreSQL sink 不依赖 CNPG 的直连配置也留到这一步之后,本文不描述 |

### 11.1 各类代码的去向

| 现有位置 | 去向 |
|---|---|
| `internal/identify` 的匹配代码 | 共享的识别库,供 Operator 校验、Dispatcher 匹配和核心进程预解析使用。第 4 步起匹配走预编译的 `CompiledRoutingTable` |
| `internal/ingress/tcp.go` 的转发代码 | Dispatcher 的中继部分。tap 相关代码删除 |
| `internal/event` | 保留,随 Sink 使用 |
| `internal/sink` | 保留,随 Sink 使用 |
| `internal/controller` 的 status 辅助函数 | 保留,用于四个新 CRD 的 status |
| `internal/controller` 的规则校验 | 保留,改为调用共享识别库 |
| `internal/apis/v1alpha1/pipeline_types.go` | 删除 |
| `internal/controller/pipeline_controller.go` | 删除 |
| `internal/apis/v1alpha1` 中为 Pipeline 生成的 CRD 清单 | 删除,替换为 `Receiver`、`Protocol`、`Parser`、`Sink` 的清单 |
| `test/crds/gateway-api` 下的 Gateway API 测试 CRD | 删除 |
| `examples/pipelines` | 删除 |
### 11.2 Operator 的变化

Pipeline 删除后,Operator 不再运行任何 Sink,也不再连接 NATS 或数据库。`cmd/axis/main.go` 中的下列参数随之删除:

| 参数 | 去向 | 原因 |
|---|---|---|
| `--enable-sinks` | 删除 | Sink 的配置全部来自 `Sink` 对象,不再由命令行参数开关 |
| `--sink-outbox-dsn-file` | 删除 | outbox relay 在每个 Sink 的进程内运行,Operator 不连接数据库 |
| `--sink-outbox-dsn` | 删除 | 同上 |
| `--event-system-url` | 删除 | Operator 不需要连接 NATS |

`--leader-elect`、`--metrics-bind-address` 和 `--health-probe-bind-address` 保留。`deploy/manager/deployment.yaml`
的 `args`、`env` 和挂载的 `outbox-credentials` 卷要同步删除。
