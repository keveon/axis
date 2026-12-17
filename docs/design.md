# Axis 详细设计

> **本文描述目标设计，代码正在按本文迁移。** 仓库中的代码仍按旧设计实现:`Pipeline` 和 `Protocol`
> 两个 CRD、只校验引用而不创建任何资源的 Operator、一个不可运行的 `internal/ingress` 库、事件层,
> 以及带事务性 outbox 的 PostgreSQL sink。`Receiver`、`Dispatcher` 和 `Sink` 这三个 CRD 以及
> Dispatcher 组件**目前都还没有实现**,代码中不存在,也没有任何链路可以端到端运行。文中「Dispatcher
> 写入死信」「Operator 生成 Deployment」之类的表述,描述的都是迁移完成后的行为。

本文是 Axis 的详细设计记录,面向实现和运维人员。架构边界和协作规则见 [AGENTS.md](../AGENTS.md),
概览见 [README](../README.md)。本文与 AGENTS.md 冲突时,以 AGENTS.md 为准。

## 1. 目标与范围

### 1.1 目标

- 设备通过 TCP 或 UDP 发送报文。Axis 接受连接,判断每个连接或数据报使用的协议,交给对应的
  Parser,再把解析结果写入数据库或转发出去。
- 终态是一个真正的 Kubernetes Operator。用户声明 `Receiver`、`Protocol`、`Sink` 三种资源,
  Operator 创建并管理它们背后的 Deployment、Service 和配置。
- 目标环境是多数节点没有互联网的 K3s 集群,所有镜像都从内部 Registry 拉取。
- 识别规则是数据,写在 `Protocol` 对象里。Parser 进程不暴露任何识别接口,因此可以用任何语言编写。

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
| `Pipeline` CRD 编排入口、协议和 sink | 取消 `Pipeline`,改为 `Receiver`、`Protocol`、`Sink` 三个互相独立的 CRD | 组件之间只通过字节流和 topic 连接,不需要一个 CR 去编排其他 CR。`Sink` 对象本身就是一个 sink,不再有 `spec.sinks` 列表 |
| Operator 只校验引用 | Operator 创建并管理资源 | 只校验引用的 Operator 不是完整的 Operator,用户仍然要手工部署 Parser |
| 死信由独立的 Fallback 组件写入 | Dispatcher 自己写死信 | 无匹配的连接已经在 Dispatcher 手里,交给另一个组件只是多一次转发 |
| PostgreSQL sink 通过 host、port 和数据库名连接 | PostgreSQL sink 只通过 CNPG `Database` 对象取得连接 | 当前代码只实现了 CNPG 这一种方式。不依赖 CNPG 的直连配置留到后续步骤,见第 11 节步骤 8 |

### 1.4 被否决的方案

| 方案 | 否决原因 |
|---|---|
| Parser 从共享队列认领报文 | 一条消息被某个 Parser 拒绝后,消息系统只会立即重投同一条消息,不会转交给其他消费者。识别结果因此取决于谁先取到消息,而不是取决于协议。另外,Receiver 在不了解协议的情况下无法对 TCP 字节流切帧,也就无法把字节流变成一条条独立的消息 |
| 注册中心逐个询问每个 Parser 能否识别每一帧 | 每一帧都要在热路径上调用多个 Parser,形成瓶颈。它还迫使每个 Parser 实现同一套识别接口,与「Parser 可以用任何语言编写」冲突。规则写成数据之后,Dispatcher 自己就能完成匹配 |
| 独立的 Fallback 组件 | 无匹配的连接已经在 Dispatcher 中。再转交一次只增加一个部署单元和一次转发,没有换来隔离或复用 |
| 只用 Gateway API 作为入口 | 内置 Ingress 只路由 HTTP 和 HTTPS。TCP 和 UDP 需要网关实现加 TCPRoute、UDPRoute,而普通 Service 就能暴露 TCP 和 UDP 端口。Gateway API 仍可作为可选的前置层 |

## 2. 组件

Axis 的组件只通过字节流和 topic 连接。没有任何 CR 编排另一个 CR。

```text
设备 ──TCP/UDP──> Service/<receiver> ──> Receiver
                                           │
              模式 (a):指定了 protocolRef    │   模式 (b):未指定 protocolRef
                 ┌─────────────────────────┴─────────────────────────┐
                 ▼                                                   ▼
     Service/<protocol> ──> Parser ──> 输出 topic       Service/axis-dispatcher ──> Dispatcher
                 ▲                                                       │
                 └────────────────── 匹配 ───────────────────────────────┤
                                                                         ├── 无匹配或 Parser 不可达
                                                                         ▼
                                                               死信 topic ──> Sink
```

Sink 从输出 topic 或死信 topic 读取记录。Parser 不直接连接任何数据库。Operator 不连接任何数据库,
outbox relay 运行在每个 Sink 自己的进程里。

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
| 职责 | 读取每个连接的前几个字节,按优先级匹配 `Receiver` 所在命名空间中所有 `Protocol` 的规则,把整条连接交给匹配的 Protocol。没有匹配,或匹配的 Parser 不可达时,把原始字节写入死信 topic |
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
| `AXIS_DIAL_TIMEOUT` | `3s` | 连接 Parser Service 的超时 |
| `AXIS_IDLE_TIMEOUT` | `300s` | 一条已交接连接的两个方向都没有数据时的超时 |

Dispatcher 用 Kubernetes informer 订阅 `Protocol` 对象,在本地维护路由表。它不调用 Parser 的任何接口。

### 2.3 Protocol

| 项目 | 内容 |
|---|---|
| 职责 | 既声明如何识别一个协议,又是这个协议的 Parser 的部署单元。识别和解析属于同一个组件 |
| 必须知道 | 自己的规则、传输层、输出 topic、Parser 镜像 |
| 必须不知道 | 其他 Protocol、Receiver 和 Dispatcher 的存在 |
| Kubernetes 对象 | `Protocol` CR。Operator 为它生成一个 `Deployment`(名称 `<protocol name>-parser`)和一个 `Service`(名称 `<protocol name>`,端口 `9000`,`targetPort` 为 `parser`) |
| 收到的配置 | 用户写规则、传输层、镜像和可选的输出 topic。端口、NATS 地址、凭据和输入分帧方式由 Operator 注入 |

Parser 的环境变量见第 7 节。

### 2.4 Operator

| 项目 | 内容 |
|---|---|
| 职责 | 调和 `Receiver`、`Protocol`、`Sink`,生成它们背后的 Kubernetes 对象,并写回 status |
| 必须知道 | 三个 CRD 的 schema、Parser 约定、Dispatcher 的部署方式、共享的规则编译代码 |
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

`axis-deadletter.>` 是 stream 绑定的通配模式,只能用来订阅,不能用作发布目标。Dispatcher 发布时
必须给出具体的 subject,构成方式见 6.3。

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

| 组件 | 当前代码 |
|---|---|
| Receiver | 不存在。旧设计中入口由 Gateway API 的 TCPRoute 指向一个叫「Axis Ingress」的组件 |
| Dispatcher | 不存在。`internal/ingress` 有匹配和 TCP 转发代码,但没有可运行的入口。`internal/ingress/protocol.go` 中有一个已知的识别缺陷,见 4.5 |
| Protocol | 只有 CRD 和一个校验引用的控制器。没有为 Protocol 生成 Deployment 和 Service |
| Operator | `ProtocolReconciler` 和 `PipelineReconciler` 只校验引用 |
| 事件总线 | `internal/event` 有 JetStream 和内存实现,只有一个 stream `AXIS_EVENTS` |
| Sink | 不是 CRD。PostgreSQL sink 和 outbox relay 都运行在 Operator 进程内,由 `Pipeline` 对象驱动 |

## 3. 数据路径

本节描述一个字节从设备到 Parser 的完整路径。

### 3.1 模式 (a):Receiver 指定了 Protocol

```text
设备 ──TCP──> Service/<receiver> ──> Receiver ──> Service/<protocol> ──> Parser ──> 输出 topic
```

1. 设备建立 TCP 连接,目标是 `Receiver` 的 Service。
2. Receiver 接受连接,立即向 `Service/<protocol>` 发起另一条 TCP 连接。
3. Receiver 在两个方向上复制字节。它不读取内容,不写头部,不做识别。
4. Parser 收到的就是设备发出的字节,逐字节相同,顺序相同。

Receiver 不缓冲整个报文。Parser 读取变慢时,压力通过内核缓冲区传回设备,见 3.7。

### 3.2 模式 (b):Receiver 没有指定 Protocol

```text
设备 ──TCP──> Receiver ──带头部──> Dispatcher ──匹配──> Service/<protocol> ──> Parser
                                               └── 无匹配或 Parser 不可达 ──> 死信 topic
```

1. 设备建立 TCP 连接,目标是 `Receiver` 的 Service。
2. Receiver 接受连接,向 Dispatcher 的 Service(`axis-dispatcher.axis-system`,端口 `9100`)发起 TCP 连接。
3. Receiver 先发送固定头部(见 3.3),然后开始双向复制字节。
4. Dispatcher 读完头部,记下 receiver、namespace、transport、remoteAddr 和 receivedAt,然后开始嗅探。
5. Dispatcher 逐字节读取,每读到 1 个字节就执行一次匹配(见第 4 节)。
6. 匹配成功:Dispatcher 向 `Service/<protocol>` 发起连接,先写入已缓冲的字节,再开始双向中继。
7. 没有匹配,或 Parser 不可达:Dispatcher 写入一条死信,然后关闭设备侧连接。

### 3.3 Receiver 与 Dispatcher 之间的头部

头部只在模式 (b) 中使用。模式 (a) 中 Receiver 不写头部。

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

Dispatcher 读完头部后把它丢弃,不会把它发给 Parser。Parser 收到的第一个字节就是设备发出的第一个字节。

Dispatcher 读到不匹配的 magic 或不支持的 version 时,立即关闭连接。这条连接不写死信,因为
Dispatcher 无法确认它来自哪个 Receiver。

### 3.4 UDP

UDP 数据报是自包含的,一个数据报就是一个完整的报文。

| 场景 | 路径 |
|---|---|
| Receiver 指定了 Protocol | Receiver 可以不经过 Dispatcher,直接把数据报发给该 Protocol 的 Service |
| Receiver 没有指定 Protocol | Receiver 把数据报交给 Dispatcher,Dispatcher 对第一个数据报做匹配 |

数据报通过 TCP 送给 Parser,前面加 4 字节大端序长度前缀:

```text
+----------------+--------------------------+
| 长度 (4 字节)   | 数据报 (长度指定的字节数) |
+----------------+--------------------------+
```

Parser 因此永远不需要打开 UDP socket。同一个 Parser 镜像可以同时处理 TCP 连接和 UDP 数据报,
同一条 TCP 连接上可以连续发送多个数据报。

长度前缀只出现在来自 UDP 的数据上。来自 TCP 的连接不带前缀,是原始字节流。Parser 无法从一条新连接
本身分辨它属于哪一种,所以 Operator 为每个 Parser 注入环境变量 `AXIS_INPUT_FRAMING`,取值为 `stream`
(该 Protocol 的 `spec.transport` 为 `TCP`)或 `lengthPrefix`(为 `UDP`)。Parser **必须**读取
`AXIS_INPUT_FRAMING`,因为同一个镜像可能被任一种传输层使用。一个 Protocol 只有一种传输层,
所以每个 Parser Pod 的分帧方式是固定的,见 7.3。

模式 (a) 下 Operator 校验 Receiver 的传输层与 `Protocol.spec.transport` 是否一致,不一致时把 Receiver 的
`ProtocolResolved` 置为 False,见 5.1 和 8.4。

### 3.5 双向中继和半关闭

Receiver 和 Dispatcher 都在两个方向上中继。SL651 这类协议需要平台回一帧应答,设备收不到应答会重发。

| 方向 | 内容 |
|---|---|
| 设备到 Parser | 设备发出的字节 |
| Parser 到设备 | Parser 写回的应答字节 |

两个方向各自独立复制。一个方向读到 EOF 时,中继对另一个方向的 socket 调用 `CloseWrite`,把 EOF
传下去,然后继续复制另一个方向,直到它也读到 EOF。这样 Parser 可以先读完设备发出的全部字节,再写回应答。

中继过程中 Parser 一侧先关闭连接,而设备一侧仍在发送时,Dispatcher 记录一条原因为 `ParserClosedMidStream`
的死信。这条记录的 `payload` 只保存 Parser 关闭之后从设备侧读到的字节,最多保存到每条记录的上限,
`bytesTotal` 是到此刻为止从设备收到的字节总数。写完死信后,Dispatcher 关闭设备侧的连接。

### 3.6 超时

| 超时 | 默认值 | 作用位置 | 到期后的行为 |
|---|---|---|---|
| 拨号超时 | 3s | Receiver 或 Dispatcher 连接上游时 | 关闭连接。模式 (b) 下写一条 `ParserUnreachable` 死信 |
| 匹配超时 | 5s | Dispatcher 嗅探阶段 | 关闭连接并写一条死信。到期时仍有规则处于待定状态,原因记为 `MatchTimeout`;已经没有规则处于待定状态,原因记为 `NoMatch` |
| 空闲超时 | 300s | 已交接的连接,两个方向都没有数据 | 关闭连接。连接已经交给 Parser,不写死信 |
| 头部读取超时 | 5s | Dispatcher 读取 Receiver 的头部 | 关闭连接,不写死信 |

匹配超时和缓冲区大小都按该命名空间路由表中的 Protocol 计算:匹配超时取其中**最小**的
`Protocol.spec.matchTimeout`,缓冲区大小取其中**最大**的 `Protocol.spec.bufferSize`。路由表中没有任何
Protocol 设置了这两个字段时,使用默认值:匹配超时 5s,缓冲区 4096 字节。规则无法编译的 Protocol 不进入
路由表,也不参与这两项计算。当前实现对超时的计算方式与此一致。

匹配过程中缓冲区写满时,匹配同样立即结束,连接以 `NoMatch` 进入死信,不再等待超时。

### 3.7 背压

Axis 在数据路径上不设应用层缓冲队列。背压来自端到端的有界内核 socket 缓冲区。

```text
设备 socket ──> Receiver ──> Dispatcher ──> Parser
 (有界)          (不缓冲)       (有界)       读取速度决定整条链路
```

Parser 读取变慢时,它的接收缓冲区被填满,Dispatcher 的写入被阻塞,Dispatcher 停止从设备侧读取,
设备侧的接收缓冲区随之填满,TCP 窗口缩小,设备发送变慢。这条链路上没有任何一层会无限增长。

死信是唯一的例外,它经过一个有界的内存队列,见第 6 节。

### 3.8 滚动更新的影响

滚动更新 Protocol 或 Dispatcher 会中断正在处理的连接。这一点已被接受。

| 对象 | 设置 | 效果 |
|---|---|---|
| Parser Deployment | `terminationGracePeriodSeconds: 60` | Parser 有时间把已收到的字节解析并发布 |
| Dispatcher Deployment | 2 副本,`maxUnavailable: 0`,加 `PodDisruptionBudget` | 更新期间始终有可用的旧副本接收新连接 |

已经建立的连接跟随旧 Pod 一起结束,设备需要重新连接。

### 3.9 现状

当前代码没有 Receiver 和 Dispatcher,也没有头部、UDP 分帧和超时的实现。`internal/ingress/tcp.go` 中的
`TCPHandler` 是模式 (b) 中「嗅探后交给 Parser」这一段的原型。它只复制一个方向,不支持 UDP,也没有半关闭处理。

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

> **本节描述目标算法,当前代码还没有按这种方式工作。** 现有代码在 `requireBinary` 限定所需的字节尚未到达时
> 返回「不匹配」,而不是「待定」,所以本节的三态行为和 4.3 的逐字节表格在代码里都还不成立。缺陷见 4.5,
> 修复它是实施顺序的第 1 步,见第 11 节。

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

Parser 未就绪的 Protocol 仍然参与匹配。如果它胜出而 Service 无法连接,这条连接以 `ParserUnreachable`
进入死信。不允许跳过未就绪的 Protocol:滚动更新 nwjc 期间,nwjc 的帧会被交给 sl651-2014 的 Parser。

### 4.3 nwjc 和 sl651-2014 示例

nwjc 是 SL651 的一个地区变体。两种协议的帧都以字节 `7E 7E` 开头,只靠帧头无法区分。两者的规则都在偏移 2
处带一个 `requireBinary` 限定,靠地址首字节区分。nwjc 的规则优先级为 100,sl651-2014 的为 110。

| Protocol | kind | value | priority | requireBinary |
|---|---|---|---|---|
| nwjc | `Magic` | `fn4=`(`7E 7E` 的 Base64) | 100 | offset 2,value `3Q==`(`DD` 的 Base64),length 1 |
| sl651-2014 | `Magic` | `fn4=` | 110 | offset 2,value `AAA=`(`00` 的 Base64),length 1 |

sl651-2014 的 `00` 限定与当前 `examples/protocols/sl651.yaml` 中的内容一致,迁移后保持不变。它限定了地址首字节
必须为 `0x00`。因此一个以 `7E 7E` 开头、但地址首字节既不是 `0xDD` 也不是 `0x00` 的帧不会匹配任何规则,
进入死信,原因为 `NoMatch`。

第三个示例是 hj212。它的帧以 `##` 开头,与另外两种协议没有共同的帧头,所以优先级 100 不会与 nwjc 冲突:

| Protocol | kind | value | priority |
|---|---|---|---|
| hj212-2017 | `Prefix` | `##` | 100 |

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: nwjc
spec:
  transport: TCP
  rules:
    - kind: Magic
      value: "fn4="
      encoding: Base64
      priority: 100
      requireBinary:
        - offset: 2
          value: "3Q=="
          length: 1
  image: registry.internal.example.com/parsers/nwjc:1.0.0
```

对一帧 `7E 7E DD 11 22` 的匹配过程如下。表中只列出 nwjc 和 sl651-2014;如果 hj212-2017 也已加载,它的规则在
读到第 1 个字节时就被排除,不影响结果:

| 已读字节 | nwjc(优先级 100) | sl651-2014(优先级 110) | 结果 |
|---|---|---|---|
| `7E` | 待定 | 待定 | 继续读取 |
| `7E 7E` | 待定,还缺偏移 2 的字节 | 待定,还缺偏移 2 的字节 | 继续读取 |
| `7E 7E DD` | 命中 | 排除,偏移 2 不是 `00` | 没有待定规则,选择 nwjc |

这个表格依赖 4.5 中修复后的行为。在现有代码中,以逐字节方式输入这一帧时,读到 2 个字节后 nwjc 的规则就被
判为不匹配,连接被交给 sl651-2014 的 Parser,见 4.5。

对一帧 `7E 7E 00 11 22`,读到第 3 个字节时 nwjc 被排除,sl651-2014 命中,连接交给 sl651-2014 的 Parser。
对一帧 `7E 7E 11 22 33`,读到第 3 个字节时两条规则都被排除,连接以 `NoMatch` 进入死信。

SL651-2014 的帧尾还有两个字节的校验码,紧跟在结束符 `03`(ETX)之后:对从帧起始 `7E 7E` 到 ETX(含)的
全部字节做 CRC-16/MODBUS 计算——生成多项式 `0x8005`(反射形式 `0xA001`),初值 `0xFFFF`,结果高字节
在前。该算法已在真实设备帧上验证:校验码对帧内容逐字节敏感,掩码测站编码后必须重算。识别过程不校验它,
校验帧完整性的工作属于 Parser;`internal/ingress/sniffer_regression_test.go` 中掩码后的真实帧,
其校验码 `9EA5` 就是按该算法重算的,可作为 Parser 实现校验时的对照。

### 4.4 无法用规则表达的情况

有些协议只有读完一整帧之后才能识别,例如帧头是通用的,协议类型写在帧的中间或末尾。这样的协议不能和
其他协议共用一个端口。解决方法是给它一个专用端口,并在 `Receiver` 中用 `spec.protocolRef` 直接指定,
走模式 (a),不做识别。

### 4.5 已知缺陷

`internal/ingress/protocol.go` 中的 `matchBinaryQualifier` 在 `requireBinary` 限定所需的字节还没有到达时
返回「不匹配」,而不是「待定」。嗅探器每次只读一个字节,所以像 `7E 7E DD ...` 这样的帧在读到 2 个字节后
nwjc 的规则就被排除。两个示例同时加载时,nwjc 的帧会交给 sl651-2014 的 Parser。

这是迁移前必须先修复的缺陷,是实施顺序的第 1 步。只改一处不够,必须同时改两处:

1. `matchBinaryQualifier` 在 `offset + length` 超过已缓冲的字节数时返回 `ErrIncompletePayload`,而不是
   「不匹配」。
2. `matchCompiledRule` 在编译规则时把 `requireBinary` 各项的 `offset + length` 的最大值计入该规则的最小长度,
   并在这些字节尚未到达时同样返回 `ErrIncompletePayload`。现有代码只在主规则的最小长度满足之后才检查限定,
   所以只改第 1 处,限定仍然会被过早判定。

回归测试必须通过 `SniffProtocol` 以逐字节读取的方式输入 `7E 7E DD 11 22`,断言选中 nwjc,并且要包含
sl651-2014 带着它的 `00` 限定同时加载的用例,断言 nwjc 的帧不会被排除。现有的
`TestSharedHeaderVariantRequiresFrameQualifier` 用一次性传入完整 payload 的 `LookupProtocol` 测试,它已经通过,
无法防止这个缺陷复发。

## 5. CRD 参考

三个 CRD 都属于 `axis.keveon.com/v1alpha1`,作用域为命名空间。

### 5.1 Receiver

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `spec.port` | 整数 | 无,必填 | 监听端口,范围 1 到 65535。Service 的 `port` 和 `targetPort` 都取这个值 |
| `spec.transport` | 字符串 | `TCP` | `TCP` 或 `UDP` |
| `spec.protocolRef` | 字符串 | 空 | 直接交给的 Protocol 名称。为空时交给 Dispatcher |
| `spec.serviceType` | 字符串 | `ClusterIP` | Service 的类型:`ClusterIP`、`NodePort` 或 `LoadBalancer` |

`spec.protocolRef` 的约束:

- 引用的 Protocol 必须与 Receiver 在同一个命名空间。
- 引用的 Protocol 的规则必须有效。规则无法编译时 `ProtocolResolved=False`,原因 `ProtocolInvalid`。模式 (a)
  下连接不经过 Dispatcher,这个 Protocol 的规则不参与匹配,但它仍然会让 Receiver 变为 NotReady,因为除此之外
  没有别的途径能暴露这个问题。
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
| `ProtocolResolved` | 未设置 `protocolRef` 时为 True,原因 `NotRequired`。设置了 `protocolRef` 时:引用的 Protocol 不存在,原因 `ProtocolNotFound`;引用的 Protocol 的 `RulesValid` 为 False,原因 `ProtocolInvalid`。这两种情况下为 False |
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
  name: sensors-sl651-2014
spec:
  port: 9201
  transport: TCP
  protocolRef: sl651-2014
```

### 5.2 Protocol

| 字段 | 类型 | 默认值 | 含义 |
|---|---|---|---|
| `spec.rules` | 列表 | 无,必填 | 识别规则,见第 4 节 |
| `spec.transport` | 字符串 | `TCP` | `TCP` 或 `UDP`。必须存在,Operator 用它决定 Parser 的输入分帧方式(见 3.4),并校验引用它的 Receiver 的传输层 |
| `spec.bufferSize` | 整数 | `4096` | 为匹配最多保留的字节数 |
| `spec.matchTimeout` | 时长 | `5s` | 匹配超时 |
| `spec.image` | 字符串 | 无,必填 | Parser 镜像 |
| `spec.replicas` | 整数 | `1` | Parser 的副本数,最小值 0 |
| `spec.resources` | 对象 | 空 | Parser 容器的资源请求和限制,类型是 `corev1.ResourceRequirements` |
| `spec.env` | 列表 | 空 | 附加到 Parser 容器的环境变量,类型是 `corev1.EnvVar` 的列表,只用于协议特有的配置 |
| `spec.outputTopic` | 字符串 | `axis.<namespace>.<protocol name>` | Parser 发布记录的 topic |

Protocol 没有 `spec.parser` 块,上述字段都直接写在 `spec` 下。

由 Operator 填入、用户不需要重复填写的内容:

| 内容 | 值 |
|---|---|
| Service 名称和端口 | `<protocol name>`,端口 `9000`,`targetPort` 为 `parser`。Deployment 名称为 `<protocol name>-parser` |
| NATS 地址 | `AXIS_NATS_URL` |
| NATS 凭据 | `AXIS_NATS_USER`、`AXIS_NATS_PASSWORD`,来自 Secret |
| 输入分帧方式 | `AXIS_INPUT_FRAMING`,`spec.transport` 为 `TCP` 时是 `stream`,为 `UDP` 时是 `lengthPrefix` |
| 协议名称 | `AXIS_PROTOCOL_NAME` |
| 输出 topic | `AXIS_OUTPUT_SUBJECT`,未设置 `spec.outputTopic` 时为 `axis.<namespace>.<name>` |
| 监听端口 | `AXIS_PORT`,固定为 `9000` |
| 终止宽限期 | 60 秒 |

Operator 用 `valueFrom.secretKeyRef` 从 Secret 中生成 `AXIS_NATS_USER` 和 `AXIS_NATS_PASSWORD` 这两个环境变量,
凭据的值不会写进 `Protocol` 对象。

Protocol 的 status:

| 字段 | 类型 | 含义 |
|---|---|---|
| `status.observedGeneration` | 整数 | 最近一次调和看到的 generation |
| `status.conditions` | 列表 | 见下表 |
| `status.serviceName` | 字符串 | Operator 生成的 Service 名称 |
| `status.outputTopic` | 字符串 | 生效的输出 topic |

| 条件 | 含义 |
|---|---|
| `RulesValid` | 规则可以编译。失败时为 False,原因 `RulesInvalid` |
| `Deployed` | Operator 生成的 Deployment 和 Service 存在,并且与期望状态一致 |
| `Ready` | `Deployed` 为 True,并且至少有一个副本可用。否则为 False,原因 `ParserNotAvailable` |

规则无法编译的 Protocol 被排除在路由表之外,状态为 `RulesValid=False`。

```yaml
apiVersion: axis.keveon.com/v1alpha1
kind: Protocol
metadata:
  name: nwjc
spec:
  transport: TCP
  rules:
    - kind: Magic
      value: "fn4="
      encoding: Base64
      priority: 100
      requireBinary:
        - offset: 2
          value: "3Q=="
          length: 1
  image: registry.internal.example.com/parsers/nwjc:1.0.0
  # outputTopic 不写时默认为 axis.<namespace>.nwjc
  # Service、端口、NATS 地址、凭据和分帧方式由 Operator 注入
```

### 5.3 Sink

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
连接方式是后续步骤,见第 11 节步骤 8。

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
它与第 6 节的协议死信是两种不同的东西:协议死信保存的是 Dispatcher 无法交给任何 Parser 的原始字节,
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
  sourceTopic: axis.default.nwjc
  type: PostgreSQL
  publishesTopic: axis.default.nwjc.persisted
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
    deadLetterTopic: axis.default.nwjc.postgres.dlq
  # 凭据来自引用的 Secret,不写在对象里
```

## 6. 死信

死信保存 Dispatcher 无法交给任何 Parser 的原始字节,用于事后排查和重放。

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
  "bytesTotal": 13,
  "bytesStored": 13,
  "truncated": false,
  "payload": "7e7e0111223344556677889900",
  "message": ""
}
```

### 6.2 原因

| 原因 | 触发条件 |
|---|---|
| `NoMatch` | 所有规则都在匹配之前就被排除,或者缓冲区达到上限,或者匹配超时到期时已经没有规则处于待定状态 |
| `MatchTimeout` | 匹配超时到期时,至少还有一条规则处于待定状态,在等待更多字节 |
| `ParserUnreachable` | 有规则命中,但无法建立到该 Protocol 的 Service 的连接 |
| `ParserClosedMidStream` | 有规则命中并已开始中继,Parser 在设备一侧仍在发送时关闭了连接。记录只保存 Parser 关闭之后从设备侧读到的字节,最多到每条记录的上限;`bytesTotal` 是到目前为止收到的字节总数 |

### 6.3 限制

| 限制 | 值 |
|---|---|
| stream | `AXIS_DEADLETTER` |
| subjects | `axis-deadletter.>` |
| 保留时间 | 7 天 |
| 最大容量 | 1 GiB |
| 满了之后的策略 | `DiscardOld`,丢弃最旧的记录 |
| 每条记录的原始字节 | 最多 8 KiB,超出部分被截断,`truncated` 设为 `true` |

stream 绑定的 `axis-deadletter.>` 是通配模式,只用于订阅。Dispatcher 发布每条记录时使用一个**具体**的
subject,因为 NATS 不允许向带有通配符的 subject 发布:

```text
axis-deadletter.<namespace>.<receiver>.<reason>
```

例如命名空间 `default` 中的 Receiver `sensors` 产生的一条无匹配记录,发布到
`axis-deadletter.default.sensors.NoMatch`。

### 6.4 队列和丢弃策略

死信是尽力而为的,不保证每一条都能保存。

```text
连接处理 ──> 有界内存队列(默认 1024 条) ──> 写入协程 ──> JetStream
```

| 情况 | 行为 |
|---|---|
| 队列已满 | 丢弃这条记录,`axis_deadletter_dropped_total` 加 1 |
| NATS 不可用 | 写入失败,记录丢弃,`axis_deadletter_dropped_total` 加 1 |
| stream 已满 | 新记录挤掉最旧的记录(`DiscardOld`),不视为错误 |

写入协程是唯一接触 NATS 的地方。连接处理只做一次非阻塞入队,所以存储变慢或不可用时,已经接受的流量不会被阻塞。

### 6.5 重放的限制

一条记录最多保存 8 KiB 的原始字节。只有 `truncated` 为 `false` 的记录保存了完整的报文,可以重放。
`truncated` 为 `true` 的记录只保存了前 8 KiB,不能用于重放,只能用于排查。

死信 topic 中的记录由 Sink 消费。保存死信的 Sink 把 `sourceTopic` 设置为一个具体的 subject,或者设置为
Sink 实现支持的通配模式。今天的消费者按 subject 过滤绑定,所以示例中使用通配模式
`axis-deadletter.<namespace>.>`,例如 `axis-deadletter.default.>`。通配符支持是实施顺序第 8 步的一部分,
见第 11 节。`sourceTopic` 这样写:

```yaml
# 片段：只展示 Sink 的 spec.sourceTopic 字段，不是可以单独应用的完整对象
spec:
  sourceTopic: axis-deadletter.default.>
```

一个完整的 Sink 还需要 `type`、目标配置,以及 PostgreSQL 类型必需的 `publishesTopic` 和
`delivery.deadLetterTopic`,见 5.3。

### 6.6 隐私

原始报文可能包含设备地址。因此:

- 不在日志中输出 `payload`。日志只记录 `id`、`reason`、字节数和 `remoteAddr`。
- 死信 stream 和事件 stream 使用相同的访问控制,只有被授权的 Sink 可以读取。

## 7. Parser 约定

Parser 是由协议开发者提供的独立镜像。Axis 不关心它的实现语言,只约定下面的接口。

### 7.1 契约

| 项目 | 约定 |
|---|---|
| 监听 | 在 `AXIS_PORT` 指定的端口上监听 TCP |
| 输入 | 由 `AXIS_INPUT_FRAMING` 决定,见 7.3。Parser 必须读取这个变量 |
| 输出 | 只向 `AXIS_OUTPUT_SUBJECT` 发布记录,不发布到其他 subject |
| 识别 | 不提供识别接口。识别规则写在 `Protocol` 对象中,由 Dispatcher 执行 |
| 回复 | 需要应答的协议把应答字节写回同一条 TCP 连接 |

### 7.2 环境变量

| 环境变量 | 含义 | 由谁填写 |
|---|---|---|
| `AXIS_PORT` | 监听端口,当前为 `9000` | Operator |
| `AXIS_INPUT_FRAMING` | 输入分帧方式:`stream` 或 `lengthPrefix`,见 7.3 | Operator,来自 `Protocol.spec.transport` |
| `AXIS_NATS_URL` | NATS 服务器地址 | Operator |
| `AXIS_NATS_USER` / `AXIS_NATS_PASSWORD` | NATS 凭据 | Operator,来自 Secret |
| `AXIS_PROTOCOL_NAME` | 协议名称,即 `Protocol` 对象的名称 | Operator |
| `AXIS_OUTPUT_SUBJECT` | 输出 topic | Operator |

NATS 凭据通过环境变量传递,不通过挂载文件传递。这是对任何语言都最简单的约定。Operator 用
`valueFrom.secretKeyRef` 从 Secret 中生成 `AXIS_NATS_USER` 和 `AXIS_NATS_PASSWORD`,所以凭据的值不会写进
`Protocol` 对象。安全上要知道:能读取 Pod spec 的人都能看到这两个变量的值,这是 Kubernetes 中
「环境变量引用 Secret」的正常行为。Parser 不得把凭据写进日志。

### 7.3 输入格式

Parser 无法从一条新连接本身分辨它来自 TCP 还是 UDP,所以必须读取 `AXIS_INPUT_FRAMING` 并按它解析输入。
同一个镜像可能被任一种传输层使用。

| `AXIS_INPUT_FRAMING` | 对应的 `Protocol.spec.transport` | 格式 |
|---|---|---|
| `stream` | `TCP` | 设备发出的原始字节流,Parser 自己负责切帧 |
| `lengthPrefix` | `UDP` | 每个数据报前面有 4 字节大端序长度前缀,见 3.4 |

### 7.4 发布的内容

Parser 解析一帧后,把结果作为一条 JSON 记录发布到输出 topic。记录的类型是 `sdk/parser` 模块中的 `Message`。

| 字段 | 类型 | 含义 |
|---|---|---|
| `messageId` | 字符串 | 这一帧的标识。Parser 能从帧中提取时填写 |
| `protocol` | 字符串 | 协议名称,必填 |
| `deviceCode` | 字符串 | 设备地址 |
| `functionCode` | 字符串 | 协议消息类型 |
| `reportTime` | 时间 | 设备发报时间 |
| `observedTime` | 时间 | 观测值对应的时间 |
| `parserVersion` | 字符串 | Parser 的版本 |
| `observations` | 列表 | 解码出的要素,每项包含 `elementCode`、`rawValue`、`value`、`decimalPlaces`、`rawSegment` 和 `quality` |

`Message` 只包含协议层的事实,不包含业务字段名和单位。`observations` 可以为空,表示这一帧没有解码出
任何要素,例如心跳帧。`sdk/README.md` 对此有进一步说明。

### 7.5 至少一次发布

滚动更新会中断连接,Parser 可能在处理中途被终止。

| 要求 | 说明 |
|---|---|
| 发布确认 | 只有收到 JetStream 的确认后,这条记录才算发布成功 |
| 幂等 | 同一条记录可能被发布两次。`messageId` 用作 JetStream 的消息 ID,由去重窗口去除重复 |
| 重试 | 发布失败时重试,直到成功或进程被强制终止 |

### 7.6 优雅关闭

Parser 收到 `SIGTERM` 后:

1. 停止接受新连接。
2. 继续处理已经接受的连接,把已收到的字节解析并发布。
3. 在 60 秒的终止宽限期内完成。超时后进程被强制终止,未发布的记录会丢失。

Operator 为 Parser 的 Deployment 设置 `terminationGracePeriodSeconds: 60`。

## 8. Operator 行为

Operator 调和三个 CRD,并为每个 CRD 创建资源。

### 8.1 为每个 CRD 生成的资源

| CRD | 生成的资源 |
|---|---|
| `Receiver` | `Deployment`、`Service` |
| `Protocol` | `Deployment`、`Service` |
| `Sink` | `Deployment`、`ServiceAccount`、`Role`、`RoleBinding` |

每个 `Sink` 的 `ServiceAccount` 通过 `Role` 和 `RoleBinding` 获得的权限只有一项:更新自己这个 `Sink` 的 status。
Sink 不使用 Operator 的 `ServiceAccount`。

Dispatcher 自身的 `Deployment`、`PodDisruptionBudget` 和 `Service` 属于安装清单,不属于任何 CR,也不由 Operator 创建。

### 8.2 ownerReference 和级联删除

所有生成的资源都带有指向所属 CR 的 `ownerReference`,`blockOwnerDeletion` 为 `true`,`controller` 为 `true`。
删除 CR 时,Kubernetes 的垃圾回收会删除这些资源。Operator 不使用 finalizer。

删除 `Protocol` 对象时,它的 Deployment 和 Service 一起被删除,正在处理的连接随之中断。

### 8.3 状态条件

| CRD | 条件 |
|---|---|
| `Receiver` | `Ready`、`ProtocolResolved`、`DispatcherAvailable`、`DeploymentAvailable` |
| `Protocol` | `RulesValid`、`Deployed`、`Ready` |
| `Sink` | `Ready`、`TargetResolved`、`Running` |

每个条件的含义见第 5 节。`Ready` 由其他条件推导:其他条件全部为 True 时 `Ready` 才为 True。

### 8.4 校验

| 校验 | 失败时的结果 |
|---|---|
| 同一命名空间内,属于**不同** Protocol 的两条规则 `priority` 数值相同,并且两者的类型可能重叠 | 两条规则都继续参与匹配。Operator 发出 Warning 事件 `PriorityCollision`,不拒绝这个对象。平局按 4.2 的规则解决 |
| `protocolRef` 指向的 Protocol 不存在,或不在同一个命名空间 | `ProtocolResolved=False`,原因 `ProtocolNotFound` |
| `protocolRef` 指向的 Protocol 规则无法编译 | `ProtocolResolved=False`,原因 `ProtocolInvalid` |
| Receiver 的传输层与 `protocolRef` 指向的 Protocol 的 `spec.transport` 不一致 | `ProtocolResolved=False` |
| Protocol 的规则无法编译 | `RulesValid=False`,原因 `RulesInvalid`。该 Protocol 不进入路由表 |
| Sink 的类型未实现 | `Ready=False`,原因 `SinkTypeNotImplemented`。不启动任何进程 |
| Sink 引用的 Secret 不存在 | `TargetResolved=False`,原因 `SecretNotFound` |
| `type: PostgreSQL` 的 Sink 缺少必填字段 | 按 5.3 的字段表,`publishesTopic` 和 `delivery.deadLetterTopic` 是必填的。缺少时 Sink 不会启动 |

`PriorityCollision` 是迁移中新增的事件,当前代码中没有。Operator 检查的是一个 Protocol 的**全部**规则,不是只
检查优先级数值最小的那条,因为任何一条规则都可能参与平局。同一个 Protocol 内部的两条规则优先级相同不会触发
这个事件,它们按声明顺序决定胜负。

### 8.5 RBAC

| 资源 | 权限 |
|---|---|
| `protocols`、`receivers`、`sinks` | `get`、`list`、`watch` |
| `protocols/status`、`receivers/status`、`sinks/status` | `get`、`update`、`patch` |
| `protocols/finalizers`、`receivers/finalizers`、`sinks/finalizers` | `get`、`update`、`patch` |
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
| `axis_dispatcher_parser_dial_errors_total` | 计数 | `namespace`、`protocol` | 连接 Parser Service 失败的次数 |
| `axis_dispatcher_relay_errors_total` | 计数 | `namespace`、`protocol` | 双向中继中发生的错误次数 |
| `axis_dispatcher_routes` | 仪表 | `namespace` | 当前路由表中的 Protocol 数量 |
| `axis_deadletter_records_total` | 计数 | `namespace`、`reason` | 写入死信的记录数 |
| `axis_deadletter_dropped_total` | 计数 | `namespace`、`reason` | 因队列满或 NATS 不可用而丢弃的记录数 |
| `axis_event_handler_failures_total` | 计数 | `sink`、`topic` | Sink 处理失败的尝试次数 |
| `axis_event_dead_letters_total` | 计数 | `sink`、`topic`、`dead_letter_topic` | Sink 重试耗尽后转入投递失败 topic 的记录数 |
| `axis_event_relay_failures_total` | 计数 | 无 | outbox relay 轮询失败的次数 |

Parser 发布的记录数由 Parser 镜像自行暴露,Axis 不统一约定。

`axis_event_*` 这三个指标由 Sink 进程暴露,因为 outbox relay 运行在每个 Sink 的进程内。现有代码
(`internal/event/metrics.go`)中这两个带标签的指标使用的标签名是 `pipeline`。`Pipeline` 被删除后,标签名改为
`sink`。**这是一次破坏性变更**:引用 `pipeline` 标签的仪表盘和告警规则都需要同步修改。

### 9.2 Kubernetes 事件

| 事件 | 级别 | 触发条件 |
|---|---|---|
| `PriorityCollision` | Warning | 同一命名空间内,属于不同 Protocol 的两条规则 `priority` 数值相同,并且两者的类型可能重叠 |
| `RulesInvalid` | Warning | Protocol 的规则无法编译 |
| `ProtocolNotFound` | Warning | Receiver 的 `protocolRef` 指向不存在的 Protocol |
| `ProtocolInvalid` | Warning | Receiver 的 `protocolRef` 指向规则无法编译的 Protocol |
| `SinkTypeNotImplemented` | Warning | Sink 的类型已声明但未实现 |
| `SecretNotFound` | Warning | Sink 引用的 Secret 不存在 |
| `SinkRuntimeFailed` | Warning | Sink 的 Deployment 无法产生可用副本,`Running=False` |

事件中不包含报文内容和凭据。

### 9.3 就绪的含义

| 组件 | 就绪条件 |
|---|---|
| Receiver | 监听端口已打开 |
| Dispatcher | 已完成路由表的第一次加载,也就是 informer 对 `Protocol` 的 list 操作已经返回一次。此时路由表可以是空的,所以命名空间中还没有任何 `Protocol` 时 Dispatcher 也能就绪。不要求 NATS 可用 |
| Parser | 由 Parser 镜像自己定义,通常是监听端口已打开且已连接 NATS |
| Operator | 可连接 Kubernetes API |
| Sink | 已连接 NATS,并且目标可以连接 |

Dispatcher 的就绪不要求 NATS 中的死信 stream 存在。NATS 不可用时 Dispatcher 仍然接受连接,死信被丢弃并计数,
因为死信是尽力而为的。

## 10. 隔离环境部署

### 10.1 需要同步的镜像

| 用途 | 镜像 |
|---|---|
| Operator | `registry.internal.example.com/axis/operator:<tag>` |
| Receiver | `registry.internal.example.com/axis/receiver:<tag>` |
| Dispatcher | `registry.internal.example.com/axis/dispatcher:<tag>` |
| Sink | `registry.internal.example.com/axis/sink:<tag>` |
| Parser | 由协议开发者提供,例如 `registry.internal.example.com/parsers/nwjc:<tag>` |
| NATS | 以 `deploy/nats/jetstream.yaml` 中的镜像和版本为准 |
| CNPG(可选) | 若使用 CNPG 管理 PostgreSQL,同步 CNPG operator 镜像和 PostgreSQL 镜像 |
| Flux、cert-manager(可选) | 按集群现有方式同步 |

### 10.2 安装顺序

1. 把上表中的镜像和 Chart 同步到内部 Registry。
2. 安装 NATS JetStream。
3. 安装 Axis:CRD、RBAC、Operator 和 Dispatcher。
4. 创建一个 `Protocol`,等待它变为 `Ready`。
5. 创建一个 `Sink`,等待它变为 `Ready`。
6. 创建一个 `Receiver`,把设备流量指向它。
7. 向 Receiver 的端口发送一帧报文,确认 Sink 的目标表中出现一条记录。

## 11. 实施顺序与迁移

迁移按下面的顺序进行,每一步都应当可以独立合并。

| 步骤 | 内容 | 现有代码的去向 |
|---|---|---|
| 1 | 修复识别缺陷,并添加回归测试 | `internal/ingress/protocol.go` 和 `sniffer.go`:编译时把 `requireBinary` 各项的 `offset + length` 的最大值计入规则的最小长度;`matchBinaryQualifier` 和 `matchCompiledRule` 在所需字节尚未到达时返回 `ErrIncompletePayload`。回归测试通过 `SniffProtocol` 以逐字节读取的方式输入 `7E 7E DD 11 22`,断言选中 nwjc,见 4.5 |
| 2 | 把识别代码提取成共享库 | `internal/ingress/protocol.go` 和 `sniffer.go` 中的匹配代码移动到新的共享包。Operator 用它校验规则,Dispatcher 用它做匹配 |
| 3 | 把 CRD 改为 `Receiver`、`Protocol`、`Sink`,删除 `Pipeline`,Operator 开始生成 Deployment 和 Service | `internal/apis/v1alpha1/pipeline_types.go`、`internal/controller/pipeline_controller.go` 和 `examples/pipelines` 删除。`internal/controller` 保留 status 辅助函数和规则校验 |
| 4 | Dispatcher 的路由表和热加载 | 共享的识别库加上 informer,构成 Dispatcher 的路由表 |
| 5 | 死信写入 | 新增代码。`internal/event` 的 JetStream 连接代码可以复用,新增 `AXIS_DEADLETTER` stream |
| 6 | Receiver 和 Dispatcher 的入口程序 | `internal/ingress/tcp.go` 的转发代码改造为 Dispatcher 中继的一部分,去掉 tap 相关代码 |
| 7 | 镜像、清单,以及在真实 K3s 集群上的最小端到端链路 | 新增 Receiver 和 Dispatcher 的入口程序,以及 `deploy/` 下对应的清单 |
| 8 | 由 `Sink` CRD 启动 Sink | `internal/controller/sink_runtime.go` 改为调和 `Sink` 对象。outbox relay 从 Operator 进程移到每个 Sink 的进程内。`internal/event` 的指标标签 `pipeline` 改为 `sink`,属于破坏性变更,见 9.1。`sourceTopic` 的通配符支持也在这一步实现,见 6.5。PostgreSQL sink 不依赖 CNPG 的直连配置也留到这一步之后,本文不描述 |

### 11.1 各类代码的去向

| 现有位置 | 去向 |
|---|---|
| `internal/ingress` 的匹配代码 | 共享的识别库,供 Operator 校验和 Dispatcher 匹配使用 |
| `internal/ingress/tcp.go` 的转发代码 | Dispatcher 的中继部分。tap 相关代码删除 |
| `internal/event` | 保留,随 Sink 使用 |
| `internal/sink` | 保留,随 Sink 使用 |
| `internal/controller` 的 status 辅助函数 | 保留,用于三个新 CRD 的 status |
| `internal/controller` 的规则校验 | 保留,改为调用共享识别库 |
| `internal/apis/v1alpha1/pipeline_types.go` | 删除 |
| `internal/controller/pipeline_controller.go` | 删除 |
| `internal/apis/v1alpha1` 中为 Pipeline 生成的 CRD 清单 | 删除,替换为 `Receiver`、`Protocol`、`Sink` 的清单 |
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
