# Axis SDK

> **本文描述目标设计，代码正在迁移。** `sdk/parser` 中的 Go 类型现在就可以使用，但
> Operator 为 `Parser` 生成 Deployment 和 Service、注入下文所列环境变量的功能还没有
> 实现。`Receiver`、`Dispatcher`、`Parser` 和 `Sink` 都还不存在于代码中，
> `examples/protocols` 中的对象目前不能直接部署。

`sdk` 是 Parser 开发者使用的独立 Go module，定义 Parser 发布到输出 topic 的记录契约。
契约只是一组 JSON 字段，Parser 可以用任何语言实现。平台与 Parser 之间只有两种交互：
一条按行交换 JSON 的注册连接，和承载设备字节的 TCP 连接。

## Parser 的职责

一个 Parser 进程里有两个角色，必须一起提供：

- **Detector**：回答核心进程的询问，「这帧是不是我的」。
- **Codec**：接收设备连接，按自己的协议分帧和解码，把结构化记录发布到输出 topic。

Parser 属于一个 `Protocol`。Protocol 之间的区分由平台完成（Dispatcher 按 `Protocol` 对象中的
规则匹配）；Protocol **内部**有几个 Parser 时，由它们的 Detector 决定谁来处理。所以交给
Detector 的帧一定属于这个 Protocol 的帧头家族，Detector 只需要判断「是不是我的变体」。

```text
设备 → Receiver → Dispatcher（选定 Protocol）→ 核心进程 ──detect──> Detector
                                                       │
                                                       └──设备连接──> Codec → 输出 topic → Sink
```

## 注册

Parser 启动后，连接环境变量 `AXIS_CORE_ADDRESS` 指定的地址（所属 Protocol 的核心进程），
发送一行 JSON，然后**保持这条连接不断开**：

```json
{"type":"register","parser":"nwjc","namespace":"sensors","priority":100,"codecPort":9000}
```

| 字段 | 取值来源 |
|---|---|
| `parser` | `AXIS_PARSER_NAME` |
| `namespace` | `AXIS_NAMESPACE`。必须与所属 Protocol 的命名空间相同，否则核心进程拒绝注册并关闭连接 |
| `priority` | `AXIS_PARSER_PRIORITY` |
| `codecPort` | `AXIS_PORT` |

这条连接的生命周期就是 Parser 的注册状态。连接断开，核心进程就认为 Parser 已下线，不再把
连接交给它。Parser 发现连接断开必须立即重连并重新发送 register。

Go 实现可以直接使用 `sdk/parser` 里的 `Registration`，它封装了按行读写 JSON 的细节，其他语言按上面的格式自行实现即可：

```go
connection, err := net.Dial("tcp", os.Getenv("AXIS_CORE_ADDRESS"))
// ...
registration := parser.NewRegistration(connection)
err = registration.SendRegister(parser.RegisterMessage{
    Parser:    os.Getenv("AXIS_PARSER_NAME"),
    Namespace: os.Getenv("AXIS_NAMESPACE"),
    Priority:  priority, // 来自 AXIS_PARSER_PRIORITY
    CodecPort: codecPort, // 来自 AXIS_PORT
})
for {
    detect, err := registration.ReadDetect()
    if err != nil {
        break // 连接断开：重连并重新注册
    }
    _ = registration.WriteResult(parser.DetectResultMessage{ID: detect.ID, Claim: mine(detect)})
}
```

## Detector

核心进程为每条设备连接生成一个 detect 请求，通过注册连接发给这个 Protocol 下所有已注册的
Parser：

```json
{"type":"detect","id":"c0a80102-0001","fields":{"startMark":"7e7e","centerAddress":"01","stationAddress":"0012345678","password":"0000","functionCode":"32","bodyLength":"001A","bodyStartMark":"02"},"frame":"7e7e010012345678000032003f02..."}
```

| 字段 | 含义 |
|---|---|
| `id` | 请求 ID，应答时原样带回 |
| `fields` | 按 `Protocol.spec.header` 预解析出的字段，键是字段名，值已按声明的编码转成字符串 |
| `frame` | 连接开头最多 `Protocol.spec.detector.maxFrameBytes` 字节（默认 64）的 Base64 |

Parser 通过同一条连接应答：

```json
{"type":"detectResult","id":"c0a80102-0001","claim":true}
```

- `claim` 为 `true` 表示认领，`false` 表示不认领。
- 在 `Protocol.spec.detector.timeout`（默认 200ms）内没有应答，视为不认领。
- 多个 Parser 都认领时，核心进程选 `priority` 数值最小的；相同时按名称排序。
- 没有任何 Parser 认领时，连接以 `NoParser` 进入死信。

Detector 应当尽快应答。站点清单之类的配置要在启动时加载到内存，不要在 Detector 里查询远程服务。

消息按行分隔：每个 JSON 对象占一行，以 `\n` 结尾，UTF-8 编码。

## 输入

Codec 监听环境变量 `AXIS_PORT` 指定的端口，收到的始终是 TCP 连接。连接上的内容格式
由环境变量 `AXIS_INPUT_FRAMING` 决定：

| `AXIS_INPUT_FRAMING` | 来自 | 输入内容 | Parser 要做的事 |
|---|---|---|---|
| `stream` | `transport: TCP` 的 Receiver | 设备的字节流，内容不变、顺序不变 | 自行分帧 |
| `lengthPrefix` | `transport: UDP` 的 Receiver | 连续的数据报帧，每帧带长度前缀 | 读取长度前缀，取出数据报 |

Parser **必须**读取 `AXIS_INPUT_FRAMING`，不能把它写死在镜像里。同一个 Parser 镜像可以
服务 TCP 或 UDP 的 `Protocol`，两种情况下收到的内容格式不同。Operator 按所属
`Protocol` 的 `transport` 注入这个变量，并保证 Receiver 的 `transport` 与它一致，所以
同一条连接上只会出现一种格式。

### stream（TCP）

输入就是设备发来的字节流。平台不改写、不切分这些字节，也不在流中插入任何元数据。
核心进程在移交之前会**查看**（peek）帧头，但不消费，所以 Codec 读到的第一个字节仍然是
设备发出的第一个字节。Parser 按协议规则判断帧边界，并处理半帧、粘包和超长帧。

Parser 写回连接的字节会沿原路径原样转发给设备。需要应答帧的协议（例如 SL651）
依赖这一点。

同一个 Protocol 下的每个 Codec 都必须能处理没有数据要素的帧（例如心跳）并写回应答。
Detector 不一定能从这类帧判断出变体，所以它们可能被交给同一个 Protocol 下的任何一个 Codec。

### lengthPrefix（UDP）

数据报是自包含的，所以平台给每个数据报加上长度前缀，再通过 TCP 交给 Parser。
Parser 不需要打开 UDP socket。核心进程对每个数据报单独询问 Detector，所以同一条
连接上相邻的数据报可能属于不同的 Parser。

每帧的格式：

```text
帧 = 长度（4 字节，大端序） + 数据报（长度所指定的字节数）
```

长度是数据报的字节数，不包括长度字段本身。数据报的内容与设备发出的一致。一条连接上
可以连续到达多个数据报帧。

## 输出

Parser 把每条解析结果作为一个 JSON 对象，发布到 `AXIS_OUTPUT_SUBJECT` 指定的
subject。JetStream 消息体就是 `sdk/parser` 中 `Message` 类型的 JSON，不加信封，也不加
其他字段。

### Message

| 字段 | JSON 键 | JSON 类型 | 是否出现在 JSON 中 | 说明 |
|---|---|---|---|---|
| `MessageID` | `messageId` | string | 可选 | 来源帧的标识 |
| `Protocol` | `protocol` | string | 必填 | 所属 Protocol 的名称 |
| `Parser` | `parser` | string | 必填 | 产出这条记录的 Parser 的名称 |
| `DeviceCode` | `deviceCode` | string | 可选 | 协议层的站址或设备地址 |
| `FunctionCode` | `functionCode` | string | 可选 | 协议报文类型，不做语义映射 |
| `ReportTime` | `reportTime` | 时间字符串 | 始终出现 | 设备发出该帧的时间 |
| `ObservedTime` | `observedTime` | 时间字符串 | 始终出现 | 观测值对应的时间 |
| `ParserVersion` | `parserVersion` | string | 可选 | Parser 实现和解码规则的版本 |
| `Observations` | `observations` | 数组 | 可选 | 每个解码出的协议要素一条记录 |

### Observation

`Observations` 数组的每个元素是一个 `Observation`。

| 字段 | JSON 键 | JSON 类型 | 是否出现在 JSON 中 | 说明 |
|---|---|---|---|---|
| `ElementCode` | `elementCode` | string | 必填 | 协议原始要素标识 |
| `RawValue` | `rawValue` | string | 三选一 | 帧中携带的编码值 |
| `Value` | `value` | string | 三选一 | 处理位宽和小数位之后的解码值 |
| `DecimalPlaces` | `decimalPlaces` | number | 可选 | 协议定义的小数位 |
| `RawSegment` | `rawSegment` | string | 三选一 | 完整的要素编码段，用于审计和重放 |
| `Quality` | `quality` | string | 可选 | 区分已解码的值与仅有原始值或无效的输出 |

「是否出现在 JSON 中」一列说明的是 `sdk/parser` 的 Go 类型如何序列化，以及平台校验
哪些内容：

- 值为空的可选字段不会出现在 JSON 中。
- `protocol`、`reportTime` 和 `observedTime` 始终出现在 JSON 中，因为这三个字段没有
  `omitempty`。
- `Validate` 只检查 `Protocol`、`Parser` 和下面两条 `Observation` 规则，不检查两个时间字段。

### Parser 必须遵守的规则

平台的校验比契约宽松，下面几条需要 Parser 自己保证：

- `protocol` 必须填写 `AXIS_PROTOCOL_NAME` 的值，即所属 `Protocol` 对象的名称。
- `parser` 必须填写 `AXIS_PARSER_NAME` 的值，即这个 Parser 对象的名称。同一个 Protocol
  下的几个 Parser 靠它区分。
- Parser 必须为 `reportTime` 和 `observedTime` 填写有效的时间。平台不校验它们，但零值
  时间（`0001-01-01T00:00:00Z`）表示 Parser 没有填写，属于 Parser 的实现错误。
- `observations` 可以为空或省略，表示该帧没有解码出任何要素，例如心跳帧或纯应答帧。
  这类记录仍然要发布，下游把它当作合法记录。
- 每个出现在 JSON 中的 `observation` 必须有 `elementCode`，并且在 `rawValue`、`value` 和
  `rawSegment` 中至少填写一个。`Validate` 会检查这两条。

### 示例

```json
{
  "messageId": "frame-1",
  "protocol": "sl651",
  "parser": "standard",
  "deviceCode": "0011111112",
  "functionCode": "30",
  "reportTime": "2020-03-21T15:30:57Z",
  "observedTime": "2020-03-21T15:30:00Z",
  "parserVersion": "standard.v1",
  "observations": [
    {
      "elementCode": "39",
      "rawValue": "00009836",
      "value": "98.36",
      "decimalPlaces": 2,
      "rawSegment": "392200009836",
      "quality": "decoded"
    }
  ]
}
```

时间字段是 RFC 3339 格式的字符串。

### 补充约定

- 契约中没有业务字段名，也没有语义单位。把要素码 `39` 映射为 `water_level`、目标列
  和单位，由下游 mapping 配置完成，不应放进 Parser。
- 协议帧自带唯一标识时，Parser 应把它填入 `messageId`。没有唯一标识时可以留空；这样
  的记录无法按 `messageId` 去重。
- `Value` 保持为字符串，Parser 不做数值类型转换。
- `RawValue`、`Value`、`DecimalPlaces` 和 `RawSegment` 保留原始值和协议解码结果。
- `Quality` 的取值由 Parser 和下游约定，契约没有规定枚举。示例中的 `decoded`
  取自 `sdk/parser` 的测试。
- 时间越界、值域异常等情况通过 `Quality` 表达，不作为 error 返回。

## 环境变量

Operator 为每个 Parser Pod 注入下列环境变量。Parser 不需要读取 `Protocol` 或 `Parser`
对象，也不需要自己决定端口或 subject。

| 变量 | 内容 |
|---|---|
| `AXIS_CORE_ADDRESS` | 所属 Protocol 核心进程的地址，Parser 向它注册 |
| `AXIS_PARSER_NAME` | Parser 对象的名称，用于注册和填写 `Message.Parser` |
| `AXIS_PARSER_PRIORITY` | Parser 的优先级，注册时上报 |
| `AXIS_PORT` | Codec 的监听端口。Operator 分配 `9000` |
| `AXIS_INPUT_FRAMING` | 输入内容的格式：`stream` 或 `lengthPrefix`，见「输入」 |
| `AXIS_NATS_URL` | NATS 的连接地址 |
| `AXIS_NATS_USER` | NATS 的用户名，来自 Secret |
| `AXIS_NATS_PASSWORD` | NATS 的密码，来自 Secret |
| `AXIS_PROTOCOL_NAME` | 所属 `Protocol` 对象的名称，用于填写 `Message.Protocol` |
| `AXIS_NAMESPACE` | Parser 对象的命名空间，注册时上报 |
| `AXIS_OUTPUT_SUBJECT` | Parser 发布记录的 subject |

`Parser` 对象没有设置 `outputTopic` 时，`AXIS_OUTPUT_SUBJECT` 为
`axis.<namespace>.<protocol>.<parser>`。

NATS 凭据以环境变量的形式传递：Operator 用 `valueFrom.secretKeyRef` 引用一个 Secret，
把凭据填入 `AXIS_NATS_USER` 和 `AXIS_NATS_PASSWORD`，凭据的值不会写进 `Parser` 对象。
这样任何语言实现的 Parser 都只需要读取环境变量。

这些变量的值对能读取 Pod spec 的人可见，这是 Kubernetes 中用环境变量引用 Secret 的
常见行为。Parser 不要把凭据写进镜像或日志。

Parser 只向 `AXIS_OUTPUT_SUBJECT` 发布记录。

## 投递保证

平台不保证连接的连续性：Parser 重启或滚动更新时，正在处理的连接会中断，平台不会重放
这条连接，设备需要重新连接。

记录的发布是至少一次：

- Parser 必须在退出前把已经解析出的记录全部发布出去，否则这些记录会丢失。
- 重启之后，同一条记录可能被发布两次。Parser 填写了 `messageId` 时，JetStream 在去重
  窗口内去除重复；`messageId` 为空的记录无法去重，所以协议帧带有唯一标识时 Parser
  应当填写。

## Parser 不应做的事

- **在 Detector 里识别其他 Protocol。** Protocol 之间的区分由平台完成。交给 Detector 的帧
  一定属于这个 Protocol 的帧头家族，Detector 只需要判断是不是自己的变体。
- **写入数据库。** 存储由 Sink 负责。Parser 只发布到自己的输出 topic。
- **假定输入总是字节流。** 输入可能是带长度前缀的数据报帧，格式由 `AXIS_INPUT_FRAMING`
  给出。流中没有平台附加的元数据，设备地址要从协议帧中读取，并填入 `DeviceCode`。

## 生命周期

Operator 为 Parser Pod 设置 60 秒的终止宽限期。

1. Pod 被终止时，容器的主进程收到 `SIGTERM`。
2. Parser **先断开注册连接**。核心进程随即把它从注册表移除，不再送来新的设备连接。
3. 停止接受新的 Codec 连接，处理完已经收到的数据，发布已解析的记录，然后退出。
4. 以上步骤必须在 60 秒内完成。宽限期结束后 Parser 会被强制结束，还没发布的记录
   会丢失。

Parser 必须直接作为容器的主进程运行，或者把 `SIGTERM` 转发给它，否则 Parser 收不到
终止信号。
