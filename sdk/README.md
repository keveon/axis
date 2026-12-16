# Axis SDK

`sdk` 是协议组件开发者使用的独立 Go module。当前定义 Parser 发布到 Pipeline
output topic 的中性记录契约。

## Parser 契约

`sdk/parser.Message` 只承载协议层事实：

- `ReportTime` 是设备发报时间。
- `ObservedTime` 是观测时间。
- `Observations[].ElementCode` 保留原始要素码。
- `RawValue`、`Value`、`DecimalPlaces` 和 `RawSegment` 保留原始与协议解码结果。
- `Quality` 标识解码状态。

契约不包含业务字段名或语义单位。`39` 映射为 `water_level`、目标列和单位应由
下游 mapping/registry 配置完成，不应进入 Parser。
