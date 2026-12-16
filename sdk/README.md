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

## 补充约定

- `MessageID` 可以留空，由 Axis Ingress 在接入时生成；Parser 若能从帧头提取
  唯一标识，应优先填入以保证端到端幂等。
- `Observations` 允许为空，表示该帧未解码出任何要素（例如心跳或纯应答帧）。
  下游 sink 应将空观测视为合法记录，而不是解析失败。
- `Validate` 只校验结构完整性，不校验业务合理性；时间越界、值域异常等由
  `Quality` 字段表达，不应作为 error 返回。
