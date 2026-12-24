# @local/dsh-kafka-monitor

Kafka 运维监控工具插件，支持**多个独立集群实例**，带设置面板。适用 DSH 0.2.2-rc.5 与 0.3.0-rc.x。

## 提供的工具（严格只读）

| 工具名 | 作用 |
|---|---|
| `kafka_list_instances` | 列出当前配置的全部 Kafka 集群实例（实例名与 broker 地址） |
| `kafka_group_lag` | 查看消费组消费进度与消息堆积（lag），可查单个组或全部组 |
| `kafka_topic_watermark` | 查看 topic 列表、分区数、高低水位、消息量、副本/ISR |
| `kafka_message_preview` | 有界预览 topic 最新消息（分区/位点/key/value/时间戳），只读、不提交位点 |

三个查询工具都接受可选的 `instance` 参数，填**实例名**或 **IP:端口** 均可精确选中某个集群；不填则使用第一行（默认实例）。返回结果带 `instance` 与 `brokers` 字段标明来源；实例名写错时会返回 `availableInstances` 清单。

## 配置（推荐在设置面板操作）

设置 → Kafka 监控：每行一个独立集群，左列实例名（如 `prod`、`test`），右列 broker 地址。同一集群若有多个 broker，用逗号分隔：`prod = 10.0.0.1:9092,10.0.0.2:9092`。

也可在 profile 的 `cordis.yml` / `cordis.patch.yml` 配置：

```yaml
- id: kafka-monitor
  config:
    instances:
      - 'prod = 10.161.118.10:9092'
      - 'test = 10.161.118.6:30904'
    clientId: 'dsh-kafka-monitor'
    requestTimeout: 10000
    messagePreviewLimit: 20
    messagePreviewMax: 100
```

- `instances`：命名集群列表，格式 `实例名=broker1,broker2`。
- `brokers`：旧版平铺字段，仅在 `instances` 未配置或仍是占位时自动迁移——旧数组的**每一行视为一个独立集群**，以地址本身作为实例名。
- `clientId`：客户端标识。
- `requestTimeout`：请求超时毫秒，也作为消息预览的读取窗口。
- `messagePreviewLimit`：预览默认条数。
- `messagePreviewMax`：预览硬上限，防止拉爆。

配置全部为 volatile，保存后立即生效，无需重启 DSH。

## 说明

- 依赖 `kafkajs`（纯 JS，无原生模块），离线包内嵌、Nexus 包作为普通依赖单独上传。
- peer：`@deepseek-ai/dsh-tools`、`@deepseek-ai/schemastery` 由宿主提供。
- 只读监控，不做任何写操作，不修改消费组位点。需要删除/修改时只输出对应命令供人工执行。
