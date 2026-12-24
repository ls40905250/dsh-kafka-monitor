# dsh-kafka-monitor

Kafka 运维监控插件，支持**多个独立集群实例**，用于 [DSH](https://harness-deepseek.org/)（DeepSeek Harness）。

**严格只读**：只查看，不执行任何创建 / 删除 / 修改 / 发送消息的操作；消息预览不提交消费位点，不影响真实消费组。

兼容 DSH `0.2.2-rc.5` 与 `0.3.0-rc.x`。

## 功能

在 DSH 设置界面左侧新增「Kafka 监控」菜单，按「实例名 + Broker 地址」配置多个独立 Kafka 集群，保存后即时生效。

| 工具名 | 作用 |
|---|---|
| `kafka_list_instances` | 列出当前配置的全部集群实例（实例名与 broker 地址） |
| `kafka_group_lag` | 查看消费组消费进度与消息堆积（lag） |
| `kafka_topic_watermark` | 查看 topic 列表、分区数、高低水位、消息量、副本 / ISR |
| `kafka_message_preview` | 有界预览 topic 最新消息，只读、不提交位点 |

三个查询工具均支持 `instance` 参数（填实例名或 IP:端口均可），返回结果带 `instance` / `brokers` 来源字段；旧版 `brokers` 配置会自动按「每行一个独立集群」迁移。

## 技术栈

- 纯 JS（ESM），无需编译；cordis bundle + patch 机制。
- 依赖 `kafkajs@2.2.4`（纯 JS，无原生模块），离线包通过 `bundledDependencies` 内嵌。
- peer 由 DSH 宿主提供：`@deepseek-ai/dsh-tools`、`@deepseek-ai/schemastery`。
- 配置用 schemastery 的 `z.object().volatile()`，规避 `additionalProperties` 的 JSON Schema 报错。

## 安装

```bash
# 准备内嵌依赖后打包
mkdir -p node_modules/kafkajs
npm pack
# 生成 local-dsh-kafka-monitor-1.1.0.tgz
```

DSH 0.3.0：
```bash
dsh plugin --profile desktop add ./local-dsh-kafka-monitor-1.1.0.tgz --config.minimum-release-age=0 --trust-lockfile
```
DSH 0.2.2：去掉末尾两个参数。

发布到私有 npm：
```bash
npm publish local-dsh-kafka-monitor-1.1.0.tgz --registry=<你的仓库地址> --access public --tag latest
```
> 网页上传通常不登记自定义 `dsh.bundle` 元数据，请用 `npm publish` 发布插件本体。

## 配置

设置 → Kafka 监控，每行一个独立集群：

| 实例名 | Broker 地址 |
|---|---|
| prod | 10.161.118.10:9092 |
| test | 10.161.118.6:30904 |

同一集群多个 broker 用逗号分隔。对话里用「查 test 集群」或 `instance=10.161.118.6:30904` 指定集群；不填则查第一行。

## 只读边界

本插件**不会**做以下操作：删除 topic、重置位点、修改配置、发送消息。如果你要求这类操作，模型只会给出对应的 `kafka-topics.sh` / `kafka-consumer-groups.sh` 命令和参数供人工执行，不会真正执行。

## License

MIT
