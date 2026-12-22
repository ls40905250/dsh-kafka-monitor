# dsh-kafka-monitor

Kafka 运维监控插件，用于 [DSH](https://harness-deepseek.org/)（DeepSeek Harness）。

**严格只读**：只查看，不执行任何创建 / 删除 / 修改 / 发送消息的操作；消息预览不提交消费位点，不影响真实消费组。

兼容 DSH `0.2.2-rc.5` 与 `0.3.0-rc.x`。

## 功能

在 DSH 设置界面左侧新增「Kafka 监控」菜单，可填写 Broker 地址（IP:端口，支持多个）、clientId、超时、预览条数，保存后即时生效，无需改 `cordis.yml`。

提供三个工具（由模型按需调用）：

| 工具名 | 作用 |
|---|---|
| `kafka_group_lag` | 查看消费组消费进度与消息堆积（lag）；查不到时返回真实存在的消费组列表 |
| `kafka_topic_watermark` | 查看 topic 列表、分区数、高低水位、消息量、副本 / ISR |
| `kafka_message_preview` | 有界预览 topic 最新消息（分区 / 位点 / key / value / 时间戳），只读、不提交位点 |

## 技术栈

- 纯 JS（ESM），无需编译；cordis bundle + patch 机制。
- 依赖 `kafkajs@2.2.4`（纯 JS，无原生模块），通过 `bundledDependencies` 内嵌，离线可装。
- peer 由 DSH 宿主提供：`@deepseek-ai/dsh-tools`、`@deepseek-ai/schemastery`。
- 配置用 schemastery 的 `z.object().volatile()`，规避 `additionalProperties` 的 JSON Schema 报错。

## 安装

### 方式一：从源码打包（需要 Node.js + npm）

```bash
git clone <本仓库地址>
cd dsh-kafka-monitor
# 准备内嵌依赖
mkdir -p node_modules
npm pack kafkajs@2.2.4 --pack-destination /tmp   # 或 npm i kafkajs@2.2.4 --no-save
npm pack
# 生成 <包名>-1.0.0.tgz，其中已内嵌 kafkajs
```

生成的 tgz 在 DSH 里安装：设置 → 插件 → 添加插件 → 填 tgz 绝对路径；或命令行：

```bash
# DSH 0.3.0
dsh plugin --profile desktop add ./<包名>-1.0.0.tgz --config.minimum-release-age=0 --trust-lockfile
# DSH 0.2.2
dsh plugin --profile desktop add ./<包名>-1.0.0.tgz
```

装完**完整重启 DSH**，再进设置 →「Kafka 监控」填写真实 Broker 地址并保存。

### 方式二：发布到私有 npm 仓库

```bash
npm publish <包名>-1.0.0.tgz --registry=<你的仓库地址> --access public --tag latest
```

> 注意：网页上传通常不会登记自定义 `dsh.bundle` 元数据，请用 `npm publish` 发布插件本体。

## 配置说明

Broker 初始值默认为 `10.0.0.1:9092`（占位），安装后请在设置面板改成真实地址。源码中的默认值位于 `index.js` 的 `DEFAULT_BROKERS` 常量。

## 只读边界

本插件**不会**做以下操作：删除 topic、重置位点、修改配置、发送消息。如果你要求这类操作，模型只会给出对应的 `kafka-topics.sh` / `kafka-consumer-groups.sh` 命令和参数供人工执行，不会真正执行。这条约束已写进三个工具的描述里。

## 已知限制

- Kafka 按内容检索本质上只能"扫描 + 过滤"；消息预览只读末尾有界的一段，不提供按内容全局搜索。
- 已被 Kafka 按保留策略清理的消息无法找回。

## License

MIT
