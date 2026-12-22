import z from '@deepseek-ai/schemastery'
import { defineTool } from '@deepseek-ai/dsh-tools'
import { Kafka } from 'kafkajs'

export const name = 'dsh-kafka-monitor'

// 与压缩管控一致：所有服务通过 ctx.inject()/ctx.get() 按需取，inject=[]。
// 工具注册包在 ctx.inject(['tools'], ...) 里，用 child.tools——这样 DSH 不会
// 报 "cannot get property tools without inject"，缺服务的 profile 也能加载。
export const inject = []

/** HTTP 路由前缀（Host 半端），与 client.js 保持一致。 */
const ROUTE_PREFIX = '/dsh-kafka-monitor'
const MAX_BODY_BYTES = 64 * 1024

/** 默认值，也是 cordis.patch.yml 里的初始配置。 */
const DEFAULT_BROKERS = ['10.0.0.1:9092']
const DEFAULT_CLIENT_ID = 'dsh-kafka-monitor'
const DEFAULT_REQUEST_TIMEOUT = 10000
const DEFAULT_PREVIEW_LIMIT = 20
const DEFAULT_PREVIEW_MAX = 100

/**
 * 可编辑配置。全部标 .volatile()：设置面板保存后由 Loader 热更新到运行中的
 * fiber，无需重启；同时 dsh-settings 会把这些字段投影成设置页表单。
 * 用 schemastery 的 z.object（非 Schema.object），避免 JSON Schema 转换时报
 * "schema.additionalProperties must be explicitly true or false"。
 */
export const Config = z.object({
  brokers: z.array(z.string()).default(DEFAULT_BROKERS)
    .description('Kafka broker 地址列表，格式 IP:端口，可填多个。').volatile(),
  clientId: z.string().default(DEFAULT_CLIENT_ID)
    .description('Kafka 客户端 ID。').volatile(),
  requestTimeout: z.number().min(1000).max(120000).step(1000).default(DEFAULT_REQUEST_TIMEOUT)
    .description('请求/预览超时（毫秒）。').volatile(),
  messagePreviewLimit: z.number().min(1).max(1000).step(1).default(DEFAULT_PREVIEW_LIMIT)
    .description('消息预览默认条数。').volatile(),
  messagePreviewMax: z.number().min(1).max(1000).step(1).default(DEFAULT_PREVIEW_MAX)
    .description('消息预览条数上限。').volatile(),
})

const aborted = (exec) => !!(exec && exec.signal && exec.signal.aborted)

// 统一的错误包装：工具失败返回结构化错误，不让宿主崩
const fail = (e) => ({ ok: false, error: String(e && e.message ? e.message : e) })

// render：把规范值转成模型可见的文本块（完整 JSON，模型能读到结构化数据）
const renderJson = (_args, value) => [{ type: 'text', text: JSON.stringify(value, null, 2) }]
const objectSchema = { type: 'object', additionalProperties: true }

// 统一只读声明：写进每个工具描述，让模型明确本插件只读。
// 用户要删除/修改/发送等操作时，模型应只给出命令与参数供人工执行，不得声称已执行。
const READONLY_NOTE =
  ' 【只读约束】本插件仅用于查看，不执行任何创建/删除/修改/发送消息的操作。' +
  '若用户要求删除 topic、重置位点、修改配置或发消息，不要调用工具执行，' +
  '只需给出对应的 kafka-topics.sh / kafka-consumer-groups.sh 命令和参数供人工执行，并说明本插件不做修改。'

/** volatile 引用可能是带 get() 的对象，取其值。 */
function unwrap(value) {
  return value !== null && typeof value === 'object' && typeof value.get === 'function'
    ? value.get()
    : value
}

/** 把当前配置读成一份纯值，工具与面板共用。 */
function readSettings(config) {
  const rawBrokers = unwrap(config?.brokers)
  const brokers = Array.isArray(rawBrokers) && rawBrokers.length
    ? rawBrokers.map(String)
    : DEFAULT_BROKERS.slice()
  const num = (value, fallback, min, max) => {
    const n = Number(unwrap(value))
    return Number.isFinite(n) ? Math.min(max, Math.max(min, n)) : fallback
  }
  return {
    brokers,
    clientId: String(unwrap(config?.clientId) || DEFAULT_CLIENT_ID),
    requestTimeout: num(config?.requestTimeout, DEFAULT_REQUEST_TIMEOUT, 1000, 120000),
    previewLimit: num(config?.messagePreviewLimit, DEFAULT_PREVIEW_LIMIT, 1, 1000),
    previewMax: num(config?.messagePreviewMax, DEFAULT_PREVIEW_MAX, 1, 1000),
  }
}

export function apply(ctx, config) {
  // 每次读取当前配置，设置面板保存后即时生效
  const settings = () => readSettings(config)

  // 通过 ctx.inject 拿 tools 服务：缺该服务的 profile 不会加载失败，
  // 也不会触发 "cannot get property tools without inject"。
  ctx.inject(['tools'], (child) => {
  const tools = child.get('tools')
  if (tools === undefined || typeof tools.register !== 'function') return undefined

  // ---------- 工具 1：消费组 lag ----------
  tools.register(defineTool({
    name: 'kafka_group_lag',
    description:
      '查看 Kafka 消费组的消费进度与消息堆积（lag）。' +
      '当用户问「消费组滞后多少」「消息堆积」「group lag」「某个消费组有没有积压」' +
      '或需要排查消费者是否跟不上生产时调用。' +
      'groupId 不填则列出全部消费组概览；填了则给出该组每个 topic/分区的已提交位点、日志末端与 lag。' +
      'topic 可选，用于只查某个主题。返回结构化 JSON，lag 为 null 表示该分区尚未提交位点。' +
      READONLY_NOTE,
    parameters: {
      groupId: {
        type: 'string',
        description: '要查询的消费组 ID。留空则查询所有消费组的概览。',
      },
      topic: {
        type: 'string',
        description: '可选，只展示该 topic 的分区明细。留空展示该消费组消费的全部 topic。',
      },
    },
    output: { schema: objectSchema, render: renderJson },
    async execute(args, exec) {
      const current = settings()
      const kafka = new Kafka({
        clientId: current.clientId,
        brokers: current.brokers,
        requestTimeout: current.requestTimeout,
        retry: { retries: 1, initialRetryTime: 300 },
      })
      const admin = kafka.admin()
      try {
        await admin.connect()
        const { groups } = await admin.listGroups()
        // kafkajs 2.2.4 的 listTopics() 直接返回字符串数组，不是 { topics }
        const allTopics = await admin.listTopics()
        if (aborted(exec)) return { ok: false, error: 'cancelled' }

        const targets = args.groupId
          ? groups.filter((g) => g.groupId === args.groupId)
          : groups
        if (args.groupId && targets.length === 0) {
          // 只读提示：查不到时把真实存在的消费组列出来，方便改用正确 ID
          return {
            ok: false,
            error: `消费组不存在: ${args.groupId}`,
            availableGroups: groups.map((g) => g.groupId),
            hint: '请从上表选一个真实存在的 groupId 重试；留空则列出全部消费组。',
          }
        }

        const result = []
        for (const g of targets) {
          if (aborted(exec)) break
          // kafkajs 2.2.4 没有 fetchGroupOffsets；正确方法是 fetchOffsets，
          // 返回 [{ topic, partitions: [{ partition, offset, metadata }] }]
          let committedByTopic
          try {
            committedByTopic = await admin.fetchOffsets({
              groupId: g.groupId,
              topics: allTopics,
            })
          } catch (e) {
            result.push({ groupId: g.groupId, error: String(e && e.message ? e.message : e) })
            continue
          }
          const rows = []
          for (const ct of committedByTopic || []) {
            if (args.topic && ct.topic !== args.topic) continue
            for (const p of ct.partitions || []) {
              rows.push({
                topic: ct.topic,
                partition: p.partition,
                committed: Number(p.offset),
                logEnd: null,
                lag: null,
              })
            }
          }

          // 拿每个 topic 的日志末端水位来算 lag
          const topicSet = [...new Set(rows.map((r) => r.topic))]
          const endMap = {}
          for (const t of topicSet) {
            try {
              endMap[t] = await admin.fetchTopicOffsets(t)
            } catch (e) {
              endMap[t] = []
            }
          }
          let totalLag = 0
          for (const r of rows) {
            const end = (endMap[r.topic] || []).find((x) => x.partition === r.partition)
            if (end) {
              r.logEnd = Number(end.offset)
              if (r.committed >= 0) {
                r.lag = Math.max(0, r.logEnd - r.committed)
                totalLag += r.lag
              }
            }
          }
          result.push({
            groupId: g.groupId,
            state: g.state || null,
            members: g.members || null,
            totalLag,
            partitions: rows,
          })
        }
        return { ok: true, groupCount: result.length, groups: result }
      } catch (e) {
        return fail(e)
      } finally {
        try { await admin.disconnect() } catch (e) {}
      }
    },
  }))

  // ---------- 工具 2：Topic 与分区水位 ----------
  tools.register(defineTool({
    name: 'kafka_topic_watermark',
    description:
      '查看 Kafka 的 topic 列表、分区数、副本情况与每个分区的高低水位和消息量。' +
      '当用户问「有哪些 topic」「某个 topic 有几个分区」「分区消息量」「水位」「topic 详情」' +
      '或需要了解主题规模时调用。topic 不填则列出全部主题；填了则展示该主题每个分区的 low/high/消息数。' +
      '返回结构化 JSON。' + READONLY_NOTE,
    parameters: {
      topic: {
        type: 'string',
        description: '可选，指定要查看的 topic 名。留空则列出全部 topic。',
      },
    },
    output: { schema: objectSchema, render: renderJson },
    async execute(args, exec) {
      const current = settings()
      const kafka = new Kafka({
        clientId: current.clientId,
        brokers: current.brokers,
        requestTimeout: current.requestTimeout,
        retry: { retries: 1, initialRetryTime: 300 },
      })
      const admin = kafka.admin()
      try {
        await admin.connect()
        const topics = await admin.listTopics() // kafkajs 直接返回字符串数组
        if (aborted(exec)) return { ok: false, error: 'cancelled' }

        const targets = args.topic ? topics.filter((t) => t === args.topic) : topics
        if (args.topic && targets.length === 0) {
          return { ok: false, error: `topic 不存在: ${args.topic}` }
        }

        // 副本/ISR 信息（拿不到就留空，不影响水位）
        let replicaMap = {}
        try {
          const meta = await admin.fetchTopicMetadata({ topics: targets })
          for (const t of meta.topics || []) {
            replicaMap[t.name] = {}
            for (const p of t.partitions || []) {
              replicaMap[t.name][p.partitionId] = {
                replicas: p.replicas || [],
                isr: p.isr || [],
                leader: p.leader == null ? null : p.leader,
              }
            }
          }
        } catch (e) {}

        const result = []
        for (const t of targets) {
          if (aborted(exec)) break
          const offsets = await admin.fetchTopicOffsets(t)
          const partitions = offsets.map((o) => {
            const low = Number(o.low)
            const high = Number(o.high)
            const rep = (replicaMap[t] || {})[o.partition] || {}
            return {
              partition: o.partition,
              low,
              high,
              messages: Math.max(0, high - low),
              replicas: rep.replicas || null,
              isr: rep.isr || null,
              leader: rep.leader == null ? null : rep.leader,
            }
          })
          result.push({
            topic: t,
            partitionCount: partitions.length,
            totalMessages: partitions.reduce((s, p) => s + p.messages, 0),
            partitions,
          })
        }
        return { ok: true, topicCount: result.length, topics: result }
      } catch (e) {
        return fail(e)
      } finally {
        try { await admin.disconnect() } catch (e) {}
      }
    },
  }))

  // ---------- 工具 3：消息预览（有界） ----------
  tools.register(defineTool({
    name: 'kafka_message_preview',
    description:
      '预览 Kafka topic 里的最新若干条消息（有条数上限，防止拉爆）。' +
      '当用户问「看看 topic 里有什么消息」「抽样几条消息」「消息内容长什么样」' +
      '或需要确认消息格式/内容时调用。' +
      'topic 必填；partition 可选，不填则每个分区各取一部分；limit 为总条数上限，超过配置上限会被截断。' +
      '返回消息的分区、位点、key、value、时间戳，value 为原始字符串。' +
      '注意：这是只读抽样，不会提交消费位点，不影响真实消费组。' + READONLY_NOTE,
    parameters: {
      topic: {
        type: 'string',
        required: true,
        description: '要预览消息的 topic 名。',
      },
      partition: {
        type: 'number',
        description: '可选，只看指定分区。留空则所有分区各取一部分。',
      },
      limit: {
        type: 'number',
        description: `最多返回的消息条数，上限由设置面板的「预览上限」决定。留空用默认条数。`,
      },
    },
    output: { schema: objectSchema, render: renderJson },
    async execute(args, exec) {
      if (!args.topic) return { ok: false, error: 'topic 不能为空' }
      const current = settings()
      const previewLimit = current.previewLimit
      const previewMax = current.previewMax
      let limit = Number(args.limit || previewLimit)
      if (!Number.isFinite(limit) || limit < 1) limit = previewLimit
      const truncatedByConfig = limit > previewMax
      if (truncatedByConfig) limit = previewMax

      const kafka = new Kafka({
        clientId: current.clientId,
        brokers: current.brokers,
        requestTimeout: current.requestTimeout,
        retry: { retries: 1, initialRetryTime: 300 },
      })
      const admin = kafka.admin()
      let offsets
      try {
        await admin.connect()
        const topics = await admin.listTopics() // kafkajs 直接返回字符串数组
        if (!topics.includes(args.topic)) {
          return { ok: false, error: `topic 不存在: ${args.topic}` }
        }
        offsets = await admin.fetchTopicOffsets(args.topic)
      } catch (e) {
        return fail(e)
      } finally {
        try { await admin.disconnect() } catch (e) {}
      }
      if (aborted(exec)) return { ok: false, error: 'cancelled' }

      let parts = offsets
      if (args.partition !== undefined && args.partition !== null) {
        parts = offsets.filter((o) => o.partition === Number(args.partition))
        if (parts.length === 0) {
          return { ok: false, error: `分区不存在: ${args.partition}` }
        }
      }

      // 只读预览：随机 groupId + 不自动提交，绝不污染真实消费组位点。
      // kafkajs 2.2.4 的 consumer 没有 assign()，也没有 'consumer.assign' 事件；
      // 正确做法是在 GROUP_JOIN 事件里用 seek() 定位到末尾位点，再 subscribe()+run()。
      // GROUP_JOIN payload.memberAssignment = { [topic]: [partition, ...] }
      const fromMap = {}
      for (const o of parts) {
        const low = Number(o.low)
        const high = Number(o.high)
        fromMap[o.partition] = Math.max(low, high - limit)
      }
      const consumer = kafka.consumer({
        groupId: `dsh-preview-${Date.now()}-${Math.floor(Math.random() * 1e6)}`,
      })
      const collected = []
      let resolveDone
      const done = new Promise((r) => { resolveDone = r })
      const timeoutMs = current.requestTimeout

      try {
        // 入组后立刻 seek 到「高水位 - limit」，只读末尾一段。
        // 事件名必须是 consumer.events.GROUP_JOIN；payload.memberAssignment
        // 形如 { 'orders': [0, 1] }。
        consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
          const assignment = (payload && payload.memberAssignment) || {}
          for (const [topic, partitions] of Object.entries(assignment)) {
            for (const partition of partitions) {
              const from = fromMap[partition]
              if (from !== undefined) {
                try {
                  consumer.seek({ topic, partition, offset: String(from) })
                } catch (e) {}
              }
            }
          }
        })
        await consumer.connect()
        await consumer.subscribe({ topic: args.topic, fromBeginning: false })
        await consumer.run({
          autoCommit: false,
          eachMessage: async ({ partition, message }) => {
            if (aborted(exec)) { resolveDone(); return }
            if (collected.length >= limit) { resolveDone(); return }
            collected.push({
              partition,
              offset: message.offset,
              key: message.key ? message.key.toString() : null,
              value: message.value ? message.value.toString() : null,
              timestamp: message.timestamp,
            })
            if (collected.length >= limit) resolveDone()
          },
        })
        await Promise.race([
          done,
          new Promise((r) => setTimeout(r, timeoutMs)),
        ])
      } catch (e) {
        return fail(e)
      } finally {
        try { await consumer.disconnect() } catch (e) {}
      }

      return {
        ok: true,
        topic: args.topic,
        returned: collected.length,
        limit,
        truncatedByConfig,
        messages: collected,
      }
    },
  }))
  }) // end ctx.inject(['tools'], ...)

  /* ---- 设置面板的 HTTP 通道（Host 半端） ---- */

  /** 面板读到的当前配置（纯值）。 */
  const panelState = () => ({ ok: true, settings: settings() })

  const routeHandler = async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    const action = url.pathname.slice(ROUTE_PREFIX.length).replace(/^\/+/, '')
    const method = req.method ?? 'GET'
    try {
      if (method === 'GET' && (action === '' || action === 'state')) {
        sendJson(res, 200, panelState())
        return
      }
      if (method !== 'POST') {
        sendJson(res, 405, { ok: false, error: 'method not allowed' })
        return
      }
      if (!isLoopback(req.socket?.remoteAddress)) {
        sendJson(res, 403, { ok: false, error: 'loopback only' })
        return
      }
      const body = await readJsonBody(req)
      if (action === 'set') {
        await persist(ctx, name, body)
        sendJson(res, 200, panelState())
        return
      }
      sendJson(res, 404, { ok: false, error: `unknown action: ${action}` })
    } catch (error) {
      sendJson(res, 400, { ok: false, error: errorText(error) })
    }
  }

  // 等 webServer 就绪再注册；无 Web 的 profile 里这段不会触发，插件照常加载。
  ctx.inject(['webServer'], (child) => {
    const webServer = child.get('webServer')
    if (webServer === undefined || typeof webServer.register !== 'function') return undefined
    return webServer.register({ kind: 'prefix', path: ROUTE_PREFIX, handler: routeHandler })
  })
}

/* ---------------- HTTP / 持久化辅助 ---------------- */

async function readJsonBody(req) {
  const chunks = []
  let total = 0
  for await (const chunk of req) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
    total += buffer.length
    if (total > MAX_BODY_BYTES) throw new Error('request body too large')
    chunks.push(buffer)
  }
  if (total === 0) return {}
  const text = Buffer.concat(chunks).toString('utf8')
  return text.trim() === '' ? {} : JSON.parse(text)
}

function sendJson(res, status, payload) {
  const body = JSON.stringify(payload)
  res.statusCode = status
  res.setHeader('content-type', 'application/json; charset=utf-8')
  res.setHeader('cache-control', 'no-store')
  res.setHeader('content-length', Buffer.byteLength(body))
  res.end(body)
}

function isLoopback(address) {
  if (typeof address !== 'string') return false
  return address === '127.0.0.1' || address === '::1' || address === '::ffff:127.0.0.1'
}

function errorText(error) {
  return String(error && error.message ? error.message : error)
}

/** 把面板写回的配置通过 configEditor 落到 profile，行为等同设置页编辑。 */
async function persist(ctx, pluginName, patch) {
  const editor = ctx.get('configEditor')
  if (editor === undefined || typeof editor.edit !== 'function') {
    throw new Error('configuration cannot be saved in this profile')
  }
  const entry = ctx.fiber?.entry
    ?? (typeof editor.entries === 'function'
      ? editor.entries().find((row) => row?.options?.name === pluginName)
      : undefined)
  if (entry === undefined) throw new Error('this plugin row is not editable in the current profile')

  await editor.edit(entry, (current) => {
    const next = { ...current }
    if (Array.isArray(patch?.brokers)) {
      const list = patch.brokers.map(String).filter((s) => s.trim() !== '')
      if (list.length) next.brokers = list
    }
    if (typeof patch?.clientId === 'string' && patch.clientId.trim()) {
      next.clientId = patch.clientId.trim()
    }
    const num = (value, min, max) => {
      const n = Number(value)
      return Number.isFinite(n) ? Math.min(max, Math.max(min, n)) : undefined
    }
    const timeout = num(patch?.requestTimeout, 1000, 120000)
    if (timeout !== undefined) next.requestTimeout = timeout
    const limit = num(patch?.messagePreviewLimit, 1, 1000)
    if (limit !== undefined) next.messagePreviewLimit = limit
    const max = num(patch?.messagePreviewMax, 1, 1000)
    if (max !== undefined) next.messagePreviewMax = max
    return next
  })
}
