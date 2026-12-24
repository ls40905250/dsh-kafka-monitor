/**
 * Kafka 运维监控 — Client half: the settings section.
 *
 * The Host half (index.js) owns the live config and exposes it over
 * /dsh-kafka-monitor/{state,set}. This page reads/writes through that channel,
 * so what it shows is exactly what the monitoring tools will use.
 *
 * Registered as a Settings section beside 通用设置 / 模型 / 压缩管控, which is
 * the reliable home for a bundle-owned configuration panel.
 */

window.__ModuleLoader__.load({
  id: '@local/dsh-kafka-monitor',
  factory(require) {
    const React = require('react')
    const h = React.createElement

    const NS = 'dsh-kafka-monitor'
    const ROUTE_PREFIX = '/dsh-kafka-monitor'
    const SECTION_ID = 'dsh-kafka-monitor'

    const zh = {
      'nav': 'Kafka 监控',
      'heading': 'Kafka 连接配置',
      'intro': '监控工具（消费组 lag、Topic 水位、消息预览）通过 instance 参数选择集群。保存后立即生效，无需重启 DSH。',
      'title.instances': 'Kafka 集群实例',
      'desc.instances': '每个实例是一个独立的 Kafka 集群。第一列是实例名（对话里用 instance 参数指定），第二列填 broker 地址；同一集群多个 broker 用逗号分隔。',
      'col.name': '实例名',
      'col.brokers': 'Broker 地址',
      'placeholder.name': '如 prod / test',
      'placeholder.brokers': '10.0.0.1:9092',
      'action.addInstance': '+ 添加集群实例',
      'action.delInstance': '删除',
      'title.clientId': '客户端 ID',
      'desc.clientId': '连接 Kafka 时使用的 clientId。',
      'title.timeout': '请求超时（毫秒）',
      'desc.timeout': '连接与消息预览的等待上限，1000–120000。',
      'title.previewLimit': '预览默认条数',
      'desc.previewLimit': '消息预览未指定 limit 时使用的条数，1–1000。',
      'title.previewMax': '预览上限',
      'desc.previewMax': '消息预览一次最多返回的条数，防止拉爆，1–1000。',
      'group.conn': '连接',
      'group.preview': '消息预览',
      'action.save': '保存',
      'action.saveIdle': '已保存',
      'action.revert': '撤销',
      'action.refresh': '刷新',
      'state.pending': '有未保存的修改。点「保存」后写入并生效。',
      'state.saving': '保存中…',
      'state.saved': '已保存',
      'error.load': '读取失败：{error}',
      'error.save': '保存失败：{error}',
      'loading': '读取中…',
    }
    const en = {
      'nav': 'Kafka Monitor',
      'heading': 'Kafka connection',
      'intro': 'The monitoring tools (group lag, topic watermark, message preview) select a cluster via the instance parameter. Changes apply immediately after Save, no DSH restart needed.',
      'title.instances': 'Kafka cluster instances',
      'desc.instances': 'Each row is an independent Kafka cluster. Column 1 is the instance name (used as the instance parameter in chat), column 2 is the broker address; separate multiple brokers of one cluster with commas.',
      'col.name': 'Instance name',
      'col.brokers': 'Broker addresses',
      'placeholder.name': 'e.g. prod / test',
      'placeholder.brokers': '10.0.0.1:9092',
      'action.addInstance': '+ Add cluster instance',
      'action.delInstance': 'Remove',
      'title.clientId': 'Client ID',
      'desc.clientId': 'clientId used when connecting to Kafka.',
      'title.timeout': 'Request timeout (ms)',
      'desc.timeout': 'Upper bound for connect and preview waits, 1000–120000.',
      'title.previewLimit': 'Preview default',
      'desc.previewLimit': 'Number of messages when preview limit is omitted, 1–1000.',
      'title.previewMax': 'Preview cap',
      'desc.previewMax': 'Maximum messages returned by one preview, prevents overload, 1–1000.',
      'group.conn': 'Connection',
      'group.preview': 'Message preview',
      'action.save': 'Save',
      'action.saveIdle': 'Saved',
      'action.revert': 'Revert',
      'action.refresh': 'Refresh',
      'state.pending': 'Unsaved changes. Press Save to write and apply.',
      'state.saving': 'Saving…',
      'state.saved': 'Saved',
      'error.load': 'Read failed: {error}',
      'error.save': 'Save failed: {error}',
      'loading': 'Loading…',
    }

    function format(template, values) {
      return String(template).replace(/\{(\w+)\}/g, (whole, key) => (
        values !== undefined && Object.prototype.hasOwnProperty.call(values, key)
          ? String(values[key])
          : whole
      ))
    }

    function parseRows(list) {
      if (!Array.isArray(list) || !list.length) return [{ name: '', brokers: '' }]
      return list.map((item) => {
        // Host 端 /state 返回的是已解析对象 { name, brokers }，不能 String() 成 [object Object]
        if (item && typeof item === 'object') {
          const brokers = Array.isArray(item.brokers)
            ? item.brokers.map(String).join(',')
            : String(item.brokers ?? '').trim()
          return { name: String(item.name ?? '').trim(), brokers }
        }
        const text = String(item ?? '').trim()
        const eq = text.indexOf('=')
        return eq > 0
          ? { name: text.slice(0, eq).trim(), brokers: text.slice(eq + 1).trim() }
          : { name: text, brokers: text }
      })
    }

    function serializeRows(rows) {
      return rows
        .map((r) => ({
          name: String(r?.name ?? '').trim(),
          brokers: String(r?.brokers ?? '').trim(),
        }))
        .filter((r) => r.name && r.brokers)
        .map((r) => `${r.name}=${r.brokers}`)
    }

    async function call(action, body) {
      const response = await fetch(`${ROUTE_PREFIX}/${action}`, {
        method: body === undefined ? 'GET' : 'POST',
        headers: body === undefined
          ? { accept: 'application/json' }
          : { accept: 'application/json', 'content-type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
      })
      let payload
      try { payload = await response.json() } catch { throw new Error(`HTTP ${response.status}`) }
      if (payload?.ok !== true) throw new Error(String(payload?.error ?? `HTTP ${response.status}`))
      return payload
    }

    function useTranslator(localeService) {
      const usable = localeService
        && typeof localeService.bind === 'function'
        && typeof localeService.getSnapshot === 'function'
        && typeof localeService.subscribe === 'function'
      const snapshot = React.useSyncExternalStore(
        (listener) => (usable ? localeService.subscribe(listener) : () => {}),
        () => (usable ? localeService.getSnapshot() : null),
        () => (usable ? localeService.getSnapshot() : null),
      )
      const language = snapshot?.active
      return React.useMemo(() => {
        const dict = String(language ?? '').toLowerCase().startsWith('zh') ? zh : en
        if (usable) {
          const bound = localeService.bind(NS)
          return (key, values) => format(bound(key) || dict[key] || key, values)
        }
        return (key, values) => format(dict[key] || key, values)
      }, [usable, localeService, language])
    }

    const CSS = `
.km-page { display:flex; flex-direction:column; gap:18px; padding:4px 2px 24px; font-size:13px;
  color:var(--dsw-alias-label-primary); max-width:720px; }
.km-title { font-size:15px; font-weight:600; margin:0; }
.km-intro, .km-desc { color:var(--dsw-alias-label-secondary); font-size:12px; line-height:1.6; margin:0; }
.km-errorslot { color:var(--dsw-alias-state-error-primary); font-size:12px; }
.km-card { border:1px solid var(--dsw-alias-border-l1); border-radius:10px;
  background:var(--dsw-alias-bg-layer-1); padding:14px 16px; display:flex; flex-direction:column; gap:14px; }
.km-group-title { font-weight:600; font-size:12px; color:var(--dsw-alias-label-secondary);
  text-transform:uppercase; letter-spacing:.04em; }
.km-field { display:flex; flex-direction:column; gap:6px; }
.km-label { font-weight:600; }
.km-input, .km-num { padding:6px 9px; border-radius:6px; font-size:13px;
  border:1px solid var(--dsw-alias-border-l2); background:var(--dsw-alias-bg-layer-2);
  color:var(--dsw-alias-label-primary); width:100%; box-sizing:border-box; }
.km-num { width:150px; }
.km-instance-row { display:flex; gap:8px; align-items:center; }
.km-instance-row .km-name { flex:0 0 140px; }
.km-instance-row .km-brokers { flex:1; }
.km-col-head { display:flex; gap:8px; font-size:12px; color:var(--dsw-alias-label-secondary); }
.km-col-head .km-name { flex:0 0 140px; }
.km-col-head .km-brokers { flex:1; }
.km-btn { padding:6px 14px; border-radius:6px; cursor:pointer; font-size:12px;
  border:1px solid var(--dsw-alias-border-l2); background:var(--dsw-alias-bg-layer-2);
  color:var(--dsw-alias-label-primary); }
.km-btn:hover:not(:disabled) { border-color:var(--dsw-alias-brand-primary); }
.km-btn:disabled { opacity:.5; cursor:default; }
.km-btn-primary { background:var(--dsw-alias-brand-primary); border-color:var(--dsw-alias-brand-primary);
  color:var(--dsw-alias-bg-base); font-weight:600; }
.km-actions { display:flex; gap:8px; align-items:center; }
.km-spacer { flex:1; }
.km-pending { color:var(--dsw-alias-state-warn-primary); font-size:12px; margin:0; }
.km-saved { color:var(--dsw-alias-state-success-primary); font-size:12px; }
`

    function KafkaSettingsSection(props) {
      const t = useTranslator(props.localeService)
      const [state, setState] = React.useState(undefined)
      const [error, setError] = React.useState(undefined)
      const [busy, setBusy] = React.useState(false)
      const [pending, setPending] = React.useState({})
      const [saved, setSaved] = React.useState(false)

      const load = React.useCallback(async () => {
        try {
          const next = await call('state')
          setState(next)
          setError(undefined)
        } catch (problem) {
          setError(problem instanceof Error ? problem.message : String(problem))
        }
      }, [])
      React.useEffect(() => { void load() }, [load])

      const dirty = Object.keys(pending).length > 0
      const value = (field) => (
        Object.prototype.hasOwnProperty.call(pending, field)
          ? pending[field]
          : state?.settings?.[field]
      )
      const edit = (field, next) => setPending((cur) => ({ ...cur, [field]: next }))

      const commit = async () => {
        if (!dirty) return
        setBusy(true)
        try {
          const payload = { ...pending }
          delete payload.rows
          const next = await call('set', payload)
          setState(next)
          setPending({})
          setError(undefined)
          setSaved(true)
        } catch (problem) {
          setError(problem instanceof Error ? problem.message : String(problem))
          void load()
        } finally {
          setBusy(false)
        }
      }

      React.useEffect(() => {
        if (!saved) return undefined
        const timer = setTimeout(() => { setSaved(false) }, 1600)
        return () => { clearTimeout(timer) }
      }, [saved])

      const header = h('div', null,
        h('h3', { className: 'km-title' }, t('heading')),
        h('p', { className: 'km-intro' }, t('intro')))

      if (state === undefined) {
        return h('div', { className: 'km-page' }, header,
          h('p', { className: 'km-errorslot' }, error === undefined ? t('loading') : t('error.load', { error })))
      }

      const rows = Array.isArray(pending.rows)
        ? pending.rows
        : parseRows(state?.settings?.instances)
      const setRows = (next) => setPending((cur) => ({
        ...cur,
        rows: next,
        instances: serializeRows(next),
      }))

      const numField = (titleKey, descKey, field) => h('div', { className: 'km-field' },
        h('label', { className: 'km-label', htmlFor: `km-${field}` }, t(titleKey)),
        h('input', {
          id: `km-${field}`, className: 'km-num', type: 'number',
          value: value(field) ?? '', disabled: busy,
          onChange: (e) => edit(field, Number(e.target.value)),
        }),
        h('p', { className: 'km-desc' }, t(descKey)))

      return h('div', { className: 'km-page' },
        header,

        h('div', { className: 'km-card' },
          h('div', { className: 'km-group-title' }, t('group.conn')),

          h('div', { className: 'km-field' },
            h('label', { className: 'km-label' }, t('title.instances')),
            h('div', { className: 'km-col-head' },
              h('span', { className: 'km-name' }, t('col.name')),
              h('span', { className: 'km-brokers' }, t('col.brokers'))),
            ...rows.map((row, index) => h('div', { className: 'km-instance-row', key: index },
              h('input', {
                className: 'km-input km-name', type: 'text', value: row.name, disabled: busy,
                placeholder: t('placeholder.name'),
                onChange: (e) => {
                  const next = rows.slice()
                  next[index] = { ...next[index], name: e.target.value }
                  setRows(next)
                },
              }),
              h('input', {
                className: 'km-input km-brokers', type: 'text', value: row.brokers, disabled: busy,
                placeholder: t('placeholder.brokers'),
                onChange: (e) => {
                  const next = rows.slice()
                  next[index] = { ...next[index], brokers: e.target.value }
                  setRows(next)
                },
              }),
              rows.length > 1
                ? h('button', {
                  type: 'button', className: 'km-btn', disabled: busy,
                  onClick: () => setRows(rows.filter((_, i) => i !== index)),
                }, t('action.delInstance'))
                : null)),
            h('button', {
              type: 'button', className: 'km-btn', disabled: busy,
              onClick: () => setRows([...rows, { name: '', brokers: '' }]),
            }, t('action.addInstance')),
            h('p', { className: 'km-desc' }, t('desc.instances'))),

          h('div', { className: 'km-field' },
            h('label', { className: 'km-label', htmlFor: 'km-clientId' }, t('title.clientId')),
            h('input', {
              id: 'km-clientId', className: 'km-input', type: 'text',
              value: value('clientId') ?? '', disabled: busy,
              onChange: (e) => edit('clientId', e.target.value),
            }),
            h('p', { className: 'km-desc' }, t('desc.clientId'))),

          numField('title.timeout', 'desc.timeout', 'requestTimeout')),

        h('div', { className: 'km-card' },
          h('div', { className: 'km-group-title' }, t('group.preview')),
          numField('title.previewLimit', 'desc.previewLimit', 'messagePreviewLimit'),
          numField('title.previewMax', 'desc.previewMax', 'messagePreviewMax')),

        h('div', { className: 'km-actions' },
          h('button', {
            type: 'button',
            className: dirty ? 'km-btn km-btn-primary' : 'km-btn',
            disabled: busy || !dirty,
            onClick: () => { void commit() },
          }, busy ? t('state.saving') : dirty ? t('action.save') : t('action.saveIdle')),
          h('button', {
            type: 'button', className: 'km-btn', disabled: busy || !dirty,
            onClick: () => setPending({}),
          }, t('action.revert')),
          h('span', { className: 'km-spacer' }),
          saved ? h('span', { className: 'km-saved' }, t('state.saved')) : null,
          h('button', {
            type: 'button', className: 'km-btn', disabled: busy,
            onClick: () => { void load() },
          }, t('action.refresh'))),

        dirty ? h('p', { className: 'km-pending' }, t('state.pending')) : null,
        error === undefined ? null : h('p', { className: 'km-errorslot' }, t('error.save', { error }))
      )
    }

    function SectionIcon(props) {
      const size = typeof props?.size === 'number' ? props.size : 16
      return h('svg', {
        viewBox: '0 0 64 64', width: size, height: size, 'aria-hidden': true,
        style: { display: 'block' },
      },
        h('ellipse', { cx: 32, cy: 16, rx: 22, ry: 8, fill: 'none', stroke: 'currentColor', 'stroke-width': 4 }),
        h('path', { d: 'M10 16 v16 q0 8 22 8 t22 -8 v-16', fill: 'none', stroke: 'currentColor', 'stroke-width': 4 }),
        h('path', { d: 'M10 32 v16 q0 8 22 8 t22 -8 v-16', fill: 'none', stroke: 'currentColor', 'stroke-width': 4, opacity: 0.55 }))
    }

    function apply(ctx) {
      ctx.effect(() => ctx.locale.register(NS, { zh, en }), 'dsh-kafka-monitor: dictionaries')
      ctx.effect(() => {
        const style = document.createElement('style')
        style.dataset.plugin = 'dsh-kafka-monitor'
        style.textContent = CSS
        document.head.appendChild(style)
        return () => { style.remove() }
      }, 'dsh-kafka-monitor: styles')

      const localeService = ctx.get('locale')
      const t = () => {
        const bound = localeService !== undefined && typeof localeService.bind === 'function'
          ? localeService.bind(NS) : undefined
        return (key) => {
          const dict = String(localeService?.getSnapshot?.()?.active ?? '').toLowerCase().startsWith('zh') ? zh : en
          return (bound === undefined ? undefined : bound(key)) || dict[key] || key
        }
      }

      ctx.slots.inject('settings.section', () => ctx.slots.register({
        name: 'settings.section',
        id: SECTION_ID,
        order: 63,
        label: () => t()('nav'),
        locale: NS,
      }, (props) => h(KafkaSettingsSection, { ...props, localeService })))

      ctx.slots.inject('settings.section.icon', () => ctx.slots.register({
        name: 'settings.section.icon',
        id: SECTION_ID,
        order: 63,
      }, SectionIcon))
    }

    return {
      inject: ['slots', 'locale'],
      apply,
    }
  },
})
