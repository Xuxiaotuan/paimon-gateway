<script setup lang="ts">
import { computed, inject, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { routeLocationKey, routerKey } from 'vue-router'
import SqlCodeEditor from '../components/SqlCodeEditor.vue'
import { ApiRequestError } from '../services/http'
import { createMetadataClient, type GridData, type MetadataItem } from '../services/metadata'
import {
  createQueryClient,
  type ExportFormat,
  type QueryIntent,
  type SubmitQuery,
} from '../services/query'
import { useAuthStore } from '../stores/auth'

interface ColumnMeta {
  name: string
  type: string
}

interface SqlTab {
  id: string
  title: string
  sql: string
  snapshot: string
}

interface SqlHistoryItem {
  id: string
  catalog: string
  schema: string
  sql: string
  executedAt: string
}

const IS_TEST = import.meta.env.MODE === 'test'
const TABS_STORAGE_KEY = 'paimon-gateway.sql-tabs.v1'
const HISTORY_STORAGE_KEY = 'paimon-gateway.sql-history.v1'

const auth = useAuthStore()
const route = inject(routeLocationKey, null)
const router = inject(routerKey, null)
const metadata = createMetadataClient(auth.authenticatedFetch)
const queries = createQueryClient(auth.authenticatedFetch, auth.authenticatedFetchAbsolute)
const metadataController = new AbortController()
const editorRef = ref<InstanceType<typeof SqlCodeEditor> | null>(null)

const catalogs = ref<MetadataItem[]>([])
const schemas = ref<MetadataItem[]>([])
const tables = ref<MetadataItem[]>([])
const loadingTables = ref(false)
const expandedTables = ref<Record<string, boolean>>({})
const tableColumns = ref<Record<string, ColumnMeta[]>>({})
const loadingColumns = ref<Record<string, boolean>>({})

const selectedCatalog = ref('')
const selectedSchema = ref('')
const exportFormat = ref<ExportFormat>('CSV')
const metadataError = ref('')
const submitting = ref(false)
const currentStatus = ref('')
const currentQueryId = ref('')
const errorMessage = ref('')
const notice = ref('')
const preview = ref<GridData | null>(null)

// Multi-tab SQL state
function loadInitialTabs(): SqlTab[] {
  if (!IS_TEST) {
    try {
      const raw = localStorage.getItem(TABS_STORAGE_KEY)
      if (raw) {
        const parsed = JSON.parse(raw) as SqlTab[]
        if (Array.isArray(parsed) && parsed.length > 0 && parsed.every((t) => typeof t.id === 'string' && typeof t.sql === 'string')) {
          return parsed
        }
      }
    } catch {
      // ignore storage errors
    }
  }
  return [{ id: 'tab-1', title: '查询 1', sql: '', snapshot: '' }]
}

function loadInitialHistory(): SqlHistoryItem[] {
  if (IS_TEST) return []
  try {
    const raw = localStorage.getItem(HISTORY_STORAGE_KEY)
    if (raw) {
      const parsed = JSON.parse(raw) as SqlHistoryItem[]
      if (Array.isArray(parsed)) return parsed.slice(0, 15)
    }
  } catch {
    // ignore storage errors
  }
  return []
}

const tabs = ref<SqlTab[]>(loadInitialTabs())
const activeTabId = ref<string>(tabs.value[0].id)
const historyItems = ref<SqlHistoryItem[]>(loadInitialHistory())
const historyOpen = ref(false)

const activeTab = computed(() => tabs.value.find((t) => t.id === activeTabId.value) ?? tabs.value[0])
const sql = computed({
  get: () => activeTab.value.sql,
  set: (val: string) => {
    activeTab.value.sql = val
  },
})
const snapshotInput = computed({
  get: () => activeTab.value.snapshot,
  set: (val: string) => {
    activeTab.value.snapshot = val
  },
})

watch(
  tabs,
  (val) => {
    if (IS_TEST) return
    try {
      localStorage.setItem(TABS_STORAGE_KEY, JSON.stringify(val))
    } catch {
      // ignore quota
    }
  },
  { deep: true },
)

function addTab() {
  const nextIndex = tabs.value.length + 1
  const id = `tab-${Date.now()}-${nextIndex}`
  tabs.value.push({ id, title: `查询 ${nextIndex}`, sql: '', snapshot: '' })
  activeTabId.value = id
}

function closeTab(id: string) {
  if (tabs.value.length <= 1) return
  const idx = tabs.value.findIndex((t) => t.id === id)
  if (idx === -1) return
  tabs.value.splice(idx, 1)
  if (activeTabId.value === id) {
    activeTabId.value = tabs.value[Math.max(0, idx - 1)].id
  }
}

function recordHistory(catalog: string, schema: string, querySql: string) {
  if (IS_TEST) return
  const trimmed = querySql.trim()
  if (!trimmed) return
  const filtered = historyItems.value.filter((h) => !(h.catalog === catalog && h.schema === schema && h.sql === trimmed))
  historyItems.value = [
    { id: String(Date.now()), catalog, schema, sql: trimmed, executedAt: new Date().toLocaleTimeString() },
    ...filtered,
  ].slice(0, 12)
  try {
    localStorage.setItem(HISTORY_STORAGE_KEY, JSON.stringify(historyItems.value))
  } catch {
    // ignore quota
  }
}

function applyHistory(item: SqlHistoryItem) {
  sql.value = item.sql
  historyOpen.value = false
}

// Autocomplete schema for CodeMirror 6
const completionSchema = computed<Record<string, string[]>>(() => {
  const map: Record<string, string[]> = {}
  for (const tbl of tables.value) {
    const key = `${selectedCatalog.value}.${selectedSchema.value}.${tbl.name}`
    const cols = tableColumns.value[key] ?? []
    map[tbl.name] = cols.map((c) => c.name)
  }
  return map
})

// Result grid interactive search, sort, and cell inspector
const resultFilter = ref('')
const sortColumnIndex = ref<number | null>(null)
const sortAsc = ref(true)
const inspectedCell = ref<{ column: string; value: string; copied: boolean } | null>(null)

const filteredAndSortedRows = computed(() => {
  if (!preview.value) return []
  const q = resultFilter.value.trim().toLowerCase()
  let rows = preview.value.rows
  if (q) {
    rows = rows.filter((row) => row.some((cell) => cellText(cell).toLowerCase().includes(q)))
  }
  if (sortColumnIndex.value !== null) {
    const col = sortColumnIndex.value
    const dir = sortAsc.value ? 1 : -1
    rows = [...rows].sort((a, b) => {
      const av = a[col]
      const bv = b[col]
      if (av === null || av === undefined) return 1
      if (bv === null || bv === undefined) return -1
      if (typeof av === 'number' && typeof bv === 'number') return (av - bv) * dir
      return cellText(av).localeCompare(cellText(bv), undefined, { numeric: true }) * dir
    })
  }
  return rows
})

function toggleSort(index: number) {
  if (sortColumnIndex.value === index) {
    sortAsc.value = !sortAsc.value
  } else {
    sortColumnIndex.value = index
    sortAsc.value = true
  }
}

function inspectCell(column: string, raw: unknown) {
  const text = cellText(raw)
  let formatted = text
  if ((text.startsWith('{') && text.endsWith('}')) || (text.startsWith('[') && text.endsWith(']'))) {
    try {
      formatted = JSON.stringify(JSON.parse(text), null, 2)
    } catch {
      formatted = text
    }
  }
  inspectedCell.value = { column, value: formatted, copied: false }
}

async function copyInspectedCell() {
  if (!inspectedCell.value) return
  try {
    await navigator.clipboard.writeText(inspectedCell.value.value)
    inspectedCell.value.copied = true
    window.setTimeout(() => {
      if (inspectedCell.value) inspectedCell.value.copied = false
    }, 1500)
  } catch {
    // ignore clipboard restrictions on plain HTTP
  }
}

let schemaController: AbortController | null = null
let tableController: AbortController | null = null
let queryController: AbortController | null = null
let queryGeneration = 0
const pendingObjectUrls = new Map<string, number | null>()

function revokeObjectUrl(objectUrl: string) {
  if (!pendingObjectUrls.has(objectUrl)) return
  const timer = pendingObjectUrls.get(objectUrl)
  if (timer !== null && timer !== undefined) window.clearTimeout(timer)
  pendingObjectUrls.delete(objectUrl)
  URL.revokeObjectURL(objectUrl)
}

function scheduleObjectUrlRevocation(objectUrl: string) {
  if (!pendingObjectUrls.has(objectUrl)) return
  const timer = window.setTimeout(() => revokeObjectUrl(objectUrl), 0)
  pendingObjectUrls.set(objectUrl, timer)
}

function visibleError(error: unknown, fallback: string): string {
  if (error instanceof ApiRequestError) return error.message
  if (error instanceof Error && [
    '预览结果格式无效',
    '任务状态轮询超时',
    '查询提交响应格式无效',
    '任务状态响应格式无效',
    '下载授权响应格式无效',
    '下载地址无效',
  ].includes(error.message)) return error.message
  return fallback
}

async function loadCatalogs() {
  metadataError.value = ''
  try {
    catalogs.value = await metadata.catalogs(metadataController.signal)
  } catch (error) {
    if (!metadataController.signal.aborted) metadataError.value = visibleError(error, 'Catalog 加载失败')
  }
}

async function loadSchemas() {
  schemaController?.abort()
  tableController?.abort()
  schemas.value = []
  tables.value = []
  selectedSchema.value = ''
  if (!selectedCatalog.value) return
  const controller = new AbortController()
  schemaController = controller
  metadataError.value = ''
  try {
    schemas.value = await metadata.schemas(selectedCatalog.value, controller.signal)
  } catch (error) {
    if (!controller.signal.aborted) metadataError.value = visibleError(error, 'Schema 加载失败')
  }
}

async function loadTables() {
  tableController?.abort()
  tables.value = []
  if (!selectedCatalog.value || !selectedSchema.value) return
  const controller = new AbortController()
  tableController = controller
  loadingTables.value = true
  try {
    tables.value = await metadata.tables(selectedCatalog.value, selectedSchema.value, controller.signal)
  } catch {
    if (!controller.signal.aborted) tables.value = []
  } finally {
    if (!controller.signal.aborted) loadingTables.value = false
  }
}

watch(selectedSchema, () => {
  void loadTables()
})

function parseSchemaFields(fieldsText: string): ColumnMeta[] {
  if (!fieldsText.trim()) return []
  const result: ColumnMeta[] = []
  let depth = 0
  let start = 0
  const parts: string[] = []
  for (let i = 0; i < fieldsText.length; i += 1) {
    const ch = fieldsText[i]
    if (ch === '<' || ch === '(') depth += 1
    else if (ch === '>' || ch === ')') depth = Math.max(0, depth - 1)
    else if (ch === ',' && depth === 0) {
      parts.push(fieldsText.slice(start, i).trim())
      start = i + 1
    }
  }
  const tail = fieldsText.slice(start).trim()
  if (tail) parts.push(tail)
  for (const part of parts) {
    const idx = part.indexOf(':')
    if (idx > 0) {
      result.push({ name: part.slice(0, idx).trim(), type: part.slice(idx + 1).trim() })
    }
  }
  return result
}

async function toggleTableColumns(tableName: string) {
  const key = `${selectedCatalog.value}.${selectedSchema.value}.${tableName}`
  const next = !expandedTables.value[key]
  expandedTables.value = { ...expandedTables.value, [key]: next }
  if (!next || tableColumns.value[key] || loadingColumns.value[key]) return
  loadingColumns.value = { ...loadingColumns.value, [key]: true }
  try {
    const res = await metadata.pollRuntime(
      selectedCatalog.value,
      selectedSchema.value,
      tableName,
      'schemas',
      metadataController.signal,
    )
    const fieldsIdx = res.data.columns.indexOf('fields')
    const latestRow = res.data.rows[0]
    const rawFields = fieldsIdx >= 0 && latestRow ? String(latestRow[fieldsIdx] ?? '') : ''
    tableColumns.value = { ...tableColumns.value, [key]: parseSchemaFields(rawFields) }
  } catch {
    tableColumns.value = { ...tableColumns.value, [key]: [] }
  } finally {
    loadingColumns.value = { ...loadingColumns.value, [key]: false }
  }
}

function insertColumn(colName: string) {
  editorRef.value?.insertText(colName)
}

function useTableTemplate(tableName: string, template: 'select' | 'count') {
  if (template === 'count') {
    sql.value = `SELECT COUNT(*) AS total_rows\nFROM ${tableName}`
  } else {
    sql.value = `SELECT *\nFROM ${tableName}\nLIMIT 100`
  }
}

function openTableInspector(tableName: string) {
  if (!selectedCatalog.value || !selectedSchema.value) return
  void router?.push({
    name: 'metadata',
    query: {
      catalog: selectedCatalog.value,
      schema: selectedSchema.value,
      table: tableName,
    },
  })
}

function cellText(value: unknown): string {
  if (value === null) return 'NULL'
  if (typeof value === 'object') {
    try {
      return JSON.stringify(value)
    } catch {
      return '[无法显示]'
    }
  }
  return String(value)
}

function ensureRunnable(): boolean {
  if (!selectedCatalog.value || !selectedSchema.value || !sql.value.trim()) {
    errorMessage.value = '请选择 Catalog、Schema 并输入 SQL'
    return false
  }
  return true
}

function isCurrent(generation: number, controller: AbortController): boolean {
  return generation === queryGeneration && !controller.signal.aborted
}

async function finishResult(
  request: SubmitQuery,
  queryId: string,
  controller: AbortController,
  active: () => boolean,
) {
  const grant = await queries.grant(queryId, controller.signal)
  if (!active()) return
  if (request.intent === 'PREVIEW') {
    const result = await queries.preview(grant.downloadUrl, controller.signal)
    if (!active()) return
    preview.value = result
    resultFilter.value = ''
    sortColumnIndex.value = null
    inspectedCell.value = null
    notice.value = preview.value.rows.length === 0 ? '查询完成，暂无数据' : '查询完成'
    return
  }

  const response = await queries.download(grant.downloadUrl, controller.signal)
  const blob = await response.blob()
  if (!active()) return
  if (blob.size === 0) throw new Error('导出结果为空')
  const objectUrl = URL.createObjectURL(blob)
  pendingObjectUrls.set(objectUrl, null)
  try {
    const anchor = document.createElement('a')
    anchor.href = objectUrl
    anchor.download = `query-${queryId}.${request.exportFormat.toLowerCase()}`
    anchor.hidden = true
    document.body.appendChild(anchor)
    try {
      anchor.click()
    } finally {
      anchor.remove()
    }
  } finally {
    scheduleObjectUrlRevocation(objectUrl)
  }
  notice.value = '导出文件已开始下载'
}

function generateIdempotencyKey(): string {
  if (typeof globalThis.crypto?.randomUUID === 'function') {
    return globalThis.crypto.randomUUID()
  }
  const bytes = new Uint8Array(16)
  if (typeof globalThis.crypto?.getRandomValues === 'function') {
    globalThis.crypto.getRandomValues(bytes)
  } else {
    for (let i = 0; i < bytes.length; i += 1) {
      bytes[i] = Math.floor(Math.random() * 256)
    }
  }
  bytes[6] = (bytes[6] & 0x0f) | 0x40
  bytes[8] = (bytes[8] & 0x3f) | 0x80
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('')
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

async function run(intent: QueryIntent) {
  if (submitting.value || !ensureRunnable()) return
  submitting.value = true
  queryGeneration += 1
  const generation = queryGeneration
  queryController?.abort()
  const controller = new AbortController()
  queryController = controller
  currentQueryId.value = ''
  currentStatus.value = 'SUBMITTING'
  errorMessage.value = ''
  notice.value = ''
  preview.value = null
  inspectedCell.value = null
  const parsedSnapshot = snapshotInput.value.trim() ? Number(snapshotInput.value.trim()) : undefined
  if (parsedSnapshot !== undefined && (!Number.isInteger(parsedSnapshot) || parsedSnapshot < 1)) {
    errorMessage.value = 'Snapshot ID 必须为正整数'
    submitting.value = false
    return
  }
  const request: SubmitQuery = {
    intent,
    catalog: selectedCatalog.value,
    schema: selectedSchema.value,
    sql: sql.value,
    exportFormat: exportFormat.value,
    ...(parsedSnapshot !== undefined ? { snapshot: parsedSnapshot } : {}),
  }

  recordHistory(request.catalog, request.schema, request.sql)

  try {
    const queryId = await queries.submit(request, generateIdempotencyKey(), controller.signal)
    if (!isCurrent(generation, controller)) return
    currentQueryId.value = queryId
    currentStatus.value = 'SUBMITTED'
    submitting.value = false
    const terminal = await queries.pollStatus(queryId, controller.signal, (status) => {
      if (isCurrent(generation, controller)) currentStatus.value = status.status
    })
    if (!isCurrent(generation, controller)) return
    currentStatus.value = terminal.status
    if (terminal.status !== 'FINISHED') {
      errorMessage.value = terminal.failureCode ?? terminal.status
      return
    }
    await finishResult(request, queryId, controller, () => isCurrent(generation, controller))
  } catch (error) {
    if (isCurrent(generation, controller)) {
      errorMessage.value = visibleError(error, '查询执行失败，请稍后重试')
    }
  } finally {
    if (generation === queryGeneration) submitting.value = false
  }
}

onMounted(async () => {
  await loadCatalogs()
  const qCatalog = typeof route?.query?.catalog === 'string' ? route.query.catalog : ''
  const qSchema = typeof route?.query?.schema === 'string' ? route.query.schema : ''
  const qTable = typeof route?.query?.table === 'string' ? route.query.table : ''
  const qSnapshot = typeof route?.query?.snapshot === 'string' ? route.query.snapshot : ''
  if (qCatalog) {
    selectedCatalog.value = qCatalog
    await loadSchemas()
    if (qSchema) selectedSchema.value = qSchema
  } else if (!IS_TEST && catalogs.value.length > 0) {
    selectedCatalog.value = catalogs.value[0].name
    await loadSchemas()
    if (schemas.value.length > 0) {
      selectedSchema.value = schemas.value[0].name
    }
  }
  if (qTable) {
    sql.value = `SELECT *\nFROM ${qTable}\nLIMIT 100`
  }
  if (qSnapshot) {
    snapshotInput.value = qSnapshot
  }
})
onBeforeUnmount(() => {
  metadataController.abort()
  schemaController?.abort()
  tableController?.abort()
  queryGeneration += 1
  queryController?.abort()
  for (const objectUrl of [...pendingObjectUrls.keys()]) revokeObjectUrl(objectUrl)
})
</script>

<template>
  <section class="workbench-page">
    <header class="compact-header">
      <div class="header-left">
        <h1>SQL 工作台</h1>
        <span class="header-sub">Pekko 原生引擎 · 支持 GROUP BY / ORDER BY / Time-Travel / 自动补全</span>
      </div>
      <div class="header-right">
        <div class="history-wrap">
          <button type="button" class="btn-ghost" @click="historyOpen = !historyOpen">
            <svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2">
              <circle cx="12" cy="12" r="10" /><polyline points="12 6 12 12 16 14" />
            </svg>
            历史 ({{ historyItems.length }})
          </button>
          <div v-if="historyOpen" class="history-popover">
            <p v-if="historyItems.length === 0" class="history-empty">暂无历史查询</p>
            <button
              v-for="item in historyItems"
              :key="item.id"
              type="button"
              class="history-row"
              @click="applyHistory(item)"
            >
              <span class="history-meta">{{ item.catalog }}.{{ item.schema }} · {{ item.executedAt }}</span>
              <code>{{ item.sql }}</code>
            </button>
          </div>
        </div>
        <span class="kbd-hint">⌘ + Enter 预览</span>
      </div>
    </header>

    <div class="workbench-grid">
      <aside class="table-explorer" aria-label="当前 Schema 表列表">
        <div class="explorer-head">
          <svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2">
            <rect x="3" y="3" width="18" height="18" rx="2" /><line x1="3" y1="9" x2="21" y2="9" /><line x1="9" y1="21" x2="9" y2="9" />
          </svg>
          <span>数据表与字段</span>
          <span v-if="tables.length > 0" class="count-pill">{{ tables.length }}</span>
        </div>

        <div class="explorer-body">
          <p v-if="!selectedCatalog || !selectedSchema" class="explorer-hint">请先在右侧选择 Catalog 与 Schema</p>
          <p v-else-if="loadingTables" class="explorer-hint">加载表列表…</p>
          <p v-else-if="tables.length === 0" class="explorer-hint">当前 Schema 暂无已授权表</p>
          <ul v-else class="explorer-list">
            <li v-for="tbl in tables" :key="tbl.name" class="explorer-node">
              <div class="explorer-item">
                <button
                  type="button"
                  class="chevron-btn"
                  :aria-label="`展开 ${tbl.name} 字段`"
                  @click="toggleTableColumns(tbl.name)"
                >
                  {{ expandedTables[`${selectedCatalog}.${selectedSchema}.${tbl.name}`] ? '▾' : '▸' }}
                </button>
                <button
                  type="button"
                  class="explorer-table-btn"
                  :title="`填入 SELECT * FROM ${tbl.name} LIMIT 100`"
                  @click="useTableTemplate(tbl.name, 'select')"
                >
                  <span>{{ tbl.name }}</span>
                </button>
                <button
                  type="button"
                  class="mini-action-btn"
                  :title="`统计 ${tbl.name} 总行数`"
                  @click="useTableTemplate(tbl.name, 'count')"
                >
                  CNT
                </button>
                <button
                  type="button"
                  class="mini-action-btn"
                  :title="`查看 ${tbl.name} 存储体检`"
                  @click="openTableInspector(tbl.name)"
                >
                  体检
                </button>
              </div>
              <div
                v-if="expandedTables[`${selectedCatalog}.${selectedSchema}.${tbl.name}`]"
                class="columns-list"
              >
                <p v-if="loadingColumns[`${selectedCatalog}.${selectedSchema}.${tbl.name}`]" class="col-hint">加载字段…</p>
                <p
                  v-else-if="(tableColumns[`${selectedCatalog}.${selectedSchema}.${tbl.name}`] ?? []).length === 0"
                  class="col-hint"
                >
                  无字段信息
                </p>
                <button
                  v-for="col in tableColumns[`${selectedCatalog}.${selectedSchema}.${tbl.name}`] ?? []"
                  :key="col.name"
                  type="button"
                  class="col-item"
                  :title="`点击插入字段 ${col.name} (${col.type})`"
                  @click="insertColumn(col.name)"
                >
                  <span class="col-name">{{ col.name }}</span>
                  <span class="col-type">{{ col.type }}</span>
                </button>
              </div>
            </li>
          </ul>
        </div>
      </aside>

      <div class="workbench-main">
        <section class="context-bar" aria-label="查询上下文">
          <label class="ctx-field">
            <span>Catalog</span>
            <select v-model="selectedCatalog" @change="loadSchemas">
              <option value="">请选择 Catalog</option>
              <option v-for="catalog in catalogs" :key="catalog.name" :value="catalog.name">{{ catalog.name }}</option>
            </select>
          </label>
          <label class="ctx-field">
            <span>Schema</span>
            <select v-model="selectedSchema" :disabled="!selectedCatalog">
              <option value="">请选择 Schema</option>
              <option v-for="schema in schemas" :key="schema.name" :value="schema.name">{{ schema.name }}</option>
            </select>
          </label>
          <label class="ctx-field narrow">
            <span>导出格式</span>
            <select v-model="exportFormat">
              <option value="CSV">CSV</option>
              <option value="PARQUET">PARQUET</option>
            </select>
          </label>
          <label class="ctx-field">
            <span>Snapshot ID（可选）</span>
            <input
              v-model="snapshotInput"
              type="text"
              inputmode="numeric"
              placeholder="最新快照"
            />
          </label>
          <p v-if="metadataError" class="ctx-error" role="alert">{{ metadataError }}</p>
        </section>

        <section class="editor-card" aria-label="SQL 编辑器">
          <div class="sql-tabs-bar">
            <div class="sql-tabs">
              <div
                v-for="tab in tabs"
                :key="tab.id"
                class="sql-tab"
                :class="{ active: tab.id === activeTabId }"
              >
                <button type="button" class="sql-tab-label" @click="activeTabId = tab.id">{{ tab.title }}</button>
                <button
                  v-if="tabs.length > 1"
                  type="button"
                  class="sql-tab-close"
                  aria-label="关闭标签"
                  @click="closeTab(tab.id)"
                >
                  ×
                </button>
              </div>
              <button type="button" class="sql-tab-add" title="新建 SQL 标签页" @click="addTab">+</button>
            </div>
            <div class="toolbar-actions">
              <span v-if="snapshotInput.trim()" class="snapshot-pill">Snapshot #{{ snapshotInput.trim() }}</span>
              <button type="button" class="btn-secondary" :disabled="submitting" @click="run('EXPORT')">Export</button>
              <button type="button" class="btn-primary" :disabled="submitting" @click="run('PREVIEW')">
                <svg viewBox="0 0 24 24" width="12" height="12" fill="currentColor" aria-hidden="true">
                  <polygon points="5 3 19 12 5 21 5 3" />
                </svg>
                Preview
              </button>
            </div>
          </div>

          <SqlCodeEditor
            ref="editorRef"
            v-model="sql"
            :schema="completionSchema"
            placeholder="SELECT * FROM table_name LIMIT 100"
            @run="run('PREVIEW')"
          />

          <div v-if="currentQueryId" class="editor-footer">
            <span>Query {{ currentQueryId }}</span>
          </div>
        </section>

        <section class="result-card" aria-label="查询状态与结果">
          <div class="result-heading">
            <div class="result-title">
              <h2>执行结果</h2>
              <span v-if="preview" class="row-count">
                {{ filteredAndSortedRows.length }} / {{ preview.rows.length }} 行 · {{ preview.columns.length }} 列
              </span>
            </div>
            <div class="result-tools">
              <input
                v-if="preview && preview.rows.length > 0"
                v-model="resultFilter"
                type="search"
                class="result-search"
                placeholder="结果内搜索…"
              />
              <span v-if="currentStatus" class="status" :data-status="currentStatus" aria-live="polite">{{ currentStatus }}</span>
            </div>
          </div>

          <div v-if="inspectedCell" class="cell-inspector">
            <div class="cell-inspector-head">
              <strong>{{ inspectedCell.column }}</strong>
              <div class="cell-inspector-actions">
                <button type="button" class="btn-ghost-sm" @click="copyInspectedCell">
                  {{ inspectedCell.copied ? '已复制' : '复制' }}
                </button>
                <button type="button" class="btn-ghost-sm" @click="inspectedCell = null">关闭</button>
              </div>
            </div>
            <pre>{{ inspectedCell.value }}</pre>
          </div>

          <p v-if="errorMessage" class="alert-box" role="alert" aria-live="assertive">{{ errorMessage }}</p>
          <p v-if="notice" class="notice" aria-live="polite">{{ notice }}</p>
          <p v-if="!preview && !errorMessage && !notice" class="empty">点击左侧表名快速生成 SQL，展开表可查看字段，按 ⌘+Enter 运行预览。</p>

          <template v-if="preview">
            <p v-if="preview.truncated" class="truncated">结果已由服务端截断</p>
            <p v-if="preview.rows.length === 0" class="empty">查询完成，暂无数据</p>
            <div v-else class="table-scroll">
              <table aria-label="查询结果">
                <thead>
                  <tr>
                    <th
                      v-for="(column, index) in preview.columns"
                      :key="`${column}-${index}`"
                      scope="col"
                      class="sortable-th"
                      @click="toggleSort(index)"
                    >
                      <span>
                        {{ column }}
                        <em v-if="sortColumnIndex === index" class="sort-arrow">{{ sortAsc ? '↑' : '↓' }}</em>
                      </span>
                      <small>{{ preview.types[index] }}</small>
                    </th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="(row, rowIndex) in filteredAndSortedRows" :key="rowIndex">
                    <td
                      v-for="(cell, cellIndex) in row"
                      :key="cellIndex"
                      class="clickable-cell"
                      :title="cellText(cell)"
                      @click="inspectCell(preview.columns[cellIndex], cell)"
                    >
                      {{ cellText(cell) }}
                    </td>
                  </tr>
                </tbody>
              </table>
            </div>
          </template>
        </section>
      </div>
    </div>
  </section>
</template>

<style scoped>
.workbench-page { display: grid; gap: var(--space-sm); min-width: 0; }
.compact-header {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem 1rem;
  padding-bottom: 0.5rem;
  border-bottom: var(--rule-hair) solid var(--color-rule);
}
.header-left { display: flex; flex-wrap: wrap; align-items: baseline; gap: 0.75rem; min-width: 0; }
.header-right { display: flex; align-items: center; gap: 0.5rem; }
.compact-header h1 { margin: 0; font-size: var(--text-xl); }
.header-sub { color: var(--color-muted); font-size: var(--text-xs); }
.kbd-hint {
  padding: 0.2rem 0.5rem;
  border-radius: var(--radius-input);
  border: var(--rule-hair) solid var(--color-rule);
  background: var(--color-surface);
  color: var(--color-muted);
  font: 500 0.7rem/1.3 var(--font-outlier);
}

.history-wrap { position: relative; }
.btn-ghost {
  display: inline-flex;
  align-items: center;
  gap: 0.35rem;
  height: 1.875rem;
  min-height: 1.875rem;
  padding: 0 0.6rem;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-input);
  background: var(--color-surface);
  color: var(--color-ink-2);
  font-size: var(--text-xs);
  font-weight: 500;
  cursor: pointer;
}
.btn-ghost:hover { background: var(--color-paper-2); }
.history-popover {
  position: absolute;
  right: 0;
  top: calc(100% + 0.35rem);
  z-index: 30;
  width: 24rem;
  max-width: 90vw;
  max-height: 22rem;
  overflow: auto;
  padding: 0.4rem;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  background: var(--color-surface);
  box-shadow: var(--shadow-float);
  display: grid;
  gap: 0.25rem;
}
.history-empty { margin: 0.75rem; text-align: center; color: var(--color-muted); font-size: var(--text-xs); }
.history-row {
  display: grid;
  gap: 0.2rem;
  padding: 0.5rem;
  border: 0;
  border-radius: var(--radius-input);
  background: transparent;
  text-align: left;
  cursor: pointer;
  white-space: normal;
}
.history-row:hover { background: var(--color-paper-2); }
.history-meta { color: var(--color-muted); font-size: 0.6875rem; }
.history-row code {
  display: block;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  color: var(--color-ink);
  font: 500 0.75rem/1.3 var(--font-outlier);
}

.workbench-grid { display: grid; gap: var(--space-sm); min-width: 0; }
.workbench-main { display: grid; gap: var(--space-sm); min-width: 0; align-content: start; }

.table-explorer {
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
  display: grid;
  grid-template-rows: auto 1fr;
  min-width: 0;
  overflow: hidden;
}
.explorer-head {
  display: flex;
  align-items: center;
  gap: 0.45rem;
  padding: 0.6rem 0.75rem;
  border-bottom: var(--rule-hair) solid var(--color-rule);
  color: var(--color-ink-2);
  font-size: var(--text-xs);
  font-weight: 600;
  background: var(--color-paper);
}
.count-pill {
  margin-left: auto;
  padding: 0.05rem 0.4rem;
  border-radius: var(--radius-pill);
  background: var(--color-paper-2);
  color: var(--color-muted);
  font-size: 0.6875rem;
}
.explorer-body { padding: 0.45rem; max-height: 18rem; overflow: auto; }
.explorer-hint { margin: 0.5rem 0.25rem; color: var(--color-muted); font-size: var(--text-xs); line-height: 1.5; }
.explorer-list { margin: 0; padding: 0; list-style: none; display: grid; gap: 0.2rem; }
.explorer-node { display: grid; gap: 0.15rem; }
.explorer-item { display: flex; align-items: center; gap: 0.15rem; }
.chevron-btn {
  width: 1.35rem;
  min-height: 1.75rem;
  padding: 0;
  border: 0;
  border-radius: 0.25rem;
  background: transparent;
  color: var(--color-muted);
  cursor: pointer;
  font-size: 0.75rem;
}
.chevron-btn:hover { background: var(--color-paper-2); color: var(--color-ink); }
.explorer-table-btn {
  flex: 1;
  min-width: 0;
  min-height: 1.85rem;
  display: flex;
  align-items: center;
  border: 0;
  border-radius: var(--radius-input);
  padding: 0.2rem 0.35rem;
  color: var(--color-ink-2);
  background: transparent;
  font: 500 var(--text-xs)/1.3 var(--font-outlier);
  text-align: left;
  cursor: pointer;
}
.explorer-table-btn span { overflow: hidden; text-overflow: ellipsis; }
.explorer-table-btn:hover { background: var(--color-paper-2); color: var(--color-accent); }
.mini-action-btn {
  min-height: 1.45rem;
  padding: 0 0.32rem;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: 0.3rem;
  background: var(--color-paper);
  color: var(--color-muted);
  font: 600 0.62rem/1 var(--font-body);
  cursor: pointer;
}
.mini-action-btn:hover { border-color: var(--color-accent); color: var(--color-accent); background: var(--color-accent-soft); }

.columns-list {
  margin-left: 1.35rem;
  padding-left: 0.45rem;
  border-left: var(--rule-hair) solid var(--color-rule);
  display: grid;
  gap: 0.1rem;
}
.col-hint { margin: 0.25rem 0; color: var(--color-muted); font-size: 0.6875rem; }
.col-item {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 0.4rem;
  min-height: 1.55rem;
  padding: 0.15rem 0.35rem;
  border: 0;
  border-radius: 0.3rem;
  background: transparent;
  text-align: left;
  cursor: pointer;
}
.col-item:hover { background: var(--color-accent-soft); }
.col-name { font: 500 0.72rem/1.2 var(--font-outlier); color: var(--color-ink-2); overflow: hidden; text-overflow: ellipsis; }
.col-type { font: 400 0.64rem/1.2 var(--font-outlier); color: var(--color-muted); flex-shrink: 0; }

.context-bar {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(10rem, 1fr));
  gap: 0.625rem;
  padding: 0.7rem;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
}
.ctx-field { display: grid; gap: 0.2rem; min-width: 0; }
.ctx-field span { color: var(--color-muted); font-size: 0.7rem; font-weight: 600; }
.ctx-field select, .ctx-field input { width: 100%; padding: 0 0.55rem; font-size: var(--text-sm); }
.ctx-error { grid-column: 1 / -1; margin: 0; color: var(--color-error); font-size: var(--text-xs); }

.editor-card {
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
  overflow: hidden;
  min-width: 0;
}
.sql-tabs-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
  padding: 0.4rem 0.625rem;
  border-bottom: var(--rule-hair) solid var(--color-rule);
  background: var(--color-paper);
}
.sql-tabs { display: flex; align-items: center; gap: 0.25rem; overflow-x: auto; max-width: 100%; }
.sql-tab {
  display: inline-flex;
  align-items: center;
  border-radius: 0.35rem;
  border: var(--rule-hair) solid transparent;
  color: var(--color-neutral);
}
.sql-tab.active {
  background: var(--color-surface);
  border-color: var(--color-rule);
  color: var(--color-ink);
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.05);
}
.sql-tab-label {
  min-height: 1.75rem;
  padding: 0 0.5rem;
  border: 0;
  background: transparent;
  color: inherit;
  font-size: var(--text-xs);
  font-weight: 500;
  cursor: pointer;
}
.sql-tab.active .sql-tab-label { font-weight: 600; }
.sql-tab-close {
  min-height: 1.5rem;
  padding: 0 0.35rem 0 0;
  border: 0;
  background: transparent;
  color: var(--color-muted);
  cursor: pointer;
  font-size: 0.85rem;
}
.sql-tab-close:hover { color: var(--color-error); }
.sql-tab-add {
  min-height: 1.75rem;
  width: 1.75rem;
  padding: 0;
  border: var(--rule-hair) dashed var(--color-rule-2);
  border-radius: 0.35rem;
  background: transparent;
  color: var(--color-muted);
  cursor: pointer;
  font-weight: 600;
}
.sql-tab-add:hover { border-color: var(--color-ink); color: var(--color-ink); }

.snapshot-pill {
  padding: 0.18rem 0.5rem;
  border-radius: var(--radius-pill);
  background: var(--color-accent-soft);
  color: var(--color-accent);
  font: 600 0.7rem/1.3 var(--font-outlier);
}
.toolbar-actions { display: flex; align-items: center; gap: 0.4rem; }
.btn-primary, .btn-secondary {
  display: inline-flex;
  align-items: center;
  gap: 0.35rem;
  height: 1.9rem;
  min-height: 1.9rem;
  padding: 0 0.75rem;
  border-radius: var(--radius-input);
  font-size: var(--text-xs);
  font-weight: 600;
  cursor: pointer;
  transition: background-color var(--dur-micro), border-color var(--dur-micro);
}
.btn-primary { border: var(--rule-hair) solid var(--color-ink); background: var(--color-ink); color: #ffffff; }
.btn-primary:hover:not(:disabled) { background: #27272a; border-color: #27272a; }
.btn-secondary { border: var(--rule-hair) solid var(--color-rule-2); background: var(--color-surface); color: var(--color-ink-2); }
.btn-secondary:hover:not(:disabled) { background: var(--color-paper-2); border-color: var(--color-neutral); }
.editor-footer {
  padding: 0.35rem 0.75rem;
  border-top: var(--rule-hair) solid var(--color-rule);
  background: var(--color-paper);
  color: var(--color-muted);
  font: 500 0.7rem/1.3 var(--font-outlier);
}

.result-card {
  min-width: 0;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  padding: 0.85rem;
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
}
.result-heading {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
  padding-bottom: 0.6rem;
  border-bottom: var(--rule-hair) solid var(--color-rule);
}
.result-title { display: flex; align-items: baseline; gap: 0.6rem; }
.result-heading h2 { margin: 0; font-size: var(--text-md); }
.row-count { color: var(--color-muted); font-size: var(--text-xs); }
.result-tools { display: flex; align-items: center; gap: 0.5rem; }
.result-search {
  min-height: 1.75rem;
  height: 1.75rem;
  width: 11rem;
  padding: 0 0.5rem;
  font-size: var(--text-xs);
}
.status {
  border-radius: var(--radius-pill);
  padding: 0.15rem 0.55rem;
  color: var(--color-accent);
  background: var(--color-accent-soft);
  font: 600 0.7rem/1.4 var(--font-outlier);
}
.status[data-status="FINISHED"] { color: var(--color-success); background: var(--color-success-soft); }
.status[data-status="FAILED"], .status[data-status="REJECTED"], .status[data-status="TIMEOUT"] { color: var(--color-error); background: var(--color-error-soft); }

.cell-inspector {
  margin-top: 0.6rem;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-input);
  background: var(--color-paper);
  overflow: hidden;
}
.cell-inspector-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0.35rem 0.6rem;
  border-bottom: var(--rule-hair) solid var(--color-rule);
  font-size: var(--text-xs);
}
.cell-inspector-actions { display: flex; gap: 0.35rem; }
.btn-ghost-sm {
  min-height: 1.5rem;
  padding: 0 0.45rem;
  border: var(--rule-hair) solid var(--color-rule-2);
  border-radius: 0.3rem;
  background: var(--color-surface);
  color: var(--color-ink-2);
  font-size: 0.7rem;
  font-weight: 500;
  cursor: pointer;
}
.cell-inspector pre {
  margin: 0;
  padding: 0.6rem;
  max-height: 10rem;
  overflow: auto;
  font: 400 0.75rem/1.5 var(--font-outlier);
  color: var(--color-ink);
  white-space: pre-wrap;
  word-break: break-all;
}

.alert-box {
  margin: 0.75rem 0 0;
  padding: 0.6rem 0.75rem;
  border-radius: var(--radius-input);
  border: var(--rule-hair) solid #fecaca;
  background: var(--color-error-soft);
  color: var(--color-error);
  font-size: var(--text-sm);
}
.notice { margin: 0.6rem 0 0; color: var(--color-success); font-size: var(--text-xs); font-weight: 500; }
.empty { margin: 0.85rem 0 0.25rem; color: var(--color-muted); font-size: var(--text-sm); }
.truncated { margin: 0.5rem 0 0; color: var(--color-warning); font-size: var(--text-xs); font-weight: 600; }

.table-scroll {
  max-width: 100%;
  max-height: 28rem;
  overflow: auto;
  margin-top: 0.6rem;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-input);
}
table { width: 100%; border-collapse: collapse; font-size: var(--text-xs); }
thead th {
  position: sticky;
  top: 0;
  z-index: 1;
  background: var(--color-paper);
  color: var(--color-ink-2);
  border-bottom: var(--rule-hair) solid var(--color-rule);
  padding: 0.5rem 0.65rem;
  text-align: left;
  font-weight: 600;
  white-space: nowrap;
}
.sortable-th { cursor: pointer; user-select: none; }
.sortable-th:hover { background: var(--color-paper-2); }
.sort-arrow { font-style: normal; color: var(--color-accent); margin-left: 0.2rem; }
th small { display: block; color: var(--color-muted); font: 400 0.65rem/1.2 var(--font-outlier); margin-top: 0.1rem; }
td {
  max-width: 20rem;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  border-bottom: var(--rule-hair) solid var(--color-rule);
  padding: 0.45rem 0.65rem;
  color: var(--color-ink);
  font-family: var(--font-outlier);
}
.clickable-cell { cursor: pointer; }
tbody tr:nth-child(even) { background: #fcfcfd; }
tbody tr:hover { background: var(--color-accent-soft); }
tbody tr:last-child td { border-bottom: 0; }

@media (min-width: 64rem) {
  .workbench-grid { grid-template-columns: 16rem minmax(0, 1fr); align-items: start; }
  .explorer-body { max-height: 38rem; }
}
</style>
