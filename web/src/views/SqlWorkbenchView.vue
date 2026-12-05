<script setup lang="ts">
import { inject, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { routeLocationKey } from 'vue-router'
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

const auth = useAuthStore()
const route = inject(routeLocationKey, null)
const metadata = createMetadataClient(auth.authenticatedFetch)
const queries = createQueryClient(auth.authenticatedFetch, auth.authenticatedFetchAbsolute)
const metadataController = new AbortController()
const catalogs = ref<MetadataItem[]>([])
const schemas = ref<MetadataItem[]>([])
const tables = ref<MetadataItem[]>([])
const loadingTables = ref(false)
const selectedCatalog = ref('')
const selectedSchema = ref('')
const sql = ref('')
const exportFormat = ref<ExportFormat>('CSV')
const snapshotInput = ref('')
const metadataError = ref('')
const submitting = ref(false)
const currentStatus = ref('')
const currentQueryId = ref('')
const errorMessage = ref('')
const notice = ref('')
const preview = ref<GridData | null>(null)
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

function useTableTemplate(tableName: string, template: 'select' | 'count') {
  if (template === 'count') {
    sql.value = `SELECT COUNT(*) AS total_rows\nFROM ${tableName}`
  } else {
    sql.value = `SELECT *\nFROM ${tableName}\nLIMIT 100`
  }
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
  }
  if (qTable && !sql.value.trim()) {
    sql.value = `SELECT * FROM ${qTable} LIMIT 100`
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
        <span class="header-sub">Pekko 原生引擎 · 支持 GROUP BY / ORDER BY / Time-Travel</span>
      </div>
      <div class="header-right">
        <span class="kbd-hint">⌘ + Enter 快速预览</span>
      </div>
    </header>

    <div class="workbench-grid">
      <aside class="table-explorer" aria-label="当前 Schema 表列表">
        <div class="explorer-head">
          <svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2">
            <rect x="3" y="3" width="18" height="18" rx="2" /><line x1="3" y1="9" x2="21" y2="9" /><line x1="9" y1="21" x2="9" y2="9" />
          </svg>
          <span>数据表</span>
          <span v-if="tables.length > 0" class="count-pill">{{ tables.length }}</span>
        </div>

        <div class="explorer-body">
          <p v-if="!selectedCatalog || !selectedSchema" class="explorer-hint">请先在右侧选择 Catalog 与 Schema</p>
          <p v-else-if="loadingTables" class="explorer-hint">加载表列表…</p>
          <p v-else-if="tables.length === 0" class="explorer-hint">当前 Schema 暂无已授权表</p>
          <ul v-else class="explorer-list">
            <li v-for="tbl in tables" :key="tbl.name" class="explorer-item">
              <button
                type="button"
                class="explorer-table-btn"
                :title="`填入 SELECT * FROM ${tbl.name} LIMIT 100`"
                @click="useTableTemplate(tbl.name, 'select')"
              >
                <svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="1.8">
                  <path d="M12 3v18M3 9h18M3 15h18" /><rect x="3" y="3" width="18" height="18" rx="2" />
                </svg>
                <span>{{ tbl.name }}</span>
              </button>
              <button
                type="button"
                class="mini-count-btn"
                :title="`统计 ${tbl.name} 总行数`"
                @click="useTableTemplate(tbl.name, 'count')"
              >
                COUNT
              </button>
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
          <div class="editor-toolbar">
            <div class="toolbar-left">
              <span class="context-pill">{{ selectedCatalog || 'catalog' }}.{{ selectedSchema || 'schema' }}</span>
              <span v-if="snapshotInput.trim()" class="snapshot-pill">Snapshot #{{ snapshotInput.trim() }}</span>
            </div>
            <div class="toolbar-actions">
              <button type="button" class="btn-secondary" :disabled="submitting" @click="run('EXPORT')">Export</button>
              <button type="button" class="btn-primary" :disabled="submitting" @click="run('PREVIEW')">
                <svg viewBox="0 0 24 24" width="13" height="13" fill="currentColor" aria-hidden="true">
                  <polygon points="5 3 19 12 5 21 5 3" />
                </svg>
                Preview
              </button>
            </div>
          </div>

          <SqlCodeEditor
            v-model="sql"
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
              <span v-if="preview" class="row-count">{{ preview.rows.length }} 行 · {{ preview.columns.length }} 列</span>
            </div>
            <span v-if="currentStatus" class="status" :data-status="currentStatus" aria-live="polite">{{ currentStatus }}</span>
          </div>
          <p v-if="errorMessage" class="alert-box" role="alert" aria-live="assertive">{{ errorMessage }}</p>
          <p v-if="notice" class="notice" aria-live="polite">{{ notice }}</p>
          <p v-if="!preview && !errorMessage && !notice" class="empty">点击左侧表名快速生成 SQL，或按 ⌘+Enter 运行预览。</p>

          <template v-if="preview">
            <p v-if="preview.truncated" class="truncated">结果已由服务端截断</p>
            <p v-if="preview.rows.length === 0" class="empty">查询完成，暂无数据</p>
            <div v-else class="table-scroll">
              <table aria-label="查询结果">
                <thead>
                  <tr>
                    <th v-for="(column, index) in preview.columns" :key="`${column}-${index}`" scope="col">
                      <span>{{ column }}</span>
                      <small>{{ preview.types[index] }}</small>
                    </th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="(row, rowIndex) in preview.rows" :key="rowIndex">
                    <td v-for="(cell, cellIndex) in row" :key="cellIndex" :title="cellText(cell)">{{ cellText(cell) }}</td>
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
  padding: 0.625rem 0.75rem;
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
.explorer-body { padding: 0.5rem; max-height: 16rem; overflow: auto; }
.explorer-hint { margin: 0.5rem 0.25rem; color: var(--color-muted); font-size: var(--text-xs); line-height: 1.5; }
.explorer-list { margin: 0; padding: 0; list-style: none; display: grid; gap: 0.2rem; }
.explorer-item { display: flex; align-items: center; gap: 0.25rem; }
.explorer-table-btn {
  flex: 1;
  min-width: 0;
  min-height: 1.9rem;
  display: flex;
  align-items: center;
  gap: 0.4rem;
  border: 0;
  border-radius: var(--radius-input);
  padding: 0.25rem 0.45rem;
  color: var(--color-ink-2);
  background: transparent;
  font: 500 var(--text-xs)/1.3 var(--font-outlier);
  text-align: left;
  cursor: pointer;
}
.explorer-table-btn span { overflow: hidden; text-overflow: ellipsis; }
.explorer-table-btn:hover { background: var(--color-paper-2); color: var(--color-accent); }
.mini-count-btn {
  min-height: 1.5rem;
  padding: 0 0.35rem;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: 0.3rem;
  background: var(--color-paper);
  color: var(--color-muted);
  font: 600 0.625rem/1 var(--font-outlier);
  cursor: pointer;
}
.mini-count-btn:hover { border-color: var(--color-accent); color: var(--color-accent); background: var(--color-accent-soft); }

.context-bar {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(10rem, 1fr));
  gap: 0.625rem;
  padding: 0.75rem;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
}
.ctx-field { display: grid; gap: 0.25rem; min-width: 0; }
.ctx-field span { color: var(--color-muted); font-size: 0.72rem; font-weight: 600; }
.ctx-field select, .ctx-field input { width: 100%; padding: 0 0.6rem; font-size: var(--text-sm); }
.ctx-error { grid-column: 1 / -1; margin: 0; color: var(--color-error); font-size: var(--text-xs); }

.editor-card {
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
  overflow: hidden;
  min-width: 0;
}
.editor-toolbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
  padding: 0.5rem 0.75rem;
  border-bottom: var(--rule-hair) solid var(--color-rule);
  background: var(--color-paper);
}
.toolbar-left { display: flex; align-items: center; gap: 0.45rem; }
.context-pill {
  padding: 0.2rem 0.5rem;
  border-radius: var(--radius-input);
  background: var(--color-paper-2);
  color: var(--color-ink-2);
  font: 500 0.75rem/1.3 var(--font-outlier);
}
.snapshot-pill {
  padding: 0.2rem 0.5rem;
  border-radius: var(--radius-pill);
  background: var(--color-accent-soft);
  color: var(--color-accent);
  font: 600 0.72rem/1.3 var(--font-outlier);
}
.toolbar-actions { display: flex; align-items: center; gap: 0.45rem; }
.btn-primary, .btn-secondary {
  display: inline-flex;
  align-items: center;
  gap: 0.35rem;
  height: 2rem;
  min-height: 2rem;
  padding: 0 0.75rem;
  border-radius: var(--radius-input);
  font-size: var(--text-xs);
  font-weight: 600;
  cursor: pointer;
  transition: background-color var(--dur-micro), border-color var(--dur-micro);
}
.btn-primary {
  border: var(--rule-hair) solid var(--color-ink);
  background: var(--color-ink);
  color: #ffffff;
}
.btn-primary:hover:not(:disabled) { background: #27272a; border-color: #27272a; }
.btn-secondary {
  border: var(--rule-hair) solid var(--color-rule-2);
  background: var(--color-surface);
  color: var(--color-ink-2);
}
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
  padding: 0.875rem;
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
}
.result-heading {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
  padding-bottom: 0.625rem;
  border-bottom: var(--rule-hair) solid var(--color-rule);
}
.result-title { display: flex; align-items: baseline; gap: 0.625rem; }
.result-heading h2 { margin: 0; font-size: var(--text-md); }
.row-count { color: var(--color-muted); font-size: var(--text-xs); }
.status {
  border-radius: var(--radius-pill);
  padding: 0.15rem 0.55rem;
  color: var(--color-accent);
  background: var(--color-accent-soft);
  font: 600 0.7rem/1.4 var(--font-outlier);
}
.status[data-status="FINISHED"] { color: var(--color-success); background: var(--color-success-soft); }
.status[data-status="FAILED"], .status[data-status="REJECTED"], .status[data-status="TIMEOUT"] { color: var(--color-error); background: var(--color-error-soft); }
.alert-box {
  margin: 0.75rem 0 0;
  padding: 0.625rem 0.75rem;
  border-radius: var(--radius-input);
  border: var(--rule-hair) solid #fecaca;
  background: var(--color-error-soft);
  color: var(--color-error);
  font-size: var(--text-sm);
}
.notice { margin: 0.625rem 0 0; color: var(--color-success); font-size: var(--text-xs); font-weight: 500; }
.empty { margin: 0.875rem 0 0.25rem; color: var(--color-muted); font-size: var(--text-sm); }
.truncated { margin: 0.5rem 0 0; color: var(--color-warning); font-size: var(--text-xs); font-weight: 600; }

.table-scroll {
  max-width: 100%;
  max-height: 28rem;
  overflow: auto;
  margin-top: 0.625rem;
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
th small { display: block; color: var(--color-muted); font: 400 0.65rem/1.2 var(--font-outlier); margin-top: 0.1rem; }
td {
  max-width: 22rem;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  border-bottom: var(--rule-hair) solid var(--color-rule);
  padding: 0.45rem 0.65rem;
  color: var(--color-ink);
  font-family: var(--font-outlier);
}
tbody tr:nth-child(even) { background: #fcfcfd; }
tbody tr:hover { background: var(--color-accent-soft); }
tbody tr:last-child td { border-bottom: 0; }

@media (min-width: 64rem) {
  .workbench-grid { grid-template-columns: 14.5rem minmax(0, 1fr); align-items: start; }
  .explorer-body { max-height: 36rem; }
}
</style>
