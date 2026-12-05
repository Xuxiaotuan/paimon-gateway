<script setup lang="ts">
import { inject, onBeforeUnmount, onMounted, ref } from 'vue'
import { routeLocationKey } from 'vue-router'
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
  schemas.value = []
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
  queryGeneration += 1
  queryController?.abort()
  for (const objectUrl of [...pendingObjectUrls.keys()]) revokeObjectUrl(objectUrl)
})
</script>

<template>
  <section class="workbench-page">
    <header class="page-heading">
      <div>
        <p class="eyebrow">QUERY WORKBENCH</p>
        <h1>SQL 工作台</h1>
      </div>
      <p>选择数据上下文，编写 SQL，并在同一工作区判断状态与结果。</p>
    </header>

    <div class="query-workspace">
      <section class="context-card" aria-label="查询上下文">
        <div class="context-heading">
          <div><span aria-hidden="true">01</span><h2>查询上下文</h2></div>
          <p>Preview 与 Export 受服务端策略、权限及行数上限约束。</p>
        </div>
        <div class="selectors">
          <label>
            <span>Catalog</span>
            <select v-model="selectedCatalog" @change="loadSchemas">
              <option value="">请选择 Catalog</option>
              <option v-for="catalog in catalogs" :key="catalog.name" :value="catalog.name">{{ catalog.name }}</option>
            </select>
          </label>
          <label>
            <span>Schema</span>
            <select v-model="selectedSchema" :disabled="!selectedCatalog">
              <option value="">请选择 Schema</option>
              <option v-for="schema in schemas" :key="schema.name" :value="schema.name">{{ schema.name }}</option>
            </select>
          </label>
          <label>
            <span>导出格式</span>
            <select v-model="exportFormat">
              <option value="CSV">CSV</option>
              <option value="PARQUET">PARQUET</option>
            </select>
          </label>
          <label>
            <span>Snapshot ID（Time-Travel，可选）</span>
            <input
              v-model="snapshotInput"
              type="text"
              inputmode="numeric"
              placeholder="留空读取最新快照"
            />
          </label>
        </div>
        <p v-if="metadataError" role="alert">{{ metadataError }}</p>
      </section>

      <section class="editor-card" aria-label="SQL 编辑器">
        <div class="editor-bar">
          <span>SQL</span>
          <span>{{ selectedCatalog || 'catalog' }} / {{ selectedSchema || 'schema' }}</span>
        </div>
        <label class="sql-field">
          <span class="sr-only">SQL</span>
          <textarea
            v-model="sql"
            data-surface="dark"
            rows="12"
            spellcheck="false"
            autocomplete="off"
            placeholder="SELECT * FROM table_name WHERE partition_key = 'value'"
          />
        </label>

        <div class="actions">
          <button type="button" class="primary" :disabled="submitting" @click="run('PREVIEW')">
            <span aria-hidden="true">▶</span> Preview
          </button>
          <button type="button" :disabled="submitting" @click="run('EXPORT')">Export</button>
          <span v-if="currentQueryId" class="query-id">Query {{ currentQueryId }}</span>
        </div>
      </section>
    </div>

    <section class="result-card" aria-label="查询状态与结果">
      <div class="result-heading">
        <h2>执行结果</h2>
        <span v-if="currentStatus" class="status" :data-status="currentStatus" aria-live="polite">{{ currentStatus }}</span>
      </div>
      <p v-if="errorMessage" role="alert" aria-live="assertive">{{ errorMessage }}</p>
      <p v-if="notice" class="notice" aria-live="polite">{{ notice }}</p>
      <p v-if="!preview && !errorMessage && !notice" class="empty">提交查询后，状态和结果会显示在这里。</p>

      <template v-if="preview">
        <p v-if="preview.truncated" class="truncated">结果已由服务端截断</p>
        <p v-if="preview.rows.length === 0" class="empty">查询完成，暂无数据</p>
        <div v-else class="table-scroll">
          <table aria-label="查询结果">
            <thead>
              <tr>
                <th v-for="(column, index) in preview.columns" :key="`${column}-${index}`" scope="col">
                  {{ column }}
                  <small>{{ preview.types[index] }}</small>
                </th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="(row, rowIndex) in preview.rows" :key="rowIndex">
                <td v-for="(cell, cellIndex) in row" :key="cellIndex">{{ cellText(cell) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </template>
    </section>
  </section>
</template>

<style scoped>
.workbench-page { display: grid; gap: var(--space-md); }
.page-heading { display: grid; gap: var(--space-xs); }
.page-heading h1 { margin: var(--space-3xs) 0 0; font-size: clamp(var(--text-2xl), 4vw, 2.75rem); }
.page-heading > p { max-width: 54ch; margin: 0; color: var(--color-neutral); line-height: 1.55; }
.eyebrow { margin: 0; color: var(--color-accent); font: 650 var(--text-xs)/1.4 var(--font-body); letter-spacing: var(--tracking-label); }
.query-workspace { min-width: 0; display: grid; gap: var(--space-sm); }
.context-card, .result-card {
  min-width: 0;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  padding: var(--space-sm);
  color: var(--color-ink);
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
}
.context-heading { display: grid; gap: var(--space-2xs); margin-block-end: var(--space-sm); }
.context-heading > div { display: flex; align-items: center; gap: var(--space-xs); }
.context-heading span { color: var(--color-accent); font: 650 var(--text-xs)/1 var(--font-body); }
.context-heading h2, .result-heading h2 { margin: 0; font-size: var(--text-md); }
.context-heading p { margin: 0; color: var(--color-muted); font-size: var(--text-sm); line-height: 1.5; }
.selectors { display: grid; gap: var(--space-xs); }
label { display: grid; gap: var(--space-2xs); color: var(--color-neutral); font-size: var(--text-sm); font-weight: 650; }
select, input { width: 100%; padding-inline: var(--space-xs); }
.editor-card {
  min-width: 0;
  overflow: clip;
  border: var(--rule-hair) solid var(--color-graphite-2);
  border-radius: var(--radius-card);
  color: var(--color-code);
  background: var(--color-graphite);
  box-shadow: var(--shadow-card);
}
.editor-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--space-xs);
  min-height: 2.75rem;
  padding-inline: var(--space-sm);
  border-block-end: var(--rule-hair) solid var(--color-graphite-2);
  color: var(--color-code-muted);
  font: 500 var(--text-xs)/1 var(--font-outlier);
}
.editor-bar span:first-child { color: var(--color-code); font-weight: 600; letter-spacing: var(--tracking-label); }
.sql-field { display: block; }
.sr-only { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }
textarea {
  width: 100%;
  min-height: 11.5rem;
  display: block;
  resize: vertical;
  border: 0;
  border-radius: 0;
  outline-offset: -2px;
  padding: var(--space-md);
  color: var(--color-code);
  background: var(--color-graphite);
  caret-color: var(--color-accent-on-dark);
  font: 400 0.9rem/1.7 var(--font-outlier);
  tab-size: 2;
}
textarea::placeholder { color: var(--color-code-muted); }
.actions {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: var(--space-2xs);
  padding: var(--space-xs) var(--space-sm);
  border-block-start: var(--rule-hair) solid var(--color-graphite-2);
  color: var(--color-code);
  background: var(--color-graphite-2);
}
button {
  border: var(--rule-hair) solid var(--color-code-muted);
  border-radius: var(--radius-input);
  padding-inline: var(--space-sm);
  color: var(--color-code);
  background: var(--color-graphite);
  cursor: pointer;
  font-weight: 700;
  transition: background-color var(--dur-short) var(--ease-out);
}
button.primary { border-color: var(--color-accent); color: var(--color-accent-ink); background: var(--color-accent); }
.query-id { width: 100%; color: var(--color-code-muted); font: 500 var(--text-xs)/1.5 var(--font-body); overflow-wrap: anywhere; }
.result-card { min-height: 12rem; }
.result-heading { display: flex; align-items: center; justify-content: space-between; gap: var(--space-sm); padding-block-end: var(--space-xs); border-block-end: var(--rule-hair) solid var(--color-rule); }
.status { border-radius: var(--radius-pill); padding: var(--space-3xs) var(--space-2xs); color: var(--color-accent-hover); background: var(--color-accent-soft); font: 650 var(--text-xs)/1.4 var(--font-body); }
.status[data-status="FINISHED"] { color: var(--color-success); background: var(--color-success-soft); }
.status[data-status="FAILED"], .status[data-status="REJECTED"], .status[data-status="TIMEOUT"] { color: var(--color-error); background: var(--color-error-soft); }
[role="alert"] { color: var(--color-error); overflow-wrap: anywhere; }
.notice { color: var(--color-success); }
.empty { color: var(--color-muted); }
.truncated { color: var(--color-warning); font-size: var(--text-sm); font-weight: 700; }
.table-scroll { max-width: 100%; overflow: auto; margin-block-start: var(--space-sm); }
table { width: 100%; border-collapse: collapse; font-size: var(--text-sm); }
th, td { min-width: 8rem; border-block-end: var(--rule-hair) solid var(--color-rule); padding: var(--space-xs); text-align: start; vertical-align: top; }
th { position: sticky; inset-block-start: 0; color: var(--color-ink-2); background: var(--color-paper-2); font-family: var(--font-body); font-size: var(--text-xs); }
th small { display: block; margin-block-start: var(--space-3xs); color: var(--color-muted); font-family: var(--font-body); font-weight: 400; }
td { font-family: var(--font-outlier); }

@media (hover: hover) and (pointer: fine) {
  button.primary:hover { background: var(--color-accent-hover); }
}

@media (min-width: 48rem) {
  .page-heading { grid-template-columns: minmax(0, 1fr) minmax(18rem, 34rem); align-items: end; }
  .page-heading > p { justify-self: end; }
  .context-heading { grid-template-columns: minmax(0, 1fr) minmax(18rem, 34rem); align-items: end; }
  .context-heading p { justify-self: end; text-align: end; }
  .selectors { grid-template-columns: repeat(4, minmax(0, 1fr)); }
  .context-card, .result-card { padding: var(--space-md); }
  .query-id { width: auto; margin-inline-start: auto; }
}
</style>
