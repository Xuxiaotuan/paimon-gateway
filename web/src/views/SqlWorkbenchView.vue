<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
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
const metadata = createMetadataClient(auth.authenticatedFetch)
const queries = createQueryClient(auth.authenticatedFetch, auth.authenticatedFetchAbsolute)
const metadataController = new AbortController()
const catalogs = ref<MetadataItem[]>([])
const schemas = ref<MetadataItem[]>([])
const selectedCatalog = ref('')
const selectedSchema = ref('')
const sql = ref('')
const exportFormat = ref<ExportFormat>('CSV')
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
  const request: SubmitQuery = {
    intent,
    catalog: selectedCatalog.value,
    schema: selectedSchema.value,
    sql: sql.value,
    exportFormat: exportFormat.value,
  }

  try {
    const queryId = await queries.submit(request, crypto.randomUUID(), controller.signal)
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

onMounted(() => void loadCatalogs())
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
        <p class="eyebrow">BOUNDED QUERY</p>
        <h1>SQL 工作台</h1>
      </div>
      <p>Preview 与 Export 均由服务端策略和行数限制控制。</p>
    </header>

    <section class="query-card" aria-label="SQL 查询">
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
      </div>
      <p v-if="metadataError" role="alert">{{ metadataError }}</p>

      <label class="sql-field">
        <span>SQL</span>
        <textarea
          v-model="sql"
          rows="10"
          spellcheck="false"
          autocomplete="off"
          placeholder="SELECT * FROM table_name WHERE partition_key = 'value'"
        />
      </label>

      <div class="actions">
        <button type="button" class="primary" :disabled="submitting" @click="run('PREVIEW')">Preview</button>
        <button type="button" :disabled="submitting" @click="run('EXPORT')">Export</button>
        <span v-if="currentQueryId" class="query-id">Query {{ currentQueryId }}</span>
      </div>
    </section>

    <section class="result-card" aria-label="查询状态与结果">
      <div class="result-heading">
        <h2>执行结果</h2>
        <span v-if="currentStatus" class="status" aria-live="polite">{{ currentStatus }}</span>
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
.workbench-page { display: grid; gap: 1rem; }
.page-heading { display: flex; align-items: end; justify-content: space-between; gap: 1rem; }
.page-heading h1 { margin: .2rem 0 0; }
.page-heading > p { max-width: 34rem; margin: 0; color: #557078; }
.eyebrow { margin: 0; color: #167263; font-size: .72rem; font-weight: 800; letter-spacing: .12em; }
.query-card, .result-card { border: 1px solid #d9e4e7; border-radius: .8rem; padding: 1.25rem; background: white; box-shadow: 0 8px 24px rgb(15 54 61 / 5%); }
.selectors { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: .8rem; }
label { display: grid; gap: .35rem; color: #36535a; font-size: .86rem; font-weight: 700; }
select, textarea { width: 100%; border: 1px solid #b9cbcf; border-radius: .45rem; padding: .65rem .7rem; color: #172c34; background: white; }
select:focus, textarea:focus, button:focus-visible { outline: 3px solid rgb(22 114 99 / 22%); outline-offset: 1px; }
.sql-field { margin-top: 1rem; }
textarea { resize: vertical; font-family: "SFMono-Regular", Consolas, "Liberation Mono", monospace; font-size: .9rem; line-height: 1.55; }
.actions { display: flex; align-items: center; flex-wrap: wrap; gap: .65rem; margin-top: 1rem; }
button { border: 1px solid #167263; border-radius: .45rem; padding: .55rem .95rem; color: #0d5b4e; background: white; cursor: pointer; font-weight: 750; }
button.primary { color: white; background: #167263; }
button:disabled { cursor: not-allowed; opacity: .55; }
.query-id { margin-left: auto; color: #6a8085; font-family: monospace; font-size: .78rem; overflow-wrap: anywhere; }
.result-heading { display: flex; align-items: center; justify-content: space-between; gap: 1rem; }
.result-heading h2 { margin: 0; font-size: 1rem; }
.status { border-radius: 999px; padding: .25rem .6rem; color: #0d5b4e; background: #e5f4f0; font-size: .78rem; font-weight: 800; }
[role="alert"] { color: #a12626; overflow-wrap: anywhere; }
.notice { color: #276b52; }
.empty { color: #71868b; }
.truncated { color: #764b08; font-size: .84rem; font-weight: 700; }
.table-scroll { max-width: 100%; overflow: auto; }
table { width: 100%; border-collapse: collapse; font-size: .88rem; }
th, td { min-width: 8rem; border-bottom: 1px solid #e5ecee; padding: .65rem; text-align: left; vertical-align: top; }
th { color: #29474e; background: #f5f9fa; }
th small { display: block; margin-top: .2rem; color: #809196; font-weight: 400; }
@media (max-width: 760px) {
  .page-heading { align-items: start; flex-direction: column; }
  .selectors { grid-template-columns: 1fr; }
  .query-id { width: 100%; margin-left: 0; }
}
</style>
