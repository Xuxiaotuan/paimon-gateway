<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { ApiRequestError } from '../services/http'
import {
  createMetadataClient,
  RUNTIME_KINDS,
  type GridData,
  type RuntimeKind,
  type RuntimeReady,
} from '../services/metadata'
import { useAuthStore } from '../stores/auth'

interface TableNode {
  name: string
}

interface SchemaNode {
  name: string
  expanded: boolean
  loading: boolean
  tables: TableNode[] | null
}

interface CatalogNode {
  name: string
  expanded: boolean
  loading: boolean
  schemas: SchemaNode[] | null
}

interface SelectedTable {
  catalog: string
  schema: string
  table: string
}

const kindLabels: Record<RuntimeKind, string> = {
  snapshots: '快照',
  schemas: 'Schema 历史',
  options: '配置',
  partitions: '分区',
  files: '文件',
}

const auth = useAuthStore()
const metadata = createMetadataClient(auth.authenticatedFetch)
const componentController = new AbortController()
const catalogs = ref<CatalogNode[]>([])
const loadingCatalogs = ref(true)
const treeError = ref('')
const selected = ref<SelectedTable | null>(null)
const activeKind = ref<RuntimeKind>('snapshots')
const runtime = ref<RuntimeReady | null>(null)
const runtimeLoading = ref(false)
const runtimeError = ref('')
let runtimeController: AbortController | null = null
let runtimeGeneration = 0

function visibleError(error: unknown, fallback: string): string {
  if (error instanceof ApiRequestError) return error.message
  if (error instanceof Error && (error.message.includes('格式无效') || error.message.includes('轮询超时'))) {
    return error.message
  }
  return fallback
}

async function loadCatalogs() {
  loadingCatalogs.value = true
  treeError.value = ''
  try {
    const items = await metadata.catalogs(componentController.signal)
    catalogs.value = items.map((item) => ({
      name: item.name,
      expanded: false,
      loading: false,
      schemas: null,
    }))
  } catch (error) {
    if (!componentController.signal.aborted) treeError.value = visibleError(error, 'Catalog 加载失败')
  } finally {
    loadingCatalogs.value = false
  }
}

async function toggleCatalog(catalog: CatalogNode) {
  catalog.expanded = !catalog.expanded
  if (!catalog.expanded || catalog.schemas !== null || catalog.loading) return
  catalog.loading = true
  treeError.value = ''
  try {
    const items = await metadata.schemas(catalog.name, componentController.signal)
    catalog.schemas = items.map((item) => ({
      name: item.name,
      expanded: false,
      loading: false,
      tables: null,
    }))
  } catch (error) {
    if (!componentController.signal.aborted) treeError.value = visibleError(error, 'Schema 加载失败')
  } finally {
    catalog.loading = false
  }
}

async function toggleSchema(catalog: CatalogNode, schema: SchemaNode) {
  schema.expanded = !schema.expanded
  if (!schema.expanded || schema.tables !== null || schema.loading) return
  schema.loading = true
  treeError.value = ''
  try {
    const items = await metadata.tables(catalog.name, schema.name, componentController.signal)
    schema.tables = items.map((item) => ({ name: item.name }))
  } catch (error) {
    if (!componentController.signal.aborted) treeError.value = visibleError(error, 'Table 加载失败')
  } finally {
    schema.loading = false
  }
}

function cancelRuntime() {
  runtimeGeneration += 1
  runtimeController?.abort()
  runtimeController = null
}

async function loadRuntime() {
  if (selected.value === null) return
  cancelRuntime()
  const generation = runtimeGeneration
  const controller = new AbortController()
  runtimeController = controller
  runtime.value = null
  runtimeError.value = ''
  runtimeLoading.value = true
  const table = selected.value
  const kind = activeKind.value
  try {
    const result = await metadata.pollRuntime(
      table.catalog,
      table.schema,
      table.table,
      kind,
      controller.signal,
    )
    if (generation === runtimeGeneration && !controller.signal.aborted) runtime.value = result
  } catch (error) {
    if (generation === runtimeGeneration && !controller.signal.aborted) {
      runtimeError.value = visibleError(error, '运行态元数据加载失败')
    }
  } finally {
    if (generation === runtimeGeneration) runtimeLoading.value = false
  }
}

function selectTable(catalog: CatalogNode, schema: SchemaNode, table: TableNode) {
  selected.value = { catalog: catalog.name, schema: schema.name, table: table.name }
  activeKind.value = 'snapshots'
  void loadRuntime()
}

function selectKind(kind: RuntimeKind) {
  if (activeKind.value === kind) return
  activeKind.value = kind
  void loadRuntime()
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

function hasRows(data: GridData): boolean {
  return data.rows.length > 0
}

onMounted(() => void loadCatalogs())
onBeforeUnmount(() => {
  componentController.abort()
  cancelRuntime()
})
</script>

<template>
  <section class="metadata-page">
    <header class="page-heading">
      <div>
        <p class="eyebrow">AUTHORIZED METADATA</p>
        <h1>元数据浏览</h1>
      </div>
      <p>按需展开当前租户有权访问的 Paimon 表。</p>
    </header>

    <div class="metadata-layout">
      <aside class="tree-panel" aria-label="元数据树">
        <h2>Catalog</h2>
        <p v-if="loadingCatalogs" aria-live="polite">正在加载 Catalog…</p>
        <p v-else-if="catalogs.length === 0 && !treeError" class="empty">暂无可访问的 Catalog</p>
        <p v-if="treeError" role="alert">{{ treeError }}</p>
        <ul v-if="catalogs.length > 0" class="tree-root">
          <li v-for="catalog in catalogs" :key="catalog.name">
            <button
              type="button"
              class="tree-toggle"
              :aria-expanded="catalog.expanded"
              :aria-label="`${catalog.expanded ? '收起' : '展开'} Catalog ${catalog.name}`"
              @click="toggleCatalog(catalog)"
            >
              <span aria-hidden="true">{{ catalog.expanded ? '▾' : '▸' }}</span>
              {{ catalog.name }}
            </button>
            <p v-if="catalog.loading" class="tree-state">正在加载 Schema…</p>
            <ul v-if="catalog.expanded && catalog.schemas !== null">
              <li v-for="schema in catalog.schemas" :key="schema.name">
                <button
                  type="button"
                  class="tree-toggle schema"
                  :aria-expanded="schema.expanded"
                  :aria-label="`${schema.expanded ? '收起' : '展开'} Schema ${schema.name}`"
                  @click="toggleSchema(catalog, schema)"
                >
                  <span aria-hidden="true">{{ schema.expanded ? '▾' : '▸' }}</span>
                  {{ schema.name }}
                </button>
                <p v-if="schema.loading" class="tree-state">正在加载 Table…</p>
                <ul v-if="schema.expanded && schema.tables !== null">
                  <li v-for="table in schema.tables" :key="table.name">
                    <button
                      type="button"
                      class="table-button"
                      :class="{ selected: selected?.catalog === catalog.name && selected?.schema === schema.name && selected?.table === table.name }"
                      :aria-label="`查看表 ${table.name}`"
                      @click="selectTable(catalog, schema, table)"
                    >
                      {{ table.name }}
                    </button>
                  </li>
                  <li v-if="schema.tables.length === 0" class="tree-state">暂无可访问的 Table</li>
                </ul>
              </li>
              <li v-if="catalog.schemas.length === 0" class="tree-state">暂无可访问的 Schema</li>
            </ul>
          </li>
        </ul>
      </aside>

      <section class="detail-panel" aria-label="表运行态元数据">
        <div v-if="selected" class="table-context">
          <p class="eyebrow">SELECTED TABLE</p>
          <h2>{{ selected.catalog }} / {{ selected.schema }} / {{ selected.table }}</h2>
        </div>
        <div v-else class="empty detail-empty">从左侧选择一张表以查看运行态元数据。</div>

        <template v-if="selected">
          <div class="runtime-tabs" role="tablist" aria-label="运行态元数据类型">
            <button
              v-for="kind in RUNTIME_KINDS"
              :key="kind"
              type="button"
              role="tab"
              :aria-selected="activeKind === kind"
              :class="{ active: activeKind === kind }"
              @click="selectKind(kind)"
            >
              {{ kindLabels[kind] }}
            </button>
          </div>
          <p v-if="runtimeLoading" class="runtime-state" aria-live="polite">正在加载运行态元数据…</p>
          <p v-if="runtimeError" role="alert">{{ runtimeError }}</p>
          <div v-if="runtime" class="runtime-result">
            <div class="result-meta">
              <span v-if="runtime.data.truncated" class="badge">结果已截断</span>
              <span v-if="runtime.cachedAt">缓存时间：{{ runtime.cachedAt }}</span>
              <span v-if="runtime.expiresAt">过期时间：{{ runtime.expiresAt }}</span>
            </div>
            <p v-if="!hasRows(runtime.data)" class="empty">该类型暂无数据</p>
            <div v-else class="table-scroll">
              <table>
                <thead>
                  <tr>
                    <th v-for="(column, index) in runtime.data.columns" :key="`${column}-${index}`" scope="col">
                      {{ column }}
                      <small>{{ runtime.data.types[index] }}</small>
                    </th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="(row, rowIndex) in runtime.data.rows" :key="rowIndex">
                    <td v-for="(cell, cellIndex) in row" :key="cellIndex">{{ cellText(cell) }}</td>
                  </tr>
                </tbody>
              </table>
            </div>
          </div>
        </template>
      </section>
    </div>
  </section>
</template>

<style scoped>
.metadata-page { display: grid; gap: 1.25rem; }
.page-heading { display: flex; align-items: end; justify-content: space-between; gap: 1rem; }
.page-heading h1, .table-context h2 { margin: .2rem 0 0; }
.page-heading > p { max-width: 34rem; margin: 0; color: #557078; }
.eyebrow { margin: 0; color: #167263; font-size: .72rem; font-weight: 800; letter-spacing: .12em; }
.metadata-layout { display: grid; grid-template-columns: minmax(14rem, 19rem) minmax(0, 1fr); gap: 1rem; min-height: 34rem; }
.tree-panel, .detail-panel { border: 1px solid #d9e4e7; border-radius: .8rem; background: white; box-shadow: 0 8px 24px rgb(15 54 61 / 5%); }
.tree-panel { padding: 1rem; overflow: auto; }
.tree-panel h2 { margin: 0 0 .8rem; font-size: 1rem; }
ul { margin: 0; padding: 0; list-style: none; }
ul ul { padding-left: 1rem; }
.tree-toggle, .table-button { width: 100%; border: 0; border-radius: .4rem; padding: .45rem .5rem; color: #24434b; text-align: left; background: transparent; cursor: pointer; }
.tree-toggle:hover, .table-button:hover, .table-button.selected { color: #0d5b4e; background: #e8f4f1; }
.schema { color: #3d5960; }
.tree-state { margin: .25rem 0 .25rem 1.5rem; color: #71868b; font-size: .84rem; }
.detail-panel { min-width: 0; padding: 1.25rem; }
.detail-empty { display: grid; min-height: 28rem; place-items: center; }
.empty { color: #71868b; }
.runtime-tabs { display: flex; gap: .4rem; margin: 1.25rem 0 1rem; overflow-x: auto; }
.runtime-tabs button { border: 1px solid #cddcde; border-radius: 999px; padding: .45rem .8rem; color: #39575e; background: white; cursor: pointer; white-space: nowrap; }
.runtime-tabs button.active { border-color: #167263; color: white; background: #167263; }
.runtime-state { color: #557078; }
.result-meta { display: flex; flex-wrap: wrap; gap: .65rem 1rem; margin-bottom: .75rem; color: #627b81; font-size: .82rem; }
.badge { border-radius: 999px; padding: .2rem .5rem; color: #764b08; background: #fff0c7; font-weight: 700; }
.table-scroll { max-width: 100%; overflow: auto; }
table { width: 100%; border-collapse: collapse; font-size: .88rem; }
th, td { min-width: 8rem; border-bottom: 1px solid #e5ecee; padding: .65rem; text-align: left; vertical-align: top; }
th { color: #29474e; background: #f5f9fa; }
th small { display: block; margin-top: .2rem; color: #809196; font-weight: 400; }
[role="alert"] { color: #a12626; }
@media (max-width: 850px) {
  .page-heading { align-items: start; flex-direction: column; }
  .metadata-layout { grid-template-columns: 1fr; }
  .tree-panel { max-height: 22rem; }
  .detail-empty { min-height: 12rem; }
}
</style>
