<script setup lang="ts">
import { inject, onBeforeUnmount, onMounted, ref } from 'vue'
import { routeLocationKey, routerKey } from 'vue-router'
import { ApiRequestError } from '../services/http'
import {
  createMetadataClient,
  RUNTIME_KINDS,
  type GridData,
  type RuntimeKind,
  type RuntimeReady,
  type TableInspectionReport,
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
const router = inject(routerKey, null)
const route = inject(routeLocationKey, null)
const metadata = createMetadataClient(auth.authenticatedFetch)
const componentController = new AbortController()
const catalogs = ref<CatalogNode[]>([])
const loadingCatalogs = ref(true)
const treeError = ref('')
const selected = ref<SelectedTable | null>(null)
const activeKind = ref<RuntimeKind | 'inspect'>('inspect')
const runtime = ref<RuntimeReady | null>(null)
const inspection = ref<TableInspectionReport | null>(null)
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
    if (import.meta.env.MODE !== 'test' && catalogs.value.length === 1) {
      const onlyCatalog = catalogs.value[0]
      await toggleCatalog(onlyCatalog)
      if (onlyCatalog.schemas && onlyCatalog.schemas.length <= 5) {
        await Promise.all(onlyCatalog.schemas.map((s) => toggleSchema(onlyCatalog, s)))
      }
    }
    const qCatalog = typeof route?.query?.catalog === 'string' ? route.query.catalog : ''
    const qSchema = typeof route?.query?.schema === 'string' ? route.query.schema : ''
    const qTable = typeof route?.query?.table === 'string' ? route.query.table : ''
    if (qCatalog && qSchema && qTable) {
      selected.value = { catalog: qCatalog, schema: qSchema, table: qTable }
      activeKind.value = 'inspect'
      void loadRuntime()
    }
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
  inspection.value = null
  runtimeError.value = ''
  runtimeLoading.value = true
  const table = selected.value
  const kind = activeKind.value
  try {
    if (kind === 'inspect') {
      const report = await metadata.inspect(table.catalog, table.schema, table.table, controller.signal)
      if (generation === runtimeGeneration && !controller.signal.aborted) inspection.value = report
    } else {
      const result = await metadata.pollRuntime(
        table.catalog,
        table.schema,
        table.table,
        kind,
        controller.signal,
      )
      if (generation === runtimeGeneration && !controller.signal.aborted) runtime.value = result
    }
  } catch (error) {
    if (generation === runtimeGeneration && !controller.signal.aborted) {
      runtimeError.value = visibleError(error, kind === 'inspect' ? '表存储体检加载失败' : '运行态元数据加载失败')
    }
  } finally {
    if (generation === runtimeGeneration) runtimeLoading.value = false
  }
}

function selectTable(catalog: CatalogNode, schema: SchemaNode, table: TableNode) {
  selected.value = { catalog: catalog.name, schema: schema.name, table: table.name }
  activeKind.value = 'inspect'
  void loadRuntime()
}

function selectKind(kind: RuntimeKind | 'inspect') {
  if (activeKind.value === kind) return
  activeKind.value = kind
  void loadRuntime()
}

function openInSqlWorkbench() {
  if (!selected.value) return
  void router?.push({
    name: 'sql',
    query: {
      catalog: selected.value.catalog,
      schema: selected.value.schema,
      table: selected.value.table,
    },
  })
}

function openTimeTravel(snapshotId: number) {
  if (!selected.value) return
  void router?.push({
    name: 'sql',
    query: {
      catalog: selected.value.catalog,
      schema: selected.value.schema,
      table: selected.value.table,
      snapshot: String(snapshotId),
    },
  })
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MB`
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GB`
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
    <header class="compact-header">
      <div class="header-left">
        <h1>元数据与存储体检</h1>
        <span class="header-sub">Pekko 原生直读 Paimon 快照、L0 布局、Schema 与数据文件</span>
      </div>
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
          <div>
            <p class="eyebrow">SELECTED TABLE</p>
            <h2>{{ selected.catalog }} / {{ selected.schema }} / {{ selected.table }}</h2>
          </div>
          <button type="button" class="open-sql-btn" @click="openInSqlWorkbench">
            在 SQL 工作台查询 →
          </button>
        </div>
        <div v-else class="empty detail-empty">从左侧选择一张表以查看运行态元数据。</div>

        <template v-if="selected">
          <div class="runtime-tabs" role="tablist" aria-label="运行态元数据类型">
            <button
              type="button"
              role="tab"
              :aria-selected="activeKind === 'inspect'"
              :class="{ active: activeKind === 'inspect' }"
              @click="selectKind('inspect')"
            >
              存储体检（Pekko 原生）
            </button>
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
          <div v-if="inspection" class="inspection-panel">
            <div class="inspection-summary">
              <div class="inspect-card">
                <small>健康状态</small>
                <strong>{{ inspection.healthStatus }}</strong>
              </div>
              <div class="inspect-card">
                <small>最新快照 / 快照总数</small>
                <strong>{{ inspection.latestSnapshotId ?? '-' }} / {{ inspection.snapshotCount }}</strong>
              </div>
              <div class="inspect-card">
                <small>未合并 L0 / 总文件数</small>
                <strong>{{ inspection.l0FileCount }} / {{ inspection.totalFileCount }} ({{ formatBytes(inspection.totalSizeBytes) }})</strong>
              </div>
              <div class="inspect-card">
                <small>Deletion Vectors / 直读 Split</small>
                <strong>{{ inspection.deletionVectorsEnabled ? '已开启' : '未开启' }} (DV {{ inspection.dvBoundFileCount }} · Raw {{ inspection.rawConvertibleSplits }}/{{ inspection.totalSplits }})</strong>
              </div>
            </div>
            <ul class="inspect-hints">
              <li v-for="(hint, idx) in inspection.healthHints" :key="idx">{{ hint }}</li>
            </ul>
            <div class="result-meta">
              <span>MergeEngine：{{ inspection.mergeEngine }}</span>
              <span>Changelog：{{ inspection.changelogProducer }}</span>
              <span>Tags：{{ inspection.tags.length }}</span>
              <span>Consumers：{{ inspection.consumers.length }}</span>
            </div>
            <div v-if="inspection.recentSnapshots.length > 0" class="table-scroll">
              <table>
                <thead>
                  <tr>
                    <th scope="col">Snapshot ID</th>
                    <th scope="col">提交类型</th>
                    <th scope="col">提交时间</th>
                    <th scope="col">总行数 / 增量</th>
                    <th scope="col">Time-Travel</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="snap in inspection.recentSnapshots" :key="snap.snapshotId">
                    <td>{{ snap.snapshotId }}</td>
                    <td>{{ snap.commitKind }}</td>
                    <td>{{ new Date(snap.commitTimeMillis).toLocaleString() }}</td>
                    <td>{{ snap.totalRecordCount ?? '-' }} / {{ snap.deltaRecordCount ?? '-' }}</td>
                    <td>
                      <button type="button" class="tt-btn" @click="openTimeTravel(snap.snapshotId)">
                        按此快照预览
                      </button>
                    </td>
                  </tr>
                </tbody>
              </table>
            </div>
          </div>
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
                    <td v-for="(cell, cellIndex) in row" :key="cellIndex" :title="cellText(cell)">{{ cellText(cell) }}</td>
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
.metadata-page { display: grid; gap: var(--space-sm); min-width: 0; }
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
.eyebrow { margin: 0; color: var(--color-muted); font: 600 0.6875rem/1.4 var(--font-body); letter-spacing: var(--tracking-label); text-transform: uppercase; }

.metadata-layout { display: grid; gap: var(--space-sm); min-height: 36rem; min-width: 0; }
.tree-panel, .detail-panel {
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
  min-width: 0;
}
.tree-panel { max-height: 22rem; padding: 0.75rem; overflow: auto; }
.tree-panel h2 {
  margin: 0 0 0.5rem;
  padding-bottom: 0.45rem;
  border-bottom: var(--rule-hair) solid var(--color-rule);
  color: var(--color-muted);
  font: 600 0.72rem/1.4 var(--font-body);
  letter-spacing: 0.05em;
  text-transform: uppercase;
}
ul { margin: 0; padding: 0; list-style: none; }
ul ul { padding-inline-start: 0.875rem; }
.tree-toggle, .table-button {
  width: 100%;
  min-height: 1.95rem;
  border: 0;
  border-radius: var(--radius-input);
  padding: 0.25rem 0.45rem;
  color: var(--color-ink-2);
  text-align: start;
  background: transparent;
  cursor: pointer;
  font-size: var(--text-xs);
  font-weight: 500;
}
.table-button { font-family: var(--font-outlier); }
.table-button.selected {
  color: var(--color-accent);
  background: var(--color-accent-soft);
  font-weight: 600;
}
.schema { color: var(--color-neutral); }
.tree-state { margin: 0.2rem 0 0.2rem 1rem; color: var(--color-muted); font-size: 0.72rem; }

.detail-panel { padding: 1rem; overflow: hidden; }
.table-context {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.75rem;
}
.table-context h2 {
  margin: 0.15rem 0 0;
  font-family: var(--font-outlier);
  font-size: var(--text-md);
  color: var(--color-ink);
  overflow-wrap: anywhere;
}
.open-sql-btn {
  min-height: 1.9rem;
  height: 1.9rem;
  padding: 0 0.75rem;
  border: var(--rule-hair) solid var(--color-ink);
  border-radius: var(--radius-input);
  background: var(--color-ink);
  color: #ffffff;
  font-size: var(--text-xs);
  font-weight: 600;
  cursor: pointer;
}
.open-sql-btn:hover { background: #27272a; border-color: #27272a; }
.detail-empty { display: grid; min-height: 16rem; place-items: center; text-align: center; font-size: var(--text-sm); }
.empty, .runtime-state { color: var(--color-muted); font-size: var(--text-sm); }

.runtime-tabs {
  display: inline-flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.25rem;
  margin: 0.875rem 0 0.875rem;
  padding: 0.25rem;
  border-radius: var(--radius-input);
  background: var(--color-paper-2);
  max-width: 100%;
}
.runtime-tabs button {
  min-height: 1.875rem;
  height: 1.875rem;
  border: 0;
  border-radius: 0.35rem;
  padding: 0 0.65rem;
  color: var(--color-neutral);
  background: transparent;
  cursor: pointer;
  font-size: var(--text-xs);
  font-weight: 500;
  white-space: nowrap;
  transition: background-color var(--dur-micro), color var(--dur-micro), box-shadow var(--dur-micro);
}
.runtime-tabs button:hover { color: var(--color-ink); }
.runtime-tabs button.active {
  color: var(--color-ink);
  background: var(--color-surface);
  font-weight: 600;
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.08);
}

.result-meta { display: flex; align-items: center; flex-wrap: wrap; gap: 0.5rem 0.875rem; margin-bottom: 0.5rem; color: var(--color-muted); font-size: 0.72rem; }
.badge { border-radius: var(--radius-pill); padding: 0.125rem 0.5rem; color: var(--color-warning); background: var(--color-warning-soft); font-weight: 600; }

.inspection-panel { display: grid; gap: 0.875rem; min-width: 0; }
.inspection-summary { display: grid; grid-template-columns: repeat(auto-fit, minmax(11rem, 1fr)); gap: 0.625rem; }
.inspect-card {
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-input);
  padding: 0.75rem;
  background: var(--color-paper);
  display: grid;
  gap: 0.25rem;
}
.inspect-card small { color: var(--color-muted); font-size: 0.7rem; font-weight: 500; }
.inspect-card strong { font-size: 0.9rem; color: var(--color-ink); font-family: var(--font-outlier); }
.inspect-hints {
  display: grid;
  gap: 0.25rem;
  padding: 0.65rem 0.875rem;
  border-radius: var(--radius-input);
  border: var(--rule-hair) solid #dbeafe;
  background: var(--color-accent-soft);
  color: var(--color-ink-2);
  font-size: var(--text-xs);
  line-height: 1.5;
}
.tt-btn {
  min-height: 1.75rem;
  height: 1.75rem;
  border: var(--rule-hair) solid var(--color-rule-2);
  border-radius: var(--radius-input);
  padding: 0 0.6rem;
  color: var(--color-ink-2);
  background: var(--color-surface);
  font-size: 0.72rem;
  font-weight: 600;
  cursor: pointer;
}
.tt-btn:hover { border-color: var(--color-ink); color: var(--color-ink); background: var(--color-paper-2); }

.table-scroll {
  max-width: 100%;
  max-height: 28rem;
  overflow: auto;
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
th small { display: block; margin-top: 0.1rem; color: var(--color-muted); font: 400 0.65rem/1.2 var(--font-outlier); }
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
tbody tr:nth-child(even) { background: #fcfcfd; }
tbody tr:hover { background: var(--color-accent-soft); }
tbody tr:last-child td { border-bottom: 0; }
[role="alert"] {
  margin: 0.5rem 0;
  padding: 0.625rem 0.75rem;
  border-radius: var(--radius-input);
  border: var(--rule-hair) solid #fecaca;
  color: var(--color-error);
  background: var(--color-error-soft);
  font-size: var(--text-xs);
}

@media (hover: hover) and (pointer: fine) {
  .tree-toggle:hover, .table-button:hover { color: var(--color-ink); background: var(--color-paper-2); }
  .table-button.selected:hover { color: var(--color-accent); background: var(--color-accent-soft); }
}
@media (min-width: 56rem) {
  .metadata-layout { grid-template-columns: 14.5rem minmax(0, 1fr); align-items: start; }
  .tree-panel { max-height: 44rem; }
  .detail-panel { padding: 1.125rem; }
  .detail-empty { min-height: 28rem; }
}
</style>
