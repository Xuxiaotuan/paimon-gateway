<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { createAuditClient } from '../services/audit'
import { createMetadataClient } from '../services/metadata'
import { createPolicyClient } from '../services/policies'
import { createQueryClient, type QuerySummary } from '../services/query'
import { useAuthStore } from '../stores/auth'

interface JobMetrics { total: number; running: number; terminal: number; failures: number }
interface MetadataMetrics { catalogs: number; schemas: number; tables: number; partial: boolean }

const MAX_CATALOGS_TO_EXPAND = 10
const MAX_SCHEMAS_TO_EXPAND = 30
const POLL_INTERVAL_MS = 30_000
const failureStates = new Set(['REJECTED', 'FAILED', 'CANCELLED', 'TIMEOUT', 'CLEANED'])
const auth = useAuthStore()
const queries = createQueryClient(auth.authenticatedFetch, auth.authenticatedFetchAbsolute)
const audits = createAuditClient(auth.authenticatedFetch)
const policiesClient = createPolicyClient(auth.authenticatedFetch)
const metadata = createMetadataClient(auth.authenticatedFetch)
const jobMetrics = ref<JobMetrics | null>(null)
const auditCount = ref<number | null>(null)
const policyCount = ref<number | null>(null)
const metadataMetrics = ref<MetadataMetrics | null>(null)
const errors = ref<string[]>([])
const freshness = ref('')
const loading = ref(true)
let generation = 0
let controller: AbortController | null = null
let timer: number | null = null

function clearTimer() {
  if (timer !== null) window.clearTimeout(timer)
  timer = null
}

function summarizeJobs(jobs: QuerySummary[]): JobMetrics {
  return {
    total: jobs.length,
    running: jobs.filter((job) => !job.terminal).length,
    terminal: jobs.filter((job) => job.terminal).length,
    failures: jobs.filter((job) => failureStates.has(job.status)).length,
  }
}

async function loadMetadataMetrics(signal: AbortSignal): Promise<MetadataMetrics> {
  const catalogs = await metadata.catalogs(signal)
  const catalogSample = catalogs.slice(0, MAX_CATALOGS_TO_EXPAND)
  let partial = catalogs.length > catalogSample.length
  let schemaCount = 0
  const schemaRefs: Array<{ catalog: string; schema: string }> = []
  const schemaResults = await Promise.allSettled(catalogSample.map(async (catalog) => ({
    catalog: catalog.name,
    schemas: await metadata.schemas(catalog.name, signal),
  })))
  for (const result of schemaResults) {
    if (result.status === 'rejected') {
      partial = true
      continue
    }
    schemaCount += result.value.schemas.length
    for (const schema of result.value.schemas) {
      schemaRefs.push({ catalog: result.value.catalog, schema: schema.name })
    }
  }
  const schemaSample = schemaRefs.slice(0, MAX_SCHEMAS_TO_EXPAND)
  if (schemaRefs.length > schemaSample.length) partial = true
  const tableResults = await Promise.allSettled(schemaSample.map((item) => (
    metadata.tables(item.catalog, item.schema, signal)
  )))
  let tableCount = 0
  for (const result of tableResults) {
    if (result.status === 'rejected') partial = true
    else tableCount += result.value.length
  }
  return { catalogs: catalogs.length, schemas: schemaCount, tables: tableCount, partial }
}

function schedule() {
  clearTimer()
  if (document.visibilityState === 'hidden') return
  timer = window.setTimeout(() => void refresh(), POLL_INTERVAL_MS)
}

async function refresh() {
  clearTimer()
  generation += 1
  const current = generation
  controller?.abort()
  const request = new AbortController()
  controller = request
  loading.value = true
  const results = await Promise.allSettled([
    queries.list(request.signal),
    audits.list({ limit: 100 }, request.signal),
    policiesClient.list(request.signal),
    loadMetadataMetrics(request.signal),
  ] as const)
  if (current !== generation || request.signal.aborted) return

  const partial: string[] = []
  if (results[0].status === 'fulfilled') jobMetrics.value = summarizeJobs(results[0].value)
  else { jobMetrics.value = null; partial.push('任务') }
  if (results[1].status === 'fulfilled') auditCount.value = results[1].value.length
  else { auditCount.value = null; partial.push('审计') }
  if (results[2].status === 'fulfilled') policyCount.value = results[2].value.length
  else { policyCount.value = null; partial.push('策略') }
  if (results[3].status === 'fulfilled') {
    metadataMetrics.value = results[3].value
    if (results[3].value.partial) partial.push('元数据（有界/部分）')
  } else {
    metadataMetrics.value = null
    partial.push('元数据')
  }
  errors.value = partial
  freshness.value = new Date().toISOString()
  loading.value = false
  schedule()
}

function onVisibilityChange() {
  if (document.visibilityState === 'hidden') {
    generation += 1
    controller?.abort()
    clearTimer()
    loading.value = false
  } else {
    void refresh()
  }
}

onMounted(() => {
  document.addEventListener('visibilitychange', onVisibilityChange)
  void refresh()
})
onBeforeUnmount(() => {
  generation += 1
  controller?.abort()
  clearTimer()
  document.removeEventListener('visibilitychange', onVisibilityChange)
})
</script>

<template>
  <section class="page">
    <header class="page-heading"><div><p class="eyebrow">BOUNDED OVERVIEW</p><h1>Dashboard</h1></div><button type="button" :disabled="loading" @click="refresh">立即刷新</button></header>
    <p class="scope">以下数据是当前授权范围内最近最多 100 条任务/审计及受限元数据遍历形成的有界快照，不代表全局或完整生产指标。</p>
    <p v-if="errors.length" role="alert">部分数据未加载：{{ errors.join('、') }}</p>
    <div class="cards" aria-label="运维概览">
      <article class="card"><h2>最近任务</h2><template v-if="jobMetrics"><strong>{{ jobMetrics.total }}</strong><p>运行中 {{ jobMetrics.running }} · 终态 {{ jobMetrics.terminal }} · 失败类 {{ jobMetrics.failures }}</p></template><p v-else>最近任务不可用</p></article>
      <article class="card"><h2>审计事件</h2><strong v-if="auditCount !== null">{{ auditCount }}</strong><p>{{ auditCount === null ? '最近审计不可用' : `最近审计 ${auditCount} 条` }}</p></article>
      <article class="card"><h2>生效策略</h2><strong v-if="policyCount !== null">{{ policyCount }}</strong><p>{{ policyCount === null ? '生效策略不可用' : `生效策略 ${policyCount} 条` }}</p></article>
      <article class="card"><h2>授权元数据</h2><template v-if="metadataMetrics"><strong>{{ metadataMetrics.tables }}</strong><p>{{ metadataMetrics.catalogs }} Catalog · {{ metadataMetrics.schemas }} Schema · {{ metadataMetrics.tables }} Table</p><small v-if="metadataMetrics.partial">遍历已达到边界或部分端点失败</small></template><p v-else>授权元数据不可用</p></article>
    </div>
    <p v-if="loading" aria-live="polite">正在刷新有界数据…</p>
    <p v-if="freshness" class="freshness">数据更新时间：{{ freshness }} · 页面可见时最快每 30 秒刷新</p>
  </section>
</template>

<style scoped>
.page { display: grid; gap: var(--space-md); }
.page-heading { display: grid; gap: var(--space-sm); }
.page-heading h1 { margin: var(--space-3xs) 0 0; font-size: clamp(var(--text-2xl), 4vw, 2.75rem); }
.eyebrow { margin: 0; color: var(--color-accent); font: 650 var(--text-xs)/1.4 var(--font-body); letter-spacing: var(--tracking-label); }
.scope, .freshness { max-width: 78ch; margin: 0; color: var(--color-muted); font-size: var(--text-sm); line-height: 1.6; }
.cards { display: grid; border: var(--rule-hair) solid var(--color-rule); border-radius: var(--radius-card); background: var(--color-surface); box-shadow: var(--shadow-card); }
.card { min-width: 0; padding: var(--space-md); border-block-end: var(--rule-hair) solid var(--color-rule); }
.card:last-child { border-block-end: 0; }
.card h2 { margin: 0 0 var(--space-lg); color: var(--color-muted); font: 650 var(--text-xs)/1.4 var(--font-body); letter-spacing: var(--tracking-label); text-transform: uppercase; }
.card strong { display: block; color: var(--color-ink); font: 600 clamp(2.25rem, 7vw, 3.5rem)/1 var(--font-display); letter-spacing: var(--tracking-display); }
.card p { margin: var(--space-sm) 0 0; color: var(--color-neutral); font-size: var(--text-sm); line-height: 1.5; }
.card small { display: block; margin-block-start: var(--space-2xs); color: var(--color-warning); }
button { justify-self: start; border: var(--rule-hair) solid var(--color-rule-2); border-radius: var(--radius-input); padding-inline: var(--space-sm); color: var(--color-ink-2); background: var(--color-surface); cursor: pointer; font-weight: 650; }
[role="alert"] { margin: 0; padding: var(--space-xs); border-inline-start: var(--rule-fine) solid var(--color-error); color: var(--color-error); background: var(--color-error-soft); }
@media (min-width: 40rem) { .cards { grid-template-columns: repeat(2, minmax(0, 1fr)); } .card:nth-child(odd) { border-inline-end: var(--rule-hair) solid var(--color-rule); } .card:nth-last-child(-n+2) { border-block-end: 0; } }
@media (min-width: 60rem) { .page-heading { grid-template-columns: minmax(0, 1fr) auto; align-items: end; } .page-heading button { justify-self: end; } }
@media (min-width: 82rem) { .cards { grid-template-columns: repeat(4, minmax(0, 1fr)); } .card { border-block-end: 0; border-inline-end: var(--rule-hair) solid var(--color-rule); } .card:last-child { border-inline-end: 0; } }
</style>
