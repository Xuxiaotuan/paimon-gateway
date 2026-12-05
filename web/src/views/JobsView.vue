<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { ApiRequestError } from '../services/http'
import { createQueryClient, type QuerySummary } from '../services/query'
import { useAuthStore } from '../stores/auth'

const auth = useAuthStore()
const queries = createQueryClient(auth.authenticatedFetch, auth.authenticatedFetchAbsolute)
const jobs = ref<QuerySummary[]>([])
const loading = ref(false)
const errorMessage = ref('')
const refreshedAt = ref('')
const autoRefresh = ref(false)
let generation = 0
let controller: AbortController | null = null
let timer: number | null = null

function clearTimer() {
  if (timer !== null) window.clearTimeout(timer)
  timer = null
}

function scheduleRefresh() {
  clearTimer()
  if (!autoRefresh.value || document.visibilityState === 'hidden') return
  timer = window.setTimeout(() => void refresh(), 10_000)
}

function visibleError(error: unknown): string {
  return error instanceof ApiRequestError ? error.message : '任务列表加载失败'
}

async function refresh() {
  clearTimer()
  generation += 1
  const current = generation
  controller?.abort()
  const request = new AbortController()
  controller = request
  loading.value = true
  errorMessage.value = ''
  try {
    const result = await queries.list(request.signal)
    if (current !== generation || request.signal.aborted) return
    jobs.value = result
    refreshedAt.value = new Date().toISOString()
  } catch (error) {
    if (current === generation && !request.signal.aborted) errorMessage.value = visibleError(error)
  } finally {
    if (current === generation) {
      loading.value = false
      scheduleRefresh()
    }
  }
}

function onVisibilityChange() {
  if (document.visibilityState === 'hidden') clearTimer()
  else scheduleRefresh()
}

watch(autoRefresh, scheduleRefresh)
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
    <header class="page-heading">
      <div><p class="eyebrow">OWNER-SCOPED JOBS</p><h1>任务</h1></div>
      <div class="controls">
        <label><input v-model="autoRefresh" type="checkbox">每 10 秒自动刷新</label>
        <button type="button" @click="refresh">刷新任务</button>
      </div>
    </header>
    <p class="scope">仅显示当前登录用户最近最多 100 条任务，不包含 SQL、结果路径或内部资源信息。</p>
    <p v-if="errorMessage" role="alert">{{ errorMessage }}</p>
    <p v-if="loading" aria-live="polite">正在加载任务…</p>
    <p v-else-if="jobs.length === 0 && !errorMessage" class="empty">暂无任务</p>
    <div v-else class="table-scroll">
      <table aria-label="任务列表">
        <thead><tr><th>Query ID</th><th>状态</th><th>类型</th><th>Catalog / Schema</th><th>更新时间</th><th>操作</th></tr></thead>
        <tbody>
          <tr v-for="job in jobs" :key="`${job.queryId}-${job.attempt}`">
            <td class="mono">{{ job.queryId }}</td>
            <td><span class="status" :data-status="job.status">{{ job.status }}</span></td>
            <td>{{ job.intent }}</td>
            <td>{{ job.catalog }} / {{ job.schema }}</td>
            <td><time :datetime="job.updatedAt">{{ job.updatedAt }}</time></td>
            <td><a :href="`/jobs/${encodeURIComponent(job.queryId)}?attempt=${job.attempt}`">查看详情</a></td>
          </tr>
        </tbody>
      </table>
    </div>
    <p v-if="refreshedAt" class="freshness">最近刷新：{{ refreshedAt }}</p>
  </section>
</template>

<style scoped>
.page { display: grid; gap: var(--space-md); }
.page-heading { display: grid; gap: var(--space-sm); }
.page-heading h1 { margin: var(--space-3xs) 0 0; font-size: clamp(var(--text-2xl), 4vw, 2.75rem); }
.eyebrow { margin: 0; color: var(--color-accent); font: 650 var(--text-xs)/1.4 var(--font-body); letter-spacing: var(--tracking-label); }
.controls { display: flex; align-items: center; flex-wrap: wrap; gap: var(--space-xs); }
.controls label { min-height: 2.75rem; display: flex; align-items: center; gap: var(--space-2xs); color: var(--color-neutral); font-size: var(--text-sm); }
.controls input { accent-color: var(--color-accent); }
button { border: var(--rule-hair) solid var(--color-rule-2); border-radius: var(--radius-input); padding-inline: var(--space-sm); color: var(--color-ink-2); background: var(--color-surface); cursor: pointer; font-weight: 650; }
.scope, .freshness, .empty { max-width: 78ch; margin: 0; color: var(--color-muted); font-size: var(--text-sm); line-height: 1.6; }
.table-scroll { overflow: auto; border: var(--rule-hair) solid var(--color-rule); border-radius: var(--radius-card); background: var(--color-surface); box-shadow: var(--shadow-card); }
table { width: 100%; border-collapse: collapse; font-size: var(--text-sm); }
th, td { border-block-end: var(--rule-hair) solid var(--color-rule); padding: var(--space-xs); text-align: start; vertical-align: middle; }
th { color: var(--color-muted); background: var(--color-paper-2); font: 650 var(--text-xs)/1.4 var(--font-body); letter-spacing: 0.02em; white-space: nowrap; }
tbody tr:last-child td { border-block-end: 0; }
.mono { max-width: 20rem; font-family: var(--font-outlier); font-size: var(--text-xs); overflow-wrap: anywhere; }
.status { border-radius: var(--radius-pill); padding: var(--space-3xs) var(--space-2xs); color: var(--color-accent-hover); background: var(--color-accent-soft); font: 650 var(--text-xs)/1.4 var(--font-body); }
.status[data-status="FINISHED"] { color: var(--color-success); background: var(--color-success-soft); }
.status[data-status="FAILED"], .status[data-status="REJECTED"], .status[data-status="TIMEOUT"] { color: var(--color-error); background: var(--color-error-soft); }
.status[data-status="CANCELLED"], .status[data-status="CLEANED"] { color: var(--color-neutral); background: var(--color-paper-3); }
a { color: var(--color-accent-hover); font-weight: 650; }
[role="alert"] { margin: 0; padding: var(--space-xs); border-inline-start: var(--rule-fine) solid var(--color-error); color: var(--color-error); background: var(--color-error-soft); }
@media (hover: hover) and (pointer: fine) { tbody tr:hover { background: var(--color-paper-2); } }
@media (min-width: 52rem) { .page-heading { grid-template-columns: minmax(0, 1fr) auto; align-items: end; } .controls { justify-content: flex-end; } }
</style>
