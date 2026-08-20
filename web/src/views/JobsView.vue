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
            <td><span class="status">{{ job.status }}</span></td>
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
.page { display: grid; gap: 1rem; }
.page-heading { display: flex; align-items: end; justify-content: space-between; gap: 1rem; }
.page-heading h1 { margin: .2rem 0 0; }
.eyebrow { margin: 0; color: #167263; font-size: .72rem; font-weight: 800; letter-spacing: .12em; }
.controls { display: flex; align-items: center; flex-wrap: wrap; gap: .8rem; }
.controls label { display: flex; align-items: center; gap: .35rem; color: #47636a; }
button { border: 1px solid #167263; border-radius: .45rem; padding: .5rem .8rem; color: #0d5b4e; background: white; cursor: pointer; font-weight: 700; }
.scope, .freshness, .empty { color: #667d83; }
.table-scroll { overflow: auto; border: 1px solid #d9e4e7; border-radius: .8rem; background: white; }
table { width: 100%; border-collapse: collapse; font-size: .86rem; }
th, td { border-bottom: 1px solid #e5ecee; padding: .75rem; text-align: left; vertical-align: top; }
th { color: #29474e; background: #f5f9fa; white-space: nowrap; }
.mono { max-width: 20rem; font-family: monospace; overflow-wrap: anywhere; }
.status { border-radius: 999px; padding: .2rem .5rem; color: #0d5b4e; background: #e5f4f0; font-weight: 800; }
a { color: #0d6657; font-weight: 700; }
[role="alert"] { color: #a12626; }
@media (max-width: 760px) { .page-heading { align-items: start; flex-direction: column; } }
</style>
