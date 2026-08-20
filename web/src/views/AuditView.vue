<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { AUDIT_EVENT_TYPES, createAuditClient, type AuditEvent, type AuditEventType } from '../services/audit'
import { ApiRequestError } from '../services/http'
import { useAuthStore } from '../stores/auth'

const auth = useAuthStore()
const client = createAuditClient(auth.authenticatedFetch)
const events = ref<AuditEvent[]>([])
const eventType = ref<AuditEventType | ''>('')
const queryId = ref('')
const limit = ref<25 | 50 | 100 | 500>(100)
const loading = ref(true)
const errorMessage = ref('')
let generation = 0
let controller: AbortController | null = null

async function loadEvents() {
  generation += 1
  const current = generation
  controller?.abort()
  const request = new AbortController()
  controller = request
  loading.value = true
  errorMessage.value = ''
  try {
    const result = await client.list({
      eventType: eventType.value || undefined,
      queryId: queryId.value || undefined,
      limit: limit.value,
    }, request.signal)
    if (current === generation && !request.signal.aborted) events.value = result
  } catch (error) {
    if (current === generation && !request.signal.aborted) {
      errorMessage.value = error instanceof ApiRequestError ? error.message : '审计事件加载失败'
    }
  } finally {
    if (current === generation) loading.value = false
  }
}

onMounted(() => void loadEvents())
onBeforeUnmount(() => {
  generation += 1
  controller?.abort()
})
</script>

<template>
  <section class="page">
    <header class="page-heading"><div><p class="eyebrow">IMMUTABLE AUDIT</p><h1>审计</h1></div><p>事件由 JWT 租户上下文隔离，仅提供后端支持的筛选项。</p></header>
    <form class="filters" aria-label="审计筛选" @submit.prevent="loadEvents">
      <label>事件类型<select v-model="eventType"><option value="">全部事件</option><option v-for="type in AUDIT_EVENT_TYPES" :key="type" :value="type">{{ type }}</option></select></label>
      <label>Query ID<input v-model="queryId" autocomplete="off" placeholder="可选 UUID"></label>
      <label>条数<select v-model.number="limit"><option :value="25">25</option><option :value="50">50</option><option :value="100">100</option><option :value="500">500</option></select></label>
      <button type="submit">应用筛选</button>
    </form>
    <p v-if="errorMessage" role="alert">{{ errorMessage }}</p>
    <p v-if="loading" aria-live="polite">正在加载审计事件…</p>
    <p v-else-if="events.length === 0 && !errorMessage" class="empty">暂无审计事件</p>
    <div v-else class="table-scroll">
      <table aria-label="审计事件">
        <thead><tr><th>时间</th><th>事件</th><th>Query</th><th>SQL 摘要</th><th>结果</th></tr></thead>
        <tbody>
          <tr v-for="event in events" :key="event.auditId">
            <td><time :datetime="event.createdAt">{{ event.createdAt }}</time></td>
            <td><strong>{{ event.eventType }}</strong></td>
            <td class="mono">{{ event.queryId ?? '—' }}<small v-if="event.attempt !== undefined">attempt {{ event.attempt }}</small></td>
            <td class="summary">{{ event.sqlSummary }}</td>
            <td>{{ event.detail }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </section>
</template>

<style scoped>
.page { display: grid; gap: 1rem; }.page-heading { display: flex; align-items: end; justify-content: space-between; gap: 1rem; }.page-heading h1 { margin: .2rem 0 0; }.page-heading > p { max-width: 34rem; margin: 0; color: #557078; }
.eyebrow { margin: 0; color: #167263; font-size: .72rem; font-weight: 800; letter-spacing: .12em; }.filters { display: grid; grid-template-columns: 1fr 2fr .7fr auto; gap: .7rem; align-items: end; border: 1px solid #d9e4e7; border-radius: .8rem; padding: 1rem; background: white; }label { display: grid; gap: .35rem; color: #36535a; font-size: .84rem; font-weight: 700; }input,select { min-width: 0; border: 1px solid #b9cbcf; border-radius: .4rem; padding: .55rem; background: white; }button { border: 1px solid #167263; border-radius: .4rem; padding: .55rem .8rem; color: white; background: #167263; cursor: pointer; font-weight: 700; }
.table-scroll { overflow: auto; border: 1px solid #d9e4e7; border-radius: .8rem; background: white; }table { width: 100%; border-collapse: collapse; font-size: .84rem; }th,td { border-bottom: 1px solid #e5ecee; padding: .7rem; text-align: left; vertical-align: top; }th { color: #29474e; background: #f5f9fa; }.mono { max-width: 18rem; font-family: monospace; overflow-wrap: anywhere; }.mono small { display: block; color: #72878c; }.summary { max-width: 26rem; overflow-wrap: anywhere; }.empty { color: #667d83; }[role="alert"] { color: #a12626; }
@media (max-width: 760px) { .page-heading { align-items: start; flex-direction: column; }.filters { grid-template-columns: 1fr; } }
</style>
