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
.page { display: grid; gap: var(--space-md); }
.page-heading { display: grid; gap: var(--space-xs); }
.page-heading h1 { margin: var(--space-3xs) 0 0; font-size: clamp(var(--text-2xl), 4vw, 2.75rem); }
.page-heading > p { max-width: 54ch; margin: 0; color: var(--color-neutral); line-height: 1.55; }
.eyebrow { margin: 0; color: var(--color-accent); font: 650 var(--text-xs)/1.4 var(--font-body); letter-spacing: var(--tracking-label); }
.filters { display: grid; gap: var(--space-xs); align-items: end; border: var(--rule-hair) solid var(--color-rule); border-radius: var(--radius-card); padding: var(--space-sm); background: var(--color-surface); box-shadow: var(--shadow-card); }
label { display: grid; gap: var(--space-2xs); color: var(--color-neutral); font-size: var(--text-sm); font-weight: 650; }
input, select { min-width: 0; padding-inline: var(--space-xs); }
button { border: var(--rule-hair) solid var(--color-accent); border-radius: var(--radius-input); padding-inline: var(--space-sm); color: var(--color-accent-ink); background: var(--color-accent); cursor: pointer; font-weight: 700; }
.table-scroll { overflow: auto; border: var(--rule-hair) solid var(--color-rule); border-radius: var(--radius-card); background: var(--color-surface); box-shadow: var(--shadow-card); }
table { width: 100%; border-collapse: collapse; font-size: var(--text-sm); }
th, td { border-block-end: var(--rule-hair) solid var(--color-rule); padding: var(--space-xs); text-align: start; vertical-align: top; }
th { color: var(--color-muted); background: var(--color-paper-2); font: 650 var(--text-xs)/1.4 var(--font-body); white-space: nowrap; }
tbody tr:last-child td { border-block-end: 0; }
.mono { max-width: 18rem; font-family: var(--font-outlier); font-size: var(--text-xs); overflow-wrap: anywhere; }
.mono small { display: block; color: var(--color-muted); }.summary { max-width: 26rem; overflow-wrap: anywhere; }.empty { color: var(--color-muted); }
[role="alert"] { margin: 0; padding: var(--space-xs); border-inline-start: var(--rule-fine) solid var(--color-error); color: var(--color-error); background: var(--color-error-soft); }
@media (hover: hover) and (pointer: fine) { tbody tr:hover { background: var(--color-paper-2); } button:hover { background: var(--color-accent-hover); } }
@media (min-width: 48rem) { .page-heading { grid-template-columns: minmax(0, 1fr) minmax(18rem, 34rem); align-items: end; } .page-heading > p { justify-self: end; } .filters { grid-template-columns: 1fr 2fr 0.7fr auto; padding: var(--space-md); } }
</style>
