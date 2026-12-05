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
.page { display: grid; gap: var(--space-sm); min-width: 0; }
.page-heading {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem 1rem;
  padding-bottom: 0.5rem;
  border-bottom: var(--rule-hair) solid var(--color-rule);
}
.page-heading h1 { margin: 0; font-size: var(--text-xl); }
.page-heading > p { margin: 0; color: var(--color-muted); font-size: var(--text-xs); }
.eyebrow { display: none; }
.filters {
  display: grid;
  gap: 0.625rem;
  align-items: end;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-card);
  padding: 0.75rem;
  background: var(--color-surface);
  box-shadow: var(--shadow-card);
}
label { display: grid; gap: 0.25rem; color: var(--color-muted); font-size: 0.72rem; font-weight: 600; }
input, select { min-width: 0; padding: 0 0.6rem; font-size: var(--text-sm); }
button {
  height: 2.125rem;
  min-height: 2.125rem;
  border: var(--rule-hair) solid var(--color-ink);
  border-radius: var(--radius-input);
  padding: 0 0.85rem;
  color: #ffffff;
  background: var(--color-ink);
  cursor: pointer;
  font-size: var(--text-xs);
  font-weight: 600;
}
button:hover { background: #27272a; }
.table-scroll { overflow: auto; border: var(--rule-hair) solid var(--color-rule); border-radius: var(--radius-card); background: var(--color-surface); box-shadow: var(--shadow-card); }
table { width: 100%; border-collapse: collapse; font-size: var(--text-xs); }
th, td { border-block-end: var(--rule-hair) solid var(--color-rule); padding: 0.55rem 0.75rem; text-align: start; vertical-align: top; }
th { color: var(--color-ink-2); background: var(--color-paper); font-weight: 600; white-space: nowrap; }
tbody tr:nth-child(even) { background: #fcfcfd; }
tbody tr:last-child td { border-block-end: 0; }
.mono { max-width: 16rem; font-family: var(--font-outlier); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.mono small { display: block; color: var(--color-muted); }
.summary { max-width: 24rem; font-family: var(--font-outlier); overflow-wrap: anywhere; }
.empty { color: var(--color-muted); font-size: var(--text-sm); }
[role="alert"] { margin: 0; padding: 0.6rem 0.75rem; border-radius: var(--radius-input); border: var(--rule-hair) solid #fecaca; color: var(--color-error); background: var(--color-error-soft); font-size: var(--text-xs); }
@media (hover: hover) and (pointer: fine) { tbody tr:hover { background: var(--color-accent-soft); } }
@media (min-width: 48rem) { .filters { grid-template-columns: 1fr 2fr 0.7fr auto; } }
</style>
