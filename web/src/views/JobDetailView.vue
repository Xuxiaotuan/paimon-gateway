<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { ApiRequestError } from '../services/http'
import { createQueryClient, type QuerySummary } from '../services/query'
import { useAuthStore } from '../stores/auth'

const route = useRoute()
const auth = useAuthStore()
const queries = createQueryClient(auth.authenticatedFetch, auth.authenticatedFetchAbsolute)
const job = ref<QuerySummary | null>(null)
const loading = ref(false)
const actionBusy = ref(false)
const errorMessage = ref('')
const notice = ref('')
const publicationState = ref<'none' | 'waiting' | 'expired'>('none')
let generation = 0
let controller: AbortController | null = null
let statusController: AbortController | null = null
let statusRequestSequence = 0
let statusTimer: number | null = null
let publicationAttempts = 0
const objectUrls = new Map<string, number | null>()
const PUBLICATION_RECHECK_INTERVAL = 5_000
const PUBLICATION_RECHECK_LIMIT = 12

function clearStatusTimer() {
  if (statusTimer !== null) window.clearTimeout(statusTimer)
  statusTimer = null
}

function revokeObjectUrl(url: string) {
  const timer = objectUrls.get(url)
  if (timer !== null && timer !== undefined) window.clearTimeout(timer)
  if (!objectUrls.delete(url)) return
  URL.revokeObjectURL(url)
}

function scheduleRevoke(url: string) {
  if (!objectUrls.has(url)) return
  objectUrls.set(url, window.setTimeout(() => revokeObjectUrl(url), 0))
}

function routeIdentity(): { queryId: string; attempt: number } | null {
  const queryId = typeof route.params.queryId === 'string' ? route.params.queryId.trim() : ''
  const rawAttempt = Array.isArray(route.query.attempt) ? route.query.attempt[0] : route.query.attempt
  const attempt = rawAttempt === undefined ? 0 : Number(rawAttempt)
  return queryId && Number.isInteger(attempt) && attempt >= 0 ? { queryId, attempt } : null
}

function current(currentGeneration: number, request: AbortController): boolean {
  return generation === currentGeneration && !request.signal.aborted
}

function currentStatus(currentGeneration: number, sequence: number, request: AbortController): boolean {
  return generation === currentGeneration
    && statusRequestSequence === sequence
    && statusController === request
    && !request.signal.aborted
}

function retireStatusRequest() {
  statusRequestSequence += 1
  statusController?.abort()
  statusController = null
}

function awaitingPublication(): boolean {
  return job.value?.status === 'FINISHED' && job.value.terminal && !job.value.downloadable
}

function updatePublicationState() {
  if (!awaitingPublication()) {
    publicationAttempts = 0
    publicationState.value = 'none'
    return
  }
  publicationState.value = publicationAttempts >= PUBLICATION_RECHECK_LIMIT ? 'expired' : 'waiting'
}

function scheduleStatus(currentGeneration: number) {
  clearStatusTimer()
  if (generation !== currentGeneration || document.visibilityState !== 'visible' || job.value === null) return
  let delay = 10_000
  let publicationAttempt = false
  if (job.value.terminal) {
    if (!awaitingPublication() || publicationAttempts >= PUBLICATION_RECHECK_LIMIT) return
    delay = PUBLICATION_RECHECK_INTERVAL
    publicationAttempt = true
  }
  statusTimer = window.setTimeout(() => {
    statusTimer = null
    void refreshStatus(currentGeneration, publicationAttempt)
  }, delay)
}

async function refreshStatus(currentGeneration: number, publicationAttempt = false) {
  const identity = routeIdentity()
  if (identity === null || generation !== currentGeneration || document.visibilityState !== 'visible') return
  clearStatusTimer()
  statusController?.abort()
  const request = new AbortController()
  const sequence = statusRequestSequence + 1
  statusRequestSequence = sequence
  statusController = request
  if (publicationAttempt) publicationAttempts += 1
  try {
    const status = await queries.status(identity.queryId, request.signal, identity.attempt)
    if (!currentStatus(currentGeneration, sequence, request) || job.value === null) return
    job.value = { ...job.value, ...status }
    updatePublicationState()
    statusController = null
    scheduleStatus(currentGeneration)
  } catch (error) {
    if (!currentStatus(currentGeneration, sequence, request)) return
    errorMessage.value = visibleError(error, '任务状态刷新失败')
    updatePublicationState()
    statusController = null
    scheduleStatus(currentGeneration)
  }
}

function refreshStatusNow() {
  if (controller === null || job.value === null) return
  errorMessage.value = ''
  void refreshStatus(generation)
}

function handleVisibilityChange() {
  clearStatusTimer()
  retireStatusRequest()
  if (document.visibilityState === 'visible' && job.value !== null) void refreshStatus(generation)
}

function visibleError(error: unknown, fallback: string): string {
  if (error instanceof ApiRequestError) {
    if (error.status === 410) return '结果已过期或不可用'
    return error.message
  }
  if (error instanceof Error && error.message === '下载地址无效') return error.message
  return fallback
}

async function loadDetail(preserveMessage = false) {
  clearStatusTimer()
  retireStatusRequest()
  publicationAttempts = 0
  publicationState.value = 'none'
  generation += 1
  const currentGeneration = generation
  controller?.abort()
  const request = new AbortController()
  controller = request
  const identity = routeIdentity()
  actionBusy.value = false
  job.value = null
  loading.value = true
  if (!preserveMessage) errorMessage.value = ''
  notice.value = ''
  if (identity === null) {
    errorMessage.value = '任务地址无效'
    loading.value = false
    return
  }
  try {
    const result = await queries.detail(identity.queryId, identity.attempt, request.signal)
    if (!current(currentGeneration, request)) return
    job.value = result
    updatePublicationState()
    scheduleStatus(currentGeneration)
  } catch (error) {
    if (current(currentGeneration, request)) errorMessage.value = visibleError(error, '任务详情加载失败')
  } finally {
    if (currentGeneration === generation) loading.value = false
  }
}

async function cancelTask() {
  if (job.value === null || job.value.terminal || actionBusy.value) return
  const identity = routeIdentity()
  if (identity === null || controller === null) return
  const request = controller
  const actionGeneration = generation
  actionBusy.value = true
  errorMessage.value = ''
  try {
    await queries.cancel(identity.queryId, identity.attempt, request.signal)
    if (!current(actionGeneration, request)) return
    notice.value = '取消请求已提交'
    await loadDetail()
  } catch (error) {
    if (!current(actionGeneration, request)) return
    if (error instanceof ApiRequestError && error.status === 409) {
      errorMessage.value = '任务状态已变化，取消请求未执行。'
      await loadDetail(true)
    } else {
      errorMessage.value = visibleError(error, '取消任务失败')
    }
  } finally {
    if (current(actionGeneration, request)) actionBusy.value = false
  }
}

async function downloadResult() {
  if (job.value === null || !job.value.downloadable || actionBusy.value || controller === null) return
  const identity = routeIdentity()
  if (identity === null) return
  const request = controller
  const actionGeneration = generation
  const sourceJob = job.value
  actionBusy.value = true
  errorMessage.value = ''
  notice.value = ''
  try {
    const grant = await queries.grant(identity.queryId, request.signal, identity.attempt)
    if (!current(actionGeneration, request)) return
    const response = await queries.download(grant.downloadUrl, request.signal)
    if (!current(actionGeneration, request)) return
    const blob = await response.blob()
    if (!current(actionGeneration, request)) return
    if (blob.size === 0) throw new Error('empty result')
    const objectUrl = URL.createObjectURL(blob)
    objectUrls.set(objectUrl, null)
    try {
      const anchor = document.createElement('a')
      anchor.href = objectUrl
      anchor.download = `query-${sourceJob.queryId}.${sourceJob.exportFormat.toLowerCase()}`
      anchor.hidden = true
      document.body.appendChild(anchor)
      try { anchor.click() } finally { anchor.remove() }
    } finally {
      scheduleRevoke(objectUrl)
    }
    notice.value = '结果文件已开始下载'
  } catch (error) {
    if (!current(actionGeneration, request)) return
    if (error instanceof ApiRequestError && error.status === 410 && job.value !== null) {
      job.value = { ...job.value, downloadable: false }
    }
    errorMessage.value = visibleError(error, '结果下载失败')
  } finally {
    if (current(actionGeneration, request)) actionBusy.value = false
  }
}

watch(() => route.fullPath, () => void loadDetail(), { immediate: true })
onMounted(() => document.addEventListener('visibilitychange', handleVisibilityChange))
onBeforeUnmount(() => {
  generation += 1
  clearStatusTimer()
  retireStatusRequest()
  controller?.abort()
  document.removeEventListener('visibilitychange', handleVisibilityChange)
  for (const url of [...objectUrls.keys()]) revokeObjectUrl(url)
})
</script>

<template>
  <section class="page">
    <header class="page-heading"><div><p class="eyebrow">QUERY DETAIL</p><h1>任务详情</h1></div><a href="/jobs">返回任务列表</a></header>
    <p v-if="loading" aria-live="polite">正在加载任务详情…</p>
    <p v-if="errorMessage" role="alert" aria-live="assertive">{{ errorMessage }}</p>
    <p v-if="notice" class="notice" aria-live="polite">{{ notice }}</p>
    <article v-if="job" class="card">
      <div class="title-row"><span class="mono">{{ job.queryId }}</span><strong class="status" :data-status="job.status">{{ job.status }}</strong></div>
      <dl>
        <div><dt>Attempt</dt><dd>{{ job.attempt }}</dd></div>
        <div><dt>类型</dt><dd>{{ job.intent }}</dd></div>
        <div><dt>Catalog</dt><dd>{{ job.catalog }}</dd></div>
        <div><dt>Schema</dt><dd>{{ job.schema }}</dd></div>
        <div><dt>格式</dt><dd>{{ job.exportFormat }}</dd></div>
        <div><dt>创建时间</dt><dd>{{ job.createdAt }}</dd></div>
        <div><dt>更新时间</dt><dd>{{ job.updatedAt }}</dd></div>
        <div v-if="job.failureCode"><dt>失败摘要</dt><dd>{{ job.failureCode }}</dd></div>
      </dl>
      <div class="actions">
        <button type="button" :disabled="actionBusy" @click="refreshStatusNow">刷新状态</button>
        <button type="button" :disabled="job.terminal || actionBusy" @click="cancelTask">取消任务</button>
        <button type="button" class="primary" :disabled="!job.downloadable || actionBusy" @click="downloadResult">下载结果</button>
      </div>
      <p v-if="job.terminal" class="hint">任务已进入终态，不能取消。</p>
      <p v-if="publicationState === 'waiting'" class="hint" aria-live="polite">结果正在发布；页面每 5 秒自动重试，最多持续 60 秒。</p>
      <p v-else-if="publicationState === 'expired'" class="hint" aria-live="polite">结果仍不可下载，自动重试已结束；可手动刷新状态。</p>
    </article>
  </section>
</template>

<style scoped>
.page { display: grid; gap: var(--space-md); }
.page-heading, .title-row, .actions { display: flex; align-items: center; justify-content: space-between; gap: var(--space-sm); }
.page-heading { align-items: start; flex-direction: column; }
.page-heading h1 { margin: var(--space-3xs) 0 0; font-size: clamp(var(--text-2xl), 4vw, 2.75rem); }
.eyebrow { margin: 0; color: var(--color-accent); font: 650 var(--text-xs)/1.4 var(--font-body); letter-spacing: var(--tracking-label); }
.page-heading a { color: var(--color-accent-hover); font-weight: 650; }
.card { border: var(--rule-hair) solid var(--color-rule); border-radius: var(--radius-card); padding: var(--space-md); background: var(--color-surface); box-shadow: var(--shadow-card); }
.title-row { padding-block-end: var(--space-md); border-block-end: var(--rule-hair) solid var(--color-rule); }
.mono { color: var(--color-ink-2); font-family: var(--font-outlier); font-size: var(--text-sm); overflow-wrap: anywhere; }
.status { border-radius: var(--radius-pill); padding: var(--space-3xs) var(--space-2xs); color: var(--color-accent-hover); background: var(--color-accent-soft); font: 650 var(--text-xs)/1.4 var(--font-body); }
.status[data-status="FINISHED"] { color: var(--color-success); background: var(--color-success-soft); }
.status[data-status="FAILED"], .status[data-status="REJECTED"], .status[data-status="TIMEOUT"] { color: var(--color-error); background: var(--color-error-soft); }
.status[data-status="CANCELLED"], .status[data-status="CLEANED"] { color: var(--color-neutral); background: var(--color-paper-3); }
dl { display: grid; gap: 0; margin: var(--space-md) 0; border-block-start: var(--rule-hair) solid var(--color-rule); }
dl div { display: grid; grid-template-columns: minmax(7rem, 0.35fr) minmax(0, 1fr); gap: var(--space-sm); padding-block: var(--space-xs); border-block-end: var(--rule-hair) solid var(--color-rule); }
dt { color: var(--color-muted); font: 650 var(--text-xs)/1.4 var(--font-body); letter-spacing: 0.02em; }
dd { margin: 0; color: var(--color-ink-2); overflow-wrap: anywhere; }
.actions { justify-content: flex-start; flex-wrap: wrap; }
button { border: var(--rule-hair) solid var(--color-rule-2); border-radius: var(--radius-input); padding-inline: var(--space-sm); color: var(--color-ink-2); background: var(--color-surface); cursor: pointer; font-weight: 650; }
button.primary { border-color: var(--color-accent); color: var(--color-accent-ink); background: var(--color-accent); }
[role="alert"] { margin: 0; padding: var(--space-xs); border-inline-start: var(--rule-fine) solid var(--color-error); color: var(--color-error); background: var(--color-error-soft); }
.notice { color: var(--color-success); }.hint { color: var(--color-muted); font-size: var(--text-sm); }
@media (min-width: 40rem) { .page-heading { align-items: end; flex-direction: row; } dl { grid-template-columns: repeat(2, minmax(0, 1fr)); border-inline-start: var(--rule-hair) solid var(--color-rule); } dl div { grid-template-columns: 1fr; border-inline-end: var(--rule-hair) solid var(--color-rule); padding: var(--space-xs); } }
</style>
