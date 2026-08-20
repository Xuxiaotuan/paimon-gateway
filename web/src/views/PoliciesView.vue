<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { ApiRequestError } from '../services/http'
import { createPolicyClient, type Policy } from '../services/policies'
import { useAuthStore } from '../stores/auth'

const auth = useAuthStore()
const client = createPolicyClient(auth.authenticatedFetch)
const policies = ref<Policy[]>([])
const loading = ref(true)
const saving = ref(false)
const busy = computed(() => loading.value || saving.value)
const errorMessage = ref('')
const notice = ref('')
const conflict = ref(false)
const deleting = ref<string | null>(null)
const catalog = ref('')
const schema = ref('')
const table = ref('')
const previewAllowed = ref(false)
const exportAllowed = ref(false)
const requiresPartitionPredicate = ref(false)
const partitionKeysText = ref('')
const expectedVersion = ref(0)
let generation = 0
let controller: AbortController | null = null

function visibleError(error: unknown, fallback: string): string {
  return error instanceof ApiRequestError ? error.message : fallback
}

function resetForm() {
  catalog.value = ''
  schema.value = ''
  table.value = ''
  previewAllowed.value = false
  exportAllowed.value = false
  requiresPartitionPredicate.value = false
  partitionKeysText.value = ''
  expectedVersion.value = 0
}

async function loadPolicies() {
  if (saving.value || (loading.value && controller !== null)) return
  generation += 1
  const current = generation
  const request = new AbortController()
  controller = request
  loading.value = true
  errorMessage.value = ''
  conflict.value = false
  deleting.value = null
  try {
    const result = await client.list(request.signal)
    if (current !== generation || request.signal.aborted) return
    policies.value = result
    resetForm()
  } catch (error) {
    if (current === generation && !request.signal.aborted) errorMessage.value = visibleError(error, '策略加载失败')
  } finally {
    if (current === generation) {
      loading.value = false
      if (controller === request) controller = null
    }
  }
}

function currentOperation(operationGeneration: number, request: AbortController): boolean {
  return generation === operationGeneration && !request.signal.aborted
}

function edit(policy: Policy) {
  if (busy.value) return
  const segments = policy.qualifiedTable.split('.')
  ;[catalog.value, schema.value, table.value] = segments
  previewAllowed.value = policy.previewAllowed
  exportAllowed.value = policy.exportAllowed
  requiresPartitionPredicate.value = policy.requiresPartitionPredicate
  partitionKeysText.value = policy.partitionKeys.join(', ')
  expectedVersion.value = policy.version
  errorMessage.value = ''
  conflict.value = false
  deleting.value = null
}

function partitionKeys(): string[] {
  return [...new Set(partitionKeysText.value.split(/[\n,]/).map((key) => key.trim()).filter(Boolean))]
}

function validIdentity(): boolean {
  return [catalog.value, schema.value, table.value]
    .every((segment) => segment.trim().length > 0 && !segment.includes('.'))
}

async function save() {
  if (busy.value) return
  errorMessage.value = ''
  notice.value = ''
  conflict.value = false
  if (!validIdentity()) {
    errorMessage.value = 'Catalog、Schema、Table 必须分别填写且不能包含点号。'
    return
  }
  const keys = partitionKeys()
  if (requiresPartitionPredicate.value && keys.length === 0) {
    errorMessage.value = '启用分区条件时至少填写一个分区键。'
    return
  }
  const request = new AbortController()
  controller = request
  const operationGeneration = generation
  saving.value = true
  try {
    const saved = await client.put(
      catalog.value.trim(), schema.value.trim(), table.value.trim(), expectedVersion.value,
      {
        previewAllowed: previewAllowed.value,
        exportAllowed: exportAllowed.value,
        requiresPartitionPredicate: requiresPartitionPredicate.value,
        partitionKeys: keys,
      },
      request.signal,
    )
    if (!currentOperation(operationGeneration, request)) return
    policies.value = [...policies.value.filter((item) => item.qualifiedTable !== saved.qualifiedTable), saved]
      .sort((left, right) => left.qualifiedTable.localeCompare(right.qualifiedTable))
    notice.value = '策略已保存'
    resetForm()
  } catch (error) {
    if (!currentOperation(operationGeneration, request)) return
    if (error instanceof ApiRequestError && error.status === 409) {
      conflict.value = true
      errorMessage.value = '策略已被其他操作修改，当前编辑未覆盖服务端版本。'
    } else if (!request.signal.aborted) {
      errorMessage.value = visibleError(error, '策略保存失败')
    }
  } finally {
    if (currentOperation(operationGeneration, request)) {
      saving.value = false
      if (controller === request) controller = null
    }
  }
}

function askDelete(policy: Policy) {
  if (busy.value) return
  deleting.value = policy.qualifiedTable
  errorMessage.value = ''
  conflict.value = false
}

async function confirmDelete() {
  if (deleting.value === null || busy.value) return
  const policy = policies.value.find((item) => item.qualifiedTable === deleting.value)
  if (policy === undefined) return
  const request = new AbortController()
  controller = request
  const operationGeneration = generation
  saving.value = true
  try {
    await client.remove(policy, request.signal)
    if (!currentOperation(operationGeneration, request)) return
    policies.value = policies.value.filter((item) => item.qualifiedTable !== policy.qualifiedTable)
    deleting.value = null
    notice.value = '策略已删除'
    if ([catalog.value, schema.value, table.value].join('.') === policy.qualifiedTable) resetForm()
  } catch (error) {
    if (!currentOperation(operationGeneration, request)) return
    if (error instanceof ApiRequestError && error.status === 409) {
      conflict.value = true
      errorMessage.value = '策略已被其他操作修改，删除请求未执行。'
    } else if (!request.signal.aborted) {
      errorMessage.value = visibleError(error, '策略删除失败')
    }
  } finally {
    if (currentOperation(operationGeneration, request)) {
      saving.value = false
      if (controller === request) controller = null
    }
  }
}

onMounted(() => void loadPolicies())
onBeforeUnmount(() => {
  generation += 1
  controller?.abort()
})
</script>

<template>
  <section class="page">
    <header class="page-heading"><div><p class="eyebrow">VERSIONED POLICY</p><h1>策略</h1></div><button type="button" :disabled="busy" @click="loadPolicies">刷新策略</button></header>
    <p class="scope">策略由服务端租户上下文管理；保存与删除均使用精确版本，冲突不会自动覆盖。</p>
    <p v-if="errorMessage" role="alert">{{ errorMessage }}</p>
    <button v-if="conflict" type="button" class="reload" :disabled="busy" @click="loadPolicies">重新加载策略</button>
    <p v-if="notice" class="notice" aria-live="polite">{{ notice }}</p>

    <div class="layout">
      <form class="card form" @submit.prevent="save">
        <h2>{{ expectedVersion === 0 ? '创建策略' : `编辑策略 · 版本 ${expectedVersion}` }}</h2>
        <div class="segments">
          <label>Catalog<input v-model="catalog" :disabled="busy" autocomplete="off"></label>
          <label>Schema<input v-model="schema" :disabled="busy" autocomplete="off"></label>
          <label>Table<input v-model="table" :disabled="busy" autocomplete="off"></label>
        </div>
        <label class="check"><input v-model="previewAllowed" :disabled="busy" type="checkbox">允许 Preview</label>
        <label class="check"><input v-model="exportAllowed" :disabled="busy" type="checkbox">允许 Export</label>
        <label class="check"><input v-model="requiresPartitionPredicate" :disabled="busy" type="checkbox">必须包含分区条件</label>
        <label>分区键<input v-model="partitionKeysText" :disabled="busy" placeholder="dt, region" autocomplete="off"></label>
        <div class="actions"><button type="submit" class="primary" :disabled="busy">保存策略</button><button type="button" :disabled="busy" @click="resetForm">清空</button></div>
      </form>

      <section class="card list" aria-label="生效策略">
        <h2>生效策略</h2>
        <p v-if="loading" aria-live="polite">正在加载策略…</p>
        <p v-else-if="policies.length === 0" class="empty">暂无生效策略</p>
        <article v-for="policy in policies" :key="policy.qualifiedTable" class="policy">
          <div><strong>{{ policy.qualifiedTable }}</strong><span>版本 {{ policy.version }}</span></div>
          <p>Preview {{ policy.previewAllowed ? '允许' : '禁止' }} · Export {{ policy.exportAllowed ? '允许' : '禁止' }}</p>
          <p>分区条件：{{ policy.requiresPartitionPredicate ? policy.partitionKeys.join(', ') : '不要求' }}</p>
          <div class="actions"><button type="button" :disabled="busy" :aria-label="`编辑 ${policy.qualifiedTable}`" @click="edit(policy)">编辑</button><button type="button" class="danger" :disabled="busy" :aria-label="`删除 ${policy.qualifiedTable}`" @click="askDelete(policy)">删除</button></div>
          <div v-if="deleting === policy.qualifiedTable" class="confirmation" role="group" aria-label="删除确认">
            <p>确定删除 {{ policy.qualifiedTable }}？</p>
            <button type="button" class="danger" :disabled="busy" @click="confirmDelete">确认删除</button>
            <button type="button" :disabled="busy" @click="deleting = null">保留策略</button>
          </div>
        </article>
      </section>
    </div>
  </section>
</template>

<style scoped>
.page { display: grid; gap: 1rem; }.page-heading { display: flex; align-items: end; justify-content: space-between; gap: 1rem; }.page-heading h1 { margin: .2rem 0 0; }
.eyebrow { margin: 0; color: #167263; font-size: .72rem; font-weight: 800; letter-spacing: .12em; }.scope,.empty { color: #667d83; }
.layout { display: grid; grid-template-columns: minmax(18rem, 24rem) minmax(0, 1fr); gap: 1rem; align-items: start; }.card { border: 1px solid #d9e4e7; border-radius: .8rem; padding: 1.1rem; background: white; }.card h2 { margin-top: 0; font-size: 1rem; }
.form, label { display: grid; gap: .5rem; }.segments { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: .5rem; }label { color: #36535a; font-size: .84rem; font-weight: 700; }.check { display: flex; align-items: center; }
input { min-width: 0; border: 1px solid #b9cbcf; border-radius: .4rem; padding: .55rem; }.actions { display: flex; flex-wrap: wrap; gap: .5rem; }button { border: 1px solid #167263; border-radius: .4rem; padding: .45rem .7rem; color: #0d5b4e; background: white; cursor: pointer; font-weight: 700; }.primary { color: white; background: #167263; }.danger { border-color: #b33c3c; color: #9b2626; }button:disabled { opacity: .5; cursor: not-allowed; }
.policy { display: grid; gap: .45rem; border-top: 1px solid #e4ecee; padding: .9rem 0; }.policy > div:first-child { display: flex; justify-content: space-between; gap: 1rem; }.policy p { margin: 0; color: #587078; }.confirmation { border-radius: .5rem; padding: .75rem; background: #fff3ed; }.notice { color: #276b52; }[role="alert"] { color: #a12626; }.reload { justify-self: start; }
@media (max-width: 900px) { .layout { grid-template-columns: 1fr; } }@media (max-width: 600px) { .page-heading { align-items: start; flex-direction: column; }.segments { grid-template-columns: 1fr; } }
</style>
