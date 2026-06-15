# Task 17：实现 SQL 工作台页面（编辑器 + 结果展示）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 17 |
| 阶段 | 前端页面（第 4 层） |
| 依赖 | Task 02（前端工程结构）、Task 14（查询 API） |
| 对应设计章节 | 第 16.4 节（SQL 工作台） |
| 预估耗时 | 8-10 小时（Monaco Editor 集成较复杂） |

## 目标

实现 SQL 工作台：Monaco SQL 编辑器（含表字段自动补全）、Explain/Preview/Export 按钮、结果表格展示、查询历史。

## 页面布局

```
┌────────────────────────────────────────────────────────────────┐
│ [Catalog ▼] [Schema ▼]  [Explain] [Preview] [Export] [Format] [Clear] │
├────────────────────────────────────────────────────────────────┤
│ Monaco SQL Editor                                               │
│ ┌──────────────────────────────────────────────────────────┐   │
│ │ SELECT order_id, user_id, amount                         │   │
│ │ FROM dwd_order                                           │   │
│ │ WHERE dt = '2026-06-16'                                  │   │
│ │ LIMIT 100                                                │   │
│ └──────────────────────────────────────────────────────────┘   │
├────────────────────────────────────────────────────────────────┤
│ 结果 / Explain / 错误信息                                        │
│ ┌──────────────────────────────────────────────────────────┐   │
│ │ | order_id | user_id | amount |                          │   │
│ │ |----------|---------|--------|                          │   │
│ │ | 10001    | 5001    | 99.50  |                          │   │
│ │ | 10002    | 5002    | 150.00 |                          │   │
│ └──────────────────────────────────────────────────────────┘   │
├────────────────────────────────────────────────────────────────┤
│ 查询历史                                                         │
│ | Query ID | 类型 | 状态 | SQL 摘要 | 时间 | 操作 |               │
└────────────────────────────────────────────────────────────────┘
```

## 执行步骤

### 1. 实现 SqlEditor.vue（Monaco Editor 封装）

```vue
<template>
  <div class="sql-editor" ref="editorContainer" :style="{ height: height + 'px' }"></div>
</template>

<script setup lang="ts">
import { ref, onMounted, onBeforeUnmount, watch } from 'vue'
import * as monaco from 'monaco-editor'

const props = defineProps<{
  modelValue: string
  height?: number
  tables?: string[]           // 表名列表（用于自动补全）
  columns?: Map<string, string[]>  // 表名 → 字段列表
}>()

const emit = defineEmits(['update:modelValue', 'execute'])

const editorContainer = ref<HTMLElement>()
let editor: monaco.editor.IStandaloneCodeEditor | null = null

onMounted(() => {
  editor = monaco.editor.create(editorContainer.value!, {
    value: props.modelValue,
    language: 'sql',
    theme: 'vs',
    minimap: { enabled: false },
    fontSize: 14,
    lineNumbers: 'on',
    scrollBeyondLastLine: false,
    automaticLayout: true,
    tabSize: 2,
    wordWrap: 'on',
  })

  // 内容变化同步
  editor.onDidChangeModelContent(() => {
    emit('update:modelValue', editor!.getValue())
  })

  // Ctrl+Enter 执行查询
  editor.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter, () => {
    emit('execute')
  })

  // 注册 SQL 自动补全
  registerCompletionProvider()
})

function registerCompletionProvider() {
  monaco.languages.registerCompletionItemProvider('sql', {
    provideCompletionItems: (model, position) => {
      const suggestions: monaco.languages.CompletionItem[] = []

      // 关键字补全
      const keywords = ['SELECT', 'FROM', 'WHERE', 'AND', 'OR', 'ORDER BY', 'GROUP BY',
        'HAVING', 'LIMIT', 'JOIN', 'LEFT JOIN', 'RIGHT JOIN', 'ON', 'AS',
        'INSERT', 'UPDATE', 'DELETE', 'CREATE', 'DROP', 'ALTER', 'DESCRIBE', 'SHOW']
      keywords.forEach(kw => {
        suggestions.push({
          label: kw,
          kind: monaco.languages.CompletionItemKind.Keyword,
          insertText: kw,
          range: model.getWordUntilPosition(position),
        })
      })

      // 表名补全
      if (props.tables) {
        props.tables.forEach(table => {
          suggestions.push({
            label: table,
            kind: monaco.languages.CompletionItemKind.Struct,
            insertText: table,
            range: model.getWordUntilPosition(position),
          })
        })
      }

      // 字段补全
      if (props.columns) {
        props.columns.forEach((cols, table) => {
          cols.forEach(col => {
            suggestions.push({
              label: `${table}.${col}`,
              kind: monaco.languages.CompletionItemKind.Field,
              insertText: col,
              detail: `来自 ${table}`,
              range: model.getWordUntilPosition(position),
            })
          })
        })
      }

      return { suggestions }
    },
  })
}

function setValue(val: string) {
  editor?.setValue(val)
}

defineExpose({ setValue })

onBeforeUnmount(() => {
  editor?.dispose()
})
</script>
```

### 2. 实现 QueryResultTable.vue

```vue
<template>
  <div class="query-result-table">
    <div v-if="loading" class="result-loading">
      <el-icon class="is-loading"><Loading /></el-icon>
      <span>查询执行中...</span>
    </div>

    <div v-else-if="error" class="result-error">
      <el-alert :title="error" type="error" :closable="false" show-icon />
    </div>

    <div v-else-if="data">
      <!-- 结果统计 -->
      <div class="result-info">
        <el-tag>共 {{ totalRows }} 行</el-tag>
        <el-tag type="info">耗时 {{ duration }}</el-tag>
      </div>

      <!-- 结果表格 -->
      <el-table :data="tableData" border stripe max-height="400" size="small">
        <el-table-column
          v-for="col in columns"
          :key="col"
          :prop="col"
          :label="col"
          min-width="120"
          show-overflow-tooltip
        />
      </el-table>
    </div>

    <div v-else class="result-empty">
      <el-empty description="执行查询查看结果" :image-size="80" />
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed } from 'vue'

const props = defineProps<{
  data: any        // { columns, types, rows, totalRows, truncated }
  loading: boolean
  error: string
  duration: string
}>()

const columns = computed(() => props.data?.columns || [])
const totalRows = computed(() => props.data?.totalRows || 0)

const tableData = computed(() => {
  if (!props.data?.rows || !props.data?.columns) return []
  return props.data.rows.map((row: any[]) => {
    const obj: Record<string, any> = {}
    props.data.columns.forEach((col: string, idx: number) => {
      obj[col] = row[idx]
    })
    return obj
  })
})
</script>
```

### 3. 实现 QueryEditorView.vue（主页面）

```vue
<template>
  <div class="query-editor-view">
    <!-- 顶部工具栏 -->
    <div class="editor-toolbar">
      <div class="toolbar-left">
        <el-select v-model="selectedMetalake" size="small" style="width: 120px" placeholder="Metalake">
          <el-option v-for="m in metalakes" :key="m.name" :label="m.name" :value="m.name" />
        </el-select>
        <el-select v-model="selectedCatalog" size="small" style="width: 150px" placeholder="Catalog"
                   @change="loadSchemas">
          <el-option v-for="c in catalogs" :key="c.name" :label="c.name" :value="c.name" />
        </el-select>
        <el-select v-model="selectedSchema" size="small" style="width: 120px" placeholder="Schema"
                   @change="loadTables">
          <el-option v-for="s in schemas" :key="s.name" :label="s.name" :value="s.name" />
        </el-select>
      </div>
      <div class="toolbar-right">
        <el-button size="small" @click="handleExplain" :loading="explaining">
          <el-icon><InfoFilled /></el-icon> Explain
        </el-button>
        <el-button type="primary" size="small" @click="handlePreview" :loading="previewing">
          <el-icon><VideoPlay /></el-icon> Preview
        </el-button>
        <el-button type="warning" size="small" @click="handleExport" :loading="exporting">
          <el-icon><Download /></el-icon> Export
        </el-button>
        <el-button size="small" @click="formatSql">Format</el-button>
        <el-button size="small" @click="clearEditor">Clear</el-button>
      </div>
    </div>

    <!-- SQL 编辑器 -->
    <SqlEditor
      ref="sqlEditorRef"
      v-model="sqlContent"
      :height="200"
      :tables="tableNames"
      :columns="columnHints"
      @execute="handlePreview"
    />

    <!-- 结果区域 -->
    <div class="result-area">
      <el-tabs v-model="resultTab">
        <el-tab-pane label="结果" name="result">
          <QueryResultTable
            :data="resultData"
            :loading="previewing"
            :error="errorMessage"
            :duration="queryDuration"
          />
        </el-tab-pane>
        <el-tab-pane label="Explain" name="explain">
          <div v-if="explainResult" class="explain-result">
            <el-descriptions :column="2" border size="small">
              <el-descriptions-item label="路由类型">
                <el-tag>{{ explainResult.routeType }}</el-tag>
              </el-descriptions-item>
              <el-descriptions-item label="风险等级">
                <el-tag :type="riskLevelType(explainResult.riskLevel)">
                  {{ explainResult.riskLevel }}
                </el-tag>
              </el-descriptions-item>
            </el-descriptions>

            <div v-if="explainResult.riskItems?.length" class="risk-items">
              <el-alert v-for="(item, i) in explainResult.riskItems" :key="i"
                        :title="item.message" :type="item.level === 'HIGH' ? 'error' : 'warning'"
                        :closable="false" show-icon style="margin: 8px 0" />
            </div>

            <div v-if="explainResult.rewrittenSql" class="rewritten-sql">
              <h4>改写后 SQL：</h4>
              <pre>{{ explainResult.rewrittenSql }}</pre>
            </div>
          </div>
        </el-tab-pane>
      </el-tabs>
    </div>

    <!-- 查询历史 -->
    <div class="query-history">
      <h4>查询历史</h4>
      <el-table :data="historyList" size="small" max-height="200">
        <el-table-column prop="queryId" label="Query ID" width="120">
          <template #default="{ row }">
            <el-link type="primary" @click="viewJobDetail(row.queryId)">{{ row.queryId.slice(0, 8) }}...</el-link>
          </template>
        </el-table-column>
        <el-table-column prop="queryType" label="类型" width="80" />
        <el-table-column prop="status" label="状态" width="100">
          <template #default="{ row }">
            <QueryJobStatusTag :status="row.status" />
          </template>
        </el-table-column>
        <el-table-column prop="rawSql" label="SQL" show-overflow-tooltip />
        <el-table-column prop="createdAt" label="时间" width="170" />
        <el-table-column label="操作" width="120">
          <template #default="{ row }">
            <el-button link type="primary" size="small" @click="reuseSql(row)">重用SQL</el-button>
            <el-button link type="primary" size="small" @click="viewResult(row)"
                       :disabled="row.status !== 'FINISHED'">结果</el-button>
          </template>
        </el-table-column>
      </el-table>
    </div>
  </div>
</template>

<script setup lang="ts">
import { ref, onMounted } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import SqlEditor from '@/components/SqlEditor.vue'
import QueryResultTable from '@/components/QueryResultTable.vue'
import QueryJobStatusTag from '@/components/QueryJobStatusTag.vue'
import { getMetalakes, getCatalogs, getSchemas, getTables } from '@/api/metadata'
import { explain, preview, exportQuery, listJobs } from '@/api/query'

const router = useRouter()

// 编辑器状态
const sqlContent = ref('SELECT * FROM table_name LIMIT 10')
const sqlEditorRef = ref()

// 选择器
const metalakes = ref([])
const catalogs = ref([])
const schemas = ref([])
const tableNames = ref<string[]>([])
const columnHints = ref<Map<string, string[]>>(new Map())
const selectedMetalake = ref('')
const selectedCatalog = ref('')
const selectedSchema = ref('')

// 结果
const resultTab = ref('result')
const resultData = ref(null)
const explainResult = ref(null)
const errorMessage = ref('')
const queryDuration = ref('')
const explaining = ref(false)
const previewing = ref(false)
const exporting = ref(false)

// 历史
const historyList = ref([])

// 加载数据
async function loadSchemas() { ... }
async function loadTables() { ... }

// Explain
async function handleExplain() {
  explaining.value = true
  try {
    const res = await explain({
      metalake: selectedMetalake.value,
      catalog: selectedCatalog.value,
      schema: selectedSchema.value,
      sql: sqlContent.value,
      queryType: 'PREVIEW',
    })
    explainResult.value = res.data
    resultTab.value = 'explain'
  } catch (err: any) {
    ElMessage.error(err.message || 'Explain 失败')
  } finally {
    explaining.value = false
  }
}

// Preview
async function handlePreview() {
  previewing.value = true
  errorMessage.value = ''
  const start = Date.now()
  try {
    const res = await preview({
      metalake: selectedMetalake.value,
      catalog: selectedCatalog.value,
      schema: selectedSchema.value,
      sql: sqlContent.value,
    })
    // 轮询任务状态
    await pollJobUntilDone(res.data.queryId)
    queryDuration.value = ((Date.now() - start) / 1000).toFixed(1) + 's'
  } catch (err: any) {
    errorMessage.value = err.message || 'Preview 失败'
  } finally {
    previewing.value = false
  }
}

// Export
async function handleExport() {
  exporting.value = true
  try {
    const res = await exportQuery({
      metalake: selectedMetalake.value,
      catalog: selectedCatalog.value,
      schema: selectedSchema.value,
      sql: sqlContent.value,
    })
    ElMessage.success('Export 任务已提交: ' + res.data.queryId)
    loadHistory()
  } catch (err: any) {
    ElMessage.error(err.message || 'Export 失败')
  } finally {
    exporting.value = false
  }
}

// 轮询任务状态
async function pollJobUntilDone(queryId: string) {
  // 每 2 秒查询一次任务状态
  // FINISHED → 加载结果
  // FAILED → 显示错误
  // REJECTED → 显示拒绝原因
  // 超过 60 秒 → 提示超时
}

function formatSql() { /* 调用 sql-formatter 库 */ }
function clearEditor() { sqlEditorRef.value?.setValue('') }
function reuseSql(row: any) { sqlEditorRef.value?.setValue(row.rawSql) }
function viewJobDetail(queryId: string) { router.push(`/query/jobs/${queryId}`) }
function viewResult(row: any) { /* 加载结果 */ }

onMounted(() => {
  loadMetalakes()
  loadHistory()
})
</script>
```

### 4. 实现 queryStore

```typescript
// src/stores/queryStore.ts
export const useQueryStore = defineStore('query', () => {
  const currentSql = ref('')
  const history = ref<QueryJob[]>([])

  async function loadHistory() {
    const res = await listJobs({ page: 1, size: 50 })
    history.value = res.data.data
  }

  return { currentSql, history, loadHistory }
})
```

### 5. 创建 query.ts API 模块

```typescript
// src/api/query.ts
import http from './index'

export function explain(data: { metalake: string; catalog: string; schema: string; sql: string; queryType: string }) {
  return http.post('/query/explain', data)
}
export function preview(data: { metalake: string; catalog: string; schema: string; sql: string }) {
  return http.post('/query/preview', data)
}
export function exportQuery(data: { metalake: string; catalog: string; schema: string; sql: string }) {
  return http.post('/query/export', data)
}
export function listJobs(params: any) {
  return http.get('/query/jobs', { params })
}
export function getJobDetail(queryId: string) {
  return http.get(`/query/jobs/${queryId}`)
}
export function cancelJob(queryId: string) {
  return http.post(`/query/jobs/${queryId}/cancel`)
}
export function getResult(queryId: string) {
  return http.get(`/query/jobs/${queryId}/result`)
}
export function getDownloadUrl(queryId: string) {
  return http.get(`/query/jobs/${queryId}/download`)
}
```

## 验收标准

1. ✅ Monaco Editor 正确渲染，SQL 语法高亮
2. ✅ Ctrl+Enter 触发 Preview 查询
3. ✅ 表名和字段自动补全生效
4. ✅ Explain 按钮：显示路由类型、风险等级、改写后 SQL
5. ✅ Preview 按钮：提交查询 → 轮询状态 → 结果展示
6. ✅ Export 按钮：提交异步任务，显示成功提示
7. ✅ 结果表格正确展示 JSON 数据（列名 + 行数据）
8. ✅ 错误信息在结果区红色展示
9. ✅ 查询历史列表正确，可重用 SQL、查看结果
10. ✅ Catalog/Schema 选择器级联加载
11. ✅ Format 按钮可格式化 SQL
