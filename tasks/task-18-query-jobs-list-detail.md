# Task 18：实现查询任务列表与详情页面

## 元信息

| 字段 | 值 |
|---|---|
| ID | 18 |
| 阶段 | 前端页面（第 4 层） |
| 依赖 | Task 02（前端工程结构）、Task 14（查询 API） |
| 对应设计章节 | 第 16.5 节（查询任务页）、第 16.6 节（任务详情页） |
| 预估耗时 | 6-8 小时 |

## 目标

实现查询任务列表页（支持筛选、分页、操作）和任务详情页（完整信息展示）。

## 执行步骤

### 1. 实现 QueryJobStatusTag.vue

```vue
<template>
  <el-tag :type="tagType" size="small" effect="plain">{{ status }}</el-tag>
</template>

<script setup lang="ts">
import { computed } from 'vue'

const props = defineProps<{ status: string }>()

const tagType = computed(() => {
  const map: Record<string, string> = {
    CREATED: 'info',
    ANALYZING: 'warning',
    REJECTED: 'danger',
    SUBMITTED: '',
    RUNNING: '',
    FINISHED: 'success',
    FAILED: 'danger',
    CANCELLED: 'info',
    TIMEOUT: 'warning',
    CLEANED: 'info',
  }
  return map[props.status] || 'info'
})
</script>
```

### 2. 实现 QueryJobsView.vue（列表页）

```vue
<template>
  <div class="query-jobs-view">
    <!-- 筛选栏 -->
    <div class="filter-bar">
      <el-select v-model="filters.status" placeholder="状态" clearable size="small"
                 style="width: 130px" @change="loadJobs">
        <el-option v-for="s in statusOptions" :key="s" :label="s" :value="s" />
      </el-select>
      <el-select v-model="filters.queryType" placeholder="查询类型" clearable size="small"
                 style="width: 130px" @change="loadJobs">
        <el-option label="Preview" value="PREVIEW" />
        <el-option label="Export" value="EXPORT" />
      </el-select>
      <el-button size="small" @click="loadJobs" :icon="Refresh">刷新</el-button>
    </div>

    <!-- 任务表格 -->
    <el-table :data="jobs" border stripe v-loading="loading" @row-click="goDetail">
      <el-table-column prop="queryId" label="Query ID" width="100">
        <template #default="{ row }">
          <el-text truncated>{{ row.queryId.slice(0, 8) }}...</el-text>
        </template>
      </el-table-column>
      <el-table-column prop="userId" label="用户" width="80" />
      <el-table-column prop="catalogName" label="Catalog" width="120" />
      <el-table-column prop="schemaName" label="Schema" width="100" />
      <el-table-column prop="queryType" label="类型" width="90">
        <template #default="{ row }">
          <el-tag :type="row.queryType === 'EXPORT' ? 'warning' : ''" size="small">
            {{ row.queryType }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="routeType" label="路由" width="130" />
      <el-table-column prop="status" label="状态" width="100">
        <template #default="{ row }">
          <QueryJobStatusTag :status="row.status" />
        </template>
      </el-table-column>
      <el-table-column prop="riskLevel" label="风险" width="80">
        <template #default="{ row }">
          <el-tag :type="row.riskLevel === 'HIGH' ? 'danger' : row.riskLevel === 'MEDIUM' ? 'warning' : 'success'"
                  size="small" v-if="row.riskLevel">
            {{ row.riskLevel }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="createdAt" label="开始时间" width="170" />
      <el-table-column prop="endTime" label="结束时间" width="170" />
      <el-table-column label="耗时" width="100">
        <template #default="{ row }">
          <span v-if="row.endTime && row.createdAt">
            {{ formatDuration(row.createdAt, row.endTime) }}
          </span>
          <span v-else-if="row.status === 'RUNNING'" class="running">运行中...</span>
        </template>
      </el-table-column>
      <el-table-column label="操作" width="200" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click.stop="goDetail(row)">详情</el-button>
          <el-button link type="primary" size="small" @click.stop="viewResult(row)"
                     :disabled="row.status !== 'FINISHED'">结果</el-button>
          <el-button link type="primary" size="small" @click.stop="downloadResult(row)"
                     :disabled="row.status !== 'FINISHED'">下载</el-button>
          <el-button link type="danger" size="small" @click.stop="handleCancel(row)"
                     :disabled="!['SUBMITTED', 'RUNNING'].includes(row.status)">取消</el-button>
        </template>
      </el-table-column>
    </el-table>

    <!-- 分页 -->
    <el-pagination
      v-model:current-page="page"
      v-model:page-size="pageSize"
      :total="total"
      :page-sizes="[20, 50, 100]"
      layout="total, sizes, prev, pager, next, jumper"
      @change="loadJobs"
      style="margin-top: 16px; justify-content: flex-end"
    />
  </div>
</template>

<script setup lang="ts">
import { ref, onMounted, onUnmounted } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import { Refresh } from '@element-plus/icons-vue'
import QueryJobStatusTag from '@/components/QueryJobStatusTag.vue'
import { listJobs, cancelJob, getDownloadUrl } from '@/api/query'
import { formatDuration } from '@/utils/format'

const router = useRouter()
const jobs = ref([])
const loading = ref(false)
const page = ref(1)
const pageSize = ref(20)
const total = ref(0)
const filters = ref({ status: '', queryType: '' })

// 自动刷新定时器（每 10 秒刷新运行中的任务）
let refreshTimer: number | null = null

const statusOptions = ['CREATED', 'ANALYZING', 'REJECTED', 'SUBMITTED',
  'RUNNING', 'FINISHED', 'FAILED', 'CANCELLED', 'TIMEOUT', 'CLEANED']

async function loadJobs() {
  loading.value = true
  try {
    const res = await listJobs({
      page: page.value,
      size: pageSize.value,
      status: filters.value.status || undefined,
      queryType: filters.value.queryType || undefined,
    })
    jobs.value = res.data.data
    total.value = res.data.total
  } finally {
    loading.value = false
  }
}

function goDetail(row: any) {
  router.push(`/query/jobs/${row.queryId}`)
}

async function handleCancel(row: any) {
  await ElMessageBox.confirm(`确定取消任务 ${row.queryId.slice(0, 8)}...？`, '取消确认')
  await cancelJob(row.queryId)
  ElMessage.success('任务已取消')
  loadJobs()
}

async function viewResult(row: any) {
  router.push(`/query/jobs/${row.queryId}?tab=result`)
}

async function downloadResult(row: any) {
  const res = await getDownloadUrl(row.queryId)
  window.open(res.data.downloadUrl, '_blank')
}

onMounted(() => {
  loadJobs()
  // 有运行中任务时自动刷新
  refreshTimer = window.setInterval(() => {
    if (jobs.value.some((j: any) => ['SUBMITTED', 'RUNNING'].includes(j.status))) {
      loadJobs()
    }
  }, 10000)
})

onUnmounted(() => {
  if (refreshTimer) clearInterval(refreshTimer)
})
</script>
```

### 3. 实现 QueryJobDetailView.vue（详情页）

```vue
<template>
  <div class="query-job-detail" v-loading="loading">
    <div class="detail-header">
      <h3>任务详情</h3>
      <el-button size="small" @click="$router.back()">返回</el-button>
    </div>

    <!-- 基本信息 -->
    <el-descriptions :column="3" border size="small">
      <el-descriptions-item label="Query ID">{{ job.queryId }}</el-descriptions-item>
      <el-descriptions-item label="用户">{{ job.userId }}</el-descriptions-item>
      <el-descriptions-item label="类型">
        <el-tag>{{ job.queryType }}</el-tag>
      </el-descriptions-item>
      <el-descriptions-item label="路由类型">{{ job.routeType }}</el-descriptions-item>
      <el-descriptions-item label="状态">
        <QueryJobStatusTag :status="job.status" />
      </el-descriptions-item>
      <el-descriptions-item label="风险等级">{{ job.riskLevel }}</el-descriptions-item>
      <el-descriptions-item label="Catalog">{{ job.catalogName }}</el-descriptions-item>
      <el-descriptions-item label="Schema">{{ job.schemaName }}</el-descriptions-item>
      <el-descriptions-item label="结果格式">{{ job.resultFormat }}</el-descriptions-item>
      <el-descriptions-item label="提交时间">{{ job.submitTime }}</el-descriptions-item>
      <el-descriptions-item label="开始时间">{{ job.startTime }}</el-descriptions-item>
      <el-descriptions-item label="结束时间">{{ job.endTime }}</el-descriptions-item>
    </el-descriptions>

    <!-- Tabs：SQL / K8s / 结果 / 审计 -->
    <el-tabs v-model="activeTab" style="margin-top: 16px">
      <!-- SQL 信息 -->
      <el-tab-pane label="SQL 信息" name="sql">
        <h4>原始 SQL</h4>
        <pre class="sql-block">{{ job.rawSql }}</pre>
        <h4 v-if="job.rewriteSql">改写后 SQL</h4>
        <pre class="sql-block" v-if="job.rewriteSql">{{ job.rewriteSql }}</pre>
      </el-tab-pane>

      <!-- K8s 信息 -->
      <el-tab-pane label="K8s 信息" name="k8s">
        <el-descriptions :column="2" border size="small">
          <el-descriptions-item label="Namespace">{{ job.k8sNamespace }}</el-descriptions-item>
          <el-descriptions-item label="FlinkDeployment">{{ job.flinkDeploymentName || '-' }}</el-descriptions-item>
          <el-descriptions-item label="FlinkSessionJob">{{ job.flinkSessionJobName || '-' }}</el-descriptions-item>
          <el-descriptions-item label="Flink Job ID">{{ job.flinkJobId || '-' }}</el-descriptions-item>
        </el-descriptions>
      </el-tab-pane>

      <!-- 结果 -->
      <el-tab-pane label="查询结果" name="result">
        <div v-if="job.status === 'FINISHED'">
          <!-- Preview JSON 结果 -->
          <QueryResultTable v-if="job.resultFormat === 'json'"
                            :data="resultData" :loading="resultLoading" :error="''" />
          <!-- Export 文件列表 -->
          <ResultFileList v-else :query-id="job.queryId" />
        </div>
        <el-empty v-else description="任务未完成" />
      </el-tab-pane>

      <!-- 错误信息 -->
      <el-tab-pane label="错误信息" name="error" v-if="job.errorMessage">
        <el-alert :title="job.errorMessage" type="error" :closable="false" />
      </el-tab-pane>

      <!-- 审计记录 -->
      <el-tab-pane label="审计记录" name="audit">
        <AuditLogTable :query-id="job.queryId" />
      </el-tab-pane>
    </el-tabs>
  </div>
</template>

<script setup lang="ts">
import { ref, onMounted } from 'vue'
import { useRoute } from 'vue-router'
import { getJobDetail, getResult } from '@/api/query'

const route = useRoute()
const job = ref<any>({})
const loading = ref(true)
const activeTab = ref((route.query.tab as string) || 'sql')
const resultData = ref(null)
const resultLoading = ref(false)

async function loadJob() {
  loading.value = true
  try {
    const res = await getJobDetail(route.params.queryId as string)
    job.value = res.data
    // 自动加载结果
    if (job.value.status === 'FINISHED' && job.value.resultFormat === 'json') {
      loadResult()
    }
  } finally {
    loading.value = false
  }
}

async function loadResult() {
  resultLoading.value = true
  try {
    const res = await getResult(route.params.queryId as string)
    resultData.value = res.data.data
  } finally {
    resultLoading.value = false
  }
}

onMounted(loadJob)
</script>
```

### 4. 实现 jobStore

```typescript
// src/stores/jobStore.ts
export const useJobStore = defineStore('job', () => {
  const jobs = ref<QueryJob[]>([])
  const currentJob = ref<QueryJob | null>(null)
  const total = ref(0)

  async function loadJobs(params: any) {
    const res = await listJobs(params)
    jobs.value = res.data.data
    total.value = res.data.total
  }

  async function loadJobDetail(queryId: string) {
    const res = await getJobDetail(queryId)
    currentJob.value = res.data
  }

  return { jobs, currentJob, total, loadJobs, loadJobDetail }
})
```

## 验收标准

1. ✅ 任务列表正确展示所有字段（QueryID、用户、类型、状态、耗时等）
2. ✅ 状态标签颜色正确（FINISHED=绿、FAILED=红、RUNNING=蓝）
3. ✅ 筛选器可按状态和查询类型过滤
4. ✅ 分页正常工作
5. ✅ 运行中任务自动刷新（10 秒间隔）
6. ✅ 取消按钮：确认弹窗 → 调用取消 API → 刷新列表
7. ✅ 点击行跳转详情页
8. ✅ 详情页展示完整信息（基本、SQL、K8s、结果、错误、审计）
9. ✅ 结果 Tab 正确展示 JSON 预览结果
10. ✅ 下载按钮打开 presigned URL
