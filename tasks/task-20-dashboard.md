# Task 20：实现 Dashboard 首页（统计 + 图表）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 20 |
| 阶段 | 前端页面（第 4 层） |
| 依赖 | Task 02（前端工程结构）、Task 14（查询 API） |
| 对应设计章节 | 第 16.2 节（首页 Dashboard） |
| 预估耗时 | 4-6 小时 |

## 目标

实现 Dashboard 首页：统计卡片、最近查询记录、查询趋势图表、资源概览。

## 页面布局

```
┌────────────────────────────────────────────────────────────────┐
│  [今日查询: 156]  [运行中: 3]  [失败: 2]  [Export: 12]          │
│                                                                │
├──────────────────────────────────┬─────────────────────────────┤
│ 最近查询记录                      │ 查询趋势（ECharts 折线图）    │
│                                  │                             │
│ | 时间 | 用户 | 类型 | 表 | 状态 | │  📈 7天查询量趋势            │
│ |------|------|------|---|------| │  📊 成功/失败比例            │
│ | ...  | admin| P    | ✓ | OK  | │                             │
│ | ...  | view | E    | ✓ | RUN | │                             │
│                                  │                             │
├──────────────────────────────────┴─────────────────────────────┤
│ 资源使用概览                                                     │
│ [Session Cluster: Running] [TaskManager: 2/2] [Export Jobs: 1]  │
└────────────────────────────────────────────────────────────────┘
```

## 执行步骤

### 1. 实现统计卡片组件

```vue
<!-- DashboardView.vue -->
<template>
  <div class="dashboard-view">
    <!-- 统计卡片 -->
    <el-row :gutter="16" class="stat-row">
      <el-col :span="6" v-for="card in statCards" :key="card.title">
        <el-card shadow="hover" class="stat-card" :body-style="{ padding: '20px' }">
          <div class="stat-content">
            <div class="stat-info">
              <div class="stat-value" :style="{ color: card.color }">{{ card.value }}</div>
              <div class="stat-title">{{ card.title }}</div>
            </div>
            <el-icon :size="40" :color="card.color" class="stat-icon">
              <component :is="card.icon" />
            </el-icon>
          </div>
        </el-card>
      </el-col>
    </el-row>

    <el-row :gutter="16" style="margin-top: 16px">
      <!-- 最近查询记录 -->
      <el-col :span="14">
        <el-card>
          <template #header>
            <div class="card-header">
              <span>最近查询记录</span>
              <el-button link type="primary" @click="$router.push('/query/jobs')">查看全部</el-button>
            </div>
          </template>
          <el-table :data="recentJobs" size="small" max-height="350">
            <el-table-column prop="createdAt" label="时间" width="160">
              <template #default="{ row }">
                {{ formatDateTime(row.createdAt) }}
              </template>
            </el-table-column>
            <el-table-column prop="userId" label="用户" width="70" />
            <el-table-column prop="queryType" label="类型" width="80">
              <template #default="{ row }">
                <el-tag :type="row.queryType === 'EXPORT' ? 'warning' : ''" size="small">
                  {{ row.queryType }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column prop="catalogName" label="表" width="150">
              <template #default="{ row }">
                {{ row.catalogName }}.{{ row.schemaName }}
              </template>
            </el-table-column>
            <el-table-column prop="status" label="状态" width="90">
              <template #default="{ row }">
                <QueryJobStatusTag :status="row.status" />
              </template>
            </el-table-column>
          </el-table>
        </el-card>
      </el-col>

      <!-- 查询趋势图 -->
      <el-col :span="10">
        <el-card>
          <template #header>
            <span>近 7 天查询趋势</span>
          </template>
          <div ref="trendChartRef" style="height: 350px"></div>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>
```

### 2. 实现 ECharts 图表

```vue
<script setup lang="ts">
import { ref, onMounted, onBeforeUnmount } from 'vue'
import * as echarts from 'echarts'
import { listJobs } from '@/api/query'
import { formatDateTime } from '@/utils/format'
import QueryJobStatusTag from '@/components/QueryJobStatusTag.vue'

// 统计卡片数据
const statCards = ref([
  { title: '今日查询', value: 0, icon: 'DataAnalysis', color: '#409eff' },
  { title: '运行中', value: 0, icon: 'Loading', color: '#e6a23c' },
  { title: '失败任务', value: 0, icon: 'CircleClose', color: '#f56c6c' },
  { title: 'Export 任务', value: 0, icon: 'Download', color: '#67c23a' },
])

const recentJobs = ref([])
const trendChartRef = ref<HTMLElement>()
let trendChart: echarts.ECharts | null = null

async function loadDashboardData() {
  // 加载最近任务
  const res = await listJobs({ page: 1, size: 20 })
  recentJobs.value = res.data.data

  // 计算统计数据
  const all = await listJobs({ page: 1, size: 1000 })
  const jobs = all.data.data

  const today = new Date().toISOString().slice(0, 10)
  statCards.value[0].value = jobs.filter((j: any) => j.createdAt?.startsWith(today)).length
  statCards.value[1].value = jobs.filter((j: any) => j.status === 'RUNNING').length
  statCards.value[2].value = jobs.filter((j: any) => j.status === 'FAILED').length
  statCards.value[3].value = jobs.filter((j: any) => j.queryType === 'EXPORT').length

  // 渲染趋势图
  renderTrendChart(jobs)
}

function renderTrendChart(jobs: any[]) {
  if (!trendChartRef.value) return

  trendChart = echarts.init(trendChartRef.value)

  // 统计近 7 天每天的查询数
  const days: string[] = []
  const successCounts: number[] = []
  const failCounts: number[] = []

  for (let i = 6; i >= 0; i--) {
    const date = new Date()
    date.setDate(date.getDate() - i)
    const dayStr = date.toISOString().slice(0, 10)
    days.push(dayStr.slice(5)) // MM-DD

    const dayJobs = jobs.filter((j: any) => j.createdAt?.startsWith(dayStr))
    successCounts.push(dayJobs.filter((j: any) => j.status === 'FINISHED').length)
    failCounts.push(dayJobs.filter((j: any) => ['FAILED', 'TIMEOUT'].includes(j.status)).length)
  }

  trendChart.setOption({
    tooltip: { trigger: 'axis' },
    legend: { data: ['成功', '失败'], bottom: 0 },
    grid: { top: 20, bottom: 40, left: 40, right: 20 },
    xAxis: { type: 'category', data: days },
    yAxis: { type: 'value', minInterval: 1 },
    series: [
      {
        name: '成功',
        type: 'line',
        data: successCounts,
        smooth: true,
        itemStyle: { color: '#67c23a' },
        areaStyle: { color: 'rgba(103, 194, 58, 0.1)' },
      },
      {
        name: '失败',
        type: 'line',
        data: failCounts,
        smooth: true,
        itemStyle: { color: '#f56c6c' },
        areaStyle: { color: 'rgba(245, 108, 108, 0.1)' },
      },
    ],
  })
}

// 窗口 resize 时重绘图表
function handleResize() {
  trendChart?.resize()
}

onMounted(() => {
  loadDashboardData()
  window.addEventListener('resize', handleResize)
})

onBeforeUnmount(() => {
  window.removeEventListener('resize', handleResize)
  trendChart?.dispose()
})
</script>
```

### 3. 完善 Dashboard 样式

```scss
<style scoped lang="scss">
.dashboard-view {
  .stat-card {
    .stat-content {
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .stat-value {
      font-size: 28px;
      font-weight: 700;
      line-height: 1.2;
    }
    .stat-title {
      font-size: 14px;
      color: #909399;
      margin-top: 4px;
    }
    .stat-icon {
      opacity: 0.3;
    }
  }

  .card-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
}
</style>
```

### 4. 后端 Dashboard 统计 API（可选优化）

如果前端统计不够高效，可在后端新增统计 API：

```java
// GET /api/dashboard/stats
// 返回: { todayCount, runningCount, failedCount, exportCount }
// GET /api/dashboard/trend?days=7
// 返回: [{ date, successCount, failCount }, ...]
```

MVP 阶段可以先用前端从任务列表聚合统计，后续优化为后端直出。

## 验收标准

1. ✅ 4 个统计卡片正确显示今日数据
2. ✅ 最近查询记录表格展示正确，可点击跳转
3. ✅ ECharts 折线图正确渲染 7 天趋势
4. ✅ 图表响应窗口 resize
5. ✅ 页面加载流畅，无明显卡顿
6. ✅ "查看全部"跳转到任务列表页
