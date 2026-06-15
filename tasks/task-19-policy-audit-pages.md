# Task 19：实现表策略配置页与审计日志页

## 元信息

| 字段 | 值 |
|---|---|
| ID | 19 |
| 阶段 | 前端页面（第 4 层） |
| 依赖 | Task 02（前端工程结构）、Task 13（策略/审计服务）、Task 14（查询 API） |
| 对应设计章节 | 第 16.7 节（表策略配置页）、第 16.8 节（审计日志页） |
| 预估耗时 | 4-6 小时 |

## 目标

实现表策略的管理页面（CRUD 表单）和审计日志查询页面（表格 + 筛选）。

## 执行步骤

### 1. 实现 TablePolicyForm.vue

```vue
<template>
  <el-drawer :title="isEdit ? '编辑表策略' : '新建表策略'" v-model="visible" size="600px"
             @close="handleClose">
    <el-form ref="formRef" :model="form" :rules="rules" label-width="140px">
      <el-form-item label="Metalake" prop="metalake">
        <el-input v-model="form.metalake" :disabled="isEdit" />
      </el-form-item>
      <el-form-item label="Catalog" prop="catalogName">
        <el-input v-model="form.catalogName" :disabled="isEdit" />
      </el-form-item>
      <el-form-item label="Schema" prop="schemaName">
        <el-input v-model="form.schemaName" :disabled="isEdit" />
      </el-form-item>
      <el-form-item label="Table" prop="tableName">
        <el-input v-model="form.tableName" :disabled="isEdit" />
      </el-form-item>

      <el-divider />

      <el-form-item label="表级别" prop="tableLevel">
        <el-select v-model="form.tableLevel">
          <el-option label="普通" value="NORMAL" />
          <el-option label="高风险" value="HIGH_RISK" />
          <el-option label="禁止访问" value="BLOCKED" />
        </el-select>
      </el-form-item>

      <el-form-item label="分区字段">
        <el-input v-model="form.partitionKeys" placeholder="逗号分隔，如 dt,channel" />
      </el-form-item>

      <el-form-item label="Preview 开关">
        <el-switch v-model="form.previewEnabled" />
      </el-form-item>

      <el-form-item label="Export 开关">
        <el-switch v-model="form.exportEnabled" />
      </el-form-item>

      <el-form-item label="强制分区过滤">
        <el-switch v-model="form.requirePartitionFilter" />
      </el-form-item>

      <el-form-item label="Preview 最大 LIMIT">
        <el-input-number v-model="form.previewMaxLimit" :min="1" :max="10000" />
      </el-form-item>

      <el-form-item label="Preview 超时(秒)">
        <el-input-number v-model="form.previewTimeoutSeconds" :min="10" :max="300" />
      </el-form-item>

      <el-form-item label="Export 超时(分钟)">
        <el-input-number v-model="form.exportTimeoutMinutes" :min="1" :max="120" />
      </el-form-item>

      <el-form-item label="最大 JOIN 表数">
        <el-input-number v-model="form.maxJoinTables" :min="1" :max="10" />
      </el-form-item>

      <el-form-item label="最大 GROUP BY 数">
        <el-input-number v-model="form.maxGroupByKeys" :min="1" :max="20" />
      </el-form-item>
    </el-form>

    <template #footer>
      <el-button @click="visible = false">取消</el-button>
      <el-button type="primary" @click="handleSubmit" :loading="submitting">保存</el-button>
    </template>
  </el-drawer>
</template>
```

### 2. 实现 PolicyTableView.vue

```vue
<template>
  <div class="policy-table-view">
    <div class="page-header">
      <h3>表策略配置</h3>
      <el-button type="primary" @click="openCreate">
        <el-icon><Plus /></el-icon> 新建策略
      </el-button>
    </div>

    <!-- 筛选 -->
    <div class="filter-bar">
      <el-input v-model="keyword" placeholder="搜索表名/Schema" clearable size="small"
                style="width: 250px" @change="loadPolicies" />
    </div>

    <!-- 策略表格 -->
    <el-table :data="policies" border stripe v-loading="loading">
      <el-table-column prop="catalogName" label="Catalog" width="120" />
      <el-table-column prop="schemaName" label="Schema" width="100" />
      <el-table-column prop="tableName" label="Table" width="150" />
      <el-table-column prop="tableLevel" label="级别" width="90">
        <template #default="{ row }">
          <el-tag :type="row.tableLevel === 'HIGH_RISK' ? 'danger' : row.tableLevel === 'BLOCKED' ? 'info' : 'success'"
                  size="small">
            {{ row.tableLevel }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="Preview" width="80">
        <template #default="{ row }">
          <el-icon :color="row.previewEnabled ? '#67c23a' : '#f56c6c'">
            <CircleCheck v-if="row.previewEnabled" /><CircleClose v-else />
          </el-icon>
        </template>
      </el-table-column>
      <el-table-column label="Export" width="80">
        <template #default="{ row }">
          <el-icon :color="row.exportEnabled ? '#67c23a' : '#f56c6c'">
            <CircleCheck v-if="row.exportEnabled" /><CircleClose v-else />
          </el-icon>
        </template>
      </el-table-column>
      <el-table-column label="分区过滤" width="90">
        <template #default="{ row }">
          <el-tag :type="row.requirePartitionFilter ? 'warning' : 'info'" size="small">
            {{ row.requirePartitionFilter ? '强制' : '可选' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="partitionKeys" label="分区字段" width="120" />
      <el-table-column prop="previewMaxLimit" label="Max LIMIT" width="100" />
      <el-table-column prop="previewTimeoutSeconds" label="Preview 超时" width="100" />
      <el-table-column prop="exportTimeoutMinutes" label="Export 超时" width="100" />
      <el-table-column label="操作" width="150" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" @click="openEdit(row)">编辑</el-button>
          <el-popconfirm title="确定删除此策略？" @confirm="handleDelete(row.id)">
            <template #reference>
              <el-button link type="danger">删除</el-button>
            </template>
          </el-popconfirm>
        </template>
      </el-table-column>
    </el-table>

    <!-- 分页 -->
    <el-pagination v-model:current-page="page" :total="total" :page-size="20"
                   layout="total, prev, pager, next" @change="loadPolicies"
                   style="margin-top: 16px" />

    <!-- 编辑表单 -->
    <TablePolicyForm ref="formRef" @saved="loadPolicies" />
  </div>
</template>
```

### 3. 实现 AuditView.vue

```vue
<template>
  <div class="audit-view">
    <h3>审计日志</h3>

    <!-- 筛选栏 -->
    <el-form :inline="true" size="small" class="filter-form">
      <el-form-item label="用户">
        <el-input v-model="filters.userId" placeholder="用户ID" clearable />
      </el-form-item>
      <el-form-item label="动作">
        <el-select v-model="filters.action" clearable placeholder="全部" style="width: 130px">
          <el-option label="提交查询" value="QUERY_SUBMIT" />
          <el-option label="查询完成" value="QUERY_FINISH" />
          <el-option label="查询失败" value="QUERY_FAIL" />
          <el-option label="查询拒绝" value="QUERY_REJECT" />
          <el-option label="取消查询" value="QUERY_CANCEL" />
        </el-select>
      </el-form-item>
      <el-form-item label="表名">
        <el-input v-model="filters.tableName" placeholder="表名" clearable />
      </el-form-item>
      <el-form-item label="状态">
        <el-select v-model="filters.status" clearable placeholder="全部" style="width: 100px">
          <el-option label="成功" value="SUCCESS" />
          <el-option label="失败" value="FAILURE" />
        </el-select>
      </el-form-item>
      <el-form-item label="时间范围">
        <el-date-picker v-model="filters.dateRange" type="daterange"
                        start-placeholder="开始" end-placeholder="结束"
                        value-format="YYYY-MM-DDTHH:mm:ss" />
      </el-form-item>
      <el-form-item>
        <el-button type="primary" @click="loadAudit">查询</el-button>
      </el-form-item>
    </el-form>

    <!-- 审计表格 -->
    <el-table :data="records" border stripe v-loading="loading">
      <el-table-column prop="userId" label="用户" width="80" />
      <el-table-column prop="action" label="动作" width="120">
        <template #default="{ row }">
          <el-tag size="small">{{ row.action }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="sqlDigest" label="SQL 摘要" min-width="200" show-overflow-tooltip />
      <el-table-column prop="catalogName" label="Catalog" width="120" />
      <el-table-column prop="schemaName" label="Schema" width="100" />
      <el-table-column prop="tableName" label="Table" width="120" />
      <el-table-column prop="clientIp" label="IP" width="130" />
      <el-table-column prop="status" label="状态" width="80">
        <template #default="{ row }">
          <el-tag :type="row.status === 'SUCCESS' ? 'success' : 'danger'" size="small">
            {{ row.status }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="createdAt" label="时间" width="170" />
      <el-table-column label="操作" width="80">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="viewDetail(row)">详情</el-button>
        </template>
      </el-table-column>
    </el-table>

    <!-- 分页 -->
    <el-pagination v-model:current-page="page" :total="total" :page-size="20"
                   layout="total, prev, pager, next" @change="loadAudit"
                   style="margin-top: 16px" />
  </div>
</template>

<script setup lang="ts">
import { ref, onMounted } from 'vue'
import { getAuditLogs } from '@/api/audit'

const records = ref([])
const loading = ref(false)
const page = ref(1)
const total = ref(0)
const filters = ref({
  userId: '', action: '', tableName: '', status: '', dateRange: null
})

async function loadAudit() {
  loading.value = true
  try {
    const params: any = {
      page: page.value, size: 20,
      userId: filters.value.userId || undefined,
      action: filters.value.action || undefined,
      tableName: filters.value.tableName || undefined,
      status: filters.value.status || undefined,
    }
    if (filters.value.dateRange) {
      params.startTime = filters.value.dateRange[0]
      params.endTime = filters.value.dateRange[1]
    }
    const res = await getAuditLogs(params)
    records.value = res.data.data
    total.value = res.data.total
  } finally {
    loading.value = false
  }
}

onMounted(loadAudit)
</script>
```

### 4. 创建 API 模块

```typescript
// src/api/policy.ts
import http from './index'

export function getPolicies(params: any) { return http.get('/policies/table', { params }) }
export function createPolicy(data: any) { return http.post('/policies/table', data) }
export function updatePolicy(id: number, data: any) { return http.put(`/policies/table/${id}`, data) }
export function deletePolicy(id: number) { return http.delete(`/policies/table/${id}`) }
```

```typescript
// src/api/audit.ts
import http from './index'

export function getAuditLogs(params: any) { return http.get('/audit/queries', { params }) }
export function getAuditByQueryId(queryId: string) { return http.get(`/audit/queries/${queryId}`) }
```

### 5. 实现 policyStore 和 auditStore

```typescript
// src/stores/policyStore.ts
export const usePolicyStore = defineStore('policy', () => {
  const policies = ref([])
  const total = ref(0)

  async function loadPolicies(params: any) {
    const res = await getPolicies(params)
    policies.value = res.data.data
    total.value = res.data.total
  }

  return { policies, total, loadPolicies }
})
```

## 验收标准

1. ✅ 策略列表展示所有字段，开关状态直观显示
2. ✅ 新建策略：Drawer 表单 → 校验 → 保存成功 → 刷新列表
3. ✅ 编辑策略：回填数据 → 修改 → 保存
4. ✅ 删除策略：确认弹窗 → 删除 → 刷新
5. ✅ 审计日志列表展示所有字段
6. ✅ 支持按用户、动作、表名、状态、时间范围筛选
7. ✅ 分页正常
8. ✅ policyStore 和 auditStore 数据管理正确
