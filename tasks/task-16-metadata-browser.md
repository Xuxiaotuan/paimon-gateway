# Task 16：实现元数据浏览页面（树 + 表详情 Tabs）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 16 |
| 阶段 | 前端页面（第 4 层） |
| 依赖 | Task 02（前端工程结构）、Task 14（查询 API） |
| 对应设计章节 | 第 16.3 节（元数据浏览页） |
| 预估耗时 | 6-8 小时 |

## 目标

实现元数据浏览页面：左侧四级树（Metalake → Catalog → Schema → Table）、右侧表详情（8 个 Tab）。

## 页面布局

```
┌────────────────────────────────────────────────────────────────┐
│ [Metalake ▼]  🔍 搜索表名                                        │
├──────────────────┬─────────────────────────────────────────────┤
│ 元数据树           │ 表详情                                        │
│                  │                                             │
│ ▼ prod_lake      │ [Columns] [Properties] [Snapshots]          │
│   ▼ paimon_cat   │ [Schemas] [Options] [Partitions]            │
│     ▼ default    │ [Files] [Preview]                           │
│       ☑ dwd_order│                                             │
│       ☑ dwd_user │ | name      | type    | nullable | comment  │
│       ☐ ods_log  │ |-----------|---------|----------|----------| │
│                  | | order_id  | BIGINT  | false    | 订单ID    | │
│                  | | user_id   | BIGINT  | false    | 用户ID    | │
│                  | | amount    | DECIMAL | true     | 金额      | │
└──────────────────┴─────────────────────────────────────────────┘
```

## 执行步骤

### 1. 实现 MetadataTree.vue

```vue
<template>
  <div class="metadata-tree">
    <!-- Metalake 选择器 -->
    <div class="tree-header">
      <el-select v-model="selectedMetalake" size="small" @change="loadCatalogs">
        <el-option v-for="m in metalakes" :key="m.name" :label="m.name" :value="m.name" />
      </el-select>
      <el-input v-model="filterText" placeholder="搜索表名" size="small" clearable
                prefix-icon="Search" />
    </div>

    <!-- 树 -->
    <el-tree
      ref="treeRef"
      :data="treeData"
      :props="treeProps"
      :load="loadNode"
      lazy
      :filter-node-method="filterNode"
      node-key="nodeKey"
      highlight-current
      @node-click="handleNodeClick"
    >
      <template #default="{ node, data }">
        <span class="tree-node">
          <el-icon v-if="data.type === 'metalake'"><Coin /></el-icon>
          <el-icon v-else-if="data.type === 'catalog'"><Box /></el-icon>
          <el-icon v-else-if="data.type === 'schema'"><FolderOpened /></el-icon>
          <el-icon v-else-if="data.type === 'table'"><Grid /></el-icon>
          <span class="node-label">{{ node.label }}</span>
        </span>
      </template>
    </el-tree>
  </div>
</template>

<script setup lang="ts">
import { ref, watch, onMounted } from 'vue'
import type { ElTree } from 'element-plus'
import { getMetalakes, getCatalogs, getSchemas, getTables } from '@/api/metadata'

const emit = defineEmits(['select-table'])

const metalakes = ref([])
const selectedMetalake = ref('')
const treeData = ref([])
const filterText = ref('')
const treeRef = ref<InstanceType<typeof ElTree>>()

const treeProps = { label: 'label', children: 'children', isLeaf: 'isLeaf' }

// 加载目录树（lazy load 模式）
async function loadNode(node: any, resolve: Function) {
  const { level, data } = node
  if (level === 0) {
    // 根节点：加载 Metalake
    const res = await getMetalakes()
    metalakes.value = res.data
    selectedMetalake.value = res.data[0]?.name
    resolve(res.data.map((m: any) => ({
      label: m.name, type: 'metalake', nodeKey: `ml:${m.name}`, data: m
    })))
  } else if (level === 1) {
    // Metalake → Catalog
    const res = await getCatalogs(data.data.name)
    resolve(res.data.map((c: any) => ({
      label: c.name, type: 'catalog', nodeKey: `cat:${data.data.name}:${c.name}`,
      metalake: data.data.name, data: c
    })))
  } else if (level === 2) {
    // Catalog → Schema
    const res = await getSchemas(data.data.name, data.metalake)
    resolve(res.data.map((s: any) => ({
      label: s.name, type: 'schema',
      nodeKey: `sch:${data.metalake}:${data.data.name}:${s.name}`,
      metalake: data.metalake, catalog: data.data.name, data: s
    })))
  } else if (level === 3) {
    // Schema → Table
    const res = await getTables(data.catalog, data.data.name, data.metalake)
    resolve(res.data.map((t: any) => ({
      label: t.name, type: 'table', isLeaf: true,
      nodeKey: `tbl:${data.metalake}:${data.catalog}:${data.data.name}:${t.name}`,
      metalake: data.metalake, catalog: data.catalog, schema: data.data.name, data: t
    })))
  }
}

function handleNodeClick(data: any) {
  if (data.type === 'table') {
    emit('select-table', {
      metalake: data.metalake,
      catalog: data.catalog,
      schema: data.schema,
      table: data.data.name,
    })
  }
}

watch(filterText, (val) => {
  treeRef.value?.filter(val)
})

function filterNode(value: string, data: any) {
  if (!value) return true
  return data.label.toLowerCase().includes(value.toLowerCase())
}
</script>
```

### 2. 实现 MetadataView.vue

```vue
<template>
  <div class="metadata-view">
    <!-- 左侧树 -->
    <div class="metadata-left">
      <MetadataTree @select-table="handleSelectTable" />
    </div>

    <!-- 右侧详情 -->
    <div class="metadata-right">
      <div v-if="!selectedTable" class="empty-tip">
        <el-empty description="请在左侧选择一张表" />
      </div>

      <div v-else>
        <div class="table-header">
          <h3>{{ selectedTable.table }}</h3>
          <el-tag>{{ selectedTable.catalog }}.{{ selectedTable.schema }}</el-tag>
        </div>

        <el-tabs v-model="activeTab" @tab-change="handleTabChange">
          <el-tab-pane label="Columns" name="columns">
            <TableSchemaPanel :table-info="selectedTable" />
          </el-tab-pane>
          <el-tab-pane label="Properties" name="properties">
            <el-descriptions :column="1" border>
              <el-descriptions-item v-for="(v, k) in tableProperties" :key="k" :label="k">
                {{ v }}
              </el-descriptions-item>
            </el-descriptions>
          </el-tab-pane>
          <el-tab-pane label="Snapshots" name="snapshots">
            <TableSnapshotPanel :table-info="selectedTable" />
          </el-tab-pane>
          <el-tab-pane label="Schemas" name="schemas">
            <!-- Paimon schemas 系统表 -->
          </el-tab-pane>
          <el-tab-pane label="Options" name="options">
            <TableOptionsPanel :table-info="selectedTable" />
          </el-tab-pane>
          <el-tab-pane label="Partitions" name="partitions">
            <!-- Paimon partitions 系统表 -->
          </el-tab-pane>
          <el-tab-pane label="Files" name="files">
            <TableFilesPanel :table-info="selectedTable" />
          </el-tab-pane>
          <el-tab-pane label="Sample Preview" name="preview">
            <!-- 快速预览：自动执行 SELECT * FROM table LIMIT 10 -->
          </el-tab-pane>
        </el-tabs>
      </div>
    </div>
  </div>
</template>
```

### 3. 实现 TableSchemaPanel.vue

```vue
<template>
  <el-table :data="columns" border stripe v-loading="loading">
    <el-table-column prop="name" label="列名" width="200" />
    <el-table-column prop="type" label="数据类型" width="150" />
    <el-table-column prop="nullable" label="可空" width="80">
      <template #default="{ row }">
        <el-tag :type="row.nullable ? 'info' : 'danger'" size="small">
          {{ row.nullable ? 'YES' : 'NO' }}
        </el-tag>
      </template>
    </el-table-column>
    <el-table-column prop="comment" label="注释" />
  </el-table>
</template>
```

### 4. 实现 TableSnapshotPanel.vue

```vue
<template>
  <el-table :data="snapshots" border stripe v-loading="loading">
    <el-table-column prop="snapshot_id" label="Snapshot ID" width="120" />
    <el-table-column prop="schema_id" label="Schema ID" width="100" />
    <el-table-column prop="commit_kind" label="Commit Kind" width="120" />
    <el-table-column prop="commit_user" label="Commit User" width="120" />
    <el-table-column prop="record_count" label="记录数" width="120" />
    <el-table-column prop="time" label="时间" />
  </el-table>
</template>
```

### 5. 实现其他 Panel 组件

每个 Panel 组件结构类似：
1. Props: `tableInfo: { metalake, catalog, schema, table }`
2. Watch `tableInfo` 变化时重新加载数据
3. 调用 `paimon.ts` API 获取系统表数据
4. 用 `el-table` 展示

### 6. 创建 API 模块

```typescript
// src/api/metadata.ts
import http from './index'

export function getMetalakes() {
  return http.get('/metadata/metalakes')
}
export function getCatalogs(metalake?: string) {
  return http.get('/metadata/catalogs', { params: { metalake } })
}
export function getSchemas(catalog: string, metalake?: string) {
  return http.get(`/metadata/catalogs/${catalog}/schemas`, { params: { metalake } })
}
export function getTables(catalog: string, schema: string, metalake?: string) {
  return http.get(`/metadata/catalogs/${catalog}/schemas/${schema}/tables`, { params: { metalake } })
}
export function getTableDetail(catalog: string, schema: string, table: string, metalake?: string) {
  return http.get(`/metadata/catalogs/${catalog}/schemas/${schema}/tables/${table}`, { params: { metalake } })
}
```

```typescript
// src/api/paimon.ts
import http from './index'

export function getSnapshots(catalog: string, schema: string, table: string, limit = 20) {
  return http.get(`/paimon/${catalog}/${schema}/${table}/snapshots`, { params: { limit } })
}
export function getOptions(catalog: string, schema: string, table: string) {
  return http.get(`/paimon/${catalog}/${schema}/${table}/options`)
}
export function getPartitions(catalog: string, schema: string, table: string) {
  return http.get(`/paimon/${catalog}/${schema}/${table}/partitions`)
}
export function getFiles(catalog: string, schema: string, table: string, page = 1, size = 100) {
  return http.get(`/paimon/${catalog}/${schema}/${table}/files`, { params: { page, size } })
}
```

### 7. 实现 metadataStore

```typescript
// src/stores/metadataStore.ts
export const useMetadataStore = defineStore('metadata', () => {
  const currentTable = ref<TableInfo | null>(null)
  const tableDetail = ref<any>(null)
  const snapshots = ref<any[]>([])
  const options = ref<any>(null)
  const partitions = ref<any[]>([])

  async function selectTable(info: TableInfo) {
    currentTable.value = info
    await loadTableDetail(info)
  }

  async function loadTableDetail(info: TableInfo) {
    const res = await getTableDetail(info.catalog, info.schema, info.table, info.metalake)
    tableDetail.value = res.data
  }

  async function loadSnapshots() {
    if (!currentTable.value) return
    const { catalog, schema, table } = currentTable.value
    const res = await getSnapshots(catalog, schema, table)
    snapshots.value = res.data
  }

  return { currentTable, tableDetail, snapshots, options, partitions, selectTable, loadSnapshots }
})
```

## 验收标准

1. ✅ 左侧树正确显示 Metalake → Catalog → Schema → Table 四级结构
2. ✅ 点击树节点懒加载子节点
3. ✅ 选择表后右侧显示详情 Tabs
4. ✅ Columns Tab 正确显示列名、类型、可空、注释
5. ✅ Properties Tab 显示表属性
6. ✅ Snapshots Tab 显示 Paimon 快照列表
7. ✅ Options Tab 显示表配置选项
8. ✅ 搜索框可过滤表名
9. ✅ Metalake 下拉选择器可切换
10. ✅ 加载中显示 loading 状态
