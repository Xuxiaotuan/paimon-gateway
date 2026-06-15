# Task 02：搭建前端项目工程结构（Vue 3 + Vite + TypeScript）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 02 |
| 阶段 | 基础设施（第 0 层） |
| 依赖 | 无 |
| 对应设计章节 | 第 15-19 节（前端技术栈、页面设计、路由、组件、状态管理） |
| 预估耗时 | 4-6 小时 |

## 目标

初始化 Vue 3 + Vite + TypeScript 前端工程，配置所有依赖，搭建路由、布局框架、Pinia Store 骨架。

## 技术栈

- Vue 3.4+
- Vite 5.x
- TypeScript 5.x
- Element Plus 2.x
- Pinia 2.x
- Vue Router 4.x
- Axios 1.x
- Monaco Editor（通过 `@monaco-editor/loader` 或 `monaco-editor-vue3`）
- ECharts 5.x（通过 `vue-echarts`）
- Day.js
- FileSaver.js

## 执行步骤

### 1. 初始化 Vite 项目

```bash
cd /Users/xujiawei/magic/workbench/paimon-gateway
npm create vite@latest gateway-web -- --template vue-ts
cd gateway-web
npm install
```

### 2. 安装所有依赖

```bash
npm install element-plus @element-plus/icons-vue pinia vue-router@4 axios dayjs file-saver echarts vue-echarts @monaco-editor/loader
npm install -D @types/file-saver sass unplugin-vue-components unplugin-auto-import
```

### 3. 目录结构

创建以下完整目录结构：

```
gateway-web/
├── index.html
├── vite.config.ts
├── tsconfig.json
├── package.json
├── env.d.ts
├── .env                        # VITE_API_BASE_URL=/api
├── .env.development            # VITE_API_BASE_URL=http://localhost:8080
├── .env.production             # VITE_API_BASE_URL=/api
│
├── public/
│   └── favicon.ico
│
└── src/
    ├── main.ts                 # 入口：挂载 Element Plus / Pinia / Router
    ├── App.vue                 # 根组件：<router-view>
    │
    ├── api/                    # API 请求层
    │   ├── index.ts            # Axios 实例（baseURL, interceptor, 401 跳转）
    │   ├── auth.ts             # login / me / logout
    │   ├── metadata.ts         # metalakes / catalogs / schemas / tables
    │   ├── paimon.ts           # snapshots / schemas / options / partitions / files
    │   ├── query.ts            # explain / preview / export / jobs / cancel / result / download
    │   ├── policy.ts           # table policy CRUD
    │   └── audit.ts            # audit queries
    │
    ├── router/
    │   └── index.ts            # 路由定义 + 导航守卫
    │
    ├── stores/                 # Pinia Store
    │   ├── authStore.ts        # 用户认证状态
    │   ├── metadataStore.ts    # 元数据树 + 当前选中表
    │   ├── queryStore.ts       # SQL 编辑器状态 + 查询历史
    │   ├── jobStore.ts         # 任务列表 + 当前任务详情
    │   ├── policyStore.ts      # 表策略
    │   └── auditStore.ts       # 审计日志
    │
    ├── layouts/
    │   └── MainLayout.vue      # 整体布局：左侧菜单 + 顶栏 + 内容区
    │
    ├── views/
    │   ├── LoginView.vue
    │   ├── DashboardView.vue
    │   ├── MetadataView.vue
    │   ├── QueryEditorView.vue
    │   ├── QueryJobsView.vue
    │   ├── QueryJobDetailView.vue
    │   ├── PolicyTableView.vue
    │   └── AuditView.vue
    │
    ├── components/             # 可复用组件
    │   ├── MetadataTree.vue
    │   ├── TableSchemaPanel.vue
    │   ├── TableSnapshotPanel.vue
    │   ├── TableOptionsPanel.vue
    │   ├── TableFilesPanel.vue
    │   ├── SqlEditor.vue
    │   ├── SqlExplainPanel.vue
    │   ├── QueryResultTable.vue
    │   ├── QueryJobStatusTag.vue
    │   ├── QueryJobDetailDrawer.vue
    │   ├── ResultFileList.vue
    │   ├── TablePolicyForm.vue
    │   └── AuditLogTable.vue
    │
    ├── types/                  # TypeScript 类型定义
    │   ├── auth.d.ts
    │   ├── metadata.d.ts
    │   ├── query.d.ts
    │   ├── policy.d.ts
    │   └── audit.d.ts
    │
    ├── utils/
    │   ├── format.ts           # 日期/数字格式化
    │   └── storage.ts          # localStorage 封装（Token 存取）
    │
    └── styles/
        ├── index.scss          # 全局样式
        └── variables.scss      # Element Plus 主题变量覆盖
```

### 4. 关键文件内容

#### 4.1 `vite.config.ts`

```typescript
import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'
import AutoImport from 'unplugin-auto-import/vite'
import Components from 'unplugin-vue-components/vite'
import { ElementPlusResolver } from 'unplugin-vue-components/resolvers'
import path from 'path'

export default defineConfig({
  plugins: [
    vue(),
    AutoImport({ resolvers: [ElementPlusResolver()] }),
    Components({ resolvers: [ElementPlusResolver()] }),
  ],
  resolve: {
    alias: {
      '@': path.resolve(__dirname, 'src'),
    },
  },
  server: {
    port: 3000,
    proxy: {
      '/api': {
        target: 'http://localhost:8080',
        changeOrigin: true,
      },
    },
  },
})
```

#### 4.2 `src/main.ts`

```typescript
import { createApp } from 'vue'
import { createPinia } from 'pinia'
import ElementPlus from 'element-plus'
import zhCn from 'element-plus/es/locale/lang/zh-cn'
import * as ElementPlusIconsVue from '@element-plus/icons-vue'
import 'element-plus/dist/index.css'
import App from './App.vue'
import router from './router'
import './styles/index.scss'

const app = createApp(App)

// 注册所有 Element Plus 图标
for (const [key, component] of Object.entries(ElementPlusIconsVue)) {
  app.component(key, component)
}

app.use(createPinia())
app.use(router)
app.use(ElementPlus, { locale: zhCn })
app.mount('#app')
```

#### 4.3 `src/router/index.ts`

```typescript
import { createRouter, createWebHistory } from 'vue-router'
import { useAuthStore } from '@/stores/authStore'

const routes = [
  {
    path: '/login',
    name: 'Login',
    component: () => import('@/views/LoginView.vue'),
    meta: { requiresAuth: false },
  },
  {
    path: '/',
    component: () => import('@/layouts/MainLayout.vue'),
    redirect: '/dashboard',
    meta: { requiresAuth: true },
    children: [
      { path: 'dashboard', name: 'Dashboard', component: () => import('@/views/DashboardView.vue'), meta: { title: '工作台' } },
      { path: 'metadata', name: 'Metadata', component: () => import('@/views/MetadataView.vue'), meta: { title: '元数据浏览' } },
      { path: 'query/editor', name: 'QueryEditor', component: () => import('@/views/QueryEditorView.vue'), meta: { title: 'SQL 工作台' } },
      { path: 'query/jobs', name: 'QueryJobs', component: () => import('@/views/QueryJobsView.vue'), meta: { title: '查询任务' } },
      { path: 'query/jobs/:queryId', name: 'QueryJobDetail', component: () => import('@/views/QueryJobDetailView.vue'), meta: { title: '任务详情' } },
      { path: 'policies/table', name: 'PolicyTable', component: () => import('@/views/PolicyTableView.vue'), meta: { title: '表策略配置' } },
      { path: 'audit', name: 'Audit', component: () => import('@/views/AuditView.vue'), meta: { title: '审计日志' } },
    ],
  },
]

const router = createRouter({
  history: createWebHistory(),
  routes,
})

// 导航守卫：未登录跳转 /login
router.beforeEach((to, from, next) => {
  const authStore = useAuthStore()
  if (to.meta.requiresAuth !== false && !authStore.token) {
    next('/login')
  } else {
    next()
  }
})

export default router
```

#### 4.4 `src/api/index.ts`（Axios 实例）

```typescript
import axios from 'axios'
import { useAuthStore } from '@/stores/authStore'
import router from '@/router'

const http = axios.create({
  baseURL: import.meta.env.VITE_API_BASE_URL || '/api',
  timeout: 30000,
})

// 请求拦截：自动带 Token
http.interceptors.request.use((config) => {
  const authStore = useAuthStore()
  if (authStore.token) {
    config.headers.Authorization = `Bearer ${authStore.token}`
  }
  return config
})

// 响应拦截：401 跳登录
http.interceptors.response.use(
  (response) => response.data,
  (error) => {
    if (error.response?.status === 401) {
      const authStore = useAuthStore()
      authStore.logout()
      router.push('/login')
    }
    return Promise.reject(error)
  }
)

export default http
```

#### 4.5 `src/stores/authStore.ts`

```typescript
import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import { login as loginApi, getMe, logout as logoutApi } from '@/api/auth'

export const useAuthStore = defineStore('auth', () => {
  const token = ref<string>(localStorage.getItem('token') || '')
  const user = ref<any>(null)

  const isLoggedIn = computed(() => !!token.value)

  async function login(username: string, password: string) {
    const res = await loginApi(username, password)
    token.value = res.data.token
    localStorage.setItem('token', token.value)
    user.value = res.data.user
  }

  async function fetchUser() {
    const res = await getMe()
    user.value = res.data
  }

  function logout() {
    logoutApi().catch(() => {})
    token.value = ''
    user.value = null
    localStorage.removeItem('token')
  }

  return { token, user, isLoggedIn, login, fetchUser, logout }
})
```

#### 4.6 `src/layouts/MainLayout.vue`

```vue
<template>
  <el-container class="main-layout">
    <!-- 左侧菜单 -->
    <el-aside width="220px" class="sidebar">
      <div class="logo">Paimon Gateway</div>
      <el-menu
        :default-active="activeMenu"
        router
        background-color="#001529"
        text-color="#ffffffa6"
        active-text-color="#1890ff"
      >
        <el-menu-item index="/dashboard">
          <el-icon><DataBoard /></el-icon>
          <span>工作台</span>
        </el-menu-item>
        <el-menu-item index="/metadata">
          <el-icon><FolderOpened /></el-icon>
          <span>元数据浏览</span>
        </el-menu-item>
        <el-menu-item index="/query/editor">
          <el-icon><EditPen /></el-icon>
          <span>SQL 工作台</span>
        </el-menu-item>
        <el-menu-item index="/query/jobs">
          <el-icon><List /></el-icon>
          <span>查询任务</span>
        </el-menu-item>
        <el-menu-item index="/policies/table">
          <el-icon><Setting /></el-icon>
          <span>表策略配置</span>
        </el-menu-item>
        <el-menu-item index="/audit">
          <el-icon><Document /></el-icon>
          <span>审计日志</span>
        </el-menu-item>
      </el-menu>
    </el-aside>

    <!-- 右侧主区域 -->
    <el-container>
      <el-header class="header">
        <div class="header-left">{{ currentTitle }}</div>
        <div class="header-right">
          <el-dropdown @command="handleCommand">
            <span class="user-info">
              <el-icon><User /></el-icon>
              {{ authStore.user?.username || '用户' }}
            </span>
            <template #dropdown>
              <el-dropdown-menu>
                <el-dropdown-item command="logout">退出登录</el-dropdown-item>
              </el-dropdown-menu>
            </template>
          </el-dropdown>
        </div>
      </el-header>
      <el-main class="content">
        <router-view />
      </el-main>
    </el-container>
  </el-container>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useAuthStore } from '@/stores/authStore'

const route = useRoute()
const router = useRouter()
const authStore = useAuthStore()

const activeMenu = computed(() => {
  const path = route.path
  // 任务详情页高亮任务列表
  if (path.startsWith('/query/jobs/')) return '/query/jobs'
  return path
})

const currentTitle = computed(() => (route.meta?.title as string) || '')

function handleCommand(command: string) {
  if (command === 'logout') {
    authStore.logout()
    router.push('/login')
  }
}
</script>
```

### 5. 创建所有 View 和 Component 的空壳文件

每个 View 文件写一个基础骨架：

```vue
<template>
  <div class="xxx-view">
    <h1>页面名称</h1>
    <!-- TODO: 具体内容在对应任务中实现 -->
  </div>
</template>

<script setup lang="ts">
// TODO: 实现在 Task XX 中
</script>
```

每个 Component 文件同理，写好 props 定义的骨架。

### 6. 创建 TypeScript 类型定义

`src/types/metadata.d.ts`：

```typescript
export interface Metalake {
  name: string
  properties: Record<string, string>
}

export interface Catalog {
  name: string
  type: string
  properties: Record<string, string>
}

export interface Schema {
  name: string
}

export interface Table {
  name: string
  columns: Column[]
  properties: Record<string, string>
}

export interface Column {
  name: string
  type: string
  nullable: boolean
  comment: string
}
```

`src/types/query.d.ts`：

```typescript
export type QueryType = 'PREVIEW' | 'EXPORT' | 'METADATA' | 'RUNTIME_METADATA'
export type QueryStatus = 'CREATED' | 'ANALYZING' | 'REJECTED' | 'SUBMITTED' | 'RUNNING' | 'FINISHED' | 'FAILED' | 'CANCELLED' | 'TIMEOUT' | 'CLEANED'
export type RiskLevel = 'LOW' | 'MEDIUM' | 'HIGH' | 'REJECTED'

export interface QueryJob {
  queryId: string
  userId: string
  metalake: string
  catalogName: string
  schemaName: string
  queryType: QueryType
  routeType: string
  rawSql: string
  rewriteSql: string
  status: QueryStatus
  riskLevel: RiskLevel
  resultPath: string
  resultFormat: string
  errorMessage: string
  submitTime: string
  startTime: string
  endTime: string
  createdAt: string
}

export interface SqlAnalysisResult {
  routeType: 'GRAVITINO' | 'SESSION_JOB' | 'APPLICATION_JOB'
  riskLevel: RiskLevel
  riskItems: string[]
  rewrittenSql: string
}
```

### 7. 验证前端启动

```bash
cd /Users/xujiawei/magic/workbench/paimon-gateway/gateway-web
npm run dev
```

确保浏览器打开 `http://localhost:3000` 不报错，能看到登录页或空白布局。

## 验收标准

1. ✅ `npm run dev` 能正常启动，无编译错误
2. ✅ 路由配置完整（8 个页面路由），导航守卫生效
3. ✅ Pinia 6 个 Store 骨架文件存在
4. ✅ API 层 6 个文件存在，Axios 实例配置正确（拦截器、401 处理）
5. ✅ MainLayout 布局渲染正常（侧边栏 + 顶栏 + 内容区）
6. ✅ TypeScript 类型定义文件存在
7. ✅ Element Plus 自动导入配置生效
