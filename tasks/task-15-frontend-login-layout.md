# Task 15：实现前端登录页与整体布局框架

## 元信息

| 字段 | 值 |
|---|---|
| ID | 15 |
| 阶段 | 前端页面（第 4 层） |
| 依赖 | Task 02（前端工程结构） |
| 对应设计章节 | 第 16.1 节（登录页）、第 17 节（路由）、第 18 节（组件）、第 19 节（状态管理） |
| 预估耗时 | 4-6 小时 |

## 目标

实现完整的登录流程（页面 + API + Token + 路由守卫）和整体布局框架（侧边栏 + 顶栏 + 内容区）。

## 执行步骤

### 1. 实现 LoginView.vue

`src/views/LoginView.vue`

```vue
<template>
  <div class="login-container">
    <div class="login-card">
      <div class="login-header">
        <h1>Paimon Safe Query Gateway</h1>
        <p>安全查询网关</p>
      </div>

      <el-form ref="formRef" :model="form" :rules="rules" @submit.prevent="handleLogin">
        <el-form-item prop="username">
          <el-input v-model="form.username" placeholder="用户名" size="large"
                    prefix-icon="User" />
        </el-form-item>
        <el-form-item prop="password">
          <el-input v-model="form.password" type="password" placeholder="密码" size="large"
                    prefix-icon="Lock" show-password @keyup.enter="handleLogin" />
        </el-form-item>
        <el-form-item>
          <el-button type="primary" size="large" :loading="loading"
                     style="width: 100%" @click="handleLogin">
            登 录
          </el-button>
        </el-form-item>
      </el-form>
    </div>
  </div>
</template>

<script setup lang="ts">
import { ref, reactive } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import type { FormInstance } from 'element-plus'
import { useAuthStore } from '@/stores/authStore'

const router = useRouter()
const authStore = useAuthStore()
const formRef = ref<FormInstance>()
const loading = ref(false)

const form = reactive({
  username: '',
  password: '',
})

const rules = {
  username: [{ required: true, message: '请输入用户名', trigger: 'blur' }],
  password: [{ required: true, message: '请输入密码', trigger: 'blur' }],
}

async function handleLogin() {
  const valid = await formRef.value?.validate().catch(() => false)
  if (!valid) return

  loading.value = true
  try {
    await authStore.login(form.username, form.password)
    ElMessage.success('登录成功')
    router.push('/dashboard')
  } catch (err: any) {
    ElMessage.error(err.response?.data?.message || '登录失败')
  } finally {
    loading.value = false
  }
}
</script>

<style scoped lang="scss">
.login-container {
  min-height: 100vh;
  display: flex;
  align-items: center;
  justify-content: center;
  background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);

  .login-card {
    width: 400px;
    padding: 40px;
    background: #fff;
    border-radius: 12px;
    box-shadow: 0 20px 60px rgba(0, 0, 0, 0.15);

    .login-header {
      text-align: center;
      margin-bottom: 32px;

      h1 { font-size: 20px; color: #303133; margin-bottom: 8px; }
      p { font-size: 14px; color: #909399; }
    }
  }
}
</style>
```

### 2. 完善 MainLayout.vue

`src/layouts/MainLayout.vue`

在 Task 02 骨架基础上完善：

- 左侧菜单宽度：220px，深色背景 #001529
- Logo 区域：显示 "Paimon Gateway"，高度 60px
- 菜单项：工作台、元数据浏览、SQL 工作台、查询任务、表策略配置、审计日志
- 顶部栏：左侧页面标题（从 route.meta.title 获取），右侧用户下拉菜单
- 内容区：`<router-view />`，padding 20px
- 任务详情页 `/query/jobs/:queryId` 高亮"查询任务"菜单项
- 响应式处理：小屏幕可折叠侧边栏

### 3. 完善 authStore

```typescript
// src/stores/authStore.ts
export const useAuthStore = defineStore('auth', () => {
  const token = ref<string>(localStorage.getItem('token') || '')
  const user = ref<UserInfo | null>(null)

  const isLoggedIn = computed(() => !!token.value)

  async function login(username: string, password: string) {
    const res = await loginApi({ username, password })
    token.value = res.data.token
    localStorage.setItem('token', token.value)
    user.value = res.data.user
  }

  async function fetchUser() {
    if (!token.value) return
    try {
      const res = await getMe()
      user.value = res.data
    } catch {
      logout()
    }
  }

  function logout() {
    logoutApi().catch(() => {})
    token.value = ''
    user.value = null
    localStorage.removeItem('token')
  }

  // 初始化时如果有 token 就获取用户信息
  if (token.value) {
    fetchUser()
  }

  return { token, user, isLoggedIn, login, fetchUser, logout }
})
```

### 4. 完善 Axios 拦截器

```typescript
// src/api/index.ts
const http = axios.create({
  baseURL: import.meta.env.VITE_API_BASE_URL || '/api',
  timeout: 30000,
})

// 请求拦截：自动带 Token
http.interceptors.request.use((config) => {
  const token = localStorage.getItem('token')
  if (token) {
    config.headers.Authorization = `Bearer ${token}`
  }
  return config
})

// 响应拦截
http.interceptors.response.use(
  (response) => {
    // 如果后端返回 code !== 200，视为业务错误
    const data = response.data
    if (data.code && data.code !== 200) {
      return Promise.reject(new Error(data.message))
    }
    return data
  },
  (error) => {
    if (error.response?.status === 401) {
      localStorage.removeItem('token')
      window.location.href = '/login'
    }
    return Promise.reject(error)
  }
)

export default http
```

### 5. 创建 API 模块

```typescript
// src/api/auth.ts
import http from './index'

export function login(data: { username: string; password: string }) {
  return http.post('/auth/login', data)
}

export function getMe() {
  return http.get('/auth/me')
}

export function logout() {
  return http.post('/auth/logout')
}
```

### 6. 创建工具函数

```typescript
// src/utils/storage.ts
export function getToken(): string | null {
  return localStorage.getItem('token')
}

export function setToken(token: string): void {
  localStorage.setItem('token', token)
}

export function removeToken(): void {
  localStorage.removeItem('token')
}
```

```typescript
// src/utils/format.ts
import dayjs from 'dayjs'

export function formatDateTime(date: string | Date): string {
  return dayjs(date).format('YYYY-MM-DD HH:mm:ss')
}

export function formatDuration(start: string, end: string): string {
  const ms = dayjs(end).diff(dayjs(start))
  if (ms < 1000) return ms + 'ms'
  if (ms < 60000) return (ms / 1000).toFixed(1) + 's'
  return Math.floor(ms / 60000) + 'min ' + Math.floor((ms % 60000) / 1000) + 's'
}

export function formatFileSize(bytes: number): string {
  if (bytes < 1024) return bytes + ' B'
  if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + ' KB'
  if (bytes < 1024 * 1024 * 1024) return (bytes / 1024 / 1024).toFixed(1) + ' MB'
  return (bytes / 1024 / 1024 / 1024).toFixed(2) + ' GB'
}
```

### 7. 创建全局样式

```scss
// src/styles/variables.scss
:root {
  --sidebar-width: 220px;
  --header-height: 60px;
  --primary-color: #409eff;
  --bg-dark: #001529;
}

// src/styles/index.scss
* { margin: 0; padding: 0; box-sizing: border-box; }
html, body, #app { height: 100%; }
body { font-family: 'Helvetica Neue', Helvetica, 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', Arial, sans-serif; }
```

### 8. 创建首页 DashboardView.vue 骨架

```vue
<template>
  <div class="dashboard-view">
    <!-- TODO: Task 20 实现 -->
    <el-row :gutter="16">
      <el-col :span="6" v-for="card in statCards" :key="card.title">
        <el-card shadow="hover">
          <div class="stat-card">
            <div class="stat-value">{{ card.value }}</div>
            <div class="stat-title">{{ card.title }}</div>
          </div>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>
```

## 验收标准

1. ✅ 访问 `/login` 显示美观的登录页面
2. ✅ 输入用户名密码登录成功后跳转 `/dashboard`
3. ✅ Token 正确存储到 localStorage
4. ✅ 未登录访问受保护页面自动跳转 `/login`
5. ✅ 主布局左侧菜单显示正确，可点击跳转
6. ✅ 顶栏显示当前页面标题和用户信息
7. ✅ 退出登录后 Token 清除，跳转回登录页
8. ✅ Axios 请求自动带 Authorization Header
9. ✅ 401 响应自动跳转登录页
10. ✅ 所有路由可正常切换，无白屏
