import type { Pinia } from 'pinia'
import { createRouter, createWebHistory, type RouterHistory } from 'vue-router'
import AppLayout from '../layouts/AppLayout.vue'
import { useAuthStore } from '../stores/auth'
import LoginView from '../views/LoginView.vue'
import MetadataView from '../views/MetadataView.vue'
import SqlWorkbenchView from '../views/SqlWorkbenchView.vue'

export function safeInternalRedirect(value: unknown): string | null {
  if (typeof value !== 'string') {
    return null
  }

  let candidate = value
  for (let depth = 0; depth < 5; depth += 1) {
    if (!candidate.startsWith('/')
      || candidate.startsWith('//')
      || candidate.includes('\\')
      || /[\u0000-\u001f\u007f]/.test(candidate)) {
      return null
    }
    let decoded: string
    try {
      decoded = decodeURIComponent(candidate)
    } catch {
      return null
    }
    if (decoded === candidate) {
      return value
    }
    candidate = decoded
  }
  return null
}

export function createAppRouter(pinia: Pinia, history: RouterHistory = createWebHistory()) {
  const router = createRouter({
    history,
    routes: [
      { path: '/login', name: 'login', component: LoginView },
      {
        path: '/',
        component: AppLayout,
        meta: { requiresAuth: true },
        children: [
          { path: '', name: 'home', component: { template: '<p>欢迎使用 Paimon Gateway</p>' } },
          { path: 'metadata', name: 'metadata', component: MetadataView },
          { path: 'sql', name: 'sql', component: SqlWorkbenchView },
        ],
      },
      { path: '/:pathMatch(.*)*', redirect: '/' },
    ],
  })

  const auth = useAuthStore(pinia)
  auth.setUnauthorizedHandler(async () => {
    if (router.currentRoute.value.name !== 'login') {
      await router.replace({ name: 'login' })
    }
  })

  router.beforeEach(async (to) => {
    await auth.bootstrap()
    if (to.meta.requiresAuth && !auth.isAuthenticated) {
      return { name: 'login', query: { redirect: safeInternalRedirect(to.fullPath) ?? '/' } }
    }
    if (to.name === 'login' && auth.isAuthenticated) {
      return safeInternalRedirect(to.query.redirect) ?? '/'
    }
    return true
  })

  return router
}
