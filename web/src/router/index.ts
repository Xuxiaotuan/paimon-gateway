import type { Pinia } from 'pinia'
import { createRouter, createWebHistory, type RouterHistory } from 'vue-router'
import AppLayout from '../layouts/AppLayout.vue'
import { useAuthStore } from '../stores/auth'
import LoginView from '../views/LoginView.vue'

export function safeInternalRedirect(value: unknown): string | null {
  if (typeof value !== 'string' || !value.startsWith('/') || value.startsWith('//')) {
    return null
  }
  if (value.includes('\\') || /[\r\n]/.test(value)) {
    return null
  }
  return value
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
        children: [{ path: '', name: 'home', component: { template: '<p>欢迎使用 Paimon Gateway</p>' } }],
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
