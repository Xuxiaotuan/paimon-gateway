import { createPinia } from 'pinia'
import { fireEvent, render, screen } from '@testing-library/vue'
import { defineComponent } from 'vue'
import { createMemoryHistory, createRouter } from 'vue-router'
import { describe, expect, it } from 'vitest'
import AppLayout from './AppLayout.vue'

describe('AppLayout operations navigation', () => {
  it('exposes every authenticated route through keyboard-accessible landmarks and links', async () => {
    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{
        path: '/',
        component: AppLayout,
        children: [
          { path: 'dashboard', component: { template: '<p>dashboard route</p>' } },
          { path: 'jobs', component: { template: '<p>jobs route</p>' } },
          { path: 'metadata', component: { template: '<p>metadata route</p>' } },
          { path: 'sql', component: { template: '<p>sql route</p>' } },
          { path: 'policies', component: { template: '<p>policies route</p>' } },
          { path: 'audit', component: { template: '<p>audit route</p>' } },
        ],
      }],
    })
    await router.push('/dashboard')
    await router.isReady()
    render(defineComponent({ template: '<RouterView />' }), { global: { plugins: [createPinia(), router] } })

    const navigation = screen.getByRole('navigation', { name: '主导航' })
    const links = Array.from(navigation.querySelectorAll('a')).map((link) => [link.textContent?.trim(), link.getAttribute('href')])
    expect(links).toEqual([
      ['Dashboard', '/dashboard'],
      ['任务', '/jobs'],
      ['元数据', '/metadata'],
      ['SQL 工作台', '/sql'],
      ['策略', '/policies'],
      ['审计', '/audit'],
    ])
    expect(screen.getByRole('main')).not.toBeNull()
    expect(screen.getByRole('button', { name: '退出登录' })).not.toBeNull()

    const menuToggle = screen.getByRole('button', { name: '打开主导航' })
    expect(menuToggle.getAttribute('aria-expanded')).toBe('false')
    expect(navigation.getAttribute('data-mobile-open')).toBe('false')
    await fireEvent.click(menuToggle)
    expect(screen.getByRole('button', { name: '关闭主导航' }).getAttribute('aria-expanded')).toBe('true')
    expect(navigation.getAttribute('data-mobile-open')).toBe('true')
  })
})
