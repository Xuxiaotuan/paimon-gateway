import { createPinia } from 'pinia'
import { render, screen, waitFor } from '@testing-library/vue'
import userEvent from '@testing-library/user-event'
import { createMemoryHistory, RouterView } from 'vue-router'
import { defineComponent } from 'vue'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createAppRouter } from '../router'
import { useAuthStore } from '../stores/auth'

const Root = defineComponent({
  components: { RouterView },
  template: '<RouterView />',
})

function response(status: number, body?: unknown): Response {
  return new Response(body === undefined ? null : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

async function renderAt(path: string) {
  const pinia = createPinia()
  const router = createAppRouter(pinia, createMemoryHistory())
  await router.push(path)
  await router.isReady()
  const result = render(Root, { global: { plugins: [pinia, router] } })
  return { ...result, pinia, router }
}

async function submitCredentials() {
  const user = userEvent.setup()
  await user.type(screen.getByLabelText('用户名'), 'operator')
  await user.type(screen.getByLabelText('密码'), 'correct horse')
  await user.click(screen.getByRole('button', { name: '登录' }))
}

describe('authentication shell', () => {
  const fetchMock = vi.fn<typeof fetch>()

  beforeEach(() => {
    fetchMock.mockReset()
    vi.stubGlobal('fetch', fetchMock)
  })

  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('logs in, validates identity, and returns to the requested internal route', async () => {
    fetchMock
      .mockResolvedValueOnce(response(200, {
        accessToken: 'access-token',
        tokenType: 'Bearer',
        expiresIn: 3600,
      }))
      .mockResolvedValueOnce(response(200, {
        tenantId: 'tenant-a',
        requesterId: 'alice',
      }))

    const { router, pinia } = await renderAt('/login?redirect=%2F')
    await submitCredentials()

    await waitFor(() => expect(router.currentRoute.value.fullPath).toBe('/'))
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBe('access-token')
    expect(useAuthStore(pinia).identity).toEqual({ tenantId: 'tenant-a', requesterId: 'alice' })

    expect(fetchMock).toHaveBeenNthCalledWith(1, '/api/auth/login', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ username: 'operator', password: 'correct horse' }),
    })
    expect(fetchMock).toHaveBeenNthCalledWith(2, '/api/auth/me', {
      headers: { Authorization: 'Bearer access-token' },
    })
  })

  it('shows a controlled error and does not persist credentials after login 401', async () => {
    fetchMock.mockResolvedValueOnce(response(401))
    const { router } = await renderAt('/login')

    await submitCredentials()

    expect((await screen.findByRole('alert')).textContent).toContain('用户名或密码不正确')
    expect(router.currentRoute.value.name).toBe('login')
    expect(sessionStorage.length).toBe(0)
    expect(fetchMock).toHaveBeenCalledWith('/api/auth/login', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ username: 'operator', password: 'correct horse' }),
    })
  })

  it('restores a tab session only after validating identity with the bearer token', async () => {
    sessionStorage.setItem('paimon-gateway.access-token', 'restored-token')
    fetchMock.mockResolvedValueOnce(response(200, {
      tenantId: 'tenant-b',
      requesterId: 'bob',
    }))

    const { router, pinia } = await renderAt('/')

    expect(router.currentRoute.value.fullPath).toBe('/')
    expect(useAuthStore(pinia).identity).toEqual({ tenantId: 'tenant-b', requesterId: 'bob' })
    expect(fetchMock).toHaveBeenCalledWith('/api/auth/me', {
      headers: { Authorization: 'Bearer restored-token' },
    })
  })

  it('redirects an unauthenticated protected route to login without making a request', async () => {
    const { router } = await renderAt('/')

    expect(router.currentRoute.value.name).toBe('login')
    expect(router.currentRoute.value.query.redirect).toBe('/')
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it.each(['https://attacker.example/steal', '//attacker.example/steal']) (
    'rejects unsafe login redirect %s',
    async (redirect) => {
      fetchMock
        .mockResolvedValueOnce(response(200, {
          accessToken: 'safe-token',
          tokenType: 'Bearer',
          expiresIn: 3600,
        }))
        .mockResolvedValueOnce(response(200, {
          tenantId: 'tenant-a',
          requesterId: 'alice',
        }))
      const { router } = await renderAt(`/login?redirect=${encodeURIComponent(redirect)}`)

      await submitCredentials()

      await waitFor(() => expect(router.currentRoute.value.fullPath).toBe('/'))
    },
  )

  it('clears a rejected restored session and finishes the guard on login', async () => {
    sessionStorage.setItem('paimon-gateway.access-token', 'expired-token')
    fetchMock.mockResolvedValueOnce(response(401))

    const { router, pinia } = await renderAt('/')

    expect(router.currentRoute.value.name).toBe('login')
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBeNull()
    expect(useAuthStore(pinia).identity).toBeNull()
    expect(fetchMock).toHaveBeenCalledWith('/api/auth/me', {
      headers: { Authorization: 'Bearer expired-token' },
    })
  })

  it('clears the session and redirects when an authenticated request returns 401', async () => {
    sessionStorage.setItem('paimon-gateway.access-token', 'active-token')
    fetchMock
      .mockResolvedValueOnce(response(200, {
        tenantId: 'tenant-a',
        requesterId: 'alice',
      }))
      .mockResolvedValueOnce(response(401))
    const { router, pinia } = await renderAt('/')

    await useAuthStore(pinia).authenticatedFetch('/api/protected-resource')

    await waitFor(() => expect(router.currentRoute.value.name).toBe('login'))
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBeNull()
    expect(fetchMock).toHaveBeenNthCalledWith(2, '/api/protected-resource', {
      headers: { Authorization: 'Bearer active-token' },
    })
  })
})
