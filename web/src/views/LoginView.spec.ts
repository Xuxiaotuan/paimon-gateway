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

function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise
  })
  return { promise, resolve }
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

  it('keeps a new login when an older authenticated request later returns 401', async () => {
    sessionStorage.setItem('paimon-gateway.access-token', 'old-token')
    const oldResponse = deferred<Response>()
    fetchMock
      .mockResolvedValueOnce(response(200, {
        tenantId: 'tenant-old',
        requesterId: 'old-user',
      }))
      .mockReturnValueOnce(oldResponse.promise)
      .mockResolvedValueOnce(response(200, {
        accessToken: 'new-token',
        tokenType: 'Bearer',
        expiresIn: 3600,
      }))
      .mockResolvedValueOnce(response(200, {
        tenantId: 'tenant-new',
        requesterId: 'new-user',
      }))
    const { router, pinia } = await renderAt('/')
    const auth = useAuthStore(pinia)

    const staleRequest = auth.authenticatedFetch('/api/slow-request')
    await auth.login('new-user', 'new-password')
    oldResponse.resolve(response(401))
    await staleRequest

    expect(router.currentRoute.value.fullPath).toBe('/')
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBe('new-token')
    expect(auth.identity).toEqual({ tenantId: 'tenant-new', requesterId: 'new-user' })
    expect(fetchMock).toHaveBeenNthCalledWith(2, '/api/slow-request', {
      headers: { Authorization: 'Bearer old-token' },
    })
  })

  it('keeps a reauthenticated session when an old request returns 401 for the same token string', async () => {
    sessionStorage.setItem('paimon-gateway.access-token', 'repeated-token')
    const oldResponse = deferred<Response>()
    fetchMock
      .mockResolvedValueOnce(response(200, {
        tenantId: 'tenant-a',
        requesterId: 'old-user',
      }))
      .mockReturnValueOnce(oldResponse.promise)
      .mockResolvedValueOnce(response(200, {
        accessToken: 'repeated-token',
        tokenType: 'Bearer',
        expiresIn: 3600,
      }))
      .mockResolvedValueOnce(response(200, {
        tenantId: 'tenant-a',
        requesterId: 'new-user',
      }))
    const { router, pinia } = await renderAt('/')
    const auth = useAuthStore(pinia)

    const staleRequest = auth.authenticatedFetch('/api/same-token-request')
    await auth.login('new-user', 'new-password')
    oldResponse.resolve(response(401))
    await staleRequest

    expect(router.currentRoute.value.fullPath).toBe('/')
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBe('repeated-token')
    expect(sessionStorage.length).toBe(1)
    expect(auth.identity).toEqual({ tenantId: 'tenant-a', requesterId: 'new-user' })
  })

  it('does not restore identity when bootstrap completes after logout', async () => {
    sessionStorage.setItem('paimon-gateway.access-token', 'restored-token')
    const identityResponse = deferred<Response>()
    fetchMock.mockReturnValueOnce(identityResponse.promise)
    const pinia = createPinia()
    const auth = useAuthStore(pinia)

    const bootstrap = auth.bootstrap()
    auth.logout()
    identityResponse.resolve(response(200, {
      tenantId: 'tenant-a',
      requesterId: 'stale-user',
    }))
    await bootstrap

    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBeNull()
    expect(auth.identity).toBeNull()
  })

  it('does not establish a login whose response arrives after logout', async () => {
    const loginResponse = deferred<Response>()
    fetchMock
      .mockReturnValueOnce(loginResponse.promise)
      .mockResolvedValueOnce(response(200, {
        tenantId: 'tenant-a',
        requesterId: 'stale-user',
      }))
    const pinia = createPinia()
    const auth = useAuthStore(pinia)

    const loginResult = auth.login('operator', 'password').then(
      () => 'resolved',
      () => 'rejected',
    )
    auth.logout()
    loginResponse.resolve(response(200, {
      accessToken: 'late-token',
      tokenType: 'Bearer',
      expiresIn: 3600,
    }))

    expect(await loginResult).toBe('rejected')
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBeNull()
    expect(auth.identity).toBeNull()
  })

  it('does not let an old invalid login response clear a newer session', async () => {
    sessionStorage.setItem('paimon-gateway.access-token', 'repeated-token')
    const staleLoginResponse = deferred<Response>()
    fetchMock
      .mockReturnValueOnce(staleLoginResponse.promise)
      .mockResolvedValueOnce(response(200, {
        accessToken: 'repeated-token',
        tokenType: 'Bearer',
        expiresIn: 3600,
      }))
      .mockResolvedValueOnce(response(200, {
        tenantId: 'tenant-a',
        requesterId: 'new-user',
      }))
    const pinia = createPinia()
    const auth = useAuthStore(pinia)
    auth.identity = { tenantId: 'tenant-a', requesterId: 'old-user' }

    const staleLogin = auth.login('old-user', 'password').catch(() => undefined)
    await auth.login('new-user', 'password')
    staleLoginResponse.resolve(response(200, {
      accessToken: ' ',
      tokenType: 'Bearer',
      expiresIn: 3600,
    }))
    await staleLogin

    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBe('repeated-token')
    expect(auth.identity).toEqual({ tenantId: 'tenant-a', requesterId: 'new-user' })
  })

  it('submits credentials only once when duplicate submit events occur together', async () => {
    const pendingLogin = deferred<Response>()
    fetchMock.mockReturnValue(pendingLogin.promise)
    const { container } = await renderAt('/login')
    const form = container.querySelector('form')
    expect(form).not.toBeNull()

    form!.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
    form!.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))

    expect(fetchMock).toHaveBeenCalledTimes(1)
    pendingLogin.resolve(response(401))
    expect((await screen.findByRole('alert')).textContent).toContain('用户名或密码不正确')
    expect(screen.getByRole('button', { name: '登录' }).hasAttribute('disabled')).toBe(false)
    expect(sessionStorage.length).toBe(0)
  })

  it.each([
    ['blank access token', { accessToken: '   ', tokenType: 'Bearer', expiresIn: 3600 }],
    ['non-Bearer token type', { accessToken: 'token', tokenType: 'bearer', expiresIn: 3600 }],
    ['zero expiry', { accessToken: 'token', tokenType: 'Bearer', expiresIn: 0 }],
    ['negative expiry', { accessToken: 'token', tokenType: 'Bearer', expiresIn: -1 }],
    ['nonnumeric expiry', { accessToken: 'token', tokenType: 'Bearer', expiresIn: '3600' }],
  ])('rejects %s and clears the existing session', async (_name, payload) => {
    sessionStorage.setItem('paimon-gateway.access-token', 'existing-token')
    fetchMock.mockResolvedValueOnce(response(200, payload))
    const pinia = createPinia()
    const auth = useAuthStore(pinia)
    auth.identity = { tenantId: 'existing-tenant', requesterId: 'existing-user' }

    await expect(auth.login('operator', 'password')).rejects.toThrow('Login response is invalid')

    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBeNull()
    expect(auth.identity).toBeNull()
  })

  it('rejects a JSON expiry that overflows to a non-finite number', async () => {
    sessionStorage.setItem('paimon-gateway.access-token', 'existing-token')
    fetchMock.mockResolvedValueOnce(new Response(
      '{"accessToken":"token","tokenType":"Bearer","expiresIn":1e400}',
      { status: 200, headers: { 'Content-Type': 'application/json' } },
    ))
    const pinia = createPinia()
    const auth = useAuthStore(pinia)

    await expect(auth.login('operator', 'password')).rejects.toThrow('Login response is invalid')

    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBeNull()
  })

  it.each([
    ['blank tenant', { tenantId: '   ', requesterId: 'alice' }],
    ['blank requester', { tenantId: 'tenant-a', requesterId: '' }],
    ['nonnumeric tenant', { tenantId: 42, requesterId: 'alice' }],
  ])('rejects %s from identity restoration and fails closed', async (_name, payload) => {
    sessionStorage.setItem('paimon-gateway.access-token', 'restored-token')
    fetchMock.mockResolvedValueOnce(response(200, payload))

    const { router, pinia } = await renderAt('/')

    expect(router.currentRoute.value.name).toBe('login')
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBeNull()
    expect(useAuthStore(pinia).identity).toBeNull()
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })
})
