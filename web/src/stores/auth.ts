import { defineStore } from 'pinia'
import { computed, ref } from 'vue'
import { apiUrl } from '../services/http'

const TOKEN_STORAGE_KEY = 'paimon-gateway.access-token'

export interface Identity {
  tenantId: string
  requesterId: string
}

interface AccessTokenResponse {
  accessToken: string
  tokenType: string
  expiresIn: number
}

export class InvalidCredentialsError extends Error {
  constructor() {
    super('Invalid credentials')
    this.name = 'InvalidCredentialsError'
  }
}

type UnauthorizedHandler = () => void | Promise<void>

export const useAuthStore = defineStore('auth', () => {
  const accessToken = ref(sessionStorage.getItem(TOKEN_STORAGE_KEY))
  const identity = ref<Identity | null>(null)
  const initialized = ref(false)
  const isAuthenticated = computed(() => accessToken.value !== null && identity.value !== null)
  let unauthorizedHandler: UnauthorizedHandler | undefined

  function clearSession(): void {
    accessToken.value = null
    identity.value = null
    sessionStorage.removeItem(TOKEN_STORAGE_KEY)
  }

  function setUnauthorizedHandler(handler: UnauthorizedHandler): void {
    unauthorizedHandler = handler
  }

  async function authenticatedFetch(path: string, init: RequestInit = {}): Promise<Response> {
    if (accessToken.value === null) {
      clearSession()
      await unauthorizedHandler?.()
      return new Response(null, { status: 401 })
    }

    const headers = Object.fromEntries(new Headers(init.headers).entries())
    headers.Authorization = `Bearer ${accessToken.value}`
    const requestInit: RequestInit = { ...init, headers }
    const response = await fetch(apiUrl(path), requestInit)
    if (response.status === 401) {
      clearSession()
      await unauthorizedHandler?.()
    }
    return response
  }

  async function loadIdentity(): Promise<void> {
    const response = await authenticatedFetch('/api/auth/me')
    if (!response.ok) {
      throw new Error(`Identity request failed with status ${response.status}`)
    }
    const body = await response.json() as Identity
    if (typeof body.tenantId !== 'string' || typeof body.requesterId !== 'string') {
      throw new Error('Identity response is invalid')
    }
    identity.value = body
  }

  async function login(username: string, password: string): Promise<void> {
    const response = await fetch(apiUrl('/api/auth/login'), {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ username, password }),
    })
    if (response.status === 401) {
      throw new InvalidCredentialsError()
    }
    if (!response.ok) {
      throw new Error(`Login request failed with status ${response.status}`)
    }

    const body = await response.json() as AccessTokenResponse
    if (typeof body.accessToken !== 'string' || body.tokenType !== 'Bearer') {
      throw new Error('Login response is invalid')
    }
    accessToken.value = body.accessToken
    sessionStorage.setItem(TOKEN_STORAGE_KEY, body.accessToken)
    try {
      await loadIdentity()
    } catch (error) {
      clearSession()
      throw error
    }
  }

  async function bootstrap(): Promise<void> {
    if (initialized.value) {
      return
    }
    try {
      if (accessToken.value !== null) {
        await loadIdentity()
      }
    } catch {
      clearSession()
    } finally {
      initialized.value = true
    }
  }

  function logout(): void {
    clearSession()
  }

  return {
    accessToken,
    identity,
    initialized,
    isAuthenticated,
    authenticatedFetch,
    bootstrap,
    login,
    logout,
    setUnauthorizedHandler,
  }
})
