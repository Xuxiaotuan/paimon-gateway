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

function isNonBlankString(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0
}

function isAccessTokenResponse(value: unknown): value is AccessTokenResponse {
  if (typeof value !== 'object' || value === null) {
    return false
  }
  const candidate = value as Partial<AccessTokenResponse>
  return isNonBlankString(candidate.accessToken)
    && candidate.tokenType === 'Bearer'
    && typeof candidate.expiresIn === 'number'
    && Number.isFinite(candidate.expiresIn)
    && candidate.expiresIn > 0
}

function isIdentity(value: unknown): value is Identity {
  if (typeof value !== 'object' || value === null) {
    return false
  }
  const candidate = value as Partial<Identity>
  return isNonBlankString(candidate.tenantId) && isNonBlankString(candidate.requesterId)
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
    const requestToken = accessToken.value
    if (requestToken === null) {
      clearSession()
      await unauthorizedHandler?.()
      return new Response(null, { status: 401 })
    }

    const headers = Object.fromEntries(new Headers(init.headers).entries())
    headers.Authorization = `Bearer ${requestToken}`
    const requestInit: RequestInit = { ...init, headers }
    const response = await fetch(apiUrl(path), requestInit)
    if (response.status === 401 && accessToken.value === requestToken) {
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
    const body: unknown = await response.json()
    if (!isIdentity(body)) {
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

    let body: unknown
    try {
      body = await response.json()
    } catch (cause) {
      clearSession()
      throw new Error('Login response is invalid', { cause })
    }
    if (!isAccessTokenResponse(body)) {
      clearSession()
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
