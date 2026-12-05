import { defineStore } from 'pinia'
import { computed, ref } from 'vue'
import { apiUrl, trustedAbsoluteApiUrl } from '../services/http'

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

interface SessionStamp {
  token: string
  generation: number
}

export const useAuthStore = defineStore('auth', () => {
  const accessToken = ref(sessionStorage.getItem(TOKEN_STORAGE_KEY))
  const identity = ref<Identity | null>(null)
  const initialized = ref(false)
  const isAuthenticated = computed(() => accessToken.value !== null && identity.value !== null)
  let sessionGeneration = accessToken.value === null ? 0 : 1
  let unauthorizedHandler: UnauthorizedHandler | undefined

  function currentSession(): SessionStamp | null {
    return accessToken.value === null
      ? null
      : { token: accessToken.value, generation: sessionGeneration }
  }

  function isCurrentSession(session: SessionStamp): boolean {
    return sessionGeneration === session.generation && accessToken.value === session.token
  }

  function clearSession(expected?: SessionStamp): boolean {
    if (expected !== undefined && !isCurrentSession(expected)) {
      return false
    }
    sessionGeneration += 1
    accessToken.value = null
    identity.value = null
    sessionStorage.removeItem(TOKEN_STORAGE_KEY)
    return true
  }

  function clearSessionAtGeneration(expectedGeneration: number): void {
    if (sessionGeneration === expectedGeneration) {
      clearSession()
    }
  }

  function establishSession(token: string, expectedGeneration: number): SessionStamp | null {
    if (sessionGeneration !== expectedGeneration) {
      return null
    }
    sessionGeneration += 1
    accessToken.value = token
    identity.value = null
    sessionStorage.setItem(TOKEN_STORAGE_KEY, token)
    return { token, generation: sessionGeneration }
  }

  function setUnauthorizedHandler(handler: UnauthorizedHandler): void {
    unauthorizedHandler = handler
  }

  async function sendAuthenticated(target: string, init: RequestInit): Promise<Response> {
    const requestSession = currentSession()
    if (requestSession === null) {
      await unauthorizedHandler?.()
      return new Response(null, { status: 401 })
    }

    const headers = Object.fromEntries(new Headers(init.headers).entries())
    headers.Authorization = `Bearer ${requestSession.token}`
    const requestInit: RequestInit = { ...init, headers }
    const response = await fetch(target, requestInit)
    if (response.status === 401 && clearSession(requestSession)) {
      await unauthorizedHandler?.()
    }
    return response
  }

  function authenticatedFetch(path: string, init: RequestInit = {}): Promise<Response> {
    return sendAuthenticated(apiUrl(path), init)
  }

  function authenticatedFetchAbsolute(url: string, init: RequestInit = {}): Promise<Response> {
    return sendAuthenticated(trustedAbsoluteApiUrl(url), init)
  }

  async function loadIdentity(session: SessionStamp): Promise<void> {
    if (!isCurrentSession(session)) {
      throw new Error('Identity response is stale')
    }
    const response = await authenticatedFetch('/api/auth/me')
    if (!isCurrentSession(session)) {
      throw new Error('Identity response is stale')
    }
    if (!response.ok) {
      throw new Error(`Identity request failed with status ${response.status}`)
    }
    const body: unknown = await response.json()
    if (!isCurrentSession(session)) {
      throw new Error('Identity response is stale')
    }
    if (!isIdentity(body)) {
      throw new Error('Identity response is invalid')
    }
    identity.value = body
  }

  async function login(username: string, password: string): Promise<void> {
    const loginGeneration = sessionGeneration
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
      clearSessionAtGeneration(loginGeneration)
      throw new Error('Login response is invalid', { cause })
    }
    if (!isAccessTokenResponse(body)) {
      clearSessionAtGeneration(loginGeneration)
      throw new Error('Login response is invalid')
    }
    const session = establishSession(body.accessToken, loginGeneration)
    if (session === null) {
      throw new Error('Login response is stale')
    }
    try {
      await loadIdentity(session)
      initialized.value = true
    } catch (error) {
      clearSession(session)
      throw error
    }
  }

  async function bootstrap(): Promise<void> {
    if (initialized.value) {
      return
    }
    const session = currentSession()
    try {
      if (session !== null) {
        await loadIdentity(session)
      }
    } catch {
      if (session !== null) {
        clearSession(session)
      }
    } finally {
      initialized.value = true
    }
  }

  function logout(): void {
    clearSession()
    initialized.value = true
  }

  return {
    identity,
    initialized,
    isAuthenticated,
    authenticatedFetch,
    authenticatedFetchAbsolute,
    bootstrap,
    login,
    logout,
    setUnauthorizedHandler,
  }
})
