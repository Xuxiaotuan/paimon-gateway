import { afterEach, describe, expect, it, vi } from 'vitest'

async function resolveApiUrl(baseUrl: string, path: string): Promise<string> {
  vi.stubEnv('VITE_API_BASE_URL', baseUrl)
  vi.resetModules()
  const { apiUrl } = await import('./http')
  return apiUrl(path)
}

afterEach(() => {
  vi.unstubAllEnvs()
  vi.resetModules()
})

describe('apiUrl', () => {
  it.each([
    ['', '/api/auth/me', '/api/auth/me'],
    ['/gateway/', '/api/auth/me', '/gateway/api/auth/me'],
    ['/gateway///', 'api/auth/me', '/gateway/api/auth/me'],
    ['https://gateway.example/root/', 'api/auth/me', 'https://gateway.example/root/api/auth/me'],
  ])('joins base %s and path %s without changing the deployment prefix', async (baseUrl, path, expected) => {
    await expect(resolveApiUrl(baseUrl, path)).resolves.toBe(expected)
  })
})
