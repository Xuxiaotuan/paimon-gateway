// @vitest-environment-options {"url":"https://app.example/"}
import { afterEach, describe, expect, it, vi } from 'vitest'

async function resolveApiUrl(baseUrl: string, path: string): Promise<string> {
  vi.stubEnv('VITE_API_BASE_URL', baseUrl)
  vi.resetModules()
  const { apiUrl } = await import('./http')
  return apiUrl(path)
}

async function resolveTrustedUrl(baseUrl: string, target: string): Promise<string> {
  vi.stubEnv('VITE_API_BASE_URL', baseUrl)
  vi.resetModules()
  const { trustedAbsoluteApiUrl } = await import('./http')
  return trustedAbsoluteApiUrl(target)
}

afterEach(() => {
  vi.unstubAllEnvs()
  vi.unstubAllGlobals()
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

describe('trustedAbsoluteApiUrl', () => {
  it('accepts only the exact configured API origin', async () => {
    await expect(resolveTrustedUrl(
      'https://gateway.example/root',
      'https://gateway.example/results/file.csv?token=signed',
    )).resolves.toBe('https://gateway.example/results/file.csv?token=signed')
  })

  it.each([
    ['hostile origin', 'https://gateway.example', 'https://attacker.example/result'],
    ['username', 'https://gateway.example', 'https://user@gateway.example/result'],
    ['password', 'https://gateway.example', 'https://user:secret@gateway.example/result'],
    ['HTTPS downgrade', 'http://gateway.example', 'http://gateway.example/result'],
    ['javascript scheme', 'https://gateway.example', 'javascript:alert(1)'],
    ['data scheme', 'https://gateway.example', 'data:text/plain,secret'],
    ['protocol-relative URL', 'https://gateway.example', '//gateway.example/result'],
  ])('rejects %s', async (_name, baseUrl, target) => {
    await expect(resolveTrustedUrl(baseUrl, target)).rejects.toThrow('下载地址无效')
  })
})
