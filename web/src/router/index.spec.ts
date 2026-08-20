import { createPinia } from 'pinia'
import { createMemoryHistory } from 'vue-router'
import { describe, expect, it } from 'vitest'
import { createAppRouter, safeInternalRedirect } from './index'

describe('safeInternalRedirect', () => {
  it.each([
    'https://attacker.example/steal',
    '//attacker.example/steal',
    '/%2f%2fattacker.example/steal',
    '/%252f%252fattacker.example/steal',
    '/%5c%5cattacker.example/steal',
    '/%255c%255cattacker.example/steal',
    '/safe%0d%0aX-Injected:true',
    '/safe\u0000suffix',
  ])('rejects unsafe or encoded redirect %s', (redirect) => {
    expect(safeInternalRedirect(redirect)).toBeNull()
  })

  it('keeps an ordinary internal path with query and fragment', () => {
    expect(safeInternalRedirect('/jobs?limit=10#recent')).toBe('/jobs?limit=10#recent')
  })
})

describe('operations console routes', () => {
  it('registers each authenticated operations destination and job detail route', () => {
    const router = createAppRouter(createPinia(), createMemoryHistory())

    expect(router.getRoutes().map((route) => route.name)).toEqual(expect.arrayContaining([
      'dashboard', 'jobs', 'job-detail', 'policies', 'audit',
    ]))
    expect(router.resolve('/jobs/11111111-1111-4111-8111-111111111111?attempt=2').name)
      .toBe('job-detail')
  })
})
