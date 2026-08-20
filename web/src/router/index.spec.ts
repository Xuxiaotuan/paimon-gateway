import { describe, expect, it } from 'vitest'
import { safeInternalRedirect } from './index'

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
