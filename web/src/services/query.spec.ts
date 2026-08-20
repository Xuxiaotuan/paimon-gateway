import { describe, expect, it, vi } from 'vitest'
import { createQueryClient, parsePreview } from './query'

function preview(columns: string[], rows: unknown[][], types = columns.map(() => 'STRING')) {
  return { columns, types, rows, truncated: false }
}

describe('parsePreview', () => {
  it.each([
    ['column name', preview(['x'.repeat(257)], [['value']])],
    ['column type', preview(['value'], [['value']], ['x'.repeat(257)])],
    ['cell text', preview(['value'], [['x'.repeat(32 * 1_024 + 1)]])],
  ])('rejects an oversized %s', (_name, value) => {
    expect(() => parsePreview(value)).toThrow('预览结果格式无效')
  })

  it('rejects more than 100,000 cells', () => {
    const columns = Array.from({ length: 101 }, (_, index) => `c${index}`)
    const row = Array.from({ length: 101 }, () => 'x')
    const rows = Array.from({ length: 1_000 }, () => row)

    expect(() => parsePreview(preview(columns, rows))).toThrow('预览结果格式无效')
  })

  it('rejects a cell deeper than eight nested containers', () => {
    let value: unknown = 'leaf'
    for (let depth = 0; depth < 9; depth += 1) value = { child: value }

    expect(() => parsePreview(preview(['value'], [[value]]))).toThrow('预览结果格式无效')
  })

  it.each([
    ['undefined', undefined],
    ['non-finite number', Number.POSITIVE_INFINITY],
    ['bigint', BigInt(1)],
    ['date object', new Date('2026-08-20T00:00:00Z')],
  ])('rejects unsupported JSON cell value %s', (_name, value) => {
    expect(() => parsePreview(preview(['value'], [[value]]))).toThrow('预览结果格式无效')
  })

  it('rejects cyclic cell objects', () => {
    const value: Record<string, unknown> = {}
    value.self = value

    expect(() => parsePreview(preview(['value'], [[value]]))).toThrow('预览结果格式无效')
  })

  it('rejects a preview exceeding the total render budget', () => {
    const columns = Array.from({ length: 100 }, (_, index) => `c${index}`)
    const row = Array.from({ length: 100 }, () => 'x'.repeat(21))
    const rows = Array.from({ length: 1_000 }, () => row)

    expect(() => parsePreview(preview(columns, rows))).toThrow('预览结果格式无效')
  })
})

describe('query operations client', () => {
  it('uses the bounded owner-scoped list contract and validates summaries', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify([{
      queryId: '11111111-1111-4111-8111-111111111111',
      attempt: 2,
      status: 'FINISHED',
      intent: 'EXPORT',
      catalog: 'lake',
      schema: 'analytics',
      exportFormat: 'CSV',
      createdAt: '2026-08-20T00:00:00Z',
      updatedAt: '2026-08-20T00:01:00Z',
      terminal: true,
      downloadable: true,
      failureCode: null,
    }]), { status: 200, headers: { 'Content-Type': 'application/json' } }))
    const client = createQueryClient(fetcher, vi.fn())
    const list = Reflect.get(client, 'list') as undefined | ((signal: AbortSignal) => Promise<unknown[]>)

    expect(typeof list).toBe('function')
    const result = await list!(new AbortController().signal)

    expect(result).toEqual([expect.objectContaining({
      queryId: '11111111-1111-4111-8111-111111111111',
      attempt: 2,
      status: 'FINISHED',
      downloadable: true,
    })])
    expect(fetcher).toHaveBeenCalledWith('/api/queries?limit=100', {
      signal: expect.any(AbortSignal),
    })
  })

  it('uses the exact attempt for detail, cancel and download grant operations', async () => {
    const summary = {
      queryId: '22222222-2222-4222-8222-222222222222', attempt: 3,
      status: 'RUNNING', intent: 'PREVIEW', catalog: 'lake', schema: 'analytics',
      exportFormat: 'CSV', createdAt: '2026-08-20T00:00:00Z',
      updatedAt: '2026-08-20T00:01:00Z', terminal: false, downloadable: false,
    }
    const fetcher = vi.fn()
      .mockResolvedValueOnce(new Response(JSON.stringify(summary), { status: 200 }))
      .mockResolvedValueOnce(new Response(null, { status: 202 }))
      .mockResolvedValueOnce(new Response(JSON.stringify({
        downloadUrl: `${window.location.origin}/api/query-results/download?token=signed`,
        expiresAt: '2026-08-20T00:05:00Z',
      }), { status: 200 }))
    const client = createQueryClient(fetcher, vi.fn()) as ReturnType<typeof createQueryClient> & {
      detail: (queryId: string, attempt: number, signal: AbortSignal) => Promise<unknown>
      cancel: (queryId: string, attempt: number, signal: AbortSignal) => Promise<void>
      grant: (queryId: string, signal: AbortSignal, attempt?: number) => Promise<unknown>
    }
    const signal = new AbortController().signal

    await expect(client.detail(summary.queryId, 3, signal)).resolves.toEqual(summary)
    await expect(client.cancel(summary.queryId, 3, signal)).resolves.toBeUndefined()
    await expect(client.grant(summary.queryId, signal, 3)).resolves.toEqual(expect.objectContaining({
      expiresAt: '2026-08-20T00:05:00Z',
    }))

    expect(fetcher.mock.calls.map(([url, init]) => [url, init?.method ?? 'GET'])).toEqual([
      [`/api/queries/${summary.queryId}?attempt=3`, 'GET'],
      [`/api/queries/${summary.queryId}/cancel?attempt=3`, 'POST'],
      [`/api/queries/${summary.queryId}/download?attempt=3`, 'GET'],
    ])
  })
})
