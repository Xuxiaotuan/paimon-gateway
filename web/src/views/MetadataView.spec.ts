import { createPinia } from 'pinia'
import { fireEvent, render, screen, waitFor } from '@testing-library/vue'
import { nextTick } from 'vue'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import MetadataView from './MetadataView.vue'

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function listResponse(names: string[]): Response {
  return jsonResponse(200, {
    code: 200,
    message: 'success',
    data: names.map((name) => ({ name })),
  })
}

function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise
  })
  return { promise, resolve }
}

async function flushUi() {
  await Promise.resolve()
  await Promise.resolve()
  await nextTick()
}

function renderView() {
  sessionStorage.setItem('paimon-gateway.access-token', 'metadata-token')
  return render(MetadataView, { global: { plugins: [createPinia()] } })
}

describe('MetadataView', () => {
  const fetchMock = vi.fn<typeof fetch>()

  beforeEach(() => {
    fetchMock.mockReset()
    vi.stubGlobal('fetch', fetchMock)
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.unstubAllGlobals()
  })

  it('shows an empty tree when the tenant has no visible catalogs', async () => {
    fetchMock.mockResolvedValueOnce(listResponse([]))

    renderView()

    expect(await screen.findByText('暂无可访问的 Catalog')).not.toBeNull()
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(fetchMock).toHaveBeenCalledWith('/api/metadata/catalogs', {
      headers: { Authorization: 'Bearer metadata-token' },
      signal: expect.any(AbortSignal),
    })
  })

  it('loads only the tree levels that the user expands', async () => {
    fetchMock.mockImplementation(async (input) => {
      const url = String(input)
      if (url === '/api/metadata/catalogs') return listResponse(['lake'])
      if (url === '/api/metadata/lake/schemas') return listResponse(['analytics'])
      if (url === '/api/metadata/lake/analytics/tables') return listResponse(['orders'])
      throw new Error(`Unexpected request: ${url}`)
    })

    renderView()
    const catalog = await screen.findByRole('button', { name: '展开 Catalog lake' })
    expect(fetchMock).toHaveBeenCalledTimes(1)

    await fireEvent.click(catalog)
    const schema = await screen.findByRole('button', { name: '展开 Schema analytics' })
    expect(fetchMock).toHaveBeenCalledTimes(2)

    await fireEvent.click(schema)
    expect(await screen.findByRole('button', { name: '查看表 orders' })).not.toBeNull()
    expect(fetchMock).toHaveBeenCalledTimes(3)

    await fireEvent.click(catalog)
    await fireEvent.click(catalog)
    expect(fetchMock).toHaveBeenCalledTimes(3)
  })

  it('polls a pending runtime tab at the same URL and renders escaped bounded rows', async () => {
    let runtimeCalls = 0
    const runtimeUrl = '/api/metadata/lake/analytics/orders/runtime/snapshots'
    fetchMock.mockImplementation(async (input) => {
      const url = String(input)
      if (url === '/api/metadata/catalogs') return listResponse(['lake'])
      if (url === '/api/metadata/lake/schemas') return listResponse(['analytics'])
      if (url === '/api/metadata/lake/analytics/tables') return listResponse(['orders'])
      if (url === runtimeUrl) {
        runtimeCalls += 1
        if (runtimeCalls === 1) {
          return jsonResponse(202, { status: 'PENDING', kind: 'snapshots', queryId: 'query-1' })
        }
        return jsonResponse(200, {
          status: 'READY',
          kind: 'snapshots',
          data: {
            columns: ['snapshot'],
            types: ['STRING'],
            rows: [['<img src=x onerror=alert(1)>']],
            truncated: true,
          },
          cachedAt: '2026-08-20T01:00:00Z',
          expiresAt: '2026-08-20T01:00:45Z',
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    renderView()
    await fireEvent.click(await screen.findByRole('button', { name: '展开 Catalog lake' }))
    await fireEvent.click(await screen.findByRole('button', { name: '展开 Schema analytics' }))
    vi.useFakeTimers()
    await fireEvent.click(await screen.findByRole('button', { name: '查看表 orders' }))
    await flushUi()

    expect(runtimeCalls).toBe(1)
    expect(screen.getByText('正在加载运行态元数据…')).not.toBeNull()

    await vi.advanceTimersByTimeAsync(1_000)
    await flushUi()

    expect(runtimeCalls).toBe(2)
    expect(fetchMock.mock.calls.filter(([input]) => String(input) === runtimeUrl)).toHaveLength(2)
    expect(screen.getByText('<img src=x onerror=alert(1)>')).not.toBeNull()
    expect(document.querySelector('img')).toBeNull()
    expect(screen.getByText('结果已截断')).not.toBeNull()
    expect(screen.getByText(/缓存时间：2026-08-20/)).not.toBeNull()
  })

  it('ignores a stale runtime response after another table is selected', async () => {
    const stale = deferred<Response>()
    let staleSignal: AbortSignal | undefined
    fetchMock.mockImplementation(async (input, init) => {
      const url = String(input)
      if (url === '/api/metadata/catalogs') return listResponse(['lake'])
      if (url === '/api/metadata/lake/schemas') return listResponse(['analytics'])
      if (url === '/api/metadata/lake/analytics/tables') return listResponse(['orders', 'customers'])
      if (url.includes('/orders/runtime/snapshots')) {
        staleSignal = init?.signal ?? undefined
        return stale.promise
      }
      if (url.includes('/customers/runtime/snapshots')) {
        return jsonResponse(200, {
          status: 'READY',
          kind: 'snapshots',
          data: { columns: ['table'], types: ['STRING'], rows: [['customers']], truncated: false },
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    renderView()
    await fireEvent.click(await screen.findByRole('button', { name: '展开 Catalog lake' }))
    await fireEvent.click(await screen.findByRole('button', { name: '展开 Schema analytics' }))
    await fireEvent.click(await screen.findByRole('button', { name: '查看表 orders' }))
    await waitFor(() => expect(fetchMock.mock.calls.some(([input]) => String(input).includes('/orders/runtime/'))).toBe(true))

    await fireEvent.click(screen.getByRole('button', { name: '查看表 customers' }))
    expect(staleSignal?.aborted).toBe(true)
    expect(await screen.findByRole('cell', { name: 'customers' })).not.toBeNull()

    stale.resolve(jsonResponse(200, {
      status: 'READY',
      kind: 'snapshots',
      data: { columns: ['table'], types: ['STRING'], rows: [['orders-stale']], truncated: false },
    }))
    await flushUi()

    expect(screen.queryByText('orders-stale')).toBeNull()
    expect(screen.getByRole('cell', { name: 'customers' })).not.toBeNull()
  })

  it('actively aborts a hanging runtime request at the five-minute deadline', async () => {
    const hangingRuntime = deferred<Response>()
    let runtimeSignal: AbortSignal | undefined
    fetchMock.mockImplementation(async (input, init) => {
      const url = String(input)
      if (url === '/api/metadata/catalogs') return listResponse(['lake'])
      if (url === '/api/metadata/lake/schemas') return listResponse(['analytics'])
      if (url === '/api/metadata/lake/analytics/tables') return listResponse(['orders'])
      if (url.includes('/orders/runtime/snapshots')) {
        runtimeSignal = init?.signal ?? undefined
        return hangingRuntime.promise
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    renderView()
    await fireEvent.click(await screen.findByRole('button', { name: '展开 Catalog lake' }))
    await fireEvent.click(await screen.findByRole('button', { name: '展开 Schema analytics' }))
    vi.useFakeTimers()
    await fireEvent.click(await screen.findByRole('button', { name: '查看表 orders' }))
    await vi.advanceTimersByTimeAsync(300_001)
    await flushUi()

    expect(screen.getByRole('alert').textContent).toContain('运行态元数据轮询超时')
    expect(runtimeSignal?.aborted).toBe(true)
  })
})
