import { createPinia } from 'pinia'
import { render, screen } from '@testing-library/vue'
import { nextTick } from 'vue'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import DashboardView from './DashboardView.vue'

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function job(status: string, terminal: boolean) {
  return {
    queryId: crypto.randomUUID(), attempt: 0, status, intent: 'PREVIEW',
    catalog: 'lake', schema: 'analytics', exportFormat: 'CSV',
    createdAt: '2026-08-20T00:00:00Z', updatedAt: '2026-08-20T00:01:00Z',
    terminal, downloadable: status === 'FINISHED',
    failureCode: ['FAILED', 'REJECTED', 'CANCELLED', 'TIMEOUT', 'CLEANED'].includes(status) ? status : null,
  }
}

function auditEvent() {
  return {
    auditId: 1, tenantId: 'tenant', requesterId: 'user', eventType: 'QUERY_SUBMITTED',
    queryId: crypto.randomUUID(), attempt: 0, sqlSha256: 'abc', sqlSummary: 'SELECT ?',
    detail: 'SUBMITTED', createdAt: '2026-08-20T00:00:00Z',
  }
}

function policy() {
  return {
    qualifiedTable: 'lake.analytics.orders', previewAllowed: true, exportAllowed: false,
    requiresPartitionPredicate: false, partitionKeys: [], version: 1,
  }
}

function list(names: string[]) {
  return { code: 200, message: 'success', data: names.map((name) => ({ name })) }
}

function installSuccessfulFetch(fetchMock: ReturnType<typeof vi.fn>) {
  fetchMock.mockImplementation(async (input: RequestInfo | URL) => {
    const url = String(input)
    if (url === '/api/queries?limit=100') return jsonResponse(200, [job('RUNNING', false), job('FINISHED', true), job('FAILED', true)])
    if (url === '/api/audit?limit=100') return jsonResponse(200, [auditEvent(), { ...auditEvent(), auditId: 2 }])
    if (url === '/api/policies') return jsonResponse(200, [policy(), { ...policy(), qualifiedTable: 'lake.analytics.customers' }])
    if (url === '/api/metadata/catalogs') return jsonResponse(200, list(['lake']))
    if (url === '/api/metadata/lake/schemas') return jsonResponse(200, list(['analytics']))
    if (url === '/api/metadata/lake/analytics/tables') return jsonResponse(200, list(['orders', 'customers']))
    throw new Error(`Unexpected request: ${url}`)
  })
}

async function flushUi() {
  await Promise.resolve()
  await Promise.resolve()
  await Promise.resolve()
  await nextTick()
}

describe('DashboardView', () => {
  const fetchMock = vi.fn<typeof fetch>()

  beforeEach(() => {
    sessionStorage.setItem('paimon-gateway.access-token', 'dashboard-token')
    fetchMock.mockReset()
    vi.stubGlobal('fetch', fetchMock)
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })

  it('computes bounded recent aggregates and labels freshness and scope', async () => {
    installSuccessfulFetch(fetchMock)
    render(DashboardView, { global: { plugins: [createPinia()] } })

    expect(await screen.findByText('运行中 1 · 终态 2 · 失败类 1')).not.toBeNull()
    expect(screen.getByText('最近审计 2 条')).not.toBeNull()
    expect(screen.getByText('生效策略 2 条')).not.toBeNull()
    expect(screen.getByText('1 Catalog · 1 Schema · 2 Table')).not.toBeNull()
    expect(screen.getByText(/数据更新时间：/)).not.toBeNull()
    expect(screen.getByText(/有界快照，不代表全局或完整生产指标/)).not.toBeNull()
    expect(fetchMock.mock.calls.map(([input]) => String(input))).toEqual(expect.arrayContaining([
      '/api/queries?limit=100', '/api/audit?limit=100', '/api/policies', '/api/metadata/catalogs',
    ]))
  })

  it('keeps successful cards visible and labels a partial refresh', async () => {
    installSuccessfulFetch(fetchMock)
    fetchMock.mockImplementation(async (input: RequestInfo | URL) => {
      if (String(input) === '/api/queries?limit=100') {
        return jsonResponse(500, { code: 'INTERNAL_ERROR', message: 'Internal server error' })
      }
      const fallback = vi.fn()
      installSuccessfulFetch(fallback)
      return fallback(input)
    })
    render(DashboardView, { global: { plugins: [createPinia()] } })

    expect((await screen.findByRole('alert')).textContent).toContain('部分数据未加载')
    expect(screen.getByText('最近任务不可用')).not.toBeNull()
    expect(screen.getByText('最近审计 2 条')).not.toBeNull()
    expect(screen.getByText(/数据更新时间：/)).not.toBeNull()
  })

  it('does not poll before 30 seconds and clears polling on unmount', async () => {
    installSuccessfulFetch(fetchMock)
    vi.useFakeTimers()
    const view = render(DashboardView, { global: { plugins: [createPinia()] } })
    await vi.advanceTimersByTimeAsync(0)
    await flushUi()
    const initialCalls = fetchMock.mock.calls.length
    expect(initialCalls).toBe(6)

    await vi.advanceTimersByTimeAsync(29_999)
    expect(fetchMock).toHaveBeenCalledTimes(initialCalls)
    await vi.advanceTimersByTimeAsync(1)
    await flushUi()
    expect(fetchMock.mock.calls.length).toBeGreaterThan(initialCalls)

    const callsBeforeUnmount = fetchMock.mock.calls.length
    view.unmount()
    await vi.advanceTimersByTimeAsync(60_000)
    expect(fetchMock).toHaveBeenCalledTimes(callsBeforeUnmount)
  })

  it('caps metadata fan-out and labels counts partial when the bound is reached', async () => {
    const catalogs = Array.from({ length: 50 }, (_, index) => `catalog-${index}`)
    const schemas = Array.from({ length: 10 }, (_, index) => `schema-${index}`)
    fetchMock.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input)
      if (url === '/api/queries?limit=100' || url === '/api/audit?limit=100' || url === '/api/policies') {
        return jsonResponse(200, [])
      }
      if (url === '/api/metadata/catalogs') return jsonResponse(200, list(catalogs))
      if (url.endsWith('/schemas')) return jsonResponse(200, list(schemas))
      if (url.endsWith('/tables')) return jsonResponse(200, list([]))
      throw new Error(`Unexpected request: ${url}`)
    })
    render(DashboardView, { global: { plugins: [createPinia()] } })

    expect((await screen.findByRole('alert')).textContent).toContain('元数据（有界/部分）')
    const urls = fetchMock.mock.calls.map(([input]) => String(input))
    expect(urls.filter((url) => url.endsWith('/schemas'))).toHaveLength(10)
    expect(urls.filter((url) => url.endsWith('/tables'))).toHaveLength(30)
  })
})
