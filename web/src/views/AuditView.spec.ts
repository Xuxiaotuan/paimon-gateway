import { createPinia } from 'pinia'
import { fireEvent, render, screen } from '@testing-library/vue'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import AuditView from './AuditView.vue'

function jsonResponse(body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { 'Content-Type': 'application/json' },
  })
}

function event(overrides: Record<string, unknown> = {}) {
  return {
    auditId: 1,
    tenantId: 'server-tenant',
    requesterId: 'server-user',
    eventType: 'QUERY_SUBMITTED',
    queryId: '11111111-1111-4111-8111-111111111111',
    attempt: 0,
    sqlSha256: 'abc123',
    sqlSummary: 'SELECT * FROM orders WHERE dt = ?',
    detail: 'SUBMITTED',
    createdAt: '2026-08-20T00:00:00Z',
    ...overrides,
  }
}

describe('AuditView', () => {
  const fetchMock = vi.fn<typeof fetch>()

  beforeEach(() => {
    sessionStorage.setItem('paimon-gateway.access-token', 'audit-token')
    fetchMock.mockReset()
    vi.stubGlobal('fetch', fetchMock)
  })

  afterEach(() => {
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })

  it('sends only the exact supported filters and fixed event enum', async () => {
    fetchMock.mockResolvedValue(jsonResponse([]))
    render(AuditView, { global: { plugins: [createPinia()] } })
    await screen.findByText('暂无审计事件')

    const eventType = screen.getByLabelText('事件类型') as HTMLSelectElement
    expect([...eventType.options].map((option) => option.value)).toEqual([
      '', 'QUERY_REJECTED', 'QUERY_SUBMITTED', 'QUERY_CALLBACK', 'QUERY_DOWNLOAD', 'QUERY_CANCELLED',
    ])
    await fireEvent.update(eventType, 'QUERY_DOWNLOAD')
    await fireEvent.update(screen.getByLabelText('Query ID'), '11111111-1111-4111-8111-111111111111')
    await fireEvent.update(screen.getByLabelText('条数'), '500')
    await fireEvent.click(screen.getByRole('button', { name: '应用筛选' }))

    expect(fetchMock).toHaveBeenLastCalledWith(
      '/api/audit?eventType=QUERY_DOWNLOAD&queryId=11111111-1111-4111-8111-111111111111&limit=500',
      { headers: { Authorization: 'Bearer audit-token' }, signal: expect.any(AbortSignal) },
    )
    const requested = String(fetchMock.mock.calls.at(-1)?.[0])
    expect(requested).not.toContain('tenant')
    expect(requested).not.toContain('requester')
    expect(screen.queryByLabelText(/日期|状态|租户|用户/)).toBeNull()
  })

  it('renders newest first and escapes summaries and details as untrusted text', async () => {
    fetchMock.mockResolvedValue(jsonResponse([
      event({ auditId: 1, detail: 'older', createdAt: '2026-08-20T00:00:00Z' }),
      event({
        auditId: 2,
        eventType: 'QUERY_REJECTED',
        sqlSummary: '<img src=x onerror=alert(1)>',
        detail: '<script>steal()</script>',
        createdAt: '2026-08-20T00:01:00Z',
      }),
    ]))
    render(AuditView, { global: { plugins: [createPinia()] } })

    expect(await screen.findByText('<img src=x onerror=alert(1)>')).not.toBeNull()
    expect(screen.getByText('<script>steal()</script>')).not.toBeNull()
    expect(document.querySelector('img')).toBeNull()
    expect(document.querySelector('script')).toBeNull()
    const rows = screen.getAllByRole('row')
    expect(rows[1].textContent).toContain('QUERY_REJECTED')
    expect(rows[2].textContent).toContain('older')
    expect(document.body.textContent).not.toContain('server-tenant')
  })
})
