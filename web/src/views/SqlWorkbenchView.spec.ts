import { createPinia } from 'pinia'
import { fireEvent, render, screen, waitFor } from '@testing-library/vue'
import { nextTick } from 'vue'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import SqlWorkbenchView from './SqlWorkbenchView.vue'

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

function urlOf(input: RequestInfo | URL): string {
  return String(input)
}

async function renderReady(handler: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response> | Response) {
  sessionStorage.setItem('paimon-gateway.access-token', 'query-token')
  const fetchMock = vi.mocked(fetch)
  fetchMock.mockImplementation(async (input, init) => {
    const url = urlOf(input)
    if (url === '/api/metadata/catalogs') return listResponse(['lake'])
    if (url === '/api/metadata/lake/schemas') return listResponse(['analytics'])
    return handler(input, init)
  })
  const result = render(SqlWorkbenchView, { global: { plugins: [createPinia()] } })
  await screen.findByRole('option', { name: 'lake' })
  await fireEvent.update(screen.getByLabelText('Catalog'), 'lake')
  await screen.findByRole('option', { name: 'analytics' })
  await fireEvent.update(screen.getByLabelText('Schema'), 'analytics')
  await fireEvent.update(screen.getByLabelText('SQL'), 'SELECT * FROM orders')
  return { ...result, fetchMock }
}

describe('SqlWorkbenchView', () => {
  const fetchMock = vi.fn<typeof fetch>()

  beforeEach(() => {
    fetchMock.mockReset()
    vi.stubGlobal('fetch', fetchMock)
    vi.spyOn(globalThis.crypto, 'randomUUID')
      .mockReturnValue('11111111-1111-4111-8111-111111111111')
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })

  it('submits an exact authority-free preview request and prevents duplicate submission', async () => {
    const submission = deferred<Response>()
    const { fetchMock } = await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return submission.promise
      if (url.includes('/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'query-1', attempt: 0, status: 'REJECTED', terminal: true,
          downloadable: false, failureCode: 'REJECTED', updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    const preview = screen.getByRole('button', { name: 'Preview' })
    const firstClick = fireEvent.click(preview)
    const secondClick = fireEvent.click(preview)
    await Promise.all([firstClick, secondClick])

    const submitCalls = fetchMock.mock.calls.filter(([input]) => urlOf(input) === '/api/queries')
    expect(submitCalls).toHaveLength(1)
    const [, init] = submitCalls[0]
    expect(init?.method).toBe('POST')
    expect(init?.signal).toBeInstanceOf(AbortSignal)
    const headers = new Headers(init?.headers)
    expect(headers.get('Authorization')).toBe('Bearer query-token')
    expect(headers.get('Content-Type')).toBe('application/json')
    expect(headers.get('Idempotency-Key')).toBe('11111111-1111-4111-8111-111111111111')
    expect(JSON.parse(String(init?.body))).toEqual({
      intent: 'PREVIEW',
      catalog: 'lake',
      schema: 'analytics',
      sql: 'SELECT * FROM orders',
      exportFormat: 'CSV',
    })
    expect(JSON.parse(String(init?.body))).not.toHaveProperty('tenantId')
    expect(JSON.parse(String(init?.body))).not.toHaveProperty('requesterId')
    expect(JSON.parse(String(init?.body))).not.toHaveProperty('policySnapshot')
    expect(JSON.parse(String(init?.body))).not.toHaveProperty('limit')
    expect(JSON.parse(String(init?.body))).not.toHaveProperty('maxRows')

    submission.resolve(jsonResponse(202, { queryId: 'query-1' }))
    expect(await screen.findByText(/REJECTED/)).not.toBeNull()
  })

  it('polls to FINISHED and fetches a bounded preview with bearer authentication', async () => {
    let statusCalls = 0
    const signedUrl = `${window.location.origin}/api/query-results/download?token=signed-preview`
    const { fetchMock } = await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-preview' })
      if (url.includes('/query-preview/status?attempt=0')) {
        statusCalls += 1
        return jsonResponse(200, {
          queryId: 'query-preview', attempt: 0,
          status: statusCalls === 1 ? 'RUNNING' : 'FINISHED',
          terminal: statusCalls > 1, downloadable: statusCalls > 1,
          updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-preview/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) {
        return jsonResponse(200, {
          columns: ['name'], types: ['STRING'], rows: [['alice']], truncated: false,
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await vi.advanceTimersByTimeAsync(0)
    await flushUi()
    expect(statusCalls).toBe(1)

    await vi.advanceTimersByTimeAsync(1_000)
    await flushUi()

    expect(statusCalls).toBe(2)
    expect(screen.getByText('alice')).not.toBeNull()
    expect(fetchMock).toHaveBeenCalledWith(signedUrl, {
      headers: { Authorization: 'Bearer query-token' },
      signal: expect.any(AbortSignal),
    })
    expect(document.querySelector(`a[href="${signedUrl}"]`)).toBeNull()
  })

  it('does not let an older query response overwrite a newer result', async () => {
    const staleStatus = deferred<Response>()
    let submissions = 0
    const signedUrl = `${window.location.origin}/api/query-results/download?token=new-query`
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') {
        submissions += 1
        return jsonResponse(202, { queryId: submissions === 1 ? 'old-query' : 'new-query' })
      }
      if (url.includes('/old-query/status?attempt=0')) return staleStatus.promise
      if (url.includes('/new-query/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'new-query', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/new-query/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) {
        return jsonResponse(200, {
          columns: ['value'], types: ['STRING'], rows: [['new-result']], truncated: false,
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await waitFor(() => expect(fetchMock.mock.calls.some(([input]) => urlOf(input).includes('/old-query/status'))).toBe(true))
    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    expect(await screen.findByText('new-result')).not.toBeNull()

    staleStatus.resolve(jsonResponse(200, {
      queryId: 'old-query', attempt: 0, status: 'FAILED', terminal: true,
      downloadable: false, failureCode: 'FAILED', updatedAt: '2026-08-20T01:00:00Z',
    }))
    await flushUi()

    expect(screen.getByText('new-result')).not.toBeNull()
    expect(screen.queryByText(/FAILED/)).toBeNull()
  })

  it('does not publish an older downloaded preview after a newer query finishes', async () => {
    const stalePreview = deferred<unknown>()
    const staleResponse = jsonResponse(200, {})
    const staleJson = vi.spyOn(staleResponse, 'json').mockReturnValue(stalePreview.promise)
    const oldSignedUrl = `${window.location.origin}/api/query-results/download?token=old-result`
    const newSignedUrl = `${window.location.origin}/api/query-results/download?token=new-result`
    let submissions = 0
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') {
        submissions += 1
        return jsonResponse(202, { queryId: submissions === 1 ? 'old-download-query' : 'new-download-query' })
      }
      if (url.includes('/old-download-query/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'old-download-query', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/old-download-query/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: oldSignedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === oldSignedUrl) return staleResponse
      if (url.includes('/new-download-query/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'new-download-query', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/new-download-query/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: newSignedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === newSignedUrl) {
        return jsonResponse(200, {
          columns: ['value'], types: ['STRING'], rows: [['new-download-result']], truncated: false,
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await waitFor(() => expect(staleJson).toHaveBeenCalledTimes(1))
    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    expect(await screen.findByText('new-download-result')).not.toBeNull()

    stalePreview.resolve({
      columns: ['value'], types: ['STRING'], rows: [['old-download-result']], truncated: false,
    })
    await flushUi()

    expect(screen.getByText('new-download-result')).not.toBeNull()
    expect(screen.queryByText('old-download-result')).toBeNull()
  })

  it('aborts status polling when the view unmounts', async () => {
    let statusSignal: AbortSignal | undefined
    let statusCalls = 0
    const view = await renderReady(async (input, init) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-unmount' })
      if (url.includes('/query-unmount/status?attempt=0')) {
        statusCalls += 1
        statusSignal = init?.signal ?? undefined
        return jsonResponse(200, {
          queryId: 'query-unmount', attempt: 0, status: 'RUNNING', terminal: false,
          downloadable: false, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await vi.advanceTimersByTimeAsync(0)
    await flushUi()
    expect(statusCalls).toBe(1)

    view.unmount()
    expect(statusSignal?.aborted).toBe(true)
    await vi.advanceTimersByTimeAsync(10_000)
    expect(statusCalls).toBe(1)
  })

  it('renders a server rejection as escaped text', async () => {
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') {
        return jsonResponse(403, { code: 'FORBIDDEN', message: '<img src=x onerror=alert(1)> policy denied' })
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))

    const alert = await screen.findByRole('alert')
    expect(alert.textContent).toContain('<img src=x onerror=alert(1)> policy denied')
    expect(document.querySelector('img')).toBeNull()
  })

  it.each([
    ['invalid JSON', new Response('not-json', { status: 200, headers: { 'Content-Type': 'application/json' } })],
    ['too many rows', jsonResponse(200, {
      columns: ['value'], types: ['STRING'], rows: Array.from({ length: 1_001 }, () => ['x']), truncated: true,
    })],
  ])('fails closed for %s preview results', async (_name, previewResponse) => {
    const signedUrl = `${window.location.origin}/api/query-results/download?token=invalid-preview`
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-invalid' })
      if (url.includes('/query-invalid/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'query-invalid', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-invalid/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) return previewResponse.clone()
      throw new Error(`Unexpected request: ${url}`)
    })

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))

    expect((await screen.findByRole('alert')).textContent).toContain('预览结果格式无效')
    expect(screen.queryByRole('table', { name: '查询结果' })).toBeNull()
  })

  it('downloads an export through authenticated fetch and only anchors a temporary Blob URL', async () => {
    const signedUrl = `${window.location.origin}/api/query-results/download?token=signed-export`
    const createObjectUrl = vi.fn(() => 'blob:http://localhost/export-object')
    const revokeObjectUrl = vi.fn()
    Object.defineProperty(URL, 'createObjectURL', { configurable: true, value: createObjectUrl })
    Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: revokeObjectUrl })
    let clickedHref = ''
    let clickedDownload = ''
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function () {
      clickedHref = this.href
      clickedDownload = this.download
    })
    const { fetchMock } = await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-export' })
      if (url.includes('/query-export/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'query-export', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-export/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) {
        return new Response('id,name\n1,Alice\n', { status: 200, headers: { 'Content-Type': 'text/csv' } })
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    await fireEvent.click(screen.getByRole('button', { name: 'Export' }))
    await waitFor(() => expect(createObjectUrl).toHaveBeenCalledTimes(1))

    expect(fetchMock).toHaveBeenCalledWith(signedUrl, {
      headers: { Authorization: 'Bearer query-token' },
      signal: expect.any(AbortSignal),
    })
    expect(clickedHref).toBe('blob:http://localhost/export-object')
    expect(clickedHref).not.toContain('signed-export')
    expect(clickedDownload).toBe('query-query-export.csv')
    expect(revokeObjectUrl).toHaveBeenCalledWith('blob:http://localhost/export-object')
    expect(sessionStorage.length).toBe(1)
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBe('query-token')
  })

  it('shows a controlled message when a signed result is gone', async () => {
    const signedUrl = `${window.location.origin}/api/query-results/download?token=expired`
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-gone' })
      if (url.includes('/query-gone/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'query-gone', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-gone/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) return new Response('gone', { status: 410 })
      throw new Error(`Unexpected request: ${url}`)
    })

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))

    expect((await screen.findByRole('alert')).textContent).toContain('结果已过期或不可用')
  })

  it('stops polling after the five-minute client deadline', async () => {
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-timeout' })
      if (url.includes('/query-timeout/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'query-timeout', attempt: 0, status: 'RUNNING', terminal: false,
          downloadable: false, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await vi.advanceTimersByTimeAsync(300_001)
    await flushUi()

    expect(screen.getByRole('alert').textContent).toContain('任务状态轮询超时')
  })

  it('times out even when a status request never returns', async () => {
    const hangingStatus = deferred<Response>()
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-hanging' })
      if (url.includes('/query-hanging/status?attempt=0')) return hangingStatus.promise
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await vi.advanceTimersByTimeAsync(300_001)
    await flushUi()

    expect(screen.getByRole('alert').textContent).toContain('任务状态轮询超时')
  })
})
