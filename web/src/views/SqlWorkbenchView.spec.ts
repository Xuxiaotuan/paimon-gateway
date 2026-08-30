import { createPinia } from 'pinia'
import { fireEvent, render, screen, waitFor } from '@testing-library/vue'
import { nextTick } from 'vue'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import SqlWorkbenchView from './SqlWorkbenchView.vue'

const createObjectUrlDescriptor = Object.getOwnPropertyDescriptor(URL, 'createObjectURL')
const revokeObjectUrlDescriptor = Object.getOwnPropertyDescriptor(URL, 'revokeObjectURL')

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
    if (createObjectUrlDescriptor === undefined) Reflect.deleteProperty(URL, 'createObjectURL')
    else Object.defineProperty(URL, 'createObjectURL', createObjectUrlDescriptor)
    if (revokeObjectUrlDescriptor === undefined) Reflect.deleteProperty(URL, 'revokeObjectURL')
    else Object.defineProperty(URL, 'revokeObjectURL', revokeObjectUrlDescriptor)
  })

  it('exposes a query-first workbench structure', async () => {
    await renderReady(async (input) => {
      throw new Error(`Unexpected request: ${urlOf(input)}`)
    })

    expect(screen.getByRole('region', { name: '查询上下文' })).not.toBeNull()
    expect(screen.getByRole('region', { name: 'SQL 编辑器' })).not.toBeNull()
    expect(screen.getByRole('region', { name: '查询状态与结果' })).not.toBeNull()
  })

  it('marks the SQL input as a dark surface so shared hover styles leave it untouched', async () => {
    await renderReady(async (input) => {
      throw new Error(`Unexpected request: ${urlOf(input)}`)
    })

    expect(screen.getByLabelText('SQL').getAttribute('data-surface')).toBe('dark')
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
    let completedStatusSignal: AbortSignal | undefined
    const signedUrl = `${window.location.origin}/api/query-results/download?token=signed-preview`
    const { fetchMock } = await renderReady(async (input, init) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-preview' })
      if (url.includes('/query-preview/status?attempt=0')) {
        statusCalls += 1
        completedStatusSignal = init?.signal ?? undefined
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
    await vi.advanceTimersByTimeAsync(300_001)
    expect(completedStatusSignal?.aborted).toBe(false)
  })

  it('waits for a FINISHED preview to become downloadable before requesting a grant', async () => {
    let statusCalls = 0
    let grantCalls = 0
    const signedUrl = `${window.location.origin}/api/query-results/download?token=published-preview`
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-publishing-preview' })
      if (url.includes('/query-publishing-preview/status?attempt=0')) {
        statusCalls += 1
        return jsonResponse(200, {
          queryId: 'query-publishing-preview', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: statusCalls > 1, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-publishing-preview/download?attempt=0')) {
        grantCalls += 1
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) {
        return jsonResponse(200, {
          columns: ['value'], types: ['STRING'], rows: [['published-preview']], truncated: false,
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await vi.advanceTimersByTimeAsync(0)
    await flushUi()
    expect(statusCalls).toBe(1)
    expect(grantCalls).toBe(0)

    await vi.advanceTimersByTimeAsync(1_000)
    await flushUi()
    expect(statusCalls).toBe(2)
    expect(grantCalls).toBe(1)
    expect(screen.getByText('published-preview')).not.toBeNull()
  })

  it('waits for a FINISHED export to become downloadable before requesting a grant', async () => {
    let statusCalls = 0
    let grantCalls = 0
    const signedUrl = `${window.location.origin}/api/query-results/download?token=published-export`
    const objectUrlCreated = deferred<void>()
    Object.defineProperty(URL, 'createObjectURL', {
      configurable: true,
      value: vi.fn(() => {
        objectUrlCreated.resolve()
        return 'blob:http://localhost/published-export'
      }),
    })
    Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: vi.fn() })
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => undefined)
    const view = await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-publishing-export' })
      if (url.includes('/query-publishing-export/status?attempt=0')) {
        statusCalls += 1
        return jsonResponse(200, {
          queryId: 'query-publishing-export', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: statusCalls > 1, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-publishing-export/download?attempt=0')) {
        grantCalls += 1
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) return new Response('export', { status: 200 })
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Export' }))
    await vi.advanceTimersByTimeAsync(0)
    await flushUi()
    expect(statusCalls).toBe(1)
    expect(grantCalls).toBe(0)

    await vi.advanceTimersByTimeAsync(1_000)
    await objectUrlCreated.promise
    await flushUi()
    expect(statusCalls).toBe(2)
    expect(grantCalls).toBe(1)
    view.unmount()
  })

  it('abandons an older query while its FINISHED result is still publishing', async () => {
    let submissions = 0
    let oldStatusCalls = 0
    const newSignedUrl = `${window.location.origin}/api/query-results/download?token=new-after-publishing`
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') {
        submissions += 1
        return jsonResponse(202, { queryId: submissions === 1 ? 'old-publishing' : 'new-ready' })
      }
      if (url.includes('/old-publishing/status?attempt=0')) {
        oldStatusCalls += 1
        return jsonResponse(200, {
          queryId: 'old-publishing', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: false, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/old-publishing/download?attempt=0')) {
        throw new Error('stale query requested a download grant')
      }
      if (url.includes('/new-ready/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'new-ready', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/new-ready/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: newSignedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === newSignedUrl) {
        return jsonResponse(200, {
          columns: ['value'], types: ['STRING'], rows: [['new-ready-result']], truncated: false,
        })
      }
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await vi.advanceTimersByTimeAsync(0)
    await flushUi()
    expect(oldStatusCalls).toBe(1)

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await vi.advanceTimersByTimeAsync(0)
    await flushUi()
    expect(screen.getByText('new-ready-result')).not.toBeNull()

    await vi.advanceTimersByTimeAsync(10_000)
    expect(oldStatusCalls).toBe(1)
    expect(fetchMock.mock.calls.some(([input]) => urlOf(input).includes('/old-publishing/download'))).toBe(false)
  })

  it('stops a FINISHED publication wait when the view unmounts', async () => {
    let statusCalls = 0
    let statusSignal: AbortSignal | undefined
    const view = await renderReady(async (input, init) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-unmount-publishing' })
      if (url.includes('/query-unmount-publishing/status?attempt=0')) {
        statusCalls += 1
        statusSignal = init?.signal ?? undefined
        return jsonResponse(200, {
          queryId: 'query-unmount-publishing', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: false, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-unmount-publishing/download?attempt=0')) {
        throw new Error('unmounted query requested a download grant')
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
    expect(fetchMock.mock.calls.some(([input]) => urlOf(input).includes('/query-unmount-publishing/download'))).toBe(false)
  })

  it('times out while a FINISHED result remains unpublished', async () => {
    let statusCalls = 0
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-publishing-timeout' })
      if (url.includes('/query-publishing-timeout/status?attempt=0')) {
        statusCalls += 1
        return jsonResponse(200, {
          queryId: 'query-publishing-timeout', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: false, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-publishing-timeout/download?attempt=0')) {
        throw new Error('timed out query requested a download grant')
      }
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await vi.advanceTimersByTimeAsync(300_001)
    await flushUi()

    expect(statusCalls).toBeGreaterThan(1)
    expect(screen.getByRole('alert').textContent).toContain('任务状态轮询超时')
    expect(fetchMock.mock.calls.some(([input]) => urlOf(input).includes('/query-publishing-timeout/download'))).toBe(false)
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
    const stalePreview = deferred<ReadableStreamReadResult<Uint8Array>>()
    const staleResponse = new Response(null, {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
    const staleRead = vi.fn()
      .mockImplementationOnce(() => stalePreview.promise)
      .mockResolvedValueOnce({ done: true, value: undefined })
    Object.defineProperty(staleResponse, 'body', {
      configurable: true,
      value: {
        getReader: () => ({ read: staleRead, cancel: vi.fn(), releaseLock: vi.fn() }),
      },
    })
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
    await waitFor(() => expect(staleRead).toHaveBeenCalledTimes(1))
    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    expect(await screen.findByText('new-download-result')).not.toBeNull()

    stalePreview.resolve({
      done: false,
      value: new TextEncoder().encode(JSON.stringify({
        columns: ['value'], types: ['STRING'], rows: [['old-download-result']], truncated: false,
      })),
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
    ['missing content type', new Response(JSON.stringify({
      columns: ['value'], types: ['STRING'], rows: [['unsafe']], truncated: false,
    }), { status: 200 })],
    ['wrong content type', new Response(JSON.stringify({
      columns: ['value'], types: ['STRING'], rows: [['unsafe']], truncated: false,
    }), { status: 200, headers: { 'Content-Type': 'text/plain' } })],
    ['oversized declared length', new Response(JSON.stringify({
      columns: ['value'], types: ['STRING'], rows: [['unsafe']], truncated: false,
    }), {
      status: 200,
      headers: { 'Content-Type': 'application/problem+json', 'Content-Length': String(2 * 1_024 * 1_024 + 1) },
    })],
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

  it('cancels a preview body stream once it crosses two MiB', async () => {
    const signedUrl = `${window.location.origin}/api/query-results/download?token=stream-limit`
    const response = jsonResponse(200, {
      columns: ['value'], types: ['STRING'], rows: [['old-parser-would-render']], truncated: false,
    })
    const cancel = vi.fn(async () => undefined)
    const releaseLock = vi.fn()
    const reader = {
      read: vi.fn(async () => ({ done: false as const, value: new Uint8Array(2 * 1_024 * 1_024 + 1) })),
      cancel,
      releaseLock,
    }
    Object.defineProperty(response, 'body', {
      configurable: true,
      value: { getReader: () => reader },
    })
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-stream-limit' })
      if (url.includes('/query-stream-limit/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'query-stream-limit', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-stream-limit/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) return response
      throw new Error(`Unexpected request: ${url}`)
    })

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))

    expect((await screen.findByRole('alert')).textContent).toContain('预览结果格式无效')
    expect(cancel).toHaveBeenCalledTimes(1)
    expect(releaseLock).toHaveBeenCalledTimes(1)
  })

  it('downloads an export through authenticated fetch and only anchors a temporary Blob URL', async () => {
    const signedUrl = `${window.location.origin}/api/query-results/download?token=signed-export`
    const objectUrlCreated = deferred<void>()
    const createObjectUrl = vi.fn(() => {
      objectUrlCreated.resolve()
      return 'blob:http://localhost/export-object'
    })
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

    vi.useFakeTimers()
    await fireEvent.click(screen.getByRole('button', { name: 'Export' }))
    await objectUrlCreated.promise

    expect(fetchMock).toHaveBeenCalledWith(signedUrl, {
      headers: { Authorization: 'Bearer query-token' },
      signal: expect.any(AbortSignal),
    })
    expect(clickedHref).toBe('blob:http://localhost/export-object')
    expect(clickedHref).not.toContain('signed-export')
    expect(clickedDownload).toBe('query-query-export.csv')
    expect(revokeObjectUrl).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(0)
    expect(revokeObjectUrl).toHaveBeenCalledWith('blob:http://localhost/export-object')
    expect(sessionStorage.length).toBe(1)
    expect(sessionStorage.getItem('paimon-gateway.access-token')).toBe('query-token')
  })

  it('keeps the submitted export format when the selector changes during polling', async () => {
    const status = deferred<Response>()
    const objectUrlCreated = deferred<void>()
    const signedUrl = `${window.location.origin}/api/query-results/download?token=snapshot-format`
    let submittedBody: unknown
    let clickedDownload = ''
    Object.defineProperty(URL, 'createObjectURL', {
      configurable: true,
      value: vi.fn(() => {
        objectUrlCreated.resolve()
        return 'blob:http://localhost/snapshot-format'
      }),
    })
    Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: vi.fn() })
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function () {
      clickedDownload = this.download
    })
    await renderReady(async (input, init) => {
      const url = urlOf(input)
      if (url === '/api/queries') {
        submittedBody = JSON.parse(String(init?.body))
        return jsonResponse(202, { queryId: 'query-snapshot-format' })
      }
      if (url.includes('/query-snapshot-format/status?attempt=0')) return status.promise
      if (url.includes('/query-snapshot-format/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) return new Response('csv-result', { status: 200 })
      throw new Error(`Unexpected request: ${url}`)
    })

    vi.useFakeTimers()
    await fireEvent.click(screen.getByRole('button', { name: 'Export' }))
    await waitFor(() => expect(submittedBody).toBeDefined())
    await fireEvent.update(screen.getByLabelText('导出格式'), 'PARQUET')
    status.resolve(jsonResponse(200, {
      queryId: 'query-snapshot-format', attempt: 0, status: 'FINISHED', terminal: true,
      downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
    }))

    await objectUrlCreated.promise
    expect(submittedBody).toMatchObject({ intent: 'EXPORT', exportFormat: 'CSV' })
    expect(clickedDownload).toBe('query-query-snapshot-format.csv')
    await vi.advanceTimersByTimeAsync(0)
  })

  it('revokes a pending Blob URL when the view unmounts', async () => {
    const signedUrl = `${window.location.origin}/api/query-results/download?token=unmount-export`
    const objectUrlCreated = deferred<void>()
    const revokeObjectUrl = vi.fn()
    Object.defineProperty(URL, 'createObjectURL', {
      configurable: true,
      value: vi.fn(() => {
        objectUrlCreated.resolve()
        return 'blob:http://localhost/unmount-export'
      }),
    })
    Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: revokeObjectUrl })
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => undefined)
    const view = await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-unmount-export' })
      if (url.includes('/query-unmount-export/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'query-unmount-export', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-unmount-export/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) return new Response('export', { status: 200 })
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Export' }))
    await objectUrlCreated.promise
    expect(revokeObjectUrl).not.toHaveBeenCalled()

    view.unmount()
    expect(revokeObjectUrl).toHaveBeenCalledTimes(1)
    expect(revokeObjectUrl).toHaveBeenCalledWith('blob:http://localhost/unmount-export')
    await vi.advanceTimersByTimeAsync(0)
    expect(revokeObjectUrl).toHaveBeenCalledTimes(1)
  })

  it('removes the anchor and revokes the Blob URL after a download click error', async () => {
    const signedUrl = `${window.location.origin}/api/query-results/download?token=click-error`
    const objectUrlCreated = deferred<void>()
    const revokeObjectUrl = vi.fn()
    Object.defineProperty(URL, 'createObjectURL', {
      configurable: true,
      value: vi.fn(() => {
        objectUrlCreated.resolve()
        return 'blob:http://localhost/click-error'
      }),
    })
    Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: revokeObjectUrl })
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {
      throw new Error('download click failed')
    })
    await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-click-error' })
      if (url.includes('/query-click-error/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'query-click-error', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-click-error/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      if (url === signedUrl) return new Response('export', { status: 200 })
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Export' }))
    await objectUrlCreated.promise
    await flushUi()

    expect(screen.getByRole('alert').textContent).toContain('查询执行失败')
    expect(document.querySelector('a[href="blob:http://localhost/click-error"]')).toBeNull()
    expect(revokeObjectUrl).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(0)
    expect(revokeObjectUrl).toHaveBeenCalledWith('blob:http://localhost/click-error')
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

  it('rejects an untrusted signed URL before sending bearer authentication', async () => {
    const hostileUrl = 'https://attacker.example/steal?token=signed'
    const { fetchMock } = await renderReady(async (input) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-hostile-url' })
      if (url.includes('/query-hostile-url/status?attempt=0')) {
        return jsonResponse(200, {
          queryId: 'query-hostile-url', attempt: 0, status: 'FINISHED', terminal: true,
          downloadable: true, updatedAt: '2026-08-20T01:00:00Z',
        })
      }
      if (url.includes('/query-hostile-url/download?attempt=0')) {
        return jsonResponse(200, { downloadUrl: hostileUrl, expiresAt: '2026-08-20T01:10:00Z' })
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))

    expect((await screen.findByRole('alert')).textContent).toContain('下载地址无效')
    expect(fetchMock.mock.calls.some(([input]) => urlOf(input) === hostileUrl)).toBe(false)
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
    let statusSignal: AbortSignal | undefined
    await renderReady(async (input, init) => {
      const url = urlOf(input)
      if (url === '/api/queries') return jsonResponse(202, { queryId: 'query-hanging' })
      if (url.includes('/query-hanging/status?attempt=0')) {
        statusSignal = init?.signal ?? undefined
        return hangingStatus.promise
      }
      throw new Error(`Unexpected request: ${url}`)
    })
    vi.useFakeTimers()

    await fireEvent.click(screen.getByRole('button', { name: 'Preview' }))
    await vi.advanceTimersByTimeAsync(300_001)
    await flushUi()

    expect(screen.getByRole('alert').textContent).toContain('任务状态轮询超时')
    expect(statusSignal?.aborted).toBe(true)
  })
})
