import { createPinia } from 'pinia'
import { fireEvent, render, screen, waitFor } from '@testing-library/vue'
import { nextTick } from 'vue'
import { createMemoryHistory, createRouter } from 'vue-router'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import JobDetailView from './JobDetailView.vue'
import JobsView from './JobsView.vue'

const createObjectUrlDescriptor = Object.getOwnPropertyDescriptor(URL, 'createObjectURL')
const revokeObjectUrlDescriptor = Object.getOwnPropertyDescriptor(URL, 'revokeObjectURL')

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function job(overrides: Record<string, unknown> = {}) {
  return {
    queryId: '11111111-1111-4111-8111-111111111111',
    attempt: 0,
    status: 'RUNNING',
    intent: 'PREVIEW',
    catalog: 'lake',
    schema: 'analytics',
    exportFormat: 'CSV',
    createdAt: '2026-08-20T00:00:00Z',
    updatedAt: '2026-08-20T00:01:00Z',
    terminal: false,
    downloadable: false,
    ...overrides,
  }
}

function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>((resolvePromise) => { resolve = resolvePromise })
  return { promise, resolve }
}

async function flushUi() {
  await Promise.resolve()
  await Promise.resolve()
  await nextTick()
}

async function renderDetail(queryId: string, attempt = 0) {
  const router = createRouter({
    history: createMemoryHistory(),
    routes: [{ path: '/jobs/:queryId', component: JobDetailView }],
  })
  await router.push(`/jobs/${queryId}?attempt=${attempt}`)
  await router.isReady()
  const view = render(JobDetailView, { global: { plugins: [createPinia(), router] } })
  return { ...view, router }
}

describe('JobsView', () => {
  const fetchMock = vi.fn<typeof fetch>()

  beforeEach(() => {
    sessionStorage.setItem('paimon-gateway.access-token', 'jobs-token')
    fetchMock.mockReset()
    vi.stubGlobal('fetch', fetchMock)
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

  it('ignores an older list refresh and never renders undeclared internal fields', async () => {
    const stale = deferred<Response>()
    let staleSignal: AbortSignal | undefined
    fetchMock
      .mockImplementationOnce(async (_input, init) => {
        staleSignal = init?.signal ?? undefined
        return stale.promise
      })
      .mockResolvedValueOnce(jsonResponse(200, [job({
        queryId: '22222222-2222-4222-8222-222222222222',
        status: 'FINISHED', terminal: true, downloadable: true,
      })]))

    render(JobsView, { global: { plugins: [createPinia()] } })
    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(1))
    await fireEvent.click(screen.getByRole('button', { name: '刷新任务' }))

    expect(await screen.findByText('22222222-2222-4222-8222-222222222222')).not.toBeNull()
    expect(staleSignal?.aborted).toBe(true)

    stale.resolve(jsonResponse(200, [job({
      queryId: '33333333-3333-4333-8333-333333333333',
      sql: 'SELECT secret FROM credentials',
      policySnapshot: 'tenant-admin',
      resultUri: 'file:///results/private.csv',
    })]))
    await flushUi()

    expect(screen.queryByText('33333333-3333-4333-8333-333333333333')).toBeNull()
    expect(document.body.textContent).not.toContain('SELECT secret')
    expect(document.body.textContent).not.toContain('file:///results')
    expect(fetchMock).toHaveBeenLastCalledWith('/api/queries?limit=100', {
      headers: { Authorization: 'Bearer jobs-token' },
      signal: expect.any(AbortSignal),
    })
  })

  it('runs optional ten-second refresh only while mounted', async () => {
    fetchMock.mockResolvedValue(jsonResponse(200, []))
    const view = render(JobsView, { global: { plugins: [createPinia()] } })
    await screen.findByText('暂无任务')
    vi.useFakeTimers()

    await fireEvent.click(screen.getByLabelText('每 10 秒自动刷新'))
    await vi.advanceTimersByTimeAsync(10_000)
    await flushUi()
    expect(fetchMock).toHaveBeenCalledTimes(2)

    view.unmount()
    await vi.advanceTimersByTimeAsync(20_000)
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })
})

describe('JobDetailView', () => {
  const fetchMock = vi.fn<typeof fetch>()

  beforeEach(() => {
    sessionStorage.setItem('paimon-gateway.access-token', 'jobs-token')
    fetchMock.mockReset()
    vi.stubGlobal('fetch', fetchMock)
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

  it('keeps cancellation disabled for every terminal state', async () => {
    for (const status of ['REJECTED', 'FINISHED', 'FAILED', 'CANCELLED', 'TIMEOUT', 'CLEANED']) {
      fetchMock.mockResolvedValueOnce(jsonResponse(200, job({
        status,
        terminal: true,
        downloadable: status === 'FINISHED',
        failureCode: status === 'FINISHED' ? null : status,
      })))
      const view = await renderDetail('11111111-1111-4111-8111-111111111111')
      expect((await screen.findByRole('button', { name: '取消任务' }) as HTMLButtonElement).disabled).toBe(true)
      view.unmount()
    }
    expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'POST')).toBe(false)
  })

  it('treats a cancellation 409 as authoritative and reloads without retrying cancellation', async () => {
    fetchMock
      .mockResolvedValueOnce(jsonResponse(200, job()))
      .mockResolvedValueOnce(jsonResponse(409, { code: 'CONFLICT', message: 'Request conflicts with current state' }))
      .mockResolvedValueOnce(jsonResponse(200, job({ status: 'FINISHED', terminal: true, downloadable: true })))

    await renderDetail('11111111-1111-4111-8111-111111111111')
    await fireEvent.click(await screen.findByRole('button', { name: '取消任务' }))

    expect((await screen.findByRole('alert')).textContent).toContain('任务状态已变化')
    expect(await screen.findByText('FINISHED')).not.toBeNull()
    expect((screen.getByRole('button', { name: '取消任务' }) as HTMLButtonElement).disabled).toBe(true)
    expect(fetchMock.mock.calls.filter(([, init]) => init?.method === 'POST')).toHaveLength(1)
  })

  it('shows an expired result when authenticated Blob download returns 410', async () => {
    const signedUrl = `${window.location.origin}/api/query-results/download?token=expired`
    fetchMock
      .mockResolvedValueOnce(jsonResponse(200, job({ status: 'FINISHED', terminal: true, downloadable: true })))
      .mockResolvedValueOnce(jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T00:05:00Z' }))
      .mockResolvedValueOnce(jsonResponse(410, { code: 'GONE', message: 'Resource is no longer available' }))

    await renderDetail('11111111-1111-4111-8111-111111111111')
    await fireEvent.click(await screen.findByRole('button', { name: '下载结果' }))

    expect((await screen.findByRole('alert')).textContent).toContain('结果已过期或不可用')
    expect(fetchMock).toHaveBeenLastCalledWith(signedUrl, {
      headers: { Authorization: 'Bearer jobs-token' },
      signal: expect.any(AbortSignal),
    })
    expect(document.querySelector(`a[href="${signedUrl}"]`)).toBeNull()
  })

  it('downloads through a temporary Blob URL and revokes it after use', async () => {
    const signedUrl = `${window.location.origin}/api/query-results/download?token=csv`
    const revokeObjectUrl = vi.fn()
    const objectUrlCreated = deferred<void>()
    Object.defineProperty(URL, 'createObjectURL', {
      configurable: true,
      value: vi.fn(() => {
        objectUrlCreated.resolve()
        return 'blob:http://localhost/jobs-export'
      }),
    })
    Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: revokeObjectUrl })
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => undefined)
    fetchMock
      .mockResolvedValueOnce(jsonResponse(200, job({ status: 'FINISHED', terminal: true, downloadable: true })))
      .mockResolvedValueOnce(jsonResponse(200, { downloadUrl: signedUrl, expiresAt: '2026-08-20T00:05:00Z' }))
      .mockResolvedValueOnce(new Response('name\nalice\n', { status: 200, headers: { 'Content-Type': 'text/csv' } }))

    await renderDetail('11111111-1111-4111-8111-111111111111')
    const download = await screen.findByRole('button', { name: '下载结果' })
    vi.useFakeTimers()
    await fireEvent.click(download)
    await objectUrlCreated.promise

    expect(click).toHaveBeenCalledTimes(1)
    expect(document.querySelector('a[href="blob:http://localhost/jobs-export"]')).toBeNull()
    expect(revokeObjectUrl).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(0)
    expect(revokeObjectUrl).toHaveBeenCalledWith('blob:http://localhost/jobs-export')
  })

  it('ignores a stale status response after navigating to another job', async () => {
    const staleStatus = deferred<Response>()
    let staleSignal: AbortSignal | undefined
    fetchMock.mockImplementation(async (input, init) => {
      const url = String(input)
      if (url.includes('11111111-1111-4111-8111-111111111111/status')) {
        staleSignal = init?.signal ?? undefined
        return staleStatus.promise
      }
      if (url.includes('11111111-1111-4111-8111-111111111111')) return jsonResponse(200, job())
      if (url.includes('22222222-2222-4222-8222-222222222222')) {
        return jsonResponse(200, job({
          queryId: '22222222-2222-4222-8222-222222222222',
          status: 'FINISHED', terminal: true, downloadable: true,
        }))
      }
      throw new Error(`Unexpected request: ${url}`)
    })

    const view = await renderDetail('11111111-1111-4111-8111-111111111111')
    expect(await screen.findByText('RUNNING')).not.toBeNull()
    await fireEvent.click(screen.getByRole('button', { name: '刷新状态' }))
    await waitFor(() => expect(staleSignal).toBeDefined())

    await view.router.push('/jobs/22222222-2222-4222-8222-222222222222')
    await flushUi()
    expect(staleSignal?.aborted).toBe(true)
    expect(await screen.findByText('22222222-2222-4222-8222-222222222222')).not.toBeNull()

    staleStatus.resolve(jsonResponse(200, {
      queryId: '11111111-1111-4111-8111-111111111111', attempt: 0,
      status: 'FAILED', updatedAt: '2026-08-20T00:02:00Z', terminal: true,
      downloadable: false, failureCode: 'FAILED',
    }))
    await flushUi()
    expect(screen.queryByText('FAILED')).toBeNull()
    expect(screen.getByText('FINISHED')).not.toBeNull()
  })

  it('does not continue an old download after navigating to another job', async () => {
    const staleGrant = deferred<Response>()
    const staleSignedUrl = `${window.location.origin}/api/query-results/download?token=stale`
    let staleGrantSignal: AbortSignal | undefined
    fetchMock.mockImplementation(async (input, init) => {
      const url = String(input)
      if (url.includes('11111111-1111-4111-8111-111111111111/download')) {
        staleGrantSignal = init?.signal ?? undefined
        return staleGrant.promise
      }
      if (url.includes('11111111-1111-4111-8111-111111111111')) {
        return jsonResponse(200, job({ status: 'FINISHED', terminal: true, downloadable: true }))
      }
      if (url.includes('22222222-2222-4222-8222-222222222222')) {
        return jsonResponse(200, job({
          queryId: '22222222-2222-4222-8222-222222222222',
          status: 'FINISHED', terminal: true, downloadable: false,
        }))
      }
      if (url === staleSignedUrl) return new Response('stale result', { status: 200 })
      throw new Error(`Unexpected request: ${url}`)
    })

    const view = await renderDetail('11111111-1111-4111-8111-111111111111')
    await fireEvent.click(await screen.findByRole('button', { name: '下载结果' }))
    await waitFor(() => expect(staleGrantSignal).toBeDefined())
    await view.router.push('/jobs/22222222-2222-4222-8222-222222222222')
    expect(staleGrantSignal?.aborted).toBe(true)
    expect(await screen.findByText('22222222-2222-4222-8222-222222222222')).not.toBeNull()

    staleGrant.resolve(jsonResponse(200, {
      downloadUrl: staleSignedUrl,
      expiresAt: '2026-08-20T00:05:00Z',
    }))
    await new Promise((resolve) => window.setTimeout(resolve, 0))
    await flushUi()

    expect(fetchMock.mock.calls.some(([input]) => String(input) === staleSignedUrl)).toBe(false)
    expect(screen.getByText('22222222-2222-4222-8222-222222222222')).not.toBeNull()
    expect(screen.queryByText('结果文件已开始下载')).toBeNull()
  })
})
