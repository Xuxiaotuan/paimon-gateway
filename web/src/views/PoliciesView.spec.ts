import { createPinia } from 'pinia'
import { fireEvent, render, screen, waitFor } from '@testing-library/vue'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import PoliciesView from './PoliciesView.vue'

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function policy(overrides: Record<string, unknown> = {}) {
  return {
    qualifiedTable: 'lake.analytics.orders',
    previewAllowed: true,
    exportAllowed: false,
    requiresPartitionPredicate: false,
    partitionKeys: [],
    version: 7,
    ...overrides,
  }
}

function renderView() {
  sessionStorage.setItem('paimon-gateway.access-token', 'policy-token')
  return render(PoliciesView, { global: { plugins: [createPinia()] } })
}

function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>((resolvePromise) => { resolve = resolvePromise })
  return { promise, resolve }
}

describe('PoliciesView', () => {
  const fetchMock = vi.fn<typeof fetch>()

  beforeEach(() => {
    fetchMock.mockReset()
    vi.stubGlobal('fetch', fetchMock)
  })

  afterEach(() => {
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })

  it('creates with If-Match zero and sends no tenant or requester authority', async () => {
    fetchMock
      .mockResolvedValueOnce(jsonResponse(200, []))
      .mockResolvedValueOnce(jsonResponse(200, policy({ version: 1, partitionKeys: ['dt'] })))
    renderView()
    await screen.findByText('暂无生效策略')

    await fireEvent.update(screen.getByLabelText('Catalog'), 'lake')
    await fireEvent.update(screen.getByLabelText('Schema'), 'analytics')
    await fireEvent.update(screen.getByLabelText('Table'), 'orders')
    await fireEvent.click(screen.getByLabelText('允许 Export'))
    await fireEvent.click(screen.getByLabelText('必须包含分区条件'))
    await fireEvent.update(screen.getByLabelText('分区键'), 'dt')
    await fireEvent.click(screen.getByRole('button', { name: '保存策略' }))

    await screen.findByText('lake.analytics.orders')
    const [url, init] = fetchMock.mock.calls[1]
    expect(String(url)).toBe('/api/policies/lake/analytics/orders')
    expect(init?.method).toBe('PUT')
    expect(new Headers(init?.headers).get('If-Match')).toBe('0')
    const body = JSON.parse(String(init?.body))
    expect(body).toEqual({
      previewAllowed: false,
      exportAllowed: true,
      requiresPartitionPredicate: true,
      partitionKeys: ['dt'],
    })
    expect(body).not.toHaveProperty('tenantId')
    expect(body).not.toHaveProperty('requesterId')
    expect(body).not.toHaveProperty('qualifiedTable')
    expect(body).not.toHaveProperty('version')
  })

  it('updates and deletes with the exact current version after in-page confirmation', async () => {
    const confirm = vi.spyOn(window, 'confirm')
    fetchMock
      .mockResolvedValueOnce(jsonResponse(200, [policy()]))
      .mockResolvedValueOnce(jsonResponse(200, policy({ exportAllowed: true, version: 8 })))
      .mockResolvedValueOnce(jsonResponse(200, policy({ exportAllowed: true, version: 9 })))
    renderView()
    await fireEvent.click(await screen.findByRole('button', { name: '编辑 lake.analytics.orders' }))
    await fireEvent.click(screen.getByLabelText('允许 Export'))
    await fireEvent.click(screen.getByRole('button', { name: '保存策略' }))

    expect(new Headers(fetchMock.mock.calls[1][1]?.headers).get('If-Match')).toBe('7')
    expect(await screen.findByText('版本 8')).not.toBeNull()
    await fireEvent.click(await screen.findByRole('button', { name: '删除 lake.analytics.orders' }))
    expect(screen.getByText('确定删除 lake.analytics.orders？')).not.toBeNull()
    expect(confirm).not.toHaveBeenCalled()
    await fireEvent.click(screen.getByRole('button', { name: '确认删除' }))

    expect(fetchMock.mock.calls[2][1]?.method).toBe('DELETE')
    expect(new Headers(fetchMock.mock.calls[2][1]?.headers).get('If-Match')).toBe('8')
    expect(await screen.findByText('暂无生效策略')).not.toBeNull()
  })

  it('keeps local edits on 409 and reloads only when the user asks', async () => {
    fetchMock
      .mockResolvedValueOnce(jsonResponse(200, [policy({ version: 3 })]))
      .mockResolvedValueOnce(jsonResponse(409, { code: 'CONFLICT', message: 'Request conflicts with current state' }))
      .mockResolvedValueOnce(jsonResponse(200, [policy({ version: 4, exportAllowed: true })]))
    renderView()
    await fireEvent.click(await screen.findByRole('button', { name: '编辑 lake.analytics.orders' }))
    await fireEvent.click(screen.getByLabelText('允许 Export'))
    await fireEvent.update(screen.getByLabelText('分区键'), 'local-edit')
    await fireEvent.click(screen.getByRole('button', { name: '保存策略' }))

    expect((await screen.findByRole('alert')).textContent).toContain('策略已被其他操作修改')
    expect((screen.getByLabelText('分区键') as HTMLInputElement).value).toBe('local-edit')
    expect(fetchMock).toHaveBeenCalledTimes(2)
    expect(fetchMock.mock.calls.filter(([, init]) => init?.method === 'PUT')).toHaveLength(1)

    await fireEvent.click(screen.getByRole('button', { name: '重新加载策略' }))
    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(3))
    expect(await screen.findByText('版本 4')).not.toBeNull()
  })

  it('requires a nonblank three-part identity and partition keys before sending', async () => {
    fetchMock.mockResolvedValue(jsonResponse(200, []))
    renderView()
    await screen.findByText('暂无生效策略')

    await fireEvent.update(screen.getByLabelText('Catalog'), 'lake.invalid')
    await fireEvent.update(screen.getByLabelText('Schema'), 'analytics')
    await fireEvent.update(screen.getByLabelText('Table'), 'orders')
    await fireEvent.click(screen.getByLabelText('必须包含分区条件'))
    await fireEvent.click(screen.getByRole('button', { name: '保存策略' }))
    expect(screen.getByRole('alert').textContent).toContain('Catalog、Schema、Table')

    await fireEvent.update(screen.getByLabelText('Catalog'), 'lake')
    await fireEvent.click(screen.getByRole('button', { name: '保存策略' }))
    expect(screen.getByRole('alert').textContent).toContain('至少填写一个分区键')
    expect(fetchMock.mock.calls.filter(([, init]) => init?.method === 'PUT')).toHaveLength(0)
  })

  it('locks all editing and list switching during save and keeps a 409 visible', async () => {
    const pendingSave = deferred<Response>()
    fetchMock
      .mockResolvedValueOnce(jsonResponse(200, [
        policy({ version: 1 }),
        policy({ qualifiedTable: 'lake.analytics.customers', version: 4 }),
      ]))
      .mockImplementationOnce(async () => pendingSave.promise)
    renderView()
    await fireEvent.click(await screen.findByRole('button', { name: '编辑 lake.analytics.orders' }))
    await fireEvent.click(screen.getByRole('button', { name: '保存策略' }))
    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2))

    const lockedControls = [
      screen.getByRole('button', { name: '刷新策略' }),
      screen.getByRole('button', { name: '清空' }),
      screen.getByLabelText('Catalog'),
      screen.getByRole('button', { name: '编辑 lake.analytics.orders' }),
      screen.getByRole('button', { name: '删除 lake.analytics.orders' }),
      screen.getByRole('button', { name: '编辑 lake.analytics.customers' }),
      screen.getByRole('button', { name: '删除 lake.analytics.customers' }),
    ] as HTMLButtonElement[]
    for (const control of lockedControls) expect(control.disabled).toBe(true)

    await fireEvent.click(screen.getByRole('button', { name: '编辑 lake.analytics.customers' }))
    await fireEvent.click(screen.getByRole('button', { name: '刷新策略' }))
    expect((screen.getByLabelText('Table') as HTMLInputElement).value).toBe('orders')
    expect(fetchMock).toHaveBeenCalledTimes(2)

    pendingSave.resolve(jsonResponse(409, { code: 'CONFLICT', message: 'Request conflicts with current state' }))
    expect((await screen.findByRole('alert')).textContent).toContain('策略已被其他操作修改')
    expect((screen.getByLabelText('Table') as HTMLInputElement).value).toBe('orders')
    expect((screen.getByRole('button', { name: '刷新策略' }) as HTMLButtonElement).disabled).toBe(false)
  })

  it('locks all editing and list switching during delete', async () => {
    const pendingDelete = deferred<Response>()
    fetchMock
      .mockResolvedValueOnce(jsonResponse(200, [
        policy(),
        policy({ qualifiedTable: 'lake.analytics.customers', version: 4 }),
      ]))
      .mockImplementationOnce(async () => pendingDelete.promise)
    renderView()
    await fireEvent.click(await screen.findByRole('button', { name: '删除 lake.analytics.orders' }))
    await fireEvent.click(screen.getByRole('button', { name: '确认删除' }))
    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2))

    expect((screen.getByRole('button', { name: '刷新策略' }) as HTMLButtonElement).disabled).toBe(true)
    expect((screen.getByLabelText('Catalog') as HTMLInputElement).disabled).toBe(true)
    expect((screen.getByRole('button', { name: '编辑 lake.analytics.customers' }) as HTMLButtonElement).disabled).toBe(true)
    expect((screen.getByRole('button', { name: '删除 lake.analytics.customers' }) as HTMLButtonElement).disabled).toBe(true)
    expect((screen.getByRole('button', { name: '保留策略' }) as HTMLButtonElement).disabled).toBe(true)

    pendingDelete.resolve(jsonResponse(200, policy()))
    expect(await screen.findByText('策略已删除')).not.toBeNull()
    expect(screen.queryByText('lake.analytics.orders')).toBeNull()
  })

  it('locks all editing and list switching during reload', async () => {
    const pendingReload = deferred<Response>()
    fetchMock
      .mockResolvedValueOnce(jsonResponse(200, [policy({ version: 7 })]))
      .mockImplementationOnce(async () => pendingReload.promise)
    renderView()
    await screen.findByText('版本 7')
    await fireEvent.click(screen.getByRole('button', { name: '刷新策略' }))
    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2))

    expect((screen.getByRole('button', { name: '刷新策略' }) as HTMLButtonElement).disabled).toBe(true)
    expect((screen.getByRole('button', { name: '清空' }) as HTMLButtonElement).disabled).toBe(true)
    expect((screen.getByLabelText('Catalog') as HTMLInputElement).disabled).toBe(true)
    expect((screen.getByRole('button', { name: '编辑 lake.analytics.orders' }) as HTMLButtonElement).disabled).toBe(true)
    expect((screen.getByRole('button', { name: '删除 lake.analytics.orders' }) as HTMLButtonElement).disabled).toBe(true)

    pendingReload.resolve(jsonResponse(200, [policy({ version: 8, exportAllowed: true })]))
    expect(await screen.findByText('版本 8')).not.toBeNull()
    expect((screen.getByRole('button', { name: '刷新策略' }) as HTMLButtonElement).disabled).toBe(false)
  })
})
