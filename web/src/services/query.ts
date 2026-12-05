import { apiError, pollWithBackoff, responseJson } from './http'
import type { AuthenticatedFetch, GridData } from './metadata'

export type QueryIntent = 'PREVIEW' | 'EXPORT'
export type ExportFormat = 'CSV' | 'PARQUET'
export type QueryStatus = 'CREATED' | 'ANALYZING' | 'REJECTED' | 'SUBMITTED' | 'RUNNING'
  | 'FINISHED' | 'FAILED' | 'CANCELLED' | 'TIMEOUT' | 'CLEANED'

export interface SubmitQuery {
  intent: QueryIntent
  catalog: string
  schema: string
  sql: string
  exportFormat: ExportFormat
  snapshot?: number
}

export interface QueryStatusResult {
  queryId: string
  attempt: number
  status: QueryStatus
  updatedAt: string
  terminal: boolean
  downloadable: boolean
  failureCode?: string
}

export interface QuerySummary extends QueryStatusResult {
  intent: QueryIntent
  catalog: string
  schema: string
  exportFormat: ExportFormat
  createdAt: string
}

interface DownloadGrant {
  downloadUrl: string
  expiresAt: string
}

type AuthenticatedAbsoluteFetch = (url: string, init?: RequestInit) => Promise<Response>

const QUERY_STATUSES = new Set<QueryStatus>([
  'CREATED', 'ANALYZING', 'REJECTED', 'SUBMITTED', 'RUNNING',
  'FINISHED', 'FAILED', 'CANCELLED', 'TIMEOUT', 'CLEANED',
])
const MAX_PREVIEW_BODY_BYTES = 2 * 1_024 * 1_024
const MAX_PREVIEW_TEXT_LENGTH = 256
const MAX_PREVIEW_CELLS = 100_000
const MAX_PREVIEW_CELL_BYTES = 32 * 1_024
const MAX_PREVIEW_RENDER_BYTES = 2 * 1_024 * 1_024
const MAX_PREVIEW_DEPTH = 8
const utf8 = new TextEncoder()

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

function parseSubmission(value: unknown): string {
  if (!isRecord(value) || typeof value.queryId !== 'string' || value.queryId.trim().length === 0) {
    throw new Error('查询提交响应格式无效')
  }
  return value.queryId
}

function parseStatus(value: unknown): QueryStatusResult {
  if (!isRecord(value)
    || typeof value.queryId !== 'string'
    || typeof value.attempt !== 'number'
    || typeof value.status !== 'string'
    || !QUERY_STATUSES.has(value.status as QueryStatus)
    || typeof value.updatedAt !== 'string'
    || typeof value.terminal !== 'boolean'
    || typeof value.downloadable !== 'boolean'
    || (value.failureCode != null && typeof value.failureCode !== 'string')) {
    throw new Error('任务状态响应格式无效')
  }
  return {
    queryId: value.queryId,
    attempt: value.attempt,
    status: value.status as QueryStatus,
    updatedAt: value.updatedAt,
    terminal: value.terminal,
    downloadable: value.downloadable,
    failureCode: typeof value.failureCode === 'string' ? value.failureCode : undefined,
  }
}

function parseSummary(value: unknown): QuerySummary {
  const status = parseStatus(value)
  if (!isRecord(value)
    || !['PREVIEW', 'EXPORT'].includes(String(value.intent))
    || typeof value.catalog !== 'string'
    || typeof value.schema !== 'string'
    || !['CSV', 'PARQUET'].includes(String(value.exportFormat))
    || typeof value.createdAt !== 'string') {
    throw new Error('任务摘要响应格式无效')
  }
  return {
    ...status,
    intent: value.intent as QueryIntent,
    catalog: value.catalog,
    schema: value.schema,
    exportFormat: value.exportFormat as ExportFormat,
    createdAt: value.createdAt,
  }
}

function parseSummaries(value: unknown): QuerySummary[] {
  if (!Array.isArray(value) || value.length > 500) {
    throw new Error('任务列表响应格式无效')
  }
  return value.map(parseSummary)
}

function parseGrant(value: unknown): DownloadGrant {
  if (!isRecord(value)
    || typeof value.downloadUrl !== 'string'
    || value.downloadUrl.length === 0
    || typeof value.expiresAt !== 'string') {
    throw new Error('下载授权响应格式无效')
  }
  return { downloadUrl: value.downloadUrl, expiresAt: value.expiresAt }
}

export function parsePreview(value: unknown): GridData {
  if (!isRecord(value)
    || !Array.isArray(value.columns)
    || !Array.isArray(value.types)
    || !Array.isArray(value.rows)
    || typeof value.truncated !== 'boolean'
    || value.columns.length > 256
    || value.types.length !== value.columns.length
    || value.rows.length > 1_000
    || !value.columns.every(validHeading)
    || !value.types.every(validHeading)
    || !value.rows.every((row) => Array.isArray(row) && row.length === value.columns.length)) {
    throw new Error('预览结果格式无效')
  }
  let renderBytes = [...value.columns, ...value.types]
    .reduce((total, text) => total + utf8.encode(text as string).byteLength, 0)
  let cells = 0
  for (const row of value.rows) {
    cells += row.length
    if (cells > MAX_PREVIEW_CELLS) throw invalidPreview()
    for (const cell of row) {
      validateJsonCell(cell, 0, new Set<object>())
      const cellBytes = utf8.encode(cellText(cell)).byteLength
      if (cellBytes > MAX_PREVIEW_CELL_BYTES) throw invalidPreview()
      renderBytes += cellBytes
      if (renderBytes > MAX_PREVIEW_RENDER_BYTES) throw invalidPreview()
    }
  }
  return {
    columns: [...value.columns] as string[],
    types: [...value.types] as string[],
    rows: value.rows.map((row) => [...row]),
    truncated: value.truncated,
  }
}

function validHeading(value: unknown): value is string {
  return typeof value === 'string' && value.length <= MAX_PREVIEW_TEXT_LENGTH
}

function validateJsonCell(value: unknown, depth: number, ancestors: Set<object>): void {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw invalidPreview()
    return
  }
  if (typeof value !== 'object' || depth >= MAX_PREVIEW_DEPTH) throw invalidPreview()
  const object = value as object
  if (ancestors.has(object)) throw invalidPreview()
  const prototype = Object.getPrototypeOf(object)
  if (!Array.isArray(value) && prototype !== Object.prototype && prototype !== null) throw invalidPreview()
  if (Object.getOwnPropertySymbols(object).length > 0) throw invalidPreview()
  ancestors.add(object)
  try {
    if (Array.isArray(value)) {
      for (let index = 0; index < value.length; index += 1) {
        if (!Object.hasOwn(value, index)) throw invalidPreview()
        validateJsonCell(value[index], depth + 1, ancestors)
      }
    } else {
      for (const cell of Object.values(value)) validateJsonCell(cell, depth + 1, ancestors)
    }
  } finally {
    ancestors.delete(object)
  }
}

function cellText(value: unknown): string {
  if (value === null) return 'NULL'
  if (typeof value === 'object') {
    const serialized = JSON.stringify(value)
    if (serialized === undefined) throw invalidPreview()
    return serialized
  }
  return String(value)
}

function invalidPreview(cause?: unknown): Error {
  return cause === undefined
    ? new Error('预览结果格式无效')
    : new Error('预览结果格式无效', { cause })
}

function isJsonContentType(value: string | null): boolean {
  if (value === null) return false
  const mediaType = value.split(';', 1)[0].trim().toLowerCase()
  return mediaType === 'application/json'
    || /^application\/[a-z0-9!#$&^_.+-]+\+json$/.test(mediaType)
}

function cancelBody(response: Response): void {
  void response.body?.cancel().catch(() => {
    // Rejection still fails closed even if the transport cannot be cancelled.
  })
}

async function readPreviewResponse(response: Response, signal: AbortSignal): Promise<GridData> {
  if (!isJsonContentType(response.headers.get('Content-Type'))) {
    cancelBody(response)
    throw invalidPreview()
  }
  const declaredLength = response.headers.get('Content-Length')
  if (declaredLength !== null
    && (!/^\d+$/.test(declaredLength.trim()) || Number(declaredLength) > MAX_PREVIEW_BODY_BYTES)) {
    cancelBody(response)
    throw invalidPreview()
  }
  if (response.body === null) throw invalidPreview()
  const reader = response.body.getReader()
  const chunks: Uint8Array[] = []
  let size = 0
  try {
    while (true) {
      if (signal.aborted) {
        await reader.cancel(signal.reason)
        throw signal.reason
      }
      const chunk = await reader.read()
      if (chunk.done) break
      size += chunk.value.byteLength
      if (size > MAX_PREVIEW_BODY_BYTES) {
        await reader.cancel()
        throw invalidPreview()
      }
      chunks.push(chunk.value)
    }
  } catch (error) {
    if (error instanceof Error && error.message === '预览结果格式无效') throw error
    throw invalidPreview(error)
  } finally {
    reader.releaseLock()
  }
  const bytes = new Uint8Array(size)
  let offset = 0
  for (const chunk of chunks) {
    bytes.set(chunk, offset)
    offset += chunk.byteLength
  }
  try {
    const body = new TextDecoder('utf-8', { fatal: true }).decode(bytes)
    return parsePreview(JSON.parse(body) as unknown)
  } catch (error) {
    if (error instanceof Error && error.message === '预览结果格式无效') throw error
    throw invalidPreview(error)
  }
}

export function createQueryClient(fetcher: AuthenticatedFetch, absoluteFetcher: AuthenticatedAbsoluteFetch) {
  async function list(signal: AbortSignal): Promise<QuerySummary[]> {
    const response = await fetcher('/api/queries?limit=100', { signal })
    return parseSummaries(await responseJson(response))
  }

  async function detail(queryId: string, attempt: number, signal: AbortSignal): Promise<QuerySummary> {
    const response = await fetcher(
      `/api/queries/${encodeURIComponent(queryId)}?attempt=${encodeURIComponent(String(attempt))}`,
      { signal },
    )
    return parseSummary(await responseJson(response))
  }

  async function submit(request: SubmitQuery, idempotencyKey: string, signal: AbortSignal): Promise<string> {
    const response = await fetcher('/api/queries', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': idempotencyKey,
      },
      body: JSON.stringify(request),
      signal,
    })
    if (response.status !== 202) {
      throw await apiError(response)
    }
    return parseSubmission(await responseJson(response))
  }

  async function status(queryId: string, signal: AbortSignal, attempt = 0): Promise<QueryStatusResult> {
    const response = await fetcher(
      `/api/queries/${encodeURIComponent(queryId)}/status?attempt=${encodeURIComponent(String(attempt))}`,
      { signal },
    )
    return parseStatus(await responseJson(response))
  }

  function pollStatus(
    queryId: string,
    signal: AbortSignal,
    onStatus: (status: QueryStatusResult) => void,
  ): Promise<QueryStatusResult> {
    return pollWithBackoff(
      (pollSignal) => status(queryId, pollSignal),
      (result) => result.terminal && (result.status !== 'FINISHED' || result.downloadable),
      signal,
      '任务状态轮询超时',
      onStatus,
    )
  }

  async function cancel(queryId: string, attempt: number, signal: AbortSignal): Promise<void> {
    const response = await fetcher(
      `/api/queries/${encodeURIComponent(queryId)}/cancel?attempt=${encodeURIComponent(String(attempt))}`,
      { method: 'POST', signal },
    )
    if (response.status !== 202) throw await apiError(response)
  }

  async function grant(queryId: string, signal: AbortSignal, attempt = 0): Promise<DownloadGrant> {
    const response = await fetcher(
      `/api/queries/${encodeURIComponent(queryId)}/download?attempt=${encodeURIComponent(String(attempt))}`,
      { signal },
    )
    return parseGrant(await responseJson(response))
  }

  function normalizeDownloadUrl(downloadUrl: string): string {
    if (typeof window === 'undefined' || !window.location?.origin) return downloadUrl
    try {
      const parsed = new URL(downloadUrl, window.location.origin)
      if (parsed.pathname.endsWith('/api/query-results/download') && parsed.origin !== window.location.origin) {
        return `${window.location.origin}${parsed.pathname}${parsed.search}`
      }
    } catch {
      // fall back to original URL
    }
    return downloadUrl
  }

  async function download(downloadUrl: string, signal: AbortSignal): Promise<Response> {
    const response = await absoluteFetcher(normalizeDownloadUrl(downloadUrl), { signal })
    if (!response.ok) {
      throw await apiError(response)
    }
    return response
  }

  async function preview(downloadUrl: string, signal: AbortSignal): Promise<GridData> {
    return readPreviewResponse(await download(downloadUrl, signal), signal)
  }

  return { list, detail, submit, status, pollStatus, cancel, grant, download, preview }
}
