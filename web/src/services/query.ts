import { apiError, pollUntil, responseJson } from './http'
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

interface DownloadGrant {
  downloadUrl: string
  expiresAt: string
}

type AuthenticatedAbsoluteFetch = (url: string, init?: RequestInit) => Promise<Response>

const QUERY_STATUSES = new Set<QueryStatus>([
  'CREATED', 'ANALYZING', 'REJECTED', 'SUBMITTED', 'RUNNING',
  'FINISHED', 'FAILED', 'CANCELLED', 'TIMEOUT', 'CLEANED',
])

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
    || (value.failureCode !== undefined && typeof value.failureCode !== 'string')) {
    throw new Error('任务状态响应格式无效')
  }
  return value as unknown as QueryStatusResult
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
    || !value.columns.every((column) => typeof column === 'string')
    || !value.types.every((type) => typeof type === 'string')
    || !value.rows.every((row) => Array.isArray(row) && row.length === value.columns.length)) {
    throw new Error('预览结果格式无效')
  }
  return {
    columns: [...value.columns] as string[],
    types: [...value.types] as string[],
    rows: value.rows.map((row) => [...row]),
    truncated: value.truncated,
  }
}

export function createQueryClient(fetcher: AuthenticatedFetch, absoluteFetcher: AuthenticatedAbsoluteFetch) {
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

  async function status(queryId: string, signal: AbortSignal): Promise<QueryStatusResult> {
    const response = await fetcher(`/api/queries/${encodeURIComponent(queryId)}/status?attempt=0`, { signal })
    return parseStatus(await responseJson(response))
  }

  function pollStatus(
    queryId: string,
    signal: AbortSignal,
    onStatus: (status: QueryStatusResult) => void,
  ): Promise<QueryStatusResult> {
    return pollUntil(
      () => status(queryId, signal),
      (result) => result.terminal,
      signal,
      '任务状态轮询超时',
      onStatus,
    )
  }

  async function grant(queryId: string, signal: AbortSignal): Promise<DownloadGrant> {
    const response = await fetcher(`/api/queries/${encodeURIComponent(queryId)}/download?attempt=0`, { signal })
    return parseGrant(await responseJson(response))
  }

  async function download(downloadUrl: string, signal: AbortSignal): Promise<Response> {
    const response = await absoluteFetcher(downloadUrl, { signal })
    if (!response.ok) {
      throw await apiError(response)
    }
    return response
  }

  return { submit, pollStatus, grant, download }
}
