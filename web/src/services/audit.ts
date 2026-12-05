import { responseJson } from './http'
import type { AuthenticatedFetch } from './metadata'

export const AUDIT_EVENT_TYPES = [
  'QUERY_REJECTED',
  'QUERY_SUBMITTED',
  'QUERY_CALLBACK',
  'QUERY_DOWNLOAD',
  'QUERY_CANCELLED',
] as const

export type AuditEventType = typeof AUDIT_EVENT_TYPES[number]

export interface AuditEvent {
  auditId: number
  eventType: AuditEventType
  queryId?: string
  attempt?: number
  sqlSummary: string
  detail: string
  createdAt: string
}

export interface AuditFilters {
  eventType?: AuditEventType
  queryId?: string
  limit: 25 | 50 | 100 | 500
}

const eventTypes = new Set<string>(AUDIT_EVENT_TYPES)

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

function boundedText(value: unknown, length: number): value is string {
  return typeof value === 'string' && value.length <= length
}

function parseEvent(value: unknown): AuditEvent {
  if (!isRecord(value)
    || !Number.isSafeInteger(value.auditId)
    || Number(value.auditId) <= 0
    || typeof value.eventType !== 'string'
    || !eventTypes.has(value.eventType)
    || (value.queryId != null && !boundedText(value.queryId, 100))
    || (value.attempt != null && (!Number.isSafeInteger(value.attempt) || Number(value.attempt) < 0))
    || !boundedText(value.sqlSummary, 512)
    || !boundedText(value.detail, 1_000)
    || !boundedText(value.createdAt, 64)
    || !Number.isFinite(Date.parse(value.createdAt))) {
    throw new Error('审计响应格式无效')
  }
  return {
    auditId: Number(value.auditId),
    eventType: value.eventType as AuditEventType,
    queryId: typeof value.queryId === 'string' ? value.queryId : undefined,
    attempt: typeof value.attempt === 'number' ? value.attempt : undefined,
    sqlSummary: value.sqlSummary,
    detail: value.detail,
    createdAt: value.createdAt,
  }
}

function parseEvents(value: unknown): AuditEvent[] {
  if (!Array.isArray(value) || value.length > 500) throw new Error('审计响应格式无效')
  return value.map(parseEvent).sort((left, right) => {
    const byTime = Date.parse(right.createdAt) - Date.parse(left.createdAt)
    return byTime === 0 ? right.auditId - left.auditId : byTime
  })
}

export function createAuditClient(fetcher: AuthenticatedFetch) {
  async function list(filters: AuditFilters, signal: AbortSignal): Promise<AuditEvent[]> {
    const query = new URLSearchParams()
    if (filters.eventType) query.set('eventType', filters.eventType)
    if (filters.queryId?.trim()) query.set('queryId', filters.queryId.trim())
    query.set('limit', String(filters.limit))
    const response = await fetcher(`/api/audit?${query.toString()}`, { signal })
    return parseEvents(await responseJson(response))
  }

  return { list }
}
