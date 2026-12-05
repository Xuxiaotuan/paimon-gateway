import { pollWithBackoff, responseJson } from './http'

export const RUNTIME_KINDS = ['snapshots', 'schemas', 'options', 'partitions', 'files'] as const
export type RuntimeKind = typeof RUNTIME_KINDS[number]
export type AuthenticatedFetch = (path: string, init?: RequestInit) => Promise<Response>

export interface MetadataItem {
  name: string
}

export interface GridData {
  columns: string[]
  types: string[]
  rows: unknown[][]
  truncated: boolean
}

interface RuntimePending {
  status: 'PENDING'
  kind: RuntimeKind
  queryId: string
}

export interface RuntimeReady {
  status: 'READY'
  kind: RuntimeKind
  data: GridData
  cachedAt?: string
  expiresAt?: string
}

export interface SnapshotSummary {
  snapshotId: number
  commitKind: string
  commitTimeMillis: number
  totalRecordCount?: number
  deltaRecordCount?: number
  commitUser: string
}

export interface TagSummary {
  tagName: string
  snapshotId: number
  commitTimeMillis: number
}

export interface ConsumerSummary {
  consumerId: string
  nextSnapshotId: number
}

export interface TableInspectionReport {
  catalog: string
  database: string
  table: string
  primaryKeys: string[]
  partitionKeys: string[]
  bucketCount: number
  deletionVectorsEnabled: boolean
  changelogProducer: string
  mergeEngine: string
  latestSnapshotId?: number
  snapshotCount: number
  totalFileCount: number
  l0FileCount: number
  totalSizeBytes: number
  dvBoundFileCount: number
  rawConvertibleSplits: number
  totalSplits: number
  healthStatus: string
  healthHints: string[]
  recentSnapshots: SnapshotSummary[]
  tags: TagSummary[]
  consumers: ConsumerSummary[]
}

type RuntimeResult = RuntimePending | RuntimeReady

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

function segment(value: string): string {
  return encodeURIComponent(value)
}

function runtimeRowLimit(kind: RuntimeKind): number {
  return kind === 'files' ? 100 : 1_000
}

function parseGrid(value: unknown, maxRows: number): GridData {
  if (!isRecord(value)
    || !Array.isArray(value.columns)
    || !Array.isArray(value.types)
    || !Array.isArray(value.rows)
    || typeof value.truncated !== 'boolean'
    || value.columns.length > 256
    || value.types.length !== value.columns.length
    || value.rows.length > maxRows
    || !value.columns.every((column) => typeof column === 'string')
    || !value.types.every((type) => typeof type === 'string')
    || !value.rows.every((row) => Array.isArray(row) && row.length === value.columns.length)) {
    throw new Error('运行态元数据格式无效')
  }
  return {
    columns: [...value.columns] as string[],
    types: [...value.types] as string[],
    rows: value.rows.map((row) => [...row]),
    truncated: value.truncated,
  }
}

function parseList(value: unknown): MetadataItem[] {
  if (!isRecord(value)
    || value.code !== 200
    || !Array.isArray(value.data)
    || value.data.length > 10_000
    || !value.data.every((item) => isRecord(item) && typeof item.name === 'string' && item.name.trim().length > 0)) {
    throw new Error('元数据响应格式无效')
  }
  return value.data.map((item) => ({ name: String((item as Record<string, unknown>).name) }))
}

function parseRuntime(value: unknown, expectedKind: RuntimeKind): RuntimeResult {
  if (!isRecord(value) || value.kind !== expectedKind) {
    throw new Error('运行态元数据格式无效')
  }
  if (value.status === 'PENDING' && typeof value.queryId === 'string' && value.queryId.length > 0) {
    return { status: 'PENDING', kind: expectedKind, queryId: value.queryId }
  }
  if (value.status === 'READY') {
    return {
      status: 'READY',
      kind: expectedKind,
      data: parseGrid(value.data, runtimeRowLimit(expectedKind)),
      cachedAt: typeof value.cachedAt === 'string' ? value.cachedAt : undefined,
      expiresAt: typeof value.expiresAt === 'string' ? value.expiresAt : undefined,
    }
  }
  throw new Error('运行态元数据格式无效')
}

export function createMetadataClient(fetcher: AuthenticatedFetch) {
  async function list(path: string, signal: AbortSignal): Promise<MetadataItem[]> {
    const response = await fetcher(path, { signal })
    return parseList(await responseJson(response))
  }

  function catalogs(signal: AbortSignal) {
    return list('/api/metadata/catalogs', signal)
  }

  function schemas(catalog: string, signal: AbortSignal) {
    return list(`/api/metadata/${segment(catalog)}/schemas`, signal)
  }

  function tables(catalog: string, schema: string, signal: AbortSignal) {
    return list(`/api/metadata/${segment(catalog)}/${segment(schema)}/tables`, signal)
  }

  async function runtime(
    catalog: string,
    schema: string,
    table: string,
    kind: RuntimeKind,
    signal: AbortSignal,
  ): Promise<RuntimeResult> {
    const path = `/api/metadata/${segment(catalog)}/${segment(schema)}/${segment(table)}/runtime/${kind}`
    const response = await fetcher(path, { signal })
    if (response.status !== 200 && response.status !== 202) {
      await responseJson(response)
    }
    return parseRuntime(await responseJson(response), kind)
  }

  function pollRuntime(
    catalog: string,
    schema: string,
    table: string,
    kind: RuntimeKind,
    signal: AbortSignal,
  ): Promise<RuntimeReady> {
    return pollWithBackoff(
      (pollSignal) => runtime(catalog, schema, table, kind, pollSignal),
      (result) => result.status === 'READY',
      signal,
      '运行态元数据轮询超时',
    ) as Promise<RuntimeReady>
  }

  async function inspect(
    catalog: string,
    schema: string,
    table: string,
    signal: AbortSignal,
  ): Promise<TableInspectionReport> {
    const path = `/api/metadata/${segment(catalog)}/${segment(schema)}/${segment(table)}/inspect`
    const response = await fetcher(path, { signal })
    return await responseJson(response) as TableInspectionReport
  }

  return { catalogs, schemas, tables, pollRuntime, inspect }
}
