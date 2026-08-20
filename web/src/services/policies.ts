import { apiError, responseJson } from './http'
import type { AuthenticatedFetch } from './metadata'

export interface Policy {
  qualifiedTable: string
  previewAllowed: boolean
  exportAllowed: boolean
  requiresPartitionPredicate: boolean
  partitionKeys: string[]
  version: number
}

export interface PolicyDefinition {
  previewAllowed: boolean
  exportAllowed: boolean
  requiresPartitionPredicate: boolean
  partitionKeys: string[]
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

function parsePolicy(value: unknown): Policy {
  if (!isRecord(value)
    || typeof value.qualifiedTable !== 'string'
    || value.qualifiedTable.split('.').length !== 3
    || value.qualifiedTable.split('.').some((part) => part.trim().length === 0)
    || typeof value.previewAllowed !== 'boolean'
    || typeof value.exportAllowed !== 'boolean'
    || typeof value.requiresPartitionPredicate !== 'boolean'
    || !Array.isArray(value.partitionKeys)
    || !value.partitionKeys.every((key) => typeof key === 'string' && key.trim().length > 0)
    || !Number.isSafeInteger(value.version)
    || Number(value.version) <= 0) {
    throw new Error('策略响应格式无效')
  }
  return {
    qualifiedTable: value.qualifiedTable,
    previewAllowed: value.previewAllowed,
    exportAllowed: value.exportAllowed,
    requiresPartitionPredicate: value.requiresPartitionPredicate,
    partitionKeys: [...value.partitionKeys] as string[],
    version: Number(value.version),
  }
}

function parsePolicies(value: unknown): Policy[] {
  if (!Array.isArray(value) || value.length > 500) throw new Error('策略响应格式无效')
  return value.map(parsePolicy)
}

function resourcePath(catalog: string, schema: string, table: string): string {
  return `/api/policies/${encodeURIComponent(catalog)}/${encodeURIComponent(schema)}/${encodeURIComponent(table)}`
}

export function createPolicyClient(fetcher: AuthenticatedFetch) {
  async function list(signal: AbortSignal): Promise<Policy[]> {
    return parsePolicies(await responseJson(await fetcher('/api/policies', { signal })))
  }

  async function put(
    catalog: string,
    schema: string,
    table: string,
    expectedVersion: number,
    definition: PolicyDefinition,
    signal: AbortSignal,
  ): Promise<Policy> {
    const response = await fetcher(resourcePath(catalog, schema, table), {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json', 'If-Match': String(expectedVersion) },
      body: JSON.stringify(definition),
      signal,
    })
    return parsePolicy(await responseJson(response))
  }

  async function remove(policy: Policy, signal: AbortSignal): Promise<Policy> {
    const [catalog, schema, table] = policy.qualifiedTable.split('.')
    const response = await fetcher(resourcePath(catalog, schema, table), {
      method: 'DELETE',
      headers: { 'If-Match': String(policy.version) },
      signal,
    })
    if (!response.ok) throw await apiError(response)
    return parsePolicy(await responseJson(response))
  }

  return { list, put, remove }
}
