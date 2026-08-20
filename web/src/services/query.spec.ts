import { describe, expect, it } from 'vitest'
import { parsePreview } from './query'

function preview(columns: string[], rows: unknown[][], types = columns.map(() => 'STRING')) {
  return { columns, types, rows, truncated: false }
}

describe('parsePreview', () => {
  it.each([
    ['column name', preview(['x'.repeat(257)], [['value']])],
    ['column type', preview(['value'], [['value']], ['x'.repeat(257)])],
    ['cell text', preview(['value'], [['x'.repeat(32 * 1_024 + 1)]])],
  ])('rejects an oversized %s', (_name, value) => {
    expect(() => parsePreview(value)).toThrow('预览结果格式无效')
  })

  it('rejects more than 100,000 cells', () => {
    const columns = Array.from({ length: 101 }, (_, index) => `c${index}`)
    const row = Array.from({ length: 101 }, () => 'x')
    const rows = Array.from({ length: 1_000 }, () => row)

    expect(() => parsePreview(preview(columns, rows))).toThrow('预览结果格式无效')
  })

  it('rejects a cell deeper than eight nested containers', () => {
    let value: unknown = 'leaf'
    for (let depth = 0; depth < 9; depth += 1) value = { child: value }

    expect(() => parsePreview(preview(['value'], [[value]]))).toThrow('预览结果格式无效')
  })

  it.each([
    ['undefined', undefined],
    ['non-finite number', Number.POSITIVE_INFINITY],
    ['bigint', BigInt(1)],
    ['date object', new Date('2026-08-20T00:00:00Z')],
  ])('rejects unsupported JSON cell value %s', (_name, value) => {
    expect(() => parsePreview(preview(['value'], [[value]]))).toThrow('预览结果格式无效')
  })

  it('rejects cyclic cell objects', () => {
    const value: Record<string, unknown> = {}
    value.self = value

    expect(() => parsePreview(preview(['value'], [[value]]))).toThrow('预览结果格式无效')
  })

  it('rejects a preview exceeding the total render budget', () => {
    const columns = Array.from({ length: 100 }, (_, index) => `c${index}`)
    const row = Array.from({ length: 100 }, () => 'x'.repeat(21))
    const rows = Array.from({ length: 1_000 }, () => row)

    expect(() => parsePreview(preview(columns, rows))).toThrow('预览结果格式无效')
  })
})
