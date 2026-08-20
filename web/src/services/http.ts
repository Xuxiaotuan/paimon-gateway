const configuredBaseUrl = (import.meta.env.VITE_API_BASE_URL ?? '').replace(/\/+$/, '')

export function apiUrl(path: string): string {
  return `${configuredBaseUrl}/${path.replace(/^\/+/, '')}`
}

export class ApiRequestError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code?: string,
    options?: ErrorOptions,
  ) {
    super(message, options)
    this.name = 'ApiRequestError'
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

function safeText(value: unknown): string | null {
  if (typeof value !== 'string' || value.trim().length === 0) {
    return null
  }
  return value.replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '').trim().slice(0, 500)
}

function fallbackMessage(status: number): string {
  switch (status) {
    case 400: return '请求参数无效'
    case 401: return '登录已失效，请重新登录'
    case 403: return '没有权限执行此操作'
    case 404: return '请求的资源不存在'
    case 409: return '请求与当前状态冲突'
    case 410: return '结果已过期或不可用'
    case 502: return '上游结果暂时不可用'
    default: return '请求失败，请稍后重试'
  }
}

export async function apiError(response: Response): Promise<ApiRequestError> {
  let body: unknown
  try {
    body = await response.json()
  } catch {
    return new ApiRequestError(fallbackMessage(response.status), response.status)
  }
  const code = isRecord(body) ? safeText(body.code) : null
  const message = isRecord(body) ? safeText(body.message) : null
  return new ApiRequestError(message ?? fallbackMessage(response.status), response.status, code ?? undefined)
}

export async function responseJson(response: Response): Promise<unknown> {
  if (!response.ok) {
    throw await apiError(response)
  }
  try {
    return await response.json()
  } catch (cause) {
    throw new ApiRequestError('响应格式无效', response.status, undefined, { cause })
  }
}

export function trustedAbsoluteApiUrl(value: string): string {
  let target: URL
  try {
    target = new URL(value)
  } catch (cause) {
    throw new Error('下载地址无效', { cause })
  }
  const apiOrigin = new URL(configuredBaseUrl || '/', window.location.origin).origin
  if (target.origin !== apiOrigin
    || !['http:', 'https:'].includes(target.protocol)
    || (window.location.protocol === 'https:' && target.protocol !== 'https:')
    || target.username.length > 0
    || target.password.length > 0) {
    throw new Error('下载地址无效')
  }
  return target.toString()
}

function abortError(): DOMException {
  return new DOMException('The operation was aborted', 'AbortError')
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? abortError()
}

function delay(milliseconds: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) {
    return Promise.reject(abortReason(signal))
  }
  return new Promise((resolve, reject) => {
    const timer = window.setTimeout(() => {
      signal.removeEventListener('abort', onAbort)
      resolve()
    }, milliseconds)
    function onAbort() {
      window.clearTimeout(timer)
      signal.removeEventListener('abort', onAbort)
      reject(abortReason(signal))
    }
    signal.addEventListener('abort', onAbort, { once: true })
  })
}

function loadWithAbort<T>(
  load: (signal: AbortSignal) => Promise<T>,
  signal: AbortSignal,
): Promise<T> {
  if (signal.aborted) return Promise.reject(abortReason(signal))
  return new Promise((resolve, reject) => {
    let settled = false
    function onAbort() {
      finish(() => reject(abortReason(signal)))
    }
    function finish(callback: () => void) {
      if (settled) return
      settled = true
      signal.removeEventListener('abort', onAbort)
      callback()
    }
    signal.addEventListener('abort', onAbort, { once: true })
    try {
      load(signal).then(
        (value) => finish(() => resolve(value)),
        (error: unknown) => finish(() => reject(error)),
      )
    } catch (error) {
      finish(() => reject(error))
    }
  })
}

export async function pollWithBackoff<T>(
  load: (signal: AbortSignal) => Promise<T>,
  done: (value: T) => boolean,
  externalSignal: AbortSignal,
  timeoutMessage: string,
  onValue?: (value: T) => void,
): Promise<T> {
  const controller = new AbortController()
  const timeoutError = new Error(timeoutMessage)
  let timedOut = false
  const onExternalAbort = () => controller.abort(abortReason(externalSignal))
  externalSignal.addEventListener('abort', onExternalAbort, { once: true })
  if (externalSignal.aborted) onExternalAbort()
  const timeout = window.setTimeout(() => {
    timedOut = true
    controller.abort(timeoutError)
  }, 5 * 60 * 1_000)
  let interval = 1_000
  try {
    while (true) {
      const value = await loadWithAbort(load, controller.signal)
      if (controller.signal.aborted) throw abortReason(controller.signal)
      onValue?.(value)
      if (done(value)) return value
      await delay(interval, controller.signal)
      interval = Math.min(interval * 2, 3_000)
    }
  } catch (error) {
    if (timedOut) throw timeoutError
    throw error
  } finally {
    window.clearTimeout(timeout)
    externalSignal.removeEventListener('abort', onExternalAbort)
  }
}
