const configuredBaseUrl = (import.meta.env.VITE_API_BASE_URL ?? '').replace(/\/+$/, '')

export function apiUrl(path: string): string {
  return `${configuredBaseUrl}/${path.replace(/^\/+/, '')}`
}
