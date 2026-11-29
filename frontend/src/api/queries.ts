import { keepPreviousData, useQuery, useMutation, useQueryClient } from '@tanstack/vue-query'
import { computed, type Ref } from 'vue'

async function fetchData<T>(url: string, errorMessage: string): Promise<T> {
  const res = await fetch(url)
  if (!res.ok) throw new Error(errorMessage)
  const json = await res.json()
  return (json.data ?? json) as T
}

async function fetchSnapshot<T>(snapshotUrl: string, apiUrl: string, errorMessage: string): Promise<T> {
  try {
    return await fetchData<T>(apiUrl, errorMessage)
  } catch {
    const res = await fetch(snapshotUrl)
    if (!res.ok) throw new Error(errorMessage)
    const json = await res.json()
    return json.data as T
  }
}

function hasActiveFilters(filters?: Ref<AnalyticsFilters | undefined>): boolean {
  const value = filters?.value
  return Boolean(value?.year || value?.platform || value?.domain || value?.q?.trim())
}

export interface SummaryStats {
  total_sources: number
  total_triplets: number
  year_range: [number, number]
  geo_count: number
  platforms: Array<{ platform: string; count: number }>
}

export interface GeoItem {
  source_id: number
  lat: number
  lng: number
  city?: string
  region?: string
  isp?: string
  asn_org?: string
  is_cdn_resolved?: number | null
  platform: string
  url: string
  title: string
  published_year?: number | null
  quantum_domain?: string | null
  channel_title?: string | null
  channel_country?: string | null
  is_approximate?: number | null
  relevance_confidence?: number | null
  fetched_at?: string | null
  view_count?: number | null
  is_quantum_tech?: number | null
  is_thailand_related?: number | null
}

export interface NetworkNode {
  id: string
  label: string
  group?: string
  category?: string
  val?: number
  color?: string
}

export interface NetworkLink {
  source: any
  target: any
  label?: string
  weight?: number
}

export interface NetworkData {
  nodes: NetworkNode[]
  links: NetworkLink[]
}

export interface SourceItem {
  id: number
  display_id?: string
  title?: string
  url: string
  platform: string
  published_year?: number
  raw_text?: string
  channel_title?: string
  view_count?: number
}

export interface AnalyticsFilters {
  year?: string
  platform?: string
  domain?: string
  q?: string
}

export function useStatsSummaryQuery(filters?: Ref<AnalyticsFilters | undefined>) {
  return useQuery({
    queryKey: computed(() => [
      'stats',
      'summary',
      filters?.value?.year ?? 'all',
      filters?.value?.platform ?? 'all',
      filters?.value?.domain ?? 'all',
      filters?.value?.q ?? '',
    ]),
    placeholderData: keepPreviousData,
    queryFn: async (): Promise<SummaryStats> => {
      if (!hasActiveFilters(filters)) {
        return fetchSnapshot<SummaryStats>(
          '/data/stats-summary.json',
          '/api/stats/summary',
          'Failed to load stats summary'
        )
      }
      const params = new URLSearchParams()
      if (filters?.value?.year && filters.value.year !== 'all') params.set('year', filters.value.year)
      if (filters?.value?.platform && filters.value.platform !== 'all') params.set('platform', filters.value.platform)
      if (filters?.value?.domain && filters.value.domain !== 'all') params.set('domain', filters.value.domain)
      if (filters?.value?.q?.trim()) params.set('q', filters.value.q.trim())
      return fetchData<SummaryStats>(
        `/api/stats/summary${params.size ? `?${params}` : ''}`,
        'Failed to load stats summary'
      )
    },
  })
}

export interface YearlyStatsData {
  years: string[]
  counts: Record<string, { total: number; gdelt?: number; youtube?: number; manual_seed?: number; web?: number }>
}

export function useYearlyStatsQuery() {
  return useQuery({
    queryKey: ['stats', 'yearly'],
    queryFn: async (): Promise<YearlyStatsData> =>
      fetchSnapshot<YearlyStatsData>(
        '/data/stats-yearly.json',
        '/api/stats/yearly',
        'Failed to load yearly stats'
      ),
  })
}

export interface CorpusCoverageData {
  total: number
  by_year: Record<string, Record<string, number>>
  by_domain: Array<{ domain: string; count: number }>
  years: string[]
}

export function useCorpusCoverageQuery(filters?: Ref<AnalyticsFilters | undefined>) {
  return useQuery({
    queryKey: computed(() => [
      'corpus',
      'coverage',
      filters?.value?.year ?? 'all',
      filters?.value?.platform ?? 'all',
      filters?.value?.domain ?? 'all',
      filters?.value?.q ?? '',
    ]),
    placeholderData: keepPreviousData,
    queryFn: async (): Promise<CorpusCoverageData> => {
      if (!hasActiveFilters(filters)) {
        return fetchSnapshot<CorpusCoverageData>(
          '/data/corpus-coverage.json',
          '/api/corpus/coverage',
          'Failed to load corpus coverage'
        )
      }
      const params = new URLSearchParams()
      if (filters?.value?.year && filters.value.year !== 'all') params.set('year', filters.value.year)
      if (filters?.value?.platform && filters.value.platform !== 'all') params.set('platform', filters.value.platform)
      if (filters?.value?.domain && filters.value.domain !== 'all') params.set('domain', filters.value.domain)
      if (filters?.value?.q?.trim()) params.set('q', filters.value.q.trim())
      return fetchData<CorpusCoverageData>(
        `/api/corpus/coverage${params.size ? `?${params}` : ''}`,
        'Failed to load corpus coverage'
      )
    },
  })
}

export function useGeoListQuery(scope: string = 'th') {
  return useQuery({
    queryKey: ['geo', 'list', scope],
    queryFn: async (): Promise<GeoItem[]> => {
      const apiUrl = `/api/geo/list?scope=${encodeURIComponent(scope)}`
      if (['strict', 'th', 'quantum', 'all'].includes(scope)) {
        return fetchSnapshot<GeoItem[]>(`/data/geo-${scope}.json`, apiUrl, 'Failed to load geographic data')
      }
      return fetchData<GeoItem[]>(apiUrl, 'Failed to load geographic data')
    },
  })
}

export function useNetworkGraphQuery() {
  return useQuery({
    queryKey: ['network', 'graph'],
    queryFn: async (): Promise<NetworkData> =>
      fetchSnapshot<NetworkData>('/data/graph.json', '/api/graph', 'Failed to load network graph'),
  })
}

export function useSourcesQuery(params: { year?: string; platform?: string; q?: string } = {}) {
  return useQuery({
    queryKey: ['sources', params],
    queryFn: async (): Promise<SourceItem[]> => {
      if (!params.year && !params.platform && !params.q) {
        const data = await fetchSnapshot<{ items?: SourceItem[] }>(
          '/data/sources.json',
          '/api/sources?page=1&page_size=1000',
          'Failed to load sources'
        )
        return data.items ?? []
      }

      const buildQuery = (page: number) => {
        const query = new URLSearchParams()
        if (params.year) query.set('year', params.year)
        if (params.platform) query.set('platform', params.platform)
        if (params.q) query.set('search', params.q)
        query.set('page_size', '100')
        query.set('page', String(page))
        return query.toString()
      }

      const res1 = await fetch(`/api/sources?${buildQuery(1)}`)
      if (!res1.ok) throw new Error('Failed to load sources')
      const json1 = await res1.json()
      const total = json1.data?.total || 0
      let items: SourceItem[] = json1.data?.items || (Array.isArray(json1.data) ? json1.data : [])

      if (total > 100) {
        const totalPages = Math.ceil(total / 100)
        const fetchPromises = []
        for (let p = 2; p <= totalPages; p++) {
          fetchPromises.push(
            fetch(`/api/sources?${buildQuery(p)}`)
              .then((r) => r.json())
              .then((j) => j.data?.items || [])
          )
        }
        const rest = await Promise.all(fetchPromises)
        for (const r of rest) {
          items = items.concat(r)
        }
      }

      return items
    },
  })
}

export interface SubmitDataPayload {
  title: string
  url: string
  category: string
  handle?: string
  province_code?: string | null
}

export function useSubmitDataMutation() {
  return useMutation({
    mutationFn: async (payload: SubmitDataPayload) => {
      const res = await fetch('/api/submitted-data', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          title: payload.title,
          url: payload.url,
          category: payload.category,
          handle: payload.handle,
          province_code: payload.province_code ?? null,
        }),
      })
      const json = await res.json().catch(() => ({}))
      if (!res.ok || json?.ok === false) {
        throw new Error(json?.error?.message || 'Failed to submit data')
      }
      return json
    },
  })
}

export interface AuthUser {
  id: string
  email: string
  display_name?: string
  avatar_url?: string | null
  role?: string
}

export function useAuthUserQuery() {
  return useQuery({
    queryKey: ['auth', 'me'],
    queryFn: async (): Promise<AuthUser | null> => {
      try {
        const res = await fetch('/api/auth/me')
        if (!res.ok) return null
        const json = await res.json()
        if (!json.ok || !json.data?.user) return null
        return {
          ...json.data.user,
          role: json.data.profile?.role ?? json.data.user.role,
        } as AuthUser
      } catch {
        return null
      }
    },
    staleTime: 1000 * 60 * 5,
  })
}

export function useAuthConfigQuery() {
  return useQuery({
    queryKey: ['auth', 'config'],
    queryFn: async (): Promise<{ google_oauth_available: boolean; google_client_id: string }> => {
      try {
        const res = await fetch('/api/auth/config')
        const json = await res.json()
        return {
          google_oauth_available: Boolean(json?.data?.google_oauth_available),
          google_client_id: json?.data?.google_client_id ?? '',
        }
      } catch {
        return { google_oauth_available: false, google_client_id: '' }
      }
    },
    staleTime: Infinity,
  })
}

export function useLocalLoginMutation() {
  return useMutation({
    mutationFn: async (payload: { email: string; password?: string }) => {
      const res = await fetch('/api/auth/local/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          email: payload.email,
          password: payload.password ?? '',
        }),
      })
      const json = await res.json()
      if (!res.ok || !json.ok) {
        throw new Error(json?.error?.message || 'Login failed')
      }
      return json.data.user
    },
  })
}

export function useLocalRegisterMutation() {
  return useMutation({
    mutationFn: async (payload: {
      email: string
      password: string
      display_name?: string
      username?: string
    }) => {
      const res = await fetch('/api/auth/local/register', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      })
      const json = await res.json().catch(() => ({}))
      if (!res.ok || !json.ok) {
        throw new Error(json?.error?.message || 'Registration failed')
      }
      return json.data.user
    },
  })
}

export function useLocalLogoutMutation() {
  return useMutation({
    mutationFn: async () => {
      await fetch('/api/auth/local/logout', { method: 'POST' })
    },
  })
}

export interface MySubmission {
  id: number
  title?: string
  description?: string
  source_url?: string
  category?: string
  page_target?: string
  status?: string
  analysis_status?: string
  metadata?: Record<string, unknown>
  province_code?: string | null
  created_at?: string
  updated_at?: string
}

export function useMySubmissionsQuery(enabled?: Ref<boolean>) {
  return useQuery({
    ...(enabled ? { enabled } : {}),
    queryKey: ['submitted-data', 'mine'],
    queryFn: async (): Promise<MySubmission[]> => {
      const res = await fetch('/api/submitted-data/mine?limit=100')
      if (!res.ok) return []
      const json = await res.json().catch(() => null)
      return json?.ok && Array.isArray(json?.data?.items) ? json.data.items : []
    },
    staleTime: 1000 * 30,
  })
}

export interface AdminSubmission extends MySubmission {
  user_id?: string
  submitted_by?: string
}

export function useApprovedSubmissionsQuery() {
  return useQuery({
    queryKey: ['submitted-data', 'public'],
    queryFn: async (): Promise<AdminSubmission[]> => {
      const res = await fetch('/api/submitted-data/public?limit=200')
      if (!res.ok) return []
      const json = await res.json().catch(() => null)
      return json?.ok && Array.isArray(json?.data?.items) ? json.data.items : []
    },
    staleTime: 1000 * 30,
  })
}

export function useAdminSubmissionsQuery(status: Ref<string>, category: Ref<string>, enabled: Ref<boolean>) {
  return useQuery({
    queryKey: computed(() => ['admin', 'submissions', status.value, category.value]),
    enabled,
    queryFn: async (): Promise<AdminSubmission[]> => {
      const params = new URLSearchParams()
      if (status.value && status.value !== 'all') params.set('status', status.value)
      if (category.value && category.value !== 'all') params.set('category', category.value)
      params.set('limit', '200')
      const res = await fetch(`/api/admin/submitted-data?${params.toString()}`)
      if (!res.ok) throw new Error('Failed to load admin submissions')
      const json = await res.json().catch(() => null)
      return json?.ok && Array.isArray(json?.data?.items) ? json.data.items : []
    },
    staleTime: 1000 * 30,
  })
}

export interface AdminSubmissionPatch {
  status?: string
  analysis_status?: string
  analysis_result?: unknown
  province_code?: string | null
}

export function useAdminUpdateSubmissionMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async ({ id, patch }: { id: number; patch: AdminSubmissionPatch }) => {
      const res = await fetch(`/api/admin/submitted-data/${id}`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(patch),
      })
      const json = await res.json().catch(() => ({}))
      if (!res.ok || json?.ok === false) {
        throw new Error(json?.error?.message || 'Failed to update submission')
      }
      return json
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['admin', 'submissions'] })
      queryClient.invalidateQueries({ queryKey: ['submitted-data', 'mine'] })
      queryClient.invalidateQueries({ queryKey: ['submitted-data', 'public'] })
      queryClient.invalidateQueries({ queryKey: ['admin', 'audit-log'] })
    },
  })
}

export interface AdminUser {
  id: string
  email: string
  display_name?: string
  role: string
  created_at?: string
}

export function useAdminUsersQuery(enabled: Ref<boolean>, search: Ref<string>) {
  return useQuery({
    queryKey: computed(() => ['admin', 'users', search.value]),
    enabled,
    queryFn: async (): Promise<AdminUser[]> => {
      const params = new URLSearchParams()
      if (search.value.trim()) params.set('q', search.value.trim())
      params.set('limit', '500')
      const res = await fetch(`/api/admin/users?${params.toString()}`)
      if (!res.ok) throw new Error('Failed to load users')
      const json = await res.json().catch(() => null)
      return json?.ok && Array.isArray(json?.data?.items) ? json.data.items : []
    },
    staleTime: 1000 * 30,
  })
}

export interface AdminAuditEvent {
  id: number
  admin_user_id: string
  admin_email?: string
  action: string
  target_type: string
  target_id?: string
  details?: Record<string, unknown>
  created_at: string
}

export function useAdminAuditLogQuery(enabled: Ref<boolean>) {
  return useQuery({
    queryKey: ['admin', 'audit-log'],
    enabled,
    queryFn: async (): Promise<AdminAuditEvent[]> => {
      const res = await fetch('/api/admin/audit-log?limit=100')
      if (!res.ok) throw new Error('Failed to load audit log')
      const json = await res.json().catch(() => null)
      return json?.ok && Array.isArray(json?.data?.items) ? json.data.items : []
    },
    staleTime: 1000 * 30,
  })
}
