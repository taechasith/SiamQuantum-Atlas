import type { SqlClient } from '../db/client'
import { nowIso } from './http'

export interface IngestOptions {
  youtubeApiKey?: string
  gdeltBaseUrl?: string
}

export interface IngestResult {
  inserted: number
  skipped: number
  youtube: number
  gdelt: number
  errors: string[]
  last_ingest_at: string
}

const COOLDOWN_MS = 5 * 60 * 1000
const LOOKBACK_MS = 2 * 24 * 60 * 60 * 1000
const YOUTUBE_QUERIES = ['quantum Thailand', 'ควอนตัม', 'quantum computing Thailand']
const YOUTUBE_BASE = 'https://www.googleapis.com/youtube/v3'
const GDELT_DEFAULT = 'https://api.gdeltproject.org/api/v2/doc/doc'

interface SourceRow {
  platform: string
  url: string
  title: string | null
  raw_text: string | null
  published_year: number
  view_count: number | null
  like_count: number | null
  comment_count: number | null
  channel_id: string | null
  channel_title: string | null
  source_meta: string | null
}

async function fetchJson(url: string): Promise<any> {
  const res = await fetch(url, { headers: { accept: 'application/json' } })
  if (!res.ok) throw new Error(`HTTP ${res.status} from ${new URL(url).host}`)
  const text = await res.text()
  try {
    return JSON.parse(text)
  } catch {
    throw new Error('Upstream returned a non-JSON response')
  }
}

async function insertSource(sql: SqlClient, row: SourceRow): Promise<boolean> {
  const fetchedAt = nowIso()
  const inserted = await sql<{ id: number }[]>`
    INSERT INTO sources (
      platform, url, title, raw_text, published_year, fetched_at,
      view_count, like_count, comment_count,
      is_quantum_tech, is_thailand_related,
      channel_id, channel_title, source_meta
    )
    VALUES (
      ${row.platform}, ${row.url}, ${row.title}, ${row.raw_text}, ${row.published_year}, ${fetchedAt},
      ${row.view_count}, ${row.like_count}, ${row.comment_count},
      1, 1, ${row.channel_id}, ${row.channel_title}, ${row.source_meta}
    )
    ON CONFLICT(url) DO NOTHING
    RETURNING id
  `
  return inserted.length > 0
}

async function ingestYoutube(sql: SqlClient, apiKey: string, errors: string[]): Promise<{ inserted: number; skipped: number }> {
  let inserted = 0
  let skipped = 0
  const publishedAfter = new Date(Date.now() - LOOKBACK_MS).toISOString()

  for (const query of YOUTUBE_QUERIES) {
    try {
      const params = new URLSearchParams({
        part: 'snippet',
        type: 'video',
        order: 'date',
        regionCode: 'TH',
        relevanceLanguage: 'th',
        maxResults: '15',
        publishedAfter,
        q: query,
        key: apiKey,
      })
      const search = await fetchJson(`${YOUTUBE_BASE}/search?${params.toString()}`)
      const ids: string[] = (search.items ?? [])
        .map((item: any) => item?.id?.videoId)
        .filter((id: unknown): id is string => typeof id === 'string')
      if (!ids.length) continue

      const detailsParams = new URLSearchParams({
        part: 'snippet,statistics',
        id: ids.join(','),
        key: apiKey,
      })
      const details = await fetchJson(`${YOUTUBE_BASE}/videos?${detailsParams.toString()}`)

      for (const item of details.items ?? []) {
        const snippet = item.snippet ?? {}
        const stats = item.statistics ?? {}
        if (!item.id) continue
        const row: SourceRow = {
          platform: 'youtube',
          url: `https://www.youtube.com/watch?v=${item.id}`,
          title: snippet.title ?? null,
          raw_text: snippet.description ?? null,
          published_year: new Date(snippet.publishedAt ?? Date.now()).getFullYear(),
          view_count: Number(stats.viewCount ?? 0) || null,
          like_count: Number(stats.likeCount ?? 0) || null,
          comment_count: Number(stats.commentCount ?? 0) || null,
          channel_id: snippet.channelId ?? null,
          channel_title: snippet.channelTitle ?? null,
          source_meta: JSON.stringify({ query, ingest: 'manual' }),
        }
        if (await insertSource(sql, row)) inserted += 1
        else skipped += 1
      }
    } catch (error) {
      errors.push(`youtube: ${error instanceof Error ? error.message : 'unknown error'}`)
    }
  }

  return { inserted, skipped }
}

async function ingestGdelt(sql: SqlClient, baseUrl: string, errors: string[]): Promise<{ inserted: number; skipped: number }> {
  let inserted = 0
  let skipped = 0
  try {
    const params = new URLSearchParams({
      query: 'quantum sourcecountry:TH',
      mode: 'ArtList',
      maxrecords: '50',
      format: 'json',
      timespan: '2days',
    })
    const payload = await fetchJson(`${baseUrl}?${params.toString()}`)
    for (const article of payload.articles ?? []) {
      if (!article?.url) continue
      const year = Number.parseInt(String(article.seendate ?? '').slice(0, 4), 10)
      const row: SourceRow = {
        platform: 'gdelt',
        url: String(article.url),
        title: article.title ?? null,
        raw_text: [article.domain, article.language].filter(Boolean).join(' · ') || null,
        published_year: Number.isFinite(year) ? year : new Date().getFullYear(),
        view_count: null,
        like_count: null,
        comment_count: null,
        channel_id: null,
        channel_title: article.domain ?? null,
        source_meta: JSON.stringify({ ingest: 'manual' }),
      }
      if (await insertSource(sql, row)) inserted += 1
      else skipped += 1
    }
  } catch (error) {
    errors.push(`gdelt: ${error instanceof Error ? error.message : 'unknown error'}`)
  }
  return { inserted, skipped }
}

export async function manualIngest(sql: SqlClient, options: IngestOptions = {}): Promise<IngestResult> {
  const startedAt = Date.now()
  const started = nowIso()

  const [cooldown] = await sql<{ value: string }[]>`
    SELECT value FROM pipeline_meta WHERE key = 'last_manual_ingest_at' LIMIT 1
  `
  if (cooldown) {
    const elapsed = startedAt - Date.parse(cooldown.value)
    if (Number.isFinite(elapsed) && elapsed < COOLDOWN_MS) {
      const retryAfter = Math.ceil((COOLDOWN_MS - elapsed) / 1000)
      throw new Error(`cooldown:${retryAfter}`)
    }
  }

  const errors: string[] = []
  let youtube = 0
  let gdelt = 0
  let skipped = 0

  if (options.youtubeApiKey) {
    const result = await ingestYoutube(sql, options.youtubeApiKey, errors)
    youtube = result.inserted
    skipped += result.skipped
  } else {
    errors.push('youtube: YOUTUBE_API_KEY is not configured')
  }

  const result = await ingestGdelt(sql, options.gdeltBaseUrl ?? GDELT_DEFAULT, errors)
  gdelt = result.inserted
  skipped += result.skipped

  const finished = nowIso()
  const duration = (Date.now() - startedAt) / 1000
  const status = errors.length && !youtube && !gdelt ? 'failed' : 'success'
  await sql`
    INSERT INTO pipeline_runs (flow_name, task_name, status, started_at, finished_at, duration_s, error_text)
    VALUES ('ingest', 'manual', ${status}, ${started}, ${finished}, ${duration}, ${errors.length ? errors.join('; ') : null})
  `
  await sql`
    INSERT INTO pipeline_meta (key, value, updated_at) VALUES ('last_ingest_at', ${finished}, ${finished})
    ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
  `
  await sql`
    INSERT INTO pipeline_meta (key, value, updated_at) VALUES ('last_manual_ingest_at', ${finished}, ${finished})
    ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
  `

  return {
    inserted: youtube + gdelt,
    skipped,
    youtube,
    gdelt,
    errors,
    last_ingest_at: finished,
  }
}
