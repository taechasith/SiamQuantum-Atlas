import type { SqlClient } from '../db/client'
import { nowIso } from './http'

export interface IngestOptions {
  youtubeApiKey?: string
  gdeltBaseUrl?: string
  opencodeApiKey?: string
  opencodeBaseUrl?: string
  opencodeModel?: string
  taskName?: 'manual' | 'cron'
}

export interface IngestResult {
  inserted: number
  skipped: number
  filtered: number
  fetched: number
  youtube: number
  gdelt: number
  web: number
  errors: string[]
  last_ingest_at: string
}

const COOLDOWN_MS = 5 * 60 * 1000
const LOOKBACK_MS = 7 * 24 * 60 * 60 * 1000
const YOUTUBE_QUERIES = [
  'quantum Thailand',
  'ควอนตัม',
  'quantum computing Thailand',
  'quantum computer',
  'เทคโนโลยีควอนตัม',
]
const NEWS_QUERIES = ['ควอนตัม']
const NEWS_BASE = 'https://news.google.com/rss/search'
const RSS_FEEDS: Array<[string, string]> = [
  ['Techsauce', 'https://techsauce.co/feed'],
  ['Blognone', 'https://www.blognone.com/atom.xml'],
  ['Matichon', 'https://www.matichon.co.th/feed'],
  ['Thairath', 'https://www.thairath.co.th/rss/news'],
  ['Prachachat', 'https://www.prachachat.net/feed'],
  ['BrandInside', 'https://brandinside.asia/feed/'],
]
const BING_BASE = 'https://www.bing.com/news/search'
const BING_QUERIES = ['ควอนตัม', 'quantum Thailand']
const QUANTUM_KEYWORDS = /(quantum|ควอนตัม|qubit|คิวบิต|post-quantum)/i
const YOUTUBE_BASE = 'https://www.googleapis.com/youtube/v3'
const GDELT_DEFAULT = 'https://api.gdeltproject.org/api/v2/doc/doc'
const OPENCODE_BASE_DEFAULT = 'https://opencode.ai/inference/openai/v1'
const OPENCODE_MODEL_DEFAULT = 'deepseek-v4.1-flash'
const AI_BATCH_SIZE = 20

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

interface Classification {
  quantum: number
  thai: number
  domain: string | null
  confidence: number | null
}

const DOMAIN_IDS = [
  'quantum_computing',
  'quantum_sensing',
  'quantum_communication',
  'quantum_materials',
  'quantum_education',
  'quantum_policy_industry',
  'quantum_fundamentals',
  'quantum_information',
  'not_applicable',
]

const DOMAIN_PATTERNS: Array<[string, RegExp]> = [
  ['quantum_communication', /(quantum communicat|qkd|cryptograph|encrypt|post-quantum|เข้ารหัส|สื่อสารควอนตัม)/i],
  ['quantum_sensing', /(quantum sens|sensor|radar|magnetomet|atomic clock|ตรวจจับ|เซนเซอร์)/i],
  ['quantum_materials', /(material|hardware|chip|semiconductor|superconduct|วัสดุ|ชิป|ฮาร์ดแวร์)/i],
  ['quantum_education', /(education|course|tutorial|class|เรียน|การศึกษา|สอน|บรรยาย)/i],
  ['quantum_policy_industry', /(policy|government|industry|investment|startup|นโยบาย|ลงทุน|อุตสาหกรรม|รัฐบาล|บริษัท)/i],
  ['quantum_computing', /(quantum comput|qubit|quantum algorithm|คอมพิวเตอร์ควอนตัม|คิวบิต|ซูเปอร์คอมพิวเตอร|jiuzhang|sycamore)/i],
  ['quantum_fundamentals', /(physics|mechanics|entangle|theory|ฟิสิกส์|กลศาสตร์|ทฤษฎี|อนุภาค)/i],
]

function heuristicClassification(row: SourceRow): Classification {
  const text = `${row.title ?? ''} ${row.raw_text ?? ''}`
  let domain = 'quantum_information'
  for (const [id, pattern] of DOMAIN_PATTERNS) {
    if (pattern.test(text)) {
      domain = id
      break
    }
  }
  return { quantum: 1, thai: 1, domain, confidence: 0.7 }
}

async function fetchJson(url: string): Promise<any> {
  const res = await fetch(url, {
    headers: { accept: 'application/json' },
    signal: AbortSignal.timeout(25_000),
  })
  const text = await res.text()
  if (!res.ok) throw new Error(`HTTP ${res.status} from ${new URL(url).host}`)
  try {
    return JSON.parse(text)
  } catch {
    const hint = text.trim().slice(0, 120)
    throw new Error(hint ? `Non-JSON response: ${hint}` : 'Empty response from upstream')
  }
}

async function fetchText(url: string): Promise<string> {
  const res = await fetch(url, {
    headers: { accept: 'application/rss+xml, application/xml, text/xml' },
    signal: AbortSignal.timeout(20_000),
  })
  if (!res.ok) throw new Error(`HTTP ${res.status} from ${new URL(url).host}`)
  return res.text()
}

function decodeEntities(value: string): string {
  return value
    .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, '$1')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;|&apos;/g, "'")
    .replace(/&nbsp;/g, ' ')
}

function extractTag(block: string, tag: string): string | null {
  const match = block.match(new RegExp(`<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)</${tag}>`, 'i'))
  return match && match[1] ? decodeEntities(match[1]).trim() : null
}

function extractLink(block: string): string | null {
  const text = extractTag(block, 'link')
  if (text) return text
  const href = block.match(/<link[^>]*href="([^"]+)"/i)
  return href ? decodeEntities(href[1]!).trim() : null
}

function stripHtml(value: string): string {
  return value
    .replace(/<[^>]+>/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
}

function extractJsonArray(content: string): unknown[] | null {
  const match = content.match(/\[[\s\S]*\]/)
  if (!match) return null
  try {
    const parsed = JSON.parse(match[0])
    return Array.isArray(parsed) ? parsed : null
  } catch {
    return null
  }
}

async function classifyBatch(
  rows: SourceRow[],
  offset: number,
  options: IngestOptions
): Promise<Map<number, Classification>> {
  const map = new Map<number, Classification>()
  const baseUrl = (options.opencodeBaseUrl ?? OPENCODE_BASE_DEFAULT).replace(/\/+$/, '')
  const model = options.opencodeModel ?? OPENCODE_MODEL_DEFAULT

  const items = rows.map((row, index) => ({
    i: offset + index,
    title: row.title ?? '',
    source: row.channel_title ?? row.platform,
    text: (row.raw_text ?? '').slice(0, 300),
  }))

  const response = await fetch(`${baseUrl}/chat/completions`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${options.opencodeApiKey}`,
      'content-type': 'application/json',
    },
    signal: AbortSignal.timeout(45_000),
    body: JSON.stringify({
      model,
      temperature: 0,
      messages: [
        {
          role: 'system',
          content:
            'You classify items for a Thai quantum-technology research corpus. For each item decide: ' +
            'quantum = 1 if the content is about quantum technology, quantum science, quantum computing, quantum sensing, quantum communications, quantum materials or quantum policy/education, else 0. ' +
            'thai = 1 if the content relates to Thailand, Thai organizations/institutions, Thai language, or the Thai quantum ecosystem, else 0. ' +
            'domain = one of "quantum_computing", "quantum_sensing", "quantum_communication", "quantum_materials", "quantum_education", "quantum_policy_industry", "quantum_fundamentals", "quantum_information", "not_applicable". ' +
            'confidence = 0 to 1. Respond ONLY with a JSON array like [{"i":0,"quantum":1,"thai":1,"domain":"Quantum Computing","confidence":0.9}]. No markdown, no explanation.',
        },
        { role: 'user', content: JSON.stringify(items) },
      ],
    }),
  })

  const text = await response.text()
  if (!response.ok) throw new Error(`HTTP ${response.status} from ${new URL(baseUrl).host}`)

  let content = ''
  try {
    const payload = JSON.parse(text)
    content = payload?.choices?.[0]?.message?.content ?? ''
  } catch {
    throw new Error('AI gateway returned a non-JSON response')
  }

  const parsed = extractJsonArray(content)
  if (!parsed) throw new Error('AI response did not contain a JSON array')

  for (const entry of parsed) {
    if (!entry || typeof entry !== 'object') continue
    const item = entry as Record<string, unknown>
    const index = Number(item.i)
    if (!Number.isFinite(index)) continue
    const domain = typeof item.domain === 'string' ? item.domain : null
    map.set(index, {
      quantum: item.quantum === 0 || item.quantum === false ? 0 : 1,
      thai: item.thai === 0 || item.thai === false ? 0 : 1,
      domain,
      confidence: Number.isFinite(Number(item.confidence)) ? Number(item.confidence) : null,
    })
  }

  return map
}

async function classifyRows(
  rows: SourceRow[],
  options: IngestOptions,
  errors: string[]
): Promise<Map<number, Classification>> {
  const map = new Map<number, Classification>()
  if (!rows.length) return map
  if (!options.opencodeApiKey) {
    errors.push('ai: OPENCODE_API_KEY is not configured, using heuristic categorization')
    rows.forEach((row, index) => map.set(index, heuristicClassification(row)))
    return map
  }
  for (let offset = 0; offset < rows.length; offset += AI_BATCH_SIZE) {
    const batch = rows.slice(offset, offset + AI_BATCH_SIZE)
    try {
      const result = await classifyBatch(batch, offset, options)
      for (const [key, value] of result) map.set(key, value)
    } catch (error) {
      const message = error instanceof Error ? error.message : 'unknown error'
      errors.push(`ai: batch ${offset / AI_BATCH_SIZE + 1} failed (${message})`)
      if (/Insufficient balance|HTTP 40[12]|FreeUsageLimit/i.test(message)) break
    }
  }
  for (let index = 0; index < rows.length; index += 1) {
    const classification = map.get(index)
    if (!classification) {
      map.set(index, heuristicClassification(rows[index]!))
      continue
    }
    if (!classification.domain || !DOMAIN_IDS.includes(classification.domain)) {
      map.set(index, { ...classification, domain: heuristicClassification(rows[index]!).domain })
    }
  }
  return map
}

async function insertSource(sql: SqlClient, row: SourceRow, classification?: Classification): Promise<boolean> {
  const fetchedAt = nowIso()
  const quantum = classification?.quantum ?? 1
  const thai = classification?.thai ?? 1
  const rejected = classification && (quantum === 0 || thai === 0)
  const inserted = await sql<{ id: number }[]>`
    INSERT INTO sources (
      platform, url, title, raw_text, published_year, fetched_at,
      view_count, like_count, comment_count,
      is_quantum_tech, is_thailand_related, quantum_domain,
      relevance_confidence, relevance_checked_at, rejection_reason,
      channel_id, channel_title, source_meta
    )
    VALUES (
      ${row.platform}, ${row.url}, ${row.title}, ${row.raw_text}, ${row.published_year}, ${fetchedAt},
      ${row.view_count}, ${row.like_count}, ${row.comment_count},
      ${quantum}, ${thai}, ${classification?.domain ?? null},
      ${classification?.confidence ?? null}, ${classification ? fetchedAt : null},
      ${rejected ? 'ai_relevance_filter' : null},
      ${row.channel_id}, ${row.channel_title}, ${row.source_meta}
    )
    ON CONFLICT(url) DO NOTHING
    RETURNING id
  `
  return inserted.length > 0
}

async function ingestYoutube(sql: SqlClient, apiKey: string, errors: string[]): Promise<SourceRow[]> {
  const rows: SourceRow[] = []
  const publishedAfter = new Date(Date.now() - LOOKBACK_MS).toISOString()

  for (const query of YOUTUBE_QUERIES) {
    try {
      const params = new URLSearchParams({
        part: 'snippet',
        type: 'video',
        order: 'date',
        regionCode: 'TH',
        relevanceLanguage: 'th',
        maxResults: '25',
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
        rows.push({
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
        })
      }
    } catch (error) {
      errors.push(`youtube: ${error instanceof Error ? error.message : 'unknown error'}`)
    }
  }

  return rows
}

async function fetchGdeltWithRetry(url: string): Promise<any> {
  let lastError: unknown
  for (let attempt = 0; attempt < 3; attempt += 1) {
    try {
      return await fetchJson(url)
    } catch (error) {
      lastError = error
      const message = error instanceof Error ? error.message : ''
      if (!message.includes('HTTP 429') || attempt === 2) throw error
      await new Promise((resolve) => setTimeout(resolve, 5000 * (attempt + 1)))
    }
  }
  throw lastError instanceof Error ? lastError : new Error('GDELT request failed')
}

async function ingestGdelt(baseUrl: string, errors: string[]): Promise<SourceRow[]> {
  const rows: SourceRow[] = []
  try {
    const params = new URLSearchParams({
      query: 'quantum sourcecountry:TH',
      mode: 'ArtList',
      maxrecords: '100',
      format: 'json',
      timespan: '7days',
    })
    const payload = await fetchGdeltWithRetry(`${baseUrl}?${params.toString()}`)
    for (const article of payload.articles ?? []) {
      if (!article?.url) continue
      const year = Number.parseInt(String(article.seendate ?? '').slice(0, 4), 10)
      rows.push({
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
      })
    }
  } catch (error) {
    errors.push(`gdelt: ${error instanceof Error ? error.message : 'unknown error'}`)
  }
  return rows
}

async function ingestRssFeeds(errors: string[]): Promise<SourceRow[]> {
  const rows: SourceRow[] = []
  const seen = new Set<string>()
  for (const [name, feedUrl] of RSS_FEEDS) {
    try {
      const xml = await fetchText(feedUrl)
      const blocks = xml.match(/<(?:item|entry)>[\s\S]*?<\/(?:item|entry)>/g) ?? []
      for (const block of blocks.slice(0, 50)) {
        const title = extractTag(block, 'title')
        const link = extractLink(block)
        if (!title || !link || seen.has(link)) continue
        const description = stripHtml(
          extractTag(block, 'description') ?? extractTag(block, 'summary') ?? ''
        )
        if (!QUANTUM_KEYWORDS.test(`${title} ${description}`)) continue
        seen.add(link)
        const dateStr =
          extractTag(block, 'pubDate') ??
          extractTag(block, 'published') ??
          extractTag(block, 'updated')
        const published = new Date(dateStr ?? '')
        rows.push({
          platform: 'web',
          url: link,
          title,
          raw_text: description.slice(0, 500) || null,
          published_year: Number.isNaN(published.getTime())
            ? new Date().getFullYear()
            : published.getFullYear(),
          view_count: null,
          like_count: null,
          comment_count: null,
          channel_id: null,
          channel_title: name,
          source_meta: JSON.stringify({ ingest: 'manual', via: 'rss' }),
        })
      }
    } catch (error) {
      errors.push(`rss ${name}: ${error instanceof Error ? error.message : 'unknown error'}`)
    }
  }
  return rows
}

async function ingestBingNews(errors: string[]): Promise<SourceRow[]> {
  const rows: SourceRow[] = []
  const seen = new Set<string>()
  for (const query of BING_QUERIES) {
    try {
      const url = `${BING_BASE}?q=${encodeURIComponent(query)}&format=rss`
      const xml = await fetchText(url)
      const blocks = xml.match(/<item>[\s\S]*?<\/item>/g) ?? []
      for (const block of blocks.slice(0, 30)) {
        const title = extractTag(block, 'title')
        const link = extractTag(block, 'link')
        if (!title || !link || seen.has(link)) continue
        const description = stripHtml(extractTag(block, 'description') ?? '')
        if (!QUANTUM_KEYWORDS.test(`${title} ${description}`)) continue
        seen.add(link)
        const published = new Date(extractTag(block, 'pubDate') ?? '')
        rows.push({
          platform: 'web',
          url: link,
          title,
          raw_text: description.slice(0, 500) || null,
          published_year: Number.isNaN(published.getTime())
            ? new Date().getFullYear()
            : published.getFullYear(),
          view_count: null,
          like_count: null,
          comment_count: null,
          channel_id: null,
          channel_title: extractTag(block, 'source') ?? 'Bing News',
          source_meta: JSON.stringify({ query, ingest: 'manual', via: 'bing-news' }),
        })
      }
      await new Promise((resolve) => setTimeout(resolve, 1000))
    } catch (error) {
      errors.push(`bing: ${error instanceof Error ? error.message : 'unknown error'}`)
    }
  }
  return rows
}

async function ingestGoogleNews(errors: string[]): Promise<SourceRow[]> {
  const rows: SourceRow[] = []
  const seen = new Set<string>()
  for (const query of NEWS_QUERIES) {
    try {
      const url = `${NEWS_BASE}?q=${encodeURIComponent(query)}&hl=th&gl=TH&ceid=TH:th`
      let xml = ''
      let newsError: unknown
      for (let attempt = 0; attempt < 2; attempt += 1) {
        try {
          xml = await fetchText(url)
          newsError = undefined
          break
        } catch (error) {
          newsError = error
          if (attempt === 0) await new Promise((resolve) => setTimeout(resolve, 3000))
        }
      }
      if (newsError) throw newsError
      const items = (xml.match(/<item>[\s\S]*?<\/item>/g) ?? []).slice(0, 30)
      for (const item of items) {
        const link = extractTag(item, 'link')
        if (!link || seen.has(link)) continue
        seen.add(link)
        const title = extractTag(item, 'title')
        const source = extractTag(item, 'source')
        const published = new Date(extractTag(item, 'pubDate') ?? '')
        rows.push({
          platform: 'web',
          url: link,
          title: title ?? null,
          raw_text: source ?? null,
          published_year: Number.isNaN(published.getTime())
            ? new Date().getFullYear()
            : published.getFullYear(),
          view_count: null,
          like_count: null,
          comment_count: null,
          channel_id: null,
          channel_title: source ?? 'Google News',
          source_meta: JSON.stringify({ query, ingest: 'manual', via: 'google-news' }),
        })
      }
      await new Promise((resolve) => setTimeout(resolve, 1000))
    } catch (error) {
      errors.push(`news: ${error instanceof Error ? error.message : 'unknown error'}`)
    }
  }
  return rows
}

async function backfillDomains(sql: SqlClient): Promise<number> {
  await sql`UPDATE sources SET relevance_confidence = 0.7 WHERE relevance_confidence = 0.35`
  const rows = await sql<{ id: number; title: string | null; raw_text: string | null }[]>`
    SELECT id, title, raw_text FROM sources
    WHERE quantum_domain IS NULL AND is_quantum_tech = 1 AND is_thailand_related = 1
    LIMIT 500
  `
  const checkedAt = nowIso()
  let updated = 0
  for (const row of rows) {
    const domain = heuristicClassification({
      platform: '',
      url: '',
      title: row.title,
      raw_text: row.raw_text,
      published_year: 0,
      view_count: null,
      like_count: null,
      comment_count: null,
      channel_id: null,
      channel_title: null,
      source_meta: null,
    }).domain
    await sql`
      UPDATE sources
      SET quantum_domain = ${domain},
          relevance_confidence = COALESCE(relevance_confidence, 0.7),
          relevance_checked_at = COALESCE(relevance_checked_at, ${checkedAt})
      WHERE id = ${row.id}
    `
    updated += 1
  }
  return updated
}

export async function manualIngest(sql: SqlClient, options: IngestOptions = {}): Promise<IngestResult> {
  const startedAt = Date.now()
  const started = nowIso()
  const taskName = options.taskName ?? 'manual'

  if (taskName === 'manual') {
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
  }

  const errors: string[] = []
  const youtubeRows = options.youtubeApiKey
    ? await ingestYoutube(sql, options.youtubeApiKey, errors)
    : []
  if (!options.youtubeApiKey) errors.push('youtube: YOUTUBE_API_KEY is not configured')

  const gdeltRows = await ingestGdelt(
    options.gdeltBaseUrl ?? GDELT_DEFAULT,
    errors
  )
  const newsRows = await ingestGoogleNews(errors)
  const bingRows = await ingestBingNews(errors)
  const feedRows = await ingestRssFeeds(errors)

  const uniqueByUrl = new Map<string, SourceRow>()
  for (const row of [...youtubeRows, ...gdeltRows, ...newsRows, ...bingRows, ...feedRows]) {
    if (!uniqueByUrl.has(row.url)) uniqueByUrl.set(row.url, row)
  }

  const allUrls = [...uniqueByUrl.keys()]
  const existingUrls = new Set<string>()
  for (let index = 0; index < allUrls.length; index += 100) {
    const chunk = allUrls.slice(index, index + 100)
    const placeholders = chunk.map(() => '?').join(',')
    const found = await sql.unsafe<{ url: string }[]>(
      `SELECT url FROM sources WHERE url IN (${placeholders})`,
      chunk
    )
    for (const row of found) existingUrls.add(row.url)
  }

  const candidates = [...uniqueByUrl.values()].filter((row) => !existingUrls.has(row.url))
  const classifications = await classifyRows(candidates, options, errors)

  let inserted = 0
  let skipped = existingUrls.size
  let filtered = 0
  let youtube = 0
  let gdelt = 0
  let web = 0

  for (let index = 0; index < candidates.length; index += 1) {
    const row = candidates[index]!
    const classification = classifications.get(index)
    if (classification && (classification.quantum === 0 || classification.thai === 0)) {
      filtered += 1
    }
    if (await insertSource(sql, row, classification)) {
      inserted += 1
      if (row.platform === 'youtube') youtube += 1
      else if (row.platform === 'gdelt') gdelt += 1
      else web += 1
    } else {
      skipped += 1
    }
  }

  const finished = nowIso()
  await backfillDomains(sql)
  const duration = (Date.now() - startedAt) / 1000
  const status = errors.length && !inserted ? 'failed' : 'success'
  await sql`
    INSERT INTO pipeline_runs (flow_name, task_name, status, started_at, finished_at, duration_s, error_text)
    VALUES ('ingest', ${taskName}, ${status}, ${started}, ${finished}, ${duration}, ${errors.length ? errors.join('; ') : null})
  `
  await sql`
    INSERT INTO pipeline_meta (key, value, updated_at) VALUES ('last_ingest_at', ${finished}, ${finished})
    ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
  `
  if (taskName === 'manual') {
    await sql`
      INSERT INTO pipeline_meta (key, value, updated_at) VALUES ('last_manual_ingest_at', ${finished}, ${finished})
      ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
    `
  }

  return {
    inserted,
    skipped,
    filtered,
    fetched: uniqueByUrl.size,
    youtube,
    gdelt,
    web,
    errors,
    last_ingest_at: finished,
  }
}
