import { Hono } from 'hono'
import { getSql, type AppEnv } from '../db/client'
import { requireAdmin } from '../lib/auth'
import { fail, ok } from '../lib/http'
import { manualIngest } from '../lib/ingest'

export const systemRoutes = new Hono<AppEnv>()

systemRoutes.get('/healthz', async (c) => {
  const sql = getSql(c)
  await sql`SELECT 1`
  return ok(c, { status: 'ok', runtime: 'bun', service: 'hono' })
})

systemRoutes.get('/pipeline/live', async (c) => {
  const sql = getSql(c)
  const limit = Math.min(20, Math.max(3, Number.parseInt(c.req.query('limit') ?? '8', 10) || 8))
  const rows = await sql`
    SELECT s.id, s.platform, s.url, s.title, s.published_year, s.fetched_at,
           CASE WHEN g.source_id IS NULL THEN 0 ELSE 1 END AS has_geo,
           CASE WHEN e.source_id IS NULL THEN 0 ELSE 1 END AS has_entity,
           (SELECT CAST(COUNT(*) AS INTEGER) FROM triplets t WHERE t.source_id = s.id) AS triplet_count,
           na.status AS nlp_status
    FROM sources s
    LEFT JOIN geo g ON g.source_id = s.id
    LEFT JOIN entities e ON e.source_id = s.id
    LEFT JOIN nlp_abstentions na ON na.source_id = s.id
    WHERE s.is_quantum_tech = 1 AND s.is_thailand_related = 1
    ORDER BY s.fetched_at DESC, s.id DESC
    LIMIT ${limit}
  `
  const [lastIngest] = await sql<{ updated_at: string | null }[]>`
    SELECT updated_at FROM pipeline_meta WHERE key = 'last_ingest_at' LIMIT 1
  `
  return ok(c, { items: rows, last_ingest_at: lastIngest?.updated_at ?? null })
})

systemRoutes.post('/pipeline/ingest', async (c) => {
  const admin = await requireAdmin(c)
  if (admin instanceof Response) return admin
  const sql = getSql(c)
  try {
    const result = await manualIngest(sql, {
      youtubeApiKey: c.env?.YOUTUBE_API_KEY ?? process.env.YOUTUBE_API_KEY,
      gdeltBaseUrl: c.env?.GDELT_BASE_URL ?? process.env.GDELT_BASE_URL,
      opencodeApiKey: c.env?.OPENCODE_API_KEY ?? process.env.OPENCODE_API_KEY,
      opencodeBaseUrl: c.env?.OPENCODE_BASE_URL ?? process.env.OPENCODE_BASE_URL,
      opencodeModel: c.env?.OPENCODE_MODEL ?? process.env.OPENCODE_MODEL,
    })
    return ok(c, result)
  } catch (error) {
    const message = error instanceof Error ? error.message : 'Ingest failed'
    if (message.startsWith('cooldown:')) {
      const retryAfter = Number.parseInt(message.split(':')[1] ?? '', 10) || 300
      return fail(c, 429, 'ingest_cooldown', `Try again in ${retryAfter} seconds.`, { retry_after: retryAfter })
    }
    return fail(c, 500, 'ingest_failed', message)
  }
})

systemRoutes.post('/admin/seed-corpus', async (c) => {
  const admin = await requireAdmin(c)
  if (admin instanceof Response) return admin
  const db = (c.env as { DB?: { prepare: (q: string) => { bind: (...v: unknown[]) => unknown }; batch?: (s: unknown[]) => Promise<unknown> } })?.DB
  const assets = (c.env as { ASSETS?: { fetch: (r: Request) => Promise<Response> } })?.ASSETS
  if (!db || typeof db.batch !== 'function' || !assets) {
    return fail(c, 503, 'seed_unavailable', 'Corpus seeding requires the Cloudflare runtime with D1 and assets.')
  }
  const assetUrl = new URL('/seed/corpus.ndjson', c.req.url)
  const res = await assets.fetch(new Request(String(assetUrl)))
  if (!res.ok) return fail(c, 404, 'seed_missing', 'Seed file not found.')
  const text = await res.text()

  const allowed = new Set(['sources', 'geo', 'entities', 'triplets', 'nlp_abstentions'])
  const columnsByTable = new Map<string, string[]>()
  const counts: Record<string, number> = {}
  const statements: unknown[] = []

  for (const line of text.split('\n')) {
    if (!line.trim()) continue
    let parsed: { table?: string; columns?: unknown; values?: unknown }
    try {
      parsed = JSON.parse(line)
    } catch {
      continue
    }
    const table = parsed.table
    if (!table || !allowed.has(table)) continue
    if (Array.isArray(parsed.columns)) {
      const columns = parsed.columns.filter((col): col is string => typeof col === 'string' && /^[a-z_]+$/i.test(col))
      columnsByTable.set(table, columns)
      continue
    }
    if (!Array.isArray(parsed.values)) continue
    const columns = columnsByTable.get(table)
    if (!columns?.length) continue
    const placeholders = columns.map(() => '?').join(',')
    statements.push(db.prepare(`INSERT OR REPLACE INTO ${table} (${columns.join(',')}) VALUES (${placeholders})`).bind(...parsed.values))
    counts[table] = (counts[table] ?? 0) + 1
  }

  for (let index = 0; index < statements.length; index += 100) {
    await db.batch(statements.slice(index, index + 100))
  }

  return ok(c, { imported: statements.length, tables: counts })
})
