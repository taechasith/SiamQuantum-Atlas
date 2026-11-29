import { app } from '../../server/src/app'
import { createSql } from '../../server/src/db/client'
import { manualIngest, type IngestResult } from '../../server/src/lib/ingest'

interface D1Result {
  results?: Record<string, unknown>[]
}

interface D1Statement {
  bind(...values: unknown[]): D1Statement
  all<T = Record<string, unknown>>(): Promise<D1Result & { results?: T[] }>
}

interface D1Database {
  prepare(query: string): D1Statement
}

interface AssetsFetcher {
  fetch(request: Request): Promise<Response>
}

interface ExecutionContextLike {
  waitUntil(promise: Promise<unknown>): void
  passThroughOnException?(): void
}

export interface Env {
  DB: D1Database
  ASSETS: AssetsFetcher
  STORAGE?: unknown
  YOUTUBE_API_KEY?: string
  OPENCODE_API_KEY?: string
  GDELT_BASE_URL?: string
  OPENCODE_BASE_URL?: string
  OPENCODE_MODEL?: string
  INGEST_SECRET?: string
  GOOGLE_CLIENT_ID?: string
  SESSION_COOKIE_SECURE?: string
  NODE_ENV?: string
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json; charset=utf-8' },
  })
}

function createD1Sql(db: D1Database) {
  return createSql(async (query, params) => {
    const statement = db.prepare(query).bind(...params)
    const result = await statement.all()
    return result.results ?? []
  })
}

async function runIngest(env: Env, taskName: 'manual' | 'cron'): Promise<IngestResult> {
  const sql = createD1Sql(env.DB)
  return manualIngest(sql, {
    youtubeApiKey: env.YOUTUBE_API_KEY,
    gdeltBaseUrl: env.GDELT_BASE_URL,
    opencodeApiKey: env.OPENCODE_API_KEY,
    opencodeBaseUrl: env.OPENCODE_BASE_URL,
    opencodeModel: env.OPENCODE_MODEL,
    taskName,
  })
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContextLike): Promise<Response> {
    const url = new URL(request.url)
    if (url.pathname.startsWith('/api') || url.pathname === '/healthz') {
      return app.fetch(request, env as never, ctx as never)
    }

    if (url.pathname === '/__ingest/run' && request.method === 'POST') {
      const auth = request.headers.get('authorization') ?? ''
      if (!env.INGEST_SECRET || auth !== `Bearer ${env.INGEST_SECRET}`) {
        return json({ ok: false, error: 'unauthorized' }, 401)
      }
      try {
        const result = await runIngest(env, 'manual')
        return json({ ok: true, data: result })
      } catch (error) {
        const message = error instanceof Error ? error.message : 'ingest failed'
        return json({ ok: false, error: message }, 500)
      }
    }

    const asset = await env.ASSETS.fetch(request)
    if (asset.status !== 404) return asset

    const indexUrl = new URL('/index.html', url)
    return env.ASSETS.fetch(new Request(indexUrl, request))
  },

  async scheduled(_controller: unknown, env: Env, ctx: ExecutionContextLike): Promise<void> {
    ctx.waitUntil(
      runIngest(env, 'cron')
        .then((result) => {
          console.log('ingest:cron', JSON.stringify(result))
        })
        .catch((error) => {
          console.error('ingest:cron:failed', error instanceof Error ? error.message : error)
        })
    )
  },
}
