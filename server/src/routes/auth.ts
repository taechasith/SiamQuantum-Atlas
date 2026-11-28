import { Hono } from 'hono'
import { z } from 'zod'
import { getSql, type AppEnv } from '../db/client'
import {
  clearSessionCookie,
  createSession,
  currentUser,
  hashPassword,
  newSalt,
  newUserId,
  profilePayload,
  requireUser,
  setSessionCookie,
  verifyPassword,
  type LocalUser,
} from '../lib/auth'
import { fail, nowIso, ok } from '../lib/http'

export const authRoutes = new Hono<AppEnv>()

const credentialsSchema = z.object({
  email: z.string().trim().email(),
  password: z.string().min(6),
})

const avatarUrlSchema = z
  .string()
  .trim()
  .max(400_000)
  .refine(
    (value) =>
      value === '' ||
      /^https?:\/\//i.test(value) ||
      /^\/api\/avatar\/[a-f0-9]{32}\/[A-Za-z0-9._-]+$/i.test(value) ||
      /^data:image\/(?:png|jpe?g|webp);base64,/i.test(value),
    'Avatar must be an HTTP(S) URL, a local avatar URL, or a PNG/JPEG/WebP data URL.'
  )

const profilePatchSchema = z.object({
  display_name: z.string().trim().max(160).optional().nullable(),
  bio: z.string().trim().max(1000).optional().nullable(),
  website_url: z.string().trim().max(500).optional().nullable(),
  avatar_url: avatarUrlSchema.optional().nullable(),
  organization: z.string().trim().max(200).optional().nullable(),
  focus: z.string().trim().max(200).optional().nullable(),
  citation: z.string().trim().max(300).optional().nullable(),
})

function userResponse(user: LocalUser) {
  return {
    user: {
      id: user.id,
      email: user.email,
      created_at: user.created_at,
      display_name: user.display_name,
      avatar_url: user.avatar_url,
      user_metadata: {},
    },
    profile: profilePayload(user),
  }
}

authRoutes.get('/auth/config', (c) => {
  const googleClientId = c.env?.GOOGLE_CLIENT_ID ?? process.env.GOOGLE_CLIENT_ID ?? ''
  return ok(c, {
    enabled: Boolean(googleClientId),
    auth_mode: 'local',
    local_mode: true,
    google_oauth_available: Boolean(googleClientId),
    google_client_id: googleClientId,
    supabase_url: '',
    supabase_publishable_key: '',
  })
})

const googleAuthSchema = z.object({
  credential: z.string().min(20),
})

authRoutes.post('/auth/google', async (c) => {
  const sql = getSql(c)
  const clientId = c.env?.GOOGLE_CLIENT_ID ?? process.env.GOOGLE_CLIENT_ID
  if (!clientId) return fail(c, 503, 'google_not_configured', 'Google sign-in is not configured.')
  const parsed = googleAuthSchema.safeParse(await c.req.json().catch(() => ({})))
  if (!parsed.success) return fail(c, 422, 'validation_failed', 'A Google credential is required.')
  try {
    const res = await fetch(
      `https://oauth2.googleapis.com/tokeninfo?id_token=${encodeURIComponent(parsed.data.credential)}`,
      { signal: AbortSignal.timeout(10_000) }
    )
    if (!res.ok) return fail(c, 401, 'google_invalid', 'Invalid Google credential.')
    const info = (await res.json()) as {
      aud?: string
      email?: string
      email_verified?: string | boolean
      name?: string
      given_name?: string
      picture?: string
    }
    if (info.aud !== clientId) return fail(c, 401, 'google_invalid', 'Google credential audience mismatch.')
    if (!info.email || !(info.email_verified === true || info.email_verified === 'true')) {
      return fail(c, 401, 'google_email_unverified', 'Google account email is not verified.')
    }

    const email = info.email.toLowerCase()
    let [user] = await sql<LocalUser[]>`
      SELECT * FROM local_users WHERE email = ${email} LIMIT 1
    `
    if (!user) {
      const id = newUserId()
      const salt = newSalt()
      const now = nowIso()
      const displayName =
        (info.name ?? info.given_name ?? email.split('@')[0] ?? 'Researcher').trim() || 'Researcher'
      ;[user] = await sql<LocalUser[]>`
        INSERT INTO local_users
          (id, email, password_salt, password_hash, display_name, avatar_url, role, created_at, updated_at)
        VALUES
          (${id}, ${email}, ${salt}, ${hashPassword(newSalt(), salt)}, ${displayName}, ${info.picture ?? null}, 'user', ${now}, ${now})
        RETURNING *
      `
    }
    if (!user) return fail(c, 500, 'google_login_failed', 'Failed to create or load the account.')
    const token = await createSession(c, user.id)
    setSessionCookie(c, token)
    return ok(c, userResponse(user))
  } catch (error) {
    return fail(
      c,
      500,
      'google_login_failed',
      error instanceof Error ? error.message : 'Failed to sign in with Google'
    )
  }
})

authRoutes.post('/auth/local/register', async (c) => {
  const sql = getSql(c)
  try {
    const parsed = credentialsSchema.safeParse(await c.req.json())
    if (!parsed.success) {
      return fail(c, 422, 'validation_failed', 'A valid email and password of at least 6 characters are required.')
    }
    const email = parsed.data.email.toLowerCase()
    const [existing] = await sql<{ id: string }[]>`SELECT id FROM local_users WHERE email = ${email} LIMIT 1`
    if (existing) return fail(c, 409, 'email_exists', 'An account with this email already exists.')

    const role = 'user'
    const id = newUserId()
    const salt = newSalt()
    const now = nowIso()
    const displayName = email.split('@')[0] ?? 'Researcher'
    const [user] = await sql<LocalUser[]>`
      INSERT INTO local_users
        (id, email, password_salt, password_hash, display_name, role, created_at, updated_at)
      VALUES
        (${id}, ${email}, ${salt}, ${hashPassword(parsed.data.password, salt)}, ${displayName}, ${role}, ${now}, ${now})
      RETURNING *
    `
    if (!user) return fail(c, 500, 'register_failed', 'Failed to create the account.')
    const token = await createSession(c, user.id)
    setSessionCookie(c, token)
    return c.json({ ok: true, data: userResponse(user), error: null }, 201)
  } catch (error) {
    return fail(c, 500, 'register_failed', error instanceof Error ? error.message : 'Failed to register')
  }
})

authRoutes.post('/auth/local/login', async (c) => {
  const sql = getSql(c)
  try {
    const parsed = credentialsSchema.safeParse(await c.req.json())
    if (!parsed.success) return fail(c, 401, 'auth_invalid', 'Invalid email or password.')
    const [user] = await sql<LocalUser[]>`
      SELECT * FROM local_users WHERE email = ${parsed.data.email.toLowerCase()} LIMIT 1
    `
    if (!user || !user.password_hash || !user.password_salt || !verifyPassword(parsed.data.password, user)) {
      return fail(c, 401, 'auth_invalid', 'Invalid email or password.')
    }
    const token = await createSession(c, user.id)
    setSessionCookie(c, token)
    return ok(c, userResponse(user))
  } catch (error) {
    return fail(c, 500, 'login_failed', error instanceof Error ? error.message : 'Failed to login')
  }
})

authRoutes.post('/auth/local/logout', async (c) => {
  const sql = getSql(c)
  const token = c.req.header('cookie')?.match(/sq_local_session=([^;]+)/)?.[1]
  if (token) await sql`DELETE FROM local_sessions WHERE token = ${decodeURIComponent(token)}`
  clearSessionCookie(c)
  return ok(c, { logged_out: true })
})

authRoutes.delete('/auth/account', async (c) => {
  const sql = getSql(c)
  const user = await requireUser(c)
  if (user instanceof Response) return user
  const [deleted] = await sql<{ id: string }[]>`
    DELETE FROM local_users WHERE id = ${user.id} RETURNING id
  `
  if (!deleted) return fail(c, 404, 'account_not_found', 'Account not found.')
  clearSessionCookie(c)
  return ok(c, { deleted: true })
})

authRoutes.get('/auth/me', async (c) => {
  const sql = getSql(c)
  const user = await currentUser(c)
  if (!user) return ok(c, { user: null, profile: null })
  return ok(c, userResponse(user))
})

authRoutes.post('/auth/sync-profile', async (c) => {
  const sql = getSql(c)
  const user = await requireUser(c)
  if (user instanceof Response) return user
  return ok(c, { profile: profilePayload(user) })
})

authRoutes.get('/profile', async (c) => {
  const sql = getSql(c)
  const user = await requireUser(c)
  if (user instanceof Response) return user
  return ok(c, { profile: profilePayload(user) })
})

authRoutes.patch('/profile', async (c) => {
  const sql = getSql(c)
  const user = await requireUser(c)
  if (user instanceof Response) return user
  const parsed = profilePatchSchema.safeParse(await c.req.json().catch(() => ({})))
  if (!parsed.success) return fail(c, 422, 'profile_invalid', 'Invalid profile fields.')
  const patch = parsed.data
  const entries = Object.entries(patch).filter(([, value]) => value !== undefined)
  if (entries.length === 0) return fail(c, 422, 'profile_empty_update', 'No profile fields were provided.')

  const assignments = entries.map(([key], index) => `${key} = $${index + 1}`)
  const values = entries.map(([, value]) => (typeof value === 'string' ? value.trim() || null : value))
  const [updated] = await sql.unsafe<LocalUser[]>(
    `UPDATE local_users SET ${assignments.join(', ')}, updated_at = $${values.length + 1} WHERE id = $${values.length + 2} RETURNING *`,
    [...values, nowIso(), user.id]
  )
  if (!updated) return fail(c, 500, 'profile_update_failed', 'Failed to update profile.')
  return ok(c, { profile: profilePayload(updated) })
})
