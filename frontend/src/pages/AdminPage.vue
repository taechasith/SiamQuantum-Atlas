<script setup lang="ts">
import { computed, ref } from 'vue'
import {
  useAuthUserQuery,
  useAdminSubmissionsQuery,
  useAdminUpdateSubmissionMutation,
  useAdminUsersQuery,
  useAdminAuditLogQuery,
  type AdminSubmission,
  type AdminUser,
} from '@/api/queries'
import AppTooltip from '@/components/ui/AppTooltip.vue'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { t } from '@/composables/useLocale'
import { THAI_PROVINCES } from '@/lib/provinces'

const { data: authUser } = useAuthUserQuery()
const isAdmin = computed(() => authUser.value?.role === 'admin')

const activeTab = ref<'submissions' | 'access' | 'audit'>('submissions')
const status = ref('pending')
const category = ref('all')
const userSearch = ref('')
const actionError = ref('')

const { data: submissions, isPending, isError, error, refetch, isFetching } =
  useAdminSubmissionsQuery(status, category, isAdmin)
const { mutateAsync: patchAdminSubmission, isPending: isUpdating } = useAdminUpdateSubmissionMutation()

const { data: adminUsers, isPending: isUsersPending, refetch: refetchUsers } =
  useAdminUsersQuery(isAdmin, userSearch)

const { data: auditLog, isPending: isAuditPending } = useAdminAuditLogQuery(isAdmin)

const errorMessage = computed(() => (error.value as Error | null)?.message ?? '')
const adminCount = computed(() => (adminUsers.value ?? []).filter((user) => user.role === 'admin').length)

const statusOptions = [
  { value: 'all', label: 'All Statuses' },
  { value: 'pending', label: 'Pending' },
  { value: 'approved', label: 'Approved' },
  { value: 'rejected', label: 'Rejected' },
]

const categories = [
  'Quantum Computing',
  'Quantum Sensing',
  'Quantum Communications',
  'Quantum Information',
  'Quantum Hardware & Materials',
  'Quantum Education & Policy',
]

const pendingCount = computed(
  () => (submissions.value ?? []).filter((item) => item.status === 'pending').length
)
const submissionCount = computed(() => submissions.value?.length ?? 0)

function statusLabel(item: AdminSubmission) {
  const primary = item.status || 'pending'
  const analysis = item.analysis_status ? ` / ${item.analysis_status}` : ''
  return `${primary}${analysis}`
}

function formatDate(value?: string) {
  if (!value) return '—'
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return value
  return date.toLocaleDateString('en-GB', { day: '2-digit', month: 'short', year: 'numeric' })
}

async function patchSubmission(item: AdminSubmission, patch: Record<string, unknown>) {
  actionError.value = ''
  try {
    await patchAdminSubmission({ id: item.id, patch })
  } catch (err: any) {
    actionError.value = err?.message || t('Failed to update submission')
  }
}

async function updateProvince(item: AdminSubmission, value: string) {
  await patchSubmission(item, { province_code: value === 'none' ? null : value })
}

const isFetchingData = ref(false)
const fetchMessage = ref('')
const fetchError = ref('')

async function triggerFetch() {
  if (isFetchingData.value) return
  isFetchingData.value = true
  fetchMessage.value = ''
  fetchError.value = ''
  try {
    const res = await fetch('/api/pipeline/ingest', { method: 'POST' })
    const json = await res.json().catch(() => null)
    if (!res.ok || !json?.ok) {
      throw new Error(json?.error?.message || t('Failed to fetch new data'))
    }
    const data = json.data ?? {}
    const inserted = data.inserted ?? 0
    const errors: string[] = Array.isArray(data.errors) ? data.errors : []
    const summary = `${t('Fetched')} ${inserted} ${t('new sources')} · ${t('found')} ${data.fetched ?? 0} · YouTube ${data.youtube ?? 0} · GDELT ${data.gdelt ?? 0} · Web ${data.web ?? 0} · ${t('duplicates')} ${data.skipped ?? 0} · ${t('AI filtered')} ${data.filtered ?? 0}`
    if (!inserted && errors.length) {
      fetchError.value = `${summary} · ${errors.join(' · ')}`
    } else {
      const errorHint = errors.slice(0, 3).join(' · ')
      fetchMessage.value = errorHint ? `${summary} · ${errorHint}` : summary
    }
  } catch (err: any) {
    fetchError.value = err?.message || t('Failed to fetch new data')
  } finally {
    isFetchingData.value = false
  }
}

const isImporting = ref(false)
const importMessage = ref('')
const importError = ref('')

async function importCorpus() {
  if (isImporting.value) return
  isImporting.value = true
  importMessage.value = ''
  importError.value = ''
  try {
    const res = await fetch('/api/admin/seed-corpus', { method: 'POST' })
    const json = await res.json().catch(() => null)
    if (!res.ok || !json?.ok) {
      throw new Error(json?.error?.message || t('Import failed'))
    }
    const counts = json.data?.tables ?? {}
    importMessage.value = `${t('Imported')} ${json.data?.imported ?? 0} ${t('records')} · sources ${counts.sources ?? 0} · triplets ${counts.triplets ?? 0}`
  } catch (err: any) {
    importError.value = err?.message || t('Import failed')
  } finally {
    isImporting.value = false
  }
}
</script>

<template>
  <div class="w-full select-none pb-6 space-y-5">
    <!-- Header -->
    <div class="flex flex-col sm:flex-row sm:items-end justify-between gap-3">
      <div class="flex items-center gap-2.5">
        <h1 class="text-2xl sm:text-[36px] font-black text-white tracking-tight leading-tight m-0 uppercase">
          {{ t('Admin Review Panel') }}
        </h1>
        <AppTooltip :content="t('Review submitted research before it is published to the Atlas.')" side="bottom">
          <button
            type="button"
            class="inline-flex h-8 w-8 items-center justify-center rounded-full text-white/50 hover:text-white hover:bg-white/10 transition cursor-pointer"
            :aria-label="t('More information')"
          >
            <svg class="h-4 w-4" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round">
              <circle cx="12" cy="12" r="10" />
              <path d="M12 16v-4" />
              <path d="M12 8h.01" />
            </svg>
          </button>
        </AppTooltip>
      </div>
      <div class="flex flex-wrap items-center gap-2 self-start sm:self-auto">
        <button
          v-if="isAdmin"
          type="button"
          :disabled="isImporting"
          class="inline-flex min-h-[32px] items-center gap-2 rounded-full border border-white/20 bg-white/[0.06] px-3.5 text-[10px] font-mono font-bold uppercase tracking-[0.12em] text-white transition hover:bg-white/[0.12] disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
          @click="importCorpus"
        >
          <svg class="h-3.5 w-3.5" :class="isImporting ? 'animate-spin' : ''" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M12 3v12" />
            <path d="m7 10 5 5 5-5" />
            <path d="M5 21h14" />
          </svg>
          {{ isImporting ? t('Importing...') : t('Import old corpus') }}
        </button>
        <button
          v-if="isAdmin"
          type="button"
          :disabled="isFetchingData"
          class="inline-flex min-h-[32px] items-center gap-2 rounded-full border border-white/20 bg-white/[0.06] px-3.5 text-[10px] font-mono font-bold uppercase tracking-[0.12em] text-white transition hover:bg-white/[0.12] disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
          @click="triggerFetch"
        >
          <svg class="h-3.5 w-3.5" :class="isFetchingData ? 'animate-spin' : ''" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M21 12a9 9 0 1 1-2.64-6.36" />
            <path d="M21 3v6h-6" />
          </svg>
          {{ isFetchingData ? t('Fetching...') : t('Fetch Now') }}
        </button>
        <span class="px-3 py-1 rounded-full bg-black/55 border border-white/10 text-[10px] font-mono font-bold uppercase tracking-[0.12em] text-white">
          {{ t('Admin') }}
        </span>
      </div>
    </div>

    <div
      v-if="fetchMessage || fetchError"
      class="rounded-2xl border px-4 py-2.5 font-mono text-[11px]"
      :class="fetchError ? 'border-rose-300/20 bg-rose-500/10 text-rose-200' : 'border-emerald-400/20 bg-emerald-500/10 text-emerald-300'"
    >
      {{ fetchError || fetchMessage }}
    </div>

    <div
      v-if="importMessage || importError"
      class="rounded-2xl border px-4 py-2.5 font-mono text-[11px]"
      :class="importError ? 'border-rose-300/20 bg-rose-500/10 text-rose-200' : 'border-emerald-400/20 bg-emerald-500/10 text-emerald-300'"
    >
      {{ importError || importMessage }}
    </div>

    <!-- Access denied -->
    <div
      v-if="!isAdmin"
      class="rounded-[30px] p-6 sm:p-10 text-white flex flex-col sm:flex-row items-start sm:items-center justify-between gap-5"
      style="background: #0a3a4f;"
    >
      <div class="flex items-center gap-4">
        <div class="w-14 h-14 rounded-2xl bg-black/40 flex items-center justify-center flex-shrink-0">
          <svg class="w-6 h-6 text-white" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10Z" />
            <path d="M9 12l2 2 4-4" />
          </svg>
        </div>
        <div>
          <h2 class="text-lg sm:text-xl font-bold m-0">{{ t('Admin access required') }}</h2>
          <p class="text-xs sm:text-sm text-sky-200/80 m-0 mt-1">{{ t('Only accounts with the admin role can review submitted research.') }}</p>
        </div>
      </div>
      <router-link
        to="/dashboard"
        class="px-5 py-2.5 rounded-2xl bg-[#ff4c2b] hover:bg-[#e84324] text-white font-mono text-xs font-bold no-underline transition whitespace-nowrap"
      >
        {{ t('Go to Dashboard') }}
      </router-link>
    </div>

    <template v-else>
      <!-- Tabs -->
      <div class="flex items-center gap-1 border-b border-white/20">
        <button
          type="button"
          @click="activeTab = 'submissions'"
          class="relative px-4 sm:px-5 py-2.5 text-[11px] sm:text-xs font-mono font-bold uppercase tracking-[0.14em] transition cursor-pointer"
          :class="activeTab === 'submissions' ? 'text-white' : 'text-white/50 hover:text-white/80'"
        >
          {{ t('Submissions') }}
          <span v-if="activeTab === 'submissions'" class="absolute -bottom-px left-2 right-2 h-0.5 rounded-full bg-[#ff4c2b]" />
        </button>
        <button
          type="button"
          @click="activeTab = 'access'"
          class="relative px-4 sm:px-5 py-2.5 text-[11px] sm:text-xs font-mono font-bold uppercase tracking-[0.14em] transition cursor-pointer"
          :class="activeTab === 'access' ? 'text-white' : 'text-white/50 hover:text-white/80'"
        >
          {{ t('Access Control') }}
          <span v-if="activeTab === 'access'" class="absolute -bottom-px left-2 right-2 h-0.5 rounded-full bg-[#ff4c2b]" />
        </button>
        <button
          type="button"
          @click="activeTab = 'audit'"
          class="relative px-4 sm:px-5 py-2.5 text-[11px] sm:text-xs font-mono font-bold uppercase tracking-[0.14em] transition cursor-pointer"
          :class="activeTab === 'audit' ? 'text-white' : 'text-white/50 hover:text-white/80'"
        >
          {{ t('Audit Log') }}
          <span v-if="activeTab === 'audit'" class="absolute -bottom-px left-2 right-2 h-0.5 rounded-full bg-[#ff4c2b]" />
        </button>
      </div>

      <p v-if="actionError" class="text-xs font-mono text-rose-300 bg-rose-500/10 rounded-xl px-4 py-3 m-0">
        {{ actionError }}
      </p>

      <div v-if="activeTab === 'submissions'" class="space-y-5">
      <!-- Filters -->
      <section
        class="rounded-[26px] p-4 sm:p-5 text-white flex flex-col lg:flex-row lg:items-center justify-between gap-4"
        style="background: #0a3a4f;"
      >
        <div class="flex flex-wrap items-center gap-3">
          <Select v-model="status">
            <SelectTrigger class="w-[148px]">
              <SelectValue :placeholder="t('All Statuses')" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem v-for="option in statusOptions" :key="option.value" :value="option.value">
                {{ t(option.label) }}
              </SelectItem>
            </SelectContent>
          </Select>

          <Select v-model="category">
            <SelectTrigger class="w-[190px]">
              <SelectValue :placeholder="t('All Categories')" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="all">{{ t('All Categories') }}</SelectItem>
              <SelectItem v-for="item in categories" :key="item" :value="item">
                {{ t(item) }}
              </SelectItem>
            </SelectContent>
          </Select>

          <span class="px-2.5 py-1 rounded-full bg-black/55 border border-white/10 text-[10px] font-mono font-bold text-white">
            {{ submissionCount }} {{ submissionCount === 1 ? t('submission') : t('submissions') }}
          </span>
          <span v-if="pendingCount" class="px-2.5 py-1 rounded-full bg-black/55 border border-white/10 text-[10px] font-mono font-bold text-white">
            {{ pendingCount }} {{ t('pending') }}
          </span>
        </div>

        <button
          type="button"
          class="self-start lg:self-auto px-4 py-2.5 rounded-xl bg-[#ff4c2b] hover:bg-[#e84324] text-white font-mono text-xs font-bold transition cursor-pointer flex items-center gap-2"
          :disabled="isFetching"
          @click="refetch()"
        >
          <svg class="w-3.5 h-3.5" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8" />
            <path d="M3 3v5h5" />
          </svg>
          {{ isFetching ? t('Refreshing...') : t('Refresh') }}
        </button>
      </section>

      <!-- Loading -->
      <div v-if="isPending" class="grid grid-cols-1 xl:grid-cols-2 gap-4">
        <div
          v-for="i in 4"
          :key="i"
          class="rounded-[26px] h-44 animate-pulse bg-white/[0.04]"
        />
      </div>

      <div v-else-if="isError" class="rounded-[26px] p-6 text-white" style="background: #0a3a4f;">
        <p class="text-sm font-bold m-0">{{ t('Unable to load submissions') }}</p>
        <p class="text-xs text-sky-200/80 m-0 mt-1">{{ errorMessage }}</p>
      </div>

      <!-- Empty -->
      <div
        v-else-if="!submissions?.length"
        class="rounded-[26px] p-10 text-white text-center"
        style="background: #0a3a4f;"
      >
        <p class="text-base font-bold m-0">{{ t('No submissions match the current filters') }}</p>
        <p class="text-xs text-sky-200/80 m-0 mt-1">{{ t('Try changing the status or category filter.') }}</p>
      </div>

      <!-- Submission list -->
      <div v-else class="grid grid-cols-1 gap-4">
        <article
          v-for="item in submissions"
          :key="item.id"
          class="rounded-[26px] p-5 text-white sm:p-6"
          style="background: #0a3a4f;"
        >
          <div class="flex flex-col gap-5 lg:flex-row lg:items-stretch lg:justify-between">
            <div class="min-w-0 flex-1 space-y-4">
              <div class="min-w-0">
                <p class="m-0 text-[10px] font-mono uppercase tracking-[0.14em] text-sky-200/70">
                  #{{ item.id }} · {{ formatDate(item.created_at) }}
                  <span v-if="item.submitted_by"> · {{ item.submitted_by }}</span>
                </p>
                <h2 class="m-0 mt-2 break-words text-xl font-black leading-snug tracking-tight sm:text-2xl">
                  {{ item.title || item.source_url || '—' }}
                </h2>
              </div>

              <div class="flex flex-wrap items-center gap-2">
                <span class="rounded-full border border-white/10 bg-black/55 px-2.5 py-1 text-[10px] font-mono font-bold text-white">
                  {{ item.category ? t(item.category) : t('Uncategorized') }}
                </span>
                <a
                  v-if="item.source_url"
                  :href="item.source_url"
                  target="_blank"
                  rel="noopener noreferrer"
                  class="max-w-[320px] truncate rounded-full border border-white/10 bg-black/55 px-2.5 py-1 text-[10px] font-mono font-bold text-white no-underline transition hover:bg-black/70"
                >
                  {{ t('Open Source') }} ↗
                </a>
              </div>

              <div class="flex flex-wrap items-center gap-2">
                <span class="text-[10px] font-mono uppercase tracking-wider text-sky-200/70">{{ t('Province') }}</span>
                <Select
                  :model-value="item.province_code ?? 'none'"
                  @update:model-value="(value) => updateProvince(item, String(value))"
                >
                  <SelectTrigger class="h-8 w-[200px] text-[11px]">
                    <SelectValue :placeholder="t('Not specified (country-level)')" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="none">{{ t('Not specified (country-level)') }}</SelectItem>
                    <SelectItem v-for="province in THAI_PROVINCES" :key="province" :value="province">
                      {{ province }}
                    </SelectItem>
                  </SelectContent>
                </Select>
              </div>
            </div>

            <div class="flex flex-col gap-3 border-t border-white/10 pt-4 lg:w-[280px] lg:flex-none lg:border-l lg:border-t-0 lg:pl-6 lg:pt-0">
              <span class="self-start rounded-full border border-white/10 bg-black/55 px-2.5 py-1 text-[9px] font-mono font-bold uppercase text-white">
                {{ statusLabel(item) }}
              </span>
              <div class="flex flex-wrap gap-2 lg:flex-col">
                <button
                  v-if="item.status !== 'approved'"
                  type="button"
                  class="rounded-xl bg-[#ff4c2b] px-3.5 py-2 font-mono text-[11px] font-bold text-white transition hover:bg-[#e84324] disabled:opacity-50 lg:w-full"
                  :disabled="isUpdating"
                  @click="patchSubmission(item, { status: 'approved' })"
                >
                  {{ t('Approve') }}
                </button>
                <button
                  v-if="item.status !== 'rejected'"
                  type="button"
                  class="rounded-xl bg-black/35 px-3.5 py-2 font-mono text-[11px] font-bold text-white transition hover:bg-black/50 disabled:opacity-50 lg:w-full"
                  :disabled="isUpdating"
                  @click="patchSubmission(item, { status: 'rejected' })"
                >
                  {{ t('Reject') }}
                </button>
                <button
                  v-if="item.analysis_status !== 'completed'"
                  type="button"
                  class="rounded-xl bg-black/35 px-3.5 py-2 font-mono text-[11px] font-bold text-white transition hover:bg-black/50 disabled:opacity-50 lg:w-full"
                  :disabled="isUpdating"
                  @click="patchSubmission(item, { analysis_status: 'completed' })"
                >
                  {{ t('Mark Completed') }}
                </button>
                <button
                  v-else
                  type="button"
                  class="rounded-xl bg-black/35 px-3.5 py-2 font-mono text-[11px] font-bold text-white transition hover:bg-black/50 disabled:opacity-50 lg:w-full"
                  :disabled="isUpdating"
                  @click="patchSubmission(item, { analysis_status: 'processing' })"
                >
                  {{ t('Set Processing') }}
                </button>
              </div>
            </div>
          </div>
        </article>
      </div>

      </div>

      <!-- Access control -->
      <div v-else-if="activeTab === 'access'" class="space-y-5">
        <section
          class="rounded-[26px] p-4 sm:p-5 text-white flex flex-col lg:flex-row lg:items-center justify-between gap-4"
          style="background: #0a3a4f;"
        >
          <div class="flex flex-wrap items-center gap-3">
            <input
              v-model="userSearch"
              type="text"
              :placeholder="t('Search users by email or name...')"
              class="w-full sm:w-72 px-3.5 py-2.5 rounded-xl bg-black/35 text-xs font-mono text-white placeholder-white/40 focus:outline-none focus:ring-2 focus:ring-cyan-300/40 transition"
            >
            <span class="px-2.5 py-1 rounded-full bg-black/55 border border-white/10 text-[10px] font-mono font-bold text-white">
              {{ adminUsers?.length ?? 0 }} {{ t('users') }}
            </span>
            <span class="px-2.5 py-1 rounded-full bg-black/55 border border-white/10 text-[10px] font-mono font-bold text-white">
              {{ adminCount }} {{ t('admins') }}
            </span>
          </div>
          <button
            type="button"
            class="self-start lg:self-auto px-4 py-2.5 rounded-xl bg-[#ff4c2b] hover:bg-[#e84324] text-white font-mono text-xs font-bold transition cursor-pointer"
            @click="refetchUsers()"
          >
            {{ t('Refresh') }}
          </button>
        </section>

        <p class="px-1 text-[11px] font-mono text-sky-200/70 m-0">
          {{ t('Admin roles are provisioned directly in the database by an operator and cannot be changed from this page.') }}
        </p>

        <div v-if="isUsersPending" class="grid grid-cols-1 gap-4">
          <div v-for="i in 4" :key="i" class="rounded-[26px] h-28 animate-pulse bg-white/[0.04]" />
        </div>

        <div
          v-else-if="!adminUsers?.length"
          class="rounded-[26px] p-10 text-white text-center"
          style="background: #0a3a4f;"
        >
          <p class="text-base font-bold m-0">{{ t('No users found') }}</p>
        </div>

        <div v-else class="grid grid-cols-1 gap-4">
          <article
            v-for="user in adminUsers"
            :key="user.id"
            class="rounded-[26px] p-5 text-white flex flex-col sm:flex-row sm:items-center justify-between gap-4"
            style="background: #0a3a4f;"
          >
            <div class="min-w-0">
              <h2 class="text-base font-bold m-0 truncate">{{ user.display_name || user.email }}</h2>
              <p class="text-[11px] font-mono text-sky-200/80 m-0 mt-1 truncate">{{ user.email }}</p>
              <div class="flex items-center gap-2 mt-2">
                <span class="px-2.5 py-1 rounded-full bg-black/55 border border-white/10 text-[9px] font-mono font-bold uppercase text-white">
                  {{ user.role }}
                </span>
                <span v-if="user.id === authUser?.id" class="px-2.5 py-1 rounded-full bg-black/55 border border-white/10 text-[9px] font-mono font-bold uppercase text-white">
                  {{ t('You') }}
                </span>
              </div>
            </div>
          </article>
        </div>
      </div>

      <!-- Audit log -->
      <div v-else class="space-y-5">
        <div v-if="isAuditPending" class="grid grid-cols-1 gap-3">
          <div v-for="i in 4" :key="i" class="rounded-[22px] h-20 animate-pulse bg-white/[0.04]" />
        </div>

        <div
          v-else-if="!auditLog?.length"
          class="rounded-[26px] p-10 text-white text-center"
          style="background: #0a3a4f;"
        >
          <p class="text-base font-bold m-0">{{ t('No audit events yet.') }}</p>
        </div>

        <div v-else class="space-y-3">
          <article
            v-for="event in auditLog"
            :key="event.id"
            class="rounded-[22px] p-4 text-white flex flex-col sm:flex-row sm:items-center justify-between gap-3"
            style="background: #0a3a4f;"
          >
            <div class="min-w-0 space-y-1">
              <div class="flex flex-wrap items-center gap-2">
                <span class="px-2.5 py-1 rounded-full bg-black/55 border border-white/10 text-[9px] font-mono font-bold uppercase text-white">
                  {{ event.action }}
                </span>
                <span class="px-2.5 py-1 rounded-full bg-black/55 border border-white/10 text-[9px] font-mono font-bold uppercase text-white">
                  {{ event.target_type }} {{ event.target_id ? `#${event.target_id}` : '' }}
                </span>
              </div>
              <p class="text-xs text-sky-200/85 m-0">
                {{ event.admin_email || event.admin_user_id }}
              </p>
            </div>
            <span class="text-[10px] font-mono text-sky-200/60 flex-shrink-0">{{ event.created_at }}</span>
          </article>
        </div>
      </div>
    </template>
  </div>
</template>
