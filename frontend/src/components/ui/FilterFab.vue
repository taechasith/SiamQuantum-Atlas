<script setup lang="ts">
import { t } from '@/composables/useLocale'

defineProps<{ count?: number }>()
const emit = defineEmits<{ (e: 'toggle'): void }>()
</script>

<template>
  <button
    type="button"
    class="pointer-events-auto fixed bottom-24 right-5 z-40 inline-flex h-11 w-11 items-center justify-center rounded-full border border-white/[0.08] bg-white/[0.07] text-white/80 shadow-[0_12px_40px_-12px_rgba(0,0,0,0.55)] backdrop-blur-2xl transition hover:bg-white/15 hover:text-white lg:hidden"
    :aria-label="t('Filters')"
    @click="emit('toggle')"
  >
    <svg class="h-5 w-5" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
      <path d="M4 6h16M7 12h10M10 18h4" />
    </svg>
    <span v-if="count" class="absolute right-2 top-2 h-2 w-2 rounded-full bg-[#ff4c2b]" />
  </button>
</template>
