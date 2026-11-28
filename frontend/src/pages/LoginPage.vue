<script setup lang="ts">
import { watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useAuthUserQuery } from '@/api/queries'
import AuthMenu from '@/components/auth/AuthMenu.vue'

const route = useRoute()
const router = useRouter()
const { data: authUser } = useAuthUserQuery()

watch(
  authUser,
  (user) => {
    if (!user) return
    const redirect = typeof route.query.redirect === 'string' ? route.query.redirect : '/dashboard'
    router.replace(redirect === '/login' ? '/dashboard' : redirect)
  },
  { immediate: true }
)
</script>

<template>
  <div class="flex min-h-full w-full items-center justify-center">
    <AuthMenu variant="profile" auto-open hide-trigger @close="router.replace('/database')" />
  </div>
</template>
