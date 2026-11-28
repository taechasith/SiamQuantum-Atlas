import { createRouter, createWebHistory } from 'vue-router'
import AnalyticsPage from '@/pages/AnalyticsPage.vue'
import DatabasePage from '@/pages/DatabasePage.vue'
import SubmitPage from '@/pages/SubmitPage.vue'
import ProfilePage from '@/pages/ProfilePage.vue'
import AdminPage from '@/pages/AdminPage.vue'

const AtlasPage = () => import('@/pages/AtlasPage.vue')
const AboutPage = () => import('@/pages/AboutPage.vue')
const DesignSystemPage = () => import('@/pages/DesignSystemPage.vue')
const LoginPage = () => import('@/pages/LoginPage.vue')

export const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: '/', redirect: '/database' },
    { path: '/home', redirect: '/database' },
    { path: '/dashboard', name: 'dashboard', component: AnalyticsPage },
    { path: '/about', name: 'about', component: AboutPage },
    { path: '/ci', name: 'ci', component: DesignSystemPage },
    { path: '/atlas', name: 'atlas', component: AtlasPage },
    { path: '/map', redirect: { path: '/atlas', query: { view: 'globe' } } },
    { path: '/network', redirect: { path: '/atlas', query: { view: 'network' } } },
    { path: '/analytics', redirect: '/dashboard' },
    { path: '/database', name: 'database', component: DatabasePage },
    { path: '/submit-data', name: 'submit-data', component: SubmitPage },
    { path: '/login', name: 'login', component: LoginPage },
    { path: '/profile', name: 'profile', component: ProfilePage, meta: { requiresAuth: true } },
    { path: '/admin', name: 'admin', component: AdminPage, meta: { requiresAdmin: true } },
    { path: '/:pathMatch(.*)*', redirect: '/database' },
  ],
})

router.beforeEach(async (to) => {
  if (!to.meta.requiresAuth && !to.meta.requiresAdmin && to.path !== '/login') return true

  let user: unknown = null
  let role: string | undefined
  try {
    const res = await fetch('/api/auth/me')
    if (res.ok) {
      const json = await res.json()
      user = json?.data?.user ?? null
      role = json?.data?.profile?.role ?? json?.data?.user?.role
    }
  } catch {
    user = null
  }

  if (to.path === '/login') return user ? { path: '/dashboard' } : true
  if (!user) return { path: '/login', query: { redirect: to.fullPath } }
  if (to.meta.requiresAdmin) return role === 'admin' ? true : { path: '/database' }
  return true
})
