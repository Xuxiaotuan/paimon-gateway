<script setup lang="ts">
import { ref } from 'vue'
import { RouterView, useRouter } from 'vue-router'
import { useAuthStore } from '../stores/auth'

const auth = useAuthStore()
const router = useRouter()
const mobileNavOpen = ref(false)

function closeMobileNavigation() {
  mobileNavOpen.value = false
}

async function logout() {
  auth.logout()
  await router.replace({ name: 'login' })
}
</script>

<template>
  <div class="app-shell">
    <a class="skip-link" href="#main-content">跳到主要内容</a>

    <header class="mobile-header">
      <RouterLink class="mobile-brand" to="/dashboard" @click="closeMobileNavigation">
        <span class="brand-mark" aria-hidden="true">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M12 2L2 7l10 5 10-5-10-5z" />
            <path d="M2 17l10 5 10-5" />
            <path d="M2 12l10 5 10-5" />
          </svg>
        </span>
        Paimon Gateway
      </RouterLink>
      <button
        type="button"
        class="menu-toggle"
        :aria-expanded="mobileNavOpen"
        aria-controls="primary-navigation"
        :aria-label="mobileNavOpen ? '关闭主导航' : '打开主导航'"
        @click="mobileNavOpen = !mobileNavOpen"
      >
        <svg v-if="!mobileNavOpen" viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2">
          <line x1="3" y1="6" x2="21" y2="6" /><line x1="3" y1="12" x2="21" y2="12" /><line x1="3" y1="18" x2="21" y2="18" />
        </svg>
        <svg v-else viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2">
          <line x1="18" y1="6" x2="6" y2="18" /><line x1="6" y1="6" x2="18" y2="18" />
        </svg>
      </button>
    </header>

    <aside class="shell-rail">
      <RouterLink class="brand" to="/dashboard" @click="closeMobileNavigation">
        <span class="brand-mark" aria-hidden="true">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M12 2L2 7l10 5 10-5-10-5z" />
            <path d="M2 17l10 5 10-5" />
            <path d="M2 12l10 5 10-5" />
          </svg>
        </span>
        <span class="brand-copy">
          <strong>Paimon Gateway</strong>
          <small>Lakehouse Console</small>
        </span>
      </RouterLink>

      <nav
        id="primary-navigation"
        class="primary-nav"
        aria-label="主导航"
        :data-mobile-open="String(mobileNavOpen)"
      >
        <p class="nav-section">工作区</p>
        <RouterLink to="/dashboard" @click="closeMobileNavigation">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
            <rect x="3" y="3" width="7" height="9" rx="1" /><rect x="14" y="3" width="7" height="5" rx="1" />
            <rect x="14" y="12" width="7" height="9" rx="1" /><rect x="3" y="16" width="7" height="5" rx="1" />
          </svg>
          <span>Dashboard</span>
        </RouterLink>
        <RouterLink to="/sql" class="query-link" @click="closeMobileNavigation">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
            <polyline points="4 17 10 11 4 5" /><line x1="12" y1="19" x2="20" y2="19" />
          </svg>
          <span>SQL 工作台</span>
        </RouterLink>
        <RouterLink to="/metadata" @click="closeMobileNavigation">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
            <ellipse cx="12" cy="5" rx="9" ry="3" /><path d="M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5" />
            <path d="M3 12c0 1.66 4 3 9 3s9-1.34 9-3" />
          </svg>
          <span>元数据与体检</span>
        </RouterLink>
        <RouterLink to="/jobs" @click="closeMobileNavigation">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
            <path d="M9 11l3 3L22 4" /><path d="M21 12v7a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11" />
          </svg>
          <span>任务历史</span>
        </RouterLink>

        <p class="nav-section">治理</p>
        <RouterLink to="/policies" @click="closeMobileNavigation">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
            <path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z" />
          </svg>
          <span>访问策略</span>
        </RouterLink>
        <RouterLink to="/audit" @click="closeMobileNavigation">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
            <polyline points="22 12 18 12 15 21 9 3 6 12 2 12" />
          </svg>
          <span>审计日志</span>
        </RouterLink>
      </nav>

      <div class="rail-footer" :data-mobile-open="String(mobileNavOpen)">
        <div class="identity-row">
          <span class="avatar" aria-hidden="true">{{ (auth.identity?.requesterId ?? 'U').slice(0, 1).toUpperCase() }}</span>
          <div class="identity-copy">
            <span>{{ auth.identity?.requesterId }}</span>
            <small>{{ auth.identity?.tenantId }}</small>
          </div>
          <button type="button" class="logout-btn" title="退出登录" @click="logout">
            <svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
              <path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4" />
              <polyline points="16 17 21 12 16 7" /><line x1="21" y1="12" x2="9" y2="12" />
            </svg>
            <span class="sr-only">退出登录</span>
          </button>
        </div>
      </div>
    </aside>

    <main id="main-content"><RouterView /></main>
  </div>
</template>

<style scoped>
.app-shell {
  min-height: 100dvh;
  background: var(--color-paper);
}

.skip-link {
  position: fixed;
  z-index: 20;
  inset-block-start: var(--space-2xs);
  inset-inline-start: var(--space-2xs);
  transform: translateY(-160%);
  border-radius: var(--radius-input);
  padding: var(--space-2xs) var(--space-xs);
  color: var(--color-accent-ink);
  background: var(--color-ink);
  font-weight: 600;
  font-size: var(--text-xs);
}
.skip-link:focus { transform: translateY(0); }
.sr-only { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }

.mobile-header {
  height: 3.5rem;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 var(--space-sm);
  border-block-end: var(--rule-hair) solid var(--color-rule);
  background: var(--color-surface);
}
.mobile-brand, .brand {
  display: flex;
  align-items: center;
  gap: 0.625rem;
  color: var(--color-ink);
  text-decoration: none;
  font-weight: 600;
}
.brand-mark {
  display: inline-grid;
  width: 1.875rem;
  height: 1.875rem;
  place-items: center;
  border-radius: 0.5rem;
  color: #ffffff;
  background: #09090b;
  flex-shrink: 0;
}
.brand-mark svg { width: 1rem; height: 1rem; }

.menu-toggle {
  display: inline-grid;
  place-items: center;
  width: 2.25rem;
  height: 2.25rem;
  border: var(--rule-hair) solid var(--color-rule);
  border-radius: var(--radius-input);
  color: var(--color-ink);
  background: var(--color-surface);
  cursor: pointer;
}

.shell-rail {
  border-block-end: var(--rule-hair) solid var(--color-rule);
  background: var(--color-surface);
}
.brand { display: none; }
.primary-nav {
  display: none;
  padding: 0.5rem 0.75rem 0.75rem;
}
.primary-nav[data-mobile-open="true"] { display: grid; gap: 0.125rem; }
.nav-section {
  margin: 0.875rem 0.5rem 0.375rem;
  color: var(--color-muted);
  font-size: 0.6875rem;
  font-weight: 600;
  letter-spacing: 0.05em;
  text-transform: uppercase;
}
.nav-section:first-child { margin-top: 0.25rem; }
.primary-nav a {
  display: flex;
  align-items: center;
  gap: 0.55rem;
  height: 2.125rem;
  padding: 0 0.625rem;
  border-radius: var(--radius-input);
  color: var(--color-neutral);
  text-decoration: none;
  font-size: var(--text-sm);
  font-weight: 500;
  transition: background-color var(--dur-micro) var(--ease-out), color var(--dur-micro) var(--ease-out);
}
.nav-icon {
  width: 1rem;
  height: 1rem;
  color: var(--color-muted);
  flex-shrink: 0;
  transition: color var(--dur-micro) var(--ease-out);
}
.primary-nav a:hover {
  color: var(--color-ink);
  background: var(--color-paper-2);
}
.primary-nav a:hover .nav-icon { color: var(--color-ink-2); }
.primary-nav a.router-link-active {
  color: var(--color-ink);
  background: var(--color-paper-2);
  font-weight: 600;
}
.primary-nav a.router-link-active .nav-icon { color: var(--color-accent); }

.rail-footer {
  display: none;
  padding: 0.75rem;
  border-block-start: var(--rule-hair) solid var(--color-rule);
}
.rail-footer[data-mobile-open="true"] { display: block; }
.identity-row {
  display: flex;
  align-items: center;
  gap: 0.55rem;
  padding: 0.375rem 0.5rem;
  border-radius: var(--radius-input);
  background: var(--color-paper);
  border: var(--rule-hair) solid var(--color-rule);
}
.avatar {
  display: inline-grid;
  place-items: center;
  width: 1.75rem;
  height: 1.75rem;
  border-radius: var(--radius-pill);
  background: var(--color-ink);
  color: #ffffff;
  font-size: 0.72rem;
  font-weight: 600;
  flex-shrink: 0;
}
.identity-copy { min-width: 0; flex: 1; display: grid; }
.identity-copy span { color: var(--color-ink); font-size: var(--text-xs); font-weight: 600; overflow: hidden; text-overflow: ellipsis; }
.identity-copy small { color: var(--color-muted); font-size: 0.6875rem; overflow: hidden; text-overflow: ellipsis; }
.logout-btn {
  display: inline-grid;
  place-items: center;
  width: 1.875rem;
  height: 1.875rem;
  min-height: 1.875rem;
  border: 0;
  border-radius: var(--radius-input);
  color: var(--color-muted);
  background: transparent;
  cursor: pointer;
}
.logout-btn:hover { color: var(--color-error); background: var(--color-error-soft); }

main {
  min-width: 0;
  padding: var(--space-md) var(--space-lg);
}

@media (min-width: 60rem) {
  .app-shell { display: grid; grid-template-columns: 14.5rem minmax(0, 1fr); }
  .mobile-header { display: none; }
  .shell-rail {
    position: sticky;
    inset-block-start: 0;
    height: 100dvh;
    display: grid;
    grid-template-rows: auto 1fr auto;
    border-inline-end: var(--rule-hair) solid var(--color-rule);
    border-block-end: 0;
  }
  .brand {
    display: flex;
    padding: 0.875rem 1rem;
    border-block-end: var(--rule-hair) solid var(--color-rule);
  }
  .brand-copy { display: grid; gap: 0.05rem; }
  .brand-copy strong { font-size: 0.875rem; color: var(--color-ink); line-height: 1.2; }
  .brand-copy small { font-size: 0.6875rem; color: var(--color-muted); font-weight: 500; }
  .primary-nav, .primary-nav[data-mobile-open="true"] { display: grid; align-content: start; gap: 0.125rem; }
  .rail-footer, .rail-footer[data-mobile-open="true"] { display: block; }
  main { width: 100%; max-width: 96rem; margin-inline: auto; padding: 1.25rem 1.75rem; }
}
</style>
