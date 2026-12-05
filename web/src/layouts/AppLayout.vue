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
        <span aria-hidden="true">PG</span>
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
        <span aria-hidden="true">{{ mobileNavOpen ? '×' : '☰' }}</span>
      </button>
    </header>

    <aside class="shell-rail">
      <RouterLink class="brand" to="/dashboard" @click="closeMobileNavigation">
        <span class="brand-mark" aria-hidden="true">PG</span>
        <span><strong>Paimon</strong><small>Query Gateway</small></span>
      </RouterLink>

      <nav
        id="primary-navigation"
        class="primary-nav"
        aria-label="主导航"
        :data-mobile-open="String(mobileNavOpen)"
      >
        <p>查询操作</p>
        <RouterLink data-code="OV" to="/dashboard" @click="closeMobileNavigation">Dashboard</RouterLink>
        <RouterLink data-code="JB" to="/jobs" @click="closeMobileNavigation">任务</RouterLink>
        <RouterLink data-code="MD" to="/metadata" @click="closeMobileNavigation">元数据</RouterLink>
        <RouterLink class="query-link" data-code="SQL" to="/sql" @click="closeMobileNavigation">SQL 工作台</RouterLink>
        <p>治理与追踪</p>
        <RouterLink data-code="PL" to="/policies" @click="closeMobileNavigation">策略</RouterLink>
        <RouterLink data-code="AU" to="/audit" @click="closeMobileNavigation">审计</RouterLink>
      </nav>

      <div class="rail-footer" :data-mobile-open="String(mobileNavOpen)">
        <div class="identity-copy">
          <span>{{ auth.identity?.requesterId }}</span>
          <small>{{ auth.identity?.tenantId }}</small>
        </div>
        <button type="button" @click="logout">退出登录</button>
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
  font-weight: 700;
}
.skip-link:focus { transform: translateY(0); }

.mobile-header {
  min-height: 4rem;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--space-sm);
  padding: var(--space-2xs) var(--space-sm);
  border-block-end: var(--rule-hair) solid var(--color-rule);
  color: var(--color-ink);
  background: var(--color-surface);
}
.mobile-brand, .brand {
  display: flex;
  align-items: center;
  gap: var(--space-xs);
  color: var(--color-ink);
  text-decoration: none;
  font-family: var(--font-display);
  font-weight: 650;
}
.mobile-brand > span, .brand-mark {
  display: grid;
  width: 2rem;
  height: 2rem;
  place-items: center;
  border-radius: var(--radius-input);
  color: var(--color-accent-ink);
  background: var(--color-accent);
  font: 700 var(--text-xs)/1 var(--font-display);
}
.menu-toggle {
  width: 2.75rem;
  border: var(--rule-hair) solid var(--color-rule-2);
  border-radius: var(--radius-input);
  color: var(--color-ink);
  background: var(--color-surface);
  cursor: pointer;
  font-size: var(--text-lg);
}

.shell-rail {
  border-block-end: var(--rule-hair) solid #1e293b;
  background: linear-gradient(180deg, #0f172a 0%, #111c33 100%);
  color: #e2e8f0;
}
.brand { display: none; color: #f8fafc; }
.brand-mark {
  background: linear-gradient(135deg, #3b82f6 0%, #2563eb 100%);
  box-shadow: 0 2px 8px rgba(37, 99, 235, 0.4);
}
.primary-nav {
  display: none;
  padding: var(--space-xs) var(--space-sm) var(--space-sm);
}
.primary-nav[data-mobile-open="true"] { display: grid; gap: var(--space-3xs); }
.primary-nav p {
  margin: var(--space-sm) var(--space-2xs) var(--space-2xs);
  color: #64748b;
  font: 700 0.68rem/1.4 var(--font-body);
  letter-spacing: var(--tracking-label);
  text-transform: uppercase;
}
.primary-nav a {
  position: relative;
  min-height: 2.5rem;
  display: flex;
  align-items: center;
  gap: var(--space-xs);
  border: var(--rule-hair) solid transparent;
  border-radius: var(--radius-input);
  padding: var(--space-2xs) var(--space-xs);
  color: #cbd5e1;
  text-decoration: none;
  font-size: var(--text-sm);
  font-weight: 500;
  transition: background-color var(--dur-micro) var(--ease-out), color var(--dur-micro) var(--ease-out);
}
.primary-nav a::before {
  content: attr(data-code);
  display: inline-grid;
  place-items: center;
  width: 2rem;
  height: 1.5rem;
  border-radius: 0.375rem;
  background: rgba(148, 163, 184, 0.12);
  color: #94a3b8;
  font: 700 0.65rem/1 var(--font-outlier);
  letter-spacing: 0.02em;
}
.primary-nav a.router-link-active {
  border-color: rgba(59, 130, 246, 0.35);
  color: #ffffff;
  background: rgba(37, 99, 235, 0.22);
  font-weight: 600;
}
.primary-nav a.router-link-active::before {
  background: #2563eb;
  color: #ffffff;
}
.primary-nav .query-link { margin-block: var(--space-3xs); }
.primary-nav .query-link::after {
  content: "PRIMARY";
  margin-inline-start: auto;
  padding: 0.15rem 0.4rem;
  border-radius: var(--radius-pill);
  background: rgba(59, 130, 246, 0.2);
  color: #93c5fd;
  font: 700 0.58rem/1 var(--font-body);
  letter-spacing: var(--tracking-label);
}

.rail-footer {
  display: none;
  align-items: center;
  justify-content: space-between;
  gap: var(--space-sm);
  padding: var(--space-sm);
  border-block-start: var(--rule-hair) solid rgba(148, 163, 184, 0.16);
  background: rgba(15, 23, 42, 0.45);
}
.rail-footer[data-mobile-open="true"] { display: flex; }
.identity-copy { min-width: 0; display: grid; gap: 0.125rem; }
.identity-copy span, .identity-copy small { overflow: hidden; text-overflow: ellipsis; }
.identity-copy span { color: #f1f5f9; font-size: var(--text-sm); font-weight: 600; }
.identity-copy small { color: #94a3b8; font: 500 var(--text-xs)/1.3 var(--font-body); }
.rail-footer button {
  border: var(--rule-hair) solid rgba(148, 163, 184, 0.28);
  border-radius: var(--radius-input);
  padding-inline: var(--space-xs);
  color: #cbd5e1;
  background: rgba(30, 41, 59, 0.7);
  cursor: pointer;
  font-size: var(--text-xs);
  font-weight: 600;
  transition: border-color var(--dur-micro), color var(--dur-micro), background-color var(--dur-micro);
}

main {
  min-width: 0;
  padding: clamp(var(--space-sm), 3vw, var(--space-lg));
}

@media (hover: hover) and (pointer: fine) {
  .primary-nav a:hover { color: #ffffff; background: rgba(148, 163, 184, 0.12); }
  .rail-footer button:hover { border-color: #60a5fa; color: #ffffff; background: rgba(37, 99, 235, 0.25); }
}

@media (min-width: 60rem) {
  .app-shell { display: grid; grid-template-columns: 15.5rem minmax(0, 1fr); }
  .mobile-header { display: none; }
  .shell-rail {
    position: sticky;
    inset-block-start: 0;
    min-height: 100dvh;
    max-height: 100dvh;
    display: grid;
    grid-template-rows: auto 1fr auto;
    border-inline-end: var(--rule-hair) solid #1e293b;
    border-block-end: 0;
  }
  .brand {
    display: flex;
    margin: var(--space-sm);
    padding: var(--space-2xs);
  }
  .brand > span:last-child { display: grid; gap: 0.1rem; }
  .brand strong { font-size: var(--text-md); color: #f8fafc; letter-spacing: var(--tracking-display); }
  .brand small { color: #94a3b8; font: 600 0.65rem/1.2 var(--font-body); letter-spacing: var(--tracking-label); text-transform: uppercase; }
  .primary-nav, .primary-nav[data-mobile-open="true"] { display: grid; align-content: start; gap: var(--space-3xs); }
  .rail-footer, .rail-footer[data-mobile-open="true"] { display: grid; }
  .rail-footer button { width: 100%; margin-block-start: var(--space-2xs); }
  main { width: 100%; max-width: 90rem; margin-inline: auto; }
}
</style>
