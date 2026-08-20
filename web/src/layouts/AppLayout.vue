<script setup lang="ts">
import { RouterView, useRouter } from 'vue-router'
import { useAuthStore } from '../stores/auth'

const auth = useAuthStore()
const router = useRouter()

async function logout() {
  auth.logout()
  await router.replace({ name: 'login' })
}
</script>

<template>
  <div class="app-shell">
    <a class="skip-link" href="#main-content">跳到主要内容</a>
    <header>
      <RouterLink class="brand" to="/dashboard">Paimon Gateway</RouterLink>
      <div class="identity">
        <span>{{ auth.identity?.requesterId }}</span>
        <span class="tenant">{{ auth.identity?.tenantId }}</span>
        <button type="button" @click="logout">退出登录</button>
      </div>
    </header>
    <div class="workspace">
      <nav aria-label="主导航">
        <RouterLink to="/dashboard">Dashboard</RouterLink>
        <RouterLink to="/jobs">任务</RouterLink>
        <RouterLink to="/metadata">元数据</RouterLink>
        <RouterLink to="/sql">SQL 工作台</RouterLink>
        <RouterLink to="/policies">策略</RouterLink>
        <RouterLink to="/audit">审计</RouterLink>
      </nav>
      <main id="main-content"><RouterView /></main>
    </div>
  </div>
</template>

<style scoped>
.app-shell { min-height: 100vh; background: #f4f7fa; }
.skip-link { position: fixed; z-index: 10; top: .5rem; left: .5rem; transform: translateY(-150%); border-radius: .35rem; padding: .5rem .75rem; color: white; background: #102f35; }
.skip-link:focus { transform: translateY(0); }
header {
  min-height: 4rem;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 1rem;
  padding: 0 1.5rem;
  color: white;
  background: #102f35;
}
.brand { color: white; font-weight: 800; text-decoration: none; }
.identity { display: flex; align-items: center; gap: .8rem; font-size: .9rem; }
.tenant { color: #bcd6d1; }
button { border: 1px solid #6f9290; border-radius: .4rem; padding: .45rem .7rem; color: white; background: transparent; cursor: pointer; }
.workspace { display: grid; grid-template-columns: 13rem minmax(0, 1fr); min-height: calc(100vh - 4rem); }
nav { padding: 1.5rem; border-right: 1px solid #dce3e8; background: white; }
nav { display: flex; flex-direction: column; gap: .25rem; }
nav a { display: block; padding: .7rem .8rem; border-radius: .45rem; color: #29434a; font-weight: 700; text-decoration: none; }
nav a.router-link-active { color: #0d5b4e; background: #e5f4f0; }
nav a:focus-visible, button:focus-visible, .brand:focus-visible { outline: 3px solid #7ed0bd; outline-offset: 2px; }
main { padding: 2rem; }
@media (max-width: 700px) {
  .tenant { display: none; }
  .workspace { grid-template-columns: 1fr; }
  nav { border-right: 0; border-bottom: 1px solid #dce3e8; padding: .75rem; flex-direction: row; overflow-x: auto; }
  nav a { white-space: nowrap; }
}
</style>
