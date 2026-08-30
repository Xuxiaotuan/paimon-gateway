<script setup lang="ts">
import { ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { safeInternalRedirect } from '../router'
import { InvalidCredentialsError, useAuthStore } from '../stores/auth'

const auth = useAuthStore()
const route = useRoute()
const router = useRouter()
const username = ref('')
const password = ref('')
const error = ref('')
const submitting = ref(false)

async function submit() {
  if (submitting.value) {
    return
  }
  error.value = ''
  submitting.value = true
  try {
    await auth.login(username.value, password.value)
    await router.replace(safeInternalRedirect(route.query.redirect) ?? '/')
  } catch (cause) {
    error.value = cause instanceof InvalidCredentialsError
      ? '用户名或密码不正确'
      : '暂时无法登录，请稍后重试'
  } finally {
    password.value = ''
    submitting.value = false
  }
}
</script>

<template>
  <main class="login-page">
    <section class="product-panel" aria-label="产品能力">
      <div class="product-brand"><span aria-hidden="true">PG</span><strong>Paimon Gateway</strong></div>
      <div class="product-copy">
        <p class="eyebrow">QUERY CONTROL PLANE</p>
        <h2>从 SQL 到受控的 Paimon 查询。</h2>
        <p>策略校验、任务状态与审计轨迹留在统一控制面，查询人员只处理已授权的数据上下文。</p>
      </div>
      <ul>
        <li><span>01</span>租户身份由服务端会话确定</li>
        <li><span>02</span>Preview 与 Export 执行边界清晰</li>
        <li><span>03</span>任务与审计状态可追踪</li>
      </ul>
    </section>
    <section class="login-card" aria-labelledby="login-title">
      <div class="brand-mark" aria-hidden="true">PG</div>
      <p class="eyebrow">SECURE ACCESS</p>
      <h1 id="login-title">登录运维工作台</h1>
      <p class="intro">使用受信任的网关账号访问已授权的数据资源。</p>
      <form @submit.prevent="submit">
        <label for="username">用户名</label>
        <input id="username" v-model="username" name="username" autocomplete="username" required autofocus>
        <label for="password">密码</label>
        <input id="password" v-model="password" name="password" type="password" autocomplete="current-password" required>
        <p class="error-slot" :class="{ error: error }" :role="error ? 'alert' : undefined" aria-live="polite">{{ error }}</p>
        <button type="submit" :disabled="submitting">
          {{ submitting ? '正在验证…' : '登录' }}
        </button>
      </form>
      <p class="security-note">会话仅保留在当前浏览器标签页中。</p>
    </section>
  </main>
</template>

<style scoped>
.login-page {
  min-height: 100dvh;
  display: grid;
  background: var(--color-paper);
}
.product-panel {
  display: none;
  color: var(--color-code);
  background: var(--color-graphite);
}
.product-brand { display: flex; align-items: center; gap: var(--space-xs); font-family: var(--font-display); }
.product-brand > span, .brand-mark {
  display: grid;
  width: 2.75rem;
  height: 2.75rem;
  place-items: center;
  border-radius: var(--radius-input);
  color: var(--color-accent-ink);
  background: var(--color-accent);
  font: 700 var(--text-sm)/1 var(--font-display);
}
.product-copy { align-self: center; max-width: 38rem; }
.product-copy h2 {
  max-width: 13ch;
  margin: var(--space-xs) 0 var(--space-sm);
  color: var(--color-code);
  font-size: clamp(2.5rem, 5vw, 4.75rem);
  line-height: 1.04;
}
.product-copy > p:last-child { max-width: 52ch; margin: 0; color: var(--color-code-muted); line-height: 1.7; }
.product-panel ul { margin: 0; padding: 0; list-style: none; }
.product-panel li {
  display: flex;
  align-items: center;
  gap: var(--space-xs);
  padding-block: var(--space-xs);
  border-block-start: var(--rule-hair) solid var(--color-graphite-2);
  color: var(--color-code-muted);
  font-size: var(--text-sm);
}
.product-panel li span, .product-panel .eyebrow { color: var(--color-accent-on-dark); }
.product-panel li span { font-family: var(--font-outlier); }
.login-card {
  width: min(100%, 30rem);
  align-self: center;
  justify-self: center;
  padding: clamp(var(--space-md), 7vw, var(--space-xl));
  background: var(--color-paper);
}

.brand-mark {
  margin-block-end: var(--space-md);
}

.eyebrow {
  margin: 0;
  color: var(--color-accent);
  font: 650 var(--text-xs)/1.4 var(--font-body);
  letter-spacing: var(--tracking-label);
}

h1 { margin: var(--space-2xs) 0 0; font-size: var(--text-2xl); }
.intro { margin: var(--space-xs) 0 var(--space-lg); color: var(--color-neutral); line-height: 1.6; }
form { display: grid; gap: var(--space-2xs); }
label { margin-block-start: var(--space-xs); color: var(--color-ink-2); font-size: var(--text-sm); font-weight: 650; }
input {
  padding-inline: var(--space-xs);
}
button {
  margin-block-start: var(--space-sm);
  border: var(--rule-hair) solid var(--color-accent);
  border-radius: var(--radius-input);
  color: var(--color-accent-ink);
  background: var(--color-accent);
  font-weight: 700;
  cursor: pointer;
  transition: background-color var(--dur-short) var(--ease-out);
}
button:disabled { cursor: wait; }
.error-slot { min-height: 1lh; margin: 0; }
.error { margin-block-start: var(--space-2xs); padding: var(--space-xs); border-inline-start: var(--rule-fine) solid var(--color-error); color: var(--color-error); background: var(--color-error-soft); }
.security-note { margin: var(--space-md) 0 0; color: var(--color-muted); font-size: var(--text-xs); }

@media (hover: hover) and (pointer: fine) {
  button:not(:disabled):hover { background: var(--color-accent-hover); }
}

@media (min-width: 60rem) {
  .login-page { grid-template-columns: minmax(0, 1.25fr) minmax(28rem, 0.75fr); }
  .product-panel {
    min-height: 100dvh;
    display: grid;
    grid-template-rows: auto 1fr auto;
    padding: var(--space-xl);
  }
  .login-card { padding: var(--space-xl); }
  .login-card .brand-mark { display: none; }
}
</style>
