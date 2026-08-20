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
    <section class="login-card" aria-labelledby="login-title">
      <div class="brand-mark" aria-hidden="true">PG</div>
      <p class="eyebrow">PAIMON SAFE QUERY GATEWAY</p>
      <h1 id="login-title">登录运维工作台</h1>
      <p class="intro">使用受信任的网关账号访问已授权的数据资源。</p>
      <form @submit.prevent="submit">
        <label for="username">用户名</label>
        <input id="username" v-model="username" name="username" autocomplete="username" required autofocus>
        <label for="password">密码</label>
        <input id="password" v-model="password" name="password" type="password" autocomplete="current-password" required>
        <p v-if="error" class="error" role="alert">{{ error }}</p>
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
  min-height: 100vh;
  display: grid;
  place-items: center;
  padding: 2rem;
  background: linear-gradient(145deg, #eef4ff 0%, #f7f9fc 52%, #e8f7f2 100%);
}

.login-card {
  width: min(100%, 28rem);
  padding: 2.5rem;
  border: 1px solid #dce4ef;
  border-radius: 1rem;
  background: rgb(255 255 255 / 94%);
  box-shadow: 0 1.5rem 4rem rgb(25 43 70 / 12%);
}

.brand-mark {
  display: grid;
  place-items: center;
  width: 3rem;
  height: 3rem;
  border-radius: .75rem;
  color: white;
  background: #176b5b;
  font-weight: 800;
}

.eyebrow {
  margin: 1.25rem 0 .4rem;
  color: #176b5b;
  font-size: .72rem;
  font-weight: 800;
  letter-spacing: .12em;
}

h1 { margin: 0; font-size: 1.8rem; }
.intro { margin: .65rem 0 1.7rem; color: #526174; line-height: 1.6; }
form { display: grid; gap: .65rem; }
label { margin-top: .4rem; font-weight: 700; }
input {
  min-height: 2.8rem;
  padding: 0 .85rem;
  border: 1px solid #b9c5d3;
  border-radius: .55rem;
  font: inherit;
}
input:focus { outline: 3px solid rgb(23 107 91 / 20%); border-color: #176b5b; }
button {
  min-height: 2.9rem;
  margin-top: .75rem;
  border: 0;
  border-radius: .55rem;
  color: white;
  background: #176b5b;
  font: inherit;
  font-weight: 800;
  cursor: pointer;
}
button:disabled { cursor: wait; opacity: .7; }
.error { margin: .35rem 0 0; color: #a12626; }
.security-note { margin: 1.35rem 0 0; color: #6a7686; font-size: .82rem; }
</style>
