<script setup lang="ts">
import { onBeforeUnmount, ref } from 'vue'
import { RouterView } from 'vue-router'
import TopHudShell from './components/TopHudShell.vue'
import { sessionState, startSession, switchBearerToken, switchToDevOwner, teardownPulse } from './api/client'

const tokenInput = ref('')

void startSession()

onBeforeUnmount(() => {
  teardownPulse()
})

async function submitToken() {
  const token = tokenInput.value.trim()
  if (!token) return
  await switchBearerToken(token)
}

async function recoverLocalOwner() {
  tokenInput.value = ''
  await switchToDevOwner()
}
</script>

<template>
  <TopHudShell>
    <RouterView />
    <div v-if="sessionState.authRequired" class="token-dialog-backdrop">
      <div class="token-dialog" data-testid="token-dialog" role="dialog" aria-modal="true" aria-label="Bearer Token 验证">
        <h2 class="mono">需要 Bearer Token</h2>
        <p class="secondary">当前控制面未授予本机免登权限，请输入有效令牌以建立权限裁剪会话。</p>
        <form @submit.prevent="submitToken">
          <input
            v-model="tokenInput"
            type="password"
            name="token"
            autocomplete="off"
            placeholder="Bearer Token"
          />
          <button type="submit">验证令牌</button>
        </form>
        <button type="button" data-testid="token-dev-owner" @click="recoverLocalOwner">
          清除令牌并以本机 Owner 重试
        </button>
      </div>
    </div>
  </TopHudShell>
</template>
