<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { RouterLink, useRouter } from 'vue-router'
import {
  apiFetch,
  authState,
  hudData,
  pulseState,
  sessionState,
  switchBearerToken,
  switchToDevOwner,
  switchViewpoint,
  type DirectoryListResponse,
  type OverviewResponse,
  type PrincipalType,
} from '../api/client'

const router = useRouter()
const searchOpen = ref(false)
const searchQuery = ref('')
const viewpointOpen = ref(false)
const viewpointType = ref<PrincipalType>('user')
const viewpointID = ref('')
const bearerInput = ref('')
const pulseExpanded = ref(false)
const searchInput = ref<HTMLInputElement | null>(null)
let searchRequestID = 0

const workspaces = [
  { label: '神经总览', to: '/', path: '/' },
  { label: '反射拓扑', to: '/topology', path: '/topology' },
  { label: '动作与裁决', to: '/actions', path: '/actions' },
  { label: '托管神经与目录', to: '/directories', path: '/directories' },
] as const

interface SearchResult {
  key: string
  label: string
  kind: 'workspace' | 'directory' | 'instance'
  to: string
  query?: Record<string, string>
}

const principalLabel = computed(() => {
  const who = authState.whoami
  if (!who) return authState.mode === 'bearer' ? 'Bearer 待验证' : '本机视角'
  const marker = who.principal.type === 'agent' ? '▲' : '■'
  return `${marker} ${who.principal.id}`
})

const dbDriver = computed(() => authState.whoami?.db_driver ?? 'sqlite')

const devModeAvailable = computed(() => authState.whoami?.dev_mode === true)

const viewpointAvailable = computed(() => {
  const who = authState.whoami
  return who?.dev_mode === true && who?.allow_viewpoint_switch === true
})

const searchResults = computed<SearchResult[]>(() => {
  const query = searchQuery.value.trim().toLowerCase()
  if (!query) return workspaces.map(workspace => ({
    key: `ws:${workspace.to}`,
    label: `${workspace.label} · ${workspace.path}`,
    kind: 'workspace' as const,
    to: workspace.to,
  }))
  const results: SearchResult[] = []
  for (const workspace of workspaces) {
    if (workspace.label.toLowerCase().includes(query) || workspace.path.toLowerCase().includes(query)) {
      results.push({
        key: `ws:${workspace.to}`,
        label: `${workspace.label} · ${workspace.path}`,
        kind: 'workspace',
        to: workspace.to,
      })
    }
  }
  for (const directory of hudData.directories) {
    if (`${directory.path} ${directory.visibility} ${directory.effective_visibility}`.toLowerCase().includes(query)) {
      results.push({
        key: `dir:${directory.path}`,
        label: `${directory.path} · ${directory.visibility}`,
        kind: 'directory',
        to: '/directories',
      })
    }
  }
  for (const item of hudData.inFlight) {
    const haystack = `${item.unit_id} ${item.resource_key} ${item.dir_path}`.toLowerCase()
    if (haystack.includes(query)) {
      results.push({
        key: `inst:${item.unit_id}:${item.resource_key}`,
        label: `${item.unit_id} · ${item.resource_key} · ${item.dir_path}`,
        kind: 'instance',
        to: '/topology',
        query: { unit: item.unit_id, instance: item.resource_key },
      })
    }
  }
  return results
})

function openSearch() {
  searchOpen.value = true
  void nextTick(() => {
    searchInput.value?.focus()
  })
}

function closeSearch() {
  searchOpen.value = false
  searchQuery.value = ''
}

function onKeydown(event: KeyboardEvent) {
  if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
    event.preventDefault()
    openSearch()
    return
  }
  if (event.key === 'Escape' && searchOpen.value) {
    closeSearch()
  }
}

async function loadSearchIndex() {
  if (!sessionState.ready) return
  const epoch = sessionState.epoch
  const requestID = ++searchRequestID
  const [directoriesResult, overviewResult] = await Promise.allSettled([
    apiFetch<DirectoryListResponse>('/api/v1/directories'),
    apiFetch<OverviewResponse>('/api/v1/overview?dir=/'),
  ])
  if (epoch !== sessionState.epoch || requestID !== searchRequestID) return
  if (directoriesResult.status === 'fulfilled') {
    hudData.directories.splice(0, hudData.directories.length, ...directoriesResult.value.directories)
    hudData.archivedUnitCount = directoriesResult.value.archived_unit_count
  }
  if (overviewResult.status === 'fulfilled') {
    hudData.inFlight.splice(0, hudData.inFlight.length, ...overviewResult.value.in_flight)
  }
}

async function chooseResult(result: SearchResult) {
  closeSearch()
  if (result.query) {
    await router.push({ path: result.to, query: result.query })
  } else {
    await router.push(result.to)
  }
}

async function applyViewpoint() {
  if (!viewpointAvailable.value) return
  const id = viewpointID.value.trim()
  if (!id) return
  const type = viewpointType.value
  viewpointOpen.value = false
  await switchViewpoint(type, id)
}

async function applyBearer() {
  const token = bearerInput.value.trim()
  if (!token) return
  viewpointOpen.value = false
  await switchBearerToken(token)
}

async function resetDevOwner() {
  if (!devModeAvailable.value) return
  viewpointOpen.value = false
  await switchToDevOwner()
}

watch(
  [() => sessionState.ready, () => sessionState.epoch],
  ([ready]) => {
    if (!ready) return
    void loadSearchIndex()
  },
  { immediate: true },
)

watch(() => sessionState.resyncToken, () => {
  if (sessionState.ready) void loadSearchIndex()
})

onMounted(() => {
  window.addEventListener('keydown', onKeydown)
})

onBeforeUnmount(() => {
  window.removeEventListener('keydown', onKeydown)
})
</script>

<template>
  <div class="hud-shell">
    <header class="hud-header">
      <span class="hud-brand">▽ NERV // 自主神经中枢</span>
      <nav class="hud-nav" aria-label="工作区导航">
        <RouterLink v-for="workspace in workspaces" :key="workspace.to" :to="workspace.to">
          {{ workspace.label }}
        </RouterLink>
      </nav>
      <span class="hud-header-spacer" />
      <button type="button" data-testid="search-trigger" class="mono" @click="openSearch">⌘K 检索</button>
      <div class="hud-viewpoint">
        <button type="button" data-testid="viewpoint-toggle" @click="viewpointOpen = !viewpointOpen">
          {{ principalLabel }}
        </button>
        <div v-if="viewpointOpen" class="hud-viewpoint-panel">
          <form v-if="viewpointAvailable" data-testid="viewpoint-form" @submit.prevent="applyViewpoint">
            <label class="secondary">视角主体类型</label>
            <select v-model="viewpointType" name="act_as_type">
              <option value="user">user</option>
              <option value="agent">agent</option>
            </select>
            <label class="secondary">视角主体 ID</label>
            <input v-model="viewpointID" name="act_as_id" autocomplete="off" />
            <button type="submit">切换视角</button>
          </form>
          <form data-testid="bearer-form" @submit.prevent="applyBearer">
            <label class="secondary">Bearer Token</label>
            <input v-model="bearerInput" type="password" name="bearer_token" autocomplete="off" />
            <button type="submit">验证令牌</button>
          </form>
          <button
            v-if="devModeAvailable"
            type="button"
            data-testid="dev-owner-reset"
            @click="resetDevOwner"
          >恢复本机 Owner</button>
        </div>
      </div>
      <span class="hud-header-meta">DB: {{ dbDriver }}</span>
    </header>

    <div v-if="searchOpen" class="hud-search-overlay" data-testid="search-overlay">
      <input
        ref="searchInput"
        v-model="searchQuery"
        data-testid="search-input"
        type="search"
        placeholder="检索目录、神经单元、实例与工作区…"
        autocomplete="off"
        @keydown.escape.stop="closeSearch"
      />
      <div class="hud-search-results" data-testid="search-results" role="listbox">
        <button
          v-for="result in searchResults"
          :key="result.key"
          type="button"
          role="option"
          class="hud-search-result"
          data-testid="search-result"
          @click="chooseResult(result)"
        >
          {{ result.label }}
        </button>
      </div>
    </div>

    <div class="hud-workspace">
      <main class="hud-content">
        <slot />
      </main>
      <aside
        id="hud-inspector-slot"
        class="hud-inspector"
        data-testid="inspector"
        aria-label="实例检视窗"
      >
        <slot name="inspector" />
      </aside>
    </div>

    <footer
      class="hud-pulse-drawer"
      :class="{ expanded: pulseExpanded }"
      data-testid="pulse-drawer"
    >
      <div class="hud-pulse-bar">
        <span class="mono">// /api/v1/ws 实时脉冲流 · {{ pulseState.events.length }}</span>
        <button type="button" data-testid="pulse-toggle" @click="pulseExpanded = !pulseExpanded">
          {{ pulseExpanded ? '收起' : '展开' }}
        </button>
      </div>
      <div class="hud-pulse-events">
        <div
          v-for="event in pulseState.events"
          :key="event.seq"
          class="hud-pulse-event"
          data-testid="pulse-event"
        >
          #{{ event.seq }} {{ event.kind }} {{ event.summary }} {{ event.dir_path }}
        </div>
      </div>
    </footer>
  </div>
</template>
