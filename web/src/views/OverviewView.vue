<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, Teleport, watch } from 'vue'
import { RouterLink } from 'vue-router'
import PrimitiveGlyph from '../components/PrimitiveGlyph.vue'
import {
  apiFetch,
  hudData,
  NotFoundError,
  sessionState,
  subscribePulse,
  unitRevokePath,
  type DirectoryListResponse,
  type DirectorySummary,
  type OverviewKPIs,
  type OverviewResponse,
  type RadarItem,
  type RevokeResponse,
} from '../api/client'

type GlyphKind = 'signal' | 'gate' | 'timeout' | 'neuron' | 'judge' | 'task' | 'reflex'

interface DirectoryNode {
  directory: DirectorySummary
  depth: number
  children: DirectoryNode[]
}

interface DurationAnchor {
  base: number
  at: number
}

function zeroKPIs(): OverviewKPIs {
  return {
    active_units: 0,
    in_flight_instances: 0,
    pending_triage_actions: 0,
    active_cooldowns: 0,
    expired_timeouts: 0,
  }
}

const directories = ref<DirectorySummary[]>([])
const kpis = ref<OverviewKPIs>(zeroKPIs())
const inFlight = ref<RadarItem[]>([])
const selectedDir = ref('/')
const selectedItem = ref<RadarItem | null>(null)
const treeCollapsed = ref(false)
const collapsedBranches = ref<string[]>([])
const revokeOpen = ref(false)
const confirmUnitID = ref('')
const revokeReason = ref('')
const revokeError = ref('')
const revokeConfirmInput = ref<HTMLInputElement | null>(null)
const revokeTrigger = ref<HTMLButtonElement | null>(null)
const now = ref(Date.now())

let overviewTimer: ReturnType<typeof setTimeout> | null = null
let unsubscribePulse: (() => void) | null = null
let durationTimer: ReturnType<typeof setInterval> | null = null
let resyncTimer: ReturnType<typeof setInterval> | null = null
let overviewRequestID = 0
let directoryRequestID = 0
let durationAnchors = new Map<string, DurationAnchor>()

function parentDirectoryPath(path: string): string | null {
  if (!path || path === '/') return null
  const trimmed = path.endsWith('/') ? path.slice(0, -1) : path
  const index = trimmed.lastIndexOf('/')
  if (index <= 0) return '/'
  return trimmed.slice(0, index)
}

function buildDirectoryForest(list: DirectorySummary[]): DirectoryNode[] {
  const sorted = [...list].sort((left, right) => left.path.localeCompare(right.path))
  const nodes = new Map<string, DirectoryNode>()
  for (const directory of sorted) {
    nodes.set(directory.path, { directory, depth: 0, children: [] })
  }
  const roots: DirectoryNode[] = []
  for (const directory of sorted) {
    const node = nodes.get(directory.path)!
    const parentPath = parentDirectoryPath(directory.path)
    const parent = parentPath ? nodes.get(parentPath) : undefined
    if (parent && parent !== node) {
      parent.children.push(node)
    } else {
      roots.push(node)
    }
  }
  const assignDepth = (entries: DirectoryNode[], depth: number) => {
    for (const entry of entries) {
      entry.depth = depth
      assignDepth(entry.children, depth + 1)
    }
  }
  assignDepth(roots, 0)
  return roots
}

function isBranchCollapsed(path: string): boolean {
  return collapsedBranches.value.includes(path)
}

function toggleBranch(path: string) {
  collapsedBranches.value = isBranchCollapsed(path)
    ? collapsedBranches.value.filter(entry => entry !== path)
    : [...collapsedBranches.value, path]
}

function flattenForest(roots: DirectoryNode[]): Array<{ node: DirectoryNode; hasChildren: boolean }> {
  const visible: Array<{ node: DirectoryNode; hasChildren: boolean }> = []
  const walk = (entries: DirectoryNode[]) => {
    for (const node of entries) {
      visible.push({ node, hasChildren: node.children.length > 0 })
      if (!isBranchCollapsed(node.directory.path)) walk(node.children)
    }
  }
  walk(roots)
  return visible
}

const rootDirectoryRecord = computed(() => directories.value.find(entry => entry.path === '/') ?? null)
const directoryForest = computed(() => buildDirectoryForest(directories.value.filter(entry => entry.path !== '/')))
const visibleDirectoryNodes = computed(() => flattenForest(directoryForest.value))

const sortedRadar = computed(() =>
  [...inFlight.value].sort((left, right) => right.urgency_rank - left.urgency_rank),
)

const kpiCards = computed(() => [
  { key: 'active_units', label: 'ACTIVE 神经单元', value: kpis.value.active_units },
  { key: 'in_flight_instances', label: '在途实例', value: kpis.value.in_flight_instances },
  { key: 'pending_triage_actions', label: '待人工裁决', value: kpis.value.pending_triage_actions },
  { key: 'active_cooldowns', label: '绝对不应期', value: kpis.value.active_cooldowns },
  { key: 'expired_timeouts', label: '超时告警', value: kpis.value.expired_timeouts },
])

const canOperateSelected = computed(() => {
  const item = selectedItem.value
  if (!item) return false
  if (item.can_operate !== undefined && item.can_operate !== null) return item.can_operate
  const directory = directories.value.find(entry => entry.path === item.dir_path)
  return directory?.can_operate ?? false
})

const revokeValid = computed(() => {
  const item = selectedItem.value
  if (!item) return false
  return confirmUnitID.value === item.unit_id && Array.from(revokeReason.value.trim()).length >= 4
})

function clearOverviewTimer() {
  if (overviewTimer !== null) {
    clearTimeout(overviewTimer)
    overviewTimer = null
  }
}

function formatDuration(ms: number): string {
  const totalSeconds = Math.max(1, Math.ceil(ms / 1000))
  const minutes = Math.floor(totalSeconds / 60)
  const seconds = totalSeconds % 60
  return `${String(minutes).padStart(2, '0')}:${String(seconds).padStart(2, '0')}`
}

function visibilityLabel(visibility: string): string {
  if (visibility === 'private') return '私有'
  if (visibility === 'internal') return '内部'
  return '公开'
}

function isSelected(item: RadarItem): boolean {
  const current = selectedItem.value
  return current !== null && current.unit_id === item.unit_id && current.resource_key === item.resource_key
}

function visibilityClass(visibility: string): string {
  return `vis-${visibility}`
}

function isLocked(directory: DirectorySummary): boolean {
  return directory.effective_visibility === 'private' || directory.visibility === 'private' || directory.vault_fence
}

function itemKey(item: RadarItem): string {
  return `${item.unit_id}\u0000${item.resource_key}`
}

function reconcileDurationAnchors(items: RadarItem[], receivedAt: number) {
  const next = new Map<string, DurationAnchor>()
  for (const item of items) {
    const timeout = item.timeout_state.remaining_ms ?? 0
    if (timeout > 0 && (item.timeout_state.phase ?? '').toUpperCase() !== 'EXPIRED') {
      next.set(`timeout:${itemKey(item)}`, { base: timeout, at: receivedAt })
    }
    const cooldown = item.reflex_state.cooldown_remaining_ms ?? 0
    if (cooldown > 0) {
      next.set(`cooldown:${itemKey(item)}`, { base: cooldown, at: receivedAt })
    }
  }
  durationAnchors = next
}

function remainingDuration(prefix: 'timeout' | 'cooldown', item: RadarItem, fallback: number): number {
  const anchor = durationAnchors.get(`${prefix}:${itemKey(item)}`)
  if (!anchor) return fallback
  return Math.max(0, anchor.base - Math.max(0, now.value - anchor.at))
}

function timeoutRemaining(item: RadarItem): number {
  return remainingDuration('timeout', item, item.timeout_state.remaining_ms ?? 0)
}

function cooldownRemaining(item: RadarItem): number {
  return remainingDuration('cooldown', item, item.reflex_state.cooldown_remaining_ms ?? 0)
}

function statusInfo(item: RadarItem): { label: string; className: string } {
  const reflex = (item.reflex_state.phase ?? '').toUpperCase()
  const timeout = (item.timeout_state.phase ?? '').toUpperCase()
  const cooldown = cooldownRemaining(item)
  const suppressed = item.reflex_state.suppressed_cooldown_count ?? 0
  if (reflex === 'MANUAL_REVIEW' || reflex === 'UNKNOWN') {
    return { label: `${reflex} 待人工裁决`, className: 'sig-crimson' }
  }
  if (timeout === 'EXPIRED') return { label: 'EXPIRED 超时', className: 'sig-crimson' }
  if (reflex === 'RECONCILING') return { label: 'RECONCILING 对账中', className: 'sig-amber' }
  if (cooldown > 0) {
    return { label: `COOLDOWN CD ${formatDuration(cooldown)} 抑制 ${suppressed}`, className: 'sig-amber' }
  }
  if (reflex === 'DISPATCHED') return { label: 'DISPATCHED 执行中', className: 'sig-ice' }
  if (timeout === 'ARMED') {
    return { label: `ARMED ${formatDuration(timeoutRemaining(item))}`, className: 'sig-ice' }
  }
  const slots = item.gate_slots
  if (slots.total > 0 && slots.filled < slots.total) {
    return { label: `GATE ${slots.filled}/${slots.total}`, className: 'sig-ice' }
  }
  return { label: 'IDLE', className: 'sig-ash' }
}

function glyphInfo(item: RadarItem): { kind: GlyphKind; state: string; cooldownRemainingMs: number } {
  const reflex = (item.reflex_state.phase ?? '').toUpperCase()
  const timeout = (item.timeout_state.phase ?? '').toUpperCase()
  const cooldown = cooldownRemaining(item)
  if (cooldown > 0) {
    return { kind: 'reflex', state: 'COOLDOWN', cooldownRemainingMs: cooldown }
  }
  if (['MANUAL_REVIEW', 'UNKNOWN', 'RECONCILING', 'DISPATCHED'].includes(reflex)) {
    return { kind: 'reflex', state: reflex, cooldownRemainingMs: 0 }
  }
  if (timeout === 'EXPIRED' || timeout === 'ARMED') {
    return { kind: 'timeout', state: timeout, cooldownRemainingMs: 0 }
  }
  const slots = item.gate_slots
  if (slots.total > 0 && slots.filled < slots.total) {
    return { kind: 'gate', state: 'GATE', cooldownRemainingMs: 0 }
  }
  return { kind: 'signal', state: 'IDLE', cooldownRemainingMs: 0 }
}

function clearRevokeDraft() {
  revokeOpen.value = false
  confirmUnitID.value = ''
  revokeReason.value = ''
  revokeError.value = ''
}

function operationAllowed(item: RadarItem): boolean {
  if (item.can_operate !== undefined && item.can_operate !== null) return item.can_operate
  return directories.value.find(entry => entry.path === item.dir_path)?.can_operate ?? false
}

function reconcileSelection() {
  const current = selectedItem.value
  if (!current) return
  const match = inFlight.value.find(item => item.unit_id === current.unit_id && item.resource_key === current.resource_key)
  if (!match) {
    selectedItem.value = null
    clearRevokeDraft()
    return
  }
  selectedItem.value = match
  if (!operationAllowed(match)) clearRevokeDraft()
}

function applyOverview(response: OverviewResponse, dir: string) {
  const receivedAt = Date.now()
  now.value = receivedAt
  kpis.value = response.kpis
  const sorted = [...response.in_flight].sort((left, right) => right.urgency_rank - left.urgency_rank)
  inFlight.value = sorted
  reconcileDurationAnchors(sorted, receivedAt)
  if (dir === '/') {
    hudData.inFlight.splice(0, hudData.inFlight.length, ...sorted)
  }
  reconcileSelection()
}

async function loadDirectories(epoch: number) {
  const requestID = ++directoryRequestID
  try {
    const response = await apiFetch<DirectoryListResponse>('/api/v1/directories')
    if (epoch !== sessionState.epoch || requestID !== directoryRequestID) return
    directories.value = response.directories
    hudData.directories.splice(0, hudData.directories.length, ...response.directories)
    hudData.archivedUnitCount = response.archived_unit_count
    reconcileSelection()
  } catch (error) {
    if (epoch !== sessionState.epoch || requestID !== directoryRequestID) return
    if (error instanceof NotFoundError) {
      directories.value = []
      hudData.directories.splice(0)
    }
  }
}

async function loadOverview(dir: string, epoch: number) {
  const requestID = ++overviewRequestID
  const isCurrent = () => epoch === sessionState.epoch
    && requestID === overviewRequestID
    && selectedDir.value === dir
  try {
    const query = new URLSearchParams({ dir }).toString()
    const response = await apiFetch<OverviewResponse>(`/api/v1/overview?${query}`)
    if (!isCurrent()) return
    applyOverview(response, dir)
  } catch (error) {
    if (!isCurrent()) return
    if (error instanceof NotFoundError && dir !== '/') {
      selectedDir.value = '/'
      selectedItem.value = null
      clearRevokeDraft()
      kpis.value = zeroKPIs()
      inFlight.value = []
      durationAnchors = new Map()
      await loadOverview('/', epoch)
      return
    }
    if (error instanceof NotFoundError) {
      kpis.value = zeroKPIs()
      inFlight.value = []
      selectedItem.value = null
      clearRevokeDraft()
      if (dir === '/') hudData.inFlight.splice(0)
    }
  }
}

function resetForIdentity() {
  clearOverviewTimer()
  directories.value = []
  kpis.value = zeroKPIs()
  inFlight.value = []
  selectedDir.value = '/'
  selectedItem.value = null
  collapsedBranches.value = []
  durationAnchors = new Map()
  clearRevokeDraft()
}

async function selectDirectory(path: string) {
  if (selectedDir.value !== path) {
    kpis.value = zeroKPIs()
    inFlight.value = []
    durationAnchors = new Map()
  }
  selectedDir.value = path
  selectedItem.value = null
  clearRevokeDraft()
  await loadOverview(path, sessionState.epoch)
}

function selectItem(item: RadarItem) {
  selectedItem.value = item
  clearRevokeDraft()
}

function openRevoke() {
  if (!canOperateSelected.value || !selectedItem.value) return
  revokeOpen.value = true
  confirmUnitID.value = ''
  revokeReason.value = ''
  revokeError.value = ''
  void nextTick(() => revokeConfirmInput.value?.focus())
}

function cancelRevoke() {
  clearRevokeDraft()
  void nextTick(() => revokeTrigger.value?.focus())
}

function onRevokeKeydown(event: KeyboardEvent) {
  if (event.key === 'Escape' && revokeOpen.value) {
    event.preventDefault()
    event.stopPropagation()
    cancelRevoke()
  }
}

async function submitRevoke() {
  const item = selectedItem.value
  if (!item || !revokeValid.value) return
  const epoch = sessionState.epoch
  const reason = revokeReason.value.trim()
  try {
    await apiFetch<RevokeResponse>(unitRevokePath(item.unit_id), {
      method: 'POST',
      body: JSON.stringify({ confirm_unit_id: confirmUnitID.value, reason }),
    })
    if (epoch !== sessionState.epoch) return
    clearRevokeDraft()
    selectedItem.value = null
    await loadOverview(selectedDir.value, epoch)
  } catch (error) {
    revokeError.value = error instanceof Error ? error.message : '撤权失败'
  }
}

watch(() => sessionState.epoch, () => {
  resetForIdentity()
}, { flush: 'sync' })

watch(() => sessionState.ready, (ready) => {
  if (!ready) return
  const epoch = sessionState.epoch
  void loadDirectories(epoch)
  void loadOverview(selectedDir.value, epoch)
}, { immediate: true })

watch(() => sessionState.resyncToken, () => {
  if (!sessionState.ready) return
  const epoch = sessionState.epoch
  void loadDirectories(epoch)
  void loadOverview(selectedDir.value, epoch)
})

onMounted(() => {
  now.value = Date.now()
  durationTimer = setInterval(() => {
    now.value = Date.now()
  }, 250)
  resyncTimer = setInterval(() => {
    if (!sessionState.ready) return
    const epoch = sessionState.epoch
    void loadDirectories(epoch)
    void loadOverview(selectedDir.value, epoch)
  }, 30_000)
  window.addEventListener('keydown', onRevokeKeydown)
  unsubscribePulse = subscribePulse(() => {
    clearOverviewTimer()
    const epoch = sessionState.epoch
    overviewTimer = setTimeout(() => {
      overviewTimer = null
      if (epoch !== sessionState.epoch || !sessionState.ready) return
      void loadOverview(selectedDir.value, epoch)
    }, 300)
  })
})

onBeforeUnmount(() => {
  unsubscribePulse?.()
  unsubscribePulse = null
  clearOverviewTimer()
  if (durationTimer !== null) {
    clearInterval(durationTimer)
    durationTimer = null
  }
  if (resyncTimer !== null) {
    clearInterval(resyncTimer)
    resyncTimer = null
  }
  window.removeEventListener('keydown', onRevokeKeydown)
})
</script>

<template>
  <div class="overview-layout">
    <aside class="directory-tree" aria-label="目录范围筛选">
      <button type="button" data-testid="tree-toggle" @click="treeCollapsed = !treeCollapsed">
        {{ treeCollapsed ? '展开目录树' : '折叠目录树' }}
      </button>
      <div v-if="!treeCollapsed" class="directory-tree-list" role="tree" aria-label="目录范围">
        <div
          class="directory-tree-node"
          role="treeitem"
          aria-level="1"
          :aria-selected="selectedDir === '/' ? 'true' : 'false'"
          :data-depth="0"
        >
          <span class="tree-branch-spacer" aria-hidden="true" />
          <button
            type="button"
            class="directory-node"
            :class="rootDirectoryRecord ? visibilityClass(rootDirectoryRecord.effective_visibility) : 'vis-all'"
            role="option"
            data-testid="all-directories"
            data-directory-path="/"
            :aria-current="selectedDir === '/' ? 'true' : undefined"
            @click="selectDirectory('/')"
          >
            <span class="directory-box">□</span>
            <span>全部目录</span>
            <span class="muted mono">/</span>
            <template v-if="rootDirectoryRecord">
              <span class="muted">{{ visibilityLabel(rootDirectoryRecord.effective_visibility) }}</span>
              <span class="mono">×{{ rootDirectoryRecord.active_unit_count }}</span>
              <span v-if="isLocked(rootDirectoryRecord)" class="directory-padlock" data-testid="directory-padlock" aria-label="已锁定">🔒</span>
              <span v-if="isLocked(rootDirectoryRecord)" class="directory-lock" data-testid="directory-lock" />
            </template>
          </button>
        </div>

        <div
          v-for="entry in visibleDirectoryNodes"
          :key="entry.node.directory.path"
          class="directory-tree-node"
          role="treeitem"
          :aria-level="entry.node.depth + 2"
          :aria-expanded="entry.hasChildren ? !isBranchCollapsed(entry.node.directory.path) : undefined"
          :data-depth="entry.node.depth + 1"
          :style="{ paddingLeft: `${(entry.node.depth + 1) * 14}px` }"
        >
          <button
            v-if="entry.hasChildren"
            type="button"
            class="tree-branch-toggle"
            data-testid="tree-branch-toggle"
            :aria-label="isBranchCollapsed(entry.node.directory.path) ? '展开分支' : '折叠分支'"
            @click="toggleBranch(entry.node.directory.path)"
          >{{ isBranchCollapsed(entry.node.directory.path) ? '▸' : '▾' }}</button>
          <span v-else class="tree-branch-spacer" aria-hidden="true" />
          <button
            type="button"
            class="directory-node"
            :class="visibilityClass(entry.node.directory.effective_visibility)"
            :data-directory-path="entry.node.directory.path"
            :data-visibility="entry.node.directory.effective_visibility"
            :aria-current="selectedDir === entry.node.directory.path ? 'true' : undefined"
            @click="selectDirectory(entry.node.directory.path)"
          >
            <span class="directory-box">□</span>
            <span class="mono">{{ entry.node.directory.path }}</span>
            <span class="muted">{{ visibilityLabel(entry.node.directory.effective_visibility) }}</span>
            <span class="mono">×{{ entry.node.directory.active_unit_count }}</span>
            <span v-if="isLocked(entry.node.directory)" class="directory-padlock" data-testid="directory-padlock" aria-label="已锁定">🔒</span>
            <span v-if="isLocked(entry.node.directory)" class="directory-lock" data-testid="directory-lock" />
          </button>
        </div>
      </div>
    </aside>

    <section class="overview-main">
      <div class="kpi-grid">
        <div
          v-for="card in kpiCards"
          :key="card.key"
          class="kpi-card"
          data-testid="kpi-card"
          :data-kpi="card.key"
        >
          <span class="secondary">{{ card.label }}</span>
          <strong class="tabular">{{ card.value }}</strong>
        </div>
      </div>

      <h2 class="mono">运行到一半实例雷达 · {{ selectedDir }}</h2>
      <div class="radar-list">
        <div
          v-for="item in sortedRadar"
          :key="`${item.unit_id}:${item.resource_key}`"
          class="radar-row"
          :class="{ selected: isSelected(item), 'cooldown-row': cooldownRemaining(item) > 0 }"
          data-testid="radar-row"
          :data-unit-id="item.unit_id"
          :data-resource-key="item.resource_key"
          @click="selectItem(item)"
        >
          <template v-if="isSelected(item)">
            <span class="reticle-corner" data-reticle-corner="top-left" />
            <span class="reticle-corner" data-reticle-corner="top-right" />
            <span class="reticle-corner" data-reticle-corner="bottom-left" />
            <span class="reticle-corner" data-reticle-corner="bottom-right" />
          </template>
          <span
            class="radar-status"
            :class="statusInfo(item).className"
            data-testid="radar-status"
          >{{ statusInfo(item).label }}</span>
          <PrimitiveGlyph
            :kind="glyphInfo(item).kind"
            :state="glyphInfo(item).state"
            :cooldown-remaining-ms="glyphInfo(item).cooldownRemainingMs"
          />
          <span class="mono">{{ item.unit_id }}</span>
          <span class="secondary mono">{{ item.resource_key }}</span>
          <span class="muted mono">{{ item.dir_path }}</span>
        </div>
      </div>
    </section>

    <Teleport defer to="#hud-inspector-slot">
      <div class="inspector-body">
        <template v-if="selectedItem">
          <div class="inspector-section" data-testid="inspector-identity">
            <span class="mono">{{ selectedItem.unit_id }}</span>
            <span class="secondary mono">{{ selectedItem.resource_key }}</span>
            <span class="muted mono">{{ selectedItem.dir_path }}</span>
          </div>
          <div v-if="selectedItem.gate_slots.total > 0" class="inspector-section" data-testid="inspector-gate">
            <span class="secondary">半格条件门</span>
            <span class="mono">{{ selectedItem.gate_slots.filled }} / {{ selectedItem.gate_slots.total }}</span>
            <span v-if="selectedItem.gate_slots.missing_slots?.length" class="crimson">
              缺失槽位：{{ selectedItem.gate_slots.missing_slots.join(', ') }}
            </span>
          </div>
          <div v-if="selectedItem.timeout_state.phase" class="inspector-section" data-testid="inspector-timeout">
            <span class="secondary">持续超时 · {{ selectedItem.timeout_state.phase }}</span>
            <span v-if="timeoutRemaining(selectedItem) > 0" class="mono amber" data-testid="inspector-timeout-remaining">
              剩余 {{ formatDuration(timeoutRemaining(selectedItem)) }}
            </span>
          </div>
          <div
            v-if="selectedItem.reflex_state.phase || cooldownRemaining(selectedItem) > 0"
            class="inspector-section"
            data-testid="inspector-reflex"
          >
            <span class="secondary">外部动作 · {{ selectedItem.reflex_state.phase || 'COOLDOWN' }}</span>
            <template v-if="cooldownRemaining(selectedItem) > 0">
              <span class="mono amber" data-testid="inspector-cooldown">
                绝对不应期 {{ formatDuration(cooldownRemaining(selectedItem)) }}
              </span>
              <span class="mono amber">抑制 {{ selectedItem.reflex_state.suppressed_cooldown_count ?? 0 }}</span>
            </template>
          </div>
          <div class="inspector-actions">
            <RouterLink :to="{ path: '/topology', query: { unit: selectedItem.unit_id, instance: selectedItem.resource_key } }">
              跳转拓扑透视
            </RouterLink>
            <button
              v-if="canOperateSelected"
              ref="revokeTrigger"
              type="button"
              data-testid="revoke-open"
              @click="openRevoke"
            >紧急撤权</button>
          </div>
        </template>
        <div v-else class="muted" data-testid="inspector-empty">选择一条在途实例查看缺失槽位、不应期与撤权操作。</div>
      </div>
    </Teleport>

    <div
      v-if="revokeOpen && selectedItem"
      class="token-dialog-backdrop"
      data-testid="revoke-backdrop"
      @click.self="cancelRevoke"
    >
      <div
        class="revoke-dialog"
        data-testid="revoke-dialog"
        role="dialog"
        aria-modal="true"
        aria-label="紧急撤权确认"
        @keydown.escape.stop="cancelRevoke"
      >
        <h2 class="mono crimson">紧急撤权二次确认</h2>
        <form @submit.prevent="submitRevoke">
          <label class="secondary">输入精确 unit_id：{{ selectedItem.unit_id }}</label>
          <input ref="revokeConfirmInput" v-model="confirmUnitID" name="confirm_unit_id" autocomplete="off" />
          <label class="secondary">审计理由（至少 4 个字符）</label>
          <textarea v-model="revokeReason" name="reason" rows="3" />
          <span v-if="revokeError" class="crimson">{{ revokeError }}</span>
          <button type="submit" :disabled="!revokeValid">确认紧急撤权</button>
          <button type="button" data-testid="revoke-cancel" @click="cancelRevoke">取消</button>
        </form>
      </div>
    </div>
  </div>
</template>
