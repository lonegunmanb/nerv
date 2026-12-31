<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { RouterLink } from 'vue-router'
import {
  apiFetch,
  directoryQuery,
  hudData,
  NotFoundError,
  sessionState,
  type DirectoryDetail,
  type DirectoryListResponse,
  type DirectorySummary,
  type GrantView,
  type GrantsResponse,
  type MoveResponse,
  type PrincipalType,
  type Role,
  type Visibility,
} from '../api/client'

type TabID = 'units' | 'humans' | 'agents' | 'settings'

interface DirectoryNode {
  directory: DirectorySummary
  depth: number
  children: DirectoryNode[]
}

interface DetailBinding {
  epoch: number
  path: string
  generation: number
}

const tabs: readonly { id: TabID; label: string }[] = [
  { id: 'units', label: '▽ 目录内神经' },
  { id: 'humans', label: '■ 人类成员权限' },
  { id: 'agents', label: '▲ Agent / 令牌权限' },
  { id: 'settings', label: '⚙ 目录设置' },
]

const directories = ref<DirectorySummary[]>([])
const archivedCount = ref(0)
const selectedDir = ref<string | null>(null)
const detail = ref<DirectoryDetail | null>(null)
const detailBinding = ref<DetailBinding | null>(null)
const grants = ref<GrantsResponse | null>(null)
const grantsLoading = ref(false)
const activeTab = ref<TabID>('units')
const selectedUnitIDs = ref<string[]>([])
const anchorUnitID = ref<string | null>(null)
const draggedUnitIDs = ref<string[]>([])
const moveStatus = ref('')
const archiveOpen = ref(false)
const settingsVisibility = ref<Visibility>('public')
const settingsVaultFence = ref(false)
const humanPrincipalID = ref('')
const humanRole = ref<Role>('viewer')
const agentPrincipalID = ref('')
const agentRole = ref<'viewer' | 'operator'>('viewer')
const actionError = ref('')
const collapsedBranches = ref<string[]>([])

const selectionGeneration = ref(0)
let listRequestID = 0
let detailRequestID = 0
let grantsRequestID = 0

const selectionCurrent = computed(() => {
  const binding = detailBinding.value
  return binding !== null
    && detail.value !== null
    && binding.epoch === sessionState.epoch
    && binding.generation === selectionGeneration.value
    && binding.path === selectedDir.value
    && detail.value.path === selectedDir.value
    && detail.value.can_read !== false
})

const canGovern = computed(() => selectionCurrent.value && detail.value?.can_govern === true)

const settingsBound = computed(() =>
  selectionCurrent.value && detail.value !== null && detail.value.path === selectedDir.value,
)

const selectedSet = computed(() => new Set(selectedUnitIDs.value))

const units = computed(() => detail.value?.units ?? [])

const humanGrants = computed(() => {
  const current = grants.value
  if (!current) return [] as Array<GrantView & { origin: 'direct' | 'inherited' }>
  return [
    ...current.direct.filter(grant => grant.principal_type === 'user')
      .map(grant => ({ ...grant, origin: 'direct' as const })),
    ...current.inherited.filter(grant => grant.principal_type === 'user')
      .map(grant => ({ ...grant, origin: 'inherited' as const })),
  ]
})

const agentGrants = computed(() => {
  const current = grants.value
  if (!current) return [] as Array<GrantView & { origin: 'direct' | 'inherited' }>
  return [
    ...current.direct.filter(grant => grant.principal_type === 'agent')
      .map(grant => ({ ...grant, origin: 'direct' as const })),
    ...current.inherited.filter(grant => grant.principal_type === 'agent')
      .map(grant => ({ ...grant, origin: 'inherited' as const })),
  ]
})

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

const directoryForest = computed(() => buildDirectoryForest(directories.value))
const visibleDirectoryNodes = computed(() => flattenForest(directoryForest.value))

function visibilityLabel(visibility: string): string {
  if (visibility === 'private') return '私有'
  if (visibility === 'internal') return '内部'
  return '公开'
}

function visibilityClass(visibility: string): string {
  return `vis-${visibility}`
}

function isLocked(directory: DirectorySummary): boolean {
  return directory.effective_visibility === 'private'
    || directory.visibility === 'private'
    || directory.vault_fence
}

function selectionMatches(epoch: number, gen: number, path: string): boolean {
  return epoch === sessionState.epoch
    && gen === selectionGeneration.value
    && selectedDir.value === path
}

function clearGrants() {
  grantsRequestID += 1
  grants.value = null
  grantsLoading.value = false
}

function resetSettingsDraft() {
  settingsVisibility.value = 'public'
  settingsVaultFence.value = false
}

function resetForIdentity() {
  listRequestID += 1
  detailRequestID += 1
  selectionGeneration.value += 1
  directories.value = []
  archivedCount.value = 0
  selectedDir.value = null
  detail.value = null
  detailBinding.value = null
  clearGrants()
  activeTab.value = 'units'
  selectedUnitIDs.value = []
  anchorUnitID.value = null
  draggedUnitIDs.value = []
  moveStatus.value = ''
  archiveOpen.value = false
  collapsedBranches.value = []
  resetSettingsDraft()
  humanPrincipalID.value = ''
  humanRole.value = 'viewer'
  agentPrincipalID.value = ''
  agentRole.value = 'viewer'
  actionError.value = ''
}

function syncHudDirectories(list: DirectorySummary[], archived: number) {
  hudData.directories.splice(0, hudData.directories.length, ...list)
  hudData.archivedUnitCount = archived
}

function updateDirectorySummary(summary: Partial<DirectorySummary> & { path: string }) {
  directories.value = directories.value.map(entry =>
    entry.path === summary.path ? { ...entry, ...summary } : entry)
  hudData.directories.splice(0, hudData.directories.length, ...directories.value)
}

async function loadGrants(path: string, epoch: number, gen: number) {
  if (!detail.value || detail.value.path !== path || detail.value.can_govern !== true) return
  if (!selectionMatches(epoch, gen, path)) return
  const requestID = ++grantsRequestID
  grantsLoading.value = true
  try {
    const response = await apiFetch<GrantsResponse>(`/api/v1/directories/grants?${directoryQuery(path)}`)
    if (!selectionMatches(epoch, gen, path) || requestID !== grantsRequestID) return
    if (!detail.value || detail.value.path !== path || detail.value.can_govern !== true) return
    grants.value = response
  } catch (error) {
    if (!selectionMatches(epoch, gen, path) || requestID !== grantsRequestID) return
    if (error instanceof NotFoundError) grants.value = null
  } finally {
    if (selectionMatches(epoch, gen, path) && requestID === grantsRequestID) grantsLoading.value = false
  }
}

async function reconcileAfterDetail404(epoch: number, gen: number) {
  const requestID = ++listRequestID
  try {
    const response = await apiFetch<DirectoryListResponse>('/api/v1/directories')
    if (epoch !== sessionState.epoch || gen !== selectionGeneration.value || requestID !== listRequestID) return
    directories.value = response.directories
    archivedCount.value = response.archived_unit_count
    syncHudDirectories(response.directories, response.archived_unit_count)
    const first = response.directories[0] ?? null
    selectionGeneration.value += 1
    selectedDir.value = first?.path ?? null
    detail.value = null
    detailBinding.value = null
    clearGrants()
    resetSettingsDraft()
    selectedUnitIDs.value = []
    anchorUnitID.value = null
    if (first) {
      await loadDetail(first.path, epoch, false)
    }
  } catch {
    if (epoch !== sessionState.epoch || gen !== selectionGeneration.value || requestID !== listRequestID) return
    detail.value = null
    detailBinding.value = null
    clearGrants()
  }
}

async function loadDetail(path: string, epoch: number, allowRecover = true) {
  const gen = selectionGeneration.value
  const requestID = ++detailRequestID
  if (!selectionMatches(epoch, gen, path)) return
  try {
    const response = await apiFetch<DirectoryDetail>(`/api/v1/directories/detail?${directoryQuery(path)}`)
    if (!selectionMatches(epoch, gen, path) || requestID !== detailRequestID) return
    detail.value = response
    detailBinding.value = { epoch, path, generation: gen }
    selectedUnitIDs.value = []
    anchorUnitID.value = null
    settingsVisibility.value = response.visibility
    settingsVaultFence.value = response.vault_fence
    updateDirectorySummary({
      path: response.path,
      visibility: response.visibility,
      effective_visibility: response.effective_visibility,
      vault_fence: response.vault_fence,
      can_operate: response.can_operate,
      can_govern: response.can_govern,
    })
    clearGrants()
    if (response.can_govern && (activeTab.value === 'humans' || activeTab.value === 'agents')) {
      await loadGrants(path, epoch, gen)
    }
  } catch (error) {
    if (!selectionMatches(epoch, gen, path) || requestID !== detailRequestID) return
    if (error instanceof NotFoundError) {
      if (allowRecover) {
        await reconcileAfterDetail404(epoch, gen)
      } else {
        detail.value = null
        detailBinding.value = null
        clearGrants()
      }
    }
  }
}

async function refreshAuthoritative(path: string, epoch: number, gen: number) {
  detail.value = null
  detailBinding.value = null
  clearGrants()
  resetSettingsDraft()
  const requestID = ++listRequestID
  try {
    const response = await apiFetch<DirectoryListResponse>('/api/v1/directories')
    if (!selectionMatches(epoch, gen, path) || requestID !== listRequestID) return
    directories.value = response.directories
    archivedCount.value = response.archived_unit_count
    syncHudDirectories(response.directories, response.archived_unit_count)
  } catch {
    return
  }
  if (!selectionMatches(epoch, gen, path)) return
  await loadDetail(path, epoch, false)
}

async function loadDirectories(epoch: number) {
  const requestID = ++listRequestID
  try {
    const response = await apiFetch<DirectoryListResponse>('/api/v1/directories')
    if (epoch !== sessionState.epoch || requestID !== listRequestID) return
    directories.value = response.directories
    archivedCount.value = response.archived_unit_count
    syncHudDirectories(response.directories, response.archived_unit_count)
    const current = selectedDir.value
    const stillReadable = current !== null && response.directories.some(entry => entry.path === current)
    if (!stillReadable) {
      const first = response.directories[0] ?? null
      selectionGeneration.value += 1
      selectedDir.value = first?.path ?? null
      detail.value = null
      detailBinding.value = null
      clearGrants()
      resetSettingsDraft()
      selectedUnitIDs.value = []
      anchorUnitID.value = null
      if (first) await loadDetail(first.path, epoch, true)
    } else {
      await loadDetail(current!, epoch, true)
    }
  } catch (error) {
    if (epoch !== sessionState.epoch || requestID !== listRequestID) return
    if (error instanceof NotFoundError) {
      directories.value = []
      archivedCount.value = 0
      syncHudDirectories([], 0)
      selectionGeneration.value += 1
      selectedDir.value = null
      detail.value = null
      detailBinding.value = null
      clearGrants()
    }
  }
}

async function reloadAfterMove(epoch: number) {
  const requestID = ++listRequestID
  try {
    const response = await apiFetch<DirectoryListResponse>('/api/v1/directories')
    if (epoch !== sessionState.epoch || requestID !== listRequestID) return
    directories.value = response.directories
    archivedCount.value = response.archived_unit_count
    syncHudDirectories(response.directories, response.archived_unit_count)
  } catch {
    // Keep the current list when the summary refresh fails; detail still reloads below.
  }
  if (epoch !== sessionState.epoch) return
  const path = selectedDir.value
  if (path) await loadDetail(path, epoch, true)
}

async function selectDirectory(path: string) {
  selectionGeneration.value += 1
  selectedDir.value = path
  detail.value = null
  detailBinding.value = null
  clearGrants()
  resetSettingsDraft()
  activeTab.value = 'units'
  selectedUnitIDs.value = []
  anchorUnitID.value = null
  archiveOpen.value = false
  actionError.value = ''
  await loadDetail(path, sessionState.epoch, true)
}

function selectTab(tab: TabID) {
  activeTab.value = tab
  if ((tab === 'humans' || tab === 'agents') && canGovern.value && selectedDir.value) {
    const path = selectedDir.value
    if (!grants.value || grants.value.path !== path) {
      void loadGrants(path, sessionState.epoch, selectionGeneration.value)
    }
  }
}

function toggleUnitSelection(unitID: string, event: MouseEvent) {
  const ids = units.value.map(unit => unit.unit_id)
  const current = [...selectedUnitIDs.value]
  if (event.shiftKey && anchorUnitID.value) {
    const anchor = ids.indexOf(anchorUnitID.value)
    const target = ids.indexOf(unitID)
    if (anchor >= 0 && target >= 0) {
      const [left, right] = anchor <= target ? [anchor, target] : [target, anchor]
      selectedUnitIDs.value = ids.slice(left, right + 1)
      return
    }
  }
  if (event.ctrlKey || event.metaKey) {
    if (current.includes(unitID)) {
      selectedUnitIDs.value = current.filter(id => id !== unitID)
    } else {
      selectedUnitIDs.value = [...current, unitID]
    }
    anchorUnitID.value = unitID
    return
  }
  selectedUnitIDs.value = [unitID]
  anchorUnitID.value = unitID
}

function startDrag(unitID: string, event: DragEvent) {
  const ids = selectedUnitIDs.value.includes(unitID) ? [...selectedUnitIDs.value] : [unitID]
  draggedUnitIDs.value = ids
  try {
    const transfer = event.dataTransfer
    if (transfer) {
      transfer.setData('application/x-nerv-units', JSON.stringify(ids))
      transfer.setData('text/plain', `nerv-units:${ids.join(',')}`)
      transfer.effectAllowed = 'move'
    }
  } catch {
    // DataTransfer is optional in synthetic environments.
  }
}

function endDrag() {
  draggedUnitIDs.value = []
}

function cancelDrop() {
  draggedUnitIDs.value = []
}

function dragPayload(event: DragEvent): string[] | null {
  const transfer = event.dataTransfer
  if (!transfer) return null
  let raw = ''
  try {
    raw = transfer.getData('application/x-nerv-units')
  } catch {
    raw = ''
  }
  if (raw) {
    try {
      const parsed: unknown = JSON.parse(raw)
      if (Array.isArray(parsed) && parsed.every(entry => typeof entry === 'string')) {
        return parsed as string[]
      }
    } catch {
      return null
    }
  }
  try {
    raw = transfer.getData('text/plain')
  } catch {
    raw = ''
  }
  const prefix = 'nerv-units:'
  if (!raw.startsWith(prefix)) return null
  const ids = raw.slice(prefix.length).split(',').filter(Boolean)
  return ids.length > 0 ? ids : null
}

async function dropOnDirectory(target: DirectorySummary, event: DragEvent) {
  event.preventDefault()
  const active = [...draggedUnitIDs.value]
  draggedUnitIDs.value = []
  if (!target.can_govern || target.path === selectedDir.value || active.length === 0) return
  const payload = dragPayload(event)
  if (!payload || payload.length !== active.length || payload.some((id, index) => id !== active[index])) return
  const epoch = sessionState.epoch
  let moved = 0
  let unchanged = 0
  let failed = 0
  for (const unitID of active) {
    try {
      const result = await apiFetch<MoveResponse>('/api/v1/units/move', {
        method: 'POST',
        body: JSON.stringify({ unit_id: unitID, target_dir: target.path }),
      })
      if (epoch !== sessionState.epoch) return
      if (result.moved) moved += 1
      else unchanged += 1
    } catch {
      if (epoch !== sessionState.epoch) return
      failed += 1
    }
  }
  if (epoch !== sessionState.epoch) return
  moveStatus.value = `目录移动完成：成功 ${moved}，未变更 ${unchanged}，失败 ${failed}`
  selectedUnitIDs.value = []
  anchorUnitID.value = null
  await reloadAfterMove(epoch)
}

async function submitGrant(
  type: PrincipalType,
  principalID: string,
  role: Role,
  clearInput: () => void,
) {
  if (!canGovern.value || !selectedDir.value) return
  const id = principalID.trim()
  if (!id) return
  const path = selectedDir.value
  const epoch = sessionState.epoch
  const gen = selectionGeneration.value
  const payload = { principal_type: type, principal_id: id, role }
  try {
    await apiFetch<GrantView>(`/api/v1/directories/grants?${directoryQuery(path)}`, {
      method: 'PUT',
      body: JSON.stringify(payload),
    })
    if (!selectionMatches(epoch, gen, path)) return
    clearInput()
    actionError.value = ''
    await refreshAuthoritative(path, epoch, gen)
  } catch (error) {
    if (!selectionMatches(epoch, gen, path)) return
    actionError.value = error instanceof Error ? error.message : '授权失败'
  }
}

async function submitHumanGrant() {
  if (!canGovern.value) return
  const id = humanPrincipalID.value.trim()
  if (!id) return
  await submitGrant('user', id, humanRole.value, () => { humanPrincipalID.value = '' })
}

async function submitAgentGrant() {
  if (!canGovern.value) return
  const id = agentPrincipalID.value.trim()
  if (!id) return
  await submitGrant('agent', id, agentRole.value, () => { agentPrincipalID.value = '' })
}

async function submitSettings() {
  if (!canGovern.value || !settingsBound.value || !selectedDir.value || !detail.value) return
  const path = selectedDir.value
  const epoch = sessionState.epoch
  const gen = selectionGeneration.value
  const payload = { visibility: settingsVisibility.value, vault_fence: settingsVaultFence.value }
  try {
    await apiFetch<{ path: string; visibility: Visibility; vault_fence: boolean }>(
      `/api/v1/directories/settings?${directoryQuery(path)}`,
      { method: 'PATCH', body: JSON.stringify(payload) },
    )
    if (!selectionMatches(epoch, gen, path)) return
    actionError.value = ''
    await refreshAuthoritative(path, epoch, gen)
  } catch (error) {
    if (!selectionMatches(epoch, gen, path)) return
    actionError.value = error instanceof Error ? error.message : '保存失败'
  }
}

watch(() => sessionState.epoch, () => {
  resetForIdentity()
}, { flush: 'sync' })

watch(() => sessionState.ready, (ready) => {
  if (!ready) return
  void loadDirectories(sessionState.epoch)
}, { immediate: true })

watch(() => sessionState.resyncToken, () => {
  if (sessionState.ready) void loadDirectories(sessionState.epoch)
})
</script>

<template>
  <div class="directories-layout">
    <aside class="directory-tree" aria-label="活跃目录树">
      <div class="directory-tree-list" role="tree" aria-label="活跃目录">
        <div v-if="directories.length === 0" class="directory-empty" data-testid="directory-empty">
          暂无可读目录
        </div>
        <div
          v-for="entry in visibleDirectoryNodes"
          :key="entry.node.directory.path"
          class="directory-tree-node"
          role="treeitem"
          :aria-level="entry.node.depth + 1"
          :aria-expanded="entry.hasChildren ? !isBranchCollapsed(entry.node.directory.path) : undefined"
          :aria-selected="selectedDir === entry.node.directory.path ? 'true' : 'false'"
          :data-depth="entry.node.depth"
          :style="{ paddingLeft: `${entry.node.depth * 14}px` }"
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
            @dragover.prevent
            @drop.prevent="dropOnDirectory(entry.node.directory, $event)"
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

      <button
        type="button"
        class="archive-library"
        data-testid="archive-library"
        @dragover.prevent
        @drop.prevent="cancelDrop"
        @click="archiveOpen = true"
      >🗑 已退役归档库 ({{ archivedCount }})</button>
    </aside>

    <section class="directories-main">
      <div class="tabs" role="tablist">
        <button
          v-for="entry in tabs"
          :key="entry.id"
          type="button"
          class="tab"
          role="tab"
          :data-tab="entry.id"
          :aria-selected="activeTab === entry.id ? 'true' : 'false'"
          @click="selectTab(entry.id)"
        >{{ entry.label }}</button>
      </div>

      <section v-if="activeTab === 'units'" role="tabpanel" class="tab-panel" data-tab-panel="units">
        <div v-if="!detail" class="muted">选择左侧目录查看托管神经单元。</div>
        <div v-else-if="units.length === 0" class="muted">该目录暂无活跃神经单元。</div>
        <div
          v-for="unit in units"
          :key="unit.unit_id"
          class="unit-row"
          :class="{ selected: selectedSet.has(unit.unit_id) }"
          data-testid="unit-row"
          :data-unit-id="unit.unit_id"
          draggable="true"
          @click="toggleUnitSelection(unit.unit_id, $event)"
          @dragstart="startDrag(unit.unit_id, $event)"
          @dragend="endDrag"
        >
          <span class="mono">{{ unit.unit_id }}</span>
          <span class="muted">{{ unit.status }}</span>
          <span class="secondary mono">{{ unit.plan_revision }}</span>
          <span class="muted mono">{{ unit.source_path }}</span>
        </div>
      </section>

      <section v-else-if="activeTab === 'humans'" role="tabpanel" class="tab-panel" data-tab-panel="humans">
        <p v-if="!canGovern" class="lock-hint">需要目录 Owner 治理权限</p>
        <p class="muted">继承授权在 VaultFence 边界处截断（fenced_at: {{ grants?.fenced_at || '无' }}）</p>
        <div
          v-for="(grant, index) in humanGrants"
          :key="`human-${grant.origin}-${grant.principal_id}-${grant.role}-${index}`"
          class="grant-row"
          data-testid="grant-row"
          :data-principal-type="grant.principal_type"
          :data-principal-id="grant.principal_id"
          :data-grant-origin="grant.origin"
        >
          <span>■</span>
          <span class="mono">{{ grant.principal_id }}</span>
          <span data-testid="grant-role">{{ grant.role }}</span>
          <span>{{ grant.origin === 'direct' ? '直授' : '继承' }}</span>
          <span v-if="grant.origin === 'inherited'" class="muted mono">{{ grant.source_dir || grant.dir_path }}</span>
        </div>
        <form data-testid="grant-form" class="grant-form" @submit.prevent="submitHumanGrant">
          <input
            v-model="humanPrincipalID"
            name="principal_id"
            placeholder="人类主体 ID"
            autocomplete="off"
            :disabled="!canGovern"
          />
          <select v-model="humanRole" name="role" :disabled="!canGovern">
            <option value="viewer">viewer</option>
            <option value="operator">operator</option>
            <option value="owner">owner</option>
          </select>
          <button type="submit" :disabled="!canGovern || !humanPrincipalID.trim()">授予人类成员</button>
        </form>
        <p v-if="actionError" class="crimson">{{ actionError }}</p>
      </section>

      <section v-else-if="activeTab === 'agents'" role="tabpanel" class="tab-panel" data-tab-panel="agents">
        <p v-if="!canGovern" class="lock-hint">需要目录 Owner 治理权限</p>
        <p class="muted">继承授权在 VaultFence 边界处截断（fenced_at: {{ grants?.fenced_at || '无' }}）</p>
        <div
          v-for="(grant, index) in agentGrants"
          :key="`agent-${grant.origin}-${grant.principal_id}-${grant.role}-${index}`"
          class="grant-row"
          data-testid="grant-row"
          :data-principal-type="grant.principal_type"
          :data-principal-id="grant.principal_id"
          :data-grant-origin="grant.origin"
        >
          <span>▲</span>
          <span class="mono">{{ grant.principal_id }}</span>
          <span data-testid="grant-role">{{ grant.role }}</span>
          <span>{{ grant.origin === 'direct' ? '直授' : '继承' }}</span>
          <span v-if="grant.origin === 'inherited'" class="muted mono">{{ grant.source_dir || grant.dir_path }}</span>
        </div>
        <form data-testid="grant-form" class="grant-form" @submit.prevent="submitAgentGrant">
          <input
            v-model="agentPrincipalID"
            name="principal_id"
            placeholder="Agent / 令牌主体 ID"
            autocomplete="off"
            :disabled="!canGovern"
          />
          <select v-model="agentRole" name="role" :disabled="!canGovern">
            <option value="viewer">viewer</option>
            <option value="operator">operator</option>
          </select>
          <button type="submit" :disabled="!canGovern || !agentPrincipalID.trim()">授予 Agent 权限</button>
        </form>
        <p v-if="actionError" class="crimson">{{ actionError }}</p>
      </section>

      <section v-else role="tabpanel" class="tab-panel" data-tab-panel="settings">
        <p v-if="!canGovern" class="lock-hint">需要目录 Owner 治理权限</p>
        <form data-testid="settings-form" @submit.prevent="submitSettings">
          <label class="secondary">默认可见性</label>
          <select v-model="settingsVisibility" name="visibility" :disabled="!canGovern || !settingsBound">
            <option value="public">public</option>
            <option value="internal">internal</option>
            <option value="private">private</option>
          </select>
          <label>
            <input
              v-model="settingsVaultFence"
              type="checkbox"
              name="vault_fence"
              :disabled="!canGovern || !settingsBound"
            />
            VaultFence 硬封壳
          </label>
          <button type="submit" :disabled="!canGovern || !settingsBound">保存目录设置</button>
        </form>
        <p v-if="actionError" class="crimson">{{ actionError }}</p>
      </section>

      <section v-if="archiveOpen" class="archive-summary" data-testid="archive-summary">
        <h3 class="mono">已退役归档库 ({{ archivedCount }})</h3>
        <p class="secondary">
          当前可读已退役单元 {{ archivedCount }} 个。墓碑只读策略：已退役单元仅保留审计回执，不可移动或恢复；撤权必须走紧急撤权二次确认流程。
        </p>
        <RouterLink to="/actions">前往动作与裁决查看历史动作回执</RouterLink>
      </section>

      <p role="status" class="move-status">{{ moveStatus }}</p>
    </section>
  </div>
</template>
