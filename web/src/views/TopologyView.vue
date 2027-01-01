<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, Teleport, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import {
  apiFetch,
  directoryQuery,
  NotFoundError,
  sessionState,
  subscribePulse,
  type DirectoryDetail,
  type DirectoryListResponse,
  type DirectorySummary,
  type GateSlots,
  type ReflexState,
  type TimeoutState,
  type UnitRecord,
} from '../api/client'
import {
  computeTopologyLayout,
  NODE_H,
  NODE_W,
  type Point,
  type TopologyLayout,
} from '../topology/layout'
import ShadowPanel from '../components/ShadowPanel.vue'
import NeuronBlindspotPanel from '../components/NeuronBlindspotPanel.vue'

type GlyphKind = 'signal' | 'gate' | 'neuron' | 'timeout' | 'judge' | 'task' | 'reflex' | 'retire'

interface TopologyNode {
  address: string
  kind: GlyphKind | string
  col: number
  in_flight_count?: number
  active_cooldown_count?: number
  total_suppressed_cooldown?: number
}

interface TopologyEdge {
  from: string
  to: string
  edge_kind: string
}

interface InstanceSnapshot {
  resource_key: string
  urgency_rank?: number
  gate_slots?: GateSlots
  timeout_state?: TimeoutState
  reflex_state?: ReflexState
}

interface SourceFile {
  path: string
  name?: string
  content: string
  size_bytes?: number
  line_count?: number
}

interface TopologyResponse {
  mode?: string
  nodes?: TopologyNode[]
  edges?: TopologyEdge[]
  instances?: InstanceSnapshot[]
  xray?: InstanceSnapshot | null
  source_files?: SourceFile[]
  plan_revision?: string
}

interface UnitGroup {
  directory: DirectorySummary
  units: UnitRecord[]
}

interface ModuleGroup {
  name: string
  files: SourceFile[]
}

const route = useRoute()
const router = useRouter()

const initialUnit = typeof route.query.unit === 'string' ? route.query.unit : ''
const initialInstance = typeof route.query.instance === 'string' ? route.query.instance : ''

const unitGroups = ref<UnitGroup[]>([])
const selectedUnitID = ref(initialUnit)
const selectedInstance = ref(initialInstance)
const topology = ref<TopologyResponse | null>(null)
const sourceFiles = ref<SourceFile[]>([])
const selectedSourcePath = ref('')
const activeTab = ref<'topology' | 'source'>('topology')
const inspectorOpen = ref(false)
const selectedNodeID = ref('')
const expandedUnits = ref<string[]>([])
const expandedModules = ref<string[]>([])
const layoutResult = ref<TopologyLayout>({ positions: new Map(), edges: [] })
const showLegend = ref(true)
const pulsing = ref(false)
const shadowPanelActive = ref(false)
const neuronPanelActive = ref(false)
const inspectorDismissed = ref(false)

let storedPositions = new Map<string, Point>()
let initialRoutePending = initialUnit !== ''
let hasBeenReady = false
let treeRequestID = 0
let topologyRequestID = 0
let pulseTimer: ReturnType<typeof setTimeout> | null = null
let unsubscribePulse: (() => void) | null = null

const units = computed(() => unitGroups.value.flatMap(group => group.units))
const selectedUnit = computed(() => units.value.find(unit => unit.unit_id === selectedUnitID.value) ?? null)
const selectedPlanRevision = computed(() => topology.value?.plan_revision ?? selectedUnit.value?.plan_revision ?? '')
const selectedNodeKind = computed(() => {
  if (!selectedNodeID.value) return ''
  return topology.value?.nodes?.find(node => node.address === selectedNodeID.value)?.kind ?? ''
})
const selectedJudgeAddress = computed(() => selectedNodeKind.value === 'judge' ? selectedNodeID.value : '')

const instances = computed<InstanceSnapshot[]>(() => {
  const response = topology.value
  if (!response) return []
  const list = [...(response.instances ?? [])]
  if (response.xray && !list.some(item => item.resource_key === response.xray?.resource_key)) {
    list.unshift(response.xray)
  }
  return list
})

const xray = computed<InstanceSnapshot | null>(() => {
  const response = topology.value
  if (!response) return null
  if (response.xray) return response.xray
  if (response.mode === 'xray' && selectedInstance.value) {
    return { resource_key: selectedInstance.value }
  }
  return null
})

const isXray = computed(() => selectedInstance.value !== '' || topology.value?.mode === 'xray')

const selectedFile = computed<SourceFile | null>(() => {
  const files = sourceFiles.value
  if (files.length === 0) return null
  return files.find(file => file.path === selectedSourcePath.value) ?? files[0]
})

const rootSourceFiles = computed(() => sourceFiles.value.filter(file => moduleInfo(file.path) === null))

const moduleGroups = computed<ModuleGroup[]>(() => {
  const groups = new Map<string, SourceFile[]>()
  for (const file of sourceFiles.value) {
    const info = moduleInfo(file.path)
    if (!info) continue
    const existing = groups.get(info.module) ?? []
    existing.push(file)
    groups.set(info.module, existing)
  }
  return [...groups.entries()].map(([name, files]) => ({ name, files }))
})

const lineNumbers = computed(() => {
  const content = selectedFile.value?.content ?? ''
  return Array.from({ length: content.replace(/\n$/, '').split('\n').length }, (_, index) => index + 1)
})

const highlightedHtml = computed(() => {
  const content = selectedFile.value?.content ?? ''
  return content.split('\n').map(highlightLine).join('\n')
})

const canvasViewBox = computed(() => {
  let minX = 0
  let minY = 0
  let maxX = NODE_W
  let maxY = NODE_H
  for (const point of layoutResult.value.positions.values()) {
    minX = Math.min(minX, point.x)
    minY = Math.min(minY, point.y)
    maxX = Math.max(maxX, point.x + NODE_W)
    maxY = Math.max(maxY, point.y + NODE_H)
  }
  for (const edge of layoutResult.value.edges) {
    for (const point of edge.points) {
      minX = Math.min(minX, point.x)
      minY = Math.min(minY, point.y)
      maxX = Math.max(maxX, point.x)
      maxY = Math.max(maxY, point.y)
    }
  }
  const padding = 80
  return `${minX - padding} ${minY - padding} ${maxX - minX + padding * 2} ${maxY - minY + padding * 2}`
})

function moduleInfo(path: string): { module: string; remainder: string } | null {
  const normalized = path.replace(/^\.\//, '')
  const match = normalized.match(/^(?:\.nerv\/modules|module|modules)\/([^/]+)\/(.+)$/)
  if (!match) return null
  return { module: match[1], remainder: match[2] }
}

function fileName(file: SourceFile): string {
  return file.name ?? file.path.split('/').at(-1) ?? file.path
}

function escapeHtml(text: string): string {
  return text
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
}

function highlightLine(line: string): string {
  if (line === '') return ''
  const pattern = /(#.*$)|("(?:[^"\\]|\\.)*")|(\b(?:gate|reflex|signal|timeout|neuron|judge|task|module|on|when|repo|body|cooldown|base_url|token_ref|poll_interval|idempotency|self|event)\b)|(\s+)|([^\s#"]+)/g
  let html = ''
  let match: RegExpExecArray | null
  while ((match = pattern.exec(line)) !== null) {
    const [text, comment, quoted, keyword] = match
    let className = 'tok-plain'
    if (comment !== undefined) className = 'tok-comment'
    else if (quoted !== undefined) className = 'tok-string'
    else if (keyword !== undefined) className = 'tok-keyword'
    html += `<span class="${className}">${escapeHtml(text)}</span>`
  }
  return html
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

function isLocked(directory: DirectorySummary): boolean {
  return directory.effective_visibility === 'private' || directory.vault_fence
}

function isUnitExpanded(unitID: string): boolean {
  return expandedUnits.value.includes(unitID)
}

function moduleKey(unitID: string, moduleName: string): string {
  return `${unitID}\u0000${moduleName}`
}

function isModuleExpanded(unitID: string, moduleName: string): boolean {
  return expandedModules.value.includes(moduleKey(unitID, moduleName))
}

function toggleModule(unitID: string, moduleName: string) {
  const key = moduleKey(unitID, moduleName)
  expandedModules.value = expandedModules.value.includes(key)
    ? expandedModules.value.filter(entry => entry !== key)
    : [...expandedModules.value, key]
}

function syncInspectorVisibility(open: boolean) {
  const slot = typeof document !== 'undefined' ? document.getElementById('hud-inspector-slot') : null
  if (slot) slot.style.display = open ? '' : 'none'
}

function updateInspectorVisibility() {
  syncInspectorVisibility(!inspectorDismissed.value
    && (inspectorOpen.value || shadowPanelActive.value || neuronPanelActive.value))
}

function onShadowActive(active: boolean) {
  shadowPanelActive.value = active
  updateInspectorVisibility()
}

function onNeuronActive(active: boolean) {
  neuronPanelActive.value = active
  updateInspectorVisibility()
}

function resetLayout() {
  storedPositions = new Map()
  layoutResult.value = { positions: new Map(), edges: [] }
}

function closeInspector() {
  inspectorOpen.value = false
  selectedNodeID.value = ''
  inspectorDismissed.value = true
  updateInspectorVisibility()
}

function openInspector(address: string) {
  inspectorDismissed.value = false
  selectedNodeID.value = address
  inspectorOpen.value = true
  updateInspectorVisibility()
}

function resetForIdentity() {
  treeRequestID += 1
  topologyRequestID += 1
  shadowPanelActive.value = false
  neuronPanelActive.value = false
  syncInspectorVisibility(false)
  unitGroups.value = []
  topology.value = null
  sourceFiles.value = []
  selectedSourcePath.value = ''
  activeTab.value = 'topology'
  expandedUnits.value = []
  expandedModules.value = []
  closeInspector()
  inspectorDismissed.value = false
  resetLayout()
}

function resetForUnit() {
  shadowPanelActive.value = false
  neuronPanelActive.value = false
  syncInspectorVisibility(false)
  topology.value = null
  sourceFiles.value = []
  selectedSourcePath.value = ''
  activeTab.value = 'topology'
  closeInspector()
  inspectorDismissed.value = false
  resetLayout()
}

function normalizeTopologyNodes(response: TopologyResponse): TopologyNode[] {
  const nodes = [...(response.nodes ?? [])]
  const seen = new Set(nodes.map(node => node.address))
  for (const edge of response.edges ?? []) {
    for (const address of [edge.from, edge.to]) {
      if (!address || seen.has(address) || !address.startsWith('judge.')) continue
      seen.add(address)
      nodes.push({ address, kind: 'judge', col: 2, in_flight_count: 0 })
    }
  }
  return nodes
}

function applyTopologyResponse(response: TopologyResponse, instance: string) {
  const normalized: TopologyResponse = { ...response, nodes: normalizeTopologyNodes(response) }
  topology.value = normalized
  sourceFiles.value = [...(response.source_files ?? [])]
  if (selectedSourcePath.value && !sourceFiles.value.some(file => file.path === selectedSourcePath.value)) {
    selectedSourcePath.value = ''
  }
  const nodes = normalized.nodes ?? []
  const edges = response.edges ?? []
  const next = computeTopologyLayout(
    nodes.map(node => ({ id: node.address, kind: node.kind, col: node.col })),
    edges.map(edge => ({ from: edge.from, to: edge.to, edge_kind: edge.edge_kind })),
    storedPositions.size > 0 ? storedPositions : undefined,
  )
  storedPositions = new Map(next.positions)
  layoutResult.value = next
  selectedInstance.value = instance
}

function fallbackUnit(excludeUnitID: string): UnitRecord | null {
  return units.value.find(unit => unit.unit_id !== excludeUnitID) ?? null
}

async function syncRoute(unitID: string, instance: string) {
  const query: Record<string, string> = {}
  if (unitID) query.unit = unitID
  if (instance) query.instance = instance
  await router.replace({ path: '/topology', query })
}

async function fetchTopology(unitID: string, instance: string, epoch: number, allowFallback = true) {
  if (!unitID) return
  const requestID = ++topologyRequestID
  const stale = () => epoch !== sessionState.epoch
    || requestID !== topologyRequestID
    || unitID !== selectedUnitID.value
  const params = new URLSearchParams()
  if (instance) params.set('instance', instance)
  const query = params.toString()
  const path = `/api/v1/units/${encodeURIComponent(unitID)}/topology${query ? `?${query}` : ''}`
  try {
    const response = await apiFetch<TopologyResponse>(path)
    if (stale()) return
    applyTopologyResponse(response, instance)
  } catch (error) {
    if (stale()) return
    if (!(error instanceof NotFoundError)) return
    topology.value = null
    sourceFiles.value = []
    selectedSourcePath.value = ''
    selectedInstance.value = ''
    closeInspector()
    resetLayout()
    if (!allowFallback) return
    const next = fallbackUnit(unitID)
    if (!next) {
      selectedUnitID.value = ''
      await syncRoute('', '')
      return
    }
    selectedUnitID.value = next.unit_id
    selectedInstance.value = ''
    if (!expandedUnits.value.includes(next.unit_id)) {
      expandedUnits.value = [...expandedUnits.value, next.unit_id]
    }
    await syncRoute(next.unit_id, '')
    await fetchTopology(next.unit_id, '', epoch, false)
  }
}

async function loadTree(epoch: number) {
  const requestID = ++treeRequestID
  const stale = () => epoch !== sessionState.epoch || requestID !== treeRequestID
  try {
    const response = await apiFetch<DirectoryListResponse>('/api/v1/directories?include_dormant=1')
    if (stale()) return
    const active = response.directories.filter(directory => directory.active_unit_count > 0)
    const details = await Promise.all(active.map(async directory => {
      try {
        return await apiFetch<DirectoryDetail>(`/api/v1/directories/detail?${directoryQuery(directory.path)}&include_dormant=1`)
      } catch {
        return null
      }
    }))
    if (stale()) return
    unitGroups.value = active.map((directory, index) => ({
      directory,
      units: details[index]?.units ?? [],
    }))
    const existing = units.value.find(unit => unit.unit_id === selectedUnitID.value)
    const preserveInitial = initialRoutePending && selectedUnitID.value === initialUnit && !existing
    if (!selectedUnitID.value || (!existing && units.value.length > 0 && !preserveInitial)) {
      const first = units.value[0]
      if (first) {
        selectedUnitID.value = first.unit_id
        selectedInstance.value = ''
        if (!expandedUnits.value.includes(first.unit_id)) {
          expandedUnits.value = [...expandedUnits.value, first.unit_id]
        }
        await syncRoute(first.unit_id, '')
        await fetchTopology(first.unit_id, '', epoch)
        return
      }
    }
    if (selectedUnitID.value) {
      if (!expandedUnits.value.includes(selectedUnitID.value)) {
        expandedUnits.value = [...expandedUnits.value, selectedUnitID.value]
      }
      const allowFallback = !preserveInitial
      initialRoutePending = false
      await fetchTopology(selectedUnitID.value, selectedInstance.value, epoch, allowFallback)
    }
  } catch (error) {
    if (stale()) return
    if (error instanceof NotFoundError) unitGroups.value = []
  }
}

async function selectUnit(unitID: string) {
  if (unitID === selectedUnitID.value) {
    if (!expandedUnits.value.includes(unitID)) expandedUnits.value = [...expandedUnits.value, unitID]
    return
  }
  selectedUnitID.value = unitID
  selectedInstance.value = ''
  if (!expandedUnits.value.includes(unitID)) expandedUnits.value = [...expandedUnits.value, unitID]
  resetForUnit()
  await syncRoute(unitID, '')
  await fetchTopology(unitID, '', sessionState.epoch)
}

async function onUnitToggle(unit: UnitRecord) {
  if (isUnitExpanded(unit.unit_id)) {
    if (unit.unit_id !== selectedUnitID.value) {
      await selectUnit(unit.unit_id)
      return
    }
    expandedUnits.value = expandedUnits.value.filter(id => id !== unit.unit_id)
    return
  }
  expandedUnits.value = [...expandedUnits.value, unit.unit_id]
  if (unit.unit_id !== selectedUnitID.value) await selectUnit(unit.unit_id)
}

async function onInstanceChange(value: string) {
  const unitID = selectedUnitID.value
  if (!unitID) return
  selectedInstance.value = value
  await syncRoute(unitID, value)
  await fetchTopology(unitID, value, sessionState.epoch)
}

async function exitXray() {
  const unitID = selectedUnitID.value
  if (!unitID) return
  selectedInstance.value = ''
  await syncRoute(unitID, '')
  await fetchTopology(unitID, '', sessionState.epoch)
}

function openSource(file: SourceFile) {
  selectedSourcePath.value = file.path
  activeTab.value = 'source'
}

async function copySource() {
  const content = selectedFile.value?.content ?? ''
  try {
    await navigator.clipboard?.writeText?.(content)
  } catch {
    // Clipboard access is optional in hardened browser contexts.
  }
}

function refreshFromPulse(unitID?: string) {
  if (!sessionState.ready) return
  if (unitID && unitID !== selectedUnitID.value) return
  if (!selectedUnitID.value) return
  pulsing.value = true
  if (pulseTimer !== null) clearTimeout(pulseTimer)
  pulseTimer = setTimeout(() => {
    pulsing.value = false
    pulseTimer = null
  }, 220)
  void fetchTopology(selectedUnitID.value, selectedInstance.value, sessionState.epoch, false)
}

function selectedGateSlots(): GateSlots | null {
  if (!isXray.value) return null
  return xray.value?.gate_slots ?? null
}

function selectedTimeoutRemaining(): number {
  if (!isXray.value) return 0
  return Math.max(0, xray.value?.timeout_state?.remaining_ms ?? 0)
}

function selectedReflexCooldown(): number {
  if (!isXray.value) return 0
  return Math.max(0, xray.value?.reflex_state?.cooldown_remaining_ms ?? 0)
}

function selectedReflexSuppressed(): number {
  if (!isXray.value) return 0
  return xray.value?.reflex_state?.suppressed_cooldown_count ?? 0
}

function nodeCooldownMs(node: TopologyNode): number {
  if (node.kind !== 'reflex' || !isXray.value) return 0
  return selectedReflexCooldown()
}

function nodeStateColor(kind: string, node: TopologyNode): string {
  if (nodeCooldownMs(node) > 0) return '#DFB564'
  if (kind === 'reflex') {
    const phase = (xray.value?.reflex_state?.phase ?? '').toUpperCase()
    if (['UNKNOWN', 'MANUAL_REVIEW', 'FAILED'].includes(phase)) return '#DF7B7E'
    if (['SUCCEEDED', 'READY'].includes(phase)) return '#7EC4A7'
    return '#8DB4D6'
  }
  return '#8DB4D6'
}

function polylinePoints(points: readonly Point[]): string {
  return points.map(point => `${point.x},${point.y}`).join(' ')
}

function edgeStroke(edge: TopologyEdge): string {
  if (edge.edge_kind === 'feedback' || edge.edge_kind === 'retire') return '#5C697A'
  if (edge.edge_kind === 'state') return '#4D7396'
  return '#8DB4D6'
}

function isDashedEdge(edge: TopologyEdge): boolean {
  return edge.edge_kind === 'feedback' || edge.edge_kind === 'retire'
}

function nodeReading(node: TopologyNode): string {
  if (node.kind === 'gate') {
    const slots = selectedGateSlots()
    if (slots && slots.total > 0) return `${slots.filled} / ${slots.total}`
  }
  if (node.kind === 'timeout') {
    const remaining = selectedTimeoutRemaining()
    if (remaining > 0) return formatDuration(remaining)
  }
  if (node.kind === 'reflex') {
    const cooldown = selectedReflexCooldown()
    if (cooldown > 0) return `CD ${formatDuration(cooldown)}`
  }
  return ''
}

function nodeBadge(node: TopologyNode): string {
  return `×${node.in_flight_count ?? 0}`
}

watch(inspectorOpen, open => {
  if (open) inspectorDismissed.value = false
  updateInspectorVisibility()
})

watch(() => sessionState.ready, ready => {
  if (!ready) {
    if (hasBeenReady) {
      initialRoutePending = false
      resetForIdentity()
    }
    return
  }
  hasBeenReady = true
  const epoch = sessionState.epoch
  void loadTree(epoch)
}, { immediate: true })

watch(() => [route.query.unit, route.query.instance], ([queryUnit, queryInstance]) => {
  if (!sessionState.ready) return
  const unit = typeof queryUnit === 'string' ? queryUnit : ''
  const instance = typeof queryInstance === 'string' ? queryInstance : ''
  if (!unit) return
  if (unit === selectedUnitID.value && instance === selectedInstance.value) return
  selectedUnitID.value = unit
  selectedInstance.value = instance
  if (!expandedUnits.value.includes(unit)) expandedUnits.value = [...expandedUnits.value, unit]
  resetForUnit()
  void fetchTopology(unit, instance, sessionState.epoch)
})

watch(() => sessionState.resyncToken, () => {
  if (!sessionState.ready) return
  void loadTree(sessionState.epoch)
})

onMounted(() => {
  unsubscribePulse = subscribePulse((event) => {
    refreshFromPulse(event.unit_id)
  })
  void nextTick(() => updateInspectorVisibility())
})

onBeforeUnmount(() => {
  unsubscribePulse?.()
  unsubscribePulse = null
  if (pulseTimer !== null) {
    clearTimeout(pulseTimer)
    pulseTimer = null
  }
  syncInspectorVisibility(true)
})
</script>

<template>
  <div class="topology-layout">
    <aside class="topology-tree" aria-label="神经单元树">
      <div class="tree-header mono">▽ 神经单元树 · {{ units.length }}</div>
      <div role="tree" aria-label="神经单元与只读源码树" class="topology-tree-scroll">
        <div v-if="unitGroups.length === 0" class="muted">暂无活跃神经单元</div>
        <div
          v-for="group in unitGroups"
          :key="group.directory.path"
          class="topology-directory"
          :data-dir-path="group.directory.path"
        >
          <div class="topology-directory-label mono">
            <span>□ {{ group.directory.path }}</span>
            <span class="muted">{{ visibilityLabel(group.directory.effective_visibility) }}</span>
            <span v-if="isLocked(group.directory)" class="directory-padlock" aria-label="已锁定">🔒</span>
          </div>
          <div
            v-for="unit in group.units"
            :key="unit.unit_id"
            class="topology-unit"
            role="treeitem"
            :data-unit-id="unit.unit_id"
            :aria-expanded="isUnitExpanded(unit.unit_id)"
          >
            <button
              type="button"
              class="topology-unit-toggle mono"
              :aria-expanded="isUnitExpanded(unit.unit_id)"
              :aria-current="selectedUnitID === unit.unit_id ? 'true' : undefined"
              @click="onUnitToggle(unit)"
            >{{ isUnitExpanded(unit.unit_id) ? '▾' : '▸' }} {{ unit.unit_id }}</button>
            <div v-if="isUnitExpanded(unit.unit_id)" class="topology-unit-children">
              <button
                v-for="file in rootSourceFiles"
                :key="file.path"
                type="button"
                class="topology-source-file mono"
                :data-source-path="file.path"
                :aria-current="selectedSourcePath === file.path ? 'true' : undefined"
                @click="openSource(file)"
              >{{ fileName(file) }}</button>
              <div
                v-for="moduleGroup in moduleGroups"
                :key="moduleGroup.name"
                class="topology-module"
                :data-module-path="moduleGroup.name"
              >
                <button
                  type="button"
                  class="topology-module-toggle mono"
                  :aria-expanded="isModuleExpanded(unit.unit_id, moduleGroup.name)"
                  @click="toggleModule(unit.unit_id, moduleGroup.name)"
                >{{ isModuleExpanded(unit.unit_id, moduleGroup.name) ? '▾' : '▸' }} {{ moduleGroup.name }}</button>
                <div v-if="isModuleExpanded(unit.unit_id, moduleGroup.name)" class="topology-module-files">
                  <button
                    v-for="file in moduleGroup.files"
                    :key="file.path"
                    type="button"
                    class="topology-source-file mono"
                    :data-source-path="file.path"
                    :aria-current="selectedSourcePath === file.path ? 'true' : undefined"
                    @click="openSource(file)"
                  >{{ fileName(file) }}</button>
                </div>
              </div>
            </div>
          </div>
        </div>
      </div>
    </aside>

    <section class="topology-main">
      <div class="topology-toolbar">
        <div class="tabs" role="tablist" aria-label="反射拓扑视图">
          <button
            type="button"
            role="tab"
            class="tab"
            :aria-selected="activeTab === 'topology'"
            @click="activeTab = 'topology'"
          >反射拓扑图</button>
          <button
            type="button"
            role="tab"
            class="tab"
            :aria-selected="activeTab === 'source'"
            @click="activeTab = 'source'"
          >HCL 源码（只读 · {{ sourceFiles.length }} 文件）</button>
        </div>
        <span class="mono secondary">{{ selectedUnitID || '未选择单元' }}</span>
        <select
          name="instance"
          class="mono"
          :value="selectedInstance"
          :disabled="instances.length === 0 && !isXray"
          @change="onInstanceChange(($event.target as HTMLSelectElement).value)"
        >
          <option value="">聚合态 · 全部实例</option>
          <option v-for="item in instances" :key="item.resource_key" :value="item.resource_key">{{ item.resource_key }}</option>
        </select>
        <button v-if="isXray" type="button" class="mono" @click="exitXray">✕ 退出透视</button>
        <button type="button" class="mono" @click="showLegend = !showLegend">图元说明</button>
      </div>

      <div v-if="showLegend" class="topology-legend mono">
        <span>signal 硬边雷达</span>
        <span>gate 5 边半格门</span>
        <span>timeout 沙漏</span>
        <span>reflex 双竖壁触发块</span>
        <span>retire 墓碑</span>
        <span>Event 实线 / State 双线 / 反馈虚线下泳道</span>
      </div>

      <div v-if="activeTab === 'topology'" role="tabpanel" class="topology-panel">
        <svg
          class="topology-canvas"
          :viewBox="canvasViewBox"
          role="img"
          aria-label="反射拓扑画布"
          shape-rendering="geometricPrecision"
        >
          <g class="topology-edges">
            <polyline
              v-for="(line, index) in layoutResult.edges"
              :key="`${line.from}-${line.to}-${line.edge_kind}-${index}`"
              class="topology-edge"
              :class="{ pulsing }"
              :points="polylinePoints(line.points)"
              fill="none"
              :stroke="edgeStroke(line)"
              :stroke-width="line.edge_kind === 'event' ? 2 : 1.5"
              :stroke-dasharray="isDashedEdge(line) ? '6 4' : undefined"
              :data-edge-from="line.from"
              :data-edge-to="line.to"
              :data-edge-kind="line.edge_kind"
            />
          </g>
          <g class="topology-nodes">
            <g
              v-for="node in (topology?.nodes ?? [])"
              :key="node.address"
              class="topology-node"
              :data-node-id="node.address"
              :data-node-kind="node.kind"
              :transform="`translate(${layoutResult.positions.get(node.address)?.x ?? 0} ${layoutResult.positions.get(node.address)?.y ?? 0})`"
              @click="openInspector(node.address)"
            >
              <rect
                v-if="nodeCooldownMs(node) > 0"
                class="cooldown-frame"
                x="-4"
                y="-4"
                :width="NODE_W + 8"
                :height="NODE_H + 8"
                fill="none"
                stroke="#DFB564"
                stroke-width="1.5"
                stroke-dasharray="6 4"
              />
              <template v-if="node.kind === 'gate'">
                <polygon
                  data-node-outline
                  points="0,8 120,8 160,38 120,68 0,68"
                  :fill="node.address === selectedNodeID ? 'rgba(77,115,150,0.12)' : 'transparent'"
                  :stroke="nodeStateColor(node.kind, node)"
                  stroke-width="1.5"
                />
                <line x1="0" y1="24" x2="8" y2="24" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
                <line x1="0" y1="38" x2="8" y2="38" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
                <line x1="0" y1="52" x2="8" y2="52" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
                <circle cx="148" cy="38" r="2.5" :fill="nodeStateColor(node.kind, node)" />
              </template>
              <template v-else-if="node.kind === 'signal'">
                <rect data-node-outline x="0" y="0" :width="NODE_W" :height="NODE_H" fill="none" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.5" />
                <rect data-node-output x="0" y="6" :width="NODE_W" height="64" fill="none" stroke="none" />
                <polygon points="14,54 24,28 48,20 70,32 62,54" fill="none" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
                <line x1="48" y1="20" x2="48" y2="54" :stroke="nodeStateColor(node.kind, node)" stroke-width="1" />
              </template>
              <template v-else-if="node.kind === 'timeout'">
                <polygon
                  data-node-outline
                  points="0,0 160,0 160,38 160,76 0,76 0,38"
                  fill="none"
                  :stroke="nodeStateColor(node.kind, node)"
                  stroke-width="1.5"
                />
                <polygon points="22,8 138,8 80,38" fill="none" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
                <polygon points="22,68 138,68 80,38" fill="none" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
              </template>
              <template v-else-if="node.kind === 'reflex'">
                <rect data-node-outline x="0" y="0" :width="NODE_W" :height="NODE_H" fill="none" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.5" />
                <rect x="0" y="0" width="3" height="76" :fill="nodeStateColor(node.kind, node)" />
                <line x1="136" y1="10" x2="136" y2="66" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.5" />
                <line x1="146" y1="10" x2="146" y2="66" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.5" />
              </template>
              <template v-else-if="node.kind === 'retire'">
                <rect data-node-outline x="0" y="0" :width="NODE_W" :height="NODE_H" fill="none" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.5" />
                <line x1="16" y1="14" x2="144" y2="62" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
                <line x1="144" y1="14" x2="16" y2="62" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
              </template>
              <template v-else>
                <rect data-node-outline x="0" y="0" :width="NODE_W" :height="NODE_H" fill="none" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.5" />
                <circle v-if="node.kind === 'task'" cx="80" cy="38" r="18" fill="none" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
                <polygon v-else-if="node.kind === 'judge'" points="80,12 118,38 80,64 42,38" fill="none" :stroke="nodeStateColor(node.kind, node)" stroke-width="1.2" />
              </template>
              <text class="node-kind mono" x="10" y="18" :fill="nodeStateColor(node.kind, node)">{{ node.kind }}</text>
              <text class="node-badge mono" :x="NODE_W - 8" y="18" text-anchor="end" fill="#DFB564">{{ nodeBadge(node) }}</text>
              <text
                v-if="nodeReading(node)"
                class="node-reading mono"
                :x="NODE_W / 2"
                y="46"
                text-anchor="middle"
                fill="#DFB564"
              >{{ nodeReading(node) }}</text>
              <text class="node-label mono" x="8" y="68" fill="#C2CCD9">{{ node.address }}</text>
            </g>
          </g>
        </svg>
        <div v-if="(topology?.nodes ?? []).length === 0" class="muted" data-testid="topology-empty">当前单元暂无可视拓扑节点。</div>
      </div>

      <div v-else role="tabpanel" class="topology-source-panel">
        <div v-if="selectedFile" class="source-view">
          <div class="source-meta mono">
            <span>{{ selectedFile.path }}</span>
            <span class="muted">PlanRev {{ selectedPlanRevision || '—' }}</span>
            <button type="button" class="mono" @click="copySource">复制</button>
          </div>
          <div class="source-code">
            <div class="source-line-numbers mono" aria-label="行号">
              <span v-for="line in lineNumbers" :key="line" data-line-number>{{ line }}</span>
            </div>
            <pre class="source-pre"><code v-html="highlightedHtml"></code></pre>
          </div>
        </div>
        <div v-else class="muted">该单元暂无 HCL 源码。</div>
      </div>
    </section>

    <Teleport defer to="#hud-inspector-slot">
      <div v-if="inspectorOpen" class="inspector-body" data-testid="topology-inspector">
        <div class="inspector-header">
          <span class="mono crimson">▽ 节点原位检视</span>
          <button type="button" aria-label="关闭检视窗" @click="closeInspector">✕</button>
        </div>
        <div class="inspector-section">
          <span class="mono">{{ selectedNodeID || '未选择节点' }}</span>
          <span class="secondary mono">{{ selectedUnitID }} · {{ selectedInstance || '聚合态' }}</span>
        </div>
        <div class="inspector-section">
          <span class="secondary">在途实例</span>
          <button
            v-for="item in instances"
            :key="item.resource_key"
            type="button"
            class="mono"
            @click="onInstanceChange(item.resource_key)"
          >{{ item.resource_key }}</button>
          <span v-if="instances.length === 0 && !xray" class="muted">当前无在途实例。</span>
        </div>
        <div v-if="isXray && xray" class="inspector-section" data-testid="topology-xray-inspector">
          <span class="secondary">单实例透视 · {{ xray.resource_key }}</span>
          <span v-if="xray.gate_slots" class="mono">
            gate {{ xray.gate_slots.filled }} / {{ xray.gate_slots.total }}
          </span>
          <span v-if="xray.gate_slots?.missing_slots?.length" class="crimson">
            缺失槽位：{{ xray.gate_slots.missing_slots.join(', ') }}
          </span>
          <span v-if="selectedTimeoutRemaining() > 0" class="mono amber">
            timeout 剩余 {{ formatDuration(selectedTimeoutRemaining()) }}
          </span>
          <span v-if="selectedReflexCooldown() > 0" class="mono amber">
            绝对不应期 CD {{ formatDuration(selectedReflexCooldown()) }} · 抑制 {{ selectedReflexSuppressed() }} 次
          </span>
        </div>
        <div class="inspector-actions">
          <button v-if="isXray" type="button" @click="exitXray">✕ 退出透视</button>
        </div>
      </div>
      <ShadowPanel
        v-if="sessionState.ready && selectedUnitID"
        :key="`${sessionState.epoch}:${selectedUnitID}`"
        :unit-id="selectedUnitID"
        :selected-judge="selectedJudgeAddress"
        @active="onShadowActive"
      />
      <NeuronBlindspotPanel
        v-if="sessionState.ready && selectedUnitID"
        :key="`neuron:${sessionState.epoch}:${selectedUnitID}`"
        :unit-id="selectedUnitID"
        @active="onNeuronActive"
      />
    </Teleport>
  </div>
</template>
