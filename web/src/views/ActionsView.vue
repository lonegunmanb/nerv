<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, Teleport, watch } from 'vue'
import {
  apiFetch,
  directoryQuery,
  NotFoundError,
  sessionState,
  type DirectoryDetail,
  type DirectoryListResponse,
  type DirectorySummary,
  type UnitRecord,
} from '../api/client'

interface TriageGuidance {
  trigger_summary?: string
  block_reason?: string
  checklist?: string[]
}

interface ActionSnapshot {
  unit_id: string
  reflex_addr: string
  resource_key: string
  operation_id: string
  phase?: string
  effective_status?: string
  attempt?: number
  updated_at?: string
  revoked?: boolean
  cooldown_remaining_ms?: number
  suppressed_cooldown_count?: number
  authz_epoch?: number
  causal?: unknown
  dir_path?: string
  triage_guidance?: TriageGuidance
}

type StatusTab = 'all' | 'triage' | 'reconciling' | 'cooldown' | 'conflict' | 'done'
type Decision = 'confirm_succeeded' | 'abort' | 'force_retry'

interface DecisionModal {
  action: ActionSnapshot
  decision: Decision
}

interface DecisionCriterion {
  label: string
  text: string
}

const statusTabs: Array<{ id: StatusTab; label: string }> = [
  { id: 'all', label: '全部' },
  { id: 'triage', label: '待人工裁决' },
  { id: 'reconciling', label: '对账中' },
  { id: 'cooldown', label: '不应期抑制' },
  { id: 'conflict', label: '冲突中止' },
  { id: 'done', label: '已完成' },
]

const decisionCriteria: DecisionCriterion[] = [
  { label: '确认已生效', text: '确认已生效：当远端已经完成写入或已合并，实际状态已生效时选择。' },
  { label: '标记中止', text: '标记中止：当业务前提已失效或不再需要该动作时选择。' },
  { label: '强制单次补发', text: '强制单次补发：确认远端未生效、未执行或没有发生写入时选择。' },
]

const directories = ref<DirectorySummary[]>([])
const units = ref<UnitRecord[]>([])
const actions = ref<ActionSnapshot[]>([])
const selectedDir = ref('')
const selectedUnit = ref('')
const activeTab = ref<StatusTab>('all')
const selectedAction = ref<ActionSnapshot | null>(null)
const modal = ref<DecisionModal | null>(null)
const confirmOperationID = ref('')
const reason = ref('')
const submitting = ref(false)
const submitError = ref('')

let directoriesRequestID = 0
let unitsRequestID = 0
let actionsRequestID = 0

const directoryByPath = computed(() => new Map(directories.value.map(directory => [directory.path, directory])))
const unitDirectoryByID = computed(() => new Map(units.value.map(unit => [unit.unit_id, unit.dir_path || ''])))

const unitOptions = computed(() => {
  if (!selectedDir.value) return units.value
  const prefix = `${selectedDir.value}/`
  return units.value.filter(unit => unit.dir_path === selectedDir.value || (unit.dir_path ?? '').startsWith(prefix))
})

function statusKey(action: ActionSnapshot): string {
  return (action.effective_status || action.phase || '').toLowerCase()
}

const groupedActions = computed<Record<StatusTab, ActionSnapshot[]>>(() => {
  const groups: Record<StatusTab, ActionSnapshot[]> = {
    all: [],
    triage: [],
    reconciling: [],
    cooldown: [],
    conflict: [],
    done: [],
  }
  for (const action of actions.value) {
    groups.all.push(action)
    const key = statusKey(action)
    if (key === 'unknown' || key === 'manual_review') groups.triage.push(action)
    else if (key === 'reconciling') groups.reconciling.push(action)
    else if (key === 'cooldown') groups.cooldown.push(action)
    else if (key === 'conflict_aborted') groups.conflict.push(action)
    else if (key === 'succeeded' || key === 'aborted') groups.done.push(action)
  }
  return groups
})

const tabs = computed(() => statusTabs.map(tab => ({ ...tab, count: groupedActions.value[tab.id].length })))
const visibleActions = computed(() => groupedActions.value[activeTab.value])

const guidance = computed<TriageGuidance>(() => selectedAction.value?.triage_guidance ?? {})
const checklist = computed(() => guidance.value.checklist ?? [])
const cooldownRemaining = computed(() => selectedAction.value?.cooldown_remaining_ms ?? 0)
const suppressedCooldownCount = computed(() => selectedAction.value?.suppressed_cooldown_count ?? 0)

const decisionValid = computed(() => {
  const current = modal.value
  if (!current || submitting.value) return false
  return confirmOperationID.value === current.action.operation_id
    && Array.from(reason.value.trim()).length >= 4
})

function actionDirectory(action: ActionSnapshot): string {
  if (action.dir_path) return action.dir_path
  return unitDirectoryByID.value.get(action.unit_id) ?? ''
}

function canOperate(action: ActionSnapshot): boolean {
  const dir = actionDirectory(action)
  if (!dir) return false
  return directoryByPath.value.get(dir)?.can_operate ?? false
}

function isTriageEligible(action: ActionSnapshot): boolean {
  const key = statusKey(action)
  return key === 'unknown' || key === 'manual_review'
}

function formatDuration(ms: number): string {
  const totalSeconds = Math.max(1, Math.ceil(ms / 1000))
  const minutes = Math.floor(totalSeconds / 60)
  const seconds = totalSeconds % 60
  return `${String(minutes).padStart(2, '0')}:${String(seconds).padStart(2, '0')}`
}

function decisionLabel(decision: Decision): string {
  if (decision === 'confirm_succeeded') return '确认已生效'
  if (decision === 'abort') return '标记中止'
  return '强制单次补发'
}

function reconcileSelection() {
  const current = selectedAction.value
  if (!current) return
  const match = actions.value.find(action =>
    action.operation_id === current.operation_id
    && action.unit_id === current.unit_id
    && action.reflex_addr === current.reflex_addr)
  if (!match) {
    selectedAction.value = null
    closeModal()
    return
  }
  selectedAction.value = match
  if (!canOperate(match) || !isTriageEligible(match)) closeModal()
}

function closeModal() {
  modal.value = null
  confirmOperationID.value = ''
  reason.value = ''
  submitError.value = ''
}

function resetForIdentity() {
  directoriesRequestID += 1
  unitsRequestID += 1
  actionsRequestID += 1
  directories.value = []
  units.value = []
  actions.value = []
  selectedAction.value = null
  closeModal()
  submitting.value = false
}

async function loadActions(epoch: number) {
  const requestID = ++actionsRequestID
  const dir = selectedDir.value
  const unitID = selectedUnit.value
  const params = new URLSearchParams()
  if (dir) params.set('dir', dir)
  if (unitID) params.set('unit_id', unitID)
  const query = params.toString()
  const path = `/api/v1/actions${query ? `?${query}` : ''}`
  try {
    const response = await apiFetch<ActionSnapshot[]>(path)
    if (epoch !== sessionState.epoch || requestID !== actionsRequestID) return
    actions.value = response
    reconcileSelection()
  } catch (error) {
    if (epoch !== sessionState.epoch || requestID !== actionsRequestID) return
    if (!(error instanceof NotFoundError)) return
    if (dir || unitID) {
      selectedDir.value = ''
      selectedUnit.value = ''
      selectedAction.value = null
      closeModal()
      await loadActions(epoch)
      return
    }
    actions.value = []
    selectedAction.value = null
    closeModal()
  }
}

async function loadDirectoryUnits(epoch: number) {
  const requestID = ++directoriesRequestID
  try {
    const response = await apiFetch<DirectoryListResponse>('/api/v1/directories')
    if (epoch !== sessionState.epoch || requestID !== directoriesRequestID) return
    directories.value = response.directories
    const active = response.directories.filter(directory => directory.active_unit_count > 0)
    const unitRequestID = ++unitsRequestID
    const details = await Promise.all(active.map(async directory => {
      try {
        return await apiFetch<DirectoryDetail>(`/api/v1/directories/detail?${directoryQuery(directory.path)}`)
      } catch {
        return null
      }
    }))
    if (epoch !== sessionState.epoch || requestID !== directoriesRequestID || unitRequestID !== unitsRequestID) return
    units.value = details.flatMap((detail, index) => {
      const directory = active[index]
      return (detail?.units ?? []).map(unit => ({
        ...unit,
        dir_path: unit.dir_path || directory.path,
      }))
    })
  } catch (error) {
    if (epoch !== sessionState.epoch || requestID !== directoriesRequestID) return
    if (error instanceof NotFoundError) {
      directories.value = []
      units.value = []
    }
  }
}

function onDirChange(value: string) {
  selectedDir.value = value
  selectedUnit.value = ''
  void loadActions(sessionState.epoch)
}

function onUnitChange(value: string) {
  selectedUnit.value = value
  void loadActions(sessionState.epoch)
}

function clearScope(field: 'dir' | 'unit_id') {
  if (field === 'dir') {
    selectedDir.value = ''
    selectedUnit.value = ''
  } else {
    selectedUnit.value = ''
  }
  void loadActions(sessionState.epoch)
}

function selectAction(action: ActionSnapshot) {
  selectedAction.value = action
  closeModal()
}

function openDecision(decision: Decision) {
  const action = selectedAction.value
  if (!action || !canOperate(action) || !isTriageEligible(action)) return
  if (decision === 'force_retry' && action.revoked === true) return
  confirmOperationID.value = ''
  reason.value = ''
  submitError.value = ''
  modal.value = { action, decision }
}

async function submitDecision() {
  const current = modal.value
  if (!current || !decisionValid.value) return
  const epoch = sessionState.epoch
  submitting.value = true
  submitError.value = ''
  try {
    const response = await apiFetch<ActionSnapshot>('/api/v1/actions/triage', {
      method: 'POST',
      body: JSON.stringify({
        unit_id: current.action.unit_id,
        reflex_addr: current.action.reflex_addr,
        resource_key: current.action.resource_key,
        operation_id: current.action.operation_id,
        confirm_operation_id: confirmOperationID.value,
        decision: current.decision,
        reason: reason.value.trim(),
      }),
    })
    if (epoch !== sessionState.epoch) return
    actions.value = actions.value.map(action =>
      action.operation_id === current.action.operation_id && action.unit_id === current.action.unit_id
        ? (response ?? action)
        : action)
    if (selectedAction.value?.operation_id === current.action.operation_id) {
      selectedAction.value = response ?? selectedAction.value
    }
    closeModal()
  } catch (error) {
    if (epoch !== sessionState.epoch) return
    submitError.value = error instanceof Error ? error.message : '裁决提交失败'
  } finally {
    if (epoch === sessionState.epoch) submitting.value = false
  }
}

function onKeydown(event: KeyboardEvent) {
  if (event.key === 'Escape' && modal.value) {
    event.preventDefault()
    event.stopPropagation()
    closeModal()
  }
}

watch(() => sessionState.ready, ready => {
  if (!ready) {
    resetForIdentity()
    return
  }
  const epoch = sessionState.epoch
  void loadDirectoryUnits(epoch)
  void loadActions(epoch)
}, { immediate: true })

watch(() => sessionState.resyncToken, () => {
  if (!sessionState.ready) return
  const epoch = sessionState.epoch
  void loadDirectoryUnits(epoch)
  void loadActions(epoch)
})

onMounted(() => {
  window.addEventListener('keydown', onKeydown)
})

onBeforeUnmount(() => {
  window.removeEventListener('keydown', onKeydown)
})
</script>

<template>
  <div class="actions-layout">
    <section class="actions-main">
      <div class="actions-header">
        <h2 class="mono">动作与裁决</h2>
        <div class="actions-scopes">
          <label class="secondary mono">
            目录
            <select name="dir" :value="selectedDir" @change="onDirChange(($event.target as HTMLSelectElement).value)">
              <option value="">全部目录</option>
              <option v-for="directory in directories" :key="directory.path" :value="directory.path">{{ directory.path }}</option>
            </select>
          </label>
          <button type="button" class="mono" data-clear-scope="dir" @click="clearScope('dir')">清空目录</button>
          <label class="secondary mono">
            神经
            <select name="unit_id" :value="selectedUnit" @change="onUnitChange(($event.target as HTMLSelectElement).value)">
              <option value="">全部神经</option>
              <option v-for="unit in unitOptions" :key="unit.unit_id" :value="unit.unit_id">{{ unit.unit_id }}</option>
            </select>
          </label>
          <button type="button" class="mono" data-clear-scope="unit_id" @click="clearScope('unit_id')">清空神经</button>
        </div>
      </div>

      <div class="tabs" role="tablist" aria-label="动作状态分类">
        <button
          v-for="tab in tabs"
          :key="tab.id"
          type="button"
          role="tab"
          class="tab mono"
          :aria-selected="activeTab === tab.id"
          @click="activeTab = tab.id"
        >{{ tab.label }} {{ tab.count }}</button>
      </div>

      <div class="action-list" role="tabpanel">
        <div v-if="visibleActions.length === 0" class="muted">当前范围暂无可观测动作。</div>
        <button
          v-for="action in visibleActions"
          :key="`${action.unit_id}:${action.operation_id}`"
          type="button"
          class="action-row"
          :class="{ selected: selectedAction?.operation_id === action.operation_id }"
          :data-operation-id="action.operation_id"
          @click="selectAction(action)"
        >
          <span class="mono action-status" :class="`status-${statusKey(action)}`">{{ action.effective_status || action.phase }}</span>
          <span class="mono">{{ action.unit_id }}</span>
          <span class="secondary mono">{{ action.reflex_addr }}</span>
          <span class="mono">{{ action.resource_key }}</span>
          <span v-if="action.revoked" class="crimson mono">已撤权</span>
        </button>
      </div>
    </section>

    <Teleport defer to="#hud-inspector-slot">
      <div class="inspector-body" data-testid="actions-inspector">
        <template v-if="selectedAction">
          <div class="inspector-section" data-testid="action-trigger">
            <h3 class="mono">① 发生了什么</h3>
            <p>{{ guidance.trigger_summary || '暂无触发摘要' }}</p>
            <span class="secondary mono">目标动作：{{ selectedAction.reflex_addr }} · {{ selectedAction.resource_key }}</span>
          </div>

          <div v-if="guidance.block_reason" class="inspector-section" data-testid="action-block-reason">
            <h3 class="mono">② 为何暂停交由人工</h3>
            <p>{{ guidance.block_reason }}</p>
          </div>

          <div class="inspector-section" data-testid="action-checklist">
            <h3 class="mono">③ 请您核查的事项与决策依据</h3>
            <ul class="checklist">
              <li v-for="(item, index) in checklist" :key="index">{{ item }}</li>
            </ul>
            <ul class="decision-guidance">
              <li v-for="criterion in decisionCriteria" :key="criterion.label" data-decision-guidance>
                {{ criterion.text }}
              </li>
            </ul>
          </div>

          <div v-if="cooldownRemaining > 0" class="inspector-section" data-testid="action-cooldown">
            <span class="secondary">绝对不应期</span>
            <span class="mono amber">{{ formatDuration(cooldownRemaining) }}</span>
            <span class="mono amber">抑制 {{ suppressedCooldownCount }} 次</span>
          </div>

          <div
            v-if="isTriageEligible(selectedAction) && canOperate(selectedAction)"
            class="inspector-section decision-actions"
            data-testid="action-decisions"
          >
            <button type="button" @click="openDecision('confirm_succeeded')">确认已生效</button>
            <button type="button" @click="openDecision('abort')">标记中止</button>
            <button
              type="button"
              :disabled="selectedAction.revoked === true"
              @click="openDecision('force_retry')"
            >强制单次补发</button>
            <span v-if="selectedAction.revoked === true" class="crimson mono">已撤权禁止补发</span>
          </div>

          <details class="technical-trace">
            <summary>▸ 技术追踪字段</summary>
            <div class="mono">OperationID: {{ selectedAction.operation_id }}</div>
            <div class="mono">AuthzEpoch: {{ selectedAction.authz_epoch ?? '—' }}</div>
            <div class="mono">Causal: {{ JSON.stringify(selectedAction.causal ?? {}) }}</div>
          </details>
        </template>
        <div v-else class="muted" data-testid="actions-inspector-empty">选择一条动作，查看人类易懂的前因后果与人工裁决指引。</div>
      </div>
    </Teleport>

    <div v-if="modal" class="token-dialog-backdrop" data-testid="triage-backdrop" @click.self="closeModal">
      <div
        class="token-dialog triage-dialog"
        role="dialog"
        aria-modal="true"
        aria-label="人工裁决二次确认"
      >
        <h2 class="mono crimson">二次确认 · {{ decisionLabel(modal.decision) }}</h2>
        <p class="secondary">请输入精确 OperationID 并填写不少于 4 个字符的审计理由。</p>
        <form @submit.prevent="submitDecision">
          <label class="secondary mono">输入精确 OperationID：{{ modal.action.operation_id }}</label>
          <input
            v-model="confirmOperationID"
            name="confirm_operation_id"
            autocomplete="off"
            class="mono"
          />
          <label class="secondary">审计理由</label>
          <textarea v-model="reason" name="reason" rows="3" />
          <span v-if="submitError" class="crimson">{{ submitError }}</span>
          <div class="inspector-actions">
            <button type="submit" :disabled="!decisionValid">提交裁决</button>
            <button type="button" @click="closeModal">取消</button>
          </div>
        </form>
      </div>
    </div>
  </div>
</template>
