<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import { ApiError, apiFetch, sessionState } from '../api/client'

interface EvidenceLineage {
  evidence_key: string
  max_pos: number
  max_neg: number
  anchor_at: string
  contribution: number
  source?: string
}

interface NeuronSnapshot {
  unit_id: string
  neuron_addr: string
  resource_key: string
  potential: number
  threshold: number
  in_cooldown: boolean
  suppressed_count: number
  revoked: boolean
  top_evidence: EvidenceLineage[]
  updated_at: string
}

interface BlindspotSample {
  signal_id: string
  signal_type?: string
  signal_name?: string
  resource_key?: string
  observed_at: string
  payload_excerpt: string
}

interface BlindspotSamplesResponse {
  samples: BlindspotSample[]
  seen_count: number
  dropped_quota_count: number
}

type LifecycleAction = 'sleep' | 'wake' | 'resolve'

const props = defineProps<{
  unitId: string
}>()

const emit = defineEmits<{
  (event: 'active', active: boolean): void
}>()

const snapshots = ref<NeuronSnapshot[]>([])
const samples = ref<BlindspotSample[]>([])
const seenCount = ref(0)
const droppedQuotaCount = ref(0)
const loading = ref(false)
const neuronDegraded = ref(false)
const blindspotDegraded = ref(false)
const neuronDegradationMessage = ref('')
const blindspotDegradationMessage = ref('')
const pendingAction = ref<LifecycleAction | null>(null)
const confirmReason = ref('')
const submitting = ref(false)
const actionError = ref('')
const actionNotice = ref('')
let requestSequence = 0
let refreshTimer: ReturnType<typeof setTimeout> | null = null
let refreshInFlight = false
let activeRefreshUnitId = ''
let activeRefreshEpoch = -1
let disposed = false

const REFRESH_INTERVAL_MS = 3000

const visible = computed(() => props.unitId.trim().length > 0)

watch(visible, active => emit('active', active), { immediate: true })

const confirmReasonValid = computed(() => confirmReason.value.trim().length >= 4)

function positiveEvidenceFor(snapshot: NeuronSnapshot): EvidenceLineage[] {
  return (snapshot.top_evidence ?? []).filter(line => safeNumber(line.max_pos) > 0)
}

function negativeEvidenceFor(snapshot: NeuronSnapshot): EvidenceLineage[] {
  return (snapshot.top_evidence ?? []).filter(line => safeNumber(line.max_neg) > 0)
}

function safeNumber(value: number, fallback = 0): number {
  return Number.isFinite(value) ? value : fallback
}

function formatPotential(snapshot: NeuronSnapshot | null): string {
  if (!snapshot) return '0.00 / 1.00'
  const rawPotential = safeNumber(snapshot.potential)
  const potential = Object.is(rawPotential, -0) ? 0 : rawPotential
  const threshold = safeNumber(snapshot.threshold) > 0 ? safeNumber(snapshot.threshold) : 1
  return `${potential.toFixed(2)} / ${threshold.toFixed(2)}`
}

function formatContribution(value: number): string {
  const safe = safeNumber(value)
  return `${safe >= 0 ? '+' : ''}${safe.toFixed(2)}`
}

function lifecycleLabel(action: LifecycleAction): string {
  switch (action) {
    case 'sleep':
      return '休眠'
    case 'wake':
      return '唤醒'
    case 'resolve':
      return '完结'
  }
}

function beginAction(action: LifecycleAction) {
  pendingAction.value = action
  confirmReason.value = ''
  actionError.value = ''
  actionNotice.value = ''
}

function cancelAction() {
  pendingAction.value = null
  confirmReason.value = ''
  actionError.value = ''
}

async function submitLifecycle() {
  const action = pendingAction.value
  const unitId = props.unitId.trim()
  const reason = confirmReason.value.trim()
  if (!action || !unitId || reason.length < 4) return
  submitting.value = true
  actionError.value = ''
  actionNotice.value = ''
  try {
    await apiFetch(`/api/v1/units/${encodeURIComponent(unitId)}/lifecycle`, {
      method: 'POST',
      body: JSON.stringify({
        action,
        confirm_unit_id: unitId,
        reason,
      }),
    })
    actionNotice.value = `单元已${lifecycleLabel(action)}`
    pendingAction.value = null
    confirmReason.value = ''
    await loadAll(true)
  } catch (error) {
    actionError.value = error instanceof Error ? error.message : '生命周期操作失败'
  } finally {
    submitting.value = false
  }
}

function isCurrent(token: number, unitId: string, epoch: number): boolean {
  return !disposed && token === requestSequence && unitId === props.unitId.trim() && epoch === sessionState.epoch
}

async function loadNeurons(token: number, unitId: string, epoch: number) {
  if (!isCurrent(token, unitId, epoch)) return
  try {
    const list = await apiFetch<NeuronSnapshot[]>(`/api/v1/units/${encodeURIComponent(unitId)}/neurons`)
    if (!isCurrent(token, unitId, epoch)) return
    snapshots.value = Array.isArray(list) ? list : []
  } catch (error) {
    if (!isCurrent(token, unitId, epoch)) return
    snapshots.value = []
    neuronDegraded.value = true
    neuronDegradationMessage.value = error instanceof ApiError && error.status === 403
      ? '无权查看该单元的神经元电位（403）'
      : '神经元电位服务暂不可用'
  } finally {
    if (isCurrent(token, unitId, epoch)) {
      loading.value = false
    }
  }
}

async function loadBlindspot(token: number, unitId: string, epoch: number) {
  if (!isCurrent(token, unitId, epoch)) return
  try {
    const response = await apiFetch<BlindspotSamplesResponse>('/api/v1/blindspot/samples?limit=50')
    if (!isCurrent(token, unitId, epoch)) return
    samples.value = Array.isArray(response?.samples) ? response.samples : []
    seenCount.value = Number(response?.seen_count) || 0
    droppedQuotaCount.value = Number(response?.dropped_quota_count) || 0
  } catch (error) {
    if (!isCurrent(token, unitId, epoch)) return
    samples.value = []
    seenCount.value = 0
    droppedQuotaCount.value = 0
    blindspotDegraded.value = true
    blindspotDegradationMessage.value = error instanceof ApiError && error.status === 403
      ? '盲区抽检仅对根目录 Owner 开放（403）'
      : '盲区样本服务暂不可用'
  }
}

async function loadAll(force = false) {
  if (disposed) return
  const unitId = props.unitId.trim()
  const epoch = sessionState.epoch
  if (!force && refreshInFlight && unitId === activeRefreshUnitId && epoch === activeRefreshEpoch) {
    return
  }
  stopRefreshTimer()
  const token = ++requestSequence
  activeRefreshUnitId = unitId
  activeRefreshEpoch = epoch
  refreshInFlight = true
  neuronDegraded.value = false
  neuronDegradationMessage.value = ''
  blindspotDegraded.value = false
  blindspotDegradationMessage.value = ''
  if (!unitId) {
    snapshots.value = []
    loading.value = false
  } else {
    loading.value = true
  }
  const tasks: Promise<void>[] = [loadBlindspot(token, unitId, epoch)]
  if (unitId) {
    tasks.unshift(loadNeurons(token, unitId, epoch))
  }
  try {
    await Promise.all(tasks)
  } finally {
    if (!disposed && token === requestSequence) {
      refreshInFlight = false
      scheduleRefresh()
    }
  }
}

function stopRefreshTimer() {
  if (refreshTimer !== null) {
    clearTimeout(refreshTimer)
    refreshTimer = null
  }
}

function scheduleRefresh() {
  if (disposed) return
  stopRefreshTimer()
  refreshTimer = setTimeout(() => {
    refreshTimer = null
    void loadAll()
  }, REFRESH_INTERVAL_MS)
}

onBeforeUnmount(() => {
  disposed = true
  requestSequence += 1
  stopRefreshTimer()
})

watch(
  () => props.unitId,
  () => {
    pendingAction.value = null
    confirmReason.value = ''
    actionError.value = ''
    actionNotice.value = ''
    void loadAll(true)
  },
  { immediate: true },
)

watch(
  () => sessionState.epoch,
  () => { void loadAll(true) },
)

defineExpose({
  refresh: () => loadAll(true),
  refreshIntervalMs: REFRESH_INTERVAL_MS,
})
</script>

<template>
  <div v-if="visible" class="neuron-panel inspector-body" data-testid="neuron-panel">
    <div class="inspector-header neuron-heading">
      <span class="mono amber">◇ 神经元电位 · 盲区抽检</span>
      <span class="mono muted">{{ snapshots.length }} 核</span>
    </div>

    <div v-if="neuronDegraded" class="inspector-section muted mono" data-testid="neuron-degraded">
      {{ neuronDegradationMessage }}
    </div>

    <div v-else-if="loading && snapshots.length === 0" class="inspector-section muted mono" data-testid="neuron-loading">
      正在读取神经元电位…
    </div>

    <div v-else-if="snapshots.length === 0" class="inspector-section muted mono" data-testid="neuron-empty">
      暂无神经元电位。
    </div>

    <template v-else>
      <div
        v-for="snapshot in snapshots"
        :key="`${snapshot.unit_id}:${snapshot.neuron_addr}:${snapshot.resource_key}`"
        class="inspector-section neuron-core"
        data-testid="neuron-snapshot"
        :data-in-cooldown="snapshot.in_cooldown ? 'true' : 'false'"
        :data-revoked="snapshot.revoked ? 'true' : 'false'"
      >
        <div class="neuron-row neuron-title">
          <span class="mono">{{ snapshot.neuron_addr }}</span>
          <span class="mono secondary">{{ snapshot.resource_key }}</span>
        </div>

        <div class="neuron-glyph-wrap" :class="{ cooldown: snapshot.in_cooldown }" data-testid="neuron-glyph">
          <svg class="neuron-glyph" viewBox="0 0 120 72" role="img" aria-label="四向汇聚箭头">
            <polygon class="arrow arrow-top" points="57,4 63,4 63,24 71,24 60,37 49,24 57,24" />
            <polygon class="arrow arrow-bottom" points="57,68 63,68 63,48 71,48 60,35 49,48 57,48" />
            <polygon class="arrow arrow-left" points="4,33 4,39 24,39 24,47 37,36 24,25 24,33" />
            <polygon class="arrow arrow-right" points="116,33 116,39 96,39 96,47 83,36 96,25 96,33" />
            <rect class="core" x="41" y="23" width="38" height="26" />
          </svg>
          <span
            class="neuron-glyph-readout mono"
            data-testid="neuron-potential"
            :data-in-cooldown="snapshot.in_cooldown ? 'true' : 'false'"
          >{{ formatPotential(snapshot) }}</span>
        </div>

        <div class="neuron-metrics">
          <div class="neuron-metric">
            <span class="secondary">电位 / 阈值</span>
            <span class="mono">{{ formatPotential(snapshot) }}</span>
          </div>
          <div class="neuron-metric">
            <span class="secondary">不应期</span>
            <span class="mono" :class="snapshot.in_cooldown ? 'amber' : 'muted'" data-testid="neuron-cooldown-state">
              {{ snapshot.in_cooldown ? 'COOLDOWN' : 'READY' }}
            </span>
          </div>
          <div class="neuron-metric">
            <span class="secondary">抑制次数</span>
            <span class="mono" data-testid="neuron-suppressed-count">{{ snapshot.suppressed_count }}</span>
          </div>
          <div class="neuron-metric">
            <span class="secondary">状态</span>
            <span class="mono" :class="snapshot.revoked ? 'crimson' : 'sage'">
              {{ snapshot.revoked ? 'REVOKED' : 'LIVE' }}
            </span>
          </div>
        </div>

        <div class="neuron-evidence" data-testid="neuron-positive-evidence">
          <div class="neuron-row">
            <span class="secondary">正向证据 Top-K</span>
            <span class="mono muted">{{ positiveEvidenceFor(snapshot).length }}</span>
          </div>
          <div v-if="positiveEvidenceFor(snapshot).length === 0" class="muted mono">暂无正向证据。</div>
          <ul v-else class="neuron-lineage">
            <li
              v-for="line in positiveEvidenceFor(snapshot)"
              :key="`pos:${line.evidence_key}`"
              class="neuron-lineage-row"
              data-testid="neuron-positive-evidence-item"
            >
              <span class="mono lineage-key" :title="line.evidence_key">{{ line.evidence_key }}</span>
              <span class="mono sage">+{{ safeNumber(line.max_pos).toFixed(2) }}</span>
              <span class="mono secondary">{{ formatContribution(line.contribution) }}</span>
            </li>
          </ul>
        </div>

        <div class="neuron-evidence" data-testid="neuron-negative-evidence">
          <div class="neuron-row">
            <span class="secondary">负向 / 辟谣证据 Top-K</span>
            <span class="mono muted">{{ negativeEvidenceFor(snapshot).length }}</span>
          </div>
          <div v-if="negativeEvidenceFor(snapshot).length === 0" class="muted mono">暂无负向证据。</div>
          <ul v-else class="neuron-lineage">
            <li
              v-for="line in negativeEvidenceFor(snapshot)"
              :key="`neg:${line.evidence_key}`"
              class="neuron-lineage-row"
              data-testid="neuron-negative-evidence-item"
            >
              <span class="mono lineage-key" :title="line.evidence_key">{{ line.evidence_key }}</span>
              <span class="mono crimson">-{{ safeNumber(line.max_neg).toFixed(2) }}</span>
              <span class="mono secondary">{{ formatContribution(line.contribution) }}</span>
            </li>
          </ul>
        </div>
      </div>
    </template>

    <div class="inspector-section neuron-lifecycle" data-testid="neuron-lifecycle">
        <div class="neuron-row">
          <span class="secondary">生命周期控制（二次确认）</span>
        </div>
        <div class="neuron-actions">
          <button type="button" data-testid="neuron-lifecycle-sleep" @click="beginAction('sleep')">休眠</button>
          <button type="button" data-testid="neuron-lifecycle-wake" @click="beginAction('wake')">唤醒</button>
          <button type="button" data-testid="neuron-lifecycle-resolve" @click="beginAction('resolve')">完结</button>
        </div>
        <div v-if="pendingAction" class="neuron-confirm" data-testid="neuron-confirm">
          <span class="secondary mono">二次确认：{{ lifecycleLabel(pendingAction) }} {{ unitId }}</span>
          <input
            v-model="confirmReason"
            type="text"
            placeholder="请输入审计理由（≥ 4 字）"
            data-testid="neuron-lifecycle-reason"
          />
          <div class="neuron-confirm-actions">
            <button
              type="button"
              class="crimson"
              :disabled="!confirmReasonValid || submitting"
              data-testid="neuron-lifecycle-confirm"
              @click="submitLifecycle"
            >确认{{ lifecycleLabel(pendingAction) }}</button>
            <button
              type="button"
              :disabled="submitting"
              data-testid="neuron-lifecycle-cancel"
              @click="cancelAction"
            >取消</button>
          </div>
        </div>
        <div v-if="actionError" class="mono crimson" data-testid="neuron-action-error">{{ actionError }}</div>
        <div v-if="actionNotice" class="mono sage" data-testid="neuron-action-notice">{{ actionNotice }}</div>
    </div>

    <div class="inspector-section neuron-blindspot" data-testid="neuron-blindspot">
      <div class="neuron-row">
        <span class="secondary">盲区蓄水池抽检</span>
        <span class="mono muted">{{ seenCount }} seen · {{ droppedQuotaCount }} dropped</span>
      </div>
      <div
        v-if="blindspotDegraded"
        class="muted mono"
        data-testid="neuron-blindspot-degraded"
      >{{ blindspotDegradationMessage }}</div>
      <div v-else-if="samples.length === 0" class="muted mono" data-testid="neuron-blindspot-empty">
        暂无未匹配野生信号样本。
      </div>
      <div v-else class="neuron-blindspot-list" data-testid="neuron-blindspot-samples">
        <div
          v-for="sample in samples"
          :key="sample.signal_id"
          class="neuron-blindspot-row"
          data-testid="neuron-blindspot-sample"
        >
          <div class="neuron-row">
            <span class="mono">{{ sample.signal_id }}</span>
            <span class="mono secondary">{{ sample.signal_type || sample.signal_name || 'wild' }}</span>
          </div>
          <span v-if="sample.resource_key" class="mono muted">{{ sample.resource_key }}</span>
          <span class="mono secondary sample-excerpt">{{ sample.payload_excerpt }}</span>
        </div>
      </div>
    </div>
  </div>
</template>

<style scoped>
.neuron-panel {
  display: flex;
  flex-direction: column;
  gap: 8px;
  min-width: 0;
  border-radius: 0;
  background: var(--nerv-bg-surface);
  color: var(--nerv-text-primary);
  font-variant-numeric: tabular-nums;
}

.neuron-heading {
  border-top: 1px solid var(--nerv-border-strong);
  padding-top: 8px;
}

.neuron-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  min-width: 0;
}

.neuron-title {
  overflow-wrap: anywhere;
}

.neuron-core {
  border: 1px solid var(--nerv-border-subtle);
  border-radius: 0;
  background: var(--nerv-bg-inset);
}

.neuron-core[data-in-cooldown="true"] {
  border-style: dashed;
  border-color: var(--nerv-sig-amber-bright);
}

.neuron-core[data-revoked="true"] {
  border-color: var(--nerv-sig-ash);
  opacity: 0.78;
}

.neuron-glyph-wrap {
  position: relative;
  display: flex;
  align-items: center;
  justify-content: center;
  min-height: 88px;
  border: 1px dashed transparent;
  border-radius: 0;
  background: var(--nerv-bg-void);
}

.neuron-glyph-wrap.cooldown {
  border-color: var(--nerv-sig-amber-bright);
  background: var(--nerv-sig-amber-tint);
}

.neuron-glyph {
  width: 120px;
  height: 72px;
  display: block;
}

.neuron-glyph .arrow {
  fill: var(--nerv-sig-ice);
}

.neuron-glyph-wrap.cooldown .arrow {
  fill: var(--nerv-sig-amber);
}

.neuron-glyph .core {
  fill: var(--nerv-bg-surface);
  stroke: var(--nerv-sig-ice-bright);
  stroke-width: 1;
}

.neuron-glyph-wrap.cooldown .core {
  stroke: var(--nerv-sig-amber-bright);
  stroke-dasharray: 3 2;
}

.neuron-glyph-readout {
  position: absolute;
  inset: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 10px;
  font-weight: 600;
  font-variant-numeric: tabular-nums;
  color: var(--nerv-text-primary);
  pointer-events: none;
  white-space: nowrap;
}

.neuron-glyph-wrap.cooldown .neuron-glyph-readout {
  color: var(--nerv-sig-amber-bright);
}

.neuron-metrics {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 6px;
}

.neuron-metric {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
  border-radius: 0;
}

.neuron-metric .secondary {
  font-size: 11px;
}

.neuron-evidence {
  display: flex;
  flex-direction: column;
  gap: 4px;
  min-width: 0;
  border-top: 1px solid var(--nerv-border-subtle);
  padding-top: 6px;
}

.neuron-lineage {
  margin: 0;
  padding: 0;
  list-style: none;
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.neuron-lineage-row {
  display: grid;
  grid-template-columns: minmax(0, 1fr) auto auto;
  align-items: center;
  gap: 6px;
  min-width: 0;
  border: 1px solid var(--nerv-border-subtle);
  background: var(--nerv-bg-surface);
  padding: 3px 5px;
  font-size: 11px;
  font-variant-numeric: tabular-nums;
}

.lineage-key {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.neuron-lifecycle {
  border: 1px solid var(--nerv-border-subtle);
  border-radius: 0;
  background: var(--nerv-bg-elevated);
}

.neuron-actions,
.neuron-confirm-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.neuron-actions button,
.neuron-confirm-actions button {
  padding: 4px 8px;
  border-radius: 0;
}

.neuron-confirm {
  display: flex;
  flex-direction: column;
  gap: 6px;
  border-top: 1px dashed var(--nerv-sig-amber);
  padding-top: 6px;
}

.neuron-confirm input {
  border-radius: 0;
  width: 100%;
}

.neuron-blindspot {
  display: flex;
  flex-direction: column;
  gap: 4px;
  border-top: 1px solid var(--nerv-border-subtle);
  padding-top: 8px;
}

.neuron-blindspot-list {
  display: flex;
  flex-direction: column;
  gap: 4px;
  max-height: 180px;
  overflow: auto;
}

.neuron-blindspot-row {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
  border: 1px solid var(--nerv-border-subtle);
  background: var(--nerv-bg-inset);
  padding: 4px 6px;
  font-size: 11px;
}

.sample-excerpt {
  overflow-wrap: anywhere;
  white-space: pre-wrap;
}
</style>
