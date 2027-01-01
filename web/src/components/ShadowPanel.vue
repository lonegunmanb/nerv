<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { apiFetch, NotFoundError, sessionState } from '../api/client'

interface ShadowDiffRecord {
  unit_id: string
  shadow_judge: string
  primary_judge: string
  resource_key?: string
  event_id?: string
  agreed: boolean
  primary_outcome: string
  shadow_outcome: string
  primary_summary: string
  shadow_summary: string
  primary_latency_ms: number
  shadow_latency_ms: number
  shadow_cost_usd: number
  observed_at: string
}

interface ShadowSummary {
  unit_id: string
  shadow_judge: string
  total_compared: number
  agreed_count: number
  disagreed_count: number
  agreement_rate: number
  total_primary_latency_ms: number
  total_shadow_latency_ms: number
  avg_primary_latency_ms: number
  avg_shadow_latency_ms: number
  total_shadow_cost_usd: number
  diffs?: ShadowDiffRecord[]
}

const props = defineProps<{
  unitId: string
  selectedJudge?: string
}>()

const emit = defineEmits<{
  (event: 'active', active: boolean): void
}>()

const summaries = ref<ShadowSummary[]>([])
const diffs = ref<ShadowDiffRecord[]>([])
const loading = ref(false)
const summaryDegraded = ref(false)
const diffsDegraded = ref(false)
const degradationMessage = ref('')
let requestSequence = 0

const activeShadowJudge = computed(() => {
  const selected = props.selectedJudge?.trim() ?? ''
  const exact = summaries.value.find(summary => summary.shadow_judge === selected)
  return exact?.shadow_judge ?? summaries.value[0]?.shadow_judge ?? ''
})

const activeSummary = computed(() => (
  summaries.value.find(summary => summary.shadow_judge === activeShadowJudge.value)
  ?? summaries.value[0]
  ?? null
))

const visible = computed(() => Boolean(props.selectedJudge?.trim()) || summaries.value.length > 0)

watch(visible, active => emit('active', active), { immediate: true })

function comparisonCount(summary: ShadowSummary): number {
  return Math.max(0, Number(summary.total_compared) || 0)
}

function agreementRate(summary: ShadowSummary): number {
  const total = comparisonCount(summary)
  if (total > 0) return Math.min(1, Math.max(0, (Number(summary.agreed_count) || 0) / total))
  return Number.isFinite(summary.agreement_rate) ? Math.min(1, Math.max(0, summary.agreement_rate)) : 0
}

function formatPercent(value: number): string {
  return `${(value * 100).toFixed(1)}%`
}

function averagePrimary(summary: ShadowSummary): number {
  const total = comparisonCount(summary)
  if (total > 0) return (Number(summary.total_primary_latency_ms) || 0) / total
  return Number(summary.avg_primary_latency_ms) || 0
}

function averageShadow(summary: ShadowSummary): number {
  const total = comparisonCount(summary)
  if (total > 0) return (Number(summary.total_shadow_latency_ms) || 0) / total
  return Number(summary.avg_shadow_latency_ms) || 0
}

function formatMS(value: number): string {
  const safe = Number.isFinite(value) ? value : 0
  return `${Number.isInteger(safe) ? safe.toFixed(0) : safe.toFixed(1)}ms`
}

function formatSignedMS(value: number): string {
  const safe = Number.isFinite(value) ? value : 0
  const magnitude = Math.abs(safe)
  const text = `${Number.isInteger(magnitude) ? magnitude.toFixed(0) : magnitude.toFixed(1)}ms`
  if (safe > 0) return `+${text}`
  if (safe < 0) return `-${text}`
  return text
}

function latencyDelta(summary: ShadowSummary): number {
  return averageShadow(summary) - averagePrimary(summary)
}

function formatCost(value: number): string {
  const safe = Number.isFinite(value) ? Math.max(0, value) : 0
  return `$${safe.toFixed(4)}`
}

function diffLatencyDelta(diff: ShadowDiffRecord): number {
  return (Number(diff.shadow_latency_ms) || 0) - (Number(diff.primary_latency_ms) || 0)
}

function outcomeSummary(summary: string | undefined, outcome: string | undefined): string {
  const text = (summary ?? '').trim()
  if (text) return text
  return (outcome ?? '').trim() || '—'
}

function diffLabel(diff: ShadowDiffRecord): string {
  return diff.event_id?.trim() || diff.resource_key?.trim() || '—'
}

async function loadDiffs(sequence: number, unitId: string) {
  const epoch = sessionState.epoch
  const shadowJudge = activeShadowJudge.value
  if (!shadowJudge) {
    diffs.value = []
    return
  }
  const params = new URLSearchParams({
    unit_id: unitId,
    shadow_judge: shadowJudge,
    limit: '50',
  })
  try {
    const records = await apiFetch<ShadowDiffRecord[]>(`/api/v1/shadow/diffs?${params.toString()}`)
    if (sequence !== requestSequence || epoch !== sessionState.epoch) return
    diffs.value = Array.isArray(records) ? records : []
    diffsDegraded.value = false
  } catch {
    if (sequence !== requestSequence || epoch !== sessionState.epoch) return
    diffs.value = []
    diffsDegraded.value = true
  }
}

async function loadShadow() {
  const sequence = ++requestSequence
  const epoch = sessionState.epoch
  const unitId = props.unitId.trim()
  summaries.value = []
  diffs.value = []
  summaryDegraded.value = false
  diffsDegraded.value = false
  degradationMessage.value = ''
  if (!unitId) {
    loading.value = false
    return
  }
  loading.value = true
  try {
    const params = new URLSearchParams({ unit_id: unitId })
    const list = await apiFetch<ShadowSummary[]>(`/api/v1/shadow/summary?${params.toString()}`)
    if (sequence !== requestSequence || epoch !== sessionState.epoch) return
    summaries.value = Array.isArray(list) ? list : []
  } catch (error) {
    if (sequence !== requestSequence || epoch !== sessionState.epoch) return
    summaryDegraded.value = true
    degradationMessage.value = error instanceof NotFoundError
      ? '影子对账数据不可见或已下线（404）'
      : '影子对账服务暂不可用'
    loading.value = false
    return
  }
  loading.value = false
  await loadDiffs(sequence, unitId)
}

watch(
  () => [props.unitId, props.selectedJudge] as const,
  () => { void loadShadow() },
  { immediate: true },
)

watch(
  () => sessionState.epoch,
  () => { void loadShadow() },
)
</script>

<template>
  <div v-if="visible" class="shadow-panel inspector-body" data-testid="shadow-panel">
    <div class="inspector-header shadow-heading">
      <span class="mono crimson">▽ 影子双跑对账</span>
    </div>

    <div v-if="loading" class="inspector-section muted mono" data-testid="shadow-loading">
      正在读取影子对账…
    </div>

    <div
      v-else-if="summaryDegraded"
      class="inspector-section muted mono"
      data-testid="shadow-degraded"
    >
      {{ degradationMessage }}
    </div>

    <div
      v-else-if="summaries.length === 0"
      class="inspector-section muted mono"
      data-testid="shadow-empty"
    >
      暂无影子对账数据。影子 judge 完成对比后将在此显示一致率与分歧。
    </div>

    <template v-else>
      <div
        v-for="summary in summaries"
        :key="`${summary.unit_id}:${summary.shadow_judge}`"
        class="inspector-section shadow-summary"
        data-testid="shadow-summary"
        :data-shadow-judge="summary.shadow_judge"
        :data-active="summary.shadow_judge === activeSummary?.shadow_judge ? 'true' : 'false'"
      >
        <div class="shadow-row shadow-title">
          <span class="mono">{{ summary.shadow_judge }}</span>
          <span class="mono secondary">对比 {{ comparisonCount(summary) }}</span>
        </div>
        <div class="shadow-metrics">
          <div class="shadow-metric">
            <span class="secondary">一致率</span>
            <span class="mono" data-testid="shadow-agreement">{{ formatPercent(agreementRate(summary)) }}</span>
          </div>
          <div class="shadow-metric">
            <span class="secondary">一致 / 分歧</span>
            <span class="mono">{{ summary.agreed_count }} / {{ summary.disagreed_count }}</span>
          </div>
          <div class="shadow-metric">
            <span class="secondary">主判 avg</span>
            <span class="mono" data-testid="shadow-primary-avg">{{ formatMS(averagePrimary(summary)) }}</span>
          </div>
          <div class="shadow-metric">
            <span class="secondary">影子 avg</span>
            <span class="mono" data-testid="shadow-shadow-avg">{{ formatMS(averageShadow(summary)) }}</span>
          </div>
          <div class="shadow-metric">
            <span class="secondary">延迟差</span>
            <span class="mono amber" data-testid="shadow-latency-delta">{{ formatSignedMS(latencyDelta(summary)) }}</span>
          </div>
          <div class="shadow-metric">
            <span class="secondary">影子成本</span>
            <span class="mono" data-testid="shadow-cost">{{ formatCost(summary.total_shadow_cost_usd) }}</span>
          </div>
        </div>
      </div>

      <div class="inspector-section shadow-diffs-section">
        <div class="shadow-row shadow-title">
          <span class="secondary">最近对比明细</span>
          <span class="mono muted">{{ diffs.length }}</span>
        </div>
        <div v-if="diffsDegraded" class="muted mono" data-testid="shadow-diffs-degraded">
          分歧明细不可用（已降级）
        </div>
        <div v-else-if="diffs.length === 0" class="muted mono" data-testid="shadow-diffs-empty">
          暂无对账明细。
        </div>
        <div v-else class="shadow-table-wrap">
          <table class="shadow-table mono" data-testid="shadow-diffs">
            <thead>
              <tr>
                <th scope="col">事件</th>
                <th scope="col">主判</th>
                <th scope="col">影子</th>
                <th scope="col">延迟差</th>
                <th scope="col">结论</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="(diff, index) in diffs"
                :key="`${diff.event_id ?? diff.resource_key ?? index}:${index}`"
                data-testid="shadow-diff-row"
                :data-agreed="diff.agreed ? 'true' : 'false'"
                :class="diff.agreed ? 'diff-agreed' : 'diff-disagreed'"
              >
                <td class="shadow-event" :title="diffLabel(diff)">{{ diffLabel(diff) }}</td>
                <td :title="outcomeSummary(diff.primary_summary, diff.primary_outcome)">
                  {{ outcomeSummary(diff.primary_summary, diff.primary_outcome) }}
                </td>
                <td :title="outcomeSummary(diff.shadow_summary, diff.shadow_outcome)">
                  {{ outcomeSummary(diff.shadow_summary, diff.shadow_outcome) }}
                </td>
                <td class="numeric">{{ formatSignedMS(diffLatencyDelta(diff)) }}</td>
                <td :class="diff.agreed ? 'sage' : 'crimson'">{{ diff.agreed ? '一致' : '分歧' }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </template>
  </div>
</template>

<style scoped>
.shadow-panel {
  display: flex;
  flex-direction: column;
  gap: 8px;
  min-width: 0;
  border-radius: 0;
  color: var(--nerv-text-primary);
  font-variant-numeric: tabular-nums;
}

.shadow-heading {
  border-top: 1px solid var(--nerv-border-strong);
  padding-top: 8px;
}

.shadow-summary[data-active="true"] {
  border-color: var(--nerv-sig-ice);
  background: var(--nerv-sig-ice-tint);
}

.shadow-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  min-width: 0;
}

.shadow-title {
  overflow-wrap: anywhere;
}

.shadow-metrics {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 6px;
}

.shadow-metric {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
  border-radius: 0;
}

.shadow-metric .secondary {
  font-size: 11px;
}

.shadow-table-wrap {
  max-height: 240px;
  overflow: auto;
  border: 1px solid var(--nerv-border-subtle);
  border-radius: 0;
}

.shadow-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 11px;
  font-variant-numeric: tabular-nums;
}

.shadow-table th,
.shadow-table td {
  border-bottom: 1px solid var(--nerv-border-subtle);
  padding: 4px 5px;
  text-align: left;
  vertical-align: top;
  max-width: 84px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.shadow-table th {
  color: var(--nerv-text-secondary);
  font-weight: 600;
  background: var(--nerv-bg-elevated);
  position: sticky;
  top: 0;
}

.shadow-table tr:last-child td {
  border-bottom: none;
}

.shadow-table .numeric {
  text-align: right;
  font-variant-numeric: tabular-nums;
}

.shadow-table .diff-agreed td:last-child {
  color: var(--nerv-sig-sage-bright);
}

.shadow-table .diff-disagreed {
  background: var(--nerv-sig-crimson-tint);
}

.shadow-table .diff-disagreed td:last-child {
  color: var(--nerv-sig-crimson-bright);
}

.shadow-event {
  color: var(--nerv-text-primary);
}
</style>
