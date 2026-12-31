<script setup lang="ts">
import { computed } from 'vue'

const props = defineProps<{
  kind: 'signal' | 'gate' | 'timeout' | 'neuron' | 'judge' | 'task' | 'reflex'
  state?: string
  cooldownRemainingMs?: number
  nibMissing?: boolean
  badgeCount?: number
}>()

const cooldownMs = computed(() => Math.max(0, props.cooldownRemainingMs ?? 0))
const hasCooldown = computed(() => props.kind === 'reflex' && cooldownMs.value > 0)

const cooldownText = computed(() => {
  if (!hasCooldown.value) return ''
  const totalSeconds = Math.max(1, Math.ceil(cooldownMs.value / 1000))
  const minutes = Math.floor(totalSeconds / 60)
  const seconds = totalSeconds % 60
  return `CD ${String(minutes).padStart(2, '0')}:${String(seconds).padStart(2, '0')}`
})

const strokeColor = computed(() => {
  const state = (props.state ?? '').toUpperCase()
  if (hasCooldown.value) return '#DFB564'
  if (['EXPIRED', 'UNKNOWN', 'MANUAL_REVIEW', 'CONFLICT', 'FAILED'].includes(state)) return '#DF7B7E'
  if (['RECONCILING', 'RECONCILING_READONLY', 'COOLDOWN', 'UNCERTAIN', 'THROTTLED'].includes(state)) return '#DFB564'
  if (['SUCCEEDED', 'READY', 'HEALTHY'].includes(state)) return '#7EC4A7'
  if (['ARMED', 'DISPATCHED'].includes(state)) return '#8DB4D6'
  if (['ARCHIVED', 'REVOKED', 'ABORTED', 'IDLE', 'INACTIVE'].includes(state)) return '#5C697A'
  return '#8DB4D6'
})
</script>

<template>
  <svg
    class="primitive-glyph"
    viewBox="0 0 52 40"
    width="52"
    height="40"
    role="img"
    aria-hidden="true"
    shape-rendering="geometricPrecision"
    :data-glyph-kind="kind"
  >
    <template v-if="kind === 'signal'">
      <polygon
        points="4,8 12,4 21,7 25,15 20,24 10,22"
        fill="none"
        :stroke="strokeColor"
        stroke-width="1.5"
        data-glyph-part="dish"
      />
      <line x1="12" y1="4" x2="14" y2="15" :stroke="strokeColor" stroke-width="1" data-glyph-part="facet" />
      <line x1="21" y1="7" x2="14" y2="15" :stroke="strokeColor" stroke-width="1" data-glyph-part="facet" />
      <line x1="15" y1="15" x2="31" y2="15" :stroke="strokeColor" stroke-width="1.5" data-glyph-part="feed" />
      <circle cx="32" cy="15" r="2" :fill="strokeColor" data-glyph-part="feed" />
      <path
        d="M35 9 A8 8 0 0 1 41 18 M37 12 A4 4 0 0 1 40 18"
        fill="none"
        :stroke="strokeColor"
        stroke-width="1.2"
        data-glyph-part="waves"
      />
    </template>

    <template v-else-if="kind === 'gate'">
      <polygon
        points="6,6 34,6 46,20 34,34 6,34"
        fill="none"
        :stroke="strokeColor"
        stroke-width="1.5"
      />
      <line x1="2" y1="12" x2="6" y2="12" :stroke="strokeColor" stroke-width="1.2" />
      <line x1="2" y1="20" x2="6" y2="20" :stroke="strokeColor" stroke-width="1.2" />
      <line x1="2" y1="28" x2="6" y2="28" :stroke="strokeColor" stroke-width="1.2" />
    </template>

    <template v-else-if="kind === 'timeout'">
      <polygon points="6,4 34,4 20,20" fill="none" :stroke="strokeColor" stroke-width="1.5" />
      <polygon points="34,36 6,36 20,20" fill="none" :stroke="strokeColor" stroke-width="1.5" />
      <line x1="20" y1="4" x2="20" y2="36" :stroke="strokeColor" stroke-width="1" />
    </template>

    <template v-else-if="kind === 'neuron'">
      <line x1="8" y1="8" x2="17.51" y2="14.34" :stroke="strokeColor" stroke-width="1.5" />
      <line x1="44" y1="8" x2="34.49" y2="14.34" :stroke="strokeColor" stroke-width="1.5" />
      <line x1="8" y1="32" x2="17.51" y2="25.66" :stroke="strokeColor" stroke-width="1.5" />
      <line x1="44" y1="32" x2="34.49" y2="25.66" :stroke="strokeColor" stroke-width="1.5" />
      <polygon
        points="20.68,16.45 19.01,12.1 16.02,16.59"
        fill="none"
        :stroke="strokeColor"
        stroke-width="1.2"
        data-arrowhead="top-left"
      />
      <polygon
        points="31.33,16.45 35.99,16.59 32.99,12.1"
        fill="none"
        :stroke="strokeColor"
        stroke-width="1.2"
        data-arrowhead="top-right"
      />
      <polygon
        points="20.68,23.55 16.02,23.41 19.01,27.91"
        fill="none"
        :stroke="strokeColor"
        stroke-width="1.2"
        data-arrowhead="bottom-left"
      />
      <polygon
        points="31.33,23.55 32.99,27.91 35.99,23.41"
        fill="none"
        :stroke="strokeColor"
        stroke-width="1.2"
        data-arrowhead="bottom-right"
      />
      <circle cx="26" cy="20" r="4" fill="none" :stroke="strokeColor" stroke-width="1.5" />
    </template>

    <template v-else-if="kind === 'judge'">
      <polygon
        points="20,4 36,20 20,36 4,20"
        fill="none"
        :stroke="strokeColor"
        stroke-width="1.5"
      />
      <line x1="12" y1="20" x2="28" y2="20" :stroke="strokeColor" stroke-width="1" />
    </template>

    <template v-else-if="kind === 'task'">
      <circle cx="26" cy="20" r="14" fill="none" :stroke="strokeColor" stroke-width="1.5" />
      <circle cx="26" cy="20" r="7" fill="none" :stroke="strokeColor" stroke-width="1.2" />
      <line x1="26" y1="3" x2="26" y2="37" :stroke="strokeColor" stroke-width="1.2" />
      <line x1="9" y1="20" x2="43" y2="20" :stroke="strokeColor" stroke-width="1.2" />
      <rect
        v-if="nibMissing"
        class="task-lock"
        data-testid="task-lock"
        data-glyph-part="lock"
        x="2"
        y="2"
        width="48"
        height="36"
        fill="none"
        stroke="#5C697A"
        stroke-dasharray="4 3"
        stroke-width="1.5"
      />
    </template>

    <template v-else-if="kind === 'reflex'">
      <rect x="6" y="8" width="24" height="24" fill="none" :stroke="strokeColor" stroke-width="1.5" />
      <line x1="36" y1="8" x2="36" y2="32" :stroke="strokeColor" stroke-width="1.5" />
      <line x1="40" y1="8" x2="40" y2="32" :stroke="strokeColor" stroke-width="1.5" />
      <line x1="3" y1="8" x2="3" y2="32" :stroke="strokeColor" stroke-width="3" />
      <template v-if="hasCooldown">
        <rect
          x="2"
          y="4"
          width="44"
          height="32"
          fill="none"
          stroke="#DFB564"
          stroke-dasharray="4 3"
          stroke-width="1.5"
        />
      </template>
    </template>

    <text
      v-if="badgeCount && badgeCount > 0"
      x="40"
      y="10"
      text-anchor="end"
      font-size="9"
      font-weight="600"
      fill="#C2CCD9"
    >×{{ badgeCount }}</text>

    <text
      v-if="cooldownText"
      x="26"
      y="39"
      text-anchor="middle"
      font-size="8"
      font-weight="600"
      fill="#DFB564"
    >{{ cooldownText }}</text>

    <text
      v-if="kind === 'task' && nibMissing"
      x="26"
      y="39"
      text-anchor="middle"
      font-size="8"
      font-weight="600"
      fill="#5C697A"
    >[⊘ 需 nib]</text>
  </svg>
</template>
