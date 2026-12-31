<script setup lang="ts">
defineProps<{
  kind: 'signal' | 'gate' | 'timeout' | 'neuron' | 'judge' | 'task' | 'reflex'
  state?: string
  cooldownRemainingMs?: number
  nibMissing?: boolean
  badgeCount?: number
}>()
</script>

<template>
  <svg aria-hidden="true" />
</template>
