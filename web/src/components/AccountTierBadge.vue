<script setup lang="ts">
import { computed } from 'vue'
import { useI18n } from '@/i18n'

const props = defineProps<{ tier: string }>()
const { t } = useI18n()

const tone = computed(() => {
  switch (props.tier) {
    case 'Ultra':
      return 'border-amber-500/40 bg-amber-500/12 text-amber-300'
    case 'Pro':
      return 'border-blue-500/40 bg-blue-500/12 text-blue-300'
    case 'Plus':
      return 'border-green-500/40 bg-green-500/12 text-green-300'
    case 'Free':
      return 'border-cyan-500/40 bg-cyan-500/12 text-cyan-300'
    default:
      return 'border-line bg-raised text-gray-400'
  }
})
</script>

<template>
  <span
    class="min-w-12 shrink-0 rounded border px-1.5 text-center text-xs font-medium whitespace-nowrap"
    :class="tone"
  >
    {{ tier && tier !== 'Unknown' ? tier : t('accounts.tierUnknown') }}
  </span>
</template>
