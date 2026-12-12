<template>
  <section v-if="error || snapshot?.parts.length" class="reconciliation" aria-label="分卷核对">
    <div v-if="error" role="alert">
      {{ error }}
      <n-button size="small" @click="load">刷新分卷</n-button>
    </div>
    <template v-if="snapshot?.parts.length">
      <strong>待核对分卷</strong>
      <p>请先在目标频道 {{ snapshot.target_channel }} 核对以下分卷。</p>
      <div
        v-for="part in snapshot.parts"
        :key="JSON.stringify([part.file_id, part.volume_key ?? part.part_index])"
        class="part"
      >
        <span
          >文件 {{ part.file_id }} · 第 {{ part.volume_key ?? part.part_index }} / {{ part.total_parts }} 卷
          {{ part.operation }}</span
        >
        <n-button size="small" @click="review(part, false)">未送达</n-button>
        <n-button size="small" @click="review(part, true)">已送达</n-button>
      </div>
    </template>
    <dialog ref="confirmation" :aria-labelledby="titleId" @cancel="onCancel">
      <form v-if="selection" @submit.prevent="submit">
        <strong :id="titleId">{{ selection.delivered ? '登记已送达消息' : '确认恢复时重发此卷？' }}</strong>
        <p>
          目标频道 {{ selection.channel }} · 文件 {{ selection.part.file_id }} · 第
          {{ selection.part.volume_key ?? selection.part.part_index }} 卷 {{ selection.part.operation }}
        </p>
        <label v-if="selection.delivered">
          频道消息 ID
          <input v-model="messageId" type="text" inputmode="numeric" pattern="[1-9][0-9]*" required />
        </label>
        <p v-if="selection.part.volume_key">恢复时会先向 Telegram 核对媒体和说明。仅在确认原操作未生效时选择未送达。</p>
        <p v-else>{{ selection.delivered ? '恢复时会跳过此卷。' : '仅在确认该卷未送达时重发。' }}</p>
        <div class="actions">
          <button type="button" autofocus :disabled="saving" @click="confirmation?.close()">取消</button>
          <button type="submit" :disabled="saving || (selection.delivered && !validMessageId)">确认核对结果</button>
        </div>
      </form>
    </dialog>
  </section>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, useId, watch } from 'vue'
import { NButton } from 'naive-ui'
import { tasksApi } from '@/api'
import type { UnconfirmedPart, UnconfirmedPartsResponse } from '@/api/gen'
import { errDetail } from '@/utils/errors'
import { message } from '@/utils/discreteApi'

const props = defineProps<{ taskId: string; updatedAt: number }>()
const emit = defineEmits<{ reconciled: [taskId: string] }>()
const titleId = useId()
const confirmation = ref<HTMLDialogElement | null>(null)
const snapshot = ref<UnconfirmedPartsResponse | null>(null)
defineExpose({ hasPending: computed(() => Boolean(snapshot.value?.parts.length)) })
const selection = ref<{
  part: UnconfirmedPart
  version: number
  channel: string
  delivered: boolean
} | null>(null)
const saving = ref(false)
const messageId = ref('')
const validMessageId = computed(() => /^[1-9]\d*$/.test(messageId.value) && Number(messageId.value) <= 2147483647)
const error = ref('')
let sequence = 0

async function load() {
  const request = ++sequence
  try {
    const { data } = await tasksApi.getUnconfirmedParts(props.taskId)
    if (request === sequence) {
      snapshot.value = data
      error.value = ''
    }
  } catch (err) {
    if (request === sequence) {
      snapshot.value = null
      error.value = `分卷查询失败：${errDetail(err)}`
    }
  }
}
watch(() => props.updatedAt, load, { immediate: true })
onBeforeUnmount(() => {
  sequence++
})

async function review(part: UnconfirmedPart, delivered: boolean) {
  if (!snapshot.value) return
  selection.value = { part, delivered, channel: snapshot.value.target_channel, version: snapshot.value.updated_at }
  messageId.value = ''
  await nextTick()
  confirmation.value?.showModal()
}

function onCancel(event: Event) {
  if (saving.value) event.preventDefault()
}

async function submit() {
  const result = selection.value
  if (!result || saving.value || (result.delivered && !validMessageId.value)) return
  saving.value = true
  const taskId = props.taskId
  try {
    await tasksApi.reconcilePart(taskId, {
      expected_updated_at: result.version,
      file_id: result.part.file_id,
      part_index: result.part.part_index,
      ...(result.part.volume_key ? { volume_key: result.part.volume_key } : {}),
      msg_id: result.delivered ? Number(messageId.value) : null,
    })
    message.success('分卷核对结果已保存')
    emit('reconciled', taskId)
  } catch (err) {
    message.error(errDetail(err))
  } finally {
    confirmation.value?.close()
    saving.value = false
    if (confirmation.value) await load()
  }
}
</script>

<style scoped>
.reconciliation,
dialog {
  padding: 1rem;
  color: inherit;
  background: var(--bg-card);
  border: 1px solid var(--border-color);
  border-radius: 8px;
  overflow-wrap: anywhere;
}
dialog {
  color: var(--text-primary);
  max-width: min(28rem, 90vw);
}
dialog::backdrop {
  background: rgb(0 0 0 / 45%);
}
.part,
.actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.5rem;
}
.part + .part {
  margin-top: 0.5rem;
}
</style>
