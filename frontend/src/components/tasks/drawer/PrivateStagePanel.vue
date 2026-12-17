<template>
  <section class="stage-panel">
    <strong v-if="!taskId || rows.length"
      >私有暂存 · {{ rows.length }} 条 · 待回收 {{ rows.filter((r) => r.pending_cleanup).length }} 条</strong
    >
    <p v-if="!taskId || rows.length">
      仅部署端可开启，默认关闭。等待相邻卷时可能在专用私有频道额外留存视频，频道成员均可查看。取消或禁用后仍会保留，七天后提醒。所有依赖交付后可单独回收。
    </p>
    <n-button size="small" :disabled="busy" @click="load">{{
      taskId && !rows.length ? '刷新私有暂存记录' : '刷新记录'
    }}</n-button>
    <span v-if="failed" role="alert"> 暂存记录读取失败，请刷新。</span>
    <div v-for="row in rows" :key="row.record_id" class="stage-record">
      <strong
        >卷 {{ row.volume }} · {{ row.pending_cleanup ? '待回收' : phases[row.phase] }}
        {{ row.overdue ? '· 已超期' : '' }}</strong
      >
      <p>
        已留存 {{ Math.floor(row.age_seconds / 3600) }} 小时 · 未交付依赖 {{ row.dependencies }} · RPC
        {{ row.rpc_calls }} · 过期后刷新 {{ row.refreshes }}
      </p>
      <p v-if="row.manual_cleanup_id" role="alert">
        消息
        {{ row.manual_cleanup_id }}
        缺少原始发送回执，应用不能自动删除。所有依赖已交付，请在原频道核实此消息确由本系统创建后手动移除，再核验缺失。无法确认时请保留。
      </p>
      <p v-else-if="row.problem" role="alert">{{ reasons[row.problem] || '请人工核对原消息' }}</p>
      <p v-if="row.target_problem" role="alert">
        目标拒绝了刷新后的媒体引用。可重试任务，或在任务详情中将该卷转为缺卷后手动补传。
      </p>
      <p v-if="row.remaining_copies">另有 {{ row.remaining_copies }} 条已核实副本，需逐条回收。</p>
      <template v-if="row.problem === 'mapping_conflict' && row.conflict_version">
        <p>账本中有 {{ row.candidate_count }} 个候选消息。核查原频道后，填写要保留的消息 ID；仅在全部不存在时留空。</p>
        <input
          v-model.number="ids[row.conflict_version]"
          type="number"
          min="1"
          aria-label="候选暂存消息 ID"
          placeholder="候选暂存消息 ID"
        />
        <n-button size="small" type="warning" :disabled="busy" @click="confirmConflict(row)">处理回执冲突</n-button>
      </template>
      <template v-else-if="row.problem !== 'mapping_conflict'">
        <input
          v-if="row.phase === 'sending'"
          v-model.number="ids[row.record_id]"
          type="number"
          min="1"
          aria-label="原暂存消息 ID"
          placeholder="原暂存消息 ID（可选）"
        />
        <n-button
          v-if="['sending', 'held'].includes(row.phase)"
          size="small"
          :disabled="busy"
          @click="review(row, false)"
          >核对原消息</n-button
        >
        <n-button
          v-if="row.phase === 'sending' && row.problem === 'unknown' && !ids[row.record_id] && !row.pending_cleanup"
          size="small"
          :disabled="busy"
          @click="confirmRelease(row)"
          >确认未发出</n-button
        >
        <n-button v-if="row.manual_cleanup_id" size="small" :disabled="busy" @click="review(row, true)"
          >核验副本已移除</n-button
        >
        <n-button
          v-else-if="row.pending_cleanup"
          size="small"
          type="warning"
          :disabled="busy"
          @click="confirmCleanup(row)"
          >仅回收暂存</n-button
        >
      </template>
    </div>
  </section>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { NButton } from 'naive-ui'
import { tasksApi } from '@/api'
import type { StageStatus } from '@/api/gen'
import { dialog, message } from '@/utils/discreteApi'
import { errDetail } from '@/utils/errors'

const props = defineProps<{ taskId?: string }>()
const rows = ref<StageStatus[]>([])
const ids = ref<Record<string, number>>({})
const busy = ref(false)
const failed = ref(false)
const phases: Record<string, string> = {
  prepared: '等待暂存',
  sending: '暂存回执待核对',
  released: '已解除阻塞，保留暂存意图',
  held: '已暂存，等待交付',
  gone: '来源已删除',
  rejected: '暂存被拒绝',
}
const reasons: Record<string, string> = {
  unreadable: '暂不可刷新，请稍后核对',
  permission: '请检查原账号和频道权限',
  identity: '来源身份或内容已变化，请人工核对',
  mapping_conflict: '暂存回执冲突，已保留记录。请人工核对原频道，请勿自行删除消息。',
  unknown: '请核对原频道，请勿自行删除消息。找到原消息时先填写消息 ID 核对。',
  deleted: '来源已删除，原引用过期后需补传',
  expired: '刷新后引用仍过期，请核对',
  rejected: '暂存被拒绝，已保留原引用',
  cleanup: '回收未确认，请重试',
}

async function load() {
  busy.value = true
  try {
    rows.value = (await tasksApi.listStages(props.taskId)).data
    failed.value = false
  } catch {
    failed.value = true
  } finally {
    busy.value = false
  }
}
function confirmConflict(row: StageStatus) {
  const version = row.conflict_version
  if (!version) return
  const id = ids.value[version]
  if (String(id ?? '') && (!Number.isSafeInteger(id) || !id || id < 1 || id > 2147483647)) {
    message.error('请填写有效的正整数消息 ID')
    return
  }
  dialog.warning({
    title: '处理回执冲突',
    content: id
      ? '将核对指定消息和其他候选消息，保留全部匹配的副本。本次操作不会删除消息。'
      : '请先核查原频道完整记录。仅在已确认所有候选消息都不存在时继续，系统会再次回读核实。',
    positiveText: id ? '核对并保留' : '确认全部不存在',
    negativeText: '取消',
    onPositiveClick: () => review(row, false, false, version, id || undefined),
  })
}

function confirmCleanup(row: StageStatus) {
  dialog.warning({
    title: '仅回收这条私有暂存？',
    content:
      '将核验并删除原私有频道中第 ' + row.volume + ' 卷的暂存消息。删除后无法恢复，目标消息和 PikPak 文件不受影响。',
    positiveText: '确认回收',
    negativeText: '取消',
    onPositiveClick: () => review(row, true),
  })
}
function confirmRelease(row: StageStatus) {
  dialog.warning({
    title: '确认原频道没有这条消息？',
    content:
      '请先停止任务，检查原频道完整记录。仅在确认未发出后解除阻塞。系统会保留发送意图，重试时复用原媒体。引用过期需手动补缺卷。',
    positiveText: '确认未发出并解除阻塞',
    negativeText: '继续核对',
    onPositiveClick: () => review(row, false, true),
  })
}
async function review(row: StageStatus, cleanup: boolean, release = false, version?: string, selected?: number) {
  if (busy.value) return
  busy.value = true
  try {
    const { data } = version
      ? await tasksApi.reconcileStage(row.record_id, version, selected)
      : release
        ? await tasksApi.releaseStage(row.record_id)
        : await tasksApi.reviewStage(
            row.record_id,
            cleanup,
            cleanup
              ? (row.manual_cleanup_id ?? undefined)
              : row.phase === 'sending'
                ? ids.value[row.record_id] || undefined
                : undefined,
          )
    message.success(data.message || '核对完成')
  } catch (error) {
    message.error(errDetail(error, '暂存核对失败'))
  } finally {
    await load()
  }
}
onMounted(load)
</script>

<style scoped>
.stage-panel {
  padding: 12px;
  line-height: 1.65;
  overflow-wrap: anywhere;
}
.stage-record {
  border-top: 1px solid currentColor;
  margin-top: 10px;
  padding-top: 10px;
}
.stage-record button {
  margin: 4px;
}
</style>
