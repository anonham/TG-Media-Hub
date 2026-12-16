<template>
  <n-drawer
    :show="show"
    :width="drawerWidth"
    placement="right"
    :trap-focus="false"
    :block-scroll="false"
    class="task-detail-drawer"
    @update:show="handleUpdateShow"
  >
    <n-drawer-content :native-scrollbar="false" closable>
      <!-- 自定义抽屉头部 -->
      <template #header>
        <div class="drawer-header-row">
          <div class="drawer-header-left">
            <n-tag :type="getTypeTagType(task?.task_type)" size="small" round>
              {{ getTypeLabel(task?.task_type) }}
            </n-tag>
            <button type="button" class="task-id-badge font-mono" title="点击复制任务 ID" @click="copyTaskId">
              #{{ task?.id || '-' }}
              <span class="copy-icon">📋</span>
            </button>
            <n-tag
              :type="getStatusTagType(task?.status)"
              size="small"
              round
              :class="{ 'status-tag-running': task?.status === 'running' }"
            >
              {{ task?.status || '-' }}
            </n-tag>
            <span
              v-if="task?.task_type === 'pikpak_publish' && pikpakHealth.status !== 'idle'"
              :title="pikpakHealth.description"
            >
              <n-tag :type="pikpakHealth.badgeType" size="small" round>
                {{ pikpakHealth.badgeText }}
              </n-tag>
            </span>
            <n-tag v-if="newlyPublishedCount !== null" type="info" size="small" round>
              本次新发 {{ newlyPublishedCount }} 个文件
            </n-tag>
            <n-tag v-if="newlyPublishedCount !== null || skippedFilesCount > 0" type="warning" size="small" round>
              跳过 {{ skippedFilesCount }} 个文件
            </n-tag>
          </div>

          <div class="drawer-header-actions" v-if="task">
            <template v-if="task.status === 'running'">
              <n-button size="tiny" type="warning" secondary @click="handlePause"> ⏸️ 暂停 </n-button>
              <n-button size="tiny" type="error" secondary @click="handleCancel"> ⏹️ 取消 </n-button>
            </template>
            <template v-else-if="task.task_type === 'pikpak_publish' && pikpakHealth.isCooldown">
              <n-button size="tiny" type="success" secondary @click="handleResume"> ▶️ 立即恢复 </n-button>
              <n-button size="tiny" type="warning" secondary @click="handlePause"> ⏸️ 暂停 </n-button>
              <n-button size="tiny" type="error" secondary @click="handleCancel"> ⏹️ 取消 </n-button>
            </template>
            <template v-else-if="task.task_type === 'pikpak_publish' && pikpakHealth.isSafePaused">
              <n-button size="tiny" type="primary" secondary @click="handleSteadyResume"> 🛡️ 稳态恢复 </n-button>
              <n-button size="tiny" secondary @click="handleResume"> ▶️ 原速恢复 </n-button>
              <n-button size="tiny" type="error" secondary @click="handleCancel"> ⏹️ 取消 </n-button>
            </template>
            <template v-else-if="task.status === 'paused'">
              <n-button size="tiny" type="primary" secondary @click="handleResume"> ▶️ 恢复 </n-button>
              <n-button size="tiny" type="error" secondary @click="handleCancel"> ⏹️ 取消 </n-button>
            </template>
            <template v-else-if="task.status === 'failed' || task.status === 'cancelled'">
              <n-button size="tiny" type="primary" secondary @click="handleRetry"> 🔄 重试 </n-button>
              <n-button size="tiny" type="error" secondary @click="handleDelete"> 🗑️ 删除 </n-button>
            </template>
            <template v-else>
              <n-button size="tiny" secondary type="default" @click="handleDelete"> 🗑️ 删除 </n-button>
            </template>
          </div>
        </div>
      </template>

      <!-- 抽屉主体内容区 -->
      <div v-if="loading && !task" class="drawer-loading">
        <n-spin size="large" description="正在加载任务元数据..." />
      </div>

      <div v-else-if="!task" class="drawer-empty">
        <n-empty description="未找到对应任务信息或任务已被删除">
          <template #extra>
            <n-button secondary type="primary" size="small" @click="handleBackToBoard"> 返回任务看板 </n-button>
          </template>
        </n-empty>
      </div>

      <div v-else class="drawer-body" data-testid="task-detail-drawer">
        <section
          v-if="
            task.task_type === 'pikpak_publish' &&
            (task.volume_gaps?.length || receiptPanel?.hasPending) &&
            task.status !== 'running'
          "
        >
          <details v-if="task.volume_gaps?.length" open>
            <summary>
              {{ volumeStatus(task.volume_gaps, true) }}
              · {{ task.volume_gaps.length }} 项
              <span v-if="task.volume_gaps.some((gap) => gap.waiting)">
                · 等待验证 {{ task.volume_gaps.filter((gap) => gap.waiting).length }} 卷</span
              >
            </summary>
            <p v-for="gap in task.volume_gaps" :key="gap.file_id + ':' + gap.volume" class="cleanup-ids">
              {{ gap.name }} · 第 {{ gap.volume }} 卷 · {{ gap.start.toFixed(3) }}–{{ gap.end.toFixed(3) }} 秒 ·
              {{ gap.reason }}
              <span v-if="gap.total"> · 已确认 {{ gap.confirmed }}/{{ gap.total }}</span>
              <span v-if="gap.card_id"> · 占位消息 {{ gap.card_id }}</span>
              <n-button
                v-if="gap.assembly && ['failed', 'paused', 'cancelled'].includes(task.status)"
                size="small"
                @click="markGap(gap.file_id, gap.volume, gap.name, 'assembly')"
                >转为缺卷</n-button
              >
              <n-button
                v-if="
                  gap.stage_expired &&
                  !task.volume_gaps.some((item) => item.pending) &&
                  !receiptPanel?.hasPending &&
                  ['failed', 'paused', 'cancelled'].includes(task.status)
                "
                size="small"
                type="warning"
                @click="markGap(gap.file_id, gap.volume, gap.name, 'stage')"
                >暂存卷转为缺卷</n-button
              >
            </p>
          </details>
          <p v-if="task.volume_gaps?.some((g) => g.assembly)">
            组装待处理的卷尚未发帖，无需填写消息
            ID。默认保留上传记录。要重新上传，请先将对应卷转为缺卷，再选「只补缺卷」。
          </p>
          <p v-if="task.volume_gaps?.some((g) => g.pending) || receiptPanel?.hasPending">
            请核对频道消息，再重试任务以恢复回执。未确认前不会重复发送。
          </p>
          <p v-else-if="task.status === 'paused' || task.status === 'cancelled'">
            {{
              task.status === 'paused' ? '任务已暂停，请先点「恢复」。' : '任务已取消，请先点「重试」。'
            }}任务进入失败状态且仍有缺卷时，再选「只补缺卷」。
          </p>
          <n-button
            v-else-if="task.status === 'failed' && task.volume_gaps?.some(needsUpload)"
            type="warning"
            size="small"
            :loading="volumeRetries.has(task.id)"
            @click="handleVolumeRetry"
            >只补缺卷</n-button
          >
        </section>
        <section
          v-if="task.task_type === 'pikpak_publish' && task.status === 'completed' && task.pending_cleanup_ids?.length"
        >
          <details>
            <summary>发布已完成 · {{ task.pending_cleanup_ids.length }} 个 PikPak 文件待清理</summary>
            <p class="cleanup-ids">{{ task.pending_cleanup_ids.join('、') }}</p>
          </details>
          <n-button
            v-if="['archive', 'delete'].includes(String(task.params?.auto_cleanup_mode ?? 'archive'))"
            size="small"
            v-bind="{ 'aria-disabled': cleanupRetries.has(task.id) }"
            @click="handleCleanupRetry"
          >
            {{
              cleanupRetries.has(task.id)
                ? '正在核对清理结果…'
                : task.params?.auto_cleanup_mode === 'delete'
                  ? '重试移入回收站'
                  : '重试归档'
            }}
          </n-button>
        </section>
        <PrivateStagePanel
          v-if="show && task.task_type === 'pikpak_publish'"
          :key="task.id + task.status"
          :task-id="task.id"
        />
        <UnconfirmedPartsPanel
          ref="receiptPanel"
          v-if="show && task.task_type === 'pikpak_publish' && ['failed', 'paused', 'cancelled'].includes(task.status)"
          :key="task.id"
          :task-id="task.id"
          :updated-at="task.updated_at"
          @reconciled="handleReconciled"
        />
        <n-tabs v-model:value="activeTab" type="line" animated>
          <!-- Tab 1: 实时监控看板 -->
          <n-tab-pane name="metrics">
            <template #tab>
              <span data-testid="tab-metrics">⚡ 实时监控看板</span>
            </template>
            <TaskRealtimeMetricsTab
              :task="task"
              :current-task-concurrency="currentTaskConcurrency"
              :current-task-in-flight="currentTaskInFlight"
              :min-task-concurrency="minTaskConcurrency"
              :max-task-concurrency="maxTaskConcurrency"
              :step-task-concurrency="stepTaskConcurrency"
              :updating-concurrency="updatingConcurrency"
              @update-concurrency="handleUpdateConcurrency"
              @update-in-flight="handleUpdateInFlight"
            />
          </n-tab-pane>

          <!-- Tab 2: 任务参数与执行元数据 -->
          <n-tab-pane name="params">
            <template #tab>
              <span data-testid="tab-params">📋 任务参数与元数据</span>
            </template>
            <TaskParamsMetadataTab
              :task="task"
              :current-task-concurrency="currentTaskConcurrency"
              :current-task-in-flight="currentTaskInFlight"
              :min-task-concurrency="minTaskConcurrency"
              :max-task-concurrency="maxTaskConcurrency"
              :step-task-concurrency="stepTaskConcurrency"
              :updating-concurrency="updatingConcurrency"
              @update-concurrency="handleUpdateConcurrency"
              @update-in-flight="handleUpdateInFlight"
            />
          </n-tab-pane>

          <!-- Tab 3: 流式日志终端 (统一组件) -->
          <n-tab-pane name="logs">
            <template #tab>
              <span data-testid="tab-logs">📜 流式日志终端</span>
            </template>
            <div class="tab-pane-content">
              <TaskLogTerminal v-if="show" :key="task.id" :task="task" :rows="18" max-height="none" />
            </div>
          </n-tab-pane>

          <!-- Tab 4: 专属诊断 (display-directive=show: 首次激活懒加载, 之后保活不丢状态) -->
          <n-tab-pane name="diagnosis" display-directive="show">
            <template #tab>
              <span data-testid="tab-diagnosis">🔍 专属诊断视图</span>
            </template>
            <TaskDiagnosisTab :task="task" />
          </n-tab-pane>
        </n-tabs>
      </div>
    </n-drawer-content>
  </n-drawer>
</template>

<script setup lang="ts">
import { needsUpload, volumeStatus } from './volumeStatus'
// 任务详情抽屉主文件: 抽屉壳 + 头部任务操作 + 并发调节写入单点;
// 四个 Tab 展示与数据内聚于 drawer/ 三子组件与 console/TaskLogTerminal。
import { ref, computed, watch, h, onScopeDispose } from 'vue'
import { NDrawer, NDrawerContent, NTabs, NTabPane, NTag, NButton, NSpin, NEmpty, NCheckbox } from 'naive-ui'
import { tasksApi } from '@/api'
import { errDetail } from '@/utils/errors'
import { useTaskStore } from '@/stores/taskStore'
import { usePikpakStore } from '@/stores/pikpakStore'
import { useAuthStore } from '@/stores/authStore'
import { useTelegramAuthStore } from '@/stores/telegramAuthStore'
import { dialog, message } from '@/utils/discreteApi'
import { copyTextToClipboard } from '@/utils/clipboard'
import {
  getStatusTagType,
  getTaskInFlight,
  getTypeLabel,
  getTypeTagType,
  isUploadTask as checkUploadTask,
} from '@/utils/taskHelpers'
import { getPikPakChannelHealth } from '@/utils/pikpakHealth'
import { useMobileViewport } from '@/utils/viewport'
import type { NormalizedTask } from '@/utils/taskNormalizer'
import TaskLogTerminal from '@/components/console/TaskLogTerminal.vue'
import TaskRealtimeMetricsTab from '@/components/tasks/drawer/TaskRealtimeMetricsTab.vue'
import TaskParamsMetadataTab from '@/components/tasks/drawer/TaskParamsMetadataTab.vue'
import PrivateStagePanel from './drawer/PrivateStagePanel.vue'
import UnconfirmedPartsPanel from '@/components/tasks/drawer/UnconfirmedPartsPanel.vue'
import TaskDiagnosisTab from '@/components/tasks/drawer/TaskDiagnosisTab.vue'

const props = withDefaults(
  defineProps<{
    show?: boolean
    taskId?: string | null
  }>(),
  {
    show: false,
    taskId: null,
  },
)

const emit = defineEmits<{
  (e: 'update:show', value: boolean): void
  (e: 'close'): void
}>()

const taskStore = useTaskStore()
const authStore = useAuthStore()
const tgAuthStore = useTelegramAuthStore()

const activeTab = ref('metrics')
const loading = ref(false)
const { isMobileViewport } = useMobileViewport(768)
const drawerWidth = computed(() => (isMobileViewport.value ? '100%' : '680px'))

// 翻页或切换全局选区后仍保留当前抽屉最后一次收到的任务快照。
const singleTaskDetail = ref<NormalizedTask | null>(null)
const updatingConcurrency = computed(() => taskStore.isTaskSettingsWritePending(props.taskId))
let drawerSession = 0
let drawerDisposed = false
let detailRequestSeq = 0
let statusRevision = 0
let settingsRevision = 0

const task = computed(() => (singleTaskDetail.value?.id === props.taskId ? singleTaskDetail.value : null))
const stopTrackingDrawer = taskStore.trackDrawerTask(() => (props.show ? task.value : null))
onScopeDispose(() => {
  drawerDisposed = true
  drawerSession += 1
  stopTrackingDrawer()
})

function isShowingTask(taskId: string) {
  return !drawerDisposed && props.show && props.taskId === taskId
}

function isCurrentDrawer(taskId: string, session: number) {
  return isShowingTask(taskId) && drawerSession === session
}

watch(
  () => task.value?.status,
  (_, previousStatus) => {
    // An initial snapshot can arrive during a post-write refresh.
    if (previousStatus !== undefined) statusRevision += 1
  },
  { flush: 'sync' },
)

const listedTask = computed(() => taskStore.tasks.find((t) => t.id === props.taskId))
watch(
  () => {
    const row = props.show && listedTask.value
    return row ? { ...row, params: { ...row.params }, progress: { ...row.progress } } : null
  },
  (snapshot) => {
    if (snapshot) singleTaskDetail.value = snapshot
  },
  { immediate: true },
)

const skippedFilesCount = computed(() => {
  const sf = task.value?.params?.skipped_files
  return Array.isArray(sf) ? sf.length : 0
})

const newlyPublishedCount = computed(() => {
  const current = task.value
  if (!current || (current.status !== 'completed' && current.status !== 'failed')) return null
  const count = current.params?.newly_published_count
  return typeof count === 'number' ? count : null
})

const pikpakHealth = computed(() => getPikPakChannelHealth(task.value))

watch(
  [() => props.taskId, () => props.show],
  async ([newId, isShow], _, onCleanup) => {
    const session = ++drawerSession
    if (singleTaskDetail.value?.id !== newId || !isShow) singleTaskDetail.value = null
    loading.value = Boolean(newId && isShow && !listedTask.value)
    if (newId && isShow && updatingConcurrency.value) {
      // The previous session cannot patch this drawer when its write settles.
      onCleanup(watch(updatingConcurrency, () => void refreshOffPageDetail(newId, session), { once: true }))
    }
    if (!newId || !loading.value) return
    try {
      const detail = await taskStore.fetchTaskById(newId)
      if (isCurrentDrawer(newId, session) && !task.value && detail?.id === newId) singleTaskDetail.value = detail
    } finally {
      if (session === drawerSession) loading.value = false
    }
  },
  { immediate: true },
)

// ── 并发/在途调节 (指标与参数两 Tab 共用的写入单点) ──
const isUploadTask = computed(() => checkUploadTask(task.value))

function getConcurrency(detail: NormalizedTask) {
  return Number(
    detail.progress.concurrency_total ||
      detail.params?.threads ||
      detail.params?.upload_concurrency ||
      (checkUploadTask(detail) ? 2 : 16),
  )
}
const currentTaskConcurrency = computed(() => (task.value ? getConcurrency(task.value) : 16))

const maxTaskConcurrency = computed(() => {
  if (!task.value) return 32
  return isUploadTask.value ? 16 : 32
})

const minTaskConcurrency = computed(() => {
  if (!task.value) return 1
  return isUploadTask.value ? 1 : 4
})

const stepTaskConcurrency = computed(() => {
  if (!task.value) return 1
  return isUploadTask.value ? 1 : 4
})

const currentTaskInFlight = computed(() => getTaskInFlight(task.value))

function readSettingsCredentials() {
  if (tgAuthStore.consoleLocked || tgAuthStore.isRestricted || tgAuthStore.admissionPhase === 'error') return null
  const { isKeyVerified, isAuthRequired, sessionRevision } = authStore
  const unlocked = !isAuthRequired || (isKeyVerified && tgAuthStore.isWeb2FAUnlocked)
  if (isAuthRequired && !unlocked) return null
  return {
    isKeyVerified,
    unlocked,
    isAuthRequired,
    sessionRevision,
    generation: authStore.getCredentialGeneration(),
    twoFAUnlockGeneration: tgAuthStore.twoFAUnlockGeneration,
  }
}

// 在途设置请求需要携带 concurrency，从服务端读取可覆盖前一笔写入结果未知的情况。
function queueSettingsUpdate(edit: { concurrency: number } | { inFlight: number }) {
  const taskId = task.value?.id
  if (!taskId) return
  const credentials = readSettingsCredentials()
  if (!credentials) {
    if (
      !tgAuthStore.consoleLocked &&
      !tgAuthStore.isRestricted &&
      tgAuthStore.admissionPhase !== 'error' &&
      authStore.isAuthRequired &&
      authStore.isKeyVerified
    ) {
      tgAuthStore.handle403Error()
    }
    return
  }
  const session = drawerSession
  const admission = tgAuthStore.captureAdmissionRead()

  const canDispatch = () => {
    if (!isCurrentDrawer(taskId, session) || !tgAuthStore.isAdmissionReadCurrent(admission)) return false
    const current = readSettingsCredentials()
    return (
      current?.generation === credentials.generation &&
      current.isAuthRequired === credentials.isAuthRequired &&
      current.isKeyVerified === credentials.isKeyVerified &&
      current.unlocked === credentials.unlocked &&
      current.sessionRevision === credentials.sessionRevision &&
      current.twoFAUnlockGeneration === credentials.twoFAUnlockGeneration
    )
  }

  return taskStore.enqueueTaskSettingsWrite(taskId, async () => {
    if (!canDispatch()) return
    let concurrency: number
    let inFlight: number | undefined
    if ('inFlight' in edit) {
      const detail = await taskStore.fetchTaskById(taskId)
      if (!canDispatch()) return
      if (detail?.id !== taskId) {
        message.warning('无法确认当前并发数，在途分块数未更新')
        return
      }
      concurrency = getConcurrency(detail)
      inFlight = edit.inFlight
    } else {
      concurrency = edit.concurrency
    }
    if (!(await taskStore.updateTaskConcurrency(taskId, concurrency, inFlight))) return
    if (!canDispatch() || !task.value) return
    const confirmed = task.value
    confirmed.params ??= {}
    confirmed.progress.concurrency_total = concurrency
    confirmed.params[checkUploadTask(confirmed) ? 'upload_concurrency' : 'threads'] = concurrency
    if (inFlight !== undefined) confirmed.params.upload_in_flight_per_connection = inFlight
    settingsRevision += 1
  })
}

function handleUpdateConcurrency(newVal: number) {
  if (!newVal) return
  const step = stepTaskConcurrency.value
  const rounded = Math.round(newVal / step) * step
  return queueSettingsUpdate({
    concurrency: Math.max(minTaskConcurrency.value, Math.min(rounded, maxTaskConcurrency.value)),
  })
}

function handleUpdateInFlight(newVal: number) {
  if (!newVal) return
  return queueSettingsUpdate({ inFlight: Math.max(1, Math.min(Math.trunc(newVal), 4)) })
}

async function runTaskAction(taskId: string, session: number, action: (id: string) => Promise<boolean>) {
  if (await action(taskId)) await refreshOffPageDetail(taskId, session)
}

async function handleReconciled(taskId: string) {
  const session = drawerSession
  await taskStore.loadTasks()
  await refreshOffPageDetail(taskId, session)
}

const receiptPanel = ref<{ hasPending: boolean } | null>(null)
const volumeRetries = ref(new Set<string>())
function markGap(fileId: string, volume: string, name: string, kind: 'assembly' | 'stage') {
  const staged = kind === 'stage'
  if (!task.value) return
  const { id, updated_at } = task.value
  const session = drawerSession
  dialog.warning({
    title: staged ? '将此暂存卷转为缺卷？' : '放弃此卷的临时上传记录？',
    content: staged
      ? name +
        ' · 第 ' +
        volume +
        ' 卷的引用刷新后仍被目标拒绝。可先普通重试。转为缺卷后保留原暂存，不自动上传，之后点「只补缺卷」会重新读取并上传缺卷。'
      : name + ' · 第 ' + volume + ' 卷将标为缺卷。之后补传需要重新读取并上传这一卷。',
    positiveText: '转为缺卷',
    negativeText: '保留记录',
    onPositiveClick: async () => {
      if (!isCurrentDrawer(id, session)) return
      try {
        const request = { file_id: fileId, volume_key: volume, expected_updated_at: updated_at }
        if (staged) await tasksApi.markStageGap(id, request)
        else await tasksApi.releaseAssembly(id, request)
        if (isCurrentDrawer(id, session)) message.success('已标为缺卷，尚未重传')
      } catch (err) {
        if (isCurrentDrawer(id, session)) message.error(errDetail(err))
      } finally {
        // A lost response may have committed. Refresh the matching view without replaying the release.
        await taskStore.loadTasks()
        if (isShowingTask(id)) await refreshOffPageDetail(id, drawerSession)
      }
    },
  })
}

async function handleVolumeRetry() {
  const id = task.value?.id
  const session = drawerSession
  if (!id || volumeRetries.value.has(id)) return
  volumeRetries.value.add(id)
  try {
    await tasksApi.retryMissing(id)
    if (isCurrentDrawer(id, session)) message.success('已排队，只补缺卷')
    await taskStore.loadTasks()
    await refreshOffPageDetail(id, session)
  } catch (err) {
    if (isCurrentDrawer(id, session)) message.error(errDetail(err))
  } finally {
    volumeRetries.value.delete(id)
  }
}

const cleanupRetries = ref(new Set<string>())
async function handleCleanupRetry() {
  const taskId = task.value?.id
  if (!taskId || cleanupRetries.value.has(taskId)) return
  cleanupRetries.value.add(taskId)
  const pikpakStore = usePikpakStore()
  try {
    const { data } = await tasksApi.retryCleanup(taskId)
    pikpakStore.clearCache()
    if (isShowingTask(taskId) && task.value?.id === taskId) {
      detailRequestSeq += 1
      task.value.pending_cleanup_ids = data.pending_cleanup_ids
      if (!data.pending_cleanup_ids.length) message.success('待清理文件已全部处理')
      else if (!data.attempted) message.warning('任务快照中找不到待清理文件，请核对文件 ID')
      else message.info(`本次已确认 ${data.resolved} 个文件，仍有 ${data.pending_cleanup_ids.length} 个待清理`)
    }
    await taskStore.loadTasks()
    await refreshOffPageDetail(taskId, drawerSession)
  } catch (err) {
    if (isShowingTask(taskId)) message.error(errDetail(err))
  } finally {
    cleanupRetries.value.delete(taskId)
  }
}

async function refreshOffPageDetail(taskId: string, session: number) {
  if (!isCurrentDrawer(taskId, session) || listedTask.value) return
  const request = ++detailRequestSeq
  const revision = statusRevision
  const settingsRev = settingsRevision
  const detail = await taskStore.fetchTaskById(taskId)
  if (
    isCurrentDrawer(taskId, session) &&
    request === detailRequestSeq &&
    !listedTask.value &&
    revision === statusRevision &&
    detail?.id === taskId
  ) {
    if (settingsRev !== settingsRevision && singleTaskDetail.value?.id === taskId) {
      const current = singleTaskDetail.value
      const concurrencyKey = checkUploadTask(detail) ? 'upload_concurrency' : 'threads'
      detail.params = { ...detail.params }
      detail.progress = { ...detail.progress, concurrency_total: current.progress.concurrency_total }
      if (current.params?.[concurrencyKey] !== undefined) {
        detail.params[concurrencyKey] = current.params[concurrencyKey]
      }
      if (current.params?.upload_in_flight_per_connection !== undefined) {
        detail.params.upload_in_flight_per_connection = current.params.upload_in_flight_per_connection
      }
    }
    singleTaskDetail.value = detail
  }
}

function handlePause() {
  if (task.value) return runTaskAction(task.value.id, drawerSession, taskStore.pauseTask)
}
function handleResume() {
  if (task.value) return runTaskAction(task.value.id, drawerSession, taskStore.resumeTask)
}
function handleSteadyResume() {
  if (task.value) return runTaskAction(task.value.id, drawerSession, (id) => taskStore.resumeTask(id, 'steady'))
}
function handleRetry() {
  if (task.value) return runTaskAction(task.value.id, drawerSession, taskStore.retryTask)
}
function handleCancel() {
  if (!task.value) return
  const targetId = task.value.id
  const session = drawerSession
  dialog.warning({
    title: '取消任务',
    content: `确定取消任务 [${task.value.task_type}] #${targetId} 吗？`,
    positiveText: '确认取消',
    negativeText: '放弃',
    onPositiveClick: () => {
      void runTaskAction(targetId, session, taskStore.cancelTask)
    },
  })
}

function handleDelete() {
  if (!task.value) return
  const targetId = task.value.id
  const isDownload = String(task.value.task_type || '').startsWith('download')
  const deleteFilesRef = ref(false)
  dialog.warning({
    title: '删除任务记录',
    content: () =>
      h('div', { style: 'display:flex;flex-direction:column;gap:10px;margin-top:4px' }, [
        h('span', `确定物理删除任务 #${targetId} 吗？操作不可恢复。`),
        isDownload
          ? h(
              NCheckbox,
              {
                size: 'small',
                checked: deleteFilesRef.value,
                'onUpdate:checked': (v: boolean) => {
                  deleteFilesRef.value = v
                },
              },
              { default: () => '同时删除关联的断点文件 (.part/.meta)' },
            )
          : null,
      ]),
    positiveText: '确认删除',
    negativeText: '放弃',
    onPositiveClick: () => {
      taskStore.deleteTask(targetId, isDownload && deleteFilesRef.value)
      handleUpdateShow(false)
    },
  })
}

function handleBackToBoard() {
  emit('update:show', false)
  emit('close')
}
function handleUpdateShow(val: boolean) {
  emit('update:show', val)
  if (!val) {
    emit('close')
  }
}
function copyTaskId() {
  if (!task.value) return
  copyTextToClipboard(task.value.id, `任务 ID #${task.value.id} 已复制到剪贴板`)
}
</script>

<style scoped>
.cleanup-ids {
  overflow-wrap: anywhere;
}
.drawer-header-row {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.5rem;
  width: 100%;
  min-width: 0;
}
.drawer-header-left {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.5rem;
  min-width: 0;
}
.task-id-badge {
  /* span→button 语义化转换的 UA 样式复位: 按钮默认 buttontext 颜色与 13.33px 字号会泄漏 */
  font: inherit;
  color: inherit;
  background: var(--bg-card-hover);
  border: 1px solid var(--border-color);
  padding: 0.15rem 0.5rem;
  border-radius: 6px;
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  gap: 0.25rem;
  font-weight: 700;
  white-space: nowrap;
  flex-shrink: 0;
  transition: all 0.2s;
}
.task-id-badge:hover {
  border-color: var(--accent-color);
  color: var(--accent-color);
}
.copy-icon {
  font-size: 0.75rem;
}
.drawer-header-actions {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.4rem;
}
.drawer-body {
  display: flex;
  flex-direction: column;
  gap: 1rem;
  width: 100%;
  min-width: 0;
  container: task-panel / inline-size;
}

.tab-pane-content {
  display: flex;
  flex-direction: column;
  gap: 1rem;
  padding-top: 0.5rem;
}
.drawer-loading,
.drawer-empty {
  display: flex;
  justify-content: center;
  align-items: center;
  min-height: 350px;
}
</style>

<style>
.task-detail-drawer .n-drawer-header {
  border-bottom: 1px solid var(--border-color);
  padding: 1rem 1.25rem;
}

@media (max-width: 768px) {
  .task-detail-drawer .n-drawer-header {
    padding: calc(0.75rem + var(--safe-area-top)) 0.85rem 0.75rem;
  }
  .task-detail-drawer .n-drawer-body-content-wrapper {
    padding: 0.75rem 0.85rem calc(1rem + var(--safe-area-bottom));
  }
}
</style>
