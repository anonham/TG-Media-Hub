<template>
  <div class="card glass-card">
    <div class="card-header">
      <div class="card-title">📊 双向实时速率 (TG 上行 ⇄ PikPak 下行)</div>
    </div>
    <n-alert v-for="t in quotaAlertTasks" :key="'quota-' + t.id" type="error" :show-icon="true" class="quota-alert">
      ⚠️ 检测到配额/限速警报 (#{{ t.id }} · {{ t.status }}): {{ t.error_detail }}
    </n-alert>
    <n-empty
      v-if="activePikpakTasks.length === 0"
      description="暂无活跃的 PikPak 搬运任务（当前系统空闲）—— 任务运行中时此处实时显示双向流速"
      class="dash-empty"
    />
    <template v-else>
      <div v-for="t in activePikpakTasks" :key="t.id" class="dash-task-row">
        <div class="dash-task-head">
          <n-tag size="small" :type="t.status === 'running' ? 'success' : 'default'" round>
            {{ t.status }}
          </n-tag>
          <span class="dash-task-id font-mono">#{{ t.id }}</span>
          <span class="dash-task-item text-secondary" :title="t.progress.current_item">
            {{ t.progress.current_item || '—' }}
          </span>
        </div>
        <div class="dash-gauges">
          <div class="gauge">
            <div class="gauge-label">
              <span>⬆ TG 上行</span>
              <span class="font-mono">{{ (t.progress.speed_mb_s ?? 0).toFixed(2) }} MB/s</span>
            </div>
            <n-progress type="line" :height="8" :show-indicator="false" :percentage="gaugePct(t.progress.speed_mb_s)" />
          </div>
          <div class="gauge">
            <div class="gauge-label">
              <span>⬇ PikPak 下行</span>
              <span class="font-mono">{{ (t.progress.pikpak_download_speed_mb_s ?? 0).toFixed(2) }} MB/s</span>
            </div>
            <n-progress
              type="line"
              :height="8"
              :show-indicator="false"
              :percentage="gaugePct(t.progress.pikpak_download_speed_mb_s)"
            />
          </div>
          <div class="dash-meta font-mono text-secondary">
            {{ t.progress.processed_items || 0 }} / {{ t.progress.total_items || 0 }} 项
            <template v-if="t.progress.total_bytes > 0">
              ({{ formatBytes(t.progress.processed_bytes) }} / {{ formatBytes(t.progress.total_bytes) }})
            </template>
            <template v-if="(t.progress.eta_s ?? 0) > 0">
              · ETA {{ formatDurationLocalized(t.progress.eta_s) }}</template
            >
          </div>
        </div>
      </div>
    </template>
  </div>
</template>

<script setup lang="ts">
// 双向实时速率仪表盘: 独立拉取 pikpak_publish 任务列表 (彻底解耦任务中心分页/筛选),
// 并接入 taskStore 实时通道补丁以获得 WS 100ms 双向速率更新。
// 活跃速率仅展示 running/queued/pending 任务 (running 置顶);
// 配额/限速/频控警报独立置顶展示, 同时覆盖活跃中、冷却暂停与失败的 pikpak_publish 任务。
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { NAlert, NEmpty, NProgress, NTag } from 'naive-ui'
import { tasksApi } from '@/api'
import { createRequestSequence } from '@/api/client'
import { useAuthStore } from '@/stores/authStore'
import { useTaskStore } from '@/stores/taskStore'
import { formatBytes, formatDurationLocalized } from '@/utils/formatters'
import { normalizeTask, type NormalizedTask } from '@/utils/taskNormalizer'

const ACTIVE_POLL_INTERVAL_MS = 4000
const IDLE_POLL_INTERVAL_MS = 20000
const TASK_UPDATE_DEBOUNCE_MS = 250
const PIKPAK_FEED_LIMIT = 100

const ACTIVE_STATUSES = new Set(['running', 'queued', 'pending'])
const QUOTA_ALERT_STATUSES = new Set(['running', 'queued', 'pending', 'paused', 'failed'])
// 匹配后端 FAILURE_DETAIL_TEXT['quota'] / ['throttled'] 及 Tier 1/2 冷却文案关键词
const QUOTA_ALERT_KEYWORDS = ['配额', '限速', '频控']

const authStore = useAuthStore()
const taskStore = useTaskStore()

const pikpakTasks = ref<NormalizedTask[]>([])
const reqSeq = createRequestSequence()

let isMounted = false
let fetchInFlight = false
let pendingRefresh = false
let pollTimer: ReturnType<typeof setTimeout> | null = null
let taskUpdateDebounceTimer: ReturnType<typeof setTimeout> | null = null
let stopTracking: (() => void) | null = null

function clearPollTimer() {
  if (pollTimer !== null) {
    clearTimeout(pollTimer)
    pollTimer = null
  }
}

function clearTaskUpdateDebounce() {
  if (taskUpdateDebounceTimer !== null) {
    clearTimeout(taskUpdateDebounceTimer)
    taskUpdateDebounceTimer = null
  }
}

function nextPollDelay(): number {
  if (activePikpakTasks.value.length > 0 || taskStore.wsStatus !== 'connected') {
    return ACTIVE_POLL_INTERVAL_MS
  }
  return IDLE_POLL_INTERVAL_MS
}

function scheduleNextPoll() {
  clearPollTimer()
  if (!isMounted) return
  if (typeof document !== 'undefined' && document.hidden) return
  pollTimer = setTimeout(() => {
    void refreshPikpakTasks()
  }, nextPollDelay())
}

async function fetchPikpakTasks() {
  if (!isMounted) return
  if (authStore.isAuthRequired && !authStore.isKeyVerified) return
  const token = reqSeq.next()
  try {
    // 不传 page, 避免后端额外执行全库 status_counts 聚合查询
    const res = await tasksApi.list({ task_type: 'pikpak_publish', limit: PIKPAK_FEED_LIMIT })
    if (!isMounted || !reqSeq.isCurrent(token)) return
    const raw = res.data
    const rawList: unknown[] = Array.isArray(raw) ? raw : (raw as { items?: unknown[] })?.items || []
    pikpakTasks.value = rawList.map((t) => normalizeTask(t))
  } catch (err) {
    console.error('获取 PikPak 任务速率列表异常:', err)
  }
}

async function refreshPikpakTasks() {
  clearPollTimer()
  clearTaskUpdateDebounce()
  if (fetchInFlight) {
    pendingRefresh = true
    return
  }
  fetchInFlight = true
  try {
    await fetchPikpakTasks()
  } finally {
    fetchInFlight = false
    if (pendingRefresh && isMounted && (typeof document === 'undefined' || !document.hidden)) {
      pendingRefresh = false
      void refreshPikpakTasks()
    } else {
      pendingRefresh = false
      scheduleNextPoll()
    }
  }
}

function scheduleTaskUpdateRefresh() {
  if (!isMounted) return
  if (typeof document !== 'undefined' && document.hidden) return
  if (taskUpdateDebounceTimer !== null) return
  taskUpdateDebounceTimer = setTimeout(() => {
    taskUpdateDebounceTimer = null
    if (!isMounted) return
    if (typeof document !== 'undefined' && document.hidden) return
    void refreshPikpakTasks()
  }, TASK_UPDATE_DEBOUNCE_MS)
}

function handleVisibilityChange() {
  if (typeof document === 'undefined') return
  if (document.hidden) {
    pendingRefresh = false
    clearPollTimer()
    clearTaskUpdateDebounce()
  } else if (isMounted) {
    void refreshPikpakTasks()
  }
}

const activePikpakTasks = computed(() => {
  const list = pikpakTasks.value.filter((t) => t.task_type === 'pikpak_publish' && ACTIVE_STATUSES.has(t.status))
  const tier = (t: NormalizedTask) => (t.status === 'running' ? 0 : 1)
  return [...list].sort((a, b) => tier(a) - tier(b))
})

function isQuotaThrottled(errorDetail: string | null | undefined): boolean {
  const s = String(errorDetail || '')
  return QUOTA_ALERT_KEYWORDS.some((k) => s.includes(k))
}

const quotaAlertTasks = computed(() => {
  const list = pikpakTasks.value.filter(
    (t) => t.task_type === 'pikpak_publish' && QUOTA_ALERT_STATUSES.has(t.status) && isQuotaThrottled(t.error_detail),
  )
  const tier = (t: NormalizedTask) => (ACTIVE_STATUSES.has(t.status) ? 0 : t.status === 'paused' ? 1 : 2)
  return [...list].sort((a, b) => tier(a) - tier(b))
})

const gaugeScale = computed(() => {
  let m = 1
  for (const t of activePikpakTasks.value) {
    if (t.status !== 'running') continue
    const sp = Number(t.progress.speed_mb_s) || 0
    const psp = Number(t.progress.pikpak_download_speed_mb_s) || 0
    m = Math.max(m, sp, psp)
  }
  return m
})

function gaugePct(speed: number | null | undefined): number {
  if (activePikpakTasks.value.length === 0) return 0
  return Math.min(100, Math.round(((Number(speed) || 0) / gaugeScale.value) * 100))
}

watch(
  () => authStore.isKeyVerified,
  (verified) => {
    if (isMounted && verified) void refreshPikpakTasks()
  },
)

watch(
  () => taskStore.wsStatus,
  (status, prev) => {
    if (!isMounted || status === prev) return
    if (status === 'connected') {
      if (typeof document === 'undefined' || !document.hidden) {
        void refreshPikpakTasks()
      }
    } else {
      scheduleNextPoll()
    }
  },
)

onMounted(() => {
  isMounted = true
  stopTracking = taskStore.trackTaskList(
    () => pikpakTasks.value,
    () => {
      scheduleTaskUpdateRefresh()
    },
  )
  if (typeof document !== 'undefined') {
    document.addEventListener('visibilitychange', handleVisibilityChange)
  }
  void refreshPikpakTasks()
})

onUnmounted(() => {
  isMounted = false
  pendingRefresh = false
  clearPollTimer()
  clearTaskUpdateDebounce()
  stopTracking?.()
  stopTracking = null
  if (typeof document !== 'undefined') {
    document.removeEventListener('visibilitychange', handleVisibilityChange)
  }
})
</script>

<style scoped>
.card {
  padding: 1.5rem;
}

.card-header {
  border-bottom: 1px solid var(--border-color);
  padding-bottom: 1rem;
  margin-bottom: 1.25rem;
}

.card-title {
  font-size: 1.15rem;
  font-weight: 600;
}

.text-secondary {
  color: var(--text-secondary);
}

.dash-empty {
  padding: 1.5rem 0;
}

.quota-alert {
  margin-bottom: 0.75rem;
}

.dash-task-row {
  border: 1px solid var(--border-color);
  border-radius: 10px;
  padding: 0.85rem;
  display: flex;
  flex-direction: column;
  gap: 0.6rem;
}

.dash-task-row + .dash-task-row {
  margin-top: 0.75rem;
}

.dash-task-head {
  display: flex;
  align-items: center;
  gap: 0.6rem;
}

.dash-task-id {
  font-size: 0.85rem;
}

.dash-task-item {
  flex: 1;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: 0.82rem;
}

.dash-gauges {
  display: flex;
  flex-direction: column;
  gap: 0.45rem;
}

.gauge {
  display: flex;
  flex-direction: column;
  gap: 0.25rem;
}

.gauge-label {
  display: flex;
  justify-content: space-between;
  font-size: 0.82rem;
}

.dash-meta {
  font-size: 0.78rem;
}
</style>
