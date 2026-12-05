// 任务实时通道协作模块: 自 taskStore 抽离的 WebSocket 状态机、
// 100ms 进度微批节流缓冲、三维自适应轮询调度器、增量日志环形缓冲与顶部实时指标模型。
// 非独立 Pinia Store —— 由 taskStore 以上下文注入方式实例化 (createTaskRealtime),
// 任务域公共表面保持单一 Store, 消费方零感知; 本模块持有全部传输层状态与鉴权联动。
import { computed, ref, shallowRef, watch, type Ref } from 'vue'
import { isAxiosError } from 'axios'
import { tasksApi, authApi } from '@/api'
import { applyTaskProgressPatch, type NormalizedTask } from '@/utils/taskNormalizer'
import { calcTaskPercent } from '@/utils/taskHelpers'
import { useAccountStore } from './accountStore'
import { useAuthStore } from './authStore'
import { useTelegramAuthStore } from './telegramAuthStore'

// WS 单帧载荷 (app/api/websockets.py): type ∈ progress | log | task_update | system_event
type WsFrame = Record<string, unknown>

// 增量日志环形缓冲条目 (seq 为服务端水位序号, 服务端旧版本可能缺省)
export interface TaskLogEntry {
  seq?: number
  time: string
  message: string
}

// 顶部实时指标卡模型 (DashboardView 消费)
export interface TaskHeaderMetrics {
  name: string
  percent: number
  speed: number
  eta: number
  threads: string
  dc: number | string
  item: string
  status: string
  floodWait: number
}

export interface TaskRealtimeContext {
  /** 任务列表引用: 轮询活跃度判定 / task_update 原地补丁 / progress 微批回写 */
  tasks: Ref<NormalizedTask[]>
  /** 当前选中任务 id: progress 指标聚焦与 log 帧过滤 */
  selectedTaskId: Ref<string | null>
  getDrawerTask?: () => NormalizedTask | null
  /** 独立数据源追踪器 (如 PikPak 仪表盘): 脱离任务中心分页仍可接收 WS 进度补丁 */
  getExtraTasks?: () => NormalizedTask[]
  /** 任务列表刷新 (轮询 tick 与 task_update / system_event 后重拉) */
  loadTasks: () => Promise<boolean | void>
  /** task_update 广播时的扩展监听回调 (通知独立数据源刷新) */
  onTaskUpdate?: () => void
  /** task_update 广播 status=completed 时的业务侧回调 (PikPak 缓存清理) */
  onTaskCompleted: () => void
}

export interface TaskRealtimeHandle {
  wsStatus: Ref<string>
  currentLogs: Ref<TaskLogEntry[]>
  currentMetrics: Ref<TaskHeaderMetrics>
  fetchTaskLogs: (taskId: string | null, options?: { reset?: boolean }) => Promise<void>
  drawerLogs: Ref<TaskLogEntry[]>
  setDrawerLogTask: (taskId: string | null) => void
  reconcileDrawerLogs: () => void
  fetchAllLogs: (taskId: string) => Promise<{ logs: TaskLogEntry[]; truncated: boolean }>
  ensureLogsUpToDate: (task: NormalizedTask) => void
  resetLogStream: () => void
  resetMetrics: () => void
  updateMetricsData: (task: NormalizedTask | undefined) => void
  startPolling: () => void
  stopPolling: () => void
  scheduleNextPoll: (delayOverride?: number | null) => void
  initWebSocket: () => Promise<void>
}

function normalizeLogEntry(entry: WsFrame): TaskLogEntry {
  const seq = entry.seq == null ? undefined : Number(entry.seq)
  return {
    seq: Number.isFinite(seq) ? seq : undefined,
    time: String(entry.time || '系统'),
    message: String(entry.message || ''),
  }
}

// 同一任务的抽屉和全局选区共享环形缓冲。各任务独立维护 REST 游标。
function createLogStream(taskId: string | null) {
  const LOG_BUFFER_LIMIT = 2000
  const currentLogs = ref<TaskLogEntry[]>([])
  const bufferedSeqs = new Set<number>()

  function trimLogBuffer() {
    if (currentLogs.value.length > LOG_BUFFER_LIMIT) {
      const dropped = currentLogs.value.slice(0, currentLogs.value.length - LOG_BUFFER_LIMIT)
      for (const d of dropped) {
        if (d.seq !== undefined) bufferedSeqs.delete(d.seq)
      }
      currentLogs.value = currentLogs.value.slice(-LOG_BUFFER_LIMIT)
    }
  }

  function pushLogEntries(entries: WsFrame[]) {
    if (!Array.isArray(entries) || entries.length === 0) return
    const startIndex = currentLogs.value.length
    for (const e of entries) {
      const entry = normalizeLogEntry(e)
      const { seq } = entry
      if (seq !== undefined) {
        // 双源去重: WS 实时帧与 REST 回填页按缓冲现存 seq 精确去重,
        // 不再共用游标水位 —— 回填分页不会被实时帧的单帧推进整页拒收
        if (bufferedSeqs.has(seq)) continue
        bufferedSeqs.add(seq)
      }
      currentLogs.value.push(entry)
    }
    // 交错合并乱序检出: 回填页晚于更高 seq 的实时帧到达时, 恢复 seq
    // 单调展示; 顺序到达 (WS 流常态) 零排序开销
    if (startIndex > 0 && startIndex < currentLogs.value.length) {
      const prevTail = currentLogs.value[startIndex - 1]
      const firstAdded = currentLogs.value[startIndex]
      if ((firstAdded.seq ?? Number.MAX_SAFE_INTEGER) < (prevTail.seq ?? Number.MAX_SAFE_INTEGER)) {
        currentLogs.value.sort((a, b) => (a.seq ?? Number.MAX_SAFE_INTEGER) - (b.seq ?? Number.MAX_SAFE_INTEGER))
      }
    }
    trimLogBuffer()
  }

  return { taskId, currentLogs, pushLogEntries, restCursor: 0, fetching: false, missing: false, lastFetchAt: -Infinity }
}

const STARTUP_POLL_INTERVAL_MS = 2000
const OFF_PAGE_LOG_POLL_INTERVAL_MS = 60_000

const EMPTY_METRICS: TaskHeaderMetrics = {
  name: '当前无运行中的传输任务',
  percent: 0,
  speed: 0,
  eta: 0,
  threads: '-',
  dc: '-',
  item: '-',
  status: '',
  floodWait: 0,
}

function num(value: unknown, fallback = 0): number {
  const n = Number(value)
  return Number.isFinite(n) ? n : fallback
}

/**
 * 实时通道工厂: 在 taskStore setup 内调用 (pinia 已激活, 内部 store 访问合法)。
 */
export function createTaskRealtime(ctx: TaskRealtimeContext): TaskRealtimeHandle {
  const authStore = useAuthStore()
  const tgAuthStore = useTelegramAuthStore()

  const wsStatus = ref('disconnected')
  const isPolling = ref(false)
  let pollTimeout: ReturnType<typeof setTimeout> | null = null
  let startupPollTimeout: ReturnType<typeof setTimeout> | null = null
  let telegramStatusRequest: AbortController | null = null
  let awaitingStartupBots = false
  let startupEventNeedsBots = false
  let wsReconnectTimer: ReturnType<typeof setTimeout> | null = null
  let ws: WebSocket | null = null
  let isVisibilityListenerAttached = false

  const selectedStream = shallowRef(createLogStream(null))
  const drawerStream = shallowRef<ReturnType<typeof createLogStream> | null>(null)
  const currentLogs = computed(() =>
    selectedStream.value.taskId === ctx.selectedTaskId.value ? selectedStream.value.currentLogs.value : [],
  )
  const drawerLogs = computed(() => drawerStream.value?.currentLogs.value ?? [])

  function resetLogStream() {
    selectedStream.value = createLogStream(null)
  }

  async function catchUp(stream: ReturnType<typeof createLogStream>) {
    if (!stream.taskId || stream.fetching || stream.missing) return
    stream.fetching = true
    stream.lastFetchAt = Date.now()
    try {
      for (let page = 0; page < 12; page++) {
        const after = stream.restCursor
        const res = await tasksApi.getLogs(stream.taskId, after, 500)
        if (stream !== selectedStream.value && stream !== drawerStream.value) return
        const data = res.data
        if (!data) return
        stream.pushLogEntries(data.logs)
        // 只有成功读到的 REST 页才能确认 last_seq 之前的记录已对账。
        stream.restCursor = Math.max(after, data.last_seq ?? after)
        if (!data.has_more || stream.restCursor === after) break
      }
    } catch (err) {
      if (isAxiosError(err) && err.response?.status === 404) {
        stream.missing = true
      } else {
        console.error('增量拉取任务日志失败:', err)
      }
    } finally {
      stream.fetching = false
    }
  }

  async function fetchTaskLogs(taskId: string | null, { reset = false }: { reset?: boolean } = {}) {
    if (!taskId) return
    if (drawerStream.value?.taskId === taskId) {
      selectedStream.value = drawerStream.value
    } else if (selectedStream.value.taskId !== taskId || (reset && !selectedStream.value.fetching)) {
      selectedStream.value = createLogStream(taskId)
    }
    await catchUp(selectedStream.value)
  }

  function setDrawerLogTask(taskId: string | null) {
    if (!taskId) {
      drawerStream.value = null
      return
    }
    const selected = selectedStream.value
    drawerStream.value = selected.taskId === taskId && !selected.missing ? selected : createLogStream(taskId)
    void catchUp(drawerStream.value)
  }

  function reconcileDrawerLogs() {
    const stream = drawerStream.value
    if (!stream || stream === selectedStream.value) return
    const task = ctx.tasks.value.find((t) => t.id === stream.taskId)
    const needsCatchUp = task
      ? (task.last_log_seq ?? 0) > stream.restCursor
      : Date.now() - stream.lastFetchAt >= OFF_PAGE_LOG_POLL_INTERVAL_MS
    if (needsCatchUp) void catchUp(stream)
  }

  // 导出用: 分页拉取服务端全量日志 (不受环形缓冲 2000 条限制)
  async function fetchAllLogs(taskId: string) {
    const all: TaskLogEntry[] = []
    let after = 0
    for (let i = 0; i < 200; i++) {
      const res = await tasksApi.getLogs(taskId, after, 2000)
      const data = res.data
      if (!data) throw new Error('日志分页响应为空')
      for (const entry of data.logs) all.push(normalizeLogEntry(entry))
      if (!data.has_more) return { logs: all, truncated: false }
      if (data.last_seq === undefined || data.last_seq <= after) break
      after = data.last_seq
    }
    return { logs: all, truncated: true }
  }

  // 日志差量兜底: 服务端水位超过 REST 已对账游标时补拉 (覆盖 WS 断连期间丢失的日志)
  function ensureLogsUpToDate(task: NormalizedTask) {
    const stream = selectedStream.value
    if (task.id !== ctx.selectedTaskId.value) return
    if (stream.taskId !== task.id || (task.last_log_seq ?? 0) > stream.restCursor) void fetchTaskLogs(task.id)
  }

  // ── 顶部实时指标模型 ─────────────────────────────────────────
  const currentMetrics = ref<TaskHeaderMetrics>({ ...EMPTY_METRICS })

  function resetMetrics() {
    currentMetrics.value = { ...EMPTY_METRICS }
  }

  // 入参仅两种形态: NormalizedTask (REST) 或 WS progress 帧 —— 嵌套 progress 为唯一轨道
  function updateMetricsData(task: NormalizedTask | undefined, frame?: WsFrame) {
    const d: Record<string, unknown> | undefined = task ?? frame
    if (!d) {
      resetMetrics()
      return
    }
    const prog = (d.progress && typeof d.progress === 'object' ? d.progress : {}) as Record<string, unknown>
    const currentBytes = num(prog.processed_bytes)
    const totalBytes = num(prog.total_bytes)
    const percent = task
      ? calcTaskPercent(task)
      : prog.percent !== undefined && prog.percent !== null
        ? num(prog.percent)
        : totalBytes > 0
          ? (currentBytes / totalBytes) * 100
          : 0
    const speed = num(prog.speed_mb_s)
    const eta = num(prog.eta_s)
    const item = prog.current_item !== undefined && prog.current_item !== null ? String(prog.current_item) : '-'
    const concurrency = num(prog.concurrency)
    const concurrencyTotal = num(prog.concurrency_total)
    const isUpload = ['publish', 'publish_folder', 'pikpak_publish'].includes(
      typeof d.task_type === 'string' ? d.task_type : '',
    )
    const unitLabel = isUpload ? '连接' : '通道'
    const threads = concurrency
      ? concurrencyTotal
        ? `${concurrency}/${concurrencyTotal} ${unitLabel}`
        : `${concurrency} ${unitLabel}`
      : '-'
    const dc = num(prog.dc_id)
    const taskType = typeof d.task_type === 'string' && d.task_type ? `[${d.task_type}] ` : ''
    const status = typeof d.status === 'string' && d.status ? `(${d.status})` : ''
    const floodWait =
      prog.flood_wait_seconds !== undefined && prog.flood_wait_seconds !== null ? num(prog.flood_wait_seconds) : 0

    currentMetrics.value = {
      name: `任务 ${taskType}${item} ${status}`.trim(),
      percent: Math.min(100, Math.max(0, parseFloat(percent.toFixed(1)))),
      speed: parseFloat(speed.toFixed(2)),
      eta: Math.ceil(eta),
      threads,
      dc,
      item,
      status,
      floodWait,
    }
  }

  // ── WebSocket 传输进度微批节流缓冲 (100ms 防卡顿) ─────────
  const progressBuffer = new Map<string, WsFrame>()
  let progressThrottleTimer: ReturnType<typeof setTimeout> | null = null

  function getTaskTargets(taskId: string) {
    const targets: NormalizedTask[] = []
    const listed = ctx.tasks.value.find((task) => task.id === taskId)
    if (listed) targets.push(listed)
    const drawer = ctx.getDrawerTask?.()
    if (drawer?.id === taskId && !targets.includes(drawer)) targets.push(drawer)
    for (const extra of ctx.getExtraTasks?.() ?? []) {
      if (extra.id === taskId && !targets.includes(extra)) targets.push(extra)
    }
    return targets
  }

  function flushProgressBuffer() {
    progressThrottleTimer = null
    if (progressBuffer.size === 0) return

    for (const [taskId, data] of progressBuffer.entries()) {
      const targets = getTaskTargets(taskId)
      for (const target of targets) applyTaskProgressPatch(target, data)
      if (!ctx.selectedTaskId.value || ctx.selectedTaskId.value === taskId) {
        updateMetricsData(targets[0], data)
      }
    }
    progressBuffer.clear()
  }

  function handleProgressMessage(data: WsFrame) {
    if (!data || !data.task_id) return
    const key = String(data.task_id)
    const prev = progressBuffer.get(key)
    if (prev) {
      // 100ms 微批窗口内同任务多帧按字段合并 —— 嵌套 progress 逐键保留
      // 最新值, 防后帧把先帧的字段 (如 processed_bytes) 整帧顶掉
      const progress = { ...(prev.progress as WsFrame | undefined) }
      for (const [field, value] of Object.entries(data.progress ?? {})) {
        if (value != null) progress[field] = value
      }
      progressBuffer.set(key, {
        ...prev,
        ...data,
        progress,
      })
    } else {
      progressBuffer.set(key, data)
    }
    if (!progressThrottleTimer) {
      progressThrottleTimer = setTimeout(flushProgressBuffer, 100)
    }
  }

  // ── 三维自适应调度引擎 ─────────────────────────────────────────
  // 维度 1: 页面可见性 (Page Visibility API: 切走后台挂起, 切回前台立即刷新)
  // 维度 2: WebSocket 状态自适应 (断连/重连降级为 4s 快速短轮询)
  // 维度 3: 业务繁忙度退避 (WS 在线时: 活跃任务 20s 水位兜底, 终态/空闲 60s 休眠轮询)
  function getNextPollDelay(): number {
    if (wsStatus.value !== 'connected') {
      return 4000 // 维度 2: WS 断连/重连中，4 秒快速短轮询降级接管
    }
    const hasActiveTask = ctx.tasks.value.some((t) => t.status === 'running' || t.status === 'pending')
    if (hasActiveTask) {
      return 20000 // 维度 3: WS 在线且有活跃任务，20 秒慢轮询做 last_log_seq 水位差量兜底
    }
    return 60000 // 维度 3: WS 在线且无活跃任务，60 秒极低频休眠轮询
  }

  function clearPollTimer() {
    if (pollTimeout) {
      clearTimeout(pollTimeout)
      pollTimeout = null
    }
  }

  function scheduleNextPoll(delayOverride: number | null = null) {
    clearPollTimer()
    if (!isPolling.value) return
    if (typeof document !== 'undefined' && document.hidden) {
      // 维度 1: 页面处于后台/锁屏，彻底挂起定时器
      return
    }

    const delay = delayOverride !== null ? delayOverride : getNextPollDelay()
    pollTimeout = setTimeout(async () => {
      await ctx.loadTasks()
      scheduleNextPoll()
    }, delay)
  }

  function handleVisibilityChange() {
    if (document.hidden) {
      // 维度 1: 切走标签页/锁屏，挂起轮询
      clearPollTimer()
    } else {
      // 维度 1: 切回前台，立即主动刷新一次并重启动态调度
      if (isPolling.value) {
        clearPollTimer()
        ctx.loadTasks().then(() => {
          scheduleNextPoll()
        })
      }
    }
  }

  function startPolling() {
    if (isPolling.value) return
    isPolling.value = true
    void refreshTelegramStatus()

    if (typeof document !== 'undefined' && !isVisibilityListenerAttached) {
      document.addEventListener('visibilitychange', handleVisibilityChange)
      isVisibilityListenerAttached = true
    }

    // 首次立即刷新并启动动态调度
    ctx.loadTasks().then(() => {
      scheduleNextPoll()
    })
  }

  function stopPolling() {
    isPolling.value = false
    clearPollTimer()
    stopStartupStatusRefresh()
    awaitingStartupBots = false
    startupEventNeedsBots = false

    if (typeof document !== 'undefined' && isVisibilityListenerAttached) {
      document.removeEventListener('visibilitychange', handleVisibilityChange)
      isVisibilityListenerAttached = false
    }

    if (wsReconnectTimer) {
      clearTimeout(wsReconnectTimer)
      wsReconnectTimer = null
    }
    wsTicketRetryAttempt = 0
    // 停机即取消挂起的进度微批 flush (与缓冲一并丢弃), 不再应用延迟更新
    if (progressThrottleTimer) {
      clearTimeout(progressThrottleTimer)
      progressThrottleTimer = null
      progressBuffer.clear()
    }
    if (ws) {
      try {
        ws.close()
      } catch {
        /* 已失效连接的关闭异常可安全忽略 */
      }
      ws = null
    }
    wsStatus.value = 'disconnected'
  }

  function stopStartupStatusRefresh() {
    if (startupPollTimeout !== null) clearTimeout(startupPollTimeout)
    startupPollTimeout = null
    telegramStatusRequest?.abort()
    telegramStatusRequest = null
  }

  async function refreshTelegramStatus({ probePremium = false, refreshBots = false } = {}) {
    stopStartupStatusRefresh()
    const request = new AbortController()
    telegramStatusRequest = request
    const previousPhase = tgAuthStore.startupStatus?.phase
    if (previousPhase === 'initializing') awaitingStartupBots = true
    if (refreshBots) startupEventNeedsBots = true
    const updated = await tgAuthStore.fetchStatus(probePremium, request.signal)
    if (request.signal.aborted || !isPolling.value || tgAuthStore.isRestricted) return

    telegramStatusRequest = null
    const phase = tgAuthStore.startupStatus?.phase
    if (phase === 'initializing') awaitingStartupBots = true
    if (
      phase &&
      phase !== 'initializing' &&
      (awaitingStartupBots || (updated && (startupEventNeedsBots || previousPhase !== phase)))
    ) {
      awaitingStartupBots = false
      startupEventNeedsBots = false
      void useAccountStore().loadBots()
    } else if (phase === 'initializing' || (!updated && (!phase || startupEventNeedsBots))) {
      startupPollTimeout = setTimeout(() => void refreshTelegramStatus(), STARTUP_POLL_INTERVAL_MS)
    }
  }

  // ── WebSocket 状态机 ─────────────────────────────────────────
  // 上次握手使用的底层凭证指纹: 供 reconnectWebSocket 判定凭证是否真变化
  let wsHandshakeCreds = ''
  let wsInitInFlight = false
  let wsTicketRetryAttempt = 0

  function currentWsCreds(): string {
    return `${authStore.isKeyVerified ? authStore.sessionRevision || 'verified' : ''}|${tgAuthStore.isWeb2FAUnlocked ? `1:${tgAuthStore.twoFAUnlockGeneration}` : '0'}|${authStore.getCredentialGeneration()}`
  }

  async function initWebSocket() {
    // 停机 (stopPolling) 后不得再重建连接
    if (!isPolling.value) return
    if (authStore.isAuthRequired && !authStore.isKeyVerified) return
    if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) return
    if (wsInitInFlight) return
    wsInitInFlight = true
    const creds = currentWsCreds()

    try {
      // F9: WS 握手凭短时效 ticket —— 每次连接/重连先取新票, 明文
      // token/tfa_token query 形态已收口; 取票失败静默降级为轮询接管 (轮询走双
      // Header 鉴权不受影响), 不 toast 以防断连风暴刷屏。
      let ticket = ''
      let ticketAuthRejected = false
      try {
        const res = await authApi.issueWebSocketTicket()
        ticket = res.data?.ticket || ''
      } catch (err: unknown) {
        const status = (err as { response?: { status?: number } } | null)?.response?.status
        if (status === 401 || status === 403) {
          ticketAuthRejected = true
        }
        console.error('WS 握手取票失败:', err)
      }
      // 取票 await 期间停机 → 放弃建连
      if (!isPolling.value || creds !== currentWsCreds()) return
      if (!ticket) {
        wsStatus.value = 'disconnected'
        scheduleNextPoll()
        if (
          !ticketAuthRejected &&
          !authStore.isModalVisible &&
          !tgAuthStore.isModalVisible &&
          !tgAuthStore.isRestricted &&
          !wsReconnectTimer
        ) {
          wsTicketRetryAttempt += 1
          const delay = Math.min(30000, 3000 * 2 ** (wsTicketRetryAttempt - 1))
          wsReconnectTimer = setTimeout(() => {
            wsReconnectTimer = null
            void initWebSocket()
          }, delay)
        }
        return
      }
      wsTicketRetryAttempt = 0

      const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
      const host = window.location.host
      const wsUrl = `${protocol}//${host}/ws/progress?ticket=${encodeURIComponent(ticket)}`
      wsHandshakeCreds = creds

      if (ws) {
        try {
          ws.close()
        } catch {
          /* 旧连接关闭异常可安全忽略 */
        }
      }

      wsStatus.value = 'connecting'
      const socket = new WebSocket(wsUrl)
      ws = socket
      attachSocketHandlers(socket)
    } finally {
      wsInitInFlight = false
      if (isPolling.value && creds !== currentWsCreds()) await initWebSocket()
    }
  }

  function attachSocketHandlers(socket: WebSocket) {
    // 回调先验 socket 身份与生命周期 —— 凭证重连的新旧 socket 交错时,
    // 陈旧 close 事件不得改写当前连接状态、打开鉴权弹窗或重启连接
    const isCurrentSocket = () => ws === socket && isPolling.value
    socket.onopen = () => {
      if (!isCurrentSocket()) return
      wsStatus.value = 'connected'
      wsTicketRetryAttempt = 0
      if (wsReconnectTimer) {
        clearTimeout(wsReconnectTimer)
        wsReconnectTimer = null
      }
      // 重连/首连后探测账号状态: 覆盖断线期间被登出的场景 (AUTHENTICATED→UNAUTHENTICATED 转变触发横幅)
      void refreshTelegramStatus({ probePremium: tgAuthStore.startupStatus?.phase !== 'initializing' })
      // 断连期间可能丢失日志推送, 按水位补拉差量
      if (ctx.selectedTaskId.value) void fetchTaskLogs(ctx.selectedTaskId.value)
      if (drawerStream.value && drawerStream.value !== selectedStream.value) void catchUp(drawerStream.value)
      // WS 握手成功切回低频轮询调度
      scheduleNextPoll()
    }

    socket.onmessage = (event: MessageEvent) => {
      if (!isCurrentSocket()) return
      try {
        const data = JSON.parse(event.data) as WsFrame
        if (data.type === 'progress') {
          handleProgressMessage(data)
        } else if (data.type === 'log') {
          const selected = selectedStream.value
          const drawer = drawerStream.value
          const matchesSelection =
            selected.taskId && selected.taskId === ctx.selectedTaskId.value && selected.taskId === data.task_id
          if (matchesSelection) selected.pushLogEntries([data])
          if (drawer && drawer.taskId === data.task_id && (!matchesSelection || drawer !== selected)) {
            drawer.pushLogEntries([data])
          }
        } else if (data.type === 'task_update') {
          if (data.task_id) {
            const taskKey = String(data.task_id)
            if (data.status) {
              const buffered = progressBuffer.get(taskKey)
              if (buffered && 'status' in buffered) {
                const { status: _superseded, ...rest } = buffered
                progressBuffer.set(taskKey, rest)
              }
            }
            for (const t of getTaskTargets(taskKey)) {
              if (data.status) t.status = String(data.status)
              if (data.account_id !== undefined && data.account_id !== null) t.account_id = Number(data.account_id)
              if (data.executor_names) t.executor_names = data.executor_names as string[]
              if (data.account_ids) t.account_ids = data.account_ids as number[]
            }
          }
          if (data.status === 'completed') {
            ctx.onTaskCompleted()
          }
          ctx.onTaskUpdate?.()
          ctx.loadTasks().then(() => {
            scheduleNextPoll()
          })
        } else if (data.type === 'system_event') {
          // 全局系统事件 (非任务域): 账号会话失效等, 触发顶部横幅引导
          if (data.event === 'telegram_startup_changed') {
            void refreshTelegramStatus({ refreshBots: true })
          } else if (data.event === 'session_invalid') {
            tgAuthStore.reportSessionInvalid(String(data.message || 'Telegram 账号会话已失效，请重新绑定账号'))
            ctx.loadTasks().then(() => {
              scheduleNextPoll()
            })
          }
        }
      } catch (err) {
        console.error('解析 WS 消息失败:', err)
      }
    }

    socket.onclose = (e: CloseEvent) => {
      if (!isCurrentSocket()) return
      wsStatus.value = 'disconnected'
      if (e && e.code === 1008) {
        // F9: WS 握手仅凭短时效 ticket, 1008 = 取到的票被服务端拒收 (凭证层失效),
        // 走 AuthModal 重录; 2FA 会话失效的重验引导由 REST 403 拦截器承接
        authStore.openAuthModal('WebSocket 鉴权失败：访问口令无效')
        return
      }
      // 自动重连退避 (重连时 initWebSocket 先取新 ticket, 天然消除陈旧凭证窗口)
      if (!wsReconnectTimer) {
        wsReconnectTimer = setTimeout(() => {
          wsReconnectTimer = null
          initWebSocket()
        }, 3000)
      }
      // WS 断开时，降级为 4 秒快速短轮询接管
      scheduleNextPoll()
    }

    socket.onerror = (err) => {
      if (!isCurrentSocket()) return
      console.error('WebSocket 异常:', err)
    }
  }

  // 凭证变更显式重连: 替代仅依赖 isReady 布尔间接信号 —— 修复 OPEN 态无法刷新
  // 凭证与跨 Tab 重解锁的陈旧凭证窗口; 凭证未变或生命周期未启动时 no-op。
  function reconnectWebSocket() {
    if (authStore.isAuthRequired && !authStore.isKeyVerified) return
    if (!isPolling.value) return
    const creds = currentWsCreds()
    if (authStore.isAuthRequired && !creds.split('|')[0]) return
    if (
      ws &&
      (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) &&
      creds === wsHandshakeCreds
    ) {
      return
    }
    if (ws) {
      try {
        ws.close()
      } catch {
        /* 旧连接关闭异常可安全忽略 */
      }
      ws = null
    }
    initWebSocket()
  }

  watch(
    () => `${authStore.isKeyVerified ? '1' : '0'}|${authStore.sessionRevision}`,
    () => {
      if (authStore.isKeyVerified) reconnectWebSocket()
    },
  )

  watch(
    () => `${tgAuthStore.isWeb2FAUnlocked ? '1' : '0'}|${tgAuthStore.twoFAUnlockGeneration}`,
    () => {
      if (tgAuthStore.isWeb2FAUnlocked) reconnectWebSocket()
    },
  )

  return {
    wsStatus,
    currentLogs,
    drawerLogs,
    setDrawerLogTask,
    reconcileDrawerLogs,
    currentMetrics,
    fetchTaskLogs,
    fetchAllLogs,
    ensureLogsUpToDate,
    resetLogStream,
    resetMetrics,
    updateMetricsData,
    startPolling,
    stopPolling,
    scheduleNextPoll,
    initWebSocket,
  }
}
