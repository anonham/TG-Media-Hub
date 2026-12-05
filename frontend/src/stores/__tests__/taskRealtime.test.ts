import { beforeEach, afterEach, describe, expect, it, vi } from 'vitest'
import { ref } from 'vue'
import { createPinia, setActivePinia } from 'pinia'
import { createTaskRealtime } from '../taskRealtime'
import { botsApi, tasksApi, telegramAuthApi, authApi } from '@/api'
import { useTelegramAuthStore } from '../telegramAuthStore'
import { useAuthStore } from '../authStore'
import { normalizeTask } from '@/utils/taskNormalizer'
import { useAccountStore } from '../accountStore'

vi.mock('@/utils/discreteApi', () => ({
  message: { success: vi.fn(), error: vi.fn(), info: vi.fn(), warning: vi.fn() },
  dialog: { warning: vi.fn() },
}))

vi.mock('@/api', () => ({
  tasksApi: { getLogs: vi.fn() },
  authApi: { issueWebSocketTicket: vi.fn(async () => ({ data: { ticket: 't' } })) },
  telegramAuthApi: { getStatus: vi.fn(async () => ({ data: {} })) },
  botsApi: { list: vi.fn() },
}))

const mockedGetLogs = vi.mocked(tasksApi.getLogs)

interface FakeTask {
  status: string
}

function makeHandle(tasks: FakeTask[], getDrawerTask?: () => ReturnType<typeof normalizeTask> | null) {
  setActivePinia(createPinia())
  const ctx = {
    tasks: ref(tasks as never[]),
    selectedTaskId: ref<string | null>(null),
    getDrawerTask,
    loadTasks: vi.fn(async () => {}),
    onTaskCompleted: vi.fn(),
  }
  const handle = createTaskRealtime(ctx)
  return { handle, ctx }
}

describe('taskRealtime 三档自适应轮询 (vitest 假时钟)', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.clearAllTimers()
    vi.useRealTimers()
  })

  it('WS 断连 → 4s 快速短轮询降级接管', async () => {
    const { handle, ctx } = makeHandle([])
    handle.startPolling()
    await vi.advanceTimersByTimeAsync(0)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(1)

    await vi.advanceTimersByTimeAsync(3999)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(2)

    await vi.advanceTimersByTimeAsync(4000)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(3)
    handle.stopPolling()
  })

  it('WS 在线且有活跃任务 → 20s 水位差量兜底', async () => {
    const { handle, ctx } = makeHandle([{ status: 'running' }])
    handle.wsStatus.value = 'connected'
    handle.startPolling()
    await vi.advanceTimersByTimeAsync(0)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(1)

    await vi.advanceTimersByTimeAsync(19999)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(2)
    handle.stopPolling()
  })

  it('WS 在线且无活跃任务 → 60s 极低频休眠轮询', async () => {
    const { handle, ctx } = makeHandle([{ status: 'completed' }])
    handle.wsStatus.value = 'connected'
    handle.startPolling()
    await vi.advanceTimersByTimeAsync(0)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(1)

    await vi.advanceTimersByTimeAsync(59999)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(ctx.loadTasks).toHaveBeenCalledTimes(2)
    handle.stopPolling()
  })

  it('pending 亦计为活跃任务; 终态族均走 60s 档', async () => {
    const pending = makeHandle([{ status: 'pending' }])
    pending.handle.wsStatus.value = 'connected'
    pending.handle.startPolling()
    await vi.advanceTimersByTimeAsync(0)
    await vi.advanceTimersByTimeAsync(19999)
    expect(pending.ctx.loadTasks).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(pending.ctx.loadTasks).toHaveBeenCalledTimes(2)
    pending.handle.stopPolling()

    const cancelled = makeHandle([{ status: 'cancelled' }])
    cancelled.handle.wsStatus.value = 'connected'
    cancelled.handle.startPolling()
    await vi.advanceTimersByTimeAsync(0)
    await vi.advanceTimersByTimeAsync(59999)
    expect(cancelled.ctx.loadTasks).toHaveBeenCalledTimes(1)
    cancelled.handle.stopPolling()
  })
})

describe('taskRealtime 日志流竞态', () => {
  class FakeWebSocket {
    static instances: FakeWebSocket[] = []
    onopen: (() => void) | null = null
    onmessage: ((event: MessageEvent) => void) | null = null
    onclose: ((e: CloseEvent) => void) | null = null
    onerror: ((err: unknown) => void) | null = null
    readyState = 1
    constructor(readonly url: string) {
      FakeWebSocket.instances.push(this)
    }
  }

  beforeEach(() => {
    setActivePinia(createPinia())
    mockedGetLogs.mockReset()
    vi.mocked(telegramAuthApi.getStatus)
      .mockReset()
      .mockResolvedValue({ data: {} } as never)
    vi.mocked(botsApi.list)
      .mockReset()
      .mockResolvedValue({ data: [] } as never)
    FakeWebSocket.instances = []
    vi.stubGlobal('WebSocket', FakeWebSocket as unknown as typeof WebSocket)
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.clearAllTimers()
    vi.useRealTimers()
    vi.unstubAllGlobals()
  })

  function wsLog(seq: number, message: string) {
    return { type: 'log', task_id: 'task-1', seq, time: 't', message }
  }

  function startupStatus(phase: 'initializing' | 'ready' | 'degraded') {
    return {
      data: {
        auth_state: 'AUTHENTICATED',
        is_connected: true,
        startup: {
          phase,
          scheduler_ready: phase !== 'initializing',
          ready_bots: phase === 'ready' ? 1 : 0,
          total_bots: 1,
          unready_bots: [],
        },
      },
    } as never
  }

  it.each(['ready', 'degraded'] as const)(
    'stops polling and refreshes Bot list when startup becomes %s without a socket',
    async (phase) => {
      const { handle } = makeHandle([])
      const status = vi.mocked(telegramAuthApi.getStatus)
      status.mockResolvedValueOnce(startupStatus('initializing')).mockResolvedValueOnce(startupStatus(phase))

      handle.startPolling()
      await vi.advanceTimersByTimeAsync(0)
      expect(useTelegramAuthStore().startupStatus?.phase).toBe('initializing')
      expect(status).toHaveBeenCalledWith(false, expect.any(AbortSignal))
      expect(botsApi.list).not.toHaveBeenCalled()

      await vi.advanceTimersByTimeAsync(2000)
      expect(useTelegramAuthStore().startupStatus?.phase).toBe(phase)
      expect(botsApi.list).toHaveBeenCalledTimes(1)
      await vi.advanceTimersByTimeAsync(10000)
      expect(status).toHaveBeenCalledTimes(2)
      handle.stopPolling()
    },
  )

  it('reloads bots when a concurrent manual refresh records the terminal startup state', async () => {
    const { handle } = makeHandle([])
    const status = vi.mocked(telegramAuthApi.getStatus)
    let resolvePoll!: (data: never) => void
    status
      .mockResolvedValueOnce(startupStatus('initializing'))
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolvePoll = resolve
          }),
      )
      .mockResolvedValueOnce(startupStatus('ready'))

    handle.startPolling()
    await vi.advanceTimersByTimeAsync(2000)
    const accountStore = useAccountStore()
    vi.mocked(botsApi.list).mockResolvedValueOnce({
      data: [{ id: 1, status: 'unauthenticated', is_active: true }],
    } as never)
    await accountStore.loadBots()
    await useTelegramAuthStore().fetchStatus(false)
    expect(accountStore.onlineBotsCount).toBe(0)

    vi.mocked(botsApi.list).mockResolvedValueOnce({ data: [{ id: 1, status: 'ready', is_active: true }] } as never)
    resolvePoll(startupStatus('initializing'))
    await vi.advanceTimersByTimeAsync(10000)
    expect(useTelegramAuthStore().startupStatus?.phase).toBe('ready')
    expect(accountStore.onlineBotsCount).toBe(1)
    expect(botsApi.list).toHaveBeenCalledTimes(2)
    expect(status).toHaveBeenCalledTimes(3)
    handle.stopPolling()
  })

  it('updates immediately on startup completion and drops the older status response', async () => {
    const { handle } = makeHandle([])
    const status = vi.mocked(telegramAuthApi.getStatus)
    status.mockResolvedValueOnce(startupStatus('initializing'))
    let resolveOldStatus!: (data: never) => void
    status.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveOldStatus = resolve
        }),
    )
    status.mockResolvedValueOnce(startupStatus('ready'))
    vi.mocked(botsApi.list).mockResolvedValueOnce({ data: [{ id: 1, status: 'ready', is_active: true }] } as never)

    handle.startPolling()
    await handle.initWebSocket()
    await vi.advanceTimersByTimeAsync(2000)
    expect(useTelegramAuthStore().startupStatus?.phase).toBe('initializing')
    const socket = FakeWebSocket.instances.at(-1)!
    socket.onmessage?.(
      new MessageEvent('message', {
        data: JSON.stringify({ type: 'system_event', event: 'telegram_startup_changed' }),
      }),
    )
    await vi.advanceTimersByTimeAsync(0)
    expect(useTelegramAuthStore().startupStatus?.phase).toBe('ready')
    expect(useAccountStore().onlineBotsCount).toBe(1)
    expect(status.mock.calls[1][1]?.aborted).toBe(true)

    resolveOldStatus(startupStatus('initializing'))
    await vi.advanceTimersByTimeAsync(10000)
    expect(useTelegramAuthStore().startupStatus?.phase).toBe('ready')
    expect(status).toHaveBeenCalledTimes(3)
    handle.stopPolling()
  })

  it('回填进行中到达的 WS 帧与后续回填页零丢失且保持 seq 有序 (#15)', async () => {
    const { handle, ctx } = makeHandle([{ status: 'running' }])
    ctx.selectedTaskId.value = 'task-1'
    let releasePage1!: (v: unknown) => void
    handle.startPolling()
    await vi.advanceTimersByTimeAsync(0)
    await handle.initWebSocket()
    const socket = FakeWebSocket.instances.at(-1)!
    mockedGetLogs.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          releasePage1 = resolve
        }) as never,
    )
    mockedGetLogs.mockResolvedValueOnce({
      data: { logs: [wsLog(501, 'REST duplicate'), wsLog(502, 'next')], last_seq: 502, has_more: false },
    } as never)
    const backfill = handle.fetchTaskLogs('task-1', { reset: true })
    // 回填第一页挂起期间, WS 实时帧 seq 501 先到 (旧实现会把水位抬到 501, 使 1-500 整页拒收并永久丢失)
    socket.onmessage?.({ data: JSON.stringify(wsLog(501, 'live')) } as MessageEvent)
    releasePage1({
      data: {
        task_id: 'task-1',
        logs: Array.from({ length: 500 }, (_, i) => wsLog(i + 1, `m${i + 1}`)),
        has_more: true,
        last_seq: 500,
      },
    })
    await backfill
    handle.stopPolling()

    const logs = handle.currentLogs.value
    expect(logs).toHaveLength(502)
    expect(logs.some((l) => l.seq === 1 && l.message === 'm1')).toBe(true)
    expect(logs.some((l) => l.seq === 500)).toBe(true)
    expect(logs.some((l) => l.message === 'live')).toBe(true)
    for (let i = 1; i < logs.length; i++) {
      expect(logs[i].seq ?? 0).toBeGreaterThan(logs[i - 1].seq ?? 0)
    }
    // 回填分页游标自 0 起, 不被实时帧顶飞
    expect(mockedGetLogs.mock.calls.map((args) => args[1])).toEqual([0, 500])
  })

  it('retries from the last successful REST page after reconnect fails with live logs already buffered', async () => {
    const { handle, ctx } = makeHandle([])
    ctx.selectedTaskId.value = 'task-1'
    mockedGetLogs.mockResolvedValueOnce({
      data: { logs: [wsLog(100, 'baseline')], last_seq: 100, has_more: false },
    } as never)
    await handle.fetchTaskLogs('task-1')
    handle.startPolling()
    await handle.initWebSocket()
    const socket = FakeWebSocket.instances.at(-1)!
    const pending = Promise.withResolvers<never>()
    mockedGetLogs.mockReturnValueOnce(pending.promise)
    socket.onopen!()
    socket.onmessage!({ data: JSON.stringify(wsLog(150, 'live')) } as MessageEvent)
    pending.reject(new Error('backfill interrupted'))
    await vi.advanceTimersByTimeAsync(0)

    const recovered = Array.from({ length: 50 }, (_, i) => wsLog(101 + i, 'history'))
    mockedGetLogs.mockResolvedValueOnce({ data: { logs: recovered, last_seq: 150, has_more: false } } as never)
    const task = normalizeTask({ id: 'task-1', last_log_seq: 150 })
    handle.ensureLogsUpToDate(task)
    await vi.advanceTimersByTimeAsync(0)
    expect(mockedGetLogs.mock.calls.map((args) => args[1])).toEqual([0, 100, 100])
    expect(handle.currentLogs.value.map((log) => log.seq)).toEqual(Array.from({ length: 51 }, (_, i) => 100 + i))
    expect(handle.currentLogs.value.at(-1)?.message).toBe('live')
    handle.ensureLogsUpToDate(task)
    expect(mockedGetLogs).toHaveBeenCalledTimes(3)
    handle.stopPolling()
  })

  it('keeps the open drawer stream live across a selection reset and reconciles it off-page', async () => {
    const { handle, ctx } = makeHandle([])
    const first = 'task-1'
    const second = 'task-2'
    mockedGetLogs.mockImplementation(
      async (id, after = 0) =>
        ({
          data: { logs: after ? [] : [wsLog(1, id)], last_seq: after || 1, has_more: false },
        }) as never,
    )
    ctx.selectedTaskId.value = first
    await handle.fetchTaskLogs(first)
    handle.setDrawerLogTask(first)
    await vi.advanceTimersByTimeAsync(0)
    handle.startPolling()
    await handle.initWebSocket()
    const socket = FakeWebSocket.instances.at(-1)!
    const send = (id: string) =>
      socket.onmessage!({ data: JSON.stringify({ ...wsLog(3, id), task_id: id }) } as MessageEvent)
    ctx.selectedTaskId.value = second
    send(first)
    expect(handle.currentLogs.value).toEqual([])
    expect(handle.drawerLogs.value.map((log) => log.seq)).toEqual([1, 3])
    await handle.fetchTaskLogs(second)
    send(second)
    expect(handle.currentLogs.value.map((log) => log.message)).toEqual([second, second])
    expect(handle.drawerLogs.value.map((log) => log.message)).toEqual([first, first])
    handle.resetLogStream()
    mockedGetLogs.mockResolvedValueOnce({
      data: { logs: [wsLog(2, 'missed'), wsLog(3, 'duplicate')], last_seq: 3, has_more: false },
    } as never)
    handle.reconcileDrawerLogs()
    expect(mockedGetLogs).toHaveBeenLastCalledWith(second, 0, 500)
    await vi.advanceTimersByTimeAsync(60_000)
    handle.reconcileDrawerLogs()
    await vi.advanceTimersByTimeAsync(0)
    expect(mockedGetLogs).toHaveBeenLastCalledWith(first, 1, 500)
    expect(handle.drawerLogs.value.map((log) => log.message)).toEqual([first, 'missed', first])
    expect(handle.currentLogs.value).toEqual([])
    handle.setDrawerLogTask(null)
    handle.stopPolling()
  })

  it('catches up the off-page drawer on socket open and stops retrying after a 404 until reopened', async () => {
    const { handle } = makeHandle([])
    mockedGetLogs.mockResolvedValue({ data: { logs: [], last_seq: 0, has_more: false } } as never)
    handle.setDrawerLogTask('task-1')
    await vi.advanceTimersByTimeAsync(0)
    expect(mockedGetLogs).toHaveBeenCalledTimes(1)
    handle.startPolling()
    await handle.initWebSocket()
    const socket = FakeWebSocket.instances.at(-1)!
    mockedGetLogs.mockResolvedValueOnce({
      data: { logs: [wsLog(1, 'caught-up')], last_seq: 1, has_more: false },
    } as never)
    socket.onopen!()
    expect(mockedGetLogs).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(0)
    expect(handle.drawerLogs.value.map((log) => log.message)).toEqual(['caught-up'])
    mockedGetLogs.mockRejectedValueOnce({ isAxiosError: true, response: { status: 404 } })
    socket.onopen!()
    expect(mockedGetLogs).toHaveBeenCalledTimes(3)
    await vi.advanceTimersByTimeAsync(0)
    await vi.advanceTimersByTimeAsync(60_000)
    socket.onopen!()
    handle.reconcileDrawerLogs()
    expect(mockedGetLogs).toHaveBeenCalledTimes(3)
    handle.setDrawerLogTask(null)
    handle.setDrawerLogTask('task-1')
    expect(mockedGetLogs).toHaveBeenCalledTimes(4)
    handle.stopPolling()
  })

  it('applies live progress and the latest status to the off-page drawer by ID', async () => {
    const drawer = normalizeTask({ id: 'task-1', status: 'running' })
    const { handle, ctx } = makeHandle([normalizeTask({ id: 'task-2', status: 'running' })], () => drawer)
    handle.startPolling()
    await handle.initWebSocket()
    const socket = FakeWebSocket.instances.at(-1)!
    const send = (data: object) => socket.onmessage!({ data: JSON.stringify(data) } as MessageEvent)
    send({ type: 'progress', task_id: drawer.id, status: 'running', progress: { percent: 51 } })
    send({ type: 'task_update', task_id: drawer.id, status: 'paused' })
    await vi.advanceTimersByTimeAsync(100)
    expect(drawer).toMatchObject({ status: 'paused', progress: { percent: 51 } })
    expect(ctx.tasks.value[0]).toMatchObject({ status: 'running', progress: { percent: 0 } })
    expect(ctx.loadTasks).toHaveBeenCalledTimes(2)
    handle.stopPolling()
  })

  it.each([true, false])('reports truncation according to has_more on export page 200 (%s)', async (more) => {
    const { handle } = makeHandle([])
    mockedGetLogs.mockImplementation(
      async (_id, after = 0) =>
        ({
          data: { logs: [wsLog(after + 1, 'log')], last_seq: after + 1, has_more: after < 199 || more },
        }) as never,
    )
    const result = await handle.fetchAllLogs('task-1')
    expect(result.truncated).toBe(more)
    expect(result.logs).toHaveLength(200)
    expect(mockedGetLogs).toHaveBeenCalledTimes(200)
    expect(mockedGetLogs).toHaveBeenLastCalledWith('task-1', 199, 2000)
  })

  it('merges progress for 100ms, preserving numeric values across nulls and applying explicit zeroes', async () => {
    const task = normalizeTask({ id: 'task-1', status: 'running' })
    const { handle, ctx } = makeHandle([task])
    handle.startPolling()
    await handle.initWebSocket()
    const socket = FakeWebSocket.instances.at(-1)!
    for (const progress of [
      { percent: 25, speed_mb_s: 8, eta_s: 10 },
      { percent: null, speed_mb_s: 0, eta_s: null },
    ]) {
      socket.onmessage!({ data: JSON.stringify({ type: 'progress', task_id: task.id, progress }) } as MessageEvent)
    }
    await vi.advanceTimersByTimeAsync(99)
    expect(handle.currentMetrics.value.percent).toBe(0)
    await vi.advanceTimersByTimeAsync(1)
    expect(ctx.tasks.value[0]).toMatchObject({ progress: { percent: 25, speed_mb_s: 0, eta_s: 10 } })
    expect(handle.currentMetrics.value).toMatchObject({ percent: 25, speed: 0, eta: 10 })
    handle.stopPolling()
  })

  it('discards a ticket issued during credential rotation and opens only the replacement socket', async () => {
    const { handle } = makeHandle([])
    const auth = useAuthStore()
    auth.isKeyVerified = true
    auth.sessionRevision = 'first'
    const pending = Promise.withResolvers<never>()
    const issue = vi.mocked(authApi.issueWebSocketTicket)
    issue.mockReturnValueOnce(pending.promise).mockResolvedValueOnce({ data: { ticket: 'fresh' } } as never)
    handle.startPolling()
    const handshake = handle.initWebSocket()
    auth.sessionRevision = 'second'
    await vi.advanceTimersByTimeAsync(0)
    pending.resolve({ data: { ticket: 'stale' } } as never)
    await handshake
    expect(issue).toHaveBeenCalledTimes(2)
    expect(FakeWebSocket.instances.map((socket) => new URL(socket.url).searchParams.get('ticket'))).toEqual(['fresh'])
    handle.stopPolling()
  })

  it('sorts a late backfill before trimming a full buffer', async () => {
    const { handle, ctx } = makeHandle([])
    ctx.selectedTaskId.value = 'task-1'
    mockedGetLogs
      .mockResolvedValueOnce({
        data: {
          logs: Array.from({ length: 2000 }, (_, i) => wsLog(i + 1002, 'existing')),
          has_more: true,
          last_seq: 3001,
        },
      } as never)
      .mockResolvedValueOnce({
        data: {
          logs: Array.from({ length: 500 }, (_, i) => wsLog(i + 1, 'late')),
          has_more: false,
          last_seq: 500,
        },
      } as never)
    await handle.fetchTaskLogs('task-1', { reset: true })
    expect(handle.currentLogs.value.map((entry) => entry.seq)).toEqual(Array.from({ length: 2000 }, (_, i) => i + 1002))
  })

  it('跨任务切换使在途旧响应作废, 不串写新任务视图 (#16)', async () => {
    const { handle, ctx } = makeHandle([])
    let releaseA!: (v: unknown) => void
    mockedGetLogs.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          releaseA = resolve
        }) as never,
    )
    ctx.selectedTaskId.value = 'task-a'
    const pA = handle.fetchTaskLogs('task-a', { reset: true })
    mockedGetLogs.mockResolvedValueOnce({
      data: { task_id: 'task-b', logs: [wsLog(2, 'B 的日志')], has_more: false, last_seq: 2 },
    } as never)
    ctx.selectedTaskId.value = 'task-b'
    const pB = handle.fetchTaskLogs('task-b', { reset: true })
    releaseA({ data: { task_id: 'task-a', logs: [wsLog(1, 'A 的日志')] } })
    await Promise.all([pA, pB])

    const logs = handle.currentLogs.value
    expect(logs).toHaveLength(1)
    expect(logs[0].message).toBe('B 的日志')
    // A 的响应未写入 B 的视图, 也未推进 B 的水位
    expect(logs.some((l) => l.message === 'A 的日志')).toBe(false)
  })

  it('环形缓冲满载时分页仍按服务端游标推进 (#17)', async () => {
    const { handle, ctx } = makeHandle([])
    ctx.selectedTaskId.value = 'task-1'
    const page = (start: number, count: number, more: boolean) => ({
      data: {
        task_id: 'task-1',
        logs: Array.from({ length: count }, (_, i) => wsLog(start + i, `m${start + i}`)),
        has_more: more,
        // last_seq = 页内最大 seq (inclusive 语义, 与 fetchAllLogs 的游标推进一致)
        last_seq: start + count - 1,
      },
    })
    for (let first = 1; first <= 2001; first += 500) {
      mockedGetLogs.mockResolvedValueOnce(page(first, 500, true) as never)
    }
    mockedGetLogs.mockResolvedValueOnce(page(2501, 1, false) as never)
    await handle.fetchTaskLogs('task-1', { reset: true })
    expect(mockedGetLogs.mock.calls.map((args) => args[1])).toEqual([0, 500, 1000, 1500, 2000, 2500])
    expect(handle.currentLogs.value.map((entry) => entry.seq)).toEqual(Array.from({ length: 2000 }, (_, i) => i + 502))
  })

  it('prevents buffered progress frames from reverting a newer task_update status', async () => {
    const { handle, ctx } = makeHandle([{ id: 't-1', status: 'running', progress: {} } as never])
    handle.startPolling()
    await vi.advanceTimersByTimeAsync(0)
    await handle.initWebSocket()
    const socket = FakeWebSocket.instances.at(-1)!

    socket.onmessage?.({
      data: JSON.stringify({
        type: 'progress',
        task_id: 't-1',
        status: 'running',
        progress: { processed_bytes: 500, total_bytes: 1000, speed_mb_s: 5 },
      }),
    } as MessageEvent)

    socket.onmessage?.({
      data: JSON.stringify({
        type: 'task_update',
        task_id: 't-1',
        status: 'completed',
      }),
    } as MessageEvent)

    expect((ctx.tasks.value[0] as { status: string }).status).toBe('completed')

    await vi.advanceTimersByTimeAsync(100)
    expect((ctx.tasks.value[0] as { status: string }).status).toBe('completed')
    handle.stopPolling()
  })

  it('invalidates in-flight fetchTaskLogs when resetLogStream clears selection', async () => {
    const { handle, ctx } = makeHandle([])
    let releaseLogs!: (v: unknown) => void
    mockedGetLogs.mockImplementationOnce(
      () =>
        new Promise((r) => {
          releaseLogs = r
        }) as never,
    )

    ctx.selectedTaskId.value = 'task-stale'
    const pending = handle.fetchTaskLogs('task-stale', { reset: true })
    handle.resetLogStream()
    releaseLogs({ data: { task_id: 'task-stale', logs: [wsLog(1, 'stale line')], has_more: false, last_seq: 1 } })
    await pending

    expect(handle.currentLogs.value).toEqual([])
  })

  it('retries WebSocket after transient ticket failure and stops on 401 rejection', async () => {
    const { handle } = makeHandle([])
    const issueMock = vi.mocked(authApi.issueWebSocketTicket)
    issueMock
      .mockRejectedValueOnce(new Error('503 temporary outage'))
      .mockResolvedValueOnce({ data: { ticket: 'recovered-ticket' } } as never)

    handle.startPolling()
    await vi.advanceTimersByTimeAsync(0)
    await handle.initWebSocket()
    expect(FakeWebSocket.instances).toHaveLength(0)

    await vi.advanceTimersByTimeAsync(3000)
    expect(issueMock).toHaveBeenCalledTimes(2)
    expect(FakeWebSocket.instances).toHaveLength(1)
    handle.stopPolling()

    issueMock.mockReset()
    issueMock.mockRejectedValueOnce({ response: { status: 401 } })
    handle.startPolling()
    await vi.advanceTimersByTimeAsync(0)
    await handle.initWebSocket()
    await vi.advanceTimersByTimeAsync(60000)
    expect(issueMock).toHaveBeenCalledTimes(1)
    handle.stopPolling()
  })
})
