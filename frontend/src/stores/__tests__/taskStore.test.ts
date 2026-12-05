import { AxiosError } from 'axios'
import { createPinia, setActivePinia } from 'pinia'
import { afterEach, expect, it, vi } from 'vitest'
import { authApi, downloadApi, presetsApi, tasksApi, telegramAuthApi } from '@/api'
import { useTaskStore } from '@/stores/taskStore'
import { message } from '@/utils/discreteApi'
import { normalizeTask } from '@/utils/taskNormalizer'
import { calcTaskPercent } from '@/utils/taskHelpers'

vi.mock('@/utils/discreteApi', () => ({
  message: { error: vi.fn(), success: vi.fn(), warning: vi.fn() },
}))

afterEach(() => {
  vi.restoreAllMocks()
  vi.clearAllMocks()
})

it('sends the confirmed skip target and version, and refreshes on conflict', async () => {
  setActivePinia(createPinia())
  const detail = '文件已发布或已跳过'
  const error = Object.assign(new AxiosError('Conflict'), { response: { status: 409, data: { detail } } })
  const post = vi.spyOn(tasksApi, 'skipCurrent').mockRejectedValueOnce(error)
  const refresh = vi.spyOn(tasksApi, 'list').mockResolvedValue({ data: [] } as never)
  expect(await useTaskStore().skipCurrentFile('task-1', 'f1', 1000.125)).toBe('conflict')
  expect(post).toHaveBeenCalledExactlyOnceWith('task-1', { file_id: 'f1', expected_updated_at: 1000.125 })
  expect(message.warning).toHaveBeenCalledWith(detail)
  expect(message.error).not.toHaveBeenCalled()
  expect(refresh).toHaveBeenCalledTimes(1)
})

it('passes the download conflict through without a generic submission error', async () => {
  setActivePinia(createPinia())
  const detail = {
    code: 'duplicate_download_task',
    task_id: 'deadbeef',
    status: 'paused',
    message: '已有暂停的下载任务',
  }
  const error = Object.assign(new AxiosError('Conflict'), { response: { status: 409, data: { detail } } })
  vi.spyOn(downloadApi, 'submitLink').mockRejectedValueOnce(error)

  const result = await useTaskStore().submitLinkDownload('https://t.me/test/1')

  expect(result).toEqual({ success: false, taskId: null, downloadConflict: detail })
  expect(message.error).not.toHaveBeenCalled()
})

it('passes already-downloaded metadata through and submits force when requested', async () => {
  setActivePinia(createPinia())
  const detail = { code: 'already_downloaded', message: '目标文件均已下载到本地', file_count: 1, file_names: ['x.mp4'] }
  const error = Object.assign(new AxiosError('Conflict'), { response: { status: 409, data: { detail } } })
  const link = vi.spyOn(downloadApi, 'submitLink').mockRejectedValueOnce(error)
  const range = vi.spyOn(downloadApi, 'submitRange').mockRejectedValueOnce(error)
  const store = useTaskStore()

  const result = { success: false, taskId: null, downloadConflict: detail }
  expect(await store.submitLinkDownload('https://t.me/test/1', 2, 10, 8, true)).toEqual(result)
  expect(await store.submitRangeDownload('test', 1, 1, 2, 10, 8, true)).toEqual(result)
  expect(link).toHaveBeenCalledExactlyOnceWith({
    links: 'https://t.me/test/1',
    account_id: 2,
    priority: 10,
    threads: 8,
    force: true,
  })
  expect(range).toHaveBeenCalledExactlyOnceWith({
    channel_identifier: 'test',
    start_id: 1,
    end_id: 1,
    account_id: 2,
    priority: 10,
    threads: 8,
    force: true,
  })
  expect(message.error).not.toHaveBeenCalled()
})

it('displays the active task message on retry and preserves it in batch results', async () => {
  setActivePinia(createPinia())
  const detail = {
    code: 'duplicate_download_task',
    task_id: 'deadbeef',
    status: 'running',
    message: '已有相同的下载任务 (#deadbeef)',
  }
  const error = Object.assign(new AxiosError('Conflict'), { response: { status: 409, data: { detail } } })
  const batch = {
    action: 'retry',
    total: 1,
    success_count: 0,
    results: [{ task_id: 'original', success: false, error: detail.message }],
  }
  vi.spyOn(tasksApi, 'retry').mockRejectedValueOnce(error)
  vi.spyOn(tasksApi, 'batch').mockResolvedValueOnce({ data: batch } as Awaited<ReturnType<typeof tasksApi.batch>>)
  vi.spyOn(tasksApi, 'list').mockResolvedValue({ data: [] } as unknown as Awaited<ReturnType<typeof tasksApi.list>>)
  const store = useTaskStore()

  expect(await store.retryTask('original')).toBe(false)
  expect(message.warning).toHaveBeenCalledWith(detail.message)
  expect(await store.batchAction('retry', ['original'])).toEqual(batch)
  expect(message.warning).toHaveBeenCalledWith('批量重试完成，成功 0/1')
  expect(message.error).not.toHaveBeenCalled()
})

it.each([
  {
    status: 'running',
    progress: { processed_bytes: 1, total_bytes: 3, processed_items: 1, total_items: 4 },
    expected: 33.3,
  },
  { status: 'running', progress: { processed_items: 1, total_items: 4 }, expected: 25 },
  { status: 'completed', progress: {}, expected: 100 },
])(
  'matches row progress ($expected%) and clears metrics on off-page selection',
  async ({ status, progress, expected }) => {
    setActivePinia(createPinia())
    const store = useTaskStore()
    const emptyMetrics = { ...store.currentMetrics }
    const task = normalizeTask({ id: 'listed', status, progress })
    store.tasks = [task]
    vi.spyOn(tasksApi, 'getLogs').mockResolvedValue({ data: { logs: [], has_more: false } } as never)
    await store.selectTask(task.id)
    expect(calcTaskPercent(task)).toBe(expected)
    expect(store.currentMetrics.percent).toBe(expected)
    const selecting = store.selectTask('off-page')
    expect(store.currentMetrics).toEqual(emptyMetrics)
    await selecting
  },
)

it('returns a list failure to the global refresh caller', async () => {
  setActivePinia(createPinia())
  vi.spyOn(tasksApi, 'list').mockRejectedValue(new Error('offline'))
  expect(await useTaskStore().loadTasks()).toBe(false)
})

it('ignores an older list failure after a newer refresh has succeeded', async () => {
  setActivePinia(createPinia())
  const store = useTaskStore()
  let rejectOlder!: (error: Error) => void
  const older = new Promise<Awaited<ReturnType<typeof tasksApi.list>>>((_, reject) => {
    rejectOlder = reject
  })
  vi.spyOn(tasksApi, 'list')
    .mockReturnValueOnce(older)
    .mockResolvedValueOnce({ data: { items: [], total: 42 } } as never)

  const stale = store.loadTasks()
  await store.loadTasks()
  expect(store.totalTasks).toBe(42)
  rejectOlder(new Error('offline'))
  expect(await stale).toBeUndefined()
})

it('does not update metrics from stale loadTasks after awaiting fetchTaskLogs', async () => {
  setActivePinia(createPinia())
  const store = useTaskStore()

  let resolveLogs1!: (v: unknown) => void
  vi.spyOn(tasksApi, 'getLogs')
    .mockImplementationOnce(
      () =>
        new Promise((r) => {
          resolveLogs1 = r
        }) as never,
    )
    .mockResolvedValue({ data: { logs: [], has_more: false, last_seq: 0 } } as never)

  vi.spyOn(tasksApi, 'list')
    .mockResolvedValueOnce({
      data: {
        items: [{ id: 'task-a', task_type: 'download_link', status: 'running', progress: { percent: 10 } }],
        total: 1,
      },
    } as never)
    .mockResolvedValueOnce({
      data: {
        items: [{ id: 'task-a', task_type: 'download_link', status: 'running', progress: { percent: 70 } }],
        total: 1,
      },
    } as never)

  const firstLoad = store.loadTasks()
  await vi.waitFor(() => expect(tasksApi.getLogs).toHaveBeenCalledTimes(1))

  await store.loadTasks()
  expect(store.currentMetrics.percent).toBe(70)

  resolveLogs1({ data: { logs: [], has_more: false, last_seq: 0 } })
  await firstLoad
  expect(store.currentMetrics.percent).toBe(70)
})

it('patches off-page tracked task lists on WS progress and notifies listeners on task_update', async () => {
  vi.useFakeTimers()
  const originalWebSocket = globalThis.WebSocket
  class FakeWebSocket {
    static OPEN = 1
    static CONNECTING = 0
    static instances: FakeWebSocket[] = []
    readyState = FakeWebSocket.OPEN
    onopen: (() => void) | null = null
    onmessage: ((event: MessageEvent) => void) | null = null
    onclose: ((event: CloseEvent) => void) | null = null
    onerror: ((event: Event) => void) | null = null
    close = vi.fn()
    constructor(_url: string) {
      FakeWebSocket.instances.push(this)
    }
  }
  globalThis.WebSocket = FakeWebSocket as unknown as typeof WebSocket

  try {
    setActivePinia(createPinia())
    vi.spyOn(presetsApi, 'list').mockResolvedValue({ data: [] } as never)
    vi.spyOn(tasksApi, 'list').mockResolvedValue({ data: [] } as never)
    vi.spyOn(authApi, 'issueWebSocketTicket').mockResolvedValue({ data: { ticket: 'tk-1' } } as never)
    vi.spyOn(telegramAuthApi, 'getStatus').mockResolvedValue({ data: {} } as never)

    const store = useTaskStore()
    const externalTasks = [
      normalizeTask({
        id: 'pp-offpage',
        task_type: 'pikpak_publish',
        status: 'running',
        progress: { speed_mb_s: 1, pikpak_download_speed_mb_s: 2 },
      }),
    ]
    const onTaskUpdate = vi.fn()
    const stopTracking = store.trackTaskList(() => externalTasks, onTaskUpdate)

    store.startPolling()
    await store.initWebSocket()
    const ws = FakeWebSocket.instances[0]
    expect(ws).toBeDefined()
    ws.onopen?.()

    ws.onmessage?.({
      data: JSON.stringify({
        type: 'progress',
        task_id: 'pp-offpage',
        progress: { speed_mb_s: 9.5, pikpak_download_speed_mb_s: 18.25 },
      }),
    } as MessageEvent)
    await vi.advanceTimersByTimeAsync(100)
    expect(externalTasks[0].progress.speed_mb_s).toBe(9.5)
    expect(externalTasks[0].progress.pikpak_download_speed_mb_s).toBe(18.25)

    ws.onmessage?.({
      data: JSON.stringify({
        type: 'task_update',
        task_id: 'pp-offpage',
        status: 'completed',
      }),
    } as MessageEvent)
    expect(onTaskUpdate).toHaveBeenCalledTimes(1)
    expect(externalTasks[0].status).toBe('completed')

    // After unregistering, further WS frames no longer patch or notify
    stopTracking()
    ws.onmessage?.({
      data: JSON.stringify({
        type: 'task_update',
        task_id: 'pp-offpage',
        status: 'failed',
      }),
    } as MessageEvent)
    expect(onTaskUpdate).toHaveBeenCalledTimes(1)
    expect(externalTasks[0].status).toBe('completed')

    store.stopPolling()
  } finally {
    globalThis.WebSocket = originalWebSocket
    vi.useRealTimers()
  }
})
