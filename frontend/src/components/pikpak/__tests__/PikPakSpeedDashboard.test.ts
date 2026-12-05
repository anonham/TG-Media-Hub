import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, shallowMount } from '@vue/test-utils'
import { createPinia, setActivePinia } from 'pinia'
import { nextTick } from 'vue'
import PikPakSpeedDashboard from '../PikPakSpeedDashboard.vue'
import { tasksApi } from '@/api'
import { useAuthStore } from '@/stores/authStore'
import { useTaskStore } from '@/stores/taskStore'
import { normalizeTask } from '@/utils/taskNormalizer'

vi.mock('@/api', () => ({
  tasksApi: {
    list: vi.fn(),
  },
  presetsApi: {
    list: vi.fn(),
  },
  authApi: {
    getStatus: vi.fn(),
    issueWebSocketTicket: vi.fn(),
  },
  telegramAuthApi: {
    getStatus: vi.fn(),
  },
}))

const stubs = {
  Alert: { template: '<div class="stub-alert"><slot /></div>' },
  Empty: { props: ['description'], template: '<div class="stub-empty">{{ description }}</div>' },
  Progress: { props: ['percentage'], template: '<div class="stub-progress" :data-pct="percentage" />' },
  Tag: { template: '<span class="stub-tag"><slot /></span>' },
}

describe('PikPakSpeedDashboard', () => {
  beforeEach(() => {
    setActivePinia(createPinia())
    vi.clearAllMocks()
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('loads active pikpak_publish tasks independently of taskStore pagination and filters', async () => {
    const taskStore = useTaskStore()
    // Simulate Task Center filtered to another page / non-PikPak task
    taskStore.currentPage = 3
    taskStore.taskFilters = { status: 'completed', task_type: 'download_link', account_id: null, query: '' }
    taskStore.tasks = [
      normalizeTask({
        id: 'dl-99',
        task_type: 'download_link',
        status: 'completed',
      }),
    ]

    vi.mocked(tasksApi.list).mockResolvedValue({
      data: {
        items: [
          {
            id: 'pp-1',
            task_type: 'pikpak_publish',
            status: 'running',
            progress: {
              current_item: 'episode01.mp4',
              speed_mb_s: 12.5,
              pikpak_download_speed_mb_s: 25.0,
              processed_items: 1,
              total_items: 4,
              processed_bytes: 1024,
              total_bytes: 4096,
              eta_s: 30,
            },
          },
        ],
        total: 1,
        page: 1,
        limit: 100,
      },
    } as never)

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    await flushPromises()

    expect(tasksApi.list).toHaveBeenCalledWith({ task_type: 'pikpak_publish', limit: 100 })
    expect(wrapper.find('.stub-empty').exists()).toBe(false)
    expect(wrapper.findAll('.dash-task-row')).toHaveLength(1)
    expect(wrapper.text()).toContain('#pp-1')
    expect(wrapper.text()).toContain('12.50 MB/s')
    expect(wrapper.text()).toContain('25.00 MB/s')

    wrapper.unmount()
  })

  it('shows quota failure alert for failed pikpak_publish task even when no active tasks are running', async () => {
    vi.mocked(tasksApi.list).mockResolvedValue({
      data: {
        items: [
          {
            id: 'pp-fail',
            task_type: 'pikpak_publish',
            status: 'failed',
            error_detail: 'PikPak 配额/限速受限 (CONNECTED_APPS_QUOTA_EXCEEDED 等)，请检查账号配额后重试',
          },
        ],
        total: 1,
        page: 1,
        limit: 100,
      },
    } as never)

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    await flushPromises()

    const alerts = wrapper.findAll('.stub-alert')
    expect(alerts).toHaveLength(1)
    expect(alerts[0].text()).toContain('#pp-fail')
    expect(alerts[0].text()).toContain('配额/限速受限')
    expect(wrapper.find('.stub-empty').exists()).toBe(true)

    wrapper.unmount()
  })

  it('alerts on active/paused/failed quota or throttle tasks while ignoring completed/cancelled tasks', async () => {
    vi.mocked(tasksApi.list).mockResolvedValue({
      data: {
        items: [
          {
            id: 'pp-queued',
            task_type: 'pikpak_publish',
            status: 'queued',
            error_detail: '⏳ CDN 边缘频控保护 (Tier 1 浅度冷却)',
          },
          {
            id: 'pp-paused',
            task_type: 'pikpak_publish',
            status: 'paused',
            error_detail: '触发限速保护，已安全暂停',
          },
          {
            id: 'pp-done',
            task_type: 'pikpak_publish',
            status: 'completed',
            error_detail: '历史配额告警',
          },
          {
            id: 'pp-cancel',
            task_type: 'pikpak_publish',
            status: 'cancelled',
            error_detail: '历史限速告警',
          },
        ],
      },
    } as never)

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    await flushPromises()

    const alerts = wrapper.findAll('.stub-alert')
    expect(alerts).toHaveLength(2)
    expect(alerts[0].text()).toContain('#pp-queued')
    expect(alerts[1].text()).toContain('#pp-paused')
    expect(wrapper.findAll('.dash-task-row')).toHaveLength(1)
    expect(wrapper.text()).not.toContain('#pp-done')
    expect(wrapper.text()).not.toContain('#pp-cancel')

    wrapper.unmount()
  })

  it('stops polling and does not reschedule after unmount', async () => {
    vi.mocked(tasksApi.list).mockResolvedValue({ data: { items: [] } } as never)

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(1)

    await vi.advanceTimersByTimeAsync(4000)
    expect(tasksApi.list).toHaveBeenCalledTimes(2)

    wrapper.unmount()
    await vi.advanceTimersByTimeAsync(60000)
    expect(tasksApi.list).toHaveBeenCalledTimes(2)
  })

  it('reschedules immediately from 20s idle timer to 4s fallback when wsStatus disconnects', async () => {
    const taskStore = useTaskStore()
    taskStore.wsStatus = 'connected'
    vi.mocked(tasksApi.list).mockResolvedValue({ data: [] } as never)

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(1)

    // Connected + idle uses 20s timer; after 5s no poll yet
    await vi.advanceTimersByTimeAsync(5000)
    expect(tasksApi.list).toHaveBeenCalledTimes(1)

    // Dropping WS must immediately reschedule to 4s fallback
    taskStore.wsStatus = 'disconnected'
    await nextTick()
    await vi.advanceTimersByTimeAsync(4000)
    expect(tasksApi.list).toHaveBeenCalledTimes(2)

    wrapper.unmount()
  })

  it('coalesces burst task_update refreshes and skips refreshes while document is hidden', async () => {
    const taskStore = useTaskStore()
    let capturedOnUpdate: (() => void) | undefined
    const origTrack = taskStore.trackTaskList
    vi.spyOn(taskStore, 'trackTaskList').mockImplementation((readTasks, onUpdate) => {
      capturedOnUpdate = onUpdate
      return origTrack(readTasks, onUpdate)
    })
    vi.mocked(tasksApi.list).mockResolvedValue({ data: [] } as never)

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(1)

    // Burst of 3 task_update events coalesces into 1 fetch after 250ms debounce
    capturedOnUpdate?.()
    capturedOnUpdate?.()
    capturedOnUpdate?.()
    await vi.advanceTimersByTimeAsync(250)
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(2)

    // Hidden tab skips task_update refresh and WS reconnect refresh
    Object.defineProperty(document, 'hidden', { configurable: true, value: true })
    try {
      capturedOnUpdate?.()
      taskStore.wsStatus = 'connected'
      await nextTick()
      await vi.advanceTimersByTimeAsync(500)
      await flushPromises()
      expect(tasksApi.list).toHaveBeenCalledTimes(2)
    } finally {
      Object.defineProperty(document, 'hidden', { configurable: true, value: false })
    }

    wrapper.unmount()
  })

  it('applies in-flight response and runs a single follow-up when task_update arrives during a slow fetch', async () => {
    const taskStore = useTaskStore()
    let capturedOnUpdate: (() => void) | undefined
    const origTrack = taskStore.trackTaskList
    vi.spyOn(taskStore, 'trackTaskList').mockImplementation((readTasks, onUpdate) => {
      capturedOnUpdate = onUpdate
      return origTrack(readTasks, onUpdate)
    })

    let resolveFirst!: (val: unknown) => void
    let resolveSecond!: (val: unknown) => void
    vi.mocked(tasksApi.list)
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveFirst = resolve
          }) as never,
      )
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveSecond = resolve
          }) as never,
      )

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    expect(tasksApi.list).toHaveBeenCalledTimes(1)

    // Sustained task_update events while initial fetch is still in flight
    capturedOnUpdate?.()
    await vi.advanceTimersByTimeAsync(250)
    capturedOnUpdate?.()
    await vi.advanceTimersByTimeAsync(250)
    // Must NOT have started a second overlapping request that would supersede the first
    expect(tasksApi.list).toHaveBeenCalledTimes(1)

    // First response still applies cleanly while the queued follow-up stays pending
    resolveFirst({
      data: [
        {
          id: 'pp-1',
          task_type: 'pikpak_publish',
          status: 'running',
          progress: { speed_mb_s: 5, pikpak_download_speed_mb_s: 10 },
        },
      ],
    })
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).toContain('#pp-1')
    expect(wrapper.text()).toContain('5.00 MB/s')
    expect(wrapper.text()).toContain('10.00 MB/s')

    // Resolving the follow-up updates the dashboard to the newer snapshot
    resolveSecond({
      data: [
        {
          id: 'pp-2',
          task_type: 'pikpak_publish',
          status: 'running',
          progress: { speed_mb_s: 20, pikpak_download_speed_mb_s: 30 },
        },
      ],
    })
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).toContain('#pp-2')
    expect(wrapper.text()).toContain('20.00 MB/s')
    expect(wrapper.text()).toContain('30.00 MB/s')

    wrapper.unmount()
  })

  it('defers fetching until browser session is verified when auth is required', async () => {
    const authStore = useAuthStore()
    authStore.isAuthRequired = true
    authStore.isKeyVerified = false
    vi.mocked(tasksApi.list).mockResolvedValue({ data: [] } as never)

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    await flushPromises()
    expect(tasksApi.list).not.toHaveBeenCalled()

    authStore.isKeyVerified = true
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(1)

    wrapper.unmount()
  })

  it('pauses polling while hidden and refreshes immediately when document becomes visible', async () => {
    let hidden = false
    Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden })
    vi.mocked(tasksApi.list).mockResolvedValue({ data: [] } as never)

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(1)

    hidden = true
    document.dispatchEvent(new Event('visibilitychange'))
    await vi.advanceTimersByTimeAsync(60000)
    expect(tasksApi.list).toHaveBeenCalledTimes(1)

    hidden = false
    document.dispatchEvent(new Event('visibilitychange'))
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(2)

    wrapper.unmount()
  })

  it('refreshes on WS reconnect, switches to 20s idle polling, and recovers from fetch errors', async () => {
    const taskStore = useTaskStore()
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {})
    vi.mocked(tasksApi.list)
      .mockRejectedValueOnce(new Error('temporary network error'))
      .mockResolvedValue({ data: [] } as never)

    const wrapper = shallowMount(PikPakSpeedDashboard, { global: { stubs } })
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(1)
    expect(errorSpy).toHaveBeenCalled()

    // WS connects -> immediate refresh and 20s idle poll cadence
    taskStore.wsStatus = 'connected'
    await flushPromises()
    expect(tasksApi.list).toHaveBeenCalledTimes(2)

    await vi.advanceTimersByTimeAsync(19999)
    expect(tasksApi.list).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(tasksApi.list).toHaveBeenCalledTimes(3)

    // WS disconnects -> falls back to 4s poll cadence
    taskStore.wsStatus = 'disconnected'
    await flushPromises()
    await vi.advanceTimersByTimeAsync(4000)
    expect(tasksApi.list).toHaveBeenCalledTimes(4)

    wrapper.unmount()
  })
})
