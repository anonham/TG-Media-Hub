import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { createPinia, setActivePinia } from 'pinia'
import { nextTick } from 'vue'
import TaskDiagnosisTab from '../drawer/TaskDiagnosisTab.vue'
import TaskDetailDrawer from '../TaskDetailDrawer.vue'
import TaskMetricsHeader from '../TaskMetricsHeader.vue'
import TaskBatchActionBar from '../TaskBatchActionBar.vue'
import { useTaskStore } from '@/stores/taskStore'
import { forwardApi, storageApi, tasksApi } from '@/api'
import { exportTextFile } from '@/utils/clipboard'
import { dialog, message } from '@/utils/discreteApi'
import type { NormalizedTask } from '@/utils/taskNormalizer'

vi.mock('@/utils/clipboard', () => ({ exportTextFile: vi.fn(), copyTextToClipboard: vi.fn() }))
vi.mock('@/utils/scheduler', () => ({ yieldToMain: vi.fn() }))

vi.mock('vue-router', () => ({
  useRouter: () => ({ push: vi.fn() }),
}))

vi.mock('@/api', () => ({
  forwardApi: { getCoverage: vi.fn(), getReceipt: vi.fn() },
  storageApi: { getFiles: vi.fn() },
  tasksApi: { getSkipCandidate: vi.fn(), getLogs: vi.fn() },
}))

vi.mock('@/utils/discreteApi', () => ({
  dialog: { warning: vi.fn(), success: vi.fn() },
  message: { success: vi.fn(), error: vi.fn(), warning: vi.fn(), info: vi.fn() },
}))

function deferred<T>() {
  let resolve!: (val: T) => void
  const promise = new Promise<T>((r) => {
    resolve = r
  })
  return { promise, resolve }
}

function makeTask(id: string, taskType = 'download_link', concurrency = 8): NormalizedTask {
  return {
    id,
    task_type: taskType,
    status: 'running',
    created_at: 1000,
    updated_at: 1000,
    params: { threads: concurrency, upload_concurrency: concurrency, source_chat: 'src', target_chat: 'tgt' },
    progress: {
      current_bytes: 0,
      total_bytes: 100,
      speed_mbps: 0,
      concurrency_total: concurrency,
      concurrency_active: 1,
    },
    logs: [],
  } as unknown as NormalizedTask
}

function setViewportWidth(width: number) {
  Object.defineProperty(window, 'innerWidth', {
    configurable: true,
    writable: true,
    value: width,
  })
  window.dispatchEvent(new Event('resize'))
}

describe('Task components drawer and batch regressions', () => {
  const origInnerWidth = window.innerWidth

  beforeEach(() => {
    setActivePinia(createPinia())
    vi.clearAllMocks()
    setViewportWidth(1024)
  })

  afterEach(() => {
    setViewportWidth(origInnerWidth)
    vi.restoreAllMocks()
  })

  it('keeps the confirmed file and version on retry and ignores duplicate clicks', async () => {
    const taskStore = useTaskStore()
    const firstPost = deferred<'failed'>()
    const skipSpy = vi
      .spyOn(taskStore, 'skipCurrentFile')
      .mockReturnValueOnce(firstPost.promise)
      .mockResolvedValue('conflict')
    const preview = deferred<{ data: { file_id: string; file_name: string; updated_at: number } }>()
    vi.mocked(tasksApi.getSkipCandidate).mockReturnValueOnce(preview.promise as never)
    vi.mocked(dialog.warning).mockReturnValue({ loading: false } as ReturnType<typeof dialog.warning>)
    const task = { ...makeTask('task-1', 'pikpak_publish'), status: 'paused' }
    const wrapper = mount(TaskDiagnosisTab, { props: { task } })
    const button = wrapper.findAll('button').find((btn) => btn.text().includes('跳过当前文件'))!
    await button.trigger('click')
    await button.trigger('click')
    expect(tasksApi.getSkipCandidate).toHaveBeenCalledExactlyOnceWith('task-1')
    preview.resolve({ data: { file_id: 'f1', file_name: 'first.mp4', updated_at: 1000.125 } })
    await flushPromises()
    const opts = vi.mocked(dialog.warning).mock.calls[0][0] as {
      content: string
      onPositiveClick: () => Promise<boolean>
    }
    expect(opts.content).toContain('first.mp4')
    expect(opts.content).toContain('f1')
    await wrapper.setProps({ task: { ...task, id: 'task-2', updated_at: 2000 } })
    const pending = opts.onPositiveClick()
    expect(await opts.onPositiveClick()).toBe(false)
    expect(skipSpy).toHaveBeenCalledExactlyOnceWith('task-1', 'f1', 1000.125)
    firstPost.resolve('failed')
    expect(await pending).toBe(false)
    expect(await opts.onPositiveClick()).toBe(true)
    expect(skipSpy).toHaveBeenNthCalledWith(2, 'task-1', 'f1', 1000.125)
    expect(tasksApi.getSkipCandidate).toHaveBeenCalledTimes(1)
    wrapper.unmount()
  })

  it('resets skip pending state on task switch and prevents stale lookup from clearing a newer lookup', async () => {
    const firstPreview = deferred<{ data: { file_id: string; file_name: string; updated_at: number } }>()
    const secondPreview = deferred<{ data: { file_id: string; file_name: string; updated_at: number } }>()
    vi.mocked(tasksApi.getSkipCandidate)
      .mockReturnValueOnce(firstPreview.promise as never)
      .mockReturnValueOnce(secondPreview.promise as never)
    vi.mocked(dialog.warning).mockReturnValue({ loading: false } as ReturnType<typeof dialog.warning>)

    const task1 = { ...makeTask('task-1', 'pikpak_publish'), status: 'paused' }
    const task2 = { ...makeTask('task-2', 'pikpak_publish'), status: 'paused' }
    const wrapper = mount(TaskDiagnosisTab, { props: { task: task1 } })
    const getSkipButton = () => wrapper.findAll('button').find((btn) => btn.text().includes('跳过当前文件'))!

    await getSkipButton().trigger('click')
    expect(getSkipButton().attributes('disabled')).toBeDefined()
    expect(tasksApi.getSkipCandidate).toHaveBeenCalledExactlyOnceWith('task-1')

    await wrapper.setProps({ task: task2 })
    expect(getSkipButton().attributes('disabled')).toBeUndefined()

    await getSkipButton().trigger('click')
    expect(getSkipButton().attributes('disabled')).toBeDefined()
    expect(tasksApi.getSkipCandidate).toHaveBeenNthCalledWith(2, 'task-2')

    firstPreview.resolve({ data: { file_id: 'f1', file_name: 'first.mp4', updated_at: 1000.125 } })
    await flushPromises()
    expect(dialog.warning).not.toHaveBeenCalled()
    expect(getSkipButton().attributes('disabled')).toBeDefined()

    await getSkipButton().trigger('click')
    expect(tasksApi.getSkipCandidate).toHaveBeenCalledTimes(2)

    secondPreview.resolve({ data: { file_id: 'f2', file_name: 'second.mp4', updated_at: 2000.25 } })
    await flushPromises()
    expect(dialog.warning).toHaveBeenCalledTimes(1)
    const opts = vi.mocked(dialog.warning).mock.calls[0][0] as { content: string; onAfterLeave: () => void }
    expect(opts.content).toContain('second.mp4')
    expect(opts.content).toContain('f2')

    opts.onAfterLeave()
    await nextTick()
    expect(getSkipButton().attributes('disabled')).toBeUndefined()
    wrapper.unmount()
  })

  it('ignores stale diagnosis responses', async () => {
    const files1 = deferred<{ data: unknown[] }>()
    const files2 = deferred<{ data: unknown[] }>()
    vi.mocked(storageApi.getFiles)
      .mockReturnValueOnce(files1.promise as never)
      .mockReturnValueOnce(files2.promise as never)

    const t1 = makeTask('task-1', 'download_link')
    const t2 = makeTask('task-2', 'download_link')

    const wrapper = mount(TaskDiagnosisTab, {
      props: { task: t1 },
      global: {
        stubs: {
          CoverageBar: { template: '<div />' },
          NButton: { template: '<button @click="$emit(\'click\')"><slot /></button>' },
          NTable: { template: '<table><slot /></table>' },
          NTag: { template: '<span><slot /></span>' },
        },
      },
    })

    const vm = wrapper.vm as unknown as {
      relatedFiles: Array<{ path: string }>
      loadingRelatedFiles: boolean
    }

    await wrapper.setProps({ task: t2 })

    // Resolve task-2 first, then stale task-1 later
    files2.resolve({ data: [{ path: '/t2/file.mp4' }] })
    await flushPromises()
    expect(vm.relatedFiles).toEqual([{ path: '/t2/file.mp4' }])
    expect(vm.loadingRelatedFiles).toBe(false)

    files1.resolve({ data: [{ path: '/t1/stale.mp4' }] })
    await flushPromises()
    expect(vm.relatedFiles).toEqual([{ path: '/t2/file.mp4' }])

    wrapper.unmount()
  })

  it('rejects stale forward diagnosis responses on task switch', async () => {
    const cov1 = deferred<{ data: { data: Record<string, unknown> } }>()
    const rec1 = deferred<{ data: { data: Record<string, unknown> } }>()
    vi.mocked(forwardApi.getCoverage).mockReturnValueOnce(cov1.promise as never)
    vi.mocked(forwardApi.getReceipt).mockReturnValueOnce(rec1.promise as never)
    vi.mocked(storageApi.getFiles).mockResolvedValue({ data: [] } as never)

    const wrapper = mount(TaskDiagnosisTab, {
      props: { task: makeTask('fwd-1', 'forward_channel') },
      global: {
        stubs: {
          CoverageBar: { template: '<div />' },
          NButton: { template: '<button><slot /></button>' },
          NTable: { template: '<table><slot /></table>' },
          NTag: { template: '<span><slot /></span>' },
        },
      },
    })

    const vm = wrapper.vm as unknown as {
      forwardCoverageData: unknown
      forwardReceipt: unknown
      loadingCoverage: boolean
    }

    expect(vm.loadingCoverage).toBe(true)
    await wrapper.setProps({ task: makeTask('dl-2', 'download_link') })
    expect(vm.loadingCoverage).toBe(false)

    cov1.resolve({
      data: {
        data: { range: { min_id: 1, max_id: 10 }, covered: [], forwarded_runs: [], filtered_runs: [], bad_runs: [] },
      },
    })
    rec1.resolve({ data: { data: { forwarded: 5 } } })
    await flushPromises()

    expect(vm.forwardCoverageData).toBeNull()
    expect(vm.forwardReceipt).toBeNull()
    expect(vm.loadingCoverage).toBe(false)

    wrapper.unmount()
  })

  it('scopes TaskDetailDrawer singleTaskDetail, concurrency writes, and drawerWidth reactively', async () => {
    const taskStore = useTaskStore()

    const detail1 = makeTask('t1', 'download_link', 8)
    const detail2 = makeTask('t2', 'publish_folder', 2)
    const fetch1 = deferred<NormalizedTask>()
    const fetch2 = deferred<NormalizedTask>()
    vi.spyOn(taskStore, 'fetchTaskById')
      .mockResolvedValueOnce(detail1)
      .mockReturnValueOnce(fetch2.promise as never)
      .mockReturnValueOnce(fetch1.promise as never)

    const concDeferred = deferred<boolean>()
    vi.spyOn(taskStore, 'updateTaskConcurrency').mockReturnValue(concDeferred.promise as never)

    const wrapper = mount(TaskDetailDrawer, {
      props: { show: true, taskId: 't1' },
      global: {
        stubs: {
          NDrawer: { props: ['show', 'width'], template: '<div :data-width="width"><slot /></div>' },
          NDrawerContent: { template: '<div><slot name="header" /><slot /></div>' },
          NTabs: { template: '<div><slot /></div>' },
          NTabPane: { template: '<div><slot /></div>' },
          NTag: { template: '<span><slot /></span>' },
          NButton: { template: '<button><slot /></button>' },
          NSpin: { template: '<div><slot /></div>' },
          NEmpty: { template: '<div />' },
          TaskLogTerminal: { template: '<div />' },
          TaskRealtimeMetricsTab: { template: '<div />' },
          TaskParamsMetadataTab: { template: '<div />' },
          TaskDiagnosisTab: { template: '<div />' },
        },
      },
    })

    await flushPromises()
    const vm = wrapper.vm as unknown as {
      drawerWidth: string
      task: NormalizedTask | null
      singleTaskDetail: NormalizedTask | null
      handleUpdateConcurrency: (val: number) => Promise<void>
      updatingConcurrency: boolean
    }

    // Reactive drawerWidth across breakpoint
    expect(vm.drawerWidth).toBe('680px')
    setViewportWidth(600)
    await nextTick()
    expect(vm.drawerWidth).toBe('100%')

    expect(vm.task?.id).toBe('t1')

    // Start concurrency update on t1, then immediately switch to t2 before response
    const updatePromise = vm.handleUpdateConcurrency(16)
    await wrapper.setProps({ taskId: 't2' })

    // While t2 is still loading, t1 fallback detail must NOT leak into `task`
    expect(vm.task).toBeNull()

    fetch2.resolve(detail2)
    await flushPromises()
    expect(vm.task?.id).toBe('t2')

    // Now t1's concurrency write resolves: must NOT touch detail2's concurrency
    concDeferred.resolve(true)
    await updatePromise
    expect(vm.singleTaskDetail?.id).toBe('t2')
    expect(vm.singleTaskDetail?.progress.concurrency_total).toBe(2)

    wrapper.unmount()
  })

  it('invalidates pre-switch concurrency response after switching away and back to origin task', async () => {
    const taskStore = useTaskStore()

    const detail1Initial = makeTask('t1', 'download_link', 8)
    const detail2 = makeTask('t2', 'publish_folder', 2)
    const detail1Reloaded = makeTask('t1', 'download_link', 4)

    vi.spyOn(taskStore, 'fetchTaskById')
      .mockResolvedValueOnce(detail1Initial)
      .mockResolvedValueOnce(detail2)
      .mockResolvedValueOnce(detail1Reloaded)

    const staleT1Write = deferred<boolean>()
    vi.spyOn(taskStore, 'updateTaskConcurrency').mockReturnValueOnce(staleT1Write.promise as never)

    const wrapper = mount(TaskDetailDrawer, {
      props: { show: true, taskId: 't1' },
      global: {
        stubs: {
          NDrawer: { props: ['show', 'width'], template: '<div :data-width="width"><slot /></div>' },
          NDrawerContent: { template: '<div><slot name="header" /><slot /></div>' },
          NTabs: { template: '<div><slot /></div>' },
          NTabPane: { template: '<div><slot /></div>' },
          NTag: { template: '<span><slot /></span>' },
          NButton: { template: '<button><slot /></button>' },
          NSpin: { template: '<div><slot /></div>' },
          NEmpty: { template: '<div />' },
          TaskLogTerminal: { template: '<div />' },
          TaskRealtimeMetricsTab: { template: '<div />' },
          TaskParamsMetadataTab: { template: '<div />' },
          TaskDiagnosisTab: { template: '<div />' },
        },
      },
    })

    await flushPromises()
    const vm = wrapper.vm as unknown as {
      singleTaskDetail: NormalizedTask | null
      handleUpdateConcurrency: (val: number) => Promise<void>
      updatingConcurrency: boolean
    }

    // Start concurrency write on t1, then switch t1 -> t2 -> t1 before it settles
    const stalePromise = vm.handleUpdateConcurrency(16)
    await wrapper.setProps({ taskId: 't2' })
    await flushPromises()
    expect(vm.singleTaskDetail?.id).toBe('t2')

    await wrapper.setProps({ taskId: 't1' })
    await flushPromises()
    expect(vm.singleTaskDetail?.id).toBe('t1')
    expect(vm.singleTaskDetail?.progress.concurrency_total).toBe(4)

    // Pre-switch t1 response arrives late: must NOT overwrite reloaded t1 detail
    staleT1Write.resolve(true)
    await stalePromise
    expect(vm.singleTaskDetail?.progress.concurrency_total).toBe(4)
    expect(vm.singleTaskDetail?.params?.threads).toBe(4)

    wrapper.unmount()
  })

  it.each([
    ['concurrency', 'inFlight', true, true],
    ['concurrency', 'inFlight', false, true],
    ['concurrency', 'inFlight', true, false],
    ['inFlight', 'concurrency', true, true],
    ['concurrency', 'concurrency', true, false],
    ['inFlight', 'inFlight', true, true],
  ] as const)(
    'serializes %s then %s using confirmed settings (success: %s, %s)',
    async (firstField, secondField, firstSuccess, secondSuccess) => {
      const taskStore = useTaskStore()
      const detail = makeTask('task-1', 'publish_folder', 2)
      vi.spyOn(taskStore, 'fetchTaskById').mockResolvedValue(detail)
      const older = deferred<boolean>()
      const newer = deferred<boolean>()
      const update = vi
        .spyOn(taskStore, 'updateTaskConcurrency')
        .mockReturnValueOnce(older.promise)
        .mockReturnValueOnce(newer.promise)

      const wrapper = mount(TaskDetailDrawer, {
        props: { show: true, taskId: 'task-1' },
        global: {
          stubs: {
            NDrawer: { props: ['show', 'width'], template: '<div :data-width="width"><slot /></div>' },
            NDrawerContent: { template: '<div><slot name="header" /><slot /></div>' },
            NTabs: { template: '<div><slot /></div>' },
            NTabPane: { template: '<div><slot /></div>' },
            NTag: { template: '<span><slot /></span>' },
            NButton: { template: '<button><slot /></button>' },
            NSpin: { template: '<div><slot /></div>' },
            NEmpty: { template: '<div />' },
            TaskLogTerminal: { template: '<div />' },
            TaskRealtimeMetricsTab: { template: '<div />' },
            TaskParamsMetadataTab: { template: '<div />' },
            TaskDiagnosisTab: { template: '<div />' },
          },
        },
      })

      await flushPromises()
      const vm = wrapper.vm as unknown as {
        task: NormalizedTask
        currentTaskConcurrency: number
        currentTaskInFlight: number
        handleUpdateConcurrency: (val: number) => Promise<void>
        handleUpdateInFlight: (val: number) => Promise<void>
        updatingConcurrency: boolean
      }
      const edit = (field: 'concurrency' | 'inFlight', value: number) =>
        field === 'concurrency' ? vm.handleUpdateConcurrency(value) : vm.handleUpdateInFlight(value)
      const olderRequest = edit(firstField, 3)
      const newerRequest = edit(secondField, 4)
      await flushPromises()
      expect(vm.updatingConcurrency).toBe(true)
      const firstConcurrency = firstField === 'concurrency' ? 3 : 2
      expect(update).toHaveBeenCalledExactlyOnceWith(
        'task-1',
        firstConcurrency,
        firstField === 'inFlight' ? 3 : undefined,
      )
      older.resolve(firstSuccess)
      await olderRequest
      const confirmed = firstSuccess ? firstConcurrency : 2
      const secondConcurrency = secondField === 'concurrency' ? 4 : confirmed
      expect(update).toHaveBeenNthCalledWith(2, 'task-1', secondConcurrency, secondField === 'inFlight' ? 4 : undefined)
      expect(vm.updatingConcurrency).toBe(true)
      newer.resolve(secondSuccess)
      await newerRequest
      expect(vm.currentTaskConcurrency).toBe(secondSuccess ? secondConcurrency : confirmed)
      const firstInFlight = firstSuccess && firstField === 'inFlight' ? 3 : 2
      expect(vm.currentTaskInFlight).toBe(secondSuccess && secondField === 'inFlight' ? 4 : firstInFlight)
      expect(vm.updatingConcurrency).toBe(false)
      wrapper.unmount()
    },
  )

  it('retains the drawer row, live log scope and export target when the global selection changes pages', async () => {
    const store = useTaskStore()
    const first = makeTask('first')
    const second = makeTask('second')
    store.tasks = [first]
    store.selectedTaskId = first.id
    vi.mocked(tasksApi.getLogs).mockImplementation(
      async (id) =>
        ({
          data: { logs: [{ seq: 1, time: 't', message: id + ' log' }], last_seq: 1, has_more: false },
        }) as never,
    )
    const fetchAll = vi.spyOn(store, 'fetchAllLogs').mockResolvedValue({
      logs: [{ time: 't', message: 'partial' }],
      truncated: true,
    })
    const wrapper = mount(TaskDetailDrawer, {
      props: { show: true, taskId: first.id },
      global: {
        stubs: {
          Drawer: { template: '<div><slot /></div>' },
          DrawerContent: { template: '<div><slot name="header" /><slot /></div>' },
          Tabs: { template: '<div><slot /></div>' },
          TabPane: { template: '<div><slot /></div>' },
          Log: { props: ['log'], template: '<pre>{{ log }}</pre>' },
          TaskRealtimeMetricsTab: true,
          TaskParamsMetadataTab: true,
          TaskDiagnosisTab: true,
        },
      },
    })
    await flushPromises()
    store.tasks = [second]
    await store.selectTask(second.id)
    await nextTick()
    expect(wrapper.get('.task-id-badge').text()).toContain('#first')
    expect(wrapper.get('pre').text()).toBe('[t] first log')
    expect(store.currentLogs[0]?.message).toBe('second log')
    await wrapper
      .findAll('button')
      .find((button) => button.text().includes('导出'))!
      .trigger('click')
    await flushPromises()
    expect(fetchAll).toHaveBeenCalledExactlyOnceWith(first.id)
    expect(exportTextFile).toHaveBeenCalledWith(expect.stringContaining('导出不完整'), 'task_log_first.txt')
    expect(message.warning).toHaveBeenCalledWith(expect.stringContaining('导出不完整'))
    expect(message.success).not.toHaveBeenCalled()
    await wrapper.setProps({ taskId: second.id })
    await flushPromises()
    expect(wrapper.get('pre').text()).toBe('[t] second log')
    wrapper.unmount()
    expect(store.drawerLogs).toEqual([])
  })

  it('renders all 5 TaskMetricsHeader filter cards as native buttons and emits filter-status', async () => {
    const wrapper = mount(TaskMetricsHeader, {
      props: {
        totalRunningSpeed: 12.34,
        statusCounts: { running: 1, queued: 2, paused: 3, failed: 4, completed: 5, cancelled: 0 },
      },
    })

    const buttons = wrapper.findAll('button[data-testid="status-metric-card"]')
    expect(buttons).toHaveLength(5)
    for (const btn of buttons) {
      expect(btn.attributes('type')).toBe('button')
      await btn.trigger('click')
    }
    expect(wrapper.emitted('filter-status')).toEqual([['running'], ['queued'], ['paused'], ['failed'], ['completed']])

    wrapper.unmount()
  })

  it('renders TaskBatchActionBar and emits batch events', async () => {
    const wrapper = mount(TaskBatchActionBar, {
      props: { selectedCount: 3 },
      global: {
        stubs: {
          NButton: { template: '<button @click="$emit(\'click\')"><slot /></button>' },
        },
      },
    })
    const buttons = wrapper.findAll('button')
    expect(buttons.length).toBeGreaterThanOrEqual(6)
    await buttons[0].trigger('click')
    await buttons[1].trigger('click')
    expect(wrapper.emitted('clear')).toHaveLength(1)
    expect(wrapper.emitted('batch-pause')).toHaveLength(1)

    wrapper.unmount()
  })

  it('requires explicit opt-in checkbox before deleting download temporary files in TaskDetailDrawer', async () => {
    const taskStore = useTaskStore()
    vi.spyOn(taskStore, 'fetchTaskById').mockResolvedValue(makeTask('dl-1', 'download_link', 4))
    const deleteSpy = vi.spyOn(taskStore, 'deleteTask').mockResolvedValue(undefined as never)

    const wrapper = mount(TaskDetailDrawer, {
      props: { show: true, taskId: 'dl-1' },
      global: {
        stubs: {
          NDrawer: { props: ['show', 'width'], template: '<div><slot /></div>' },
          NDrawerContent: { template: '<div><slot name="header" /><slot /></div>' },
          NTabs: { template: '<div><slot /></div>' },
          NTabPane: { template: '<div><slot /></div>' },
          NTag: { template: '<span><slot /></span>' },
          NButton: { template: '<button><slot /></button>' },
          NSpin: { template: '<div><slot /></div>' },
          NEmpty: { template: '<div />' },
          TaskLogTerminal: { template: '<div />' },
          TaskRealtimeMetricsTab: { template: '<div />' },
          TaskParamsMetadataTab: { template: '<div />' },
          TaskDiagnosisTab: { template: '<div />' },
        },
      },
    })

    await flushPromises()
    const vm = wrapper.vm as unknown as { handleDelete: () => void }

    // Default deletion keeps deleteFiles = false
    vm.handleDelete()
    const firstDialog = vi.mocked(dialog.warning).mock.calls[0][0] as {
      content: () => unknown
      onPositiveClick: () => void
    }
    firstDialog.onPositiveClick()
    expect(deleteSpy).toHaveBeenNthCalledWith(1, 'dl-1', false)

    // Checking the rendered checkbox opts into deleteFiles = true
    vm.handleDelete()
    const secondDialog = vi.mocked(dialog.warning).mock.calls[1][0] as unknown as {
      content: () => { children: Array<{ props?: { 'onUpdate:checked'?: (v: boolean) => void } }> }
      onPositiveClick: () => void
    }
    const vnode = secondDialog.content()
    vnode.children[1].props?.['onUpdate:checked']?.(true)
    secondDialog.onPositiveClick()
    expect(deleteSpy).toHaveBeenNthCalledWith(2, 'dl-1', true)

    wrapper.unmount()
  })
})
