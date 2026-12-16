import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { createPinia, setActivePinia } from 'pinia'
import { nextTick } from 'vue'
import TaskDiagnosisTab from '../drawer/TaskDiagnosisTab.vue'
import TaskDetailDrawer from '../TaskDetailDrawer.vue'
import UnconfirmedPartsPanel from '../drawer/UnconfirmedPartsPanel.vue'
import TaskMetricsHeader from '../TaskMetricsHeader.vue'
import TaskBatchActionBar from '../TaskBatchActionBar.vue'
import { useTaskStore } from '@/stores/taskStore'
import { usePikpakStore } from '@/stores/pikpakStore'
import { useAuthStore } from '@/stores/authStore'
import { useTelegramAuthStore } from '@/stores/telegramAuthStore'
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
  tasksApi: {
    getSkipCandidate: vi.fn(),
    getLogs: vi.fn(),
    updateConcurrency: vi.fn(),
    listStages: vi.fn().mockResolvedValue({ data: [] }),
    retryCleanup: vi.fn(),
    retryMissing: vi.fn(),
    releaseAssembly: vi.fn(),
    markStageGap: vi.fn(),
    list: vi.fn(),
  },
}))

vi.mock('@/utils/discreteApi', () => ({
  dialog: { warning: vi.fn(), success: vi.fn() },
  message: { success: vi.fn(), error: vi.fn(), warning: vi.fn(), info: vi.fn() },
}))

function deferred<T>() {
  let resolve!: (val: T) => void
  let reject!: (reason: unknown) => void
  const promise = new Promise<T>((r, fail) => {
    resolve = r
    reject = fail
  })
  return { promise, resolve, reject }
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

function assemblyTask(): NormalizedTask {
  return {
    ...makeTask('input', 'pikpak_publish'),
    status: 'failed',
    volume_gaps: [
      {
        file_id: 'f',
        volume: '2.1',
        name: 'demo.mp4',
        start: 10,
        end: 12,
        reason: '组装结果未知',
        assembly: true,
        pending: false,
      },
    ],
  }
}

function mountDrawer(taskId: string, pendingReceipt = false) {
  return mount(TaskDetailDrawer, {
    props: { show: true, taskId },
    global: {
      stubs: {
        Drawer: { template: '<div><slot /></div>' },
        DrawerContent: { template: '<div><slot name="header" /><slot /></div>' },
        Tabs: { template: '<div><slot /></div>' },
        TabPane: { template: '<div><slot /></div>' },
        TaskLogTerminal: true,
        TaskRealtimeMetricsTab: true,
        TaskParamsMetadataTab: true,
        TaskDiagnosisTab: true,
        UnconfirmedPartsPanel: pendingReceipt ? { template: '<div />', setup: () => ({ hasPending: true }) } : true,
      },
    },
  })
}

function drawerSettings(wrapper: ReturnType<typeof mountDrawer>) {
  return wrapper.vm as unknown as {
    currentTaskConcurrency: number
    updatingConcurrency: boolean
    handleUpdateConcurrency: (value: number) => Promise<void>
    handleUpdateInFlight: (value: number) => Promise<void>
  }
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

  it('shows filtered media separately from upload failures and displays truncation note', () => {
    const task = {
      ...makeTask('task-filtered', 'pikpak_publish'),
      params: {
        ignored_files: { items: [{ file_name: 'notes', reason: '文件头未匹配' }], total: 55 },
        failed_files: { items: [{ file_name: 'broken.mp4', reason: '网络超时' }], total: 1 },
      },
    }
    const wrapper = mount(TaskDiagnosisTab, { props: { task } })
    const tables = wrapper.findAll('table')
    const ignoredTable = tables.find((element) => element.text().includes('已过滤文件'))
    const failedTable = tables.find((element) => element.text().includes('broken.mp4'))
    expect(ignoredTable).toBeDefined()
    expect(failedTable).toBeDefined()
    expect(ignoredTable).not.toBe(failedTable)
    expect(ignoredTable?.text()).toContain('notes')
    expect(ignoredTable?.text()).toContain('文件头未匹配')
    expect(ignoredTable?.text()).not.toContain('broken.mp4')
    expect(failedTable?.text()).toContain('网络超时')
    expect(failedTable?.text()).not.toContain('notes')
    expect(wrapper.text()).toContain('共 55 条，仅显示前 1 条')
    wrapper.unmount()
  })

  it('requires confirmation before marking one expired staged leaf and never queues an upload', async () => {
    const store = useTaskStore()
    const row = assemblyTask()
    const leaf = { ...row.volume_gaps![0]!, assembly: false, waiting: true, stage_expired: true }
    store.tasks = [{ ...row, volume_gaps: [leaf] }]
    vi.spyOn(store, 'loadTasks').mockResolvedValue()
    const wrapper = mountDrawer(row.id)
    const find = () => wrapper.findAll('button').find((b) => b.text() === '暂存卷转为缺卷')
    await find()!.trigger('click')
    expect(tasksApi.markStageGap).not.toHaveBeenCalled()
    const options = vi.mocked(dialog.warning).mock.calls.at(-1)![0]
    expect(options.content).toContain('保留原暂存')
    await options.onPositiveClick!(new MouseEvent('click'))
    expect(tasksApi.markStageGap).toHaveBeenCalledExactlyOnceWith(row.id, {
      file_id: 'f',
      volume_key: '2.1',
      expected_updated_at: 1000,
    })
    expect(tasksApi.retryMissing).not.toHaveBeenCalled()
    store.tasks = [{ ...row, volume_gaps: [{ ...leaf, waiting: false, stage_expired: false }] }]
    await flushPromises()
    expect(find()).toBeUndefined()
    expect(wrapper.findAll('button').some((b) => b.text() === '只补缺卷')).toBe(true)
    expect(tasksApi.retryMissing).not.toHaveBeenCalled()
    wrapper.unmount()
  })

  it('blocks staged repair while a sibling has a pending receipt', async () => {
    const store = useTaskStore()
    const row = assemblyTask()
    const leaf = { ...row.volume_gaps![0]!, assembly: false, waiting: true, stage_expired: true }
    store.tasks = [{ ...row, volume_gaps: [leaf, { ...leaf, volume: '2.2', pending: true, stage_expired: false }] }]
    const wrapper = mountDrawer(row.id)
    await flushPromises()
    expect(wrapper.text()).toContain('请核对频道消息')
    expect(wrapper.text()).not.toContain('暂存卷转为缺卷')
    wrapper.unmount()
  })

  it('requires explicit release of one assembly without a message ID or automatic repair', async () => {
    const store = useTaskStore()
    const row = assemblyTask()
    store.tasks = [row]
    vi.spyOn(store, 'loadTasks').mockResolvedValue()
    const wrapper = mountDrawer(row.id)
    expect(wrapper.text()).toContain('组装待处理')
    expect(wrapper.text()).not.toContain('请核对频道消息')
    expect(wrapper.findAll('button').some((b) => b.text() === '只补缺卷')).toBe(false)
    await wrapper
      .findAll('button')
      .find((b) => b.text() === '转为缺卷')!
      .trigger('click')
    expect(tasksApi.releaseAssembly).not.toHaveBeenCalled()
    const confirm = vi.mocked(dialog.warning).mock.calls.at(-1)![0].onPositiveClick!
    await confirm(new MouseEvent('click'))
    expect(tasksApi.releaseAssembly).toHaveBeenCalledExactlyOnceWith(row.id, {
      file_id: 'f',
      volume_key: '2.1',
      expected_updated_at: 1000,
    })
    expect(tasksApi.retryMissing).not.toHaveBeenCalled()
    wrapper.unmount()
  })

  it.each(['conflict', 'network', 'reopened', 'switched'])(
    'refreshes off-page assembly evidence after %s',
    async (mode) => {
      const store = useTaskStore()
      const row = assemblyTask()
      const fresh = { ...row, updated_at: 2000 }
      const fetchDetail = vi.spyOn(store, 'fetchTaskById').mockResolvedValueOnce(row)
      const reload = vi.spyOn(store, 'loadTasks').mockResolvedValue()
      const pending = deferred<Awaited<ReturnType<typeof tasksApi.releaseAssembly>>>()
      vi.mocked(tasksApi.releaseAssembly).mockReturnValueOnce(pending.promise)
      const wrapper = mountDrawer(row.id)
      await flushPromises()
      const open = async () => {
        await wrapper
          .findAll('button')
          .find((b) => b.text() === '转为缺卷')!
          .trigger('click')
        return vi.mocked(dialog.warning).mock.calls.at(-1)![0].onPositiveClick!
      }
      const confirm = await open()
      const result = confirm(new MouseEvent('click'))
      const switched = mode === 'switched'
      const reopened = switched || mode === 'reopened'
      if (reopened) {
        const next = switched ? { ...row, id: 'other' } : row
        fetchDetail.mockResolvedValueOnce(next)
        await wrapper.setProps({ show: false })
        await wrapper.setProps({ show: true, taskId: next.id })
        await flushPromises()
      }
      fetchDetail.mockResolvedValue(fresh)
      if (reopened) pending.resolve({} as Awaited<ReturnType<typeof tasksApi.releaseAssembly>>)
      else pending.reject(mode === 'conflict' ? { response: { status: 409 } } : new Error('timeout'))
      await result
      await flushPromises()
      expect(reload).toHaveBeenCalledOnce()
      expect(tasksApi.releaseAssembly).toHaveBeenCalledOnce()
      expect(message.success).not.toHaveBeenCalled()
      expect(fetchDetail).toHaveBeenCalledTimes(mode === 'reopened' ? 3 : 2)
      if (!switched) {
        const again = await open()
        expect(tasksApi.releaseAssembly).toHaveBeenCalledOnce()
        await again(new MouseEvent('click'))
        expect(tasksApi.releaseAssembly).toHaveBeenLastCalledWith(
          row.id,
          expect.objectContaining({ expected_updated_at: 2000 }),
        )
      } else {
        expect(fetchDetail).toHaveBeenLastCalledWith('other')
      }
      wrapper.unmount()
    },
  )

  it('separates staged siblings and directory work from missing uploads', async () => {
    const store = useTaskStore()
    const row = assemblyTask()
    const gap = {
      ...row.volume_gaps![0]!,
      assembly: false,
      volume: '3.2.1',
      waiting: true,
      confirmed: 1,
      total: 4,
      reason: '子卷媒体已保存',
    }
    store.tasks = [{ ...row, volume_gaps: [gap] }]
    const wrapper = mountDrawer(row.id)
    expect(wrapper.text()).toContain('第 3.2.1 卷')
    expect(wrapper.find('summary').text()).toContain('已有媒体，等待验证')
    expect(wrapper.text()).toContain('子卷媒体已保存')
    expect(wrapper.text()).toContain('已确认 1/4')
    expect(wrapper.text()).not.toContain('只补缺卷')
    store.tasks = [{ ...row, volume_gaps: [gap, { ...gap, volume: '3.3', waiting: false, reason: '超限' }] }]
    await nextTick()
    expect(wrapper.text()).toContain('只补缺卷')
    expect(wrapper.text()).toContain('等待验证 1 卷')
    store.tasks = [
      {
        ...row,
        volume_gaps: [{ ...gap, volume: '3', waiting: false, directory: true, reason: '目录待更新，请普通重试' }],
      },
    ]
    await nextTick()
    expect(wrapper.text()).toContain('目录待更新')
    expect(wrapper.text()).not.toContain('只补缺卷')
    wrapper.unmount()
  })

  it('repairs only missing volumes and blocks uncertain sends', async () => {
    const store = useTaskStore()
    const row = {
      ...makeTask('gap', 'pikpak_publish'),
      status: 'failed',
      volume_gaps: [
        { file_id: 'fid', volume: '3.2', name: 'demo.mp4', start: 20, end: 40, reason: '超限', pending: false },
      ],
    }
    store.tasks = [row]
    const reload = vi.spyOn(store, 'loadTasks').mockImplementation(async () => {
      store.tasks = [{ ...row, volume_gaps: row.volume_gaps.map((gap) => ({ ...gap, pending: true })) }]
    })
    const wrapper = mountDrawer(row.id)
    expect(wrapper.text()).toContain('部分完成，待补传')
    expect(wrapper.text()).toContain('第 3.2 卷')
    await wrapper
      .findAll('button')
      .find((b) => b.text() === '只补缺卷')!
      .trigger('click')
    expect(tasksApi.retryMissing).toHaveBeenCalledExactlyOnceWith(row.id)
    await flushPromises()
    expect(reload).toHaveBeenCalledOnce()
    expect(tasksApi.retryMissing).toHaveBeenCalledBefore(reload)
    expect(wrapper.text()).not.toContain('只补缺卷')
    expect(wrapper.text()).toContain('回执待核对')
    wrapper.unmount()
  })

  it('shows receipt guidance for a checkpoint without fMP4 gaps', async () => {
    const store = useTaskStore()
    store.tasks = [{ ...makeTask('raw', 'pikpak_publish'), status: 'failed' }]
    const wrapper = mountDrawer('raw', true)
    await nextTick()
    expect(wrapper.text()).toContain('请核对频道消息')
    expect(wrapper.text()).not.toContain('部分完成，待补传')
    expect(wrapper.text()).not.toContain('只补缺卷')
    wrapper.unmount()
  })

  it.each(['paused', 'cancelled'])('explains how to resume a %s task with gaps', (status) => {
    const store = useTaskStore()
    store.tasks = [
      {
        ...makeTask('gap', 'pikpak_publish'),
        status,
        volume_gaps: [
          { file_id: 'fid', volume: '3', name: 'demo.mp4', start: 20, end: 40, reason: '超限', pending: false },
        ],
      },
    ]
    const wrapper = mountDrawer('gap')
    expect(wrapper.text()).toContain(status === 'paused' ? '请先点「恢复」' : '请先点「重试」')
    expect(wrapper.findAll('button').some((button) => button.text() === '只补缺卷')).toBe(false)
    wrapper.unmount()
  })

  it('shows pending IDs on completion and retries only cleanup once per click sequence', async () => {
    const store = useTaskStore()
    const pikpak = usePikpakStore()
    const entry = { items: [], loading: false, loaded: true, nextPageToken: null, error: null }
    pikpak.folderCache = { '': entry, source: entry }
    const row = { ...makeTask('pending', 'pikpak_publish'), pending_cleanup_ids: ['file-one'] }
    store.tasks = [row]
    const wrapper = mountDrawer(row.id)
    expect(wrapper.text()).not.toContain('重试归档')
    store.tasks[0]!.status = 'completed'
    await nextTick()
    expect(wrapper.get('summary').text()).toContain('1 个 PikPak 文件待清理')
    expect(wrapper.get('details').text()).toContain('file-one')
    const done = deferred<{ data: { attempted: number; resolved: number; pending_cleanup_ids: string[] } }>()
    vi.mocked(tasksApi.retryCleanup).mockImplementation(() => done.promise as ReturnType<typeof tasksApi.retryCleanup>)
    const refresh = vi.spyOn(store, 'loadTasks').mockResolvedValue(false)
    const button = wrapper.findAll('button').find((item) => item.text() === '重试归档')!
    await button.trigger('click')
    await button.trigger('click')
    expect(tasksApi.retryCleanup).toHaveBeenCalledExactlyOnceWith(row.id)
    expect(button.attributes('aria-disabled')).toBe('true')
    done.resolve({ data: { attempted: 1, resolved: 1, pending_cleanup_ids: [] } })
    await flushPromises()
    expect(refresh).toHaveBeenCalledOnce()
    expect(wrapper.find('details').exists()).toBe(false)
    expect(pikpak.folderCache).toEqual({})
    expect(store.tasks[0]!.status).toBe('completed')
    wrapper.unmount()
  })

  it.each([true, false])('updates only the matching drawer after reopening (same task: %s)', async (sameTask) => {
    const store = useTaskStore()
    const row = {
      ...makeTask('first', 'pikpak_publish'),
      status: 'completed',
      pending_cleanup_ids: ['first-file'],
    } as const
    const other = { ...row, id: 'second', pending_cleanup_ids: ['second-file'] }
    const fetchDetail = vi
      .spyOn(store, 'fetchTaskById')
      .mockResolvedValueOnce({ ...row, pending_cleanup_ids: ['first-file'] })
      .mockResolvedValueOnce(sameTask ? { ...row, pending_cleanup_ids: ['first-file'] } : other)
      .mockResolvedValue(null)
    vi.spyOn(store, 'loadTasks').mockResolvedValue(false)
    const done = deferred<{ data: { attempted: number; resolved: number; pending_cleanup_ids: string[] } }>()
    vi.mocked(tasksApi.retryCleanup).mockImplementation(() => done.promise as ReturnType<typeof tasksApi.retryCleanup>)

    const wrapper = mountDrawer(row.id)
    await flushPromises()
    await wrapper
      .findAll('button')
      .find((item) => item.text() === '重试归档')!
      .trigger('click')
    await wrapper.setProps({ show: false })
    await wrapper.setProps({ show: true, taskId: sameTask ? row.id : other.id })
    await flushPromises()
    expect(wrapper.get('details').text()).toContain(sameTask ? 'first-file' : 'second-file')

    done.resolve({ data: { attempted: 1, resolved: 1, pending_cleanup_ids: [] } })
    await flushPromises()
    if (sameTask) {
      expect(wrapper.find('details').exists()).toBe(false)
      expect(fetchDetail).toHaveBeenCalledTimes(3)
    } else {
      expect(wrapper.get('details').text()).toContain('second-file')
      expect(fetchDetail).toHaveBeenCalledTimes(2)
    }
    wrapper.unmount()
  })

  it.each(['same task', 'different task', 'closed', 'unmounted'])(
    'scopes cleanup retry errors after the drawer changes to %s',
    async (drawer) => {
      const store = useTaskStore()
      const row = { ...makeTask('first', 'pikpak_publish'), status: 'completed', pending_cleanup_ids: ['file-one'] }
      const other = { ...row, id: 'second' }
      store.tasks = [row, other]
      const done = deferred<Awaited<ReturnType<typeof tasksApi.retryCleanup>>>()
      vi.mocked(tasksApi.retryCleanup).mockReturnValueOnce(done.promise)

      const wrapper = mountDrawer(row.id)
      const retryButton = () => wrapper.findAll('button').find((item) => item.text() === '重试归档')!
      await retryButton().trigger('click')
      await wrapper.setProps({ show: false })
      if (drawer === 'unmounted') wrapper.unmount()
      else if (drawer !== 'closed')
        await wrapper.setProps({ show: true, taskId: drawer === 'same task' ? row.id : other.id })

      done.reject(new Error('cleanup failed'))
      await flushPromises()

      if (drawer === 'same task') {
        expect(message.error).toHaveBeenCalledExactlyOnceWith('cleanup failed')
        expect(retryButton().attributes('aria-disabled')).toBe('false')
      } else {
        expect(message.error).not.toHaveBeenCalled()
      }
      if (drawer !== 'unmounted') wrapper.unmount()
    },
  )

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

  it('refreshes the same forward task on status transitions and discards its older receipt', async () => {
    const older = deferred<unknown>()
    vi.mocked(forwardApi.getReceipt)
      .mockReturnValueOnce(older.promise as never)
      .mockResolvedValueOnce({ data: { data: { forwarded: 9 } } } as never)
    vi.mocked(forwardApi.getCoverage).mockResolvedValue({ data: { data: {} } } as never)
    const task = makeTask('fwd', 'forward_channel')
    const wrapper = mount(TaskDiagnosisTab, { props: { task }, global: { stubs: { CoverageBar: true } } })
    await wrapper.setProps({ task: { ...task, updated_at: 1001 } })
    expect(forwardApi.getCoverage).toHaveBeenCalledTimes(1)
    await wrapper.setProps({ task: { ...task, status: 'completed' } })
    await flushPromises()
    expect(forwardApi.getCoverage).toHaveBeenCalledTimes(2)
    expect(forwardApi.getReceipt).toHaveBeenCalledTimes(2)
    expect(wrapper.get('.r-item.success .r-num').text()).toBe('9')
    older.resolve({ data: { data: { forwarded: 0 } } })
    await flushPromises()
    expect(wrapper.get('.r-item.success .r-num').text()).toBe('9')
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
    const refresh = deferred<NormalizedTask>()

    const read = vi
      .spyOn(taskStore, 'fetchTaskById')
      .mockResolvedValueOnce(detail1Initial)
      .mockResolvedValueOnce(detail2)
      .mockResolvedValueOnce(detail1Reloaded)
      .mockReturnValueOnce(refresh.promise)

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
    await flushPromises()
    await wrapper.setProps({ taskId: 't2' })
    await flushPromises()
    expect(vm.singleTaskDetail?.id).toBe('t2')

    await wrapper.setProps({ taskId: 't1' })
    await flushPromises()
    expect(vm.singleTaskDetail?.id).toBe('t1')
    expect(vm.singleTaskDetail?.progress.concurrency_total).toBe(4)

    // The old write must not patch the new session with its requested value.
    staleT1Write.resolve(true)
    await stalePromise
    expect(read).toHaveBeenNthCalledWith(4, 't1')
    expect(vm.singleTaskDetail?.params?.threads).toBe(4)

    // Closing and reopening the same task invalidates the in-flight refresh too.
    await wrapper.setProps({ show: false })
    read.mockResolvedValueOnce(makeTask('t1', 'download_link', 20))
    await wrapper.setProps({ show: true })
    await flushPromises()
    refresh.resolve(makeTask('t1', 'download_link', 16))
    await flushPromises()
    expect(vm.singleTaskDetail?.params?.threads).toBe(20)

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
      const read = vi
        .spyOn(taskStore, 'fetchTaskById')
        .mockImplementation(async () => makeTask(detail.id, detail.task_type, 2))
      const older = deferred<boolean>()
      const newer = deferred<boolean>()
      const update = vi
        .spyOn(taskStore, 'updateTaskConcurrency')
        .mockReturnValueOnce(older.promise)
        .mockReturnValueOnce(newer.promise)

      const wrapper = mountDrawer(detail.id)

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
      const confirmed = firstSuccess ? firstConcurrency : 2
      read.mockResolvedValueOnce(makeTask(detail.id, detail.task_type, confirmed))
      older.resolve(firstSuccess)
      await olderRequest
      await flushPromises()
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

  it.each(['关闭抽屉', '卸载抽屉', '切换任务', '控制台锁定', 'API Key 更换', '2FA 更换'] as const)(
    'drops an unsent settings edit after %s',
    async (change) => {
      const store = useTaskStore()
      const auth = useAuthStore()
      const telegram = useTelegramAuthStore()
      store.tasks = [makeTask('first', 'publish_folder', 2), makeTask('second')]
      auth.isAuthRequired = true
      auth.isKeyVerified = true
      auth.sessionRevision = 'rev-1'
      telegram.isWeb2FAUnlocked = true
      const inProgress = Promise.withResolvers<boolean>()
      const update = vi.spyOn(store, 'updateTaskConcurrency').mockReturnValueOnce(inProgress.promise)
      const read = vi.spyOn(store, 'fetchTaskById')
      const wrapper = mountDrawer('first')
      const drawer = drawerSettings(wrapper)
      const first = drawer.handleUpdateConcurrency(3)
      const queued = drawer.handleUpdateInFlight(4)
      await flushPromises()
      expect(update).toHaveBeenCalledExactlyOnceWith('first', 3, undefined)
      if (change === '关闭抽屉') await wrapper.setProps({ show: false })
      if (change === '卸载抽屉') wrapper.unmount()
      if (change === '切换任务') await wrapper.setProps({ taskId: 'second' })
      if (change === '控制台锁定') telegram.enterLockedMode()
      if (change === 'API Key 更换') auth.sessionRevision = 'rev-2'
      if (change === '2FA 更换') telegram.isWeb2FAUnlocked = false
      inProgress.resolve(true)
      await Promise.all([first, queued])
      expect(update).toHaveBeenCalledTimes(1)
      expect(read).not.toHaveBeenCalled()
      if (change !== '卸载抽屉') wrapper.unmount()
    },
  )

  it('checks the drawer again after reading concurrency and cancels the pending write when closed', async () => {
    const store = useTaskStore()
    store.tasks = [makeTask('first', 'publish_folder', 2)]
    const detail = Promise.withResolvers<NormalizedTask>()
    const read = vi.spyOn(store, 'fetchTaskById').mockReturnValueOnce(detail.promise)
    const update = vi.spyOn(store, 'updateTaskConcurrency')
    const wrapper = mountDrawer('first')
    const pending = drawerSettings(wrapper).handleUpdateInFlight(3)
    await flushPromises()
    expect(read).toHaveBeenCalledExactlyOnceWith('first')
    await wrapper.setProps({ show: false })
    detail.resolve(makeTask('first', 'publish_folder', 6))
    await pending
    expect(update).not.toHaveBeenCalled()
    wrapper.unmount()
  })

  it('reads server-confirmed concurrency after a timed-out write that may already have been applied', async () => {
    const store = useTaskStore()
    store.tasks = [makeTask('first', 'publish_folder', 2)]
    const firstWrite = Promise.withResolvers<never>()
    const update = vi.mocked(tasksApi.updateConcurrency)
    update.mockReturnValueOnce(firstWrite.promise).mockResolvedValueOnce({ data: {} } as never)
    vi.mocked(tasksApi.list).mockResolvedValueOnce({ data: [makeTask('first', 'publish_folder', 6)] } as never)
    const read = vi.spyOn(store, 'fetchTaskById').mockResolvedValueOnce(makeTask('first', 'publish_folder', 6))
    const wrapper = mountDrawer('first')
    const drawer = drawerSettings(wrapper)
    const first = drawer.handleUpdateConcurrency(6)
    const queued = drawer.handleUpdateInFlight(4)
    await flushPromises()
    expect(read).not.toHaveBeenCalled()
    firstWrite.reject(new Error('request timed out'))
    await Promise.all([first, queued])
    expect(read).toHaveBeenCalledExactlyOnceWith('first')
    expect(update.mock.calls).toEqual([
      ['first', { concurrency: 6 }],
      ['first', { concurrency: 6, upload_in_flight_per_connection: 4 }],
    ])
    wrapper.unmount()
  })

  it('does not resend a guessed concurrency when the task detail read fails', async () => {
    const store = useTaskStore()
    store.tasks = [makeTask('first', 'publish_folder', 2)]
    vi.spyOn(store, 'fetchTaskById').mockResolvedValueOnce(null)
    const update = vi.spyOn(store, 'updateTaskConcurrency')
    const wrapper = mountDrawer('first')
    await drawerSettings(wrapper).handleUpdateInFlight(4)
    expect(update).not.toHaveBeenCalled()
    expect(message.warning).toHaveBeenCalledWith('无法确认当前并发数，在途分块数未更新')
    wrapper.unmount()
  })

  it.each([
    ['pauseTask', '暂停', 'running', 'paused', '恢复'],
    ['resumeTask', '恢复', 'paused', 'running', '暂停'],
    ['retryTask', '重试', 'failed', 'queued', '删除'],
    ['cancelTask', '取消', 'running', 'cancelled', '重试'],
  ] as const)(
    'refreshes off-page status after %s without changing the list selection',
    async (action, label, status, nextStatus, nextLabel) => {
      const store = useTaskStore()
      const first = { ...makeTask('first'), status }
      const second = makeTask('second')
      store.tasks = [first]
      const wrapper = mountDrawer(first.id)
      const read = vi.spyOn(store, 'fetchTaskById').mockResolvedValueOnce({ ...first, status: nextStatus })
      const perform = vi.spyOn(store, action).mockImplementationOnce(async () => {
        store.tasks = [second]
        store.selectedTaskId = second.id
        return true
      })
      const button = (text: string) => wrapper.findAll('button').find((item) => item.text().includes(text))
      await button(label)!.trigger('click')
      if (action === 'cancelTask')
        vi.mocked(dialog.warning).mock.calls[0][0]?.onPositiveClick?.(new MouseEvent('click'))
      await flushPromises()
      expect(perform).toHaveBeenCalledExactlyOnceWith(first.id)
      expect(read).toHaveBeenCalledExactlyOnceWith(first.id)
      expect(wrapper.find('.drawer-header-left').text()).toContain(nextStatus)
      expect(button(nextLabel)).toBeDefined()
      if (action === 'retryTask') expect(button('重试')).toBeUndefined()
      expect(store.selectedTaskId).toBe(second.id)
      expect(store.tasks.map((task) => task.id)).toEqual([second.id])
      wrapper.unmount()
    },
  )

  it.each([true, false])('refreshes reconciled task metadata when listed = %s', async (listed) => {
    const store = useTaskStore()
    const taskId = 'reconcile-task'
    const first = { ...makeTask(taskId, 'pikpak_publish'), status: 'failed' }
    const fresh = {
      ...first,
      updated_at: first.updated_at + 1,
      params: { ...first.params, pikpak_part_checkpoints: { file: { delivered: { 2: 200 } } } },
    }
    const read = vi.spyOn(store, 'fetchTaskById').mockResolvedValueOnce(first).mockResolvedValue(fresh)
    const list = vi.spyOn(store, 'loadTasks').mockImplementationOnce(async () => {
      if (listed) store.tasks = [fresh]
    })
    if (listed) store.tasks = [first]
    const wrapper = mountDrawer(taskId)
    await flushPromises()
    const panel = wrapper.getComponent(UnconfirmedPartsPanel)
    await nextTick()
    expect(panel.props('updatedAt')).toBe(first.updated_at)
    panel.vm.$emit('reconciled', taskId)
    await flushPromises()
    expect(list).toHaveBeenCalledTimes(1)
    expect(read).toHaveBeenCalledTimes(listed ? 0 : 2)
    expect(panel.props('updatedAt')).toBe(fresh.updated_at)
    expect(wrapper.getComponent({ name: 'TaskParamsMetadataTab' }).props('task').params).toEqual(fresh.params)
    wrapper.unmount()
  })

  it('keeps a newer realtime status when an action re-fetch is still pending', async () => {
    const store = useTaskStore()
    const first = makeTask('first')
    store.tasks = [first]
    const track = vi.spyOn(store, 'trackDrawerTask')
    const wrapper = mountDrawer(first.id)
    const pending = Promise.withResolvers<NormalizedTask>()
    const read = vi.spyOn(store, 'fetchTaskById').mockReturnValueOnce(pending.promise)
    vi.spyOn(store, 'pauseTask').mockImplementationOnce(async () => {
      store.tasks = []
      return true
    })
    await wrapper
      .findAll('button')
      .find((item) => item.text().includes('暂停'))!
      .trigger('click')
    await flushPromises()
    expect(read).toHaveBeenCalledExactlyOnceWith(first.id)
    const snapshot = track.mock.calls[0][0]()!
    snapshot.status = 'completed'
    pending.resolve({ ...first, status: 'paused' })
    await flushPromises()
    expect(snapshot.status).toBe('completed')
    expect(wrapper.findAll('button').some((item) => item.text().includes('恢复'))).toBe(false)
    wrapper.unmount()
  })

  it('drops an action re-fetch response when the drawer has switched tasks', async () => {
    const store = useTaskStore()
    const first = makeTask('first')
    const second = makeTask('second')
    store.tasks = [first]
    const wrapper = mountDrawer(first.id)
    const pending = Promise.withResolvers<NormalizedTask>()
    const read = vi.spyOn(store, 'fetchTaskById').mockReturnValueOnce(pending.promise)
    vi.spyOn(store, 'pauseTask').mockImplementationOnce(async () => {
      store.tasks = [second]
      return true
    })
    await wrapper
      .findAll('button')
      .find((item) => item.text().includes('暂停'))!
      .trigger('click')
    await flushPromises()
    expect(read).toHaveBeenCalledExactlyOnceWith(first.id)
    await wrapper.setProps({ taskId: second.id })
    pending.resolve({ ...first, status: 'paused' })
    await flushPromises()
    expect(wrapper.get('.task-id-badge').text()).toContain('#second')
    expect(wrapper.findAll('button').some((item) => item.text().includes('暂停'))).toBe(true)
    wrapper.unmount()
  })

  it('triggers 2FA re-authentication when the token has expired before a settings edit', async () => {
    const store = useTaskStore()
    const auth = useAuthStore()
    const telegram = useTelegramAuthStore()
    auth.isAuthRequired = true
    auth.isKeyVerified = true
    telegram.isWeb2FAUnlocked = false
    const handle403 = vi.spyOn(telegram, 'handle403Error').mockImplementation(() => {})
    const update = vi.spyOn(store, 'updateTaskConcurrency')
    store.tasks = [makeTask('first', 'publish_folder', 2)]
    const wrapper = mountDrawer('first')
    await drawerSettings(wrapper).handleUpdateConcurrency(6)
    expect(handle403).toHaveBeenCalledTimes(1)
    expect(update).not.toHaveBeenCalled()
    wrapper.unmount()
  })

  it('preserves settings confirmed while an off-page action re-fetch is pending', async () => {
    const store = useTaskStore()
    const first = makeTask('first', 'publish_folder', 2)
    store.tasks = [first]
    const wrapper = mountDrawer(first.id)
    const pendingRefresh = Promise.withResolvers<NormalizedTask>()
    vi.spyOn(store, 'fetchTaskById').mockReturnValueOnce(pendingRefresh.promise)
    vi.spyOn(store, 'pauseTask').mockImplementationOnce(async () => {
      store.tasks = []
      return true
    })
    vi.spyOn(store, 'updateTaskConcurrency').mockResolvedValueOnce(true)
    await wrapper
      .findAll('button')
      .find((item) => item.text().includes('暂停'))!
      .trigger('click')
    await flushPromises()
    await drawerSettings(wrapper).handleUpdateConcurrency(6)
    pendingRefresh.resolve({ ...makeTask('first', 'publish_folder', 2), status: 'paused' })
    await flushPromises()
    expect(wrapper.find('.drawer-header-left').text()).toContain('paused')
    expect(drawerSettings(wrapper).currentTaskConcurrency).toBe(6)
    wrapper.unmount()
  })

  it('serializes concurrency writes across drawer unmount and remount', async () => {
    const store = useTaskStore()
    store.tasks = [makeTask('first', 'publish_folder', 2)]
    const firstWrite = Promise.withResolvers<boolean>()
    const secondWrite = Promise.withResolvers<boolean>()
    const update = vi
      .spyOn(store, 'updateTaskConcurrency')
      .mockReturnValueOnce(firstWrite.promise)
      .mockReturnValueOnce(secondWrite.promise)
    const firstWrapper = mountDrawer('first')
    const firstPending = drawerSettings(firstWrapper).handleUpdateConcurrency(6)
    await flushPromises()
    expect(update).toHaveBeenCalledExactlyOnceWith('first', 6, undefined)
    firstWrapper.unmount()

    const secondWrapper = mountDrawer('first')
    expect(drawerSettings(secondWrapper).updatingConcurrency).toBe(true)
    const secondPending = drawerSettings(secondWrapper).handleUpdateConcurrency(8)
    await flushPromises()
    expect(update).toHaveBeenCalledTimes(1)

    firstWrite.resolve(true)
    await firstPending
    await flushPromises()
    expect(update).toHaveBeenNthCalledWith(2, 'first', 8, undefined)

    secondWrite.resolve(true)
    await secondPending
    expect(drawerSettings(secondWrapper).currentTaskConcurrency).toBe(8)
    expect(drawerSettings(secondWrapper).updatingConcurrency).toBe(false)
    secondWrapper.unmount()
  })

  it('refreshes off-page settings after a write inherited from an unmounted drawer settles', async () => {
    const store = useTaskStore()
    const first = makeTask('first', 'publish_folder', 2)
    store.tasks = [first]
    const write = deferred<boolean>()
    const update = vi.spyOn(store, 'updateTaskConcurrency').mockReturnValueOnce(write.promise)
    const original = mountDrawer(first.id)
    const saving = drawerSettings(original).handleUpdateConcurrency(6)
    await flushPromises()
    expect(update).toHaveBeenCalledExactlyOnceWith(first.id, 6, undefined)
    original.unmount()

    store.tasks = []
    const initial = deferred<NormalizedTask>()
    const refresh = deferred<NormalizedTask>()
    const read = vi
      .spyOn(store, 'fetchTaskById')
      .mockReturnValueOnce(initial.promise)
      .mockReturnValueOnce(refresh.promise)
    const reopened = mountDrawer(first.id)
    expect(drawerSettings(reopened).updatingConcurrency).toBe(true)
    // A write can time out after the server has applied it.
    write.resolve(false)
    await saving
    expect(read.mock.calls).toEqual([[first.id], [first.id]])

    initial.resolve(first)
    await flushPromises()
    expect(drawerSettings(reopened).currentTaskConcurrency).toBe(2)
    refresh.resolve(makeTask(first.id, first.task_type, 6))
    await flushPromises()
    expect(drawerSettings(reopened).currentTaskConcurrency).toBe(6)
    expect(drawerSettings(reopened).updatingConcurrency).toBe(false)
    expect(store.tasks).toEqual([])
    reopened.unmount()
  })

  it.each([true, false])(
    'keeps the drawer and export on the original task across a page change (truncated: %s)',
    async (truncated) => {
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
        logs: [{ time: 't', message: 'exported' }],
        truncated,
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
      expect(exportTextFile).toHaveBeenCalledWith(expect.stringContaining('exported'), 'task_log_first.txt')
      if (truncated) {
        expect(exportTextFile).toHaveBeenCalledWith(expect.stringContaining('导出不完整'), 'task_log_first.txt')
        expect(message.warning).toHaveBeenCalledWith(expect.stringContaining('导出不完整'))
        expect(message.success).not.toHaveBeenCalled()
      } else {
        expect(message.success).toHaveBeenCalledWith(expect.stringContaining('任务 first 日志文件已成功导出'))
        expect(message.warning).not.toHaveBeenCalled()
      }
      await wrapper.setProps({ taskId: second.id })
      await flushPromises()
      expect(wrapper.get('pre').text()).toBe('[t] second log')
      wrapper.unmount()
      expect(store.drawerLogs).toEqual([])
    },
  )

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
