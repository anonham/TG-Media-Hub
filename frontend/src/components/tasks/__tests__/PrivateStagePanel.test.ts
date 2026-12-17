import { flushPromises, mount } from '@vue/test-utils'
import { expect, it, vi } from 'vitest'
import { dialog } from '@/utils/discreteApi'
import { tasksApi } from '@/api'
import PrivateStagePanel from '../drawer/PrivateStagePanel.vue'

vi.mock('@/api', () => ({
  tasksApi: { listStages: vi.fn(), reviewStage: vi.fn(), releaseStage: vi.fn(), reconcileStage: vi.fn() },
}))
vi.mock('@/utils/discreteApi', () => ({ dialog: { warning: vi.fn() }, message: { success: vi.fn(), error: vi.fn() } }))

it('separates source review from cleanup and reloads only staging records', async () => {
  const row = {
    record_id: 'opaque',
    volume: '3.1',
    phase: 'sending',
    target_problem: '',
    age_seconds: 700000,
    overdue: true,
    dependencies: 1,
    problem: 'permission',
    pending_cleanup: false,
    refreshes: 0,
    rpc_calls: 4,
  }
  const list = vi.mocked(tasksApi.listStages)
  list
    .mockResolvedValueOnce({ data: [row] } as Awaited<ReturnType<typeof tasksApi.listStages>>)
    .mockResolvedValueOnce({
      data: [{ ...row, phase: 'held', pending_cleanup: true, dependencies: 0, problem: '' }],
    } as Awaited<ReturnType<typeof tasksApi.listStages>>)
    .mockResolvedValue({ data: [] as (typeof row)[] } as Awaited<ReturnType<typeof tasksApi.listStages>>)
  vi.mocked(tasksApi.reviewStage).mockResolvedValue({ data: { status: 'ok' } } as Awaited<
    ReturnType<typeof tasksApi.reviewStage>
  >)
  const wrapper = mount(PrivateStagePanel, { props: { taskId: 'A' } })
  await flushPromises()
  expect(list).toHaveBeenCalledWith('A')
  expect(wrapper.text()).toContain('已超期')
  expect(wrapper.text()).toContain('频道权限')
  expect(wrapper.text()).not.toContain('仅回收暂存')
  await wrapper.get('input').setValue('100')
  await wrapper.findAll('button')[1]!.trigger('click')
  await flushPromises()
  expect(tasksApi.reviewStage).toHaveBeenCalledWith('opaque', false, 100)
  expect(wrapper.text()).toContain('待回收 1 条')
  await wrapper.findAll('button')[2]!.trigger('click')
  await flushPromises()
  expect(tasksApi.reviewStage).toHaveBeenCalledTimes(1)
  const options = vi.mocked(dialog.warning).mock.calls.at(-1)![0]
  expect(options.positiveText).toBe('确认回收')
  await (options.onPositiveClick as () => Promise<void>)()
  await flushPromises()
  expect(tasksApi.reviewStage).toHaveBeenCalledWith('opaque', true, undefined)
  expect(wrapper.text()).toContain('刷新私有暂存记录')
})

it('requires explicit absence confirmation before releasing an unresolved send', async () => {
  const row = {
    record_id: 'intent',
    volume: '2.1',
    phase: 'sending',
    target_problem: '',
    problem: 'unknown',
    dependencies: 1,
    pending_cleanup: false,
    overdue: false,
    age_seconds: 100,
    rpc_calls: 3,
    refreshes: 0,
  }
  vi.mocked(tasksApi.listStages).mockResolvedValue({ data: [row] } as Awaited<ReturnType<typeof tasksApi.listStages>>)
  vi.mocked(tasksApi.releaseStage).mockResolvedValue({ data: { status: 'ok' } } as Awaited<
    ReturnType<typeof tasksApi.releaseStage>
  >)
  const wrapper = mount(PrivateStagePanel)
  await flushPromises()
  expect(wrapper.text()).toContain('请勿自行删除')
  await wrapper
    .findAll('button')
    .find((b) => b.text() === '确认未发出')!
    .trigger('click')
  expect(tasksApi.releaseStage).not.toHaveBeenCalled()
  const options = vi.mocked(dialog.warning).mock.calls.at(-1)![0]
  await (options.onPositiveClick as () => Promise<void>)()
  expect(tasksApi.releaseStage).toHaveBeenCalledWith('intent')
})

it('keeps conflicting receipts visible without offering deletion or release', async () => {
  const rows = ['gone', 'held', 'sending'].map((phase) => ({
    record_id: phase,
    phase,
    volume: '3.2',
    problem: 'mapping_conflict',
    target_problem: '',
    dependencies: 0,
    pending_cleanup: true,
    overdue: false,
    age_seconds: 0,
    rpc_calls: 2,
    refreshes: 0,
  }))
  vi.mocked(tasksApi.listStages).mockResolvedValue({ data: rows } as Awaited<ReturnType<typeof tasksApi.listStages>>)
  const wrapper = mount(PrivateStagePanel)
  await flushPromises()
  expect(wrapper.findAll('[role="alert"]')).toHaveLength(3)
  expect(wrapper.text()).toContain('暂存回执冲突')
  expect(wrapper.text()).toContain('人工核对原频道')
  expect(wrapper.findAll('button').map((button) => button.text())).toEqual(['刷新记录'])
  expect(wrapper.find('input').exists()).toBe(false)
})

it.each([100, undefined])('binds conflict decisions to the displayed evidence and selection %s', async (id) => {
  const row = {
    record_id: 'opaque',
    phase: 'gone',
    problem: 'mapping_conflict',
    pending_cleanup: true,
    conflict_version: 'evidence',
    candidate_count: 2,
    volume: '3.1',
    remaining_copies: 1,
  }
  vi.mocked(tasksApi.listStages).mockResolvedValue({ data: [row] } as Awaited<ReturnType<typeof tasksApi.listStages>>)
  vi.mocked(tasksApi.reconcileStage).mockResolvedValue({ data: { status: 'success' } } as Awaited<
    ReturnType<typeof tasksApi.reconcileStage>
  >)
  const wrapper = mount(PrivateStagePanel)
  await flushPromises()
  expect(wrapper.text()).toContain('2 个候选')
  expect(wrapper.text()).toContain('另有 1 条')
  expect(wrapper.text()).not.toContain('仅回收暂存')
  if (id) await wrapper.get('input').setValue(String(id))
  await wrapper.findAll('button')[1]!.trigger('click')
  const options = vi.mocked(dialog.warning).mock.calls.at(-1)![0]
  expect(options.positiveText).toBe(id ? '核对并保留' : '确认全部不存在')
  await (options.onPositiveClick as () => Promise<void>)()
  expect(tasksApi.reconcileStage).toHaveBeenLastCalledWith('opaque', 'evidence', id)
})

it('refreshes an initially empty drawer and hides actions without a source', async () => {
  const rows = ['prepared', 'gone', 'rejected'].map((phase) => ({
    record_id: phase,
    phase,
    volume: '3.2',
    problem: '',
    target_problem: 'expired',
    dependencies: 1,
    pending_cleanup: false,
    overdue: false,
    age_seconds: 0,
    rpc_calls: 0,
    refreshes: 0,
  }))
  type Response = Awaited<ReturnType<typeof tasksApi.listStages>>
  vi.mocked(tasksApi.listStages)
    .mockResolvedValueOnce({ data: rows.slice(0, 0) } as Response)
    .mockResolvedValueOnce({ data: rows } as Response)
  const wrapper = mount(PrivateStagePanel, { props: { taskId: 'empty' } })
  await flushPromises()
  await wrapper.get('button').trigger('click')
  await flushPromises()
  expect(wrapper.text()).toContain('目标拒绝')
  expect(wrapper.text()).not.toContain('核对原消息')
  expect(wrapper.text()).not.toContain('仅回收暂存')
})

it('identifies an unmapped copy and verifies absence without authorizing deletion', async () => {
  const row = {
    record_id: 'copy',
    volume: '3.1',
    phase: 'held',
    target_problem: '',
    problem: 'unknown',
    pending_cleanup: true,
    manual_cleanup_id: 102,
    dependencies: 0,
    age_seconds: 0,
    overdue: false,
    refreshes: 0,
    rpc_calls: 1,
  }
  vi.mocked(tasksApi.listStages).mockResolvedValue({ data: [row] } as Awaited<ReturnType<typeof tasksApi.listStages>>)
  vi.mocked(tasksApi.reviewStage).mockResolvedValue({ data: { status: 'ok' } } as Awaited<
    ReturnType<typeof tasksApi.reviewStage>
  >)
  const wrapper = mount(PrivateStagePanel)
  await flushPromises()
  expect(wrapper.text()).toContain('消息 102 缺少原始发送回执')
  expect(wrapper.text()).not.toContain('仅回收暂存')
  await wrapper
    .findAll('button')
    .find((b) => b.text() === '核验副本已移除')!
    .trigger('click')
  await flushPromises()
  expect(tasksApi.reviewStage).toHaveBeenCalledWith('copy', true, 102)
  wrapper.unmount()
})
