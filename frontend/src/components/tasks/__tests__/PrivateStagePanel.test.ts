import { flushPromises, mount } from '@vue/test-utils'
import { expect, it, vi } from 'vitest'
import { tasksApi } from '@/api'
import PrivateStagePanel from '../drawer/PrivateStagePanel.vue'

vi.mock('@/api', () => ({ tasksApi: { listStages: vi.fn(), reviewStage: vi.fn() } }))
vi.mock('@/utils/discreteApi', () => ({ message: { success: vi.fn(), error: vi.fn() } }))

it('separates source review from cleanup and reloads only staging records', async () => {
  const row = {
    record_id: 'opaque',
    volume: '3.1',
    phase: 'sending',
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
  expect(tasksApi.reviewStage).toHaveBeenCalledWith('opaque', true, undefined)
  expect(wrapper.text()).toBe('')
})
