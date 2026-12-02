import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import UnconfirmedPartsPanel from '../drawer/UnconfirmedPartsPanel.vue'

const { query, reconcile, showError } = vi.hoisted(() => ({
  query: vi.fn(),
  reconcile: vi.fn(),
  showError: vi.fn(),
}))
vi.mock('@/api', () => ({ tasksApi: { getUnconfirmedParts: query, reconcilePart: reconcile } }))
vi.mock('@/utils/discreteApi', () => ({ message: { success: vi.fn(), error: showError } }))

const preview = {
  target_channel: '@channel',
  updated_at: 123.25,
  parts: [{ file_id: 'file-a', part_index: 3, total_parts: 4 }],
}

async function openPanel() {
  const wrapper = mount(UnconfirmedPartsPanel, { props: { taskId: 'task', updatedAt: 123 } })
  await flushPromises()
  return wrapper
}

describe('分卷人工核对', () => {
  beforeEach(() => {
    vi.resetAllMocks()
    query.mockResolvedValue({ data: preview })
  })

  it('shows the target and volume and only clears after explicit confirmation', async () => {
    const wrapper = await openPanel()
    expect(wrapper.text()).toContain('@channel')
    expect(wrapper.text()).toContain('文件 file-a · 第 3 / 4 卷')
    const missing = wrapper.get('.part button')
    await missing.trigger('click')
    expect(wrapper.get('dialog').element.open).toBe(true)
    await wrapper.get('button[autofocus]').trigger('click')
    expect(wrapper.get('dialog').element.open).toBe(false)
    expect(reconcile).not.toHaveBeenCalled()
    await missing.trigger('click')
    query.mockResolvedValue({ data: { ...preview, parts: [] } })
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    expect(reconcile).toHaveBeenCalledExactlyOnceWith('task', {
      file_id: 'file-a',
      part_index: 3,
      expected_updated_at: 123.25,
      msg_id: null,
    })
    expect(wrapper.emitted('reconciled')).toEqual([['task']])
    expect(wrapper.find('.part').exists()).toBe(false)
    wrapper.unmount()
  })

  it('requires a valid receipt and refreshes on a stale confirmation', async () => {
    const wrapper = await openPanel()
    await wrapper.get('.part button:last-child').trigger('click')
    const form = wrapper.get('form')
    await wrapper.get('input').setValue('2147483648')
    await form.trigger('submit')
    expect(reconcile).not.toHaveBeenCalled()
    await wrapper.get('input').setValue('731')
    reconcile.mockRejectedValueOnce(new Error('任务版本已变更'))
    await form.trigger('submit')
    await flushPromises()
    expect(reconcile).toHaveBeenCalledExactlyOnceWith('task', {
      file_id: 'file-a',
      part_index: 3,
      expected_updated_at: 123.25,
      msg_id: 731,
    })
    expect(showError).toHaveBeenCalledWith('任务版本已变更')
    expect(query).toHaveBeenCalledTimes(2)
    expect(wrapper.emitted('reconciled')).toBeUndefined()
    wrapper.unmount()
  })
})
