import { describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { createPinia, setActivePinia } from 'pinia'
import AccountsView from '../AccountsView.vue'
import { useAccountStore } from '@/stores/accountStore'

vi.mock('@/utils/discreteApi', () => ({
  dialog: { warning: vi.fn() },
  message: { warning: vi.fn(), error: vi.fn(), success: vi.fn(), info: vi.fn() },
}))

describe('AccountsView per-account edit concurrency guard', () => {
  it('blocks duplicate edit submission for the same account across modal reopen while allowing edits to other accounts', async () => {
    const pinia = createPinia()
    setActivePinia(pinia)
    const accountStore = useAccountStore()

    vi.spyOn(accountStore, 'loadAccounts').mockResolvedValue(true)
    vi.spyOn(accountStore, 'loadBots').mockResolvedValue(true)

    let resolveAcc1!: (val: unknown) => void
    let resolveAcc2!: (val: unknown) => void
    const updateSpy = vi
      .spyOn(accountStore, 'updateAccount')
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveAcc1 = resolve
          }) as never,
      )
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveAcc2 = resolve
          }) as never,
      )

    const acc1 = {
      id: 1,
      account_name: 'Acc1',
      phone: '+10001',
      status: 'authenticated',
      max_concurrency: 2,
      is_active: true,
      is_default: true,
    }
    const acc2 = {
      id: 2,
      account_name: 'Acc2',
      phone: '+10002',
      status: 'authenticated',
      max_concurrency: 3,
      is_active: true,
      is_default: false,
    }

    const wrapper = mount({ ...AccountsView, render: () => null }, { global: { plugins: [pinia] } })
    const state = (wrapper.vm.$ as unknown as { setupState: Record<string, any> }).setupState

    // 1. Open edit modal for acc1 and submit (in-flight)
    state.openEditModal(acc1)
    const p1 = state.handleUpdateAccount()
    expect(updateSpy).toHaveBeenCalledTimes(1)
    expect(state.isCurrentEditAccountUpdating).toBe(true)

    // 2. Close and reopen edit modal for the SAME account while p1 is still pending
    state.showEditAccountModal = false
    state.openEditModal(acc1)
    expect(state.isCurrentEditAccountUpdating).toBe(true)
    await state.handleUpdateAccount()
    expect(updateSpy).toHaveBeenCalledTimes(1)

    // 3. Switch to editing a DIFFERENT account (acc2) — should NOT be blocked
    state.showEditAccountModal = false
    state.openEditModal(acc2)
    expect(state.showEditAccountModal).toBe(true)
    expect(state.isCurrentEditAccountUpdating).toBe(false)
    const p2 = state.handleUpdateAccount()
    expect(updateSpy).toHaveBeenCalledTimes(2)
    expect(state.isCurrentEditAccountUpdating).toBe(true)

    // 4. Settle stale acc1's pending update while acc2's modal is still open — must NOT close acc2's modal
    resolveAcc1({})
    await p1
    await flushPromises()
    expect(state.showEditAccountModal).toBe(true)
    expect(state.isCurrentEditAccountUpdating).toBe(true)

    // 5. Settle acc2's update — closes acc2's modal and unlocks both accounts
    resolveAcc2({})
    await p2
    await flushPromises()
    expect(state.showEditAccountModal).toBe(false)

    state.openEditModal(acc1)
    expect(state.isCurrentEditAccountUpdating).toBe(false)

    wrapper.unmount()
  })
})
