import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { createPinia, setActivePinia } from 'pinia'
import { NModal } from 'naive-ui'
import AuthModal from '../AuthModal.vue'
import TelegramAuthModal from '../TelegramAuthModal.vue'
import { useAuthStore } from '@/stores/authStore'
import { useTelegramAuthStore } from '@/stores/telegramAuthStore'

vi.mock('@/utils/discreteApi', () => ({
  message: { success: vi.fn(), error: vi.fn(), warning: vi.fn(), info: vi.fn() },
}))

describe('Auth components audit regressions', () => {
  beforeEach(() => {
    setActivePinia(createPinia())
  })

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('allows AuthModal dismissal in open mode and blocks it when auth is required without verified session', async () => {
    const authStore = useAuthStore()
    authStore.isAuthRequired = false
    authStore.isKeyVerified = false
    authStore.isModalVisible = true

    const NModalStub = {
      name: 'NModal',
      props: ['show', 'maskClosable'],
      emits: ['update:show'],
      template: '<div><slot /></div>',
    }
    const wrapper = mount(AuthModal, {
      global: {
        stubs: {
          NModal: NModalStub,
          NInput: { template: '<input />' },
          NInputGroup: { template: '<div><slot /></div>' },
          NButton: { template: '<button><slot /></button>' },
          NCheckbox: { template: '<input type="checkbox" />' },
        },
      },
    })

    const modal = wrapper.findComponent(NModal)
    expect(modal.exists()).toBe(true)
    await modal.vm.$emit('update:show', false)
    expect(authStore.isModalVisible).toBe(false)

    authStore.isAuthRequired = true
    authStore.isModalVisible = true
    await modal.vm.$emit('update:show', false)
    expect(authStore.isModalVisible).toBe(true)

    authStore.isKeyVerified = true
    await modal.vm.$emit('update:show', false)
    expect(authStore.isModalVisible).toBe(false)

    wrapper.unmount()
  })

  it('preserves leading and trailing whitespace in Telegram 2FA password through rendered challenge flow', async () => {
    const tgStore = useTelegramAuthStore()
    tgStore.authState = 'UNAUTHENTICATED'
    tgStore.currentPhone = '+12025550117'
    tgStore.isModalVisible = true

    const sendSpy = vi.spyOn(tgStore, 'nativeSendCode').mockResolvedValue({
      status: 'ok',
      challenge_id: 'c-test',
      method: 'otp',
      state: 'code_sent',
      delivery_channel: 'app',
      code_length: 5,
      next_delivery_channel: null,
      can_resend: false,
      resend_wait_seconds: 0,
      expires_at: Date.now() / 1000 + 300,
      message: 'sent',
    })
    const verifySpy = vi.spyOn(tgStore, 'nativeVerifyCode').mockResolvedValue({
      status: 'password_required',
      state: 'password_required',
      authenticated: false,
      challenge_id: 'c-test',
      message: '2FA required',
    })
    const passwordSpy = vi.spyOn(tgStore, 'nativeSubmitPassword').mockResolvedValue({
      status: 'ok',
      state: 'authenticated',
      authenticated: true,
      challenge_id: 'c-test',
      message: 'ok',
    })

    const wrapper = mount(TelegramAuthModal, {
      global: {
        stubs: {
          Modal: { props: ['show'], template: '<div v-if="show"><slot /></div>' },
          NModal: { props: ['show'], template: '<div v-if="show"><slot /></div>' },
        },
      },
    })

    // Step 1: submit phone to request OTP
    await wrapper.find('form').trigger('submit.prevent')
    await flushPromises()
    expect(sendSpy).toHaveBeenCalledWith('+12025550117')

    // Step 2: submit OTP with whitespace -> normalized digits, null password, transitions to password_required
    const otpInput = wrapper.find('input[autocomplete="one-time-code"]')
    expect(otpInput.exists()).toBe(true)
    await otpInput.setValue('12 345')
    await wrapper.find('form').trigger('submit.prevent')
    await flushPromises()
    expect(verifySpy).toHaveBeenCalledWith('12345', null, 'c-test')

    // Step 3: submit 2FA password -> leading/trailing whitespace preserved and modal closes on auth
    const pwdInput = wrapper.find('input[autocomplete="current-password"]')
    expect(pwdInput.exists()).toBe(true)
    await pwdInput.setValue('  p@ss word  ')
    await wrapper.find('form').trigger('submit.prevent')
    await flushPromises()
    expect(passwordSpy).toHaveBeenCalledWith('c-test', '  p@ss word  ')
    expect(tgStore.isModalVisible).toBe(false)

    wrapper.unmount()
  })
})
