import { expect, it, vi } from 'vitest'
import { createPinia, setActivePinia } from 'pinia'

vi.mock('@/api', () => ({
  authApi: {
    getStatus: vi.fn(async () => ({
      data: {
        restricted: false,
        auth_required: true,
        browser_key_verified: true,
        browser_2fa_verified: true,
        browser_session_revision: 'rev-reconciled',
      },
    })),
  },
  telegramAuthApi: {
    verifyWeb2FA: vi.fn(async () => ({ data: { status: 'ok' } })),
  },
}))
vi.mock('@/utils/discreteApi', () => ({ message: { error: vi.fn(), success: vi.fn() } }))

it('cross-tab broadcast syncs 2FA status across distinct channels without self-delivery or Web Storage writes', async () => {
  const posted: unknown[] = []
  const instances: Channel[] = []
  class Channel {
    onmessage: ((event: MessageEvent) => void) | null = null
    constructor() {
      instances.push(this)
    }
    postMessage(msg: unknown) {
      posted.push(msg)
      // BroadcastChannel 规范: 不投递给发送实例自身，仅投递给同源其他实例
      for (const ch of instances) {
        if (ch !== this) ch.onmessage?.({ data: msg } as MessageEvent)
      }
    }
    close() {}
  }
  const emitFromPeerTab = (data: unknown) => {
    const peer = new Channel()
    peer.postMessage(data)
    peer.close()
  }
  vi.stubGlobal('BroadcastChannel', Channel)
  try {
    localStorage.clear()
    sessionStorage.clear()
    setActivePinia(createPinia())
    const { useTelegramAuthStore } = await import('../telegramAuthStore')
    const store = useTelegramAuthStore()

    expect(store.twoFAUnlockGeneration).toBe(0)
    await store.verifyWeb2FA('123456')
    expect(store.isWeb2FAUnlocked).toBe(true)
    expect(store.twoFAUnlockGeneration).toBe(1)
    expect(localStorage.length).toBe(0)
    expect(sessionStorage.length).toBe(0)
    expect(posted).toEqual([{ type: '2FA_UNLOCKED' }])

    emitFromPeerTab({ type: 'AUTH_CLEARED' })
    expect(store.isWeb2FAUnlocked).toBe(false)
    expect(store.twoFAUnlockGeneration).toBe(2)

    emitFromPeerTab({ type: '2FA_UNLOCKED' })
    expect(store.isWeb2FAUnlocked).toBe(true)
    expect(store.twoFAUnlockGeneration).toBe(3)

    const { useAuthStore } = await import('../authStore')
    const auth = useAuthStore()
    auth.isAuthRequired = true
    auth.isKeyVerified = true
    emitFromPeerTab({ type: '2FA_CLEARED' })
    expect(store.isWeb2FAUnlocked).toBe(false)
    await vi.waitFor(() => expect(store.isWeb2FAUnlocked).toBe(true))
    expect(auth.sessionRevision).toBe('rev-reconciled')
  } finally {
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
    localStorage.clear()
    sessionStorage.clear()
  }
})
