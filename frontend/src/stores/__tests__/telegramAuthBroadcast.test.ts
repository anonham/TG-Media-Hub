import { expect, it, vi } from 'vitest'
import { createPinia, setActivePinia } from 'pinia'

vi.mock('@/api', () => ({
  authApi: {},
  telegramAuthApi: {
    verifyWeb2FA: vi.fn(async () => ({ data: { status: 'ok' } })),
  },
}))
vi.mock('@/utils/discreteApi', () => ({ message: { error: vi.fn(), success: vi.fn() } }))

it('cross-tab broadcast syncs 2FA status without ever broadcasting credentials or writing Web Storage', async () => {
  const posted: unknown[] = []
  const instances: Channel[] = []
  class Channel {
    onmessage: ((event: MessageEvent) => void) | null = null
    constructor() {
      instances.push(this)
    }
    postMessage(msg: unknown) {
      posted.push(msg)
    }
    close() {}
  }
  const emitAll = (data: unknown) => {
    for (const ch of instances) ch.onmessage?.({ data } as MessageEvent)
  }
  vi.stubGlobal('BroadcastChannel', Channel)
  try {
    localStorage.clear()
    sessionStorage.clear()
    setActivePinia(createPinia())
    const { useTelegramAuthStore } = await import('../telegramAuthStore')
    const store = useTelegramAuthStore()

    await store.verifyWeb2FA('123456')
    expect(store.isWeb2FAUnlocked).toBe(true)
    expect(localStorage.length).toBe(0)
    expect(sessionStorage.length).toBe(0)
    expect(posted).toEqual([{ type: '2FA_UNLOCKED' }])

    emitAll({ type: 'AUTH_CLEARED' })
    expect(store.isWeb2FAUnlocked).toBe(false)

    emitAll({ type: '2FA_UNLOCKED' })
    expect(store.isWeb2FAUnlocked).toBe(true)
  } finally {
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
    localStorage.clear()
    sessionStorage.clear()
  }
})
