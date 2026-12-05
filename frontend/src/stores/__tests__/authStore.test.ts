import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createPinia, setActivePinia } from 'pinia'
import { useAuthStore } from '@/stores/authStore'
import { useTelegramAuthStore } from '@/stores/telegramAuthStore'
import { authApi, telegramAuthApi } from '@/api'

vi.mock('@/api', () => ({
  authApi: {
    getStatus: vi.fn(),
    prepareBrowserSession: vi.fn(),
    createBrowserSession: vi.fn(),
    logoutBrowserSession: vi.fn(),
    verify: vi.fn(),
  },
  telegramAuthApi: {
    getStatus: vi.fn(),
    verifyWeb2FA: vi.fn(),
  },
}))

vi.mock('@/utils/discreteApi', () => ({
  message: {
    success: vi.fn(),
    error: vi.fn(),
    info: vi.fn(),
    warning: vi.fn(),
  },
}))

describe('authStore Unit Tests', () => {
  beforeEach(() => {
    localStorage.clear()
    sessionStorage.clear()
    setActivePinia(createPinia())
    vi.clearAllMocks()
    vi.mocked(authApi.prepareBrowserSession).mockResolvedValue({ data: { revision: 'prepared' } } as never)
  })

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('scrubs legacy Web Storage credentials on startup and never writes credentials on login', async () => {
    localStorage.setItem('tg_hub_api_key_remember', JSON.stringify({ key: 'legacy-key', expires: Date.now() + 60_000 }))
    sessionStorage.setItem('tg_hub_api_key_session', 'legacy-session-key')
    localStorage.setItem('tg_hub_2fa_unlocked', JSON.stringify({ unlocked: true, token: 'legacy-jwt' }))

    const auth = useAuthStore()
    expect(localStorage.getItem('tg_hub_api_key_remember')).toBeNull()
    expect(sessionStorage.getItem('tg_hub_api_key_session')).toBeNull()
    expect(localStorage.getItem('tg_hub_2fa_unlocked')).toBeNull()

    vi.mocked(authApi.createBrowserSession).mockResolvedValueOnce({ status: 200 } as never)
    vi.mocked(authApi.getStatus).mockResolvedValueOnce({
      data: {
        restricted: false,
        auth_required: true,
        browser_key_verified: true,
        browser_2fa_verified: false,
        browser_session_revision: 'rev-1',
      },
    } as never)

    expect(await auth.submitAuthKey('secret-api-key', true)).toBe(true)
    expect(auth.isKeyVerified).toBe(true)
    expect(auth.sessionRevision).toBe('rev-1')
    expect(localStorage.length).toBe(0)
    expect(sessionStorage.length).toBe(0)
  })

  it('discards stale open-mode checkAuthStatus responses when enterRestrictedMode occurs', async () => {
    const tgAuth = useTelegramAuthStore()
    const auth = useAuthStore()

    let resolveStatus!: (val: unknown) => void
    vi.mocked(authApi.getStatus).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveStatus = resolve
        }) as never,
    )

    const pending = auth.checkAuthStatus()
    tgAuth.enterRestrictedMode()
    auth.isAuthRequired = true

    resolveStatus({ data: { restricted: false, auth_required: false } })
    const result = await pending

    expect(result).toBe(false)
    expect(auth.isAuthRequired).toBe(true)
    expect(tgAuth.admissionPhase).toBe('restricted')
  })

  it('syncs HttpOnly browser session state from /api/auth/status on refresh', async () => {
    const tgAuth = useTelegramAuthStore()
    const auth = useAuthStore()

    vi.mocked(authApi.getStatus).mockResolvedValueOnce({
      data: {
        restricted: false,
        auth_required: true,
        browser_key_verified: true,
        browser_2fa_verified: true,
        browser_session_revision: 'rev-refresh',
      },
    } as never)

    expect(await auth.checkAuthStatus()).toBe(true)
    expect(auth.isKeyVerified).toBe(true)
    expect(auth.sessionRevision).toBe('rev-refresh')
    expect(tgAuth.isWeb2FAUnlocked).toBe(true)
    expect(auth.isModalVisible).toBe(false)
  })

  it('does not count transport or 5xx errors as invalid key attempts', async () => {
    const auth = useAuthStore()
    vi.mocked(authApi.createBrowserSession).mockRejectedValue(new Error('Network Error'))

    expect(await auth.submitAuthKey('candidate-key')).toBe(false)
    expect(await auth.submitAuthKey('candidate-key')).toBe(false)
    expect(await auth.submitAuthKey('candidate-key')).toBe(false)
    expect(auth.failedAttempts).toBe(0)
    expect(auth.isLocked).toBe(false)

    vi.mocked(authApi.createBrowserSession).mockRejectedValueOnce({ response: { status: 401 } })
    expect(await auth.submitAuthKey('wrong-key')).toBe(false)
    expect(auth.failedAttempts).toBe(1)
  })

  it('discards stale checkAuthStatus response after submitAuthKey succeeds', async () => {
    const auth = useAuthStore()
    let resolveOldStatus!: (val: unknown) => void
    vi.mocked(authApi.getStatus)
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveOldStatus = resolve
          }) as never,
      )
      .mockResolvedValueOnce({
        data: {
          restricted: false,
          auth_required: true,
          browser_key_verified: true,
          browser_2fa_verified: false,
          browser_session_revision: 'rev-new',
        },
      } as never)
    vi.mocked(authApi.createBrowserSession).mockResolvedValueOnce({ status: 200 } as never)

    const pendingCheck = auth.checkAuthStatus()
    expect(await auth.submitAuthKey('new-key')).toBe(true)
    expect(auth.isKeyVerified).toBe(true)
    expect(auth.isModalVisible).toBe(false)

    resolveOldStatus({
      data: { restricted: false, auth_required: true, browser_key_verified: false },
    })
    expect(await pendingCheck).toBe(false)
    expect(auth.isKeyVerified).toBe(true)
    expect(auth.isModalVisible).toBe(false)
  })

  it('revokes server browser session and discards stale checkAuthStatus after clearAuthKey', async () => {
    const auth = useAuthStore()
    let resolveOldStatus!: (val: unknown) => void
    vi.mocked(authApi.getStatus).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveOldStatus = resolve
        }) as never,
    )
    vi.mocked(authApi.logoutBrowserSession).mockResolvedValueOnce({ status: 200 } as never)

    const pendingCheck = auth.checkAuthStatus()
    await auth.clearAuthKey()
    expect(authApi.logoutBrowserSession).toHaveBeenCalledTimes(1)
    expect(auth.isKeyVerified).toBe(false)
    expect(auth.sessionRevision).toBe('')
    expect(auth.isModalVisible).toBe(true)

    resolveOldStatus({
      data: { restricted: false, auth_required: true, browser_key_verified: true, browser_session_revision: 'old' },
    })
    expect(await pendingCheck).toBe(false)
    expect(auth.isKeyVerified).toBe(false)
    expect(auth.isModalVisible).toBe(true)
  })

  it('discards a late confirmation and revokes only its confirmed revision', async () => {
    const auth = useAuthStore()
    let resolveLogin!: (val: unknown) => void
    vi.mocked(authApi.createBrowserSession).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveLogin = resolve
        }) as never,
    )
    vi.mocked(authApi.logoutBrowserSession).mockResolvedValue({ status: 200 } as never)

    const pendingLogin = auth.submitAuthKey('valid-key', false)
    await vi.waitFor(() => expect(authApi.createBrowserSession).toHaveBeenCalledWith('valid-key', false, 'prepared'))
    await auth.clearAuthKey()
    expect(authApi.logoutBrowserSession).toHaveBeenCalledTimes(1)
    expect(authApi.logoutBrowserSession).toHaveBeenLastCalledWith()

    resolveLogin({ status: 200, data: { status: 'ok', revision: 'late-confirmed' } })
    expect(await pendingLogin).toBe(false)
    expect(auth.isKeyVerified).toBe(false)
    expect(authApi.logoutBrowserSession).toHaveBeenCalledTimes(2)
    expect(authApi.logoutBrowserSession).toHaveBeenLastCalledWith('late-confirmed')
  })

  it('does not claim logout succeeded when server logout fails and re-syncs auth status', async () => {
    const auth = useAuthStore()
    auth.isAuthRequired = true
    auth.isKeyVerified = true
    auth.sessionRevision = 'rev-live'

    vi.mocked(authApi.logoutBrowserSession).mockRejectedValueOnce(new Error('Network Error'))
    vi.mocked(authApi.getStatus).mockResolvedValueOnce({
      data: {
        restricted: false,
        auth_required: true,
        browser_key_verified: true,
        browser_2fa_verified: false,
        browser_session_revision: 'rev-live',
      },
    } as never)

    await auth.clearAuthKey()
    expect(auth.isKeyVerified).toBe(true)
    expect(auth.sessionRevision).toBe('rev-live')
    expect(auth.isModalVisible).toBe(false)
  })

  it('posts BroadcastChannel events on the listening instance so same-tab clearAuthKey keeps its modal message', async () => {
    const instances: MockChannel[] = []
    class MockChannel {
      onmessage: ((event: MessageEvent) => void) | null = null
      constructor() {
        instances.push(this)
      }
      postMessage(data: unknown) {
        for (const ch of instances) {
          if (ch !== this) ch.onmessage?.({ data } as MessageEvent)
        }
      }
      close() {}
    }
    vi.stubGlobal('BroadcastChannel', MockChannel)
    try {
      setActivePinia(createPinia())
      const auth = useAuthStore()
      auth.isAuthRequired = true
      vi.mocked(authApi.logoutBrowserSession).mockResolvedValueOnce({ status: 200 } as never)

      await auth.clearAuthKey()
      expect(auth.modalMessage).toBe('已清除当前会话，请输入新 API Key')
    } finally {
      vi.unstubAllGlobals()
    }
  })

  it('discards checkAuthStatus started while logout DELETE is still in flight', async () => {
    const auth = useAuthStore()
    auth.isAuthRequired = true
    auth.isKeyVerified = true
    auth.sessionRevision = 'rev-before-logout'

    let resolveLogout!: (val: unknown) => void
    let resolveMidStatus!: (val: unknown) => void
    vi.mocked(authApi.logoutBrowserSession).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveLogout = resolve
        }) as never,
    )
    vi.mocked(authApi.getStatus).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveMidStatus = resolve
        }) as never,
    )

    const pendingLogout = auth.clearAuthKey()
    // 模拟 DELETE 进行期间触发的并发 checkAuthStatus()
    const pendingMidStatus = auth.checkAuthStatus()

    resolveLogout({ status: 200 })
    await pendingLogout
    expect(auth.isKeyVerified).toBe(false)

    resolveMidStatus({
      data: {
        restricted: false,
        auth_required: true,
        browser_key_verified: true,
        browser_2fa_verified: false,
        browser_session_revision: 'rev-stale',
      },
    })
    expect(await pendingMidStatus).toBe(false)
    expect(auth.isKeyVerified).toBe(false)
    expect(auth.sessionRevision).toBe('')
  })

  it('never confirms a prepared login after logout invalidates it', async () => {
    const auth = useAuthStore()
    let resolvePreparation!: (value: unknown) => void
    vi.mocked(authApi.prepareBrowserSession).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolvePreparation = resolve
        }) as never,
    )
    vi.mocked(authApi.logoutBrowserSession).mockResolvedValue({ status: 200 } as never)
    const pending = auth.submitAuthKey('valid-key')
    await auth.clearAuthKey()
    resolvePreparation({ data: { revision: 'late' } })
    expect(await pending).toBe(false)
    expect(authApi.createBrowserSession).not.toHaveBeenCalled()
    expect(authApi.logoutBrowserSession).toHaveBeenLastCalledWith('late')
    expect(auth.isKeyVerified).toBe(false)
  })

  it('does not let a stale checkAuthStatus response clear a newer 2FA unlock', async () => {
    const auth = useAuthStore()
    const tgAuth = useTelegramAuthStore()
    let resolveStaleStatus!: (value: unknown) => void
    vi.mocked(authApi.getStatus).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveStaleStatus = resolve
        }) as never,
    )

    const pendingCheck = auth.checkAuthStatus()
    // Newer 2FA unlock completes while checkAuthStatus is still in flight
    vi.mocked(telegramAuthApi.verifyWeb2FA).mockResolvedValueOnce({ data: { status: 'ok' } } as never)
    expect(await tgAuth.verifyWeb2FA('123456')).toBe(true)
    expect(tgAuth.isWeb2FAUnlocked).toBe(true)

    resolveStaleStatus({
      data: {
        restricted: false,
        auth_required: true,
        browser_key_verified: true,
        browser_2fa_verified: false,
        browser_session_revision: 'rev-1',
      },
    })
    expect(await pendingCheck).toBe(true)
    expect(tgAuth.isWeb2FAUnlocked).toBe(true)
  })
})
