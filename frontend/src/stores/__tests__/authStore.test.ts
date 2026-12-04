import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createPinia, setActivePinia } from 'pinia'
import { useAuthStore } from '@/stores/authStore'
import { useTelegramAuthStore } from '@/stores/telegramAuthStore'
import { authApi } from '@/api'

vi.mock('@/api', () => ({
  authApi: {
    getStatus: vi.fn(),
    createBrowserSession: vi.fn(),
    logoutBrowserSession: vi.fn(),
    verify: vi.fn(),
  },
  telegramAuthApi: {
    getStatus: vi.fn(),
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
})
