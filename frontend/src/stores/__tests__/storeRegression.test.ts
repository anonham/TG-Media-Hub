import { beforeEach, describe, expect, it, vi } from 'vitest'
import { createPinia, setActivePinia } from 'pinia'
import { useThemeStore } from '@/stores/themeStore'
import { useTelegramAuthStore } from '@/stores/telegramAuthStore'
import { usePikpakStore } from '@/stores/pikpakStore'
import { useStorageStore } from '@/stores/storageStore'
import { useAccountStore } from '@/stores/accountStore'
import { useAuthStore } from '@/stores/authStore'
import { errDetail, isAuthError } from '@/utils/errors'
import { accountsApi, authApi, botsApi, pikpakApi, storageApi, telegramAuthApi } from '@/api'

vi.mock('@/api', () => ({
  authApi: {
    getStatus: vi.fn(),
    verify: vi.fn(),
  },
  telegramAuthApi: {
    getStatus: vi.fn(),
    sendWeb2FA: vi.fn(),
    verifyWeb2FA: vi.fn(),
    nativeSendCode: vi.fn(),
    nativeVerifyCode: vi.fn(),
  },
  pikpakApi: {
    authStatus: vi.fn(),
    fileList: vi.fn(),
    inspect: vi.fn(),
    publish: vi.fn(),
  },
  storageApi: {
    getOverview: vi.fn(),
    getMetrics: vi.fn(),
    getBreakpoints: vi.fn(),
    getFiles: vi.fn(),
    scan: vi.fn(),
  },
  accountsApi: {
    list: vi.fn(),
  },
  botsApi: {
    list: vi.fn(),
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

describe('Store core regressions', () => {
  beforeEach(() => {
    localStorage.clear()
    sessionStorage.clear()
    setActivePinia(createPinia())
    vi.clearAllMocks()
  })

  it('themeStore supports both "system" and legacy "auto" for system theme following', () => {
    const themeStore = useThemeStore()
    themeStore.setThemeMode('dark')
    expect(themeStore.isDark).toBe(true)

    themeStore.setThemeMode('light')
    expect(themeStore.isDark).toBe(false)

    // SettingsView passes 'system', which must follow systemPrefersDark (false in jsdom default)
    themeStore.setThemeMode('dark')
    themeStore.setThemeMode('system')
    expect(themeStore.themeMode).toBe('system')
    expect(themeStore.isDark).toBe(false)
  })

  it('telegramAuthStore unlocks 2FA without writing credentials to Web Storage and clears on 403', async () => {
    const tgAuth = useTelegramAuthStore()
    vi.mocked(telegramAuthApi.verifyWeb2FA).mockResolvedValueOnce({
      data: { status: 'ok' },
    } as never)

    await tgAuth.verifyWeb2FA('123456')
    expect(tgAuth.isWeb2FAUnlocked).toBe(true)
    expect(localStorage.getItem('tg_hub_2fa_unlocked')).toBeNull()

    tgAuth.handle403Error('2FA 会话已失效')
    expect(tgAuth.isWeb2FAUnlocked).toBe(false)
    expect(tgAuth.isModalVisible).toBe(true)
  })

  it('pikpakStore derives selectedFiles reactively from selectionView on toggleDir and exclusion', async () => {
    vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({
      data: {
        items: [
          { file_id: 'f1', name: 'ep01.mp4', is_dir: false, size_bytes: 1024, parent_id: 'dir1' },
          { file_id: 'f2', name: 'ep02.mp4', is_dir: false, size_bytes: 2048, parent_id: 'dir1' },
        ],
        next_page_token: null,
      },
    } as never)

    const pikpak = usePikpakStore()
    await pikpak.toggleDir({ file_id: 'dir1', name: 'Season 1', is_dir: true, size_bytes: 0 })

    expect(pikpak.selectedFiles.size).toBe(2)
    expect(pikpak.selectedTotalBytes).toBe(3072)
    expect(pikpak.isSelected('f1')).toBe(true)

    // Exclude one file inside the selected directory
    pikpak.toggleFile({ file_id: 'f1', name: 'ep01.mp4', is_dir: false, size_bytes: 1024, parent_id: 'dir1' })
    expect(pikpak.selectedFiles.size).toBe(1)
    expect(pikpak.isSelected('f1')).toBe(false)
    expect(pikpak.selectedTotalBytes).toBe(2048)
  })

  it('errDetail formats FastAPI 422 array validation details cleanly', () => {
    const axios422 = {
      response: {
        data: {
          detail: [
            { loc: ['body', 'target_channel'], msg: 'Field required', type: 'missing' },
            { loc: ['body', 'upload_concurrency'], msg: 'Input should be less than or equal to 16' },
          ],
        },
      },
    }
    expect(errDetail(axios422)).toBe(
      'target_channel: Field required; upload_concurrency: Input should be less than or equal to 16',
    )
  })

  it('isAuthError correctly identifies 401 and 403 2FA errors to suppress duplicate toasts', () => {
    expect(isAuthError({ response: { status: 401 } })).toBe(true)
    expect(
      isAuthError({ response: { status: 403, data: { detail: '2FA 会话无效或已过期，请重新完成 Web 2FA 验证' } } }),
    ).toBe(true)
    expect(isAuthError({ response: { status: 403, data: { detail: 'Forbidden: other permission issue' } } })).toBe(
      false,
    )
    expect(isAuthError({ response: { status: 500, data: { detail: 'Internal Server Error' } } })).toBe(false)
    expect(isAuthError(new Error('Network error'))).toBe(false)
    expect(isAuthError(null)).toBe(false)
  })

  it('isAuthError exempts pikpak third-party 401 (gateway does not take over that domain)', () => {
    // 镜像 client.ts isThirdPartyAuth: /api/pikpak/* 的 401 不拉起 AuthModal, 错误须留给业务层
    expect(isAuthError({ response: { status: 401 }, config: { url: '/api/pikpak/file/list' } })).toBe(false)
    // 401 走 core 域仍视为网关接管
    expect(isAuthError({ response: { status: 401 }, config: { url: '/api/accounts' } })).toBe(true)
    // 403 2FA 契约不受域豁免影响 (拦截器对任意域均承接)
    expect(
      isAuthError({
        response: { status: 403, data: { detail: '2FA 会话无效或已过期，请重新完成 Web 2FA 验证' } },
        config: { url: '/api/pikpak/drive/list' },
      }),
    ).toBe(true)
  })

  it('storageStore.triggerScan clears superseded loadingOverview and reloads overview if superseded mid-scan', async () => {
    const storage = useStorageStore()
    let resolveInitialOverview!: (val: unknown) => void
    let resolveScan!: (val: unknown) => void
    let resolveMidScanOverview!: (val: unknown) => void

    vi.mocked(storageApi.getOverview)
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveInitialOverview = resolve
          }) as never,
      )
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveMidScanOverview = resolve
          }) as never,
      )
      .mockResolvedValueOnce({
        data: { disk_free_bytes: 999 },
      } as never)
    vi.mocked(storageApi.scan).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveScan = resolve
        }) as never,
    )
    vi.mocked(storageApi.getMetrics).mockResolvedValue({ data: {} } as never)
    vi.mocked(storageApi.getBreakpoints).mockResolvedValue({ data: [] } as never)
    vi.mocked(storageApi.getFiles).mockResolvedValue({ data: { files: [], total: 0 } } as never)

    // 1. Start initial loadOverview, then supersede it with triggerScan
    const pOverview1 = storage.loadOverview()
    expect(storage.loadingOverview).toBe(true)

    const pScan = storage.triggerScan()
    // 2. While scan is running, another loadOverview starts and reads stale pre-scan data
    const pOverview2 = storage.loadOverview()
    resolveMidScanOverview({ data: { disk_free_bytes: 100 } })
    await pOverview2
    expect(storage.overview.disk_free_bytes).toBe(100)

    // 3. Scan completes: because overviewSeq was superseded mid-scan, it reloads fresh post-scan overview
    resolveScan({ data: { disk_free_bytes: 500 } })
    await pScan
    resolveInitialOverview({ data: { disk_free_bytes: 50 } })
    await pOverview1

    expect(storage.loadingOverview).toBe(false)
    expect(storage.scanning).toBe(false)
    expect(storage.overview.disk_free_bytes).toBe(999)
    expect(storageApi.getOverview).toHaveBeenCalledTimes(3)
  })

  it('accountStore.loadAccounts and loadBots return boolean outcome and forward superseded bot refresh result', async () => {
    const accountStore = useAccountStore()
    vi.mocked(accountsApi.list).mockResolvedValueOnce({ data: [] } as never)
    expect(await accountStore.loadAccounts()).toBe(true)

    vi.mocked(accountsApi.list).mockRejectedValueOnce(new Error('accounts down'))
    expect(await accountStore.loadAccounts()).toBe(false)

    // Superseded loadBots awaits the newer request's failure instead of reporting stale success
    let resolveFirst!: (val: unknown) => void
    let rejectSecond!: (err: unknown) => void
    vi.mocked(botsApi.list)
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveFirst = resolve
          }) as never,
      )
      .mockImplementationOnce(
        () =>
          new Promise((_, reject) => {
            rejectSecond = reject
          }) as never,
      )

    const p1 = accountStore.loadBots()
    const p2 = accountStore.loadBots()
    resolveFirst({ data: [{ id: 1 }] })
    rejectSecond(new Error('bots down'))
    const [r1, r2] = await Promise.all([p1, p2])
    expect(r1).toBe(false)
    expect(r2).toBe(false)
  })

  it('stale checkAuthStatus returning browser_2fa_verified=true does not re-unlock UI after 2FA clear', async () => {
    const authStore = useAuthStore()
    const tgAuthStore = useTelegramAuthStore()
    tgAuthStore.syncBrowser2FAStatus(true)
    expect(tgAuthStore.isWeb2FAUnlocked).toBe(true)

    let resolveStatus!: (val: unknown) => void
    vi.mocked(authApi.getStatus).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveStatus = resolve
        }) as never,
    )

    const statusPromise = authStore.checkAuthStatus()
    // 403 / clear happens while checkAuthStatus is still in flight
    tgAuthStore.handle403Error('2FA expired')
    expect(tgAuthStore.isWeb2FAUnlocked).toBe(false)
    expect(tgAuthStore.isModalVisible).toBe(true)

    // Delayed status response with stale browser_2fa_verified=true arrives
    resolveStatus({
      data: {
        auth_required: true,
        browser_key_verified: true,
        browser_2fa_verified: true,
        browser_session_revision: 'rev-1',
      },
    })
    await statusPromise

    expect(tgAuthStore.isWeb2FAUnlocked).toBe(false)
    expect(tgAuthStore.isModalVisible).toBe(true)
  })
})
