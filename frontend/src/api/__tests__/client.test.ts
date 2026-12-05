import { AxiosError } from 'axios'
import { createPinia, setActivePinia } from 'pinia'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { authApi } from '@/api'
import { client } from '@/api/client'
import { useAuthStore } from '@/stores/authStore'
import { useTelegramAuthStore } from '@/stores/telegramAuthStore'

vi.mock('@/utils/discreteApi', () => ({
  message: { error: vi.fn(), success: vi.fn(), warning: vi.fn() },
}))

describe('API Key prompt for Telegram login requests', () => {
  beforeEach(() => {
    localStorage.clear()
    setActivePinia(createPinia())
  })

  it.each([
    ['/api/telegram/native/send-code', undefined, true],
    ['/api/telegram/qr/start', undefined, true],
    ['/api/telegram/challenge/cancel', undefined, true],
    ['/api/telegram/qr/start', 'bootstrap_unauthorized', false],
    ['/api/telegram/native/verify-code', 'invalid_code', false],
    ['/api/telegram/bootstrap/auth', 'bootstrap_token_invalid', false],
  ] as const)('handles 401 for %s (%s)', async (url, errorCode, shouldPrompt) => {
    const handle401 = vi.spyOn(useAuthStore(), 'handle401Error').mockImplementation(() => {})
    const response = client.instance.post(
      url,
      {},
      {
        adapter: async (config) => {
          throw new AxiosError('Unauthorized', 'ERR_BAD_REQUEST', config, undefined, {
            config,
            data: { detail: 'Unauthorized', error_code: errorCode },
            headers: {},
            status: 401,
            statusText: 'Unauthorized',
          })
        },
      },
    )
    await expect(response).rejects.toMatchObject({ response: { status: 401 } })
    expect(handle401).toHaveBeenCalledTimes(shouldPrompt ? 1 : 0)
  })
})

describe('API Key verification 401 handling', () => {
  beforeEach(() => {
    localStorage.clear()
    sessionStorage.clear()
    setActivePinia(createPinia())
  })

  it.each([
    { isLoginProbe: false, replacement: undefined, shouldPrompt: true },
    { isLoginProbe: true, replacement: undefined, shouldPrompt: false },
    { isLoginProbe: false, replacement: 'new-key', shouldPrompt: false },
  ])(
    'handles a 401 when isLoginProbe=$isLoginProbe and replacement=$replacement',
    async ({ isLoginProbe, replacement, shouldPrompt }) => {
      const auth = useAuthStore()
      const handle401 = vi.spyOn(auth, 'handle401Error')
      const oldRequest = Promise.withResolvers<void>()
      const response = Promise.withResolvers<void>()
      const adapter = client.getConfig().adapter
      let firstRequest = true
      client.setConfig({
        adapter: async (config) => {
          expect(config.headers['X-Console-Request']).toBe('1')
          if (firstRequest) {
            firstRequest = false
            oldRequest.resolve()
            await response.promise
            throw new AxiosError('Unauthorized', 'ERR_BAD_REQUEST', config, undefined, {
              config,
              data: { detail: 'Unauthorized' },
              headers: {},
              status: 401,
              statusText: 'Unauthorized',
            })
          }
          return { config, data: { revision: 'prepared' }, headers: {}, status: 200, statusText: 'OK' }
        },
      })

      try {
        const verification = isLoginProbe ? authApi.prepareBrowserSession('candidate-key') : authApi.verify('saved-key')
        await Promise.race([oldRequest.promise, verification])
        if (replacement) {
          expect(await auth.submitAuthKey(replacement)).toBe(true)
        }
        response.resolve()
        await expect(verification).rejects.toMatchObject({ response: { status: 401 } })
        expect(handle401).toHaveBeenCalledTimes(shouldPrompt ? 1 : 0)
        if (replacement) expect(auth.isKeyVerified).toBe(true)
      } finally {
        client.setConfig({ adapter })
        sessionStorage.clear()
        handle401.mockRestore()
      }
    },
  )
})

describe('2FA 403 stale generation guard', () => {
  beforeEach(() => {
    localStorage.clear()
    sessionStorage.clear()
    setActivePinia(createPinia())
  })

  it.each([
    { transition: 'new unlock', expectsUnlock: true },
    { transition: 'local clear', expectsUnlock: false },
    { transition: 'locked status', expectsUnlock: false },
  ])('handles a delayed 403 after $transition', async ({ transition, expectsUnlock }) => {
    const tgAuth = useTelegramAuthStore()
    if (!expectsUnlock) tgAuth.syncBrowser2FAStatus(true)
    const requestStarted = Promise.withResolvers<void>()
    const finishStale403 = Promise.withResolvers<void>()

    const staleRequest = client.instance.get('/api/tasks', {
      adapter: async (config) => {
        requestStarted.resolve()
        await finishStale403.promise
        throw new AxiosError('Forbidden', 'ERR_BAD_REQUEST', config, undefined, {
          config,
          data: { detail: '2FA session expired' },
          headers: {},
          status: 403,
          statusText: 'Forbidden',
        })
      },
    })

    await requestStarted.promise
    if (transition === 'local clear') tgAuth.clear2FAStorage()
    else tgAuth.syncBrowser2FAStatus(expectsUnlock)

    finishStale403.resolve()
    await expect(staleRequest).rejects.toMatchObject({ response: { status: 403 } })
    expect(tgAuth.isWeb2FAUnlocked).toBe(expectsUnlock)
    expect(tgAuth.isModalVisible).toBe(!expectsUnlock)
  })
})
