import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import { authApi } from '@/api'
import { message } from '@/utils/discreteApi'
import { useTelegramAuthStore } from './telegramAuthStore'

const AUTH_CHANNEL_NAME = 'tg_hub_auth_channel'

function scrubLegacyCredentialStorage(): void {
  try {
    if (typeof localStorage !== 'undefined') {
      localStorage.removeItem('tg_hub_api_key_remember')
      localStorage.removeItem('tg_hub_2fa_unlocked')
    }
    if (typeof sessionStorage !== 'undefined') {
      sessionStorage.removeItem('tg_hub_api_key_session')
    }
  } catch {
    // 存储不可用时忽略
  }
}

export const useAuthStore = defineStore('auth', () => {
  // 升级清理: 启动时立即擦除旧版落在 Web Storage 中的可复用凭据
  scrubLegacyCredentialStorage()

  const isKeyVerified = ref<boolean>(false)
  const sessionRevision = ref<string>('')
  const isAuthRequired = ref<boolean>(false)
  const isAuthChecked = ref<boolean>(false)
  const isModalVisible = ref<boolean>(false)
  const modalMessage = ref<string>('')
  const rememberMe = ref<boolean>(false)

  // 防暴力破解状态
  const failedAttempts = ref<number>(0)
  const lockCountdown = ref<number>(0)
  let timerId: ReturnType<typeof setInterval> | null = null
  let credentialGeneration = 0
  let loginPending = false
  let logoutPending = false

  const isLocked = computed<boolean>(() => lockCountdown.value > 0)

  // 跨标签页仅同步非凭据状态变化，绝不广播任何密钥或 JWT
  let authChannel: BroadcastChannel | null = null
  if (typeof window !== 'undefined' && 'BroadcastChannel' in window) {
    try {
      authChannel = new BroadcastChannel(AUTH_CHANNEL_NAME)
      authChannel.onmessage = (event: MessageEvent) => {
        if (event.data?.type === 'AUTH_CLEARED') {
          credentialGeneration += 1
          isKeyVerified.value = false
          sessionRevision.value = ''
          rememberMe.value = false
          if (isAuthRequired.value) {
            openAuthModal('会话已在其他标签页登出，请重新验证')
          }
        } else if (event.data?.type === 'SESSION_UPDATED') {
          void checkAuthStatus()
        }
      }
    } catch {
      authChannel = null
      // BroadcastChannel 不可用时降级
    }
  }

  function broadcastAuthEvent(type: 'AUTH_CLEARED' | 'SESSION_UPDATED'): void {
    if (authChannel) {
      try {
        authChannel.postMessage({ type })
      } catch (err) {
        console.debug('BroadcastChannel 广播异常降级:', err)
      }
    }
  }

  function startLockdown(): void {
    lockCountdown.value = 30
    message.error('连续 3 次密码验证失败，已触发防爆破锁定 30 秒！')
    if (timerId) clearInterval(timerId)
    timerId = setInterval(() => {
      lockCountdown.value--
      if (lockCountdown.value <= 0) {
        if (timerId) clearInterval(timerId)
        timerId = null
        failedAttempts.value = 0
      }
    }, 1000)
  }

  async function checkAuthStatus(): Promise<boolean> {
    const tgAuthStore = useTelegramAuthStore()
    const read = tgAuthStore.captureAdmissionRead()
    const credGen = credentialGeneration
    const unlockGen = tgAuthStore.twoFAUnlockGeneration
    try {
      const res = await authApi.getStatus()
      if (!tgAuthStore.isAdmissionReadCurrent(read) || credGen !== credentialGeneration) return false
      tgAuthStore.syncAdmissionStatus(res.data, read)
      isAuthRequired.value = Boolean(res.data?.auth_required)

      if (res.data?.restricted) {
        isKeyVerified.value = false
        sessionRevision.value = ''
        if (tgAuthStore.twoFAUnlockGeneration === unlockGen) {
          tgAuthStore.syncBrowser2FAStatus(false)
        }
        isModalVisible.value = false
        isAuthChecked.value = false
        return false
      }

      if (!isAuthRequired.value) {
        isKeyVerified.value = false
        sessionRevision.value = ''
        isModalVisible.value = false
        isAuthChecked.value = true
        return true
      }

      isAuthChecked.value = true
      if (res.data?.browser_key_verified) {
        isKeyVerified.value = true
        sessionRevision.value = res.data.browser_session_revision || ''
        if (tgAuthStore.twoFAUnlockGeneration === unlockGen) {
          tgAuthStore.syncBrowser2FAStatus(Boolean(res.data.browser_2fa_verified))
        }
        isModalVisible.value = false
        return true
      }
      isKeyVerified.value = false
      sessionRevision.value = ''
      if (tgAuthStore.twoFAUnlockGeneration === unlockGen) {
        tgAuthStore.syncBrowser2FAStatus(false)
      }
      openAuthModal('服务已开启身份验证，请输入 API Key 进入控制台')
      return false
    } catch (err) {
      if (!tgAuthStore.isAdmissionReadCurrent(read) || credGen !== credentialGeneration) return false
      console.error('检查鉴权状态失败:', err)
      isAuthChecked.value = true
      return false
    }
  }

  async function submitAuthKey(key: string, remember: boolean = false): Promise<boolean> {
    if (isLocked.value || loginPending || logoutPending) return false
    const cleanKey = key.trim()
    if (!cleanKey) {
      message.warning('请输入有效的访问口令 (API Key)')
      return false
    }

    const startGen = credentialGeneration
    loginPending = true
    try {
      const prepared = await authApi.prepareBrowserSession(cleanKey)
      if (startGen !== credentialGeneration) {
        if (prepared.data?.revision) {
          await authApi.logoutBrowserSession(prepared.data.revision).catch(() => {})
        }
        return false
      }
      if (!prepared.data?.revision) return false
      const res = await authApi.createBrowserSession(cleanKey, remember, prepared.data.revision)
      if (res.status === 200) {
        // Cancel only the specific confirmed revision if logout/re-login occurred in flight.
        if (startGen !== credentialGeneration) {
          if (res.data?.revision) {
            await authApi.logoutBrowserSession(res.data.revision).catch(() => {})
          }
          return false
        }
        credentialGeneration += 1
        const loginGen = credentialGeneration
        isKeyVerified.value = true
        rememberMe.value = remember
        failedAttempts.value = 0
        isModalVisible.value = false
        scrubLegacyCredentialStorage()
        // 拉取非凭据会话版本以驱动下游 watcher 与跨标签页同步
        try {
          const statusRes = await authApi.getStatus()
          if (loginGen !== credentialGeneration) return false
          sessionRevision.value = statusRes.data?.browser_session_revision || String(credentialGeneration)
          useTelegramAuthStore().syncBrowser2FAStatus(Boolean(statusRes.data?.browser_2fa_verified))
        } catch {
          if (loginGen !== credentialGeneration) return false
          sessionRevision.value = String(credentialGeneration)
        }
        broadcastAuthEvent('SESSION_UPDATED')
        message.success('API Key 身份验证成功！')
        return true
      }
      return false
    } catch (err: unknown) {
      if (startGen !== credentialGeneration) return false
      const status = (err as { response?: { status?: number } } | null)?.response?.status
      if (status === 401 || status === 403) {
        failedAttempts.value++
        if (failedAttempts.value >= 3) {
          startLockdown()
        } else {
          message.error(`API Key 验证失败 (${failedAttempts.value}/3)`)
        }
      } else {
        message.error('无法连接鉴权服务，请检查网络或服务状态后重试')
      }
      return false
    } finally {
      loginPending = false
    }
  }

  async function clearAuthKey(): Promise<void> {
    if (logoutPending) return
    logoutPending = true
    credentialGeneration += 1
    try {
      await authApi.logoutBrowserSession()
    } catch {
      message.error('清除当前会话失败，请检查网络连接后重试')
      await checkAuthStatus()
      return
    } finally {
      logoutPending = false
    }
    // 再次递增代数，作废在登出 DELETE 进行期间发起的并发 checkAuthStatus()
    credentialGeneration += 1
    isKeyVerified.value = false
    sessionRevision.value = ''
    rememberMe.value = false
    scrubLegacyCredentialStorage()
    useTelegramAuthStore().clear2FAStorage()
    broadcastAuthEvent('AUTH_CLEARED')
    openAuthModal('已清除当前会话，请输入新 API Key')
  }

  function openAuthModal(msg: string = ''): void {
    modalMessage.value = msg
    isModalVisible.value = true
  }

  function handle401Error(): void {
    isKeyVerified.value = false
    sessionRevision.value = ''
    if (isModalVisible.value) return // 已有弹窗打开则不再叠加
    if (isAuthRequired.value) {
      openAuthModal('访问口令失效或未经授权，请重新输入')
      message.error('401 未授权访问：请检查 API Key 凭证')
    }
  }

  function getCredentialGeneration(): number {
    return credentialGeneration
  }

  return {
    isKeyVerified,
    sessionRevision,
    isAuthRequired,
    isAuthChecked,
    isModalVisible,
    modalMessage,
    rememberMe,
    failedAttempts,
    lockCountdown,
    isLocked,
    checkAuthStatus,
    submitAuthKey,
    clearAuthKey,
    openAuthModal,
    handle401Error,
    getCredentialGeneration,
  }
})
