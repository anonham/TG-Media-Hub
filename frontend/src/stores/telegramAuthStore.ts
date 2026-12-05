import { defineStore } from 'pinia'
import { computed, ref } from 'vue'
import type {
  AuthStatusResponse,
  NativeQrChallengeStartResponse,
  NativeQrStartRequest,
  NativeSendCodeResponse,
  NativeVerifyCodeResponse,
  QrChallengeStatusResponse,
  TelegramAuthStatusResponse,
  TelegramStartupStatus,
} from '@/api/gen'
import { authApi, telegramAuthApi } from '@/api'
import { message } from '@/utils/discreteApi'
import { errDetail } from '@/utils/errors'
import { useAuthStore } from './authStore'

const AUTH_CHANNEL_NAME = 'tg_hub_auth_channel'

export const useTelegramAuthStore = defineStore('telegramAuth', () => {
  const authStore = useAuthStore()

  // 升级清理: 擦除旧版落在 localStorage 中的 2FA 凭据
  try {
    if (typeof localStorage !== 'undefined') {
      localStorage.removeItem('tg_hub_2fa_unlocked')
    }
  } catch {
    // 忽略存储异常
  }

  // 状态 (2FA 凭据由服务端 HttpOnly 会话 Cookie 承载，前端仅维护内存布尔态)
  const authState = ref<string>('UNKNOWN') // UNKNOWN, UNAUTHENTICATED, AUTHENTICATED
  const isConnected = ref<boolean>(false)
  const isModalVisible = ref<boolean>(false)
  const isWeb2FAUnlocked = ref<boolean>(false)
  // 账号 Premium 档位 (来自 /api/telegram/status)
  const isPremium = ref<boolean>(false)
  const uploadLimitMb = ref<number>(2000) // 单文件限制: 普通号 2000 MiB (1.95 GiB)，Premium 号 4000 MiB (3.91 GiB)
  const startupDegraded = ref<boolean>(false)
  const startupStatus = ref<TelegramStartupStatus | null>(null)
  let statusRequestId = 0
  let admissionGeneration = 0
  let bootstrapGeneration = 0
  let nativeChallengeSeq = 0

  // 原生验证挑战状态 (不再存储 Telegram phone_code_hash)
  const activeChallengeId = ref<string>('')
  const currentPhone = ref<string>('')

  // 会话失效全局横幅 (WS system_event 或状态探测发现被登出时置位)
  const sessionInvalidMessage = ref<string>('')

  // 默认账号受限引导和公网 Key 锁定可同时成立。
  const admissionPhase = ref<'checking' | 'restricted' | 'locked' | 'admitted' | 'error'>('checking')
  const admissionError = ref<string>('')
  const consoleLocked = ref(false)
  const isRestricted = computed<boolean>(() => admissionPhase.value === 'restricted')
  const bindingMode = ref<string>('admitted')
  const bootstrapTokenConfigured = ref<boolean>(false)
  const bootstrapAuthorized = ref<boolean>(false)
  const defaultPhoneConfigured = ref<boolean>(false)
  const defaultPhoneValid = ref<boolean>(true)

  function captureAdmissionRead() {
    return { admissionGeneration, bootstrapGeneration }
  }

  function isAdmissionReadCurrent(read: ReturnType<typeof captureAdmissionRead>): boolean {
    return read.admissionGeneration === admissionGeneration
  }

  function syncAdmissionStatus(
    data: Partial<AuthStatusResponse & TelegramAuthStatusResponse> | null | undefined,
    read: ReturnType<typeof captureAdmissionRead>,
  ): void {
    if (!data || read.admissionGeneration !== admissionGeneration) return
    if (typeof data.bootstrap_token_configured === 'boolean') {
      bootstrapTokenConfigured.value = data.bootstrap_token_configured
    }
    if (read.bootstrapGeneration === bootstrapGeneration && typeof data.bootstrap_authorized === 'boolean') {
      bootstrapAuthorized.value = data.bootstrap_authorized
    }
    if (typeof data.default_phone_configured === 'boolean') {
      defaultPhoneConfigured.value = data.default_phone_configured
    }
    if (typeof data.default_phone_valid === 'boolean') {
      defaultPhoneValid.value = data.default_phone_valid
    }
    if (typeof data.binding_mode === 'string' && data.binding_mode) {
      bindingMode.value = data.binding_mode
    }
    if (typeof data.console_locked === 'boolean') {
      consoleLocked.value = data.console_locked
    }
    if (typeof data.restricted === 'boolean') {
      admissionPhase.value = data.restricted ? 'restricted' : consoleLocked.value ? 'locked' : 'admitted'
      admissionError.value = ''
    }
    if (data.restricted) startupStatus.value = null
  }

  function enterRestrictedMode(): void {
    statusRequestId += 1
    admissionGeneration += 1
    admissionPhase.value = 'restricted'
    admissionError.value = ''
    bootstrapAuthorized.value = false
    startupStatus.value = null
  }

  function enterLockedMode(): void {
    consoleLocked.value = true
    if (admissionPhase.value === 'restricted') return
    statusRequestId += 1
    admissionGeneration += 1
    admissionPhase.value = 'locked'
    admissionError.value = ''
    bootstrapAuthorized.value = false
    startupStatus.value = null
  }

  async function checkAdmission(): Promise<boolean> {
    const read = captureAdmissionRead()
    admissionPhase.value = 'checking'
    admissionError.value = ''
    try {
      const res = await authApi.getStatus()
      if (read.admissionGeneration !== admissionGeneration) return false
      const data = res.data
      if (typeof data?.restricted !== 'boolean') {
        throw new Error('服务端未返回默认账号准入状态')
      }
      authStore.isAuthRequired = data.auth_required
      consoleLocked.value = data.console_locked === true
      syncAdmissionStatus(data, read)
      return !data.restricted && !consoleLocked.value
    } catch (err: unknown) {
      if (read.admissionGeneration !== admissionGeneration) return false
      admissionPhase.value = 'error'
      admissionError.value = errDetail(err) || '无法获取服务准入状态，请检查后端服务连接'
      return false
    }
  }

  async function authenticateBootstrap(token: string): Promise<boolean> {
    const clean = token.trim()
    if (!clean) {
      throw new Error('请输入部署配置中的 TG_BOOTSTRAP_TOKEN')
    }
    await telegramAuthApi.bootstrapAuth(clean)
    bootstrapGeneration += 1
    bootstrapAuthorized.value = true
    await fetchStatus()
    return true
  }

  async function logoutBootstrap(): Promise<void> {
    try {
      await telegramAuthApi.bootstrapLogout()
    } finally {
      statusRequestId += 1
      bootstrapGeneration += 1
      nativeChallengeSeq += 1
      bootstrapAuthorized.value = false
      activeChallengeId.value = ''
    }
  }

  function reportSessionInvalid(msg: string = 'Telegram 账号会话已失效，请重新绑定账号'): void {
    sessionInvalidMessage.value = msg
    message.error(msg)
  }

  function dismissSessionInvalid(): void {
    sessionInvalidMessage.value = ''
  }

  function openRebindModal(): void {
    sessionInvalidMessage.value = ''
    isModalVisible.value = true
  }

  // 跨 Tab 广播监听 (绑定到当前活跃 store 实例；仅同步状态变更，绝不传递任何令牌或可复用凭据)
  const twoFAUnlockGeneration = ref<number>(0)
  let authChannel: BroadcastChannel | null = null

  if (typeof window !== 'undefined' && 'BroadcastChannel' in window) {
    try {
      authChannel = new BroadcastChannel(AUTH_CHANNEL_NAME)
      authChannel.onmessage = (event: MessageEvent) => {
        if (event.data?.type === '2FA_UNLOCKED') {
          twoFAUnlockGeneration.value += 1
          isWeb2FAUnlocked.value = true
          isModalVisible.value = false
          // 延迟到达的 2FA_UNLOCKED 可能晚于其他标签页的登出/清除；以服务端会话状态为准做一次对账
          if (authStore.isAuthRequired && authStore.isKeyVerified) {
            void authStore.checkAuthStatus()
          }
        } else if (event.data?.type === 'AUTH_CLEARED') {
          twoFAUnlockGeneration.value += 1
          isWeb2FAUnlocked.value = false
        } else if (event.data?.type === '2FA_CLEARED') {
          twoFAUnlockGeneration.value += 1
          isWeb2FAUnlocked.value = false
          // 延迟到达的 2FA_CLEARED 可能晚于其他标签页的新解锁；以服务端状态为准做一次对账
          if (authStore.isAuthRequired && authStore.isKeyVerified) {
            void authStore.checkAuthStatus()
          }
        }
      }
    } catch {
      authChannel = null
    }
  }

  function syncBrowser2FAStatus(unlocked: boolean): void {
    const changed = unlocked !== isWeb2FAUnlocked.value
    isWeb2FAUnlocked.value = unlocked
    if (changed) {
      twoFAUnlockGeneration.value += 1
    }
    if (unlocked) {
      isModalVisible.value = false
    }
  }

  function persist2FAUnlock(): void {
    twoFAUnlockGeneration.value += 1
    isWeb2FAUnlocked.value = true
    isModalVisible.value = false
    if (authChannel) {
      try {
        authChannel.postMessage({ type: '2FA_UNLOCKED' })
      } catch (err) {
        console.warn('BroadcastChannel 发送消息失败:', err)
      }
    }
  }

  function clear2FAStorage(): void {
    twoFAUnlockGeneration.value += 1
    isWeb2FAUnlocked.value = false
    try {
      if (typeof localStorage !== 'undefined') {
        localStorage.removeItem('tg_hub_2fa_unlocked')
      }
    } catch {
      // 忽略存储异常
    }
    if (authChannel) {
      try {
        authChannel.postMessage({ type: '2FA_CLEARED' })
      } catch (err) {
        console.warn('BroadcastChannel 发送消息失败:', err)
      }
    }
  }

  function handle403Error(
    msg: string = '2FA 会话已失效，请重新完成 Web 2FA 验证',
    requestTwoFAGeneration?: number,
  ): void {
    // 若该 403 对应的是旧 2FA 解锁代次的在途请求，忽略以免清空较新的已解锁会话
    if (
      isWeb2FAUnlocked.value &&
      requestTwoFAGeneration !== undefined &&
      requestTwoFAGeneration !== twoFAUnlockGeneration.value
    ) {
      return
    }
    // 守卫: 任一鉴权弹窗已打开则不再重复弹窗或刷屏
    if (isModalVisible.value || authStore.isModalVisible) return
    clear2FAStorage()
    isModalVisible.value = true
    message.warning(msg)
  }

  async function fetchStatus(probePremium = true, signal?: AbortSignal): Promise<boolean> {
    if (!isRestricted.value && !authStore.isKeyVerified && authStore.isAuthRequired) return false
    const requestId = ++statusRequestId
    const read = captureAdmissionRead()
    try {
      // API Key + 2FA 会话 token 由 client.ts 请求拦截器统一注入
      const res = await telegramAuthApi.getStatus(probePremium, signal)
      if (signal?.aborted || requestId !== statusRequestId) return false
      const data = res.data
      const prevState = authState.value
      const prevPhase = admissionPhase.value
      syncAdmissionStatus(data, read)
      // checking 阶段由 checkAdmission() 主导元数据同步（如 default_phone_configured），不得因 bootstrap 后的 fetchStatus 换代而丢弃
      if (data?.restricted === true && prevPhase !== 'restricted' && prevPhase !== 'checking') {
        admissionGeneration += 1
      }
      authState.value = data?.auth_state || 'UNKNOWN'
      isConnected.value = Boolean(data?.is_connected)
      // 账号在运行中被登出 (AUTHENTICATED → UNAUTHENTICATED): 触发全局横幅引导重绑
      if (prevState === 'AUTHENTICATED' && data?.auth_state === 'UNAUTHENTICATED' && !sessionInvalidMessage.value) {
        reportSessionInvalid('检测到 Telegram 登录状态已丢失，请重新绑定账号')
      }
      if (typeof data?.premium === 'boolean') {
        isPremium.value = data.premium
      }
      if (typeof data?.upload_limit_mb === 'number') {
        uploadLimitMb.value = data.upload_limit_mb
      }
      if (typeof data?.startup_degraded === 'boolean') {
        startupDegraded.value = data.startup_degraded
      }
      startupStatus.value = data?.startup ?? null
      return true
    } catch (err) {
      if (!signal?.aborted && requestId === statusRequestId) console.error('获取 Telegram 状态失败:', err)
      return false
    }
  }

  // ==== Web 2FA 逻辑 ====
  async function sendWeb2FA(): Promise<boolean> {
    try {
      const res = await telegramAuthApi.sendWeb2FA()
      message.success(res.data?.message || '动态验证码已发送至 Telegram')
      return true
    } catch (err: unknown) {
      message.error(errDetail(err) || '发送 Web 2FA 验证码失败')
      return false
    }
  }

  async function verifyWeb2FA(code: string): Promise<boolean> {
    const generation = authStore.getCredentialGeneration()
    try {
      await telegramAuthApi.verifyWeb2FA(code)
      if (generation !== authStore.getCredentialGeneration()) return false
      persist2FAUnlock()
      message.success('Web 2FA 验证成功，控制台已解锁！')
      return true
    } catch (err: unknown) {
      message.error(errDetail(err) || 'Web 2FA 验证失败')
      return false
    }
  }

  // ==== 原生初次登录 / 恢复挑战逻辑 ====
  async function nativeSendCode(phone: string | null = null): Promise<NativeSendCodeResponse | null> {
    const seq = ++nativeChallengeSeq
    try {
      const res = await telegramAuthApi.nativeSendCode(phone)
      if (seq !== nativeChallengeSeq) return null
      const data = (res.data || null) as NativeSendCodeResponse | null
      activeChallengeId.value = data?.challenge_id || ''
      currentPhone.value = phone || ''
      message.success(data?.message || 'Telegram 官方验证码已发送')
      return data
    } catch (err: unknown) {
      if (seq === nativeChallengeSeq) {
        message.error(errDetail(err) || '发送原生验证码失败')
      }
      throw err
    }
  }

  async function nativeResendCode(challengeId: string): Promise<NativeSendCodeResponse | null> {
    const seq = ++nativeChallengeSeq
    try {
      const res = await telegramAuthApi.nativeResendCode(challengeId)
      if (seq !== nativeChallengeSeq) return null
      const data = (res.data || null) as NativeSendCodeResponse | null
      if (data?.challenge_id) {
        activeChallengeId.value = data.challenge_id
      }
      message.success(data?.message || '验证码已重新下发')
      return data
    } catch (err: unknown) {
      if (seq === nativeChallengeSeq) {
        message.error(errDetail(err) || '重发验证码失败')
      }
      throw err
    }
  }

  async function applyNativeAuthenticated(data: { message?: string | null }): Promise<void> {
    nativeChallengeSeq += 1
    authState.value = 'AUTHENTICATED'
    sessionInvalidMessage.value = ''
    activeChallengeId.value = ''
    if (
      !isRestricted.value &&
      authStore.isAuthRequired &&
      (await authStore.checkAuthStatus()) &&
      isWeb2FAUnlocked.value
    ) {
      persist2FAUnlock()
    }
    message.success(data.message || '原生 Telegram 授权成功！')
  }

  async function nativeVerifyCode(
    code: string,
    password: string | null = null,
    challengeId: string | null = null,
  ): Promise<NativeVerifyCodeResponse | null> {
    const cid = challengeId || activeChallengeId.value
    const seq = nativeChallengeSeq
    try {
      const res = await telegramAuthApi.nativeVerifyCode({
        challenge_id: cid,
        code: code || null,
        password,
      })
      if (seq !== nativeChallengeSeq) return null
      const data = (res.data || null) as NativeVerifyCodeResponse | null
      if (data?.authenticated) {
        await applyNativeAuthenticated(data)
      }
      return data
    } catch (err: unknown) {
      if (seq === nativeChallengeSeq) {
        message.error(errDetail(err) || '原生验证码或 2FA 密码错误')
      }
      throw err
    }
  }

  async function nativeSubmitPassword(challengeId: string, password: string): Promise<NativeVerifyCodeResponse | null> {
    const seq = nativeChallengeSeq
    try {
      const res = await telegramAuthApi.nativeSubmitPassword({ challenge_id: challengeId, password })
      if (seq !== nativeChallengeSeq) return null
      const data = (res.data || null) as NativeVerifyCodeResponse | null
      if (data?.authenticated) {
        await applyNativeAuthenticated(data)
      }
      return data
    } catch (err: unknown) {
      if (seq === nativeChallengeSeq) {
        message.error(errDetail(err) || '2FA 两步验证密码错误')
      }
      throw err
    }
  }

  async function nativeQrStart(payload: NativeQrStartRequest): Promise<NativeQrChallengeStartResponse | null> {
    const seq = ++nativeChallengeSeq
    try {
      const res = await telegramAuthApi.nativeQrStart(payload)
      if (seq !== nativeChallengeSeq) return null
      const data = res.data || null
      activeChallengeId.value = data?.challenge_id || ''
      if (payload.phone) {
        currentPhone.value = payload.phone
      }
      return data
    } catch (err: unknown) {
      if (seq === nativeChallengeSeq) {
        message.error(errDetail(err) || '生成登录二维码失败')
      }
      throw err
    }
  }

  async function nativeQrStatus(challengeId: string): Promise<QrChallengeStatusResponse | null> {
    const seq = nativeChallengeSeq
    const res = await telegramAuthApi.nativeQrStatus(challengeId)
    if (seq !== nativeChallengeSeq) return null
    const data = (res.data || null) as QrChallengeStatusResponse | null
    if (data?.authenticated) {
      await applyNativeAuthenticated(data)
    }
    return data
  }

  async function nativeQrPassword(challengeId: string, password: string): Promise<NativeVerifyCodeResponse | null> {
    const seq = nativeChallengeSeq
    try {
      const res = await telegramAuthApi.nativeQrPassword({ challenge_id: challengeId, password })
      if (seq !== nativeChallengeSeq) return null
      const data = (res.data || null) as NativeVerifyCodeResponse | null
      if (data?.authenticated) {
        await applyNativeAuthenticated(data)
      }
      return data
    } catch (err: unknown) {
      if (seq === nativeChallengeSeq) {
        message.error(errDetail(err) || '2FA 两步验证密码错误')
      }
      throw err
    }
  }

  async function nativeCancelChallenge(challengeId: string): Promise<void> {
    if (!challengeId) return
    nativeChallengeSeq += 1
    if (activeChallengeId.value === challengeId) {
      activeChallengeId.value = ''
    }
    try {
      await telegramAuthApi.nativeCancelChallenge(challengeId)
    } catch {
      // Best-effort cancellation on close/switch
    }
  }

  return {
    authState,
    isConnected,
    isModalVisible,
    isWeb2FAUnlocked,
    twoFAUnlockGeneration,
    isPremium,
    uploadLimitMb,
    startupDegraded,
    startupStatus,
    activeChallengeId,
    currentPhone,
    sessionInvalidMessage,
    admissionPhase,
    admissionError,
    consoleLocked,
    isRestricted,
    bindingMode,
    bootstrapTokenConfigured,
    bootstrapAuthorized,
    defaultPhoneConfigured,
    defaultPhoneValid,
    captureAdmissionRead,
    isAdmissionReadCurrent,
    syncAdmissionStatus,
    enterRestrictedMode,
    enterLockedMode,
    checkAdmission,
    authenticateBootstrap,
    logoutBootstrap,
    reportSessionInvalid,
    dismissSessionInvalid,
    openRebindModal,
    fetchStatus,
    sendWeb2FA,
    verifyWeb2FA,
    nativeSendCode,
    nativeResendCode,
    nativeVerifyCode,
    nativeSubmitPassword,
    nativeQrStart,
    nativeQrStatus,
    nativeQrPassword,
    nativeCancelChallenge,
    syncBrowser2FAStatus,
    clear2FAStorage,
    handle403Error,
  }
})
