import { beforeEach, describe, expect, it, vi } from 'vitest'
import { createPinia, setActivePinia } from 'pinia'
import { usePikpakStore, type DirSelectionRule } from '@/stores/pikpakStore'
import { pikpakApi } from '@/api'
import type { PikPakFileItem } from '@/api/gen'

vi.mock('@/api', () => ({
  pikpakApi: {
    authStatus: vi.fn(),
    deviceStart: vi.fn(),
    devicePoll: vi.fn(),
    fileList: vi.fn(),
    inspect: vi.fn(),
    publish: vi.fn(),
  },
  telegramAuthApi: {
    getStatus: vi.fn(),
  },
  authApi: {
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

describe('pikpakStore Unit Tests', () => {
  beforeEach(() => {
    setActivePinia(createPinia())
    vi.clearAllMocks()
    vi.useFakeTimers()
  })

  describe('fetchAuthStatus', () => {
    it('sets authStatus on successful response', async () => {
      const store = usePikpakStore()
      vi.mocked(pikpakApi.authStatus).mockResolvedValueOnce({
        data: {
          logged_in: true,
          state: 'logged_in',
          state_reason: null,
          email: 'user_123@test.com',
        },
      } as never)

      await store.fetchAuthStatus()
      expect(store.authStatus).not.toBeNull()
      expect(store.authStatus?.logged_in).toBe(true)
      expect(store.authStatus?.email).toBe('user_123@test.com')
      expect(store.authStatusLoading).toBe(false)
    })

    it('sets fallback unreachable state when API throws', async () => {
      const store = usePikpakStore()
      vi.mocked(pikpakApi.authStatus).mockRejectedValueOnce(new Error('Network error'))

      await store.fetchAuthStatus()
      expect(store.authStatus?.logged_in).toBe(false)
      expect(store.authStatus?.state).toBe('unreachable')
      expect(store.authStatus?.fetchError).toContain('Network error')
      expect(store.authStatusLoading).toBe(false)
    })

    it('ignores older fetchAuthStatus response when a newer probe finishes first', async () => {
      const store = usePikpakStore()
      let resolveOld!: (v: unknown) => void
      vi.mocked(pikpakApi.authStatus)
        .mockImplementationOnce(
          () =>
            new Promise((r) => {
              resolveOld = r
            }) as never,
        )
        .mockResolvedValueOnce({ data: { logged_in: true, state: 'logged_in', state_reason: null } } as never)

      const oldProbe = store.fetchAuthStatus()
      await store.fetchAuthStatus(true)
      expect(store.authStatus?.logged_in).toBe(true)

      resolveOld({ data: { logged_in: false, state: 'not_bound', state_reason: null } })
      await oldProbe
      expect(store.authStatus?.logged_in).toBe(true)
      expect(store.authStatusLoading).toBe(false)
    })
  })

  describe('Device Flow Lifecycle', () => {
    it('startDeviceLogin transitions to polling and stopDeviceFlow resets to idle', async () => {
      const store = usePikpakStore()
      vi.mocked(pikpakApi.deviceStart).mockResolvedValueOnce({
        data: {
          device_code: 'dev_code_1',
          user_code: 'USER-1234',
          verification_uri: 'https://mypikpak.com/device',
          interval: 5,
          expires_in: 300,
        },
      } as never)

      const started = await store.startDeviceLogin()
      expect(started).toBe(true)
      expect(store.deviceFlow.phase).toBe('polling')
      expect(store.deviceFlow.deviceCode).toBe('dev_code_1')
      expect(store.deviceFlow.userCode).toBe('USER-1234')

      store.stopDeviceFlow()
      expect(store.deviceFlow.phase).toBe('idle')
      expect(store.deviceFlow.deviceCode).toBe('')
      expect(store.deviceFlow.userCode).toBe('')
    })

    it('pollDeviceOnce transitions to success when logged_in is true', async () => {
      const store = usePikpakStore()
      store.deviceFlow = {
        phase: 'polling',
        deviceCode: 'dev_code_test',
        userCode: 'U-TEST',
        verificationUri: 'https://test.uri',
        interval: 5,
        expiresAt: Date.now() + 100000,
        lastStatus: '',
        errorMsg: '',
      }

      vi.mocked(pikpakApi.devicePoll).mockResolvedValueOnce({
        data: { logged_in: true, status: 'success' },
      } as never)
      vi.mocked(pikpakApi.authStatus).mockResolvedValueOnce({
        data: { logged_in: true, state: 'ok' },
      } as never)

      await store.pollDeviceOnce()
      expect(store.deviceFlow.phase).toBe('success')
      expect(store.deviceFlow.lastStatus).toBe('success')
    })

    it.each(['javascript:alert(1)', 'http://insecure.example.com/auth', ''])(
      'rejects unsafe or missing verification_uri %s in startDeviceLogin',
      async (badUri) => {
        const store = usePikpakStore()
        vi.mocked(pikpakApi.deviceStart).mockResolvedValueOnce({
          data: { device_code: 'd1', user_code: 'U1', verification_uri: badUri, interval: 5, expires_in: 60 },
        } as never)

        expect(await store.startDeviceLogin()).toBe(false)
        expect(store.deviceFlow.phase).toBe('failed')
        expect(store.deviceFlow.verificationUri).toBe('')
      },
    )
  })

  describe('fetchFolder & Cache Behavior', () => {
    it.each(['success', 'error'])('ignores obsolete root request %s after full invalidation', async (outcome) => {
      const store = usePikpakStore()
      let resolveOld!: (value: never) => void
      let rejectOld!: (error: Error) => void
      vi.mocked(pikpakApi.fileList).mockImplementationOnce(
        () =>
          new Promise((resolve, reject) => {
            resolveOld = resolve
            rejectOld = reject
          }),
      )
      const pending = store.fetchFolder()
      store.clearCache()
      vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({ data: { items: [], next_page_token: 'new' } } as never)
      await store.fetchFolder()
      if (outcome === 'success') resolveOld({ data: { items: [], next_page_token: 'old' } } as never)
      else rejectOld(new Error('obsolete'))
      expect(await pending).toBeUndefined()
      expect(store.cacheEntry()?.nextPageToken).toBe('new')
      expect(store.cacheEntry()?.error).toBeNull()
    })

    it('fetches folder items and caches them', async () => {
      const store = usePikpakStore()
      const mockItems: PikPakFileItem[] = [
        { file_id: 'f1', name: 'video1.mp4', is_dir: false, size_bytes: 1024, parent_id: 'root' },
        { file_id: 'd1', name: 'folder1', is_dir: true, size_bytes: 0, parent_id: 'root' },
      ]
      vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({
        data: { items: mockItems, next_page_token: 'page_2' },
      } as never)

      const entry = await store.fetchFolder('root')
      expect(entry).not.toBeNull()
      expect(entry?.items).toHaveLength(2)
      expect(entry?.nextPageToken).toBe('page_2')
      expect(store.cacheEntry('root')?.loaded).toBe(true)

      // Subsequent call within TTL returns cached entry without re-fetching
      const cached = await store.fetchFolder('root')
      expect(pikpakApi.fileList).toHaveBeenCalledTimes(1)
      expect(cached).toStrictEqual(entry)
    })

    it('loadMore appends new items to existing cache', async () => {
      const store = usePikpakStore()
      vi.mocked(pikpakApi.fileList)
        .mockResolvedValueOnce({
          data: {
            items: [{ file_id: 'f1', name: 'file1.mp4', is_dir: false, size_bytes: 100, parent_id: 'root' }],
            next_page_token: 'token_next',
          },
        } as never)
        .mockResolvedValueOnce({
          data: {
            items: [{ file_id: 'f2', name: 'file2.mp4', is_dir: false, size_bytes: 200, parent_id: 'root' }],
            next_page_token: null,
          },
        } as never)

      await store.fetchFolder('root')
      const moreEntry = await store.loadMore('root')
      expect(moreEntry?.items).toHaveLength(2)
      expect(moreEntry?.items[0].file_id).toBe('f1')
      expect(moreEntry?.items[1].file_id).toBe('f2')
      expect(moreEntry?.nextPageToken).toBeNull()
    })

    it('clearCache clears entries while respecting keepFolderId', async () => {
      const store = usePikpakStore()
      vi.mocked(pikpakApi.fileList).mockResolvedValue({ data: { items: [], next_page_token: null } } as never)
      await store.fetchFolder('dir1')
      await store.fetchFolder('dir2')
      expect(store.cacheEntry('dir1')).not.toBeNull()
      expect(store.cacheEntry('dir2')).not.toBeNull()

      store.clearCache('dir2')
      expect(store.cacheEntry('dir1')).toBeNull()
      expect(store.cacheEntry('dir2')).not.toBeNull()
    })

    it('invalidates in-flight fetchFolder for a folder dropped by partial clearCache', async () => {
      const store = usePikpakStore()
      let resolveChild!: (v: unknown) => void
      vi.mocked(pikpakApi.fileList).mockImplementationOnce(
        () =>
          new Promise((r) => {
            resolveChild = r
          }) as never,
      )

      const pendingChild = store.fetchFolder('child1')
      store.clearCache('')
      resolveChild({ data: { items: [{ file_id: 'old', name: 'old.mp4', is_dir: false, size_bytes: 1 }] } })

      expect(await pendingChild).toBeUndefined()
      expect(store.cacheEntry('child1')).toBeNull()
    })
  })

  describe('Selection Rules & selectionView Aggregation', () => {
    it('retains the middle selected directory and its files in a nested tree', () => {
      const store = usePikpakStore()
      const file = { file_id: 'f', name: 'file', is_dir: false, size_bytes: 1, parent_id: 'B' }
      const rules: Pick<DirSelectionRule, 'dirId' | 'dirTree' | 'leaves'>[] = [
        { dirId: 'A', dirTree: { B: 'B', C: 'B/C' }, leaves: new Map([['f', file]]) },
        { dirId: 'B', dirTree: { C: 'B/C' }, leaves: new Map([['f', file]]) },
        { dirId: 'C', dirTree: {}, leaves: new Map() },
      ]
      store.selectionRules = rules.map((rule) => ({
        kind: 'dir' as const,
        dirName: rule.dirId,
        dirPath: rule.dirId,
        loading: false,
        foundCount: rule.leaves.size,
        aborted: false,
        ...rule,
      }))
      const root = store.selectionTree[0]
      expect(root.children.map((child) => child.dirId)).toEqual(['B'])
      expect(root.children[0].children.map((child) => child.dirId)).toEqual(['C'])
      expect(root.children[0].directLeaves.map((leaf) => leaf.fid)).toEqual(['f'])
    })

    it.each([false, true])('retries generation-invalidated directory walks (append=%s)', async (append) => {
      const store = usePikpakStore()
      const file: PikPakFileItem = { file_id: 'leaf', name: 'file', is_dir: false, size_bytes: 1 }
      let release!: (value: never) => void
      if (append)
        vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({ data: { items: [], next_page_token: 'page2' } } as never)
      vi.mocked(pikpakApi.fileList).mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            release = resolve
          }),
      )
      const selecting = store.toggleDir({ file_id: 'dir', name: 'dir', is_dir: true, size_bytes: 0 })
      if (append) await vi.waitFor(() => expect(pikpakApi.fileList).toHaveBeenCalledTimes(2))
      store.clearCache()
      vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({ data: { items: [file] } } as never)
      release({ data: { items: [] } } as never)
      await selecting
      expect(store.selectedFiles.has('leaf')).toBe(true)
      expect(store.selectionRules).toHaveLength(1)
      expect(pikpakApi.fileList).toHaveBeenCalledTimes(append ? 3 : 2)
    })

    it('joins in-flight folder load during toggleDir without issuing a duplicate request', async () => {
      const store = usePikpakStore()
      const leaf: PikPakFileItem = {
        file_id: 'joined-leaf',
        name: 'movie.mp4',
        is_dir: false,
        size_bytes: 512,
        parent_id: 'dir',
      }
      let release!: (value: never) => void
      vi.mocked(pikpakApi.fileList).mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            release = resolve
          }),
      )
      const pending = store.fetchFolder('dir')
      const selecting = store.toggleDir({ file_id: 'dir', name: 'dir', is_dir: true, size_bytes: 0 })
      expect(pikpakApi.fileList).toHaveBeenCalledTimes(1)
      release({ data: { items: [leaf], next_page_token: null } } as never)
      const [entry] = await Promise.all([pending, selecting])
      expect(pikpakApi.fileList).toHaveBeenCalledTimes(1)
      expect(entry?.items).toHaveLength(1)
      expect(store.selectionRules).toHaveLength(1)
      expect(store.selectedFiles.has('joined-leaf')).toBe(true)
    })

    it('reuses in-flight promise for concurrent fetchFolder calls and recovers after error', async () => {
      const store = usePikpakStore()
      let rejectLoad!: (err: Error) => void
      vi.mocked(pikpakApi.fileList)
        .mockImplementationOnce(
          () =>
            new Promise((_resolve, reject) => {
              rejectLoad = reject
            }) as never,
        )
        .mockResolvedValueOnce({
          data: {
            items: [{ file_id: 'ok1', name: 'ok.mp4', is_dir: false, size_bytes: 10 }],
            next_page_token: null,
          },
        } as never)

      const p1 = store.fetchFolder('dir-err')
      const p2 = store.fetchFolder('dir-err')
      expect(pikpakApi.fileList).toHaveBeenCalledTimes(1)

      rejectLoad(new Error('network blip'))
      expect(await Promise.all([p1, p2])).toEqual([null, null])

      // Subsequent call after error starts a fresh request
      const recovered = await store.fetchFolder('dir-err')
      expect(pikpakApi.fileList).toHaveBeenCalledTimes(2)
      expect(recovered?.items).toHaveLength(1)
    })

    it('lets force refresh supersede an in-flight append request instead of joining it', async () => {
      const store = usePikpakStore()
      let resolveAppend!: (value: never) => void
      vi.mocked(pikpakApi.fileList)
        .mockResolvedValueOnce({
          data: {
            items: [{ file_id: 'p1', name: 'p1.mp4', is_dir: false, size_bytes: 1 }],
            next_page_token: 'page-2',
          },
        } as never)
        .mockImplementationOnce(
          () =>
            new Promise((resolve) => {
              resolveAppend = resolve
            }) as never,
        )
        .mockResolvedValueOnce({
          data: {
            items: [{ file_id: 'fresh', name: 'fresh.mp4', is_dir: false, size_bytes: 2 }],
            next_page_token: null,
          },
        } as never)

      await store.fetchFolder('dir-force')
      const appending = store.loadMore('dir-force')
      const forced = await store.fetchFolder('dir-force', { force: true })

      expect(pikpakApi.fileList).toHaveBeenCalledTimes(3)
      expect(pikpakApi.fileList).toHaveBeenLastCalledWith('dir-force', null, true)
      expect(forced?.items.map((i) => i.file_id)).toEqual(['fresh'])

      resolveAppend({
        data: {
          items: [{ file_id: 'stale-p2', name: 'stale.mp4', is_dir: false, size_bytes: 3 }],
          next_page_token: null,
        },
      } as never)
      expect(await appending).toBeUndefined()
      expect(store.cacheEntry('dir-force')?.items.map((i) => i.file_id)).toEqual(['fresh'])
    })

    it('rereads latest parent cache after child walk when loadMore finished final page', async () => {
      const store = usePikpakStore()
      const subDir: PikPakFileItem = { file_id: 'sub', name: 'sub', is_dir: true, size_bytes: 0, parent_id: 'parent' }
      const f1: PikPakFileItem = { file_id: 'f1', name: 'f1.mp4', is_dir: false, size_bytes: 1, parent_id: 'parent' }
      const f2: PikPakFileItem = { file_id: 'f2', name: 'f2.mp4', is_dir: false, size_bytes: 2, parent_id: 'parent' }
      const subFile: PikPakFileItem = { file_id: 'sf', name: 'sf.mp4', is_dir: false, size_bytes: 3, parent_id: 'sub' }

      let resolveSub!: (value: never) => void
      vi.mocked(pikpakApi.fileList).mockImplementation((folderId, pageToken) => {
        if (folderId === 'parent' && !pageToken) {
          return Promise.resolve({ data: { items: [subDir, f1], next_page_token: 'p2' } }) as never
        }
        if (folderId === 'sub') {
          return new Promise((resolve) => {
            resolveSub = resolve
          }) as never
        }
        if (folderId === 'parent' && pageToken === 'p2') {
          return Promise.resolve({ data: { items: [f2], next_page_token: null } }) as never
        }
        throw new Error(`unexpected fileList call: ${folderId} / ${pageToken}`)
      })

      const selecting = store.toggleDir({ file_id: 'parent', name: 'parent', is_dir: true, size_bytes: 0 })
      await vi.waitFor(() => expect(pikpakApi.fileList).toHaveBeenCalledTimes(2))

      // External loadMore completes parent's final page while crawl is awaiting child 'sub'
      await store.loadMore('parent')
      expect(pikpakApi.fileList).toHaveBeenCalledTimes(3)

      resolveSub({ data: { items: [subFile], next_page_token: null } } as never)
      await selecting

      expect(pikpakApi.fileList).toHaveBeenCalledTimes(3)
      expect([...store.selectedFiles.keys()].sort()).toEqual(['f1', 'f2', 'sf'])
    })

    it('drops stale leaves collected before a full cache clear during paginated walk', async () => {
      const store = usePikpakStore()
      const staleFile: PikPakFileItem = { file_id: 'stale', name: 'stale.mp4', is_dir: false, size_bytes: 1 }
      const freshFile: PikPakFileItem = { file_id: 'fresh', name: 'fresh.mp4', is_dir: false, size_bytes: 2 }

      let releasePage2!: (value: never) => void
      vi.mocked(pikpakApi.fileList)
        .mockResolvedValueOnce({ data: { items: [staleFile], next_page_token: 'page2' } } as never)
        .mockImplementationOnce(
          () =>
            new Promise((resolve) => {
              releasePage2 = resolve
            }) as never,
        )
        .mockResolvedValueOnce({ data: { items: [freshFile], next_page_token: null } } as never)

      const selecting = store.toggleDir({ file_id: 'dir-gen', name: 'DirGen', is_dir: true, size_bytes: 0 })
      await vi.waitFor(() => expect(pikpakApi.fileList).toHaveBeenCalledTimes(2))

      store.clearCache()
      releasePage2({ data: { items: [], next_page_token: null } } as never)
      await selecting

      expect(store.selectedFiles.has('fresh')).toBe(true)
      expect(store.selectedFiles.has('stale')).toBe(false)
      expect(store.selectedFiles.size).toBe(1)
    })

    it('restarts walk and drops stale leaves when partial clearCache invalidates an in-flight append', async () => {
      const store = usePikpakStore()
      const staleFile: PikPakFileItem = { file_id: 'stale-p', name: 'stale-p.mp4', is_dir: false, size_bytes: 1 }
      const freshFile: PikPakFileItem = { file_id: 'fresh-p', name: 'fresh-p.mp4', is_dir: false, size_bytes: 2 }

      let releasePage2!: (value: never) => void
      vi.mocked(pikpakApi.fileList)
        .mockResolvedValueOnce({ data: { items: [staleFile], next_page_token: 'page2' } } as never)
        .mockImplementationOnce(
          () =>
            new Promise((resolve) => {
              releasePage2 = resolve
            }) as never,
        )
        .mockResolvedValueOnce({ data: { items: [freshFile], next_page_token: null } } as never)

      const selecting = store.toggleDir({ file_id: 'dir-part', name: 'DirPart', is_dir: true, size_bytes: 0 })
      await vi.waitFor(() => expect(pikpakApi.fileList).toHaveBeenCalledTimes(2))

      // Partial cache clear drops 'dir-part' without bumping global folderCacheGeneration
      store.clearCache('unrelated-folder')
      releasePage2({ data: { items: [], next_page_token: null } } as never)
      await selecting

      expect(store.selectedFiles.has('fresh-p')).toBe(true)
      expect(store.selectedFiles.has('stale-p')).toBe(false)
      expect(store.selectedFiles.size).toBe(1)
    })

    it('stops fetching subsequent pages once MAX_WALK_FILES is reached and marks rule truncated', async () => {
      const store = usePikpakStore()
      const makeFiles = (start: number, count: number): PikPakFileItem[] =>
        Array.from({ length: count }, (_, i) => ({
          file_id: `f-${start + i}`,
          name: `file-${start + i}.mp4`,
          is_dir: false,
          size_bytes: 1,
          parent_id: 'big-dir',
        }))

      vi.mocked(pikpakApi.fileList).mockImplementation(async (_folderId, pageToken) => {
        if (!pageToken) return { data: { items: makeFiles(0, 3000), next_page_token: 'page-2' } } as never
        if (pageToken === 'page-2')
          return { data: { items: makeFiles(3000, 2500), next_page_token: 'page-3' } } as never
        return { data: { items: makeFiles(5500, 100), next_page_token: null } } as never
      })

      await store.toggleDir({ file_id: 'big-dir', name: 'BigDir', is_dir: true, size_bytes: 0 })

      expect(pikpakApi.fileList).toHaveBeenCalledTimes(2)
      expect(store.selectedFiles.size).toBe(5000)
      expect(store.selectionRules).toHaveLength(1)
      expect((store.selectionRules[0] as DirSelectionRule).truncated).toBe(true)
    })

    it('stops before fetching next page when exact MAX_WALK_FILES is reached with next_page_token', async () => {
      const store = usePikpakStore()
      const makeFiles = (start: number, count: number): PikPakFileItem[] =>
        Array.from({ length: count }, (_, i) => ({
          file_id: `e-${start + i}`,
          name: `file-${start + i}.mp4`,
          is_dir: false,
          size_bytes: 1,
          parent_id: 'exact-more',
        }))

      vi.mocked(pikpakApi.fileList).mockImplementation(async (_folderId, pageToken) => {
        if (!pageToken) return { data: { items: makeFiles(0, 2500), next_page_token: 'page-2' } } as never
        if (pageToken === 'page-2')
          return { data: { items: makeFiles(2500, 2500), next_page_token: 'page-3' } } as never
        return { data: { items: makeFiles(5000, 10), next_page_token: null } } as never
      })

      await store.toggleDir({ file_id: 'exact-more', name: 'ExactMore', is_dir: true, size_bytes: 0 })

      expect(pikpakApi.fileList).toHaveBeenCalledTimes(2)
      expect(store.selectedFiles.size).toBe(5000)
      expect((store.selectionRules[0] as DirSelectionRule).truncated).toBe(true)
    })

    it('does not mark truncated when exact MAX_WALK_FILES is reached on the final page', async () => {
      const store = usePikpakStore()
      const makeFiles = (start: number, count: number): PikPakFileItem[] =>
        Array.from({ length: count }, (_, i) => ({
          file_id: `x-${start + i}`,
          name: `file-${start + i}.mp4`,
          is_dir: false,
          size_bytes: 1,
          parent_id: 'exact-done',
        }))

      vi.mocked(pikpakApi.fileList).mockImplementation(async (_folderId, pageToken) => {
        if (!pageToken) return { data: { items: makeFiles(0, 2500), next_page_token: 'page-2' } } as never
        return { data: { items: makeFiles(2500, 2500), next_page_token: null } } as never
      })

      await store.toggleDir({ file_id: 'exact-done', name: 'ExactDone', is_dir: true, size_bytes: 0 })

      expect(pikpakApi.fileList).toHaveBeenCalledTimes(2)
      expect(store.selectedFiles.size).toBe(5000)
      expect((store.selectionRules[0] as DirSelectionRule).truncated).toBe(false)
    })

    it('toggles single files and computes selectionView', () => {
      const store = usePikpakStore()
      const item1: PikPakFileItem = { file_id: 'f1', name: 'clip1.mp4', is_dir: false, size_bytes: 1000 }
      const item2: PikPakFileItem = { file_id: 'f2', name: 'clip2.mp4', is_dir: false, size_bytes: 2000 }

      store.toggleFile(item1)
      store.toggleFile(item2)

      expect(store.selectedFiles.size).toBe(2)
      expect(store.selectionView.singles).toHaveLength(2)
      expect(store.selectionView.isFolderPublish).toBe(false)

      // Untoggle item1
      store.toggleFile(item1)
      expect(store.selectedFiles.size).toBe(1)
      expect(store.selectionView.singles).toHaveLength(1)
      expect(store.selectionView.singles[0].file_id).toBe('f2')
    })

    it('toggles directory and allows individual file exclusion', async () => {
      const store = usePikpakStore()
      const dirItem: PikPakFileItem = { file_id: 'd100', name: 'Season 1', is_dir: true, size_bytes: 0 }
      const f1: PikPakFileItem = {
        file_id: 'ep1',
        name: 'ep01.mp4',
        is_dir: false,
        size_bytes: 1000,
        parent_id: 'd100',
      }
      const f2: PikPakFileItem = {
        file_id: 'ep2',
        name: 'ep02.mp4',
        is_dir: false,
        size_bytes: 2000,
        parent_id: 'd100',
      }

      vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({
        data: { items: [f1, f2], next_page_token: null },
      } as never)

      await store.toggleDir(dirItem)
      expect(store.selectionRules).toHaveLength(1)
      expect(store.selectedFiles.size).toBe(2)
      expect(store.selectionView.isFolderPublish).toBe(true)
      expect(store.selectionView.folderPublishName).toBe('Season 1')
      expect(store.selectionView.dirGroups).toHaveLength(1)

      // Exclude f1
      store.toggleFile(f1)
      expect(store.isSelected('ep1')).toBe(false)
      expect(store.selectedFiles.has('ep1')).toBe(false)
      expect(store.selectedFiles.has('ep2')).toBe(true)
      expect(store.selectedFiles.size).toBe(1)

      // Re-including f1
      store.toggleFile(f1)
      expect(store.isSelected('ep1')).toBe(true)
      expect(store.selectedFiles.size).toBe(2)
    })

    it.each(['directory', 'file'])('preserves a newer %s deselection when an older walk finishes', async (kind) => {
      const store = usePikpakStore()
      const parent: PikPakFileItem = { file_id: 'parent', name: 'Parent', is_dir: true, size_bytes: 0 }
      const child: PikPakFileItem = { ...parent, file_id: 'child', name: 'Child' }
      const file: PikPakFileItem = { file_id: 'clip', name: 'clip.mp4', is_dir: false, size_bytes: 1 }
      const sibling: PikPakFileItem = { ...file, file_id: 'sibling', name: 'sibling.mp4' }
      const childPage = { data: { items: [file] } } as Awaited<ReturnType<typeof pikpakApi.fileList>>
      const parentPage = { data: { items: [child, sibling] } } as Awaited<ReturnType<typeof pikpakApi.fileList>>
      let finishWalk!: (page: typeof parentPage) => void
      const pendingPage = new Promise<typeof parentPage>((resolve) => {
        finishWalk = resolve
      })
      vi.mocked(pikpakApi.fileList).mockResolvedValueOnce(childPage).mockReturnValueOnce(pendingPage)
      await store.toggleDir(child, [parent.file_id])
      const walk = store.toggleDir(parent)
      expect(store.isSelected(file.file_id)).toBe(true)

      if (kind === 'directory') store.setCoveredFilesSelected([file.file_id], false)
      else store.toggleFile(file)
      finishWalk(parentPage)
      await walk

      expect([...store.selectedFiles.values()]).toEqual([sibling])
      vi.mocked(pikpakApi.inspect).mockResolvedValueOnce({ data: {} } as never)
      await store.inspectSelection('target')
      expect(pikpakApi.inspect).toHaveBeenCalledExactlyOnceWith({ target_channel: 'target', remote_files: [sibling] })

      store.removeDirRule(parent.file_id)
      await store.toggleDir(parent)
      expect(store.isSelected(file.file_id)).toBe(true)
    })

    it('applies a newer subtree exclusion inside an older ancestor walk while honoring a later file selection', async () => {
      const store = usePikpakStore()
      const parent: PikPakFileItem = { file_id: 'parent', name: 'Parent', is_dir: true, size_bytes: 0 }
      const child: PikPakFileItem = { ...parent, file_id: 'child', name: 'Child' }
      const file: PikPakFileItem = { file_id: 'original', name: 'original.mp4', is_dir: false, size_bytes: 1 }
      const later = { ...file, file_id: 'later' }
      const sibling = { ...file, file_id: 'sibling' }
      let finishChild!: (response: Awaited<ReturnType<typeof pikpakApi.fileList>>) => void
      const childPage = new Promise<Awaited<ReturnType<typeof pikpakApi.fileList>>>((resolve) => {
        finishChild = resolve
      })
      vi.mocked(pikpakApi.fileList)
        .mockResolvedValueOnce({ data: { items: [file] } } as never)
        .mockResolvedValueOnce({ data: { items: [child, sibling] } } as never)
        .mockReturnValueOnce(childPage)
      await store.toggleDir(child, [parent.file_id])
      store.clearCache()
      const walk = store.toggleDir(parent)
      store.setCoveredFilesSelected([file.file_id], false, child.file_id)
      store.toggleFile(file)
      finishChild({ data: { items: [file, later] } } as never)
      await walk

      expect(new Set(store.selectedFiles.keys())).toEqual(new Set([file.file_id, sibling.file_id]))
      expect(store.isSelected(later.file_id)).toBe(false)
    })

    it('keeps inherited files excluded when the fresh folder check fails', async () => {
      const store = usePikpakStore()
      const parent: PikPakFileItem = { file_id: 'parent', name: 'Parent', is_dir: true, size_bytes: 0 }
      const child: PikPakFileItem = { ...parent, file_id: 'child', name: 'Child' }
      const file: PikPakFileItem = { file_id: 'clip', name: 'clip.mp4', is_dir: false, size_bytes: 1 }
      vi.mocked(pikpakApi.fileList)
        .mockResolvedValueOnce({ data: { items: [child] } } as never)
        .mockResolvedValueOnce({ data: { items: [file] } } as never)
        .mockRejectedValueOnce(new Error('offline'))
      await store.toggleDir(parent)
      store.setCoveredFilesSelected([file.file_id], false, child.file_id)

      await store.reselectInheritedFolder(child)

      expect(pikpakApi.fileList).toHaveBeenLastCalledWith(child.file_id, null, true)
      expect(store.isSelected(file.file_id)).toBe(false)
      expect(store.isReselectingFolder(child.file_id)).toBe(false)
      expect(store.getBrowseFolderCoverage(child.file_id).fileIds).toEqual([file.file_id])
    })

    it('keeps ancestor leaves visible when a child dir rule has an empty snapshot', () => {
      const store = usePikpakStore()
      const fileInB: PikPakFileItem = {
        file_id: 'f-new',
        name: 'new.mp4',
        is_dir: false,
        size_bytes: 100,
        parent_id: 'B',
      }
      store.selectionRules = [
        {
          kind: 'dir',
          dirId: 'A',
          dirName: 'A',
          dirPath: 'A',
          leaves: new Map([['f-new', fileInB]]),
          dirTree: { A: 'A', B: 'A/B' },
          loading: false,
          foundCount: 1,
          aborted: false,
        },
        {
          kind: 'dir',
          dirId: 'B',
          dirName: 'B',
          dirPath: 'B',
          leaves: new Map(),
          dirTree: { B: 'B' },
          loading: false,
          foundCount: 0,
          aborted: false,
        },
      ]

      expect(store.selectionTree[0].directLeaves.map((l) => l.fid)).toEqual(['f-new'])
    })

    it('prevents a retired toggleDir walk from removing or clobbering a replacement walk', async () => {
      const store = usePikpakStore()
      let rejectOld!: (err: Error) => void
      vi.mocked(pikpakApi.fileList)
        .mockImplementationOnce(
          () =>
            new Promise((_r, reject) => {
              rejectOld = reject
            }) as never,
        )
        .mockResolvedValueOnce({
          data: {
            items: [{ file_id: 'new-file', name: 'new.mp4', is_dir: false, size_bytes: 5 }],
            next_page_token: null,
          },
        } as never)

      const dirItem: PikPakFileItem = { file_id: 'd1', name: 'Dir1', is_dir: true, size_bytes: 0 }
      const firstWalk = store.toggleDir(dirItem)
      store.removeDirRule('d1')
      store.clearCache()
      const secondWalk = store.toggleDir(dirItem)
      await secondWalk

      rejectOld(new Error('stale failure'))
      await firstWalk

      expect(store.selectionRules).toHaveLength(1)
      expect(store.isSelected('new-file')).toBe(true)
    })
  })
})
