import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { mount, shallowMount, flushPromises } from '@vue/test-utils'
import { createPinia, setActivePinia } from 'pinia'
import { nextTick } from 'vue'
import { NCheckbox } from 'naive-ui'
import PikPakFileBrowser from '../PikPakFileBrowser.vue'
import PikPakPublishView from '@/views/PikPakPublishView.vue'
import PublishConfigSharedSection from '@/components/publish/PublishConfigSharedSection.vue'
import { usePikpakStore } from '@/stores/pikpakStore'
import { pikpakApi } from '@/api'
import { dialog } from '@/utils/discreteApi'
import type { PikPakFileItem } from '@/api/gen'

vi.mock('@/api', () => ({ pikpakApi: { fileList: vi.fn(), inspect: vi.fn(), publish: vi.fn() } }))
vi.mock('@/utils/discreteApi', () => ({
  dialog: { warning: vi.fn() },
  message: { success: vi.fn(), info: vi.fn(), warning: vi.fn(), error: vi.fn() },
}))
vi.mock('@/stores/accountStore', () => ({
  useAccountStore: () => ({ loadAccounts: vi.fn(), userbotSelectOptions: [] }),
}))
vi.mock('@/stores/settingStore', () => ({ useSettingStore: () => ({ loadSettings: vi.fn() }) }))
vi.mock('@/stores/taskStore', () => ({
  useTaskStore: () => ({ loadTasks: vi.fn(), selectTask: vi.fn(), scheduleNextPoll: vi.fn() }),
}))
vi.mock('vue-router', () => ({ useRouter: () => ({ push: vi.fn() }) }))
beforeEach(() => {
  setActivePinia(createPinia())
  vi.clearAllMocks()
  vi.mocked(pikpakApi.fileList)
    .mockReset()
    .mockResolvedValue({ data: { items: [] } } as never)
})
afterEach(() => vi.restoreAllMocks())

it('refetches an invalidated active folder and reuses navigation and refresh requests', async () => {
  const store = usePikpakStore()
  store.authStatus = { logged_in: true } as never
  const wrapper = shallowMount(PikPakFileBrowser)
  try {
    await flushPromises()
    const vm = wrapper.vm as unknown as {
      enterFolder: (item: PikPakFileItem) => Promise<void>
      refreshCurrent: () => Promise<void>
    }
    await vm.enterFolder({ file_id: 'active', name: 'active', is_dir: true, size_bytes: 0 })
    await flushPromises()
    expect(pikpakApi.fileList).toHaveBeenCalledTimes(2)
    store.clearCache()
    await flushPromises()
    expect(pikpakApi.fileList).toHaveBeenCalledTimes(3)
    expect(vi.mocked(pikpakApi.fileList).mock.lastCall?.[0]).toBe('active')
    await vm.refreshCurrent()
    await flushPromises()
    expect(pikpakApi.fileList).toHaveBeenCalledTimes(4)
    store.clearCache()
    const pending = store.fetchFolder('active')
    await nextTick()
    await pending
    await flushPromises()
    expect(pikpakApi.fileList).toHaveBeenCalledTimes(5)
  } finally {
    wrapper.unmount()
  }
})

it('uses subtree membership for the browse checkbox when a selected child owns the publish files', async () => {
  const store = usePikpakStore()
  store.authStatus = { logged_in: true, state: 'logged_in' } as never
  const parent = { file_id: 'parent', name: 'parent', is_dir: true, size_bytes: 0 }
  const child = { ...parent, file_id: 'child', name: 'child' }
  const files = ['one', 'two'].map((id) => ({ file_id: id, name: id, is_dir: false, size_bytes: 1 }))
  vi.mocked(pikpakApi.fileList)
    .mockResolvedValueOnce({ data: { items: [parent] } } as never)
    .mockResolvedValueOnce({ data: { items: [child] } } as never)
    .mockResolvedValueOnce({ data: { items: files } } as never)
  const wrapper = shallowMount(PikPakFileBrowser, { global: { stubs: { Spin: { template: '<div><slot /></div>' } } } })
  try {
    await flushPromises()
    await store.toggleDir(parent)
    await store.toggleDir(child)
    expect(store.selectionView.dirGroups.map((group) => group.rule.dirId)).toEqual(['child'])
    const checkbox = wrapper.get('.file-list').getComponent({ name: 'Checkbox' })
    expect(checkbox.props()).toMatchObject({ checked: true, indeterminate: false })
    store.toggleFile(files[0])
    await nextTick()
    expect(checkbox.props()).toMatchObject({ checked: false, indeterminate: true })
    store.toggleFile(files[1])
    await nextTick()
    expect(checkbox.props()).toMatchObject({ checked: false, indeterminate: false })
  } finally {
    wrapper.unmount()
  }
})

it('shows full inherited coverage before a parent rule is removed, then shows the surviving child as mixed', async () => {
  const store = usePikpakStore()
  store.authStatus = { logged_in: true, state: 'logged_in' } as never
  const [parent, middle, child] = ['parent', 'middle', 'child'].map((file_id) => ({
    file_id,
    name: file_id,
    is_dir: true,
    size_bytes: 0,
  }))
  const file = { file_id: 'clip', name: 'clip.mp4', is_dir: false, size_bytes: 1 }
  const other = { ...file, file_id: 'other', name: 'other.mp4' }
  const middleFile = { ...file, file_id: 'middle-clip', name: 'middle.mp4' }
  const sibling = { ...middle, file_id: 'sibling' }
  const directories = new Map<string, PikPakFileItem[]>([
    ['', [parent]],
    [parent.file_id, [middle, sibling]],
    [middle.file_id, [child, middleFile]],
    [child.file_id, [file]],
    [sibling.file_id, [other]],
  ])
  vi.mocked(pikpakApi.fileList).mockImplementation(
    async (folderId) =>
      ({
        data: { items: directories.get(folderId ?? '') ?? [] },
      }) as never,
  )

  const wrapper = shallowMount(PikPakFileBrowser, { global: { stubs: { Spin: { template: '<div><slot /></div>' } } } })
  const browseCheckbox = (index = 0) => wrapper.get('.file-list').findAllComponents({ name: 'Checkbox' })[index]
  const enterFirstFolder = async () => {
    await wrapper.get('.file-row-trigger').trigger('click')
    await flushPromises()
  }
  const goToRoot = async () => {
    await wrapper.get('.crumb').trigger('click')
    await flushPromises()
  }
  try {
    await flushPromises()
    await enterFirstFolder()
    await enterFirstFolder()
    browseCheckbox().vm.$emit('update:checked', true)
    await flushPromises()
    await goToRoot()
    browseCheckbox().vm.$emit('update:checked', true)
    await flushPromises()
    expect(browseCheckbox().props()).toMatchObject({ checked: true, indeterminate: false })

    await enterFirstFolder()
    expect(browseCheckbox().props()).toMatchObject({ checked: true, indeterminate: false })
    expect(browseCheckbox(1).props()).toMatchObject({ checked: true, indeterminate: false })
    browseCheckbox().vm.$emit('update:checked', false)
    await nextTick()
    expect(browseCheckbox().props()).toMatchObject({ checked: false, indeterminate: false })
    expect([...store.selectedFiles.keys()]).toEqual([other.file_id])
    expect(store.selectionRules.map((rule) => rule.kind === 'dir' && rule.dirId)).toEqual([
      child.file_id,
      parent.file_id,
    ])
    browseCheckbox().vm.$emit('update:checked', true)
    await flushPromises()
    expect(browseCheckbox().props()).toMatchObject({ checked: true, indeterminate: false })

    await goToRoot()
    browseCheckbox().vm.$emit('update:checked', false)
    await flushPromises()
    expect(store.selectionRules).toMatchObject([{ dirId: child.file_id }])
    expect(store.isSelected(file.file_id)).toBe(true)
    expect(browseCheckbox().props()).toMatchObject({ checked: false, indeterminate: true })

    await enterFirstFolder()
    expect(browseCheckbox().props()).toMatchObject({ checked: false, indeterminate: true })
    expect(browseCheckbox(1).props()).toMatchObject({ checked: false, indeterminate: false })

    store.clearCache()
    await flushPromises()
    expect(browseCheckbox().props()).toMatchObject({ checked: false, indeterminate: true })
    store.removeDirRule(child.file_id)
    await nextTick()
    expect(browseCheckbox().props()).toMatchObject({ checked: false, indeterminate: false })
  } finally {
    wrapper.unmount()
  }
})

it.each([false, true])('unchecks files from all ancestor snapshots (new file: %s)', async (addFile) => {
  const store = usePikpakStore()
  store.authStatus = { logged_in: true, state: 'logged_in' } as never
  const [parent, middle, child] = ['parent', 'middle', 'child'].map((file_id) => ({
    file_id,
    name: file_id,
    is_dir: true,
    size_bytes: 0,
  }))
  const file = { file_id: 'old', name: 'old.mp4', is_dir: false, size_bytes: 1 }
  const newFile = { ...file, file_id: 'new', name: 'new.mp4' }
  const sibling = { ...file, file_id: 'sibling', name: 'sibling.mp4' }
  const directories = new Map<string, PikPakFileItem[]>([
    ['', [parent]],
    [parent.file_id, [middle, sibling]],
    [middle.file_id, [child]],
    [child.file_id, [file]],
  ])
  vi.mocked(pikpakApi.fileList).mockImplementation(
    async (folderId) => ({ data: { items: directories.get(folderId ?? '') ?? [] } }) as never,
  )

  const wrapper = shallowMount(PikPakFileBrowser, {
    global: { stubs: { NCheckbox: false, Checkbox: false, Spin: { template: '<div><slot /></div>' } } },
  })
  try {
    await flushPromises()
    await store.toggleDir(middle, [parent.file_id])
    if (addFile) directories.set(child.file_id, [file, newFile])
    store.clearCache()
    await flushPromises()
    await store.toggleDir(parent)
    for (let depth = 0; depth < 2; depth++) {
      await wrapper.get('.file-row-trigger').trigger('click')
      await flushPromises()
    }

    const checkbox = wrapper.get('.file-list').getComponent(NCheckbox)
    const coveredIds = addFile ? [file.file_id, newFile.file_id] : [file.file_id]
    expect(new Set(store.selectedFiles.keys())).toEqual(new Set([...coveredIds, sibling.file_id]))
    expect(checkbox.props()).toMatchObject({ checked: true, indeterminate: false })
    await checkbox.trigger('click')
    expect([...store.selectedFiles.keys()]).toEqual([sibling.file_id])
    expect(checkbox.props()).toMatchObject({ checked: false, indeterminate: false })
    await checkbox.trigger('click')
    await flushPromises()
    expect(new Set(store.selectedFiles.keys())).toEqual(new Set([...coveredIds, sibling.file_id]))
    expect(checkbox.props()).toMatchObject({ checked: true, indeterminate: false })
  } finally {
    wrapper.unmount()
  }
})

it('selects and scans a partially covered folder when its mixed checkbox is clicked', async () => {
  const store = usePikpakStore()
  store.authStatus = { logged_in: true, state: 'logged_in' } as never
  const parent = { file_id: 'parent', name: 'Parent', is_dir: true, size_bytes: 0 }
  const child = { ...parent, file_id: 'child', name: 'Child' }
  const first = { file_id: 'first', name: 'first.mp4', is_dir: false, size_bytes: 1 }
  const second = { ...first, file_id: 'second', name: 'second.mp4' }
  const directories = new Map<string, PikPakFileItem[]>([
    ['', [parent]],
    [parent.file_id, [child]],
    [child.file_id, [first, second]],
  ])
  vi.mocked(pikpakApi.fileList).mockImplementation(
    async (folderId) => ({ data: { items: directories.get(folderId ?? '') ?? [] } }) as never,
  )
  store.selectionRules = [
    {
      kind: 'dir',
      dirId: parent.file_id,
      dirName: parent.name,
      dirPath: parent.name,
      dirTree: { [parent.file_id]: parent.name, [child.file_id]: child.name },
      subtreeLeafIds: new Map([[child.file_id, new Set([first.file_id])]]),
      leaves: new Map([[first.file_id, first]]),
      loading: false,
      foundCount: 1,
      aborted: false,
      truncated: true,
    },
  ]

  const wrapper = shallowMount(PikPakFileBrowser, {
    global: { stubs: { NCheckbox: false, Checkbox: false, Spin: { template: '<div><slot /></div>' } } },
  })
  try {
    await flushPromises()
    await wrapper.get('.file-row-trigger').trigger('click')
    await flushPromises()
    const checkbox = wrapper.get('.file-list').getComponent(NCheckbox)
    expect(checkbox.attributes('aria-checked')).toBe('mixed')
    await checkbox.trigger('click')
    await flushPromises()
    expect(vi.mocked(pikpakApi.fileList).mock.lastCall?.[0]).toBe(child.file_id)
    expect(new Set(store.selectedFiles.keys())).toEqual(new Set([first.file_id, second.file_id]))
    expect(checkbox.attributes('aria-checked')).toBe('true')
  } finally {
    wrapper.unmount()
  }
})

const inheritedSelectionScenarios = [
  { scenario: 'nested scan completed', pending: false, moved: false },
  { scenario: 'nested scan pending', pending: true, moved: false },
  { scenario: 'file moved before reselecting', pending: false, moved: true },
]

it.each(inheritedSelectionScenarios)(
  'publishes the expected files after an inherited selection changes ($scenario)',
  async ({ pending, moved }) => {
    const store = usePikpakStore()
    store.authStatus = { logged_in: true, state: 'logged_in' } as never
    const parent = { file_id: 'parent', name: 'Parent', is_dir: true, size_bytes: 0 }
    const middle = { ...parent, file_id: 'middle', name: 'Middle' }
    const nested = { ...parent, file_id: 'nested', name: 'Nested' }
    const file = { file_id: 'original', name: 'original.mp4', is_dir: false, size_bytes: 1, parent_id: middle.file_id }
    const later = { ...file, file_id: 'later', parent_id: nested.file_id }
    const sibling = { ...file, file_id: 'sibling', parent_id: parent.file_id }
    const single = { ...file, file_id: 'single', parent_id: middle.file_id }
    const folders = new Map<string, PikPakFileItem[]>([
      ['', [parent]],
      [parent.file_id, [middle, sibling]],
      [middle.file_id, [file]],
      [nested.file_id, [later]],
    ])
    let releaseNested!: () => void
    const pauseNested = new Promise<void>((resolve) => {
      releaseNested = resolve
    })
    vi.mocked(pikpakApi.fileList).mockImplementation(async (folderId) => {
      if (pending && folderId === nested.file_id) await pauseNested
      return { data: { items: folders.get(folderId ?? '') ?? [] } } as never
    })
    vi.mocked(pikpakApi.inspect).mockResolvedValueOnce({
      data: { accessible: true, has_write_permission: true },
    } as never)
    vi.mocked(pikpakApi.publish).mockResolvedValueOnce({ data: { task_id: 'published' } } as never)
    vi.mocked(dialog.warning).mockReturnValue({ destroy: vi.fn() } as never)

    const wrapper = mount(PikPakPublishView, {
      global: {
        stubs: {
          PikPakAuthCard: true,
          PikPakSpeedDashboard: true,
          PublishConfigSharedSection: true,
        },
      },
    })
    const checkbox = (index = 0) => wrapper.get('.file-list').findAllComponents(NCheckbox)[index]
    const enterFirstFolder = async () => {
      await wrapper.get('.file-row-trigger').trigger('click')
      await flushPromises()
    }
    try {
      await flushPromises()
      await checkbox().trigger('click')
      await flushPromises()
      expect(new Set(store.selectedFiles.keys())).toEqual(new Set([file.file_id, sibling.file_id]))

      folders.set(middle.file_id, [nested, file, single])
      store.clearCache()
      await flushPromises()
      await enterFirstFolder()
      await enterFirstFolder()
      await checkbox(2).trigger('click')
      await checkbox().trigger('click')
      await flushPromises()
      expect(store.isSelected(later.file_id)).toBe(!pending)
      expect(store.isSelected(single.file_id)).toBe(true)

      await wrapper.findAll('.crumb')[1].trigger('click')
      await flushPromises()
      expect(checkbox().attributes('aria-checked')).toBe('true')
      await checkbox().trigger('click')
      releaseNested()
      await flushPromises()
      expect(checkbox().attributes('aria-checked')).toBe('false')
      expect([...store.selectedFiles.keys()]).toEqual([sibling.file_id])

      if (moved) {
        folders.set(middle.file_id, [nested, single])
        folders.set(parent.file_id, [middle, sibling, { ...file, parent_id: parent.file_id }])
        await wrapper.get('.tree-toolbar button').trigger('click')
        await flushPromises()
        expect(store.getBrowseFolderCoverage(middle.file_id).fileIds).toContain(file.file_id)
      }
      await checkbox().trigger('click')
      await flushPromises()
      const reselected = moved ? [later, single, sibling] : [file, later, single, sibling]
      expect(new Set(store.selectedFiles.keys())).toEqual(new Set(reselected.map((item) => item.file_id)))
      expect(checkbox().attributes('aria-checked')).toBe('true')
      if (!moved) await checkbox().trigger('click')
      const expectedIds = (moved ? reselected : [sibling]).map((item) => item.file_id).sort()

      wrapper.getComponent(PublishConfigSharedSection).vm.$emit('update:selectedTarget', 'target')
      await nextTick()
      const submit = wrapper.get('.btn-wrapper button:last-child')
      expect(submit.attributes('disabled')).toBeUndefined()
      await submit.trigger('click')
      await flushPromises()
      expect(pikpakApi.inspect).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ target_channel: 'target' }))
      expect(
        vi
          .mocked(pikpakApi.inspect)
          .mock.lastCall?.[0].remote_files?.map((item) => item.file_id)
          .sort(),
      ).toEqual(expectedIds)
      expect(dialog.warning).toHaveBeenCalledWith(expect.objectContaining({ title: '确认提交 PikPak 发布任务' }))
      const confirm = vi.mocked(dialog.warning).mock.lastCall?.[0].onPositiveClick
      await confirm?.(new MouseEvent('click'))
      expect(pikpakApi.publish).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ target_channel: 'target' }))
      expect(
        vi
          .mocked(pikpakApi.publish)
          .mock.lastCall?.[0].remote_files.map((item) => item.file_id)
          .sort(),
      ).toEqual(expectedIds)
    } finally {
      releaseNested()
      wrapper.unmount()
    }
  },
)

it('skips pruning on multi-page refresh and reconciles the refreshed folder after navigation', async () => {
  const store = usePikpakStore()
  store.authStatus = { logged_in: true } as never
  vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({ data: { items: [], next_page_token: null } } as never)

  const wrapper = shallowMount(PikPakFileBrowser)
  try {
    await flushPromises()
    const vm = wrapper.vm as unknown as {
      enterFolder: (item: PikPakFileItem) => Promise<void>
      navigateTo: (idx: number) => Promise<void>
      refreshCurrent: () => Promise<void>
    }

    const folderA: PikPakFileItem = { file_id: 'folder-a', name: 'Folder A', is_dir: true, size_bytes: 0 }
    const page1File: PikPakFileItem = {
      file_id: 'f-p1',
      name: 'p1.mp4',
      is_dir: false,
      size_bytes: 10,
      parent_id: 'folder-a',
    }
    const page2File: PikPakFileItem = {
      file_id: 'f-p2',
      name: 'p2.mp4',
      is_dir: false,
      size_bytes: 20,
      parent_id: 'folder-a',
    }
    const rootFile: PikPakFileItem = {
      file_id: 'f-root',
      name: 'root.mp4',
      is_dir: false,
      size_bytes: 30,
      parent_id: '',
    }

    vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({
      data: { items: [page1File], next_page_token: 'tok-2' },
    } as never)
    await vm.enterFolder(folderA)
    store.toggleFile(page2File)
    store.toggleFile(rootFile)

    // Multi-page refresh: page 2 selection must NOT be pruned
    vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({
      data: { items: [page1File], next_page_token: 'tok-2' },
    } as never)
    await vm.refreshCurrent()
    expect(store.isSelected('f-p2')).toBe(true)

    // Navigate to root while single-page refresh of folderA is still pending
    let resolveFolderARefresh!: (v: unknown) => void
    vi.mocked(pikpakApi.fileList).mockImplementationOnce(
      () =>
        new Promise((r) => {
          resolveFolderARefresh = r
        }) as never,
    )
    const refreshPromise = vm.refreshCurrent()

    vi.mocked(pikpakApi.fileList).mockResolvedValueOnce({
      data: { items: [rootFile], next_page_token: null },
    } as never)
    await vm.navigateTo(0)

    // FolderA refresh completes with empty list; rootFile must stay selected while folderA selections prune
    resolveFolderARefresh({ data: { items: [], next_page_token: null } })
    await refreshPromise
    expect(store.isSelected('f-root')).toBe(true)
    expect(store.isSelected('f-p2')).toBe(false)
  } finally {
    wrapper.unmount()
  }
})
