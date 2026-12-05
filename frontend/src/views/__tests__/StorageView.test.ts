import { expect, it, vi } from 'vitest'
import { flushPromises, shallowMount } from '@vue/test-utils'
import { createPinia, setActivePinia } from 'pinia'
import StorageView from '../StorageView.vue'
import { storageApi } from '@/api'
import { getStoragePreviewUrl } from '@/api/client'
import { useStorageStore } from '@/stores/storageStore'

vi.mock('@/api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/api/client')>()
  return {
    ...actual,
    getStoragePreviewUrl: vi.fn(async (path: string) => `/api/storage/preview/${path}?ticket=t1`),
    getStorageDownloadUrl: vi.fn(async (path: string) => `/api/storage/download/${path}?ticket=t1`),
  }
})

it('treats .m4v/.M4V files as previewable video and renders the existing video player', async () => {
  const pinia = createPinia()
  setActivePinia(pinia)
  const storage = useStorageStore()
  storage.files = [
    {
      abs_path: 'clip.m4v',
      rel_path: 'clip.m4v',
      file_name: 'clip.m4v',
      category: 'other',
      mime_type: 'application/octet-stream',
      mtime: 0,
      size_mb: 0,
      size_bytes: 1024,
    },
    {
      abs_path: 'sample.M4V',
      rel_path: 'sample.M4V',
      file_name: 'sample.M4V',
      category: 'other',
      mime_type: 'application/octet-stream',
      mtime: 0,
      size_mb: 0,
      size_bytes: 2048,
    },
  ]
  vi.spyOn(storage, 'loadOverview').mockResolvedValue(undefined)
  vi.spyOn(storage, 'loadMetrics').mockResolvedValue(undefined)
  vi.spyOn(storage, 'loadBreakpoints').mockResolvedValue(undefined)
  vi.spyOn(storage, 'loadFiles').mockResolvedValue(undefined)

  const wrapper = shallowMount(StorageView, {
    global: {
      plugins: [pinia],
      stubs: {
        RouterLink: { template: '<a><slot /></a>' },
        Modal: { template: '<div v-if="show"><slot /></div>', props: ['show'] },
        Button: { template: '<button><slot /></button>' },
      },
    },
  })

  expect(getStoragePreviewUrl).not.toHaveBeenCalled()
  const previewButtons = wrapper.findAll('tbody .action-cell button').filter((button) => button.text().includes('预览'))
  expect(previewButtons).toHaveLength(2)

  await previewButtons[0].trigger('click')
  await flushPromises()
  expect(getStoragePreviewUrl).toHaveBeenNthCalledWith(1, 'clip.m4v')
  expect(wrapper.find('video.preview-video-player').attributes('src')).toBe('/api/storage/preview/clip.m4v?ticket=t1')

  await previewButtons[1].trigger('click')
  await flushPromises()
  expect(getStoragePreviewUrl).toHaveBeenNthCalledWith(2, 'sample.M4V')
  expect(wrapper.find('video.preview-video-player').attributes('src')).toBe('/api/storage/preview/sample.M4V?ticket=t1')

  wrapper.unmount()
  vi.restoreAllMocks()
})

it('falls back to overview space info when loadMetrics fails', async () => {
  const pinia = createPinia()
  setActivePinia(pinia)
  const storage = useStorageStore()
  storage.overview.disk_total_bytes = 100 * 1024 ** 3
  storage.overview.disk_used_bytes = 40 * 1024 ** 3
  storage.overview.disk_free_bytes = 60 * 1024 ** 3
  storage.overview.effective_free_bytes = 60 * 1024 ** 3
  storage.overview.disk_used_percent = 40

  vi.spyOn(storage, 'loadOverview').mockResolvedValue(undefined)
  vi.spyOn(storageApi, 'getMetrics').mockRejectedValueOnce(new Error('metrics endpoint unavailable'))
  vi.spyOn(storage, 'loadBreakpoints').mockResolvedValue(undefined)
  vi.spyOn(storage, 'loadFiles').mockResolvedValue(undefined)

  const wrapper = shallowMount(StorageView, {
    global: {
      plugins: [pinia],
      stubs: {
        RouterLink: { template: '<a><slot /></a>' },
        Modal: { template: '<div v-if="show"><slot /></div>', props: ['show'] },
        Button: { template: '<button><slot /></button>' },
      },
    },
  })

  await flushPromises()

  expect(storage.metricsError).toBeTruthy()
  expect(wrapper.text()).toContain('60 GB')
  expect(wrapper.text()).toContain('40%')

  wrapper.unmount()
  vi.restoreAllMocks()
})
