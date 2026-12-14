import type { VolumeGap } from '@/api/gen/types.gen'

export function needsUpload(gap: VolumeGap) {
  return !gap.pending && !gap.assembly && !gap.waiting && !gap.directory
}

export function volumeStatus(gaps: VolumeGap[], drawer = false) {
  if (gaps.some((gap) => gap.pending)) return drawer ? '分卷回执待核对' : '回执待核对'
  if (gaps.some((gap) => gap.assembly)) return '组装待处理'
  if (gaps.some(needsUpload)) return '部分完成，待补传'
  if (gaps.some((gap) => gap.directory)) return '目录待更新'
  return '已有媒体，等待验证'
}
