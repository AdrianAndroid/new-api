import { useCallback, useEffect, useMemo, useState } from 'react'

import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Spinner } from '@/components/ui/spinner'
import { Switch } from '@/components/ui/switch'
import { api } from '@/lib/api'

type LatticeTraceConfig = {
  enabled: boolean
  endpoint: string
  queue_size: number
  timeout_ms: number
  service_name: string
  auth_user: string
  has_auth_pass: boolean
  has_token: boolean
}

type LatticeTraceStats = {
  enabled: boolean
  endpoint: string
  service_name: string
  queue_size: number
  queued: number
  sent: number
  failed: number
  dropped: number
  last_success_at: number
  last_error?: string
  last_error_at: number
  latency_p50_ms: number
  latency_p95_ms: number
}

type ConfigResponse = {
  success: boolean
  data: {
    config: LatticeTraceConfig
    stats: LatticeTraceStats
    notice?: string
  }
}

function formatTs(ts: number) {
  if (!ts) return '—'
  const d = new Date(ts * 1000)
  return d.toLocaleString()
}

export function LatticeTraceSection() {
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
  const [probing, setProbing] = useState(false)
  const [message, setMessage] = useState<string>('')
  const [probeResult, setProbeResult] = useState<string>('')

  const [enabled, setEnabled] = useState(false)
  const [endpoint, setEndpoint] = useState('')
  const [queueSize, setQueueSize] = useState('2048')
  const [timeoutMs, setTimeoutMs] = useState('2000')
  const [serviceName, setServiceName] = useState('new-api')
  const [authUser, setAuthUser] = useState('')
  const [authPass, setAuthPass] = useState('')
  const [authToken, setAuthToken] = useState('')

  const [stats, setStats] = useState<LatticeTraceStats | null>(null)

  const applyConfig = useCallback((cfg: LatticeTraceConfig) => {
    setEnabled(cfg.enabled)
    setEndpoint(cfg.endpoint)
    setQueueSize(String(cfg.queue_size))
    setTimeoutMs(String(cfg.timeout_ms))
    setServiceName(cfg.service_name)
    setAuthUser(cfg.auth_user)
    setAuthPass('')
    setAuthToken('')
  }, [])

  const load = useCallback(async () => {
    const res = await api.get<ConfigResponse>('/api/lattice/trace/config')
    applyConfig(res.data.data.config)
    setStats(res.data.data.stats)
  }, [applyConfig])

  const refreshStats = useCallback(async () => {
    try {
      const res = await api.get<{ success: boolean; data: LatticeTraceStats }>(
        '/api/lattice/trace/status'
      )
      setStats(res.data.data)
    } catch {
      // 轮询失败不打扰用户
    }
  }, [])

  useEffect(() => {
    let alive = true
    load()
      .catch(() => {
        if (alive) setMessage('读取配置失败')
      })
      .finally(() => {
        if (alive) setLoading(false)
      })
    return () => {
      alive = false
    }
  }, [load])

  useEffect(() => {
    const timer = window.setInterval(refreshStats, 5000)
    return () => window.clearInterval(timer)
  }, [refreshStats])

  const handleSave = async () => {
    setSaving(true)
    setMessage('')
    try {
      const payload: Record<string, unknown> = {
        enabled,
        endpoint: endpoint.trim(),
        queue_size: Number(queueSize) || 2048,
        timeout_ms: Number(timeoutMs) || 2000,
        service_name: serviceName.trim() || 'new-api',
        auth_user: authUser.trim(),
      }
      if (authPass !== '') payload.auth_pass = authPass
      if (authToken !== '') payload.auth_token = authToken

      const res = await api.put<ConfigResponse>(
        '/api/lattice/trace/config',
        payload
      )
      applyConfig(res.data.data.config)
      setStats(res.data.data.stats)
      setMessage(res.data.data.notice || '已保存并立即生效')
    } catch (err: unknown) {
      const text =
        (err as { response?: { data?: { message?: string } } })?.response?.data
          ?.message ?? '保存失败'
      setMessage(text)
    } finally {
      setSaving(false)
    }
  }

  const handleProbe = async () => {
    setProbing(true)
    setProbeResult('')
    try {
      const res = await api.post<{
        success: boolean
        message?: string
        data?: { status: number; ok: boolean; latency_ms: number }
      }>('/api/lattice/trace/probe', {
        endpoint: endpoint.trim(),
        timeout_ms: Number(timeoutMs) || 2000,
        auth_user: authUser.trim(),
        auth_pass: authPass,
        auth_token: authToken,
      })
      if (res.data.success && res.data.data) {
        const { status, ok, latency_ms } = res.data.data
        setProbeResult(
          ok
            ? `连接成功：HTTP ${status}，往返 ${latency_ms} ms`
            : `端点可达但返回 HTTP ${status}（${latency_ms} ms）`
        )
      } else {
        setProbeResult(`连接失败：${res.data.message ?? '未知错误'}`)
      }
    } catch (err: unknown) {
      const text =
        (err as { response?: { data?: { message?: string } } })?.response?.data
          ?.message ?? '探测请求失败'
      setProbeResult(`连接失败：${text}`)
    } finally {
      setProbing(false)
    }
  }

  const health = useMemo(() => {
    if (!stats) return { label: '未知', variant: 'secondary' as const }
    if (!stats.enabled)
      return { label: '已关闭', variant: 'secondary' as const }
    if (stats.failed > 0 && stats.sent === 0)
      return { label: '未连通', variant: 'destructive' as const }
    if (stats.last_success_at > 0)
      return { label: '发送中', variant: 'default' as const }
    return { label: '待首次投递', variant: 'secondary' as const }
  }, [stats])

  if (loading) {
    return (
      <div className='text-muted-foreground flex items-center gap-2 py-8 text-sm'>
        <Spinner /> 正在读取 Lattice 追踪配置…
      </div>
    )
  }

  return (
    <div className='space-y-6'>
      <Card>
        <CardHeader>
          <CardTitle className='flex items-center gap-2'>
            Lattice 追踪
            <Badge variant={health.variant}>{health.label}</Badge>
          </CardTitle>
          <CardDescription>
            把每一次真实转发以 OTLP span 送到 shuttle；只发元数据，不含
            prompt 与回答正文。保存后立即生效，不需要重启容器。
          </CardDescription>
        </CardHeader>
        <CardContent className='space-y-4'>
          <div className='flex items-center justify-between rounded-lg border p-3'>
            <div className='space-y-1'>
              <Label htmlFor='lattice-enabled'>启用埋点</Label>
              <p className='text-muted-foreground text-xs'>
                关闭后网关不组装、不入队，零开销。
              </p>
            </div>
            <Switch
              id='lattice-enabled'
              checked={enabled}
              onCheckedChange={setEnabled}
            />
          </div>

          <div className='space-y-2'>
            <Label htmlFor='lattice-endpoint'>采集端点</Label>
            <Input
              id='lattice-endpoint'
              placeholder='http://172.17.0.1:50004/v1/traces'
              value={endpoint}
              onChange={(e) => setEndpoint(e.target.value)}
            />
            <p className='text-muted-foreground text-xs'>
              留空则不采集；必须以 http:// 或 https:// 开头。
            </p>
          </div>

          <div className='grid gap-4 md:grid-cols-3'>
            <div className='space-y-2'>
              <Label htmlFor='lattice-queue'>队列容量</Label>
              <Input
                id='lattice-queue'
                inputMode='numeric'
                value={queueSize}
                onChange={(e) => setQueueSize(e.target.value)}
              />
            </div>
            <div className='space-y-2'>
              <Label htmlFor='lattice-timeout'>上报超时（毫秒）</Label>
              <Input
                id='lattice-timeout'
                inputMode='numeric'
                value={timeoutMs}
                onChange={(e) => setTimeoutMs(e.target.value)}
              />
            </div>
            <div className='space-y-2'>
              <Label htmlFor='lattice-service'>服务名</Label>
              <Input
                id='lattice-service'
                value={serviceName}
                onChange={(e) => setServiceName(e.target.value)}
              />
            </div>
          </div>

          <div className='space-y-2 rounded-lg border p-3'>
            <div className='flex items-center gap-2'>
              <Label>采集端鉴权（预留）</Label>
              <Badge variant='outline'>shuttle 尚未启用校验</Badge>
            </div>
            <div className='grid gap-4 md:grid-cols-3'>
              <Input
                placeholder='Basic 用户名'
                value={authUser}
                onChange={(e) => setAuthUser(e.target.value)}
              />
              <Input
                type='password'
                placeholder='Basic 密码（留空不改）'
                value={authPass}
                onChange={(e) => setAuthPass(e.target.value)}
              />
              <Input
                type='password'
                placeholder='Bearer token（留空不改）'
                value={authToken}
                onChange={(e) => setAuthToken(e.target.value)}
              />
            </div>
          </div>

          <div className='flex flex-wrap items-center gap-3'>
            <Button onClick={handleSave} disabled={saving}>
              {saving && <Spinner className='mr-2' />} 保存并生效
            </Button>
            <Button
              variant='outline'
              onClick={handleProbe}
              disabled={probing || !endpoint.trim()}
            >
              {probing && <Spinner className='mr-2' />} 测试连接
            </Button>
            {message && (
              <span className='text-muted-foreground text-sm'>{message}</span>
            )}
          </div>
          {probeResult && (
            <p className='text-sm font-medium'>{probeResult}</p>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>运行状态</CardTitle>
          <CardDescription>
            进程内统计，重启清零；每 5 秒自动刷新。
          </CardDescription>
        </CardHeader>
        <CardContent className='space-y-4'>
          <div className='grid gap-4 sm:grid-cols-2 lg:grid-cols-4'>
            <StatItem label='已发送' value={stats?.sent ?? 0} />
            <StatItem label='失败' value={stats?.failed ?? 0} />
            <StatItem label='丢弃（队列满）' value={stats?.dropped ?? 0} />
            <StatItem
              label='队列水位'
              value={`${stats?.queued ?? 0} / ${stats?.queue_size ?? 0}`}
            />
          </div>
          <div className='grid gap-4 sm:grid-cols-2'>
            <InfoItem
              label='最近一次成功投递'
              value={formatTs(stats?.last_success_at ?? 0)}
            />
            <InfoItem
              label='发送耗时 p50 / p95'
              value={`${stats?.latency_p50_ms ?? 0} ms / ${stats?.latency_p95_ms ?? 0} ms`}
            />
          </div>
          {stats?.last_error && (
            <div className='rounded-lg border border-destructive/40 bg-destructive/5 p-3 text-sm'>
              <span className='font-medium'>最近错误：</span>
              {stats.last_error}
              <span className='text-muted-foreground ml-2'>
                （{formatTs(stats.last_error_at)}）
              </span>
            </div>
          )}
        </CardContent>
      </Card>
    </div>
  )
}

function StatItem({ label, value }: { label: string; value: number | string }) {
  return (
    <div className='rounded-lg border p-3'>
      <div className='text-muted-foreground text-xs'>{label}</div>
      <div className='mt-1 text-xl font-semibold tabular-nums'>{value}</div>
    </div>
  )
}

function InfoItem({ label, value }: { label: string; value: string }) {
  return (
    <div className='rounded-lg border p-3'>
      <div className='text-muted-foreground text-xs'>{label}</div>
      <div className='mt-1 text-sm font-medium'>{value}</div>
    </div>
  )
}
