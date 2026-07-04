'use client'

import { useEffect, useState } from 'react'

interface Telemetry {
  status_counts: { status: string; count: number }[]
  queue_depths: { queue_id: string; queue_name: string; depth: number; priority: number; status: string; shard_id: string | null }[]
  total_jobs: number
  throughput_last_minute: number
  p95_execution_ms: number
  active_workers: number
  cpu_percent: number
  memory_percent: number
}

const STATUS_COLORS: Record<string, string> = {
  QUEUED: '#58A6FF',
  SCHEDULED: '#BC8CFF',
  CLAIMED: '#FFA657',
  RUNNING: '#E3B341',
  COMPLETED: '#39D353',
  FAILED: '#F85149',
  DEAD: '#484F58',
}

function Bar({ value, max, color }: { value: number; max: number; color: string }) {
  const pct = max > 0 ? Math.min((value / max) * 100, 100) : 0
  return (
    <div className="progress-bar w-16">
      <div className="progress-bar-fill" style={{ width: `${pct}%`, background: color }} />
    </div>
  )
}

export default function StatusBanner({ telemetry }: { telemetry: Telemetry | null }) {
  const [uptime, setUptime] = useState(0)
  useEffect(() => {
    const t = setInterval(() => setUptime(s => s + 1), 1000)
    return () => clearInterval(t)
  }, [])

  const fmtUptime = (s: number) => {
    const h = Math.floor(s / 3600)
    const m = Math.floor((s % 3600) / 60)
    const sec = s % 60
    return `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:${String(sec).padStart(2, '0')}`
  }

  const totalActive = telemetry?.status_counts
    .filter(s => ['QUEUED', 'SCHEDULED', 'CLAIMED', 'RUNNING'].includes(s.status))
    .reduce((a, b) => a + b.count, 0) ?? 0

  const totalCompleted = telemetry?.status_counts
    .find(s => s.status === 'COMPLETED')?.count ?? 0

  const totalDead = telemetry?.status_counts
    .find(s => s.status === 'DEAD')?.count ?? 0

  return (
    <div className="panel animate-fade-in">
      <div className="panel-header">
        <span className="dot bg-terminal-green" />
        <span className="dot bg-terminal-yellow" />
        <span className="dot bg-terminal-red" />
        <span className="text-terminal-muted text-xs ml-2">
          system_status.monitor — Enterprise Distributed Job Scheduler
        </span>
        <span className="ml-auto text-terminal-dim text-xs">
          uptime: <span className="text-terminal-cyan">{fmtUptime(uptime)}</span>
        </span>
      </div>

      <div className="p-4">
        {/* System status line */}
        <div className="flex items-center gap-2 mb-4">
          <span className="text-terminal-green text-xs font-semibold">●</span>
          <span className="text-terminal-green text-sm font-semibold glow-green">
            OPERATIONAL
          </span>
          <span className="text-terminal-dim mx-2">|</span>
          <span className="text-terminal-muted text-xs">
            Multi-tenant · At-Least-Once · LISTEN/NOTIFY · Queue Sharding · Circuit Breaker
          </span>
        </div>

        {/* Metric cards row */}
        <div className="grid grid-cols-2 md:grid-cols-4 xl:grid-cols-8 gap-3">
          <MetricCard
            label="Total Jobs"
            value={String(telemetry?.total_jobs ?? '—')}
            color="#58A6FF"
            sub="all time"
          />
          <MetricCard
            label="Active"
            value={String(totalActive)}
            color="#E3B341"
            sub="in-flight"
            pulse={totalActive > 0}
          />
          <MetricCard
            label="Completed"
            value={String(totalCompleted)}
            color="#39D353"
            sub="successful"
          />
          <MetricCard
            label="DLQ"
            value={String(totalDead)}
            color={totalDead > 0 ? '#F85149' : '#484F58'}
            sub="dead letters"
          />
          <MetricCard
            label="Throughput"
            value={`${telemetry?.throughput_last_minute ?? 0}/min`}
            color="#BC8CFF"
            sub="completions"
          />
          <MetricCard
            label="P95 Latency"
            value={`${(telemetry?.p95_execution_ms ?? 0).toFixed(0)}ms`}
            color="#FFA657"
            sub="execution time"
          />
          <MetricCard
            label="Workers"
            value={String(telemetry?.active_workers ?? 0)}
            color="#39D353"
            sub="active threads"
            pulse={(telemetry?.active_workers ?? 0) > 0}
          />
          <MetricCard
            label="CPU"
            value={`${(telemetry?.cpu_percent ?? 0).toFixed(1)}%`}
            color={(telemetry?.cpu_percent ?? 0) > 80 ? '#F85149' : '#39D353'}
            sub={`mem ${(telemetry?.memory_percent ?? 0).toFixed(1)}%`}
          />
        </div>

        {/* Status distribution bar */}
        <div className="mt-4 pt-3 border-t border-terminal-border">
          <div className="text-xs text-terminal-muted mb-2">STATUS DISTRIBUTION</div>
          <div className="flex items-center gap-4 flex-wrap">
            {telemetry?.status_counts
              .sort((a, b) => b.count - a.count)
              .map(sc => (
                <div key={sc.status} className="flex items-center gap-2">
                  <span
                    className="badge"
                    style={{
                      background: `${STATUS_COLORS[sc.status]}22`,
                      color: STATUS_COLORS[sc.status] ?? '#8B949E',
                      border: `1px solid ${STATUS_COLORS[sc.status] ?? '#484F58'}44`,
                    }}
                  >
                    {sc.status}
                  </span>
                  <span className="text-terminal-text text-xs font-semibold">{sc.count}</span>
                  <Bar
                    value={sc.count}
                    max={telemetry.total_jobs || 1}
                    color={STATUS_COLORS[sc.status] ?? '#484F58'}
                  />
                </div>
              ))}
            {!telemetry && (
              <span className="text-terminal-muted text-xs animate-pulse">
                Connecting to scheduler engine…
              </span>
            )}
          </div>
        </div>
      </div>
    </div>
  )
}

function MetricCard({
  label, value, color, sub, pulse = false
}: {
  label: string; value: string; color: string; sub?: string; pulse?: boolean
}) {
  return (
    <div className="metric-card">
      <div className="text-terminal-muted text-xs uppercase tracking-widest mb-1">{label}</div>
      <div
        className={`text-lg font-bold tabular-nums leading-tight ${pulse ? 'animate-pulse-slow' : ''}`}
        style={{ color }}
      >
        {value}
      </div>
      {sub && <div className="text-terminal-dim text-xs mt-1">{sub}</div>}
    </div>
  )
}
