'use client'

import { useEffect, useRef } from 'react'

interface Job {
  id: string
  queue_id: string
  idempotency_key: string
  status: string
  retry_count: number
  max_retries: number
  backoff_strategy: string
  run_at: string
  trace_id: string | null
  error_message: string | null
  created_at: string
  updated_at: string
  payload: Record<string, unknown>
}

const STATUS_SYMBOL: Record<string, string> = {
  QUEUED:    '○',
  SCHEDULED: '◷',
  CLAIMED:   '◐',
  RUNNING:   '◉',
  COMPLETED: '●',
  FAILED:    '✗',
  DEAD:      '☠',
}

const STATUS_COLOR: Record<string, string> = {
  QUEUED:    '#58A6FF',
  SCHEDULED: '#BC8CFF',
  CLAIMED:   '#FFA657',
  RUNNING:   '#E3B341',
  COMPLETED: '#39D353',
  FAILED:    '#F85149',
  DEAD:      '#484F58',
}

function fmtTime(iso: string) {
  try {
    return new Date(iso).toLocaleTimeString('en-US', {
      hour12: false,
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    })
  } catch {
    return iso
  }
}

function fmtElapsed(iso: string) {
  const diff = Date.now() - new Date(iso).getTime()
  if (diff < 1000) return 'just now'
  if (diff < 60000) return `${Math.floor(diff / 1000)}s ago`
  if (diff < 3600000) return `${Math.floor(diff / 60000)}m ago`
  return `${Math.floor(diff / 3600000)}h ago`
}

export default function LifecycleStream({ jobs }: { jobs: Job[] }) {
  const scrollRef = useRef<HTMLDivElement>(null)

  // Auto-scroll to top when new jobs arrive (newest first)
  useEffect(() => {
    if (scrollRef.current) {
      scrollRef.current.scrollTop = 0
    }
  }, [jobs.length])

  return (
    <div className="panel h-full flex flex-col">
      <div className="panel-header justify-between">
        <div className="flex items-center gap-2">
          <span className="dot bg-terminal-yellow" />
          <span className="text-xs text-terminal-muted">
            execution_lifecycle.stream — live transitions
          </span>
        </div>
        <div className="flex items-center gap-3 text-xs text-terminal-muted">
          <span className="animate-pulse text-terminal-green">▶ STREAMING</span>
          <span className="text-terminal-dim">{jobs.length} records</span>
        </div>
      </div>

      {/* Column headers */}
      <div
        className="px-3 py-2 border-b border-terminal-border2 text-terminal-muted text-xs flex gap-3"
        style={{ letterSpacing: '0.08em' }}
      >
        <span className="w-20 flex-shrink-0">TIME</span>
        <span className="w-8 flex-shrink-0">ST</span>
        <span className="w-36 flex-shrink-0">JOB ID</span>
        <span className="w-24 flex-shrink-0">STATUS</span>
        <span className="w-16 flex-shrink-0">RETRY</span>
        <span className="flex-1">KEY</span>
        <span className="w-24 flex-shrink-0 text-right">ELAPSED</span>
      </div>

      {/* Scrollable stream */}
      <div
        ref={scrollRef}
        className="overflow-y-auto flex-1"
        style={{ maxHeight: '420px' }}
      >
        {jobs.length === 0 ? (
          <div className="flex flex-col items-center justify-center py-16 text-terminal-muted">
            <span className="text-2xl mb-2">⏳</span>
            <span className="text-xs">Awaiting job submissions…</span>
            <span className="text-xs mt-1 text-terminal-dim">
              POST /api/v1/jobs/dispatch to start
            </span>
          </div>
        ) : (
          <div className="font-mono">
            {jobs.map((job, idx) => {
              const color = STATUS_COLOR[job.status] ?? '#8B949E'
              const sym = STATUS_SYMBOL[job.status] ?? '?'
              return (
                <div
                  key={job.id}
                  className="flex items-center gap-3 px-3 py-1.5 border-b border-terminal-border hover:bg-terminal-border transition-colors text-xs"
                  style={{
                    animationDelay: `${idx * 20}ms`,
                    borderLeftWidth: idx === 0 ? '2px' : '0px',
                    borderLeftColor: idx === 0 ? color : 'transparent',
                    background: job.status === 'RUNNING'
                      ? 'rgba(227,179,65,0.04)'
                      : job.status === 'DEAD'
                      ? 'rgba(248,81,73,0.04)'
                      : 'transparent',
                  }}
                >
                  {/* Timestamp */}
                  <span className="text-terminal-dim w-20 flex-shrink-0 tabular-nums">
                    {fmtTime(job.updated_at)}
                  </span>

                  {/* Status symbol */}
                  <span
                    className="w-8 flex-shrink-0 text-center font-bold"
                    style={{
                      color,
                      textShadow: `0 0 8px ${color}66`,
                    }}
                  >
                    {sym}
                  </span>

                  {/* Job ID */}
                  <span className="text-terminal-muted w-36 flex-shrink-0 tabular-nums font-mono">
                    {job.id.slice(0, 8)}
                    <span className="text-terminal-dim">…{job.id.slice(-4)}</span>
                  </span>

                  {/* Status badge */}
                  <span className="w-24 flex-shrink-0">
                    <span
                      className="badge"
                      style={{
                        background: `${color}1a`,
                        color,
                        border: `1px solid ${color}44`,
                        fontSize: '10px',
                      }}
                    >
                      {job.status}
                    </span>
                  </span>

                  {/* Retry count */}
                  <span
                    className="w-16 flex-shrink-0 tabular-nums"
                    style={{
                      color: job.retry_count > 0
                        ? job.retry_count >= job.max_retries ? '#F85149' : '#E3B341'
                        : '#484F58',
                    }}
                  >
                    {job.retry_count}/{job.max_retries}
                  </span>

                  {/* Idempotency key */}
                  <span className="flex-1 text-terminal-muted truncate">
                    {job.idempotency_key}
                  </span>

                  {/* Elapsed */}
                  <span className="text-terminal-dim w-24 flex-shrink-0 text-right tabular-nums">
                    {fmtElapsed(job.updated_at)}
                  </span>
                </div>
              )
            })}

            {/* Blinking cursor at bottom */}
            <div className="px-3 py-1 text-terminal-dim text-xs">
              <span className="text-terminal-green">▋</span>
              <span className="ml-1 text-terminal-dim animate-pulse">
                auto-refreshing every 2s
              </span>
            </div>
          </div>
        )}
      </div>
    </div>
  )
}
