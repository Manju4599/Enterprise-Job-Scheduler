'use client'

import { useEffect, useState, useCallback } from 'react'
import StatusBanner from '@/components/StatusBanner'
import QueueMatrix from '@/components/QueueMatrix'
import LifecycleStream from '@/components/LifecycleStream'

const API = process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:8000'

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

export default function DashboardPage() {
  const [telemetry, setTelemetry] = useState<Telemetry | null>(null)
  const [jobs, setJobs] = useState<Job[]>([])
  const [lastUpdate, setLastUpdate] = useState<string>('')
  const [error, setError] = useState<string | null>(null)

  const fetchAll = useCallback(async () => {
    try {
      const [telRes, jobsRes] = await Promise.all([
        fetch(`${API}/api/v1/metrics/telemetry`),
        fetch(`${API}/api/v1/jobs?limit=60`),
      ])

      if (telRes.ok) setTelemetry(await telRes.json())
      if (jobsRes.ok) setJobs(await jobsRes.json())
      setLastUpdate(new Date().toLocaleTimeString('en-US', { hour12: false }))
      setError(null)
    } catch (e) {
      setError('Cannot connect to scheduler backend at ' + API)
    }
  }, [])

  useEffect(() => {
    fetchAll()
    const interval = setInterval(fetchAll, 2000)
    return () => clearInterval(interval)
  }, [fetchAll])

  return (
    <div className="space-y-4 animate-fade-in">
      {/* Connection error banner */}
      {error && (
        <div
          className="panel p-3 flex items-center gap-3"
          style={{ borderColor: '#F85149', background: 'rgba(248,81,73,0.08)' }}
        >
          <span className="text-terminal-red text-lg">⚠</span>
          <div>
            <div className="text-terminal-red text-xs font-semibold">BACKEND OFFLINE</div>
            <div className="text-terminal-muted text-xs">{error}</div>
          </div>
          <div className="ml-auto text-terminal-dim text-xs">
            Run: <code className="text-terminal-cyan">uvicorn main:app --reload</code>
          </div>
        </div>
      )}

      {/* Last update timestamp */}
      {lastUpdate && (
        <div className="flex justify-end text-xs text-terminal-dim">
          last sync: <span className="text-terminal-cyan ml-1">{lastUpdate}</span>
          <span className="ml-2 animate-pulse text-terminal-green">●</span>
        </div>
      )}

      {/* ── Panel 1: System Status Banner ─────────────── */}
      <StatusBanner telemetry={telemetry} />

      {/* ── Panels 2 & 3: Queue Matrix + Lifecycle ────── */}
      <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
        <QueueMatrix queues={telemetry?.queue_depths ?? []} />
        <LifecycleStream jobs={jobs} />
      </div>

      {/* ── Quick dispatch form ────────────────────────── */}
      <QuickDispatch onDispatched={fetchAll} />
    </div>
  )
}

/* ─── Quick Dispatch Widget ─────────────────────────────── */
function QuickDispatch({ onDispatched }: { onDispatched: () => void }) {
  const [queues, setQueues] = useState<{ id: string; name: string }[]>([])
  const [form, setForm] = useState({
    queue_id: '',
    idempotency_key: `job-${Date.now()}`,
    payload: '{"type": "demo", "data": "hello"}',
    max_retries: '3',
    backoff_strategy: 'EXPONENTIAL',
  })
  const [status, setStatus] = useState<'idle' | 'loading' | 'success' | 'error'>('idle')
  const [message, setMessage] = useState('')

  useEffect(() => {
    fetch(`${API}/api/v1/queues`)
      .then(r => r.json())
      .then(setQueues)
      .catch(() => {})
  }, [])

  const handleDispatch = async () => {
    if (!form.queue_id) { setMessage('Select a queue first'); setStatus('error'); return }
    let payload: Record<string, unknown>
    try { payload = JSON.parse(form.payload) } catch {
      setMessage('Invalid JSON payload'); setStatus('error'); return
    }
    setStatus('loading')
    try {
      const res = await fetch(`${API}/api/v1/jobs/dispatch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          queue_id: form.queue_id,
          idempotency_key: form.idempotency_key,
          payload,
          max_retries: parseInt(form.max_retries),
          backoff_strategy: form.backoff_strategy,
        }),
      })
      const data = await res.json()
      if (res.ok || res.status === 201) {
        setStatus('success')
        setMessage(`✔ Dispatched: ${data.id?.slice(0, 8)}… → ${data.status}`)
        setForm(f => ({ ...f, idempotency_key: `job-${Date.now()}` }))
        onDispatched()
      } else {
        setStatus('error')
        setMessage(data.detail?.message ?? data.detail ?? 'Dispatch failed')
      }
    } catch {
      setStatus('error')
      setMessage('Network error — backend offline?')
    }
    setTimeout(() => setStatus('idle'), 4000)
  }

  return (
    <div className="panel">
      <div className="panel-header">
        <span className="dot bg-terminal-purple" />
        <span className="text-xs text-terminal-muted">
          quick_dispatch.terminal — POST /api/v1/jobs/dispatch
        </span>
      </div>
      <div className="p-4 grid grid-cols-1 md:grid-cols-5 gap-3 items-end">
        {/* Queue select */}
        <div>
          <label className="text-terminal-muted text-xs block mb-1">QUEUE</label>
          <select
            value={form.queue_id}
            onChange={e => setForm(f => ({ ...f, queue_id: e.target.value }))}
            className="w-full bg-terminal-bg border border-terminal-border2 text-terminal-text text-xs rounded px-2 py-1.5 font-mono outline-none focus:border-terminal-cyan"
          >
            <option value="">— select queue —</option>
            {queues.map(q => (
              <option key={q.id} value={q.id}>{q.name}</option>
            ))}
          </select>
        </div>

        {/* Idempotency key */}
        <div>
          <label className="text-terminal-muted text-xs block mb-1">IDEMPOTENCY KEY</label>
          <input
            value={form.idempotency_key}
            onChange={e => setForm(f => ({ ...f, idempotency_key: e.target.value }))}
            className="w-full bg-terminal-bg border border-terminal-border2 text-terminal-text text-xs rounded px-2 py-1.5 font-mono outline-none focus:border-terminal-cyan"
          />
        </div>

        {/* Payload */}
        <div>
          <label className="text-terminal-muted text-xs block mb-1">PAYLOAD (JSON)</label>
          <input
            value={form.payload}
            onChange={e => setForm(f => ({ ...f, payload: e.target.value }))}
            className="w-full bg-terminal-bg border border-terminal-border2 text-terminal-text text-xs rounded px-2 py-1.5 font-mono outline-none focus:border-terminal-cyan"
          />
        </div>

        {/* Backoff + retries */}
        <div className="grid grid-cols-2 gap-2">
          <div>
            <label className="text-terminal-muted text-xs block mb-1">RETRIES</label>
            <input
              type="number" min={0} max={20}
              value={form.max_retries}
              onChange={e => setForm(f => ({ ...f, max_retries: e.target.value }))}
              className="w-full bg-terminal-bg border border-terminal-border2 text-terminal-text text-xs rounded px-2 py-1.5 font-mono outline-none focus:border-terminal-cyan"
            />
          </div>
          <div>
            <label className="text-terminal-muted text-xs block mb-1">BACKOFF</label>
            <select
              value={form.backoff_strategy}
              onChange={e => setForm(f => ({ ...f, backoff_strategy: e.target.value }))}
              className="w-full bg-terminal-bg border border-terminal-border2 text-terminal-text text-xs rounded px-2 py-1.5 font-mono outline-none focus:border-terminal-cyan"
            >
              <option>EXPONENTIAL</option>
              <option>LINEAR</option>
              <option>FIXED</option>
            </select>
          </div>
        </div>

        {/* Dispatch button */}
        <div className="flex flex-col gap-1">
          <button
            onClick={handleDispatch}
            disabled={status === 'loading'}
            className="px-4 py-1.5 rounded text-xs font-semibold transition-all duration-150 disabled:opacity-50"
            style={{
              background: status === 'success' ? '#39D353' : status === 'error' ? '#F85149' : '#58A6FF',
              color: '#0B0F19',
            }}
          >
            {status === 'loading' ? '⟳ Dispatching…' : '⚡ Dispatch Job'}
          </button>
          {message && (
            <div
              className="text-xs truncate"
              style={{ color: status === 'error' ? '#F85149' : '#39D353' }}
            >
              {message}
            </div>
          )}
        </div>
      </div>
    </div>
  )
}
