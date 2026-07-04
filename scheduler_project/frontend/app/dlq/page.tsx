'use client'

import { useEffect, useState, useCallback } from 'react'

const API = process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:8000'

interface DLQJob {
  id: string
  queue_id: string
  idempotency_key: string
  payload: Record<string, unknown>
  retry_count: number
  max_retries: number
  error_message: string | null
  created_at: string
  updated_at: string
}

interface AISummary {
  job_id: string
  status: string
  error_message: string | null
  summary: string
  probable_cause: string
  recommended_fix: string
  confidence: string
}

function fmtTime(iso: string) {
  return new Date(iso).toLocaleString('en-US', { hour12: false })
}

export default function DLQPage() {
  const [jobs, setJobs] = useState<DLQJob[]>([])
  const [selected, setSelected] = useState<DLQJob | null>(null)
  const [aiSummary, setAiSummary] = useState<AISummary | null>(null)
  const [editPayload, setEditPayload] = useState('')
  const [editMode, setEditMode] = useState(false)
  const [actionStatus, setActionStatus] = useState<Record<string, string>>({})
  const [loading, setLoading] = useState(true)
  const [aiLoading, setAiLoading] = useState(false)

  const fetchDLQ = useCallback(async () => {
    try {
      const res = await fetch(`${API}/api/v1/dlq?limit=100`)
      if (res.ok) setJobs(await res.json())
    } catch {}
    finally { setLoading(false) }
  }, [])

  useEffect(() => {
    fetchDLQ()
    const t = setInterval(fetchDLQ, 5000)
    return () => clearInterval(t)
  }, [fetchDLQ])

  const selectJob = async (job: DLQJob) => {
    setSelected(job)
    setEditPayload(JSON.stringify(job.payload, null, 2))
    setEditMode(false)
    setAiSummary(null)
    // Load AI summary
    setAiLoading(true)
    try {
      const res = await fetch(`${API}/api/v1/jobs/${job.id}/ai-summary`)
      if (res.ok) setAiSummary(await res.json())
    } catch {}
    setAiLoading(false)
  }

  const replay = async (jobId: string) => {
    setActionStatus(s => ({ ...s, [jobId]: 'replaying' }))
    try {
      const res = await fetch(`${API}/api/v1/dlq/${jobId}/replay`, { method: 'POST' })
      if (res.ok) {
        setActionStatus(s => ({ ...s, [jobId]: 'replayed' }))
        fetchDLQ()
        if (selected?.id === jobId) setSelected(null)
      } else {
        setActionStatus(s => ({ ...s, [jobId]: 'error' }))
      }
    } catch {
      setActionStatus(s => ({ ...s, [jobId]: 'error' }))
    }
    setTimeout(() => setActionStatus(s => { const n = { ...s }; delete n[jobId]; return n }), 3000)
  }

  const savePayload = async () => {
    if (!selected) return
    let parsed: Record<string, unknown>
    try { parsed = JSON.parse(editPayload) } catch { alert('Invalid JSON'); return }
    const res = await fetch(`${API}/api/v1/dlq/${selected.id}/payload`, {
      method: 'PATCH',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ payload: parsed }),
    })
    if (res.ok) {
      const updated = await res.json()
      setSelected(updated)
      setEditMode(false)
      fetchDLQ()
    }
  }

  const confidenceColor = (c: string) =>
    c === 'HIGH' ? '#39D353' : c === 'MEDIUM' ? '#E3B341' : '#8B949E'

  return (
    <div className="animate-fade-in">
      {/* Header */}
      <div className="mb-4">
        <h1 className="text-terminal-red text-lg font-bold flex items-center gap-2">
          <span>☠</span>
          <span>Dead Letter Queue Console</span>
        </h1>
        <p className="text-terminal-muted text-xs mt-1">
          Inspect failed jobs, edit corrupted payloads, and replay into active pipelines.
        </p>
      </div>

      <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
        {/* ── Left: DLQ job list ─────────────────────────── */}
        <div className="panel">
          <div className="panel-header justify-between">
            <div className="flex items-center gap-2">
              <span className="dot bg-terminal-red" />
              <span className="text-xs text-terminal-muted">dead_letter_queue — {jobs.length} entries</span>
            </div>
            <span className="text-terminal-dim text-xs animate-pulse">auto-refresh 5s</span>
          </div>

          <div className="overflow-auto" style={{ maxHeight: '600px' }}>
            {loading ? (
              <div className="p-8 text-center text-terminal-muted text-xs animate-pulse">
                Loading DLQ entries…
              </div>
            ) : jobs.length === 0 ? (
              <div className="p-8 text-center text-terminal-muted text-xs">
                <div className="text-3xl mb-2">✓</div>
                No dead-letter jobs — system is healthy!
              </div>
            ) : (
              <table className="term-table">
                <thead>
                  <tr>
                    <th>Job ID</th>
                    <th>Key</th>
                    <th>Retries</th>
                    <th>Failed At</th>
                    <th>Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {jobs.map(job => (
                    <tr
                      key={job.id}
                      className={`cursor-pointer ${selected?.id === job.id ? 'bg-terminal-border2' : ''}`}
                      onClick={() => selectJob(job)}
                    >
                      <td>
                        <span className="text-terminal-red font-mono text-xs">
                          {job.id.slice(0, 8)}…
                        </span>
                      </td>
                      <td>
                        <span className="text-terminal-muted text-xs truncate max-w-[120px] block">
                          {job.idempotency_key}
                        </span>
                      </td>
                      <td>
                        <span className="text-terminal-red text-xs">
                          {job.retry_count}/{job.max_retries}
                        </span>
                      </td>
                      <td>
                        <span className="text-terminal-dim text-xs">
                          {fmtTime(job.updated_at)}
                        </span>
                      </td>
                      <td onClick={e => e.stopPropagation()}>
                        <button
                          onClick={() => replay(job.id)}
                          disabled={actionStatus[job.id] === 'replaying'}
                          className="px-2 py-0.5 rounded text-xs transition-all"
                          style={{
                            background: actionStatus[job.id] === 'replayed' ? '#39D35322'
                              : actionStatus[job.id] === 'error' ? '#F8514922'
                              : '#58A6FF22',
                            color: actionStatus[job.id] === 'replayed' ? '#39D353'
                              : actionStatus[job.id] === 'error' ? '#F85149'
                              : '#58A6FF',
                            border: `1px solid ${actionStatus[job.id] === 'replayed' ? '#39D35344'
                              : actionStatus[job.id] === 'error' ? '#F8514944'
                              : '#58A6FF44'}`,
                          }}
                        >
                          {actionStatus[job.id] === 'replaying' ? '⟳' :
                           actionStatus[job.id] === 'replayed' ? '✔ Replayed' :
                           actionStatus[job.id] === 'error' ? '✗ Error' : '▶ Replay'}
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        </div>

        {/* ── Right: Detail panel ─────────────────────────── */}
        {selected ? (
          <div className="space-y-4">
            {/* AI Summary */}
            <div className="panel">
              <div className="panel-header">
                <span className="dot bg-terminal-purple" />
                <span className="text-xs text-terminal-muted">
                  ai_failure_analysis — {selected.id.slice(0, 8)}…
                </span>
                {aiSummary && (
                  <span
                    className="ml-auto text-xs font-semibold"
                    style={{ color: confidenceColor(aiSummary.confidence) }}
                  >
                    {aiSummary.confidence} confidence
                  </span>
                )}
              </div>
              <div className="p-4">
                {aiLoading ? (
                  <div className="text-terminal-muted text-xs animate-pulse">
                    ⟳ Analyzing failure patterns…
                  </div>
                ) : aiSummary ? (
                  <div className="space-y-3">
                    <div>
                      <div className="text-terminal-purple text-xs uppercase tracking-widest mb-1">Summary</div>
                      <div className="text-terminal-text text-xs">{aiSummary.summary}</div>
                    </div>
                    <div>
                      <div className="text-terminal-yellow text-xs uppercase tracking-widest mb-1">Probable Cause</div>
                      <div className="text-terminal-muted text-xs">{aiSummary.probable_cause}</div>
                    </div>
                    <div>
                      <div className="text-terminal-green text-xs uppercase tracking-widest mb-1">Recommended Fix</div>
                      <div className="text-terminal-muted text-xs">{aiSummary.recommended_fix}</div>
                    </div>
                    {aiSummary.error_message && (
                      <div>
                        <div className="text-terminal-red text-xs uppercase tracking-widest mb-1">Raw Error</div>
                        <div
                          className="text-xs p-2 rounded font-mono text-terminal-red"
                          style={{ background: 'rgba(248,81,73,0.08)', border: '1px solid rgba(248,81,73,0.2)' }}
                        >
                          {aiSummary.error_message}
                        </div>
                      </div>
                    )}
                  </div>
                ) : (
                  <div className="text-terminal-dim text-xs">No AI summary available.</div>
                )}
              </div>
            </div>

            {/* Payload editor */}
            <div className="panel">
              <div className="panel-header justify-between">
                <div className="flex items-center gap-2">
                  <span className="dot bg-terminal-orange" />
                  <span className="text-xs text-terminal-muted">payload.editor</span>
                </div>
                <div className="flex items-center gap-2">
                  {editMode ? (
                    <>
                      <button
                        onClick={savePayload}
                        className="px-2 py-0.5 rounded text-xs"
                        style={{ background: '#39D35322', color: '#39D353', border: '1px solid #39D35344' }}
                      >
                        ✔ Save
                      </button>
                      <button
                        onClick={() => { setEditMode(false); setEditPayload(JSON.stringify(selected.payload, null, 2)) }}
                        className="px-2 py-0.5 rounded text-xs text-terminal-muted"
                        style={{ border: '1px solid #484F58' }}
                      >
                        Cancel
                      </button>
                    </>
                  ) : (
                    <button
                      onClick={() => setEditMode(true)}
                      className="px-2 py-0.5 rounded text-xs"
                      style={{ background: '#FFA65722', color: '#FFA657', border: '1px solid #FFA65744' }}
                    >
                      ✎ Edit
                    </button>
                  )}
                </div>
              </div>
              <div className="p-3">
                {editMode ? (
                  <textarea
                    value={editPayload}
                    onChange={e => setEditPayload(e.target.value)}
                    rows={8}
                    className="w-full bg-terminal-bg border border-terminal-cyan text-terminal-text text-xs font-mono rounded p-2 outline-none resize-y"
                    style={{ lineHeight: '1.6' }}
                  />
                ) : (
                  <pre
                    className="text-xs text-terminal-muted overflow-auto"
                    style={{ maxHeight: '200px', lineHeight: '1.6' }}
                  >
                    {JSON.stringify(selected.payload, null, 2)}
                  </pre>
                )}
              </div>

              {/* Replay button */}
              <div className="px-3 pb-3 flex gap-2">
                <button
                  onClick={() => replay(selected.id)}
                  className="flex-1 py-2 rounded text-xs font-semibold transition-all"
                  style={{ background: '#58A6FF', color: '#0B0F19' }}
                >
                  ▶ Replay Job
                </button>
                <a
                  href={`${API}/api/v1/jobs/${selected.id}/executions`}
                  target="_blank"
                  rel="noreferrer"
                  className="px-3 py-2 rounded text-xs text-terminal-muted border border-terminal-border2 hover:border-terminal-dim transition-all"
                >
                  View Executions ↗
                </a>
              </div>
            </div>
          </div>
        ) : (
          <div
            className="panel flex flex-col items-center justify-center"
            style={{ minHeight: '300px' }}
          >
            <span className="text-4xl mb-3">☠</span>
            <span className="text-terminal-muted text-xs">Select a dead job to inspect</span>
            <span className="text-terminal-dim text-xs mt-1">AI analysis · Payload editor · Replay</span>
          </div>
        )}
      </div>
    </div>
  )
}
