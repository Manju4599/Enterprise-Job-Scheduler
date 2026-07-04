'use client'

import { useCallback, useEffect, useState } from 'react'

const API = process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:8000'

interface Job {
  id: string
  idempotency_key: string
  status: string
  queue_id: string
}

interface DAGData {
  job_id: string
  nodes: { id: string; status: string; idempotency_key: string }[]
  edges: { parent_id: string; child_id: string }[]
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

export default function DAGPage() {
  const [jobs, setJobs] = useState<Job[]>([])
  const [selectedJobId, setSelectedJobId] = useState('')
  const [dag, setDag] = useState<DAGData | null>(null)
  const [loading, setLoading] = useState(false)

  useEffect(() => {
    fetch(`${API}/api/v1/jobs?limit=50`)
      .then(r => r.json())
      .then(setJobs)
      .catch(() => {})
  }, [])

  const loadDAG = useCallback(async (jobId: string) => {
    if (!jobId) return
    setLoading(true)
    setDag(null)
    try {
      const res = await fetch(`${API}/api/v1/jobs/${jobId}/dag`)
      if (res.ok) setDag(await res.json())
    } catch {}
    setLoading(false)
  }, [])

  useEffect(() => {
    if (selectedJobId) loadDAG(selectedJobId)
  }, [selectedJobId, loadDAG])

  // Simple tree layout: compute positions
  const layout = useCallback((dag: DAGData) => {
    const nodeMap: Record<string, { id: string; status: string; idempotency_key: string; x: number; y: number; level: number }> = {}

    // Compute levels (topological sort approximation)
    const inDegree: Record<string, number> = {}
    dag.nodes.forEach(n => { inDegree[n.id] = 0 })
    dag.edges.forEach(e => { inDegree[e.child_id] = (inDegree[e.child_id] || 0) + 1 })

    const levels: string[][] = []
    const queue = dag.nodes.filter(n => (inDegree[n.id] || 0) === 0).map(n => n.id)
    const visited = new Set<string>()

    let level = 0
    let current = queue
    while (current.length > 0) {
      levels.push(current)
      const next: string[] = []
      current.forEach(nid => {
        visited.add(nid)
        dag.edges
          .filter(e => e.parent_id === nid)
          .forEach(e => {
            if (!visited.has(e.child_id)) next.push(e.child_id)
          })
      })
      current = [...new Set(next)]
      level++
    }

    // Remaining (cycles)
    dag.nodes.forEach(n => {
      if (!visited.has(n.id)) levels.push([n.id])
    })

    // Assign x/y positions
    const W = 200, H = 120
    levels.forEach((lvl, li) => {
      lvl.forEach((nid, ni) => {
        const node = dag.nodes.find(n => n.id === nid)!
        nodeMap[nid] = {
          ...node,
          x: li * W + 60,
          y: ni * H + 60 - (lvl.length - 1) * H / 2 + 200,
          level: li,
        }
      })
    })

    return nodeMap
  }, [])

  const nodeMap = dag ? layout(dag) : {}
  const maxX = Math.max(...Object.values(nodeMap).map(n => n.x), 400)
  const maxY = Math.max(...Object.values(nodeMap).map(n => n.y), 300)

  return (
    <div className="animate-fade-in">
      {/* Header */}
      <div className="mb-4">
        <h1 className="text-terminal-cyan text-lg font-bold flex items-center gap-2">
          <span>⬡</span>
          <span>DAG Workflow Visualizer</span>
        </h1>
        <p className="text-terminal-muted text-xs mt-1">
          Inspect job dependency graphs. Child jobs execute only after all parent jobs COMPLETE.
        </p>
      </div>

      {/* Controls */}
      <div className="panel mb-4">
        <div className="panel-header">
          <span className="dot bg-terminal-cyan" />
          <span className="text-xs text-terminal-muted">dag.explorer — select anchor job</span>
        </div>
        <div className="p-4 flex items-center gap-3">
          <div className="flex-1">
            <label className="text-terminal-muted text-xs block mb-1">SELECT JOB</label>
            <select
              value={selectedJobId}
              onChange={e => setSelectedJobId(e.target.value)}
              className="w-full bg-terminal-bg border border-terminal-border2 text-terminal-text text-xs rounded px-2 py-1.5 font-mono outline-none focus:border-terminal-cyan"
            >
              <option value="">— choose a job to explore its DAG —</option>
              {jobs.map(j => (
                <option key={j.id} value={j.id}>
                  {j.id.slice(0, 8)}… · {j.idempotency_key} · {j.status}
                </option>
              ))}
            </select>
          </div>
          <div className="text-xs text-terminal-muted">
            {dag ? (
              <span>
                <span className="text-terminal-cyan font-bold">{dag.nodes.length}</span> nodes ·{' '}
                <span className="text-terminal-purple font-bold">{dag.edges.length}</span> edges
              </span>
            ) : 'No DAG loaded'}
          </div>
        </div>
      </div>

      {/* DAG canvas */}
      <div className="panel">
        <div className="panel-header">
          <span className="dot bg-terminal-green" />
          <span className="text-xs text-terminal-muted">dag.canvas</span>
          <span className="ml-auto text-terminal-dim text-xs">
            → edges show execution dependencies
          </span>
        </div>
        <div className="overflow-auto" style={{ background: '#090D16' }}>
          {loading ? (
            <div className="flex items-center justify-center py-24 text-terminal-muted text-xs animate-pulse">
              ⟳ Loading dependency graph…
            </div>
          ) : !dag || dag.nodes.length === 0 ? (
            <div className="flex flex-col items-center justify-center py-24 text-terminal-muted">
              <span className="text-4xl mb-3">⬡</span>
              <span className="text-xs">
                {selectedJobId ? 'This job has no dependencies.' : 'Select a job to visualize its DAG.'}
              </span>
              <span className="text-xs text-terminal-dim mt-1">
                Dispatch jobs with <code className="text-terminal-cyan">dependencies: [parent_id]</code> to build graphs.
              </span>
            </div>
          ) : (
            <svg
              width={maxX + 200}
              height={maxY + 120}
              style={{ minHeight: 360, display: 'block' }}
            >
              {/* Grid background */}
              <defs>
                <pattern id="grid" width="40" height="40" patternUnits="userSpaceOnUse">
                  <path d="M 40 0 L 0 0 0 40" fill="none" stroke="#161B22" strokeWidth="0.5" />
                </pattern>
                <marker id="arrow" markerWidth="8" markerHeight="6" refX="8" refY="3" orient="auto">
                  <path d="M0,0 L8,3 L0,6 Z" fill="#484F58" />
                </marker>
                <marker id="arrow-selected" markerWidth="8" markerHeight="6" refX="8" refY="3" orient="auto">
                  <path d="M0,0 L8,3 L0,6 Z" fill="#58A6FF" />
                </marker>
              </defs>
              <rect width="100%" height="100%" fill="url(#grid)" />

              {/* Edges */}
              {dag.edges.map((edge, i) => {
                const from = nodeMap[edge.parent_id]
                const to = nodeMap[edge.child_id]
                if (!from || !to) return null
                const isSelected = edge.parent_id === selectedJobId || edge.child_id === selectedJobId
                const mx = (from.x + to.x) / 2
                return (
                  <g key={i}>
                    <path
                      d={`M${from.x + 80},${from.y} C${mx + 60},${from.y} ${mx - 60},${to.y} ${to.x - 10},${to.y}`}
                      fill="none"
                      stroke={isSelected ? '#58A6FF' : '#21262D'}
                      strokeWidth={isSelected ? 2 : 1}
                      markerEnd={isSelected ? 'url(#arrow-selected)' : 'url(#arrow)'}
                      strokeDasharray={isSelected ? 'none' : '4 2'}
                    />
                  </g>
                )
              })}

              {/* Nodes */}
              {Object.values(nodeMap).map(node => {
                const color = STATUS_COLOR[node.status] ?? '#8B949E'
                const isAnchor = node.id === selectedJobId
                return (
                  <g key={node.id} transform={`translate(${node.x}, ${node.y - 28})`}>
                    {/* Node box */}
                    <rect
                      width={150}
                      height={56}
                      rx={6}
                      fill={isAnchor ? `${color}22` : '#0D1117'}
                      stroke={isAnchor ? color : '#21262D'}
                      strokeWidth={isAnchor ? 2 : 1}
                    />
                    {/* Status indicator */}
                    <circle
                      cx={12}
                      cy={14}
                      r={4}
                      fill={color}
                      style={{ filter: `drop-shadow(0 0 4px ${color}99)` }}
                    />
                    {/* Status text */}
                    <text x={22} y={18} fill={color} fontSize={9} fontFamily="monospace" fontWeight="600">
                      {node.status}
                    </text>
                    {/* Job ID */}
                    <text x={8} y={34} fill="#8B949E" fontSize={9} fontFamily="monospace">
                      {node.id.slice(0, 8)}…{node.id.slice(-4)}
                    </text>
                    {/* Key */}
                    <text x={8} y={48} fill="#484F58" fontSize={8} fontFamily="monospace">
                      {node.idempotency_key.slice(0, 20)}{node.idempotency_key.length > 20 ? '…' : ''}
                    </text>
                  </g>
                )
              })}
            </svg>
          )}
        </div>

        {/* Legend */}
        <div className="p-3 border-t border-terminal-border flex flex-wrap gap-4">
          {Object.entries(STATUS_COLOR).map(([status, color]) => (
            <div key={status} className="flex items-center gap-1.5">
              <span className="w-2.5 h-2.5 rounded-full" style={{ background: color }} />
              <span className="text-terminal-dim text-xs">{status}</span>
            </div>
          ))}
          <div className="ml-auto text-terminal-dim text-xs">
            ── dashed = dependency edge · → solid = selected path
          </div>
        </div>
      </div>
    </div>
  )
}
