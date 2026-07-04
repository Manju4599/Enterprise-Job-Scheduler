'use client'

interface QueueDepth {
  queue_id: string
  queue_name: string
  depth: number
  priority: number
  status: string
  shard_id: string | null
}

function PriorityBar({ priority }: { priority: number }) {
  const pct = (priority / 100) * 100
  const color = priority >= 70 ? '#F85149' : priority >= 40 ? '#E3B341' : '#39D353'
  return (
    <div className="flex items-center gap-2">
      <div className="progress-bar w-20">
        <div
          className="progress-bar-fill"
          style={{ width: `${pct}%`, background: color }}
        />
      </div>
      <span style={{ color }} className="text-xs tabular-nums w-6 text-right">
        {priority}
      </span>
    </div>
  )
}

function DepthIndicator({ depth }: { depth: number }) {
  if (depth === 0) return <span className="text-terminal-dim text-xs">empty</span>
  const color = depth > 100 ? '#F85149' : depth > 20 ? '#E3B341' : '#39D353'
  return (
    <span style={{ color }} className="text-xs font-bold tabular-nums">
      {depth.toLocaleString()}
    </span>
  )
}

export default function QueueMatrix({ queues }: { queues: QueueDepth[] }) {
  const active = queues.filter(q => q.status === 'ACTIVE')
  const paused = queues.filter(q => q.status === 'PAUSED')
  const sharded = queues.filter(q => q.shard_id)
  const totalDepth = queues.reduce((a, b) => a + b.depth, 0)

  return (
    <div className="panel h-full">
      <div className="panel-header justify-between">
        <div className="flex items-center gap-2">
          <span className="dot bg-terminal-cyan" />
          <span className="text-xs text-terminal-muted">
            queue_performance.matrix — {queues.length} channels
          </span>
        </div>
        <div className="flex items-center gap-4 text-xs text-terminal-muted">
          <span>
            <span className="text-terminal-green font-semibold">{active.length}</span> active
          </span>
          <span>
            <span className="text-terminal-red font-semibold">{paused.length}</span> paused
          </span>
          <span>
            <span className="text-terminal-purple font-semibold">{sharded.length}</span> sharded
          </span>
          <span>
            depth: <span className="text-terminal-yellow font-semibold">{totalDepth}</span>
          </span>
        </div>
      </div>

      <div className="overflow-auto" style={{ maxHeight: '340px' }}>
        {queues.length === 0 ? (
          <div className="flex flex-col items-center justify-center py-12 text-terminal-muted">
            <span className="text-2xl mb-2">⬡</span>
            <span className="text-xs">No queues configured yet.</span>
            <span className="text-xs mt-1 text-terminal-dim">
              POST /api/v1/queues to create one.
            </span>
          </div>
        ) : (
          <table className="term-table">
            <thead>
              <tr>
                <th>Queue</th>
                <th>Status</th>
                <th>Priority</th>
                <th>Depth</th>
                <th>Shard</th>
                <th>Concurrency</th>
              </tr>
            </thead>
            <tbody>
              {queues
                .sort((a, b) => b.priority - a.priority)
                .map((q) => (
                  <tr key={q.queue_id} className="animate-fade-in">
                    <td>
                      <div className="flex items-center gap-2">
                        <span
                          className="w-2 h-2 rounded-full flex-shrink-0"
                          style={{
                            background: q.status === 'ACTIVE' ? '#39D353' : '#F85149',
                            boxShadow: q.status === 'ACTIVE' ? '0 0 6px #39D35355' : 'none',
                          }}
                        />
                        <span className="text-terminal-text font-medium">
                          {q.queue_name}
                        </span>
                      </div>
                      <div className="text-terminal-dim text-xs ml-4 mt-0.5 font-mono">
                        {q.queue_id.slice(0, 8)}…
                      </div>
                    </td>
                    <td>
                      <span className={`badge badge-${q.status}`}>
                        {q.status}
                      </span>
                    </td>
                    <td>
                      <PriorityBar priority={q.priority} />
                    </td>
                    <td>
                      <DepthIndicator depth={q.depth} />
                    </td>
                    <td>
                      {q.shard_id ? (
                        <span className="text-terminal-purple text-xs font-mono">
                          {q.shard_id}
                        </span>
                      ) : (
                        <span className="text-terminal-dim text-xs">—</span>
                      )}
                    </td>
                    <td>
                      <div className="flex items-center gap-2">
                        {/* Visual slot indicators */}
                        <div className="flex gap-0.5">
                          {Array.from({ length: Math.min(q.depth, 10) }).map((_, i) => (
                            <span
                              key={i}
                              className="w-1.5 h-3 rounded-sm"
                              style={{
                                background: q.status === 'ACTIVE'
                                  ? `rgba(57,211,83,${0.3 + (i / 10) * 0.7})`
                                  : '#484F58',
                              }}
                            />
                          ))}
                          {q.depth === 0 && (
                            <span className="text-terminal-dim text-xs">idle</span>
                          )}
                        </div>
                      </div>
                    </td>
                  </tr>
                ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  )
}
