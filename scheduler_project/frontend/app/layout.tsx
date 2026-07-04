import type { Metadata } from 'next'
import './globals.css'

export const metadata: Metadata = {
  title: 'Enterprise Job Scheduler | Dashboard',
  description: 'Real-time telemetry dashboard for the Enterprise Distributed Job Scheduling Platform — monitor queue depths, job lifecycle transitions, and system performance.',
}

export default function RootLayout({
  children,
}: {
  children: React.ReactNode
}) {
  return (
    <html lang="en" className="dark">
      <head>
        <link
          href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@300;400;500;600;700&display=swap"
          rel="stylesheet"
        />
      </head>
      <body className="bg-terminal-bg text-terminal-text font-mono min-h-screen">
        {/* ── Top nav bar ───────────────────────────────── */}
        <header
          className="sticky top-0 z-50 border-b border-terminal-border"
          style={{ background: 'rgba(13,17,23,0.95)', backdropFilter: 'blur(8px)' }}
        >
          <div className="max-w-[1600px] mx-auto px-4 h-12 flex items-center justify-between">
            {/* Brand */}
            <div className="flex items-center gap-3">
              <div className="flex gap-1.5">
                <span className="w-3 h-3 rounded-full bg-red-500 opacity-80" />
                <span className="w-3 h-3 rounded-full bg-yellow-500 opacity-80" />
                <span className="w-3 h-3 rounded-full bg-green-500 opacity-80" />
              </div>
              <span className="text-terminal-muted text-xs">~/scheduler</span>
              <span className="text-terminal-dim">$</span>
              <span className="text-terminal-green text-xs font-semibold cursor">
                enterprise-job-scheduler
              </span>
            </div>

            {/* Nav links */}
            <nav className="flex items-center gap-1">
              {[
                { href: '/', label: '⌘ Dashboard' },
                { href: '/dlq', label: '⚠ DLQ' },
                { href: '/dag', label: '⬡ DAG' },
              ].map(({ href, label }) => (
                <a
                  key={href}
                  href={href}
                  className="px-3 py-1 rounded text-xs text-terminal-muted hover:text-terminal-text hover:bg-terminal-border transition-all duration-150"
                >
                  {label}
                </a>
              ))}
            </nav>

            {/* Live indicator */}
            <div className="flex items-center gap-2 text-xs text-terminal-muted">
              <span className="w-2 h-2 rounded-full bg-terminal-green animate-pulse-slow" />
              <span>LIVE</span>
              <span className="text-terminal-dim">|</span>
              <span>v1.0.0</span>
            </div>
          </div>
        </header>

        <main className="max-w-[1600px] mx-auto px-4 py-4">
          {children}
        </main>

        {/* Footer */}
        <footer className="border-t border-terminal-border mt-8 py-3 text-center text-terminal-dim text-xs">
          Enterprise Distributed Job Scheduler · Production Engine · PostgreSQL + FastAPI + Next.js
        </footer>
      </body>
    </html>
  )
}
