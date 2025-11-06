"use client"

import { Button } from "@/components/ui/button"
import { RefreshCw } from "lucide-react"

interface DashboardHeaderProps {
  lastRefresh: Date | null
  onRefresh: () => void
  autoRefresh: boolean
  onAutoRefreshChange: (value: boolean) => void
  isLoading: boolean
}

export default function DashboardHeader({
  lastRefresh,
  onRefresh,
  autoRefresh,
  onAutoRefreshChange,
  isLoading,
}: DashboardHeaderProps) {
  const formatTime = (date: Date | null) => {
    if (!date) return "Never"
    const now = new Date()
    const diff = now.getTime() - date.getTime()
    const seconds = Math.floor(diff / 1000)
    const minutes = Math.floor(seconds / 60)

    if (seconds < 60) return `${seconds}s ago`
    if (minutes < 60) return `${minutes}m ago`
    return `${Math.floor(minutes / 60)}h ago`
  }

  return (
    <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
      <div>
        <h1 className="text-4xl font-bold bg-gradient-to-r from-cyan-400 via-purple-400 to-pink-400 bg-clip-text text-transparent drop-shadow-lg">
          KAFKA ADMIN NEXUS
        </h1>
        <p className="mt-1 text-sm text-cyan-300/70">Content Request Management • Real-time Processing</p>
      </div>

      <div className="flex flex-wrap gap-3">
        <div className="flex items-center gap-2 rounded-lg border border-purple-600/60 bg-slate-950/50 px-3 py-2 animate-neon-purple">
          <span className="text-xs text-purple-300/70">Last sync:</span>
          <span className="text-sm font-medium text-purple-300">{formatTime(lastRefresh)}</span>
        </div>

        <label className="flex items-center gap-2 rounded-lg border border-cyan-600/60 bg-slate-950/50 px-3 py-2 cursor-pointer hover:border-cyan-400/80 transition-all animate-neon-cyan">
          <input
            type="checkbox"
            checked={autoRefresh}
            onChange={(e) => onAutoRefreshChange(e.target.checked)}
            className="rounded border-cyan-600/60 accent-cyan-400"
          />
          <span className="text-xs text-cyan-300">Auto-refresh</span>
        </label>

        <Button
          onClick={onRefresh}
          disabled={isLoading}
          variant="outline"
          size="sm"
          className="gap-2 bg-slate-950/50 border-pink-600/60 text-pink-300 hover:border-pink-400/80 hover:bg-pink-950/30 font-semibold animate-neon-pink"
        >
          <RefreshCw className={`h-4 w-4 ${isLoading ? "animate-spin" : ""}`} />
          Refresh
        </Button>
      </div>
    </div>
  )
}
