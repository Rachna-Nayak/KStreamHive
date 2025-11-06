"use client"

import { Card, CardContent } from "@/components/ui/card"

interface Stats {
  total: number
  pending: number
  approved: number
  active?: number
  rejected: number
}

interface StatsOverviewProps {
  stats: Stats
}

export default function StatsOverview({ stats }: StatsOverviewProps) {
  const statCards = [
    {
      label: "Total Requests",
      value: stats.total,
      color: "bg-slate-950/50 text-purple-300 border-purple-600/60 hover:border-purple-400/80",
      icon: "📊",
      animation: "animate-neon-purple",
    },
    {
      label: "Pending",
      value: stats.pending,
      color: "bg-slate-950/50 text-cyan-300 border-cyan-600/60 hover:border-cyan-400/80",
      icon: "⏳",
      animation: "animate-neon-cyan",
    },
    {
      label: "Approved",
      value: stats.approved,
      color: "bg-slate-950/50 text-lime-300 border-lime-600/60 hover:border-lime-400/80",
      icon: "✅",
      animation: "animate-neon-lime",
    },
    {
      label: "Active",
      value: stats.active || 0,
      color: "bg-slate-950/50 text-emerald-300 border-emerald-600/60 hover:border-emerald-400/80",
      icon: "🚀",
      animation: "animate-neon-purple",
    },
    {
      label: "Rejected",
      value: stats.rejected,
      color: "bg-slate-950/50 text-pink-300 border-pink-600/60 hover:border-pink-400/80",
      icon: "❌",
      animation: "animate-neon-pink",
    },
  ]

  return (
    <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-5">
      {statCards.map((stat) => (
        <Card key={stat.label} className={`border-2 transition-all ${stat.color} ${stat.animation}`}>
          <CardContent className="p-6">
            <div className="flex items-center justify-between">
              <div>
                <p className="text-sm font-medium opacity-75">{stat.label}</p>
                <p className="mt-2 text-3xl font-bold">{stat.value}</p>
              </div>
              <span className="text-4xl">{stat.icon}</span>
            </div>
          </CardContent>
        </Card>
      ))}
    </div>
  )
}
