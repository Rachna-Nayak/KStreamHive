"use client"

import type { Topic } from "@/app/page"
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import { CheckCircle2, XCircle, Clock, Activity } from "lucide-react"

interface StatusTimelineProps {
  topics: Topic[]
}

export default function StatusTimeline({ topics }: StatusTimelineProps) {
  const recentChanges = [...topics]
    .sort((a, b) => new Date(b.updated_at || b.created_at).getTime() - new Date(a.updated_at || a.created_at).getTime())
    .slice(0, 6)

  const getIcon = (status: string) => {
    switch (status) {
      case "approved":
        return <CheckCircle2 className="h-5 w-5 text-lime-400 drop-shadow-lg" />
      case "active":
        return <Activity className="h-5 w-5 text-emerald-400 drop-shadow-lg" />
      case "rejected":
        return <XCircle className="h-5 w-5 text-pink-400 drop-shadow-lg" />
      default:
        return <Clock className="h-5 w-5 text-cyan-400 drop-shadow-lg" />
    }
  }

  const getStatusColor = (status: string) => {
    switch (status) {
      case "approved":
        return "bg-slate-950/50 border-lime-600/60 hover:border-lime-400/80 animate-neon-lime"
      case "active":
        return "bg-slate-950/50 border-emerald-600/60 hover:border-emerald-400/80 animate-neon-purple"
      case "rejected":
        return "bg-slate-950/50 border-pink-600/60 hover:border-pink-400/80 animate-neon-pink"
      default:
        return "bg-slate-950/50 border-cyan-600/60 hover:border-cyan-400/80 animate-neon-cyan"
    }
  }

  const formatTime = (date: string) => {
    const d = new Date(date)
    return d.toLocaleTimeString("en-US", {
      hour: "2-digit",
      minute: "2-digit",
    })
  }

  return (
    <Card className="border-2 border-purple-600/60 h-fit sticky top-8 bg-slate-950/50 backdrop-blur-sm animate-neon-purple">
      <CardHeader>
        <CardTitle className="text-base bg-gradient-to-r from-cyan-400 via-purple-400 to-pink-400 bg-clip-text text-transparent">
          ⚡ RECENT ACTIVITY
        </CardTitle>
      </CardHeader>
      <CardContent>
        {recentChanges.length === 0 ? (
          <p className="text-sm text-cyan-300/70">No activity yet</p>
        ) : (
          <div className="space-y-3">
            {recentChanges.map((topic, index) => (
              <div key={topic.topic_id} className="animate-fade-in-scale" style={{ animationDelay: `${index * 50}ms` }}>
                <div className={`flex gap-3 rounded-lg border-2 p-3 transition-all ${getStatusColor(topic.status)}`}>
                  <div className="flex-shrink-0">{getIcon(topic.status)}</div>
                  <div className="flex-1 min-w-0">
                    <p className="truncate text-sm font-medium text-cyan-100">{topic.topic_name}</p>
                    <p className="text-xs text-cyan-300/60 capitalize">{topic.status}</p>
                  </div>
                  <div className="flex-shrink-0 text-xs text-cyan-300/60 whitespace-nowrap">
                    {formatTime(topic.updated_at || topic.created_at)}
                  </div>
                </div>
              </div>
            ))}
          </div>
        )}
      </CardContent>
    </Card>
  )
}
