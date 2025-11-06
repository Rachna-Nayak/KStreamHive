"use client"

import type { Topic } from "@/app/page"
import { Card, CardContent } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { CheckCircle2, XCircle, Clock, Activity } from "lucide-react"

interface TopicCardProps {
  topic: Topic
  onApprove?: () => void
  onReject?: () => void
  isPending?: boolean
}

export default function TopicCard({ topic, onApprove, onReject, isPending = false }: TopicCardProps) {
  const getStatusBadge = () => {
    switch (topic.status) {
      case "approved":
        return (
          <div className="flex items-center gap-2 rounded-full bg-lime-950/60 px-3 py-1 text-xs font-semibold text-lime-300 border border-lime-600/60">
            <CheckCircle2 className="h-4 w-4" />
            Approved
          </div>
        )
      case "active":
        return (
          <div className="flex items-center gap-2 rounded-full bg-emerald-950/60 px-3 py-1 text-xs font-semibold text-emerald-300 border border-emerald-600/60">
            <Activity className="h-4 w-4" />
            Active
          </div>
        )
      case "rejected":
        return (
          <div className="flex items-center gap-2 rounded-full bg-pink-950/60 px-3 py-1 text-xs font-semibold text-pink-300 border border-pink-600/60">
            <XCircle className="h-4 w-4" />
            Rejected
          </div>
        )
      default:
        return (
          <div className="flex items-center gap-2 rounded-full bg-cyan-950/60 px-3 py-1 text-xs font-semibold text-cyan-300 border border-cyan-600/60">
            <Clock className="h-4 w-4" />
            Pending
          </div>
        )
    }
  }

  const getNeonBorderAnimation = () => {
    switch (topic.status) {
      case "approved":
        return "animate-neon-lime"
      case "active":
        return "animate-neon-purple"
      case "rejected":
        return "animate-neon-pink"
      default:
        return "animate-neon-cyan"
    }
  }

  const formatDate = (date: string) => {
    return new Date(date).toLocaleDateString("en-US", {
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
    })
  }

  return (
    <Card
      className={`border-2 bg-slate-950/50 backdrop-blur-sm transition-all duration-300 hover:shadow-lg animate-slide-in overflow-hidden ${getNeonBorderAnimation()}`}
    >
      <CardContent className="p-6">
        <div className="flex flex-col gap-4 sm:flex-row sm:items-start sm:justify-between">
          <div className="flex-1 space-y-2">
            <div className="flex flex-wrap items-center gap-3">
              <h3 className="text-lg font-semibold text-cyan-100">{topic.topic_name}</h3>
              {getStatusBadge()}
            </div>
            <p className="text-sm text-cyan-200/70">{topic.description}</p>
            <div className="flex flex-wrap gap-4 text-xs text-cyan-300/60">
              <span>📅 {formatDate(topic.created_at)}</span>
              {topic.subscriber_count !== undefined && topic.subscriber_count > 0 && (
                <span>👥 {topic.subscriber_count} subscribers</span>
              )}
            </div>
          </div>

          {isPending && onApprove && onReject && (
            <div className="flex gap-2 sm:flex-col">
              <Button
                onClick={onApprove}
                variant="default"
                size="sm"
                className="flex-1 gap-2 bg-lime-600 hover:bg-lime-500 text-black font-semibold border border-lime-400/60 animate-neon-lime"
              >
                <CheckCircle2 className="h-4 w-4" />
                Approve
              </Button>
              <Button
                onClick={onReject}
                variant="outline"
                size="sm"
                className="flex-1 gap-2 border-pink-500/60 text-pink-300 hover:bg-pink-950/50 bg-transparent hover:border-pink-400/80 font-semibold animate-neon-pink"
              >
                <XCircle className="h-4 w-4" />
                Reject
              </Button>
            </div>
          )}
        </div>
      </CardContent>
    </Card>
  )
}

export { TopicCard }
