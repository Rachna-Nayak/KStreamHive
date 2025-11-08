"use client"

import type { Topic } from "@/app/page"
import { Card } from "@/components/ui/card"
import { TopicCard } from "./topic-card"

interface TopicsListProps {
  topics: Topic[]
  onDecide: (topicId: string | number, decision: "approved" | "rejected" | "active") => void
  loading: boolean
}

export default function TopicsList({ topics, onDecide, loading }: TopicsListProps) {
  const pendingTopics = topics.filter((t) => t.status === "pending")
  const decidedTopics = topics.filter((t) => t.status !== "pending")

  return (
    <div className="space-y-6">
      {/* Pending Topics Section */}
      <div className="space-y-4">
        <div className="flex items-center justify-between">
          <h2 className="text-xl font-semibold text-foreground">Pending Approvals</h2>
          {pendingTopics.length > 0 && (
            <span className="inline-block rounded-full bg-yellow-100 px-3 py-1 text-xs font-semibold text-yellow-800 dark:bg-yellow-950 dark:text-yellow-200">
              {pendingTopics.length} waiting
            </span>
          )}
        </div>

        {pendingTopics.length === 0 ? (
          <Card className="p-12 text-center">
            <p className="text-muted-foreground">No pending approvals. All caught up! 🎉</p>
          </Card>
        ) : (
          <div className="space-y-3">
            {pendingTopics.map((topic) => (
              <TopicCard
                key={topic.topic_id}
                topic={topic}
                onApprove={() => onDecide(topic.topic_id, "approved")}
                onReject={() => onDecide(topic.topic_id, "rejected")}
                isPending
              />
            ))}
          </div>
        )}
      </div>

      {/* Decided Topics Section */}
      {decidedTopics.length > 0 && (
        <div className="space-y-4">
          <h2 className="text-lg font-semibold text-foreground">Decision History</h2>
          <div className="space-y-3">
            {decidedTopics.map((topic) => (
              <TopicCard key={topic.topic_id} topic={topic} />
            ))}
          </div>
        </div>
      )}
    </div>
  )
}
