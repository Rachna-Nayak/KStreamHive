"use client"

import { useState, useEffect } from "react"
import DashboardHeader from "@/components/dashboard-header"
import StatsOverview from "@/components/stats-overview"
import TopicsList from "@/components/topics-list"
import StatusTimeline from "@/components/status-timeline"
import UserSubscriptions from "@/components/user-subscriptions"

export interface Topic {
  topic_id: string | number
  topic_name: string
  status: "pending" | "approved" | "active" | "rejected"
  description?: string
  created_at: string
  updated_at?: string
  subscriber_count?: number
}

export default function Dashboard() {
  const [topics, setTopics] = useState<Topic[]>([])
  const [loading, setLoading] = useState(true)
  const [lastRefresh, setLastRefresh] = useState<Date | null>(null)
  const [autoRefresh, setAutoRefresh] = useState(true)

  const fetchTopics = async () => {
    try {
      setLoading(true)
      const response = await fetch("/api/admin/all")
      if (response.ok) {
        const data = await response.json()
        setTopics(data)
        setLastRefresh(new Date())
      }
    } catch (error) {
      console.error("Failed to fetch topics:", error)
    } finally {
      setLoading(false)
    }
  }

  const handleDecide = async (topicId: string | number, decision: "approved" | "rejected" | "active") => {
    try {
      const response = await fetch("/api/admin/decide", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ topic_id: topicId, decision }),
      })

      if (response.ok) {
        const updatedTopic = await response.json()
        setTopics((prev) => prev.map((t) => (t.topic_id === topicId ? updatedTopic : t)))
      }
    } catch (error) {
      console.error("Failed to update topic:", error)
    }
  }

  useEffect(() => {
    fetchTopics()
  }, [])

  useEffect(() => {
    if (!autoRefresh) return

    const interval = setInterval(fetchTopics, 5000)
    return () => clearInterval(interval)
  }, [autoRefresh])

  const stats = {
    total: topics.length,
    pending: topics.filter((t) => t.status === "pending").length,
    approved: topics.filter((t) => t.status === "approved").length,
    active: topics.filter((t) => t.status === "active").length,
    rejected: topics.filter((t) => t.status === "rejected").length,
  }

  return (
    <main className="min-h-screen bg-background">
      <div className="mx-auto max-w-7xl px-4 py-8 sm:px-6 lg:px-8">
        <DashboardHeader
          lastRefresh={lastRefresh}
          onRefresh={fetchTopics}
          autoRefresh={autoRefresh}
          onAutoRefreshChange={setAutoRefresh}
          isLoading={loading}
        />

        <div className="mt-8 space-y-8">
          <StatsOverview stats={stats} />

          <div className="grid gap-8 lg:grid-cols-4">
            <div className="lg:col-span-2 space-y-6">
              <TopicsList topics={topics} onDecide={handleDecide} loading={loading} />
            </div>

            <div className="space-y-6">
              <UserSubscriptions />
              <StatusTimeline topics={topics} />
            </div>
          </div>
        </div>
      </div>
    </main>
  )
}
