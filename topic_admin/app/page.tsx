"use client"

import { useState, useEffect } from "react"
import { useRouter } from "next/navigation"
import DashboardHeader from "@/components/dashboard-header"
import StatsOverview from "@/components/stats-overview"
import TopicsList from "@/components/topics-list"
import StatusTimeline from "@/components/status-timeline"
import UserSubscriptions from "@/components/user-subscriptions"
import InactiveTopics from "@/components/inactive-topics" // ✅ Added component
import { Button } from "@/components/ui/button"

interface Topic {
  topic_id: string | number
  topic_name: string
  status: "pending" | "approved" | "active" | "rejected" | "inactive"
  description?: string
  created_at: string
  updated_at?: string
  subscriber_count?: number
}

const API_BASE = "http://localhost:5001"

export default function Dashboard() {
  const router = useRouter()
  const [authenticated, setAuthenticated] = useState(false)
  const [topics, setTopics] = useState<Topic[]>([])
  const [loading, setLoading] = useState(true)
  const [lastRefresh, setLastRefresh] = useState<Date | null>(null)
  const [autoRefresh, setAutoRefresh] = useState(true)

  // ✅ Authentication check
  useEffect(() => {
    const token = localStorage.getItem("auth_token")
    if (!token) {
      router.push("/login")
      return
    }
    setAuthenticated(true)
  }, [router])

  // ✅ Fetch all topics from backend
  const fetchTopics = async () => {
    try {
      setLoading(true)
      const token = localStorage.getItem("auth_token")
      const response = await fetch(`${API_BASE}/admin/all`, {
        headers: { Authorization: `Bearer ${token}` },
      })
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

  // ✅ Handle topic decision (approve, reject, activate)
  const handleDecide = async (
    topicId: string | number,
    decision: "approved" | "rejected" | "active"
  ) => {
    try {
      const response = await fetch(`${API_BASE}/admin/decide`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ topic_id: topicId, status: decision }),
      })
      if (response.ok) {
        await fetchTopics()
      }
    } catch (error) {
      console.error("Failed to update topic:", error)
    }
  }

  // ✅ Activate inactive topic
  const handleActivate = async (topicId: string | number) => {
    try {
      const response = await fetch(`${API_BASE}/admin/toggle_topic`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ topic_id: topicId, status: "active" }),
      })
      if (response.ok) {
        await fetchTopics()
      }
    } catch (error) {
      console.error("Failed to activate topic:", error)
    }
  }

  // ✅ Initial fetch
  useEffect(() => {
    if (authenticated) fetchTopics()
  }, [authenticated])

  // ✅ Auto-refresh topics every 5 seconds
  useEffect(() => {
    if (!autoRefresh) return
    const interval = setInterval(fetchTopics, 5000)
    return () => clearInterval(interval)
  }, [autoRefresh])

  if (!authenticated) return null

  const stats = {
    total: topics.length,
    pending: topics.filter((t) => t.status === "pending").length,
    approved: topics.filter((t) => t.status === "approved").length,
    active: topics.filter((t) => t.status === "active").length,
    inactive: topics.filter((t) => t.status === "inactive").length,
    rejected: topics.filter((t) => t.status === "rejected").length,
  }

  return (
    <main className="min-h-screen bg-background text-white">
      <div className="mx-auto max-w-7xl px-4 py-8 sm:px-6 lg:px-8">
        {/* ✅ Header */}
        <div className="flex justify-between items-center mb-8">
          <DashboardHeader
            lastRefresh={lastRefresh}
            onRefresh={fetchTopics}
            autoRefresh={autoRefresh}
            onAutoRefreshChange={setAutoRefresh}
            isLoading={loading}
          />
          <Button
            onClick={() => {
              localStorage.removeItem("auth_token")
              router.push("/login")
            }}
            variant="outline"
            className="border-2 border-red-500/60 text-red-400 hover:bg-red-900/30"
          >
            Logout
          </Button>
        </div>

        {/* ✅ Manage Topics Button */}
        <div className="flex justify-end mb-6">
          <Button
            onClick={() => router.push("/manage-topics")}
            variant="outline"
            className="border border-purple-500 text-purple-300 hover:bg-purple-900/40 transition-all"
          >
            Manage Topics
          </Button>
        </div>

        {/* ✅ Statistics Overview */}
        <StatsOverview stats={stats} />

        <div className="mt-8 grid gap-8 lg:grid-cols-4">
          {/* ✅ Left column — topics */}
          <div className="lg:col-span-2 space-y-6">
            <TopicsList
              topics={topics}
              onDecide={handleDecide}
              loading={loading}
            />
            {/* ✅ New InactiveTopics component */}
            <InactiveTopics
              topics={topics}
              onActivate={handleActivate}
              loading={loading}
            />
          </div>

          {/* ✅ Right column — subscriptions + timeline */}
          <div className="space-y-6">
            <UserSubscriptions />
            <StatusTimeline topics={topics} />
          </div>
        </div>
      </div>
    </main>
  )
}
