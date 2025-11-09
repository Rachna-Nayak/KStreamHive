"use client"

import { useEffect, useState } from "react"
import { useRouter } from "next/navigation"
import { Button } from "@/components/ui/button"

interface Topic {
  topic_id: string | number
  topic_name: string
  status: "active" | "inactive"
  description?: string
  created_at: string
}

const API_BASE = "http://localhost:5001"

export default function ManageTopics() {
  const router = useRouter()
  const [authenticated, setAuthenticated] = useState(false)
  const [activeTopics, setActiveTopics] = useState<Topic[]>([])
  const [inactiveTopics, setInactiveTopics] = useState<Topic[]>([])
  const [loading, setLoading] = useState(true)

  // ✅ Auth check
  useEffect(() => {
    const token = localStorage.getItem("auth_token")
    if (!token) {
      router.push("/login")
      return
    }
    setAuthenticated(true)
  }, [router])

  // ✅ Fetch topics
  const fetchTopics = async () => {
    try {
      setLoading(true)
      const token = localStorage.getItem("auth_token")
      const response = await fetch(`${API_BASE}/admin/all`, {
        headers: { Authorization: `Bearer ${token}` },
      })
      if (response.ok) {
        const data = await response.json()
        setActiveTopics(data.filter((t: Topic) => t.status === "active"))
        setInactiveTopics(data.filter((t: Topic) => t.status === "inactive"))
      }
    } catch (error) {
      console.error("Failed to fetch topics:", error)
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    if (authenticated) fetchTopics()
  }, [authenticated])

  // ✅ Toggle topic active/inactive
  const toggleStatus = async (topic: Topic) => {
    const newStatus = topic.status === "active" ? "inactive" : "active"
    try {
      const response = await fetch(`${API_BASE}/admin/toggle_topic`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ topic_id: topic.topic_id, status: newStatus }),
      })
      if (response.ok) {
        fetchTopics()
      }
    } catch (error) {
      console.error("Failed to toggle topic:", error)
    }
  }

  if (!authenticated) return null

  return (
    <main className="min-h-screen bg-gradient-to-br from-slate-950 via-purple-900 to-indigo-950 text-white">
      <div className="mx-auto max-w-6xl px-4 py-10">
        <div className="flex justify-between items-center mb-8">
          <h1 className="text-3xl font-bold bg-gradient-to-r from-cyan-400 to-pink-400 bg-clip-text text-transparent">
            Manage Topics
          </h1>
          <Button
            onClick={() => router.push("/")}
            className="border border-purple-400 text-purple-300 hover:bg-purple-800/40 transition-all"
          >
            ← Back to Dashboard
          </Button>
        </div>

        {loading ? (
          <p className="text-gray-400">Loading topics...</p>
        ) : (
          <div className="grid md:grid-cols-2 gap-10">
            {/* Active Topics */}
            <section className="rounded-xl border border-cyan-400/40 p-4 shadow-[0_0_20px_#0ff3]">
              <h2 className="text-xl font-semibold text-cyan-300 mb-4">
                Active Topics
              </h2>
              {activeTopics.length === 0 ? (
                <p className="text-gray-500">No active topics</p>
              ) : (
                activeTopics.map((topic) => (
                  <div
                    key={topic.topic_id}
                    className="flex justify-between items-center bg-slate-900/50 border border-cyan-500/30 p-3 rounded-lg mb-2"
                  >
                    <div>
                      <p className="font-medium">{topic.topic_name}</p>
                      <p className="text-sm text-gray-400">
                        {topic.description || "No description"}
                      </p>
                    </div>
                    <Button
                      onClick={() => toggleStatus(topic)}
                      className="bg-cyan-600 hover:bg-cyan-700 text-white border border-cyan-400 shadow-[0_0_10px_#0ff]"
                    >
                      Deactivate
                    </Button>
                  </div>
                ))
              )}
            </section>

            {/* Inactive Topics */}
            <section className="rounded-xl border border-pink-400/40 p-4 shadow-[0_0_20px_#f0f3]">
              <h2 className="text-xl font-semibold text-pink-300 mb-4">
                Inactive Topics
              </h2>
              {inactiveTopics.length === 0 ? (
                <p className="text-gray-500">No inactive topics</p>
              ) : (
                inactiveTopics.map((topic) => (
                  <div
                    key={topic.topic_id}
                    className="flex justify-between items-center bg-slate-900/50 border border-pink-500/30 p-3 rounded-lg mb-2"
                  >
                    <div>
                      <p className="font-medium">{topic.topic_name}</p>
                      <p className="text-sm text-gray-400">
                        {topic.description || "No description"}
                      </p>
                    </div>
                    <Button
                      onClick={() => toggleStatus(topic)}
                      className="bg-pink-600 hover:bg-pink-700 text-white border border-pink-400 shadow-[0_0_10px_#f0f]"
                    >
                      Activate
                    </Button>
                  </div>
                ))
              )}
            </section>
          </div>
        )}
      </div>
    </main>
  )
}
