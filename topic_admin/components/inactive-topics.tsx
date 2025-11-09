"use client"

import { Button } from "@/components/ui/button"

interface Topic {
  topic_id: string | number
  topic_name: string
  status: "inactive" | "active" | "pending" | "approved" | "rejected"
  description?: string
  created_at: string
}

interface InactiveTopicsProps {
  topics: Topic[]
  onActivate: (topicId: string | number) => void
  loading?: boolean
}

export default function InactiveTopics({ topics, onActivate, loading }: InactiveTopicsProps) {
  const inactive = topics.filter((t) => t.status === "inactive")

  return (
    <section className="rounded-xl border border-pink-400/40 p-4 shadow-[0_0_20px_#f0f3]">
      <h2 className="text-xl font-semibold text-pink-300 mb-4">
        Inactive Topics
      </h2>

      {loading ? (
        <p className="text-gray-400">Loading topics...</p>
      ) : inactive.length === 0 ? (
        <p className="text-gray-500">No inactive topics</p>
      ) : (
        inactive.map((topic) => (
          <div
            key={topic.topic_id}
            className="flex justify-between items-center bg-slate-900/50 border border-pink-500/30 p-3 rounded-lg mb-2"
          >
            <div>
              <p className="font-medium">{topic.topic_name}</p>
              <p className="text-sm text-gray-400">{topic.description || "No description"}</p>
            </div>
            <Button
              onClick={() => onActivate(topic.topic_id)}
              className="bg-pink-600 hover:bg-pink-700 text-white border border-pink-400 shadow-[0_0_10px_#f0f]"
            >
              Activate
            </Button>
          </div>
        ))
      )}
    </section>
  )
}
