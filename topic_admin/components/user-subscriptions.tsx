"use client"

import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import { Users, Calendar } from "lucide-react"
import { useState, useEffect } from "react"

interface Subscription {
  subscription_id: number
  user_id: string
  topic_id: number
  topic_name: string
  subscribed_at: string
}

interface SubscriptionsByTopic {
  [topicId: number]: {
    topic_name: string
    users: Subscription[]
  }
}

export default function UserSubscriptions() {
  const [subscriptions, setSubscriptions] = useState<Subscription[]>([])
  const [loading, setLoading] = useState(true)

  const fetchSubscriptions = async () => {
    try {
      setLoading(true)
      const response = await fetch("http://localhost:5001/admin/subscriptions")
      if (response.ok) {
        const data = await response.json()
        setSubscriptions(data)
      }
    } catch (error) {
      console.error("Failed to fetch subscriptions:", error)
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    fetchSubscriptions()
  }, [])

  // Group subscriptions by topic
  const subscriptionsByTopic = subscriptions.reduce((acc, sub) => {
    if (!acc[sub.topic_id]) {
      acc[sub.topic_id] = {
        topic_name: sub.topic_name,
        users: [],
      }
    }
    acc[sub.topic_id].users.push(sub)
    return acc
  }, {} as SubscriptionsByTopic)

  const formatDate = (date: string) => {
    return new Date(date).toLocaleDateString("en-US", {
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
    })
  }

  if (loading) {
    return (
      <Card className="border-2 bg-slate-950/50 backdrop-blur-sm animate-neon-cyan">
        <CardContent className="p-6">
          <p className="text-cyan-300/70">Loading subscriptions...</p>
        </CardContent>
      </Card>
    )
  }

  return (
    <div className="space-y-4">
      <div className="flex items-center gap-2">
        <Users className="h-5 w-5 text-purple-400" />
        <h2 className="text-lg font-semibold text-purple-300">Active Subscriptions ({subscriptions.length})</h2>
      </div>

      {subscriptions.length === 0 ? (
        <Card className="border-2 bg-slate-950/50 backdrop-blur-sm animate-neon-cyan">
          <CardContent className="p-6 text-center">
            <p className="text-cyan-300/70">No active subscriptions yet</p>
          </CardContent>
        </Card>
      ) : (
        Object.entries(subscriptionsByTopic).map(([topicId, data]) => (
          <Card
            key={topicId}
            className="border-2 bg-slate-950/50 backdrop-blur-sm animate-neon-pink overflow-hidden hover:shadow-lg transition-all duration-300"
          >
            <CardHeader className="pb-3 border-b border-pink-600/30">
              <CardTitle className="text-base text-pink-300 flex items-center justify-between">
                <span>{data.topic_name}</span>
                <span className="text-xs px-2 py-1 rounded bg-pink-950/60 text-pink-200 font-normal">
                  {data.users.length} subscribers
                </span>
              </CardTitle>
            </CardHeader>
            <CardContent className="pt-3 space-y-2">
              {data.users.map((sub) => (
                <div key={sub.subscription_id} className="flex items-center justify-between text-xs">
                  <span className="text-cyan-300 font-mono">{sub.user_id}</span>
                  <span className="text-pink-200/60 flex items-center gap-1">
                    <Calendar className="h-3 w-3" />
                    {formatDate(sub.subscribed_at)}
                  </span>
                </div>
              ))}
            </CardContent>
          </Card>
        ))
      )}
    </div>
  )
}
