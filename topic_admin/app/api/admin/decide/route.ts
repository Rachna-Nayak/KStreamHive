import { API_ENDPOINTS } from '@/lib/api-config'

export async function POST(request: Request) {
  try {
    const { topic_id, decision } = await request.json()

    // Send decision to Flask backend
    const response = await fetch(API_ENDPOINTS.admin.decide, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        topic_id: topic_id,
        status: decision,
      }),
    })

    if (!response.ok) {
      throw new Error(`Backend responded with status: ${response.status}`)
    }

    const result = await response.json()
    
    // Fetch the updated topic to return consistent data
    const topicResponse = await fetch(API_ENDPOINTS.admin.all, {
      cache: 'no-store',
    })
    
    if (topicResponse.ok) {
      const topics = await topicResponse.json()
      const updatedTopic = topics.find((t: any) => t.topic_id === topic_id)
      
      if (updatedTopic) {
        return Response.json(updatedTopic)
      }
    }

    return Response.json(result)
  } catch (error) {
    console.error('Error updating topic status:', error)
    return Response.json(
      { error: 'Failed to update topic status' },
      { status: 500 }
    )
  }
}
