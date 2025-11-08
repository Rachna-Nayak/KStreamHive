import { API_ENDPOINTS } from '@/lib/api-config'

export async function GET() {
  try {
    // Connect to Flask backend
    const response = await fetch(API_ENDPOINTS.admin.all, {
      cache: 'no-store',
    })
    
    if (!response.ok) {
      throw new Error(`Backend responded with status: ${response.status}`)
    }
    
    const data = await response.json()
    
    // Transform database format to frontend format
    // The database doesn't have subscriber_count, so we'll set it to 0 for now
    const transformedTopics = data.map((topic: any) => ({
      topic_id: topic.topic_id,
      topic_name: topic.topic_name,
      status: topic.status,
      description: topic.description || "No description provided",
      created_at: topic.created_at,
      updated_at: topic.created_at, // Using created_at since DB doesn't have updated_at
      subscriber_count: 0, // This would require a JOIN query with user_subscriptions
    }))
    
    return Response.json(transformedTopics)
  } catch (error) {
    console.error('Error fetching topics from backend:', error)
    return Response.json(
      { error: 'Failed to fetch topics from backend' },
      { status: 500 }
    )
  }
}

