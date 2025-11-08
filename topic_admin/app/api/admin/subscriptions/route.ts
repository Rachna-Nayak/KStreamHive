import { API_ENDPOINTS } from '@/lib/api-config'

export async function GET(request: Request) {
  try {
    // Connect to Flask backend to get subscriptions
    const response = await fetch(API_ENDPOINTS.admin.subscriptions, {
      cache: 'no-store',
    })
    
    if (!response.ok) {
      throw new Error(`Backend responded with status: ${response.status}`)
    }
    
    const data = await response.json()
    
    // Data is already in the correct format from the backend
    return Response.json(data)
  } catch (error) {
    console.error('Error fetching subscriptions from backend:', error)
    return Response.json(
      { error: 'Failed to fetch subscriptions from backend' },
      { status: 500 }
    )
  }
}

