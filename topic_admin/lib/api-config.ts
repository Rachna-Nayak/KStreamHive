// API Configuration
export const API_BASE_URL = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:5001'

export const API_ENDPOINTS = {
  admin: {
    all: `${API_BASE_URL}/admin/all`,
    pending: `${API_BASE_URL}/admin/pending`,
    decide: `${API_BASE_URL}/admin/decide`,
    checkStatus: `${API_BASE_URL}/admin/check_status`,
    subscriptions: `${API_BASE_URL}/admin/subscriptions`,
  },
}

export const fetchOptions = {
  headers: {
    'Content-Type': 'application/json',
  },
  cache: 'no-store' as RequestCache,
}
