export const apiModelBaseUrl = import.meta.env.DEV
  ? '/api'
  : (import.meta.env.VITE_API_URL || '/api').replace(/\/$/, '');

export const apiModelTimeout = 12000;

export function apiModelError(error, fallback) {
  if (error.code === 'ECONNABORTED' || error.code === 'ETIMEDOUT') {
    return 'Backend phản hồi quá lâu. Vui lòng thử lại.';
  }
  const detail = error.response?.data?.detail;
  if (typeof detail === 'string') return detail;
  if (Array.isArray(detail)) {
    return detail.map(({ loc, msg }) => [...(loc || []).slice(1), msg].join(' · ')).join(' | ');
  }
  if (!error.response) return 'Không kết nối được backend. Vui lòng thử lại.';
  return fallback;
}
