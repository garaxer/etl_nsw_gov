import { logger } from './logger';

/**
 * Fetch with retry logic and timeout
 */
export async function fetchWithRetry(
  url: string,
  options: RequestInit = {},
  maxRetries = 3,
  retryDelay = 1000,
  timeout = 30000
): Promise<Response> {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), timeout);

  const fetchOptions: RequestInit = {
    ...options,
    signal: controller.signal,
    headers: {
      'User-Agent': 'NSW-Geospatial-ETL/1.0.0',
      ...options.headers,
    },
  };

  async function attemptFetch(attempt: number): Promise<Response> {
    try {
      logger.info(`Fetching URL: ${url} (attempt ${attempt + 1}/${maxRetries + 1})`);
      
      const response = await fetch(url, fetchOptions);
      clearTimeout(timeoutId);

      if (!response.ok) {
        throw new Error(`HTTP ${response.status}: ${response.statusText}`);
      }

      return response;
    } catch (error) {
      clearTimeout(timeoutId);
      
      if (attempt < maxRetries) {
        const delay = retryDelay * Math.pow(2, attempt);
        logger.warn(`Retry ${attempt + 1}/${maxRetries} after ${delay}ms:`, error);
        await new Promise(resolve => setTimeout(resolve, delay));
        return attemptFetch(attempt + 1);
      }
      
      throw error;
    }
  }

  return attemptFetch(0);
}

/**
 * Fetch JSON with retry logic
 */
export async function fetchJsonWithRetry<T = any>(
  url: string,
  options: RequestInit = {},
  maxRetries = 3,
  retryDelay = 1000,
  timeout = 30000
): Promise<T> {
  const response = await fetchWithRetry(url, options, maxRetries, retryDelay, timeout);
  return response.json() as Promise<T>;
}