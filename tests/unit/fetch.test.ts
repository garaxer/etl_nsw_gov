import { fetchWithRetry, fetchJsonWithRetry } from '../../src/utils/fetch';

const mockFetch = jest.fn() as jest.MockedFunction<typeof fetch>;
global.fetch = mockFetch;

describe('Fetch Utils', () => {
  beforeEach(() => mockFetch.mockClear());

  it('should handle success, errors, and JSON parsing', async () => {
    // Success case
    const successResponse = { ok: true, json: jest.fn().mockResolvedValue({ data: 'test' }) } as any;
    mockFetch.mockResolvedValueOnce(successResponse);
    
    const response = await fetchWithRetry('https://test.com');
    expect(response).toBe(successResponse);
    expect(mockFetch).toHaveBeenCalledWith('https://test.com', 
      expect.objectContaining({ headers: expect.objectContaining({ 'User-Agent': 'NSW-Geospatial-ETL/1.0.0' }) })
    );

    // Error case with retries
    const errorResponse = { ok: false, status: 404, statusText: 'Not Found' } as any;
    mockFetch.mockResolvedValue(errorResponse);
    await expect(fetchWithRetry('https://test.com')).rejects.toThrow('HTTP 404: Not Found');
    expect(mockFetch).toHaveBeenCalledTimes(5); // 1 + 4 retries

    // JSON parsing
    mockFetch.mockClear();
    mockFetch.mockResolvedValueOnce(successResponse);
    const json = await fetchJsonWithRetry('https://test.com');
    expect(json).toEqual({ data: 'test' });
  });
});