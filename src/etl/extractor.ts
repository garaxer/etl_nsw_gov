import { Readable } from 'stream';
import { ESRIFeatureSetSchema, type ESRIFeature } from '../types/index.js';
import { logger } from '../utils/logger.js';
import { appConfig } from '../config/index.js';

/**
 * Streaming extractor for ESRI Feature Service
 * Handles pagination and transforms data into a readable stream
 */
export class ESRIExtractor extends Readable {
  private currentOffset = 0;
  private totalFeatures?: number;
  private isComplete = false;
  private readonly url: string;
  private readonly batchSize: number;
  private readonly maxRetries: number;
  private readonly retryDelay: number;

  constructor() {
    super({ objectMode: true });
    const config = appConfig.source;
    this.url = config.url;
    this.batchSize = config.batchSize;
    this.maxRetries = config.maxRetries;
    this.retryDelay = config.retryDelay;
  }

  /**
   * Internal read method for stream implementation
   */
  async _read(): Promise<void> {
    if (this.isComplete) {
      this.push(null); // End the stream
      return;
    }

    try {
      const features = await this.fetchBatch(this.currentOffset);

      if (features.length === 0) {
        this.isComplete = true;
        this.push(null);
        return;
      }

      // Push each feature individually to maintain streaming
      for (const feature of features) {
        this.push(feature);
      }

      this.currentOffset += features.length;

      if (features.length < this.batchSize) {
        this.isComplete = true;
      }
    } catch (error) {
      logger.error('Error in ESRIExtractor._read:', error);
      this.emit('error', error);
    }
  }

  /**
   * Fetch a batch of features from the ESRI service
   */
  private async fetchBatch(offset: number, retryCount = 0): Promise<ESRIFeature[]> {
    try {
      const params = new URLSearchParams({
        where: '1=1',
        outFields: '*',
        returnGeometry: 'true',
        f: 'json',
        resultOffset: offset.toString(),
        resultRecordCount: this.batchSize.toString(),
        outSR: '4326', // WGS84
      });

      const url = `${this.url}/query?${params.toString()}`;

      logger.info(`Fetching batch: offset=${offset}, batchSize=${this.batchSize}`);

      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), 30000);

      try {
        const response = await fetch(url, {
          signal: controller.signal,
          headers: {
            'User-Agent': 'NSW-Geospatial-ETL/1.0.0',
          },
        });

        clearTimeout(timeoutId);

        if (!response.ok) {
          throw new Error(`HTTP ${response.status}: ${response.statusText}`);
        }

        const data = await response.json() as any;
        const featureSet = ESRIFeatureSetSchema.parse(data);

        // Store total count on first request
        if (this.totalFeatures === undefined && data.features) {
          await this.getTotalCount();
        }

        logger.info(`Fetched ${featureSet.features.length} features`);
        return featureSet.features;

      } catch (error) {
        clearTimeout(timeoutId);
        throw error;
      }

    } catch (error) {
      if (retryCount < this.maxRetries) {
        logger.warn(`Retry ${retryCount + 1}/${this.maxRetries} for offset ${offset}`);
        await this.delay(this.retryDelay * Math.pow(2, retryCount));
        return this.fetchBatch(offset, retryCount + 1);
      }
      throw error;
    }
  }

  /**
   * Get total feature count from service
   */
  private async getTotalCount(): Promise<void> {
    try {
      const params = new URLSearchParams({
        where: '1=1',
        returnCountOnly: 'true',
        f: 'json',
      });

      const url = `${this.url}/query?${params.toString()}`;
      const response = await fetch(url);

      if (!response.ok) {
        throw new Error(`HTTP ${response.status}: ${response.statusText}`);
      }

      const data = await response.json() as any;
      this.totalFeatures = data.count;
      logger.info(`Total features available: ${this.totalFeatures}`);
    } catch (error) {
      logger.warn('Could not get total count:', error);
    }
  }

  /**
   * Get progress information
   */
  getProgress(): { processed: number; total?: number; percentage?: number } {
    const progress: { processed: number; total?: number; percentage?: number } = {
      processed: this.currentOffset,
    };

    if (this.totalFeatures !== undefined) {
      progress.total = this.totalFeatures;
      progress.percentage = (this.currentOffset / this.totalFeatures) * 100;
    }

    return progress;
  }

  /**
   * Utility delay function
   */
  private delay(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }
}
