import { Readable } from 'stream';
import { ESRIFeatureSetSchema, type ESRIFeature } from '../types/index';
import { logger } from '../utils/logger';
import { fetchJsonWithRetry } from '../utils/fetch';
import { ESRIUrlBuilder } from '../utils/url-builder';
import { appConfig } from '../config/index';
import { CRS, ESRI_WKID } from '../constants/index';

/**
 * Streaming extractor for ESRI Feature Service
 * Handles pagination and transforms data into a readable stream
 */
export class ESRIExtractor extends Readable {
  private currentOffset = 0;
  private totalFeatures?: number;
  private isComplete = false;
  private readonly urlBuilder: ESRIUrlBuilder;
  private readonly batchSize: number;
  private readonly maxRetries: number;
  private readonly retryDelay: number;

  constructor() {
    super({ objectMode: true });
    const { source } = appConfig;
    this.urlBuilder = new ESRIUrlBuilder(source.url);
    this.batchSize = source.batchSize;
    this.maxRetries = source.maxRetries;
    this.retryDelay = source.retryDelay;
  }

  /**
   * Internal read method for stream implementation
   */
  async _read(): Promise<void> {
    if (this.isComplete) {
      this.push(null);
      return;
    }

    try {
      const features = await this.fetchBatch(this.currentOffset);
      
      if (features.length === 0) {
        this.isComplete = true;
        this.push(null);
        return;
      }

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
  private async fetchBatch(offset: number): Promise<ESRIFeature[]> {
    const url = this.urlBuilder.buildPaginatedUrl(offset, this.batchSize, ESRI_WKID.GDA2020.toString());

    logger.info(`Fetching batch: offset=${offset}, batchSize=${this.batchSize}, outSR=${ESRI_WKID.GDA2020}`);
    
    const data = await fetchJsonWithRetry(url, {}, this.maxRetries, this.retryDelay);
    const featureSet = ESRIFeatureSetSchema.parse(data);
    
    // Store total count on first request
    if (this.totalFeatures === undefined && data.features) {
      await this.getTotalCount();
    }

    logger.info(`Fetched ${featureSet.features.length} features`);
    return featureSet.features;
  }

  /**
   * Get total feature count from service
   */
  private async getTotalCount(): Promise<void> {
    try {
      const url = this.urlBuilder.buildCountUrl();
      const data = await fetchJsonWithRetry(url);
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
}
