import { Writable } from 'stream';
import type { TransformedFeature, ValidationResult } from '../types/index';
import { logger } from '../utils/logger';
import { PostgresClient } from '../clients/postgres';
import { appConfig } from '../config/index';

/**
 * Streaming loader for PostgreSQL/PostGIS database
 */
export class PostGISLoader extends Writable {
  private readonly client: PostgresClient;
  private batch: TransformedFeature[] = [];
  private readonly batchSize = appConfig.loader.batchSize;
  private loadedCount = 0;

  constructor() {
    super({ objectMode: true });
    this.client = new PostgresClient(appConfig.database);
    this.client.initSchema();
  }

  _write(feature: TransformedFeature, _: BufferEncoding, callback: (error?: Error) => void): void {
    this.batch.push(feature);
    
    if (this.batch.length >= this.batchSize) {
      this.flushBatch().then(() => callback()).catch(callback);
    } else {
      callback();
    }
  }

  _final(callback: (error?: Error) => void): void {
    if (this.batch.length > 0) {
      this.flushBatch().then(() => callback()).catch(callback);
    } else {
      callback();
    }
  }

  private async flushBatch(): Promise<void> {
    if (!this.batch.length) return;

    await this.client.insertBatch(this.batch);
    this.loadedCount += this.batch.length;
    logger.info(`Loaded ${this.batch.length} features (total: ${this.loadedCount})`);
    this.batch = [];
  }

  getStats(): { loadedCount: number } {
    return { loadedCount: this.loadedCount };
  }

  async validateData(): Promise<ValidationResult> {
    return this.client.validateData(this.loadedCount);
  }

  async close(): Promise<void> {
    await this.client.close();
    logger.info('Database connections closed');
  }
}
