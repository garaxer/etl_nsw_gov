import { pipeline } from 'stream';
import { promisify } from 'util';
import { ESRIExtractor } from './extractor';
import { GeospatialTransformer } from './transformer';
import { PostGISLoader } from './loader';
import { logger, Timer } from '../utils/logger';
import type { PipelineStatus, ValidationResult } from '../types/index';

const pipelineAsync = promisify(pipeline);

/**
 * Main ETL Pipeline orchestrator
 */
export class ETLPipeline {
  private status: PipelineStatus = {
    status: 'idle',
    featuresProcessed: 0,
    errors: [],
  };

  constructor(private maxBatches?: number) {}

  async execute(): Promise<void> {
    const timer = new Timer('ETL Pipeline');
    
    try {
      this.updateStatus({ status: 'running', startTime: new Date() });
      
      const [extractor, transformer, loader] = [
        new ESRIExtractor(this.maxBatches),
        new GeospatialTransformer(),
        new PostGISLoader(),
      ];

      // Connect extractor and transformer for spatial reference communication
      extractor.setTransformer(transformer);

      this.setupProgressMonitoring(extractor, transformer, loader);
      await pipelineAsync(extractor, transformer, loader);
      
      const validation = await loader.validateData();
      this.logValidation(validation);
      await loader.close();

      this.updateStatus({
        status: 'completed',
        endTime: new Date(),
        featuresProcessed: loader.getStats().loadedCount,
      });

      timer.end();
    } catch (error) {
      this.handleError(error as Error);
      timer.end();
      throw error;
    }
  }

  private setupProgressMonitoring(extractor: ESRIExtractor, transformer: GeospatialTransformer, loader: PostGISLoader): void {
    const interval = setInterval(() => {
      const progress = extractor.getProgress();
      const stats = { transformer: transformer.getStats(), loader: loader.getStats() };

      const statusUpdate: Partial<PipelineStatus> = {
        featuresProcessed: stats.loader.loadedCount,
        currentBatch: Math.floor(progress.processed / 1000),
      };

      if (progress.total) statusUpdate.featuresTotal = progress.total;
      this.updateStatus(statusUpdate);

      logger.info(`Progress: E=${progress.processed}, T=${stats.transformer.transformedCount}, L=${stats.loader.loadedCount}`);
    }, 10000);

    extractor.on('end', () => clearInterval(interval));
    extractor.on('error', () => clearInterval(interval));
  }

  private handleError(error: Error): void {
    this.updateStatus({ status: 'failed', endTime: new Date() });
    
    const errorEntry: { timestamp: Date; message: string; stack?: string } = {
      timestamp: new Date(),
      message: error.message,
    };
    
    if (error.stack) errorEntry.stack = error.stack;
    this.status.errors.push(errorEntry);
  }

  private updateStatus(updates: Partial<PipelineStatus>): void {
    this.status = { ...this.status, ...updates };
  }

  private logValidation({ sourceCount, destinationCount, isValid, discrepancies }: ValidationResult): void {
    logger.info(`Validation: ${sourceCount} -> ${destinationCount} (${isValid ? 'PASS' : 'FAIL'})`);
    if (discrepancies.length) discrepancies.forEach(d => logger.warn(d));
  }

  getStatus(): PipelineStatus {
    return { ...this.status };
  }
}

export async function runETLPipeline(maxBatches?: number): Promise<void> {
  await new ETLPipeline(maxBatches).execute();
}

// Execute if called directly
const isMainModule = process.argv[1] && process.argv[1].endsWith('pipeline.ts') || process.argv[1]?.endsWith('pipeline.js');
if (isMainModule) {
  runETLPipeline()
    .then(() => process.exit(0))
    .catch((error) => {
      logger.error('ETL pipeline failed:', error);
      process.exit(1);
    });
}
