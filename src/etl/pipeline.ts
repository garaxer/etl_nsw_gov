import { pipeline } from 'stream';
import { promisify } from 'util';
import { ESRIExtractor } from './extractor.js';
import { GeospatialTransformer } from './transformer.js';
import { PostGISLoader } from './loader.js';
import { logger, Timer } from '../utils/logger.js';
import type { PipelineStatus, ValidationResult } from '../types/index.js';

const pipelineAsync = promisify(pipeline);

/**
 * Main ETL Pipeline orchestrator
 * Coordinates extract, transform, and load operations with streaming
 */
export class ETLPipeline {
  private status: PipelineStatus = {
    status: 'idle',
    featuresProcessed: 0,
    errors: [],
  };

  /**
   * Execute the complete ETL pipeline
   */
  async execute(): Promise<void> {
    const timer = new Timer('ETL Pipeline');

    try {
      this.updateStatus({ status: 'running', startTime: new Date() });
      logger.info('Starting ETL pipeline execution');

      // Create streaming components
      const extractor = new ESRIExtractor();
      const transformer = new GeospatialTransformer();
      const loader = new PostGISLoader();

      // Set up progress monitoring
      this.setupProgressMonitoring(extractor, transformer, loader);

      // Execute streaming pipeline
      await pipelineAsync(
        extractor,
        transformer,
        loader,
      );

      // Validate results
      const validation = await loader.validateData();
      await this.logValidationResults(validation);

      // Clean up
      await loader.close();

      this.updateStatus({
        status: 'completed',
        endTime: new Date(),
        featuresProcessed: loader.getStats().loadedCount,
      });

      logger.info('ETL pipeline completed successfully');
      timer.end();

    } catch (error) {
      this.handleError(error as Error);
      timer.end();
      throw error;
    }
  }

  /**
   * Set up progress monitoring for pipeline components
   */
  private setupProgressMonitoring(
    extractor: ESRIExtractor,
    transformer: GeospatialTransformer,
    loader: PostGISLoader,
  ): void {
    const progressInterval = setInterval(() => {
      const extractorProgress = extractor.getProgress();
      const transformerStats = transformer.getStats();
      const loaderStats = loader.getStats();

      const statusUpdate: Partial<PipelineStatus> = {
        featuresProcessed: loaderStats.loadedCount,
        currentBatch: Math.floor(extractorProgress.processed / 1000),
      };

      if (extractorProgress.total !== undefined) {
        statusUpdate.featuresTotal = extractorProgress.total;
      }

      this.updateStatus(statusUpdate);

      logger.info(`Progress: Extracted=${extractorProgress.processed}, Transformed=${transformerStats.transformedCount}, Loaded=${loaderStats.loadedCount}`);
    }, 10000); // Log progress every 10 seconds

    // Clear interval when pipeline completes or errors
    extractor.on('end', () => clearInterval(progressInterval));
    extractor.on('error', () => clearInterval(progressInterval));
  }

  /**
   * Handle pipeline errors
   */
  private handleError(error: Error): void {
    logger.error('ETL Pipeline failed:', error);

    this.updateStatus({
      status: 'failed',
      endTime: new Date(),
    });

    const errorEntry: { timestamp: Date; message: string; stack?: string } = {
      timestamp: new Date(),
      message: error.message,
    };

    if (error.stack) {
      errorEntry.stack = error.stack;
    }

    this.status.errors.push(errorEntry);
  }

  /**
   * Update pipeline status
   */
  private updateStatus(updates: Partial<PipelineStatus>): void {
    this.status = { ...this.status, ...updates };
  }

  /**
   * Get current pipeline status
   */
  getStatus(): PipelineStatus {
    return { ...this.status };
  }

  /**
   * Log validation results
   */
  private async logValidationResults(validation: ValidationResult): Promise<void> {
    logger.info('=== DATA VALIDATION RESULTS ===');
    logger.info(`Source features: ${validation.sourceCount}`);
    logger.info(`Destination features: ${validation.destinationCount}`);
    logger.info(`Validation status: ${validation.isValid ? 'PASSED' : 'FAILED'}`);

    if (validation.discrepancies.length > 0) {
      logger.warn('Discrepancies found:');
      validation.discrepancies.forEach(discrepancy => {
        logger.warn(`- ${discrepancy}`);
      });
    }

    logger.info('================================');
  }
}

/**
 * Standalone pipeline execution function
 */
export async function runETLPipeline(): Promise<void> {
  const pipeline = new ETLPipeline();
  await pipeline.execute();
}

// Execute if called directly
if (import.meta.url === `file://${process.argv[1]}`) {
  runETLPipeline()
    .then(() => {
      logger.info('ETL pipeline completed successfully');
      process.exit(0);
    })
    .catch((error) => {
      logger.error('ETL pipeline failed:', error);
      process.exit(1);
    });
}
