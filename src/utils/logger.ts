import winston from 'winston';

/**
 * Logger configuration for ETL pipeline
 */
export const logger = winston.createLogger({
  level: process.env.LOG_LEVEL || 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.errors({ stack: true }),
    winston.format.json(),
  ),
  transports: [
    new winston.transports.Console({
      format: winston.format.combine(
        winston.format.colorize(),
        winston.format.simple(),
      ),
    }),
    new winston.transports.File({
      filename: 'logs/error.log',
      level: 'error',
    }),
    new winston.transports.File({
      filename: 'logs/combined.log',
    }),
  ],
});

/**
 * Performance timing utility
 */
export class Timer {
  private readonly startTime: number;
  private readonly name: string;

  constructor(name: string) {
    this.name = name;
    this.startTime = Date.now();
    logger.info(`Timer started: ${name}`);
  }

  end(): number {
    const duration = Date.now() - this.startTime;
    logger.info(`Timer ended: ${this.name} - ${duration}ms`);
    return duration;
  }
}
