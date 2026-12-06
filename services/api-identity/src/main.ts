import 'reflect-metadata';
import { createApp } from './app.factory';
import { AppModule } from './app.module';
import { loadConfig } from './common/config';
import { logger } from './common/logger';
import { startMetricsServer } from './common/metrics';

async function bootstrap(): Promise<void> {
  const config = loadConfig();
  const app = await createApp(AppModule);
  await app.listen(config.http.port, config.http.host);
  startMetricsServer(config.metrics.host, config.metrics.port);
  logger.info({ host: config.http.host, port: config.http.port }, 'api-identity listening');
}

bootstrap().catch((err: unknown) => {
  // Startup failure: message only (a config error names variables, never values).
  logger.fatal({ err: err instanceof Error ? err.message : String(err) }, 'startup failed');
  process.exit(1);
});
