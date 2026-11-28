import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { ApiErrorFilter, ApiModule } from './api';
import { database } from './database';
import { Processor } from './processor';
import { sqs } from './queues';
import { log } from './telemetry';
import { Workers } from './workers';

await database.initialize();
const app = await NestFactory.create(ApiModule, { logger: false, abortOnError: false });
app.useGlobalFilters(new ApiErrorFilter());
const workers = new Workers(app.get(Processor));
let stopping = false;
async function shutdown() {
  if (stopping) return;
  stopping = true;
  try {
    await Promise.all([app.close(), workers.stop()]);
    await database.destroy();
  } finally {
    sqs.destroy();
  }
}
for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.on(signal, () => void shutdown().catch(() => { process.exitCode = 1; }));
}
await app.listen(Number(process.env.PORT ?? '3000'), '0.0.0.0');
if (process.env.WORKERS !== 'off') workers.start();
log('info', 'service_started');
