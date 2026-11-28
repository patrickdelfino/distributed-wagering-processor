import { provisionQueues, sqs } from './queues';
try { await provisionQueues(); } finally { sqs.destroy(); }
