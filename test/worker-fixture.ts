import 'reflect-metadata';
import { ReceiveMessageCommand } from '@aws-sdk/client-sqs';
import { database } from '../src/database';
import { Processor } from '../src/processor';
import { queueNames, queueUrl, sqs, timeout } from '../src/queues';
import { consume, publishOne } from '../src/workers';

await database.initialize();
try {
  if (process.argv[2] === 'publish') {
    const url = await queueUrl(queueNames.events);
    let count = 0;
    while (await publishOne(url)) count++;
    console.log('PUBLISHED=' + count);
  } else {
    const input = await queueUrl(queueNames.input);
    const dead = await queueUrl(queueNames.dead);
    const result = await sqs.send(new ReceiveMessageCommand({
      QueueUrl: input, VisibilityTimeout: 2, WaitTimeSeconds: 2, MaxNumberOfMessages: 1,
      MessageSystemAttributeNames: ['ApproximateReceiveCount'],
    }), timeout());
    const [message] = result.Messages ?? [];
    if (!message) throw new Error('Sem mensagem para reproduzir a queda');
    await consume(message, input, dead, new Processor(), () => { process.kill(process.pid, 'SIGKILL'); });
  }
} finally {
  sqs.destroy();
  await database.destroy();
}
