import {
  CreateQueueCommand, GetQueueAttributesCommand, GetQueueUrlCommand, SetQueueAttributesCommand, SQSClient,
} from '@aws-sdk/client-sqs';
export const queueNames = {
  input: 'wager-transactions.fifo', dead: 'wager-transactions-dlq.fifo', events: 'wager-events.fifo',
} as const;
const endpoint = process.env.SQS_ENDPOINT ?? 'http://127.0.0.1:4566';
export const sqs = new SQSClient({
  endpoint, region: 'us-east-1', credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
  maxAttempts: 1, useQueueUrlAsEndpoint: false,
});
export const maxReceive = 5;
export const timeout = () => ({ abortSignal: AbortSignal.timeout(6500) });
export async function queueUrl(name: string): Promise<string> {
  const result = await sqs.send(new GetQueueUrlCommand({ QueueName: name }), timeout());
  if (!result.QueueUrl) throw new Error('Queue URL ausente');
  return result.QueueUrl;
}
export async function provisionQueues() {
  for (const name of [queueNames.dead, queueNames.input, queueNames.events]) {
    await sqs.send(new CreateQueueCommand({ QueueName: name, Attributes: { FifoQueue: 'true' } }), timeout());
  }
  const dead = await queueUrl(queueNames.dead);
  const input = await queueUrl(queueNames.input);
  const attributes = await sqs.send(new GetQueueAttributesCommand({ QueueUrl: dead, AttributeNames: ['QueueArn'] }), timeout());
  if (!attributes.Attributes?.QueueArn) throw new Error('DLQ ARN ausente');
  await sqs.send(new SetQueueAttributesCommand({ QueueUrl: input, Attributes: {
    RedrivePolicy: JSON.stringify({ deadLetterTargetArn: attributes.Attributes.QueueArn, maxReceiveCount: maxReceive }),
    VisibilityTimeout: '25',
  } }), timeout());
}
