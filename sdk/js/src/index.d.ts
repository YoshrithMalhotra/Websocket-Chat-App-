export declare const VERSION: string;
export declare const DEFAULT_BASE_URL: string;

export declare class StreamForgeError extends Error {
  status: number;
  code: string;
}

export interface ClientOptions {
  /** Defaults to STREAMFORGE_API_KEY. */
  apiKey?: string;
  /** Defaults to STREAMFORGE_URL, then http://localhost:8080. */
  baseUrl?: string;
  /** Retries after network errors, 429 and 5xx responses. Default 3. */
  maxRetries?: number;
  fetch?: typeof fetch;
}

export interface QueueConfig {
  name: string;
  /** Seconds a received message stays hidden. Default 30. */
  visibilityTimeout?: number;
  /** Deliveries before dead-lettering. Default 5. */
  maxAttempts?: number;
  /** Base of the exponential retry backoff, in seconds. Default 10. */
  retryDelay?: number;
  /** Seconds unprocessed messages are kept. */
  retention?: number;
  /** Create "<name>-dlq". Default true. */
  deadLetter?: boolean;
  /** Use this existing queue as the dead-letter queue. */
  deadLetterQueue?: string;
}

export interface QueueInfo {
  id: string;
  name: string;
  visibilityTimeout: number;
  maxAttempts: number;
  retryDelay: number;
  retention: number;
  deadLetterQueue: string | null;
  isDeadLetter: boolean;
  createdAt: Date;
  depth: { available: number; inFlight: number; delayed: number; total: number };
}

export interface Usage {
  period: string;
  plan: { id: string; name: string; price_usd_per_month: number; messages_per_month: number; max_queues: number; max_retention_seconds: number };
  messages_published: number;
  queues: number;
  stored_messages: number;
  stored_bytes: number;
}

export declare class StreamForge {
  constructor(options?: ClientOptions);
  createQueue(config: QueueConfig): Promise<QueueInfo>;
  listQueues(): Promise<QueueInfo[]>;
  deleteQueue(name: string): Promise<void>;
  usage(): Promise<Usage>;
  queue<T = unknown>(name: string): Queue<T>;
}

export interface PublishOptions {
  attributes?: Record<string, string>;
  /** Hide the message for this many seconds (max 900). */
  delaySeconds?: number;
}

export interface ReceiveOptions {
  /** 1-100. Default 1. */
  maxMessages?: number;
  /** Long-poll up to this many seconds when the queue is empty (max 20). */
  waitSeconds?: number;
  /** Override the queue's visibility timeout, in seconds. */
  visibilityTimeout?: number;
  signal?: AbortSignal;
}

export interface ConsumeOptions {
  /** Messages processed at once. Default 1. */
  concurrency?: number;
  /** Extend the visibility timeout while the handler runs. Default true. */
  autoExtend?: boolean;
  signal?: AbortSignal;
  onError?: (err: Error) => void;
}

export interface Consumer {
  /** Stop receiving and wait for running handlers to finish. */
  stop(): Promise<void>;
  /** Settles when the consumer stops; rejects on an authentication or missing-queue error. */
  done: Promise<void>;
}

export declare class Queue<T = unknown> {
  readonly name: string;
  info(): Promise<QueueInfo>;
  publish(body: T, options?: PublishOptions): Promise<{ id: string; availableAt: Date }>;
  publishBatch(messages: Array<{ body: T } & PublishOptions>): Promise<Array<{ id: string; availableAt: Date }>>;
  receive(options?: ReceiveOptions): Promise<Message<T>[]>;
  purge(): Promise<number>;
  redrive(): Promise<number>;
  consume(handler: (msg: Message<T>) => unknown | Promise<unknown>, options?: ConsumeOptions): Consumer;
}

export declare class Message<T = unknown> {
  readonly id: string;
  readonly body: T;
  readonly attributes: Record<string, string>;
  /** 1 on first delivery. */
  readonly attempt: number;
  readonly receipt: string;
  readonly enqueuedAt: Date;
  visibleUntil: Date;
  ack(): Promise<void>;
  nack(error?: unknown, options?: { delaySeconds?: number }): Promise<{ status: "retrying" | "dead_lettered" | "discarded"; retryAt?: Date }>;
  extend(seconds: number): Promise<void>;
}
