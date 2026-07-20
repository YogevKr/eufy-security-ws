export interface MailTransport<TMessage, TResult> {
  sendMail(message: TMessage): Promise<TResult>;
  close?(): void;
}

export interface EmailRetryOptions {
  maxAttempts: number;
  retryDelayMs: number;
}

export class EmailDeliveryError extends Error {
  constructor(
    public readonly attempts: number,
    options: ErrorOptions,
  ) {
    super(`Email delivery failed after ${attempts} attempts`, options);
    this.name = "EmailDeliveryError";
  }
}

const delay = (milliseconds: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, milliseconds));

export async function deliverEmailWithRetry<TMessage, TResult>(
  createTransport: () => MailTransport<TMessage, TResult>,
  message: TMessage,
  options: EmailRetryOptions,
  onAttemptFailure: (error: unknown, attempt: number) => void,
  wait: (milliseconds: number) => Promise<void> = delay,
): Promise<{ info: TResult; attempts: number }> {
  if (options.maxAttempts < 1) {
    throw new RangeError("maxAttempts must be at least 1");
  }

  let lastError: unknown;
  for (let attempt = 1; attempt <= options.maxAttempts; attempt += 1) {
    const transport = createTransport();
    try {
      const info = await transport.sendMail(message);
      return { info, attempts: attempt };
    } catch (error) {
      lastError = error;
      onAttemptFailure(error, attempt);
    } finally {
      transport.close?.();
    }

    if (attempt < options.maxAttempts) {
      await wait(options.retryDelayMs);
    }
  }

  throw new EmailDeliveryError(options.maxAttempts, { cause: lastError });
}
