import assert from "node:assert/strict";
import test from "node:test";

import {
  deliverEmailWithRetry,
  EmailDeliveryError,
  MailTransport,
} from "../src/lib/email_delivery.js";

interface TestMessage {
  subject: string;
}

test("returns immediately after a successful delivery", async () => {
  let transportsCreated = 0;
  let transportsClosed = 0;
  const createTransport = (): MailTransport<TestMessage, string> => {
    transportsCreated += 1;
    return {
      sendMail: async (message) => `delivered:${message.subject}`,
      close: () => {
        transportsClosed += 1;
      },
    };
  };

  const result = await deliverEmailWithRetry(
    createTransport,
    { subject: "camera" },
    { maxAttempts: 3, retryDelayMs: 5_000 },
    () => assert.fail("successful delivery must not report a failure"),
  );

  assert.deepEqual(result, { info: "delivered:camera", attempts: 1 });
  assert.equal(transportsCreated, 1);
  assert.equal(transportsClosed, 1);
});

test("retries failures and preserves the successful attempt number", async () => {
  let attempts = 0;
  const failures: number[] = [];
  const waits: number[] = [];
  const createTransport = (): MailTransport<TestMessage, string> => ({
    sendMail: async () => {
      attempts += 1;
      if (attempts < 3) {
        throw new Error(`failure ${attempts}`);
      }
      return "delivered";
    },
  });

  const result = await deliverEmailWithRetry(
    createTransport,
    { subject: "camera" },
    { maxAttempts: 3, retryDelayMs: 250 },
    (_error, attempt) => failures.push(attempt),
    async (milliseconds) => {
      waits.push(milliseconds);
    },
  );

  assert.deepEqual(result, { info: "delivered", attempts: 3 });
  assert.deepEqual(failures, [1, 2]);
  assert.deepEqual(waits, [250, 250]);
});

test("throws after the final attempt without an extra delay", async () => {
  const failures: number[] = [];
  const waits: number[] = [];

  await assert.rejects(
    deliverEmailWithRetry(
      () => ({
        sendMail: async () => {
          throw new Error("smtp unavailable");
        },
      }),
      { subject: "camera" },
      { maxAttempts: 3, retryDelayMs: 250 },
      (_error, attempt) => failures.push(attempt),
      async (milliseconds) => {
        waits.push(milliseconds);
      },
    ),
    (error: unknown) => {
      assert.ok(error instanceof EmailDeliveryError);
      assert.equal(error.attempts, 3);
      assert.match(String(error.cause), /smtp unavailable/);
      return true;
    },
  );

  assert.deepEqual(failures, [1, 2, 3]);
  assert.deepEqual(waits, [250, 250]);
});
