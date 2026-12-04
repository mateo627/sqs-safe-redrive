// Zero-dependency SQS client for the AWS JSON 1.0 protocol (POST with an
// X-Amz-Target header). Only the five calls the redrive needs. Every call
// takes an AbortSignal so the caller owns its deadline.
//
// Errors carry only the AWS error code and HTTP status. The service's message
// text (which can echo queue URLs and account ids) is not kept.

import { signRequest } from "./sigv4.mjs";

export class SqsError extends Error {
  constructor(code, status) {
    super(`SQS call failed: ${code}`);
    this.name = "SqsError";
    this.code = code;
    this.status = status;
  }
}

function errorCode(text) {
  try {
    const parsed = JSON.parse(text);
    const raw = typeof parsed.__type === "string" ? parsed.__type : typeof parsed.code === "string" ? parsed.code : "";
    const code = raw.includes("#") ? raw.slice(raw.lastIndexOf("#") + 1) : raw;
    return /^[A-Za-z0-9_.]{1,80}$/.test(code) ? code : "UnknownError";
  } catch {
    return "UnknownError";
  }
}

export function credentialsFromEnv(env = process.env) {
  if (!env.AWS_ACCESS_KEY_ID || !env.AWS_SECRET_ACCESS_KEY) return null;
  return {
    accessKeyId: env.AWS_ACCESS_KEY_ID,
    secretAccessKey: env.AWS_SECRET_ACCESS_KEY,
    sessionToken: env.AWS_SESSION_TOKEN || undefined
  };
}

export function createSqsClient({ endpoint, region = "us-east-1", credentials = null, fetchImpl = globalThis.fetch, clock = () => new Date() } = {}) {
  if (typeof endpoint !== "string" || !/^https?:\/\//.test(endpoint)) throw new TypeError("endpoint must be an http(s) URL");
  const url = new URL("/", endpoint).href;

  async function call(action, payload, { signal } = {}) {
    const body = JSON.stringify(payload);
    let headers = {
      "content-type": "application/x-amz-json-1.0",
      "x-amz-target": `AmazonSQS.${action}`
    };
    if (credentials) {
      headers = signRequest({ method: "POST", url, headers, body, region, service: "sqs", credentials, date: clock() });
    }
    const res = await fetchImpl(url, { method: "POST", headers, body, signal });
    const text = await res.text();
    if (!res.ok) throw new SqsError(errorCode(text), res.status);
    return text ? JSON.parse(text) : {};
  }

  return {
    async receive(queueUrl, { max = 10, waitTimeSeconds = 0, visibilityTimeout }, opts) {
      const payload = {
        QueueUrl: queueUrl,
        MaxNumberOfMessages: max,
        WaitTimeSeconds: waitTimeSeconds,
        MessageAttributeNames: ["All"],
        MessageSystemAttributeNames: ["All"]
      };
      if (visibilityTimeout !== undefined) payload.VisibilityTimeout = visibilityTimeout;
      const out = await call("ReceiveMessage", payload, opts);
      const list = Array.isArray(out.Messages) ? out.Messages : [];
      return list.map((m) => ({
        messageId: m.MessageId,
        receiptHandle: m.ReceiptHandle,
        body: m.Body,
        attributes: m.Attributes ?? {},
        messageAttributes: m.MessageAttributes ?? {}
      }));
    },
    async send(queueUrl, { body, messageAttributes }, opts) {
      const payload = { QueueUrl: queueUrl, MessageBody: body };
      if (messageAttributes && Object.keys(messageAttributes).length > 0) payload.MessageAttributes = messageAttributes;
      const out = await call("SendMessage", payload, opts);
      return { messageId: out.MessageId };
    },
    async delete(queueUrl, receiptHandle, opts) {
      await call("DeleteMessage", { QueueUrl: queueUrl, ReceiptHandle: receiptHandle }, opts);
    },
    async changeVisibilityBatch(queueUrl, entries, opts) {
      const out = await call(
        "ChangeMessageVisibilityBatch",
        {
          QueueUrl: queueUrl,
          Entries: entries.map((e) => ({ Id: e.id, ReceiptHandle: e.receiptHandle, VisibilityTimeout: e.visibilityTimeout }))
        },
        opts
      );
      return {
        successful: (out.Successful ?? []).map((s) => s.Id),
        failed: (out.Failed ?? []).map((f) => ({ id: f.Id, code: f.Code }))
      };
    },
    async approximateCount(queueUrl, opts) {
      const out = await call(
        "GetQueueAttributes",
        { QueueUrl: queueUrl, AttributeNames: ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"] },
        opts
      );
      const a = out.Attributes ?? {};
      return { visible: Number(a.ApproximateNumberOfMessages ?? 0), notVisible: Number(a.ApproximateNumberOfMessagesNotVisible ?? 0) };
    }
  };
}
