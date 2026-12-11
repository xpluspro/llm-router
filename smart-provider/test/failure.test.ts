import assert from "node:assert/strict";
import test from "node:test";
import { Flag, OpenAIHttpError, create } from "@oh-my-pi/pi-ai/error";
import { classifyFailure } from "../src/failure.js";

const now = Date.UTC(2026, 11, 11, 12);

test("explicit billing evidence, including machine codes, outweighs an outer 429", () => {
  const rejection = new OpenAIHttpError("Too many requests", {
    status: 429,
    bodyJson: { error: { type: "insufficient_balance", message: "Request rejected" } },
    headers: new Headers({ "retry-after": "60" }),
  });
  for (const error of [
    new Error("Gateway rejected request", { cause: rejection }),
    { errorStatus: 429, errorMessage: "账户余额不足，请充值后重试" },
    { errorMessage: "Your credit balance is too low to access this API" },
    { response: { status: 402 } },
  ]) assert.deepEqual(classifyFailure(error), { kind: "balance" });
});

test("quota/backoff does not mark a credential out of funds", () => {
  for (const error of [
    { status: 429, error: { code: "insufficient_quota", message: "Check billing details" } },
    { errorStatus: 403, errorMessage: "You exceeded your current quota" },
    { errorId: create(Flag.UsageLimit), errorMessage: "Usage restricted" },
    { error: { message: "每日配额已用尽" } },
    { status: 429, errorMessage: "quota exceeded" },
  ]) assert.deepEqual(classifyFailure(error), { kind: "quota" });
});

test("only failure fields count as evidence for a credential pause", () => {
  const envelope = { error: { message: "Permission denied" }, request: { body: "insufficient balance" } };
  assert.deepEqual(classifyFailure(JSON.stringify(envelope)), { kind: "other" });
  assert.deepEqual(classifyFailure({ errorMessage: "HTTP 401", content: [{ text: "余额不足" }] }), { kind: "other" });
  assert.deepEqual(classifyFailure({ errorClassificationMessage: "bad request", errorMessage: "echo: insufficient_balance" }), { kind: "other" });
  assert.deepEqual(classifyFailure(new Error("expected 429 tokens")), { kind: "other" });
});

test("Retry-After accepts seconds and HTTP dates from callbacks and transport errors", () => {
  const transport = Object.assign(new Error("rejected"), { status: 429, headers: new Headers({ "Retry-After": "2" }) });
  assert.deepEqual(classifyFailure(new Error("wrapped", { cause: transport })), { kind: "rate", retryAfterMs: 2000 });
  assert.deepEqual(classifyFailure("quota exceeded", { "Retry-After": new Date(now + 74000).toUTCString() }, 429, now), { kind: "quota", retryAfterMs: 74000 });
  assert.deepEqual(classifyFailure("", { "retry-after": new Date(now - 1000).toUTCString() }, 429, now), { kind: "rate", retryAfterMs: 0 });
  assert.deepEqual(classifyFailure("HTTP 429", { "retry-after": "0" }), { kind: "rate", retryAfterMs: 0 });
  for (const malformed of ["", "-2", "later", "Infinity", "2 bananas"]) {
    assert.deepEqual(classifyFailure({ errorStatus: 429 }, { "retry-after": malformed }), { kind: "rate" });
  }
});
