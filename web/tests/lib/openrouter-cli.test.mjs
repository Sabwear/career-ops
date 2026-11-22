import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnOpenRouterCli } from "../../src/lib/openrouter-cli.mjs";

function collect(child) {
  return new Promise((resolve) => {
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => { stdout += d.toString(); });
    child.stderr.on("data", (d) => { stderr += d.toString(); });
    child.on("close", (code, signal) => resolve({ code, signal, stdout, stderr }));
  });
}

test("streams SSE deltas from OpenRouter to stdout and exits 0", async () => {
  const encoder = new TextEncoder();
  const body = new ReadableStream({
    start(controller) {
      controller.enqueue(encoder.encode('data: {"choices":[{"delta":{"content":"Hello "}}]}\n\n'));
      controller.enqueue(encoder.encode('data: {"choices":[{"delta":{"content":"world!"}}]}\n\n'));
      controller.enqueue(encoder.encode("data: [DONE]\n\n"));
      controller.close();
    },
  });

  let capturedAuth = "";
  let capturedBody = null;
  const fakeFetch = async (_url, init) => {
    capturedAuth = init.headers.Authorization;
    capturedBody = JSON.parse(init.body);
    return new Response(body, {
      status: 200,
      headers: { "content-type": "text/event-stream" },
    });
  };

  const child = spawnOpenRouterCli(["Say hello"], {
    env: { OPENROUTER_API_KEY: "sk-or-test", OPENROUTER_MODEL: "anthropic/claude-sonnet-4.5" },
    fetchImpl: fakeFetch,
  });

  const res = await collect(child);
  assert.equal(res.code, 0);
  assert.equal(res.stdout, "Hello world!");
  assert.equal(res.stderr, "");
  assert.equal(capturedAuth, "Bearer sk-or-test");
  assert.equal(capturedBody.model, "anthropic/claude-sonnet-4.5");
  assert.equal(capturedBody.messages[0].content, "Say hello");
});

test("returns exit code 1 with clear stderr when OPENROUTER_API_KEY is missing", async () => {
  const child = spawnOpenRouterCli(["Say hello"], { env: {} });
  const res = await collect(child);
  assert.equal(res.code, 1);
  assert.match(res.stderr, /OPENROUTER_API_KEY/);
});

test("surfaces OpenRouter HTTP error messages on stderr and exits 1", async () => {
  const fakeFetch = async () =>
    new Response(JSON.stringify({ error: { message: "Invalid API key" } }), {
      status: 401,
      headers: { "content-type": "application/json" },
    });

  const child = spawnOpenRouterCli(["Hi"], {
    env: { OPENROUTER_API_KEY: "sk-bad" },
    fetchImpl: fakeFetch,
  });

  const res = await collect(child);
  assert.equal(res.code, 1);
  assert.match(res.stderr, /401/);
  assert.match(res.stderr, /Invalid API key/);
});
