import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";

export const DEFAULT_OPENROUTER_URL = "https://openrouter.ai/api/v1/chat/completions";
export const DEFAULT_OPENROUTER_MODEL = "openrouter/auto";

/**
 * In-process ChildProcess-compatible adapter that streams a single prompt
 * through the OpenRouter Chat Completions API.
 *
 * Returning the same EventEmitter + stdout/stderr PassThrough contract as
 * `child_process.spawn` lets every AI route (/api/assistant, /api/run,
 * /api/explore/ai, /api/cv/ingest, CV Studio, etc.) run on Vercel Serverless
 * or locally without installing any external CLI binary.
 *
 * @param {string[]} args
 * @param {{ env?: Record<string, string | undefined>, fetchImpl?: typeof fetch }} [options]
 */
export function spawnOpenRouterCli(args, options = {}) {
  const child = new EventEmitter();
  const stdout = new PassThrough();
  const stderr = new PassThrough();
  const controller = new AbortController();

  // @ts-expect-error — runtime ChildProcess-compatible shape consumed by route handlers
  child.stdout = stdout;
  // @ts-expect-error
  child.stderr = stderr;
  // @ts-expect-error
  child.stdin = null;
  // @ts-expect-error
  child.pid = 0;
  // @ts-expect-error
  child.killed = false;
  // @ts-expect-error
  child.exitCode = null;
  // @ts-expect-error
  child.kill = () => {
    // @ts-expect-error
    child.killed = true;
    controller.abort();
    return true;
  };

  const env = options?.env ?? process.env;
  const apiKey = (env.OPENROUTER_API_KEY ?? "").trim();
  const model = (env.OPENROUTER_MODEL ?? "").trim() || DEFAULT_OPENROUTER_MODEL;
  const url = (env.OPENROUTER_BASE_URL ?? "").trim() || DEFAULT_OPENROUTER_URL;
  const fetchFn = options?.fetchImpl ?? globalThis.fetch;
  const prompt = (args ?? []).find((a) => typeof a === "string" && a.length > 0) ?? "";

  const finish = (code, signal = null) => {
    // @ts-expect-error
    child.exitCode = code;
    stdout.end();
    stderr.end();
    child.emit("exit", code, signal);
    child.emit("close", code, signal);
  };

  queueMicrotask(async () => {
    if (!apiKey) {
      stderr.write("OPENROUTER_API_KEY is not set. Add it to your environment variables (e.g. Vercel Project Settings or web/.env.local).\n");
      finish(1);
      return;
    }
    if (!prompt) {
      stderr.write("OpenRouter: empty prompt.\n");
      finish(1);
      return;
    }

    try {
      const res = await fetchFn(url, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${apiKey}`,
          "Content-Type": "application/json",
          "HTTP-Referer": "https://career-ops.org",
          "X-Title": "career-ops",
        },
        body: JSON.stringify({
          model,
          messages: [{ role: "user", content: prompt }],
          stream: true,
        }),
        signal: controller.signal,
      });

      if (!res.ok) {
        const errBody = await res.text().catch(() => "");
        let detail = errBody.trim();
        try {
          const parsed = JSON.parse(errBody);
          if (parsed?.error?.message) detail = parsed.error.message;
        } catch {
          /* raw text fallback */
        }
        stderr.write(`OpenRouter API error (${res.status}): ${detail || res.statusText}\n`);
        finish(1);
        return;
      }

      const contentType = (res.headers.get("content-type") ?? "").toLowerCase();
      if (!contentType.includes("text/event-stream") || !res.body) {
        const data = await res.json().catch(() => null);
        const text = data?.choices?.[0]?.message?.content ?? "";
        if (text) stdout.write(text);
        finish(0);
        return;
      }

      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";

      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split(/\r?\n/);
        buffer = lines.pop() ?? "";

        for (const rawLine of lines) {
          const line = rawLine.trim();
          if (!line.startsWith("data:")) continue;
          const payload = line.slice(5).trim();
          if (!payload || payload === "[DONE]") continue;
          try {
            const chunk = JSON.parse(payload);
            if (chunk?.error?.message) {
              stderr.write(`OpenRouter stream error: ${chunk.error.message}\n`);
              finish(1);
              return;
            }
            const delta = chunk?.choices?.[0]?.delta?.content;
            if (typeof delta === "string" && delta.length > 0) {
              stdout.write(delta);
            }
          } catch {
            /* ignore keep-alive or malformed SSE comments */
          }
        }
      }

      finish(0);
    } catch (err) {
      if (err?.name === "AbortError" || controller.signal.aborted) {
        finish(null, "SIGTERM");
        return;
      }
      stderr.write(`OpenRouter request failed: ${err?.message ?? String(err)}\n`);
      finish(1);
    }
  });

  return child;
}
