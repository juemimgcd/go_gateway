import OpenAI from "openai";
import { randomUUID } from "node:crypto";

const client = new OpenAI({
  baseURL: process.env.GATEWAY_ORIGIN + "/v1",
  apiKey: process.env.DEMO_GATEWAY_KEY,
  maxRetries: 0,
  timeout: 200_000,
});
const controller = new AbortController();
process.once("SIGINT", () => controller.abort());
const options = {signal: controller.signal, headers: {"X-Run-ID": randomUUID()}};
const cancelExample = process.argv.includes("--cancel");
const request = {model: process.env.CHAT_MODEL ?? "general-chat",
  messages: [{role: "user" as const, content: cancelExample ? "cancel-stream" : "Say hello."}]};

if (!cancelExample) {
  const reply = await client.chat.completions.create(request, options);
  console.log(reply.choices[0].message.content);
}
const events = await client.chat.completions.create({...request, stream: true}, options);
for await (const event of events) {
  if (cancelExample) {
    controller.abort();
    break;
  }
  process.stdout.write(event.choices[0]?.delta.content ?? "");
}
console.log();
