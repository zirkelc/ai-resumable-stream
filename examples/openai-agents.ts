/**
 * A resumable stream of an OpenAI Agents SDK run, with a codec of its own.
 *
 *     pnpm example:openai-agents
 *
 * The library does not depend on the AI SDK. Any chunk type works with a `StreamCodec`, which
 * turns a chunk into a string for the store and back. Here the chunks are the stream events
 * of an agent run. `redis-memory-server` starts a throwaway Redis, and a fake model stands in
 * for OpenAI, so nothing has to be installed, paid for, or left running.
 */
import {
  Agent,
  run,
  setTracingDisabled,
  type Model,
  type ModelRequest,
  type RunItem,
  type RunItemStreamEvent,
  type RunRawModelStreamEvent,
  type RunStreamEvent,
} from "@openai/agents";
import { createClient } from "redis";
import { RedisMemoryServer } from "redis-memory-server";
import { createResumableStream, type StreamCodec } from "../src/index.js";
import { createRedisAdapter } from "../src/adapters/redis/index.js";

/**
 * The events of a run are class instances: a run item holds its agent, and an agent update
 * holds the whole agent with its tools. A chunk is the JSON form of an event, which the SDK
 * gives through `toJSON()`, so it can be stored and sent to a client.
 */
type AgentStreamChunk =
  | { type: `raw_model_stream_event`; data: RunRawModelStreamEvent[`data`] }
  | {
      type: `run_item_stream_event`;
      name: RunItemStreamEvent[`name`];
      item: ReturnType<RunItem[`toJSON`]>;
    }
  | { type: `agent_updated_stream_event`; agent: { name: string } };

function toChunk(event: RunStreamEvent): AgentStreamChunk {
  switch (event.type) {
    case `raw_model_stream_event`:
      return { type: event.type, data: event.data };
    case `run_item_stream_event`:
      return { type: event.type, name: event.name, item: event.item.toJSON() };
    case `agent_updated_stream_event`:
      return { type: event.type, agent: event.agent.toJSON() };
  }
}

async function* toChunks(events: AsyncIterable<RunStreamEvent>) {
  for await (const event of events) yield toChunk(event);
}

const CHUNK_TYPES = new Set<string>([
  `raw_model_stream_event`,
  `run_item_stream_event`,
  `agent_updated_stream_event`,
]);

/**
 * `decode` returns `undefined` for data that is not a chunk, for example one that an older
 * version of the application stored. The resume then drops that chunk and does not fail.
 */
const agentStreamCodec: StreamCodec<AgentStreamChunk> = {
  encode: (chunk) => JSON.stringify(chunk),
  decode: (data) => {
    try {
      const chunk = JSON.parse(data) as AgentStreamChunk;
      return CHUNK_TYPES.has(chunk?.type) ? chunk : undefined;
    } catch {
      return undefined;
    }
  },
};

/** Stands in for OpenAI. Slow enough that a client can disconnect mid-answer. */
function createFakeModel(text: string): Model {
  const words = text.split(/(?<= )/);
  return {
    async getResponse() {
      throw new Error(`This example only streams`);
    },
    async *getStreamedResponse(request: ModelRequest) {
      yield { type: `response_started` };
      for (const delta of words) {
        await new Promise((resolve) => setTimeout(resolve, 120));
        if (request.signal?.aborted) return;
        yield { type: `output_text_delta`, delta };
      }
      yield {
        type: `response_done`,
        response: {
          id: `resp_${crypto.randomUUID()}`,
          usage: { inputTokens: 8, outputTokens: words.length, totalTokens: 8 + words.length },
          output: [
            {
              type: `message`,
              id: `msg_${crypto.randomUUID()}`,
              role: `assistant`,
              status: `completed`,
              content: [{ type: `output_text`, text }],
            },
          ],
        },
      };
    },
  };
}

function log(actor: string, message: string) {
  console.log(`${actor.padEnd(8)} ${message}`);
}

function describe(chunk: AgentStreamChunk): string {
  if (chunk.type === `run_item_stream_event`) return `${chunk.name} (${chunk.item.type})`;
  if (chunk.type === `agent_updated_stream_event`) return `agent ${chunk.agent.name}`;
  return chunk.data.type === `output_text_delta` ? `"${chunk.data.delta}"` : chunk.data.type;
}

async function main() {
  // Tracing sends spans to OpenAI, and the fake model needs no account
  setTracingDisabled(true);

  const server = await RedisMemoryServer.create();
  const url = `redis://${await server.getHost()}:${await server.getPort()}`;
  const publisher = createClient({ url });
  const subscriber = createClient({ url });

  /**
   * Persisting a stream outlives the request that started it, so the work is handed to
   * `waitUntil` rather than awaited. A serverless runtime passes its own; here the
   * promises are collected so the clients are not closed underneath them.
   */
  const pending: Array<Promise<unknown>> = [];

  const streams = createResumableStream({
    adapter: createRedisAdapter({ publisher, subscriber }),
    codec: agentStreamCodec,
    waitUntil: (promise) => {
      pending.push(promise);
    },
  });

  const agent = new Agent({
    name: `Assistant`,
    instructions: `Answer in one sentence.`,
    model: createFakeModel(`Hello there, how can I help you today?`),
  });

  /** Runs the agent and gives its events as chunks. The signal stops the model request. */
  async function startRun(abortController: AbortController) {
    const result = await run(agent, `Say hello`, { stream: true, signal: abortController.signal });
    return ReadableStream.from(toChunks(result));
  }

  try {
    /**
     * A client starts a run and reads part of it, then loses its connection. Chunks keep being
     * persisted: the run is not tied to the client that asked for it.
     */
    const { stream } = await streams.startStream(await startRun(new AbortController()), {
      streamId: `run-1`,
    });

    const reader = stream.getReader();
    for (let seen = 0; seen < 4; seen += 1) {
      const { value } = await reader.read();
      log(`client`, describe(value!));
    }
    await reader.cancel();
    log(`client`, `disconnected`);

    /**
     * A later request picks the same run up by its id. It replays what the client missed and
     * then follows the rest live.
     */
    const resumed = await streams.resumeStream({ streamId: `run-1` });
    if (!resumed) throw new Error(`run-1 should still be running`);

    for await (const chunk of resumed) log(`resume`, describe(chunk));
    log(`resume`, `ended`);

    /** Once a run is over there is nothing to resume. */
    log(`resume`, `resuming again gives ${await streams.resumeStream({ streamId: `run-1` })}`);

    /**
     * Stopping reaches the run from anywhere: the request that says stop is never the request
     * that started the run. The abort controller is also the signal of the run, so the stop
     * ends the model request itself.
     */
    const abortController = new AbortController();
    const { stream: live } = await streams.startStream(await startRun(abortController), {
      streamId: `run-2`,
      abortController,
    });

    const liveReader = live.getReader();
    let received = 0;
    while (received < 3) {
      const { value } = await liveReader.read();
      log(`client`, describe(value!));
      received += 1;
    }

    log(`stop`, `stopping run-2`);
    await streams.stopStream({ streamId: `run-2` });

    while (true) {
      const { done, value } = await liveReader.read();
      if (done) break;
      log(`client`, describe(value!));
      received += 1;
    }
    log(`stop`, `run stopped after ${received} chunks`);
  } finally {
    await Promise.allSettled(pending);
    publisher.destroy();
    subscriber.destroy();
    await server.stop();
  }
}

await main();
