import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

import {
	APIError,
	GatewayConnection,
	ManagedGatewayConnection,
	SiGlobal,
	SiGlobalClient,
	gatewayURL,
} from "../dist/esm/index.js";

function adaptFakeGatewaySocket(socket) {
	let identify;
	const send = socket.send.bind(socket);
	socket.send = text => {
		const packet = JSON.parse(text);
		if (packet.op === "identify") identify = packet.data;
		send(text);
	};
	const onMessage = socket.onMessage.bind(socket);
	socket.onMessage = listener =>
		onMessage(data => {
			if (
				(typeof data === "string" || data instanceof ArrayBuffer) &&
				identify &&
				(!(data instanceof ArrayBuffer) || data.byteLength <= 1 << 20)
			) {
				const binary = data instanceof ArrayBuffer;
				const packet = JSON.parse(binary ? new TextDecoder().decode(data) : data);
				if (packet.op === "ready") {
					packet.data.process_id = identify.process_id;
					packet.data.shard_count = identify.shard_count;
					packet.data.shard_ids = identify.shard_ids;
					const text = JSON.stringify(packet);
					data = binary ? new TextEncoder().encode(text).buffer : text;
				}
			}
			listener(data);
		});
	return socket;
}

function connectWithFakeGateway(baseURL, apiKey, options) {
	const socketFactory = options.socketFactory;
	return GatewayConnection.connectWithCredential(baseURL, apiKey, {
		...options,
		autoHeartbeat: options.autoHeartbeat ?? false,
		socketFactory: url => adaptFakeGatewaySocket(socketFactory(url)),
	});
}

test("REST client unwraps the envelope, applies bearer auth, and encodes pages", async () => {
	let requestURL;
	let requestInit;
	const client = new SiGlobalClient({
		baseURL: "https://siglobal.example/prefix",
		token: "api-key",
		fetcher: async (url, init) => {
			requestURL = new URL(url);
			requestInit = init;
			return Response.json({
				success: true,
				data: {
					items: [
						{
							guild_id: "100",
							name: "test",
							status: "ACTIVE",
							created_at: 1,
							updated_at: 2,
						},
					],
					next_cursor: "cursor-next",
				},
				request_id: "req-1",
			});
		},
	});

	const page = await client.listGuilds({
		limit: 20,
		cursor: "cursor_1",
		order: "desc",
		status: "ACTIVE",
	});
	assert.equal(requestURL.pathname, "/prefix/v1/guilds");
	assert.equal(requestURL.searchParams.get("limit"), "20");
	assert.equal(requestURL.searchParams.get("cursor"), "cursor_1");
	assert.equal(requestURL.searchParams.get("order"), "desc");
	assert.equal(requestInit.headers.get("Authorization"), "Bearer api-key");
	assert.equal(page.items[0].guild_id, "100");
	assert.equal(page.next_cursor, "cursor-next");
});

test("REST client exposes server errors as APIError", async () => {
	const client = new SiGlobalClient({
		baseURL: "https://siglobal.example",
		token: "api-key",
		fetcher: async () =>
			Response.json(
				{
					success: false,
					error: { code: "FORBIDDEN", message: "permission required" },
					request_id: "req-denied",
				},
				{ status: 403 },
			),
	});
	await assert.rejects(client.getGuild("100"), error => {
		assert.ok(error instanceof APIError);
		assert.equal(error.statusCode, 403);
		assert.equal(error.code, "FORBIDDEN");
		assert.equal(error.requestID, "req-denied");
		return true;
	});
});

test("REST requests cannot escape the configured base URL", async () => {
	const client = new SiGlobalClient({
		baseURL: "https://siglobal.example/prefix",
		token: "api-key",
		fetcher: async () => {
			throw new Error("fetch should not be called");
		},
	});
	await assert.rejects(client.request("/../outside"), TypeError);
	assert.throws(() => gatewayURL("https://user:pass@siglobal.example"), TypeError);
});

test("registerGuildChannel provisions a guild, channel, and gateways with one request", async () => {
	const calls = [];
	const client = new SiGlobalClient({
		baseURL: "https://siglobal.example",
		token: "admin",
		fetcher: async (url, init) => {
			const requestURL = new URL(url);
			const body = init.body ? JSON.parse(init.body) : undefined;
			calls.push({ path: requestURL.pathname, method: init.method, body });
			return Response.json({
				success: true,
				data: {
					guild_id: "100",
					channel_id: "200",
					name: "general",
					status: "ACTIVE",
				},
				request_id: "registered",
			});
		},
	});

	const channel = await client.registerGuildChannel({
		guildID: "100",
		guildName: "Guild",
		channelID: "200",
		channelName: "general",
		gatewayIDs: ["gw-1", "gw-2", "gw-1"],
	});
	assert.equal(channel.channel_id, "200");
	assert.equal(calls.length, 1);
	assert.equal(calls[0].method, "PUT");
	assert.equal(calls[0].path, "/v1/guilds/100/channels/200");
	assert.deepEqual(calls[0].body, {
		guild_name: "Guild",
		channel_name: "general",
		gateway_ids: ["gw-1", "gw-2"],
	});
});

test("registerGuildChannel surfaces an already-registered guild without retrying", async () => {
	let calls = 0;
	const client = new SiGlobalClient({
		baseURL: "https://siglobal.example",
		token: "admin",
		fetcher: async () => {
			calls++;
			return Response.json(
				{
					success: false,
					error: {
						code: "RESOURCE_CONFLICT",
						message: "guild is already registered",
					},
					request_id: "duplicate",
				},
				{ status: 409 },
			);
		},
	});
	await assert.rejects(
		client.registerGuildChannel({
			guildID: "100",
			guildName: "Guild",
			channelID: "200",
			channelName: "general",
			gatewayIDs: ["gw-1", "gw-2"],
		}),
		error => {
			assert.ok(error instanceof APIError);
			assert.equal(error.code, "RESOURCE_CONFLICT");
			return true;
		},
	);
	assert.equal(calls, 1);
});

test("setupGuildChannel makes one registration request and waits for webhook readiness", async () => {
	let calls = 0;
	const client = new SiGlobalClient({
		baseURL: "https://siglobal.example",
		token: "admin",
		fetcher: async () => {
			calls++;
			return Response.json({
				success: true,
				data: {
					guild_id: "100",
					channel_id: "200",
					name: "general",
					status: "ACTIVE",
				},
				request_id: "registered",
			});
		},
	});
	const readinessCalls = [];
	const gateway = {
		ready: { gateway_id: "gw-1" },
		async waitForWebhookPool(channelID, timeoutMs) {
			readinessCalls.push({ channelID, timeoutMs });
			return 3;
		},
	};
	const result = await client.setupGuildChannel({
		guildID: "100",
		guildName: "Guild",
		channelID: "200",
		channelName: "general",
		gatewayIDs: ["gw-1", "gw-2"],
		gateway,
		webhookTimeoutMs: 1200,
	});

	assert.equal(calls, 1);
	assert.equal(result.channel.channel_id, "200");
	assert.equal(result.activeWebhooks, 3);
	assert.deepEqual(readinessCalls, [{ channelID: "200", timeoutMs: 1200 }]);
});

test("setupGuildChannel rejects a gateway outside the registration before making a request", async () => {
	let calls = 0;
	const client = new SiGlobalClient({
		baseURL: "https://siglobal.example",
		token: "admin",
		fetcher: async () => {
			calls++;
			throw new Error("fetch should not be called");
		},
	});
	await assert.rejects(
		client.setupGuildChannel({
			guildID: "100",
			guildName: "Guild",
			channelID: "200",
			channelName: "general",
			gatewayIDs: ["gw-2"],
			gateway: {
				ready: { gateway_id: "gw-1" },
				async waitForWebhookPool() {
					return 3;
				},
			},
		}),
		TypeError,
	);
	assert.equal(calls, 0);
});

test("gateway socket close before open settles connect as failure", async () => {
	let closeListener;
	let removedListeners = 0;
	let socketCloses = 0;
	const socket = {
		async open() {
			closeListener(1006, "closed");
		},
		send() {},
		close() {
			socketCloses++;
		},
		onMessage() {
			return () => removedListeners++;
		},
		onClose(listener) {
			closeListener = listener;
			return () => removedListeners++;
		},
		onError() {
			return () => removedListeners++;
		},
	};
	await assert.rejects(
		connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
			socketFactory: () => adaptFakeGatewaySocket(socket),
		}),
		/Gateway socket closed/,
	);
	assert.equal(removedListeners, 3);
	assert.equal(socketCloses, 1);
});

test("native gateway socket settles and removes listeners on every open outcome", async () => {
	const previousWebSocket = Object.getOwnPropertyDescriptor(globalThis, "WebSocket");
	const sockets = [];
	let scenario;
	class FakeWebSocket extends EventTarget {
		static OPEN = 1;
		readyState = 0;
		listeners = new Map();

		constructor() {
			super();
			sockets.push(this);
			queueMicrotask(() => {
				if (scenario === "close" || scenario === "error") {
					this.readyState = 3;
					this.dispatchEvent(new Event(scenario));
					return;
				}
				if (scenario !== "success") return;
				this.readyState = FakeWebSocket.OPEN;
				this.dispatchEvent(new Event("open"));
				this.dispatchEvent(
					new MessageEvent("message", {
						data: JSON.stringify({
							op: "hello",
							data: { heartbeat_interval: 30_000, protocol_version: 1 },
						}),
					}),
				);
			});
		}

		addEventListener(type, listener, options) {
			super.addEventListener(type, listener, options);
			if (!this.listeners.has(type)) this.listeners.set(type, new Set());
			this.listeners.get(type).add(listener);
		}

		removeEventListener(type, listener, options) {
			super.removeEventListener(type, listener, options);
			this.listeners.get(type)?.delete(listener);
		}

		send(text) {
			const packet = JSON.parse(text);
			if (packet.op !== "identify") return;
			this.dispatchEvent(
				new MessageEvent("message", {
					data: JSON.stringify({
						op: "ready",
						data: {
							session_id: "native-session",
							gateway_id: "native-gateway",
							process_id: packet.data.process_id,
							shard_count: packet.data.shard_count,
							shard_ids: packet.data.shard_ids,
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				}),
			);
		}

		close() {
			if (this.readyState === 3) return;
			this.readyState = 3;
			this.dispatchEvent(new Event("close"));
		}

		activeListenerCount() {
			return [...this.listeners.values()].reduce((count, listeners) => count + listeners.size, 0);
		}
	}

	Object.defineProperty(globalThis, "WebSocket", {
		configurable: true,
		writable: true,
		value: FakeWebSocket,
	});
	try {
		for (scenario of ["success", "close", "error", "timeout", "abort"]) {
			const controller = new AbortController();
			const options = { autoHeartbeat: false, openTimeoutMs: scenario === "timeout" ? 5 : 1000 };
			if (scenario === "abort") options.signal = controller.signal;
			const connecting = GatewayConnection.connectWithCredential(
				"https://siglobal.example",
				"sg_gateway_test",
				options,
			);
			if (scenario === "success") {
				const connection = await connecting;
				assert.equal(connection.ready.gateway_id, "native-gateway");
				connection.close();
			} else {
				if (scenario === "abort") setTimeout(() => controller.abort(), 0);
				await assert.rejects(connecting);
			}
			assert.equal(sockets.at(-1).activeListenerCount(), 0, `${scenario} leaked WebSocket listeners`);
		}
	} finally {
		if (previousWebSocket) {
			Object.defineProperty(globalThis, "WebSocket", previousWebSocket);
		} else {
			delete globalThis.WebSocket;
		}
	}
});

test("gateway connects with a permission-scoped credential and process shard assignment", async () => {
	let messageListener;
	let identify;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op !== "identify") return;
			identify = packet.data;
			messageListener(
				JSON.stringify({
					op: "ready",
					sequence: 1,
					data: {
						session_id: "session-process",
						gateway_id: "gateway-logical",
						process_id: "process-server-generated",
						shard_count: 3,
						shard_ids: [0, 2],
						heartbeat_interval: 30_000,
						server_time: 1,
						protocol_version: 1,
						resumed: false,
					},
				}),
			);
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await GatewayConnection.connectWithCredential(
		"https://siglobal.example",
		"sg_permanent_api_key",
		{
			socketFactory: () => adaptFakeGatewaySocket(socket),
			autoHeartbeat: false,
			shardCount: 3,
			shardIDs: [0, 2],
		},
	);
	assert.deepEqual(identify, {
		credential: "sg_permanent_api_key",
		process_id: connection.ready.process_id,
		shard_count: 3,
		shard_ids: [0, 2],
		protocol_version: 1,
	});
	assert.equal(connection.ready.gateway_id, "gateway-logical");
	assert.equal(connection.ready.process_id, identify.process_id);
	const disposers = Array.from({ length: 128 }, () => connection.onConfigSync(() => {}));
	assert.throws(() => connection.onConfigSync(() => {}), /listener limit exceeded/);
	disposers.forEach(dispose => dispose());
	assert.doesNotThrow(() => connection.onConfigSync(() => {}));
	connection.close();
});

test("gateway creates a process identity when Web Crypto is unavailable", async () => {
	const previousCrypto = Object.getOwnPropertyDescriptor(globalThis, "crypto");
	let messageListener;
	const socket = {
		async open() {
			messageListener(JSON.stringify({ op: "hello", data: { heartbeat_interval: 30_000, protocol_version: 1 } }));
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						id: packet.id,
						data: {
							session_id: "session-no-web-crypto",
							gateway_id: "gateway-no-web-crypto",
							process_id: packet.data.process_id,
							shard_count: packet.data.shard_count,
							shard_ids: packet.data.shard_ids,
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	Object.defineProperty(globalThis, "crypto", {
		configurable: true,
		value: undefined,
	});
	try {
		const connection = await GatewayConnection.connectWithCredential("https://siglobal.example", "sg_test", {
			socketFactory: () => socket,
			autoHeartbeat: false,
		});
		assert.match(connection.ready.process_id, /^proc_[a-z0-9]+_[a-z0-9]+_[a-z0-9]+$/);
		connection.close();
	} finally {
		if (previousCrypto) {
			Object.defineProperty(globalThis, "crypto", previousCrypto);
		} else {
			delete globalThis.crypto;
		}
	}
});

test("SiGlobal authenticates its process connection with the permanent credential", async () => {
	let messageListener;
	let identify;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op !== "identify") return;
			identify = packet.data;
			messageListener(
				JSON.stringify({
					op: "ready",
					sequence: 1,
					data: {
						session_id: "session-split-key",
						gateway_id: "gateway-logical",
						process_id: "process-split-key",
						shard_count: 1,
						shard_ids: [0],
						heartbeat_interval: 30_000,
						server_time: 1,
						protocol_version: 1,
						resumed: false,
					},
				}),
			);
			messageListener(
				JSON.stringify({
					op: "config_sync",
					sequence: 2,
					data: { guilds: [], settings: { heartbeat_interval: 30_000, webhook_pool_size: 1 } },
				}),
			);
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const client = new SiGlobal({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_connect_key",
		webhooks: { create: async () => ({ id: "unused", token: "unused" }), delete: async () => {} },
		gateway: { socketFactory: () => adaptFakeGatewaySocket(socket), autoHeartbeat: false },
	});
	await client.login();
	assert.equal(identify.credential, "sg_gateway_connect_key");
	client.destroy();
});

test("SiGlobal reconnects with the same process identity and resumes its session", async () => {
	const sockets = [];
	const identified = [];
	let resolveReconnected;
	const reconnected = new Promise(resolve => (resolveReconnected = resolve));
	let readyCount = 0;
	const client = new SiGlobal({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_connect_key",
		reconnect: { minRetryDelayMs: 1, maxRetryDelayMs: 1 },
		webhooks: { create: async () => ({ id: "unused", token: "unused" }), delete: async () => {} },
		gateway: {
			autoHeartbeat: false,
			socketFactory: () => {
				let messageListener;
				const closeListeners = new Set();
				const socket = {
					async open() {
						messageListener(
							JSON.stringify({
								op: "hello",
								data: { heartbeat_interval: 30_000, protocol_version: 1 },
							}),
						);
					},
					send(text) {
						const packet = JSON.parse(text);
						if (packet.op !== "identify") return;
						const attempt = identified.length;
						identified.push(packet.data);
						messageListener(
							JSON.stringify({
								op: "ready",
								sequence: attempt === 0 ? 1 : 3,
								data: {
									session_id: "session-reconnect",
									gateway_id: "gateway-reconnect",
									process_id: packet.data.process_id,
									shard_count: 1,
									shard_ids: [0],
									heartbeat_interval: 30_000,
									server_time: 1,
									protocol_version: 1,
									resumed: Boolean(packet.data.resume),
								},
							}),
						);
						messageListener(
							JSON.stringify({
								op: "config_sync",
								sequence: attempt === 0 ? 2 : 4,
								data: { guilds: [], settings: { heartbeat_interval: 30_000, webhook_pool_size: 1 } },
							}),
						);
					},
					close() {
						for (const listener of closeListeners) listener(1000, "closed");
					},
					onMessage(listener) {
						messageListener = listener;
						return () => {};
					},
					onClose(listener) {
						closeListeners.add(listener);
						return () => closeListeners.delete(listener);
					},
					onError() {
						return () => {};
					},
					disconnect() {
						for (const listener of closeListeners) listener(1006, "network failure");
					},
				};
				sockets.push(socket);
				return adaptFakeGatewaySocket(socket);
			},
		},
	});
	client.on("ready", () => {
		readyCount++;
		if (readyCount === 2) resolveReconnected();
	});

	await client.login();
	sockets[0].disconnect();
	await Promise.race([
		reconnected,
		new Promise((_, reject) => setTimeout(() => reject(new Error("reconnect timed out")), 1000)),
	]);
	assert.equal(identified.length, 2);
	assert.equal(identified[1].process_id, identified[0].process_id);
	assert.deepEqual(identified[1].resume, {
		session_id: "session-reconnect",
		process_id: identified[0].process_id,
		sequence: 2,
	});
	sockets[1].disconnect();
	client.destroy();
	await new Promise(resolve => setTimeout(resolve, 10));
	assert.equal(identified.length, 2, "destroy started another reconnect");
});

test("SiGlobal starts a fresh session with the retained process ID when resume expires", async () => {
	const identified = [];
	let resolveReconnected;
	const reconnected = new Promise(resolve => (resolveReconnected = resolve));
	let readyCount = 0;
	const client = new SiGlobal({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_connect_key",
		reconnect: { minRetryDelayMs: 1, maxRetryDelayMs: 1 },
		webhooks: { create: async () => ({ id: "unused", token: "unused" }), delete: async () => {} },
		gateway: {
			autoHeartbeat: false,
			socketFactory: () => {
				let messageListener;
				const closeListeners = new Set();
				const attempt = identified.length;
				const socket = {
					async open() {
						messageListener(
							JSON.stringify({
								op: "hello",
								data: { heartbeat_interval: 30_000, protocol_version: 1 },
							}),
						);
					},
					send(text) {
						const packet = JSON.parse(text);
						if (packet.op !== "identify") return;
						identified.push(packet.data);
						if (attempt === 1) {
							messageListener(
								JSON.stringify({
									op: "error",
									data: { code: "INVALID_REQUEST", message: "resume expired" },
								}),
							);
							return;
						}
						messageListener(
							JSON.stringify({
								op: "ready",
								sequence: 1,
								data: {
									session_id: `session-${attempt}`,
									gateway_id: "gateway-reconnect",
									process_id: packet.data.process_id,
									shard_count: 1,
									shard_ids: [0],
									heartbeat_interval: 30_000,
									server_time: 1,
									protocol_version: 1,
									resumed: false,
								},
							}),
						);
						messageListener(
							JSON.stringify({
								op: "config_sync",
								sequence: 2,
								data: { guilds: [], settings: { heartbeat_interval: 30_000, webhook_pool_size: 1 } },
							}),
						);
					},
					close() {
						for (const listener of closeListeners) listener(1000, "closed");
					},
					onMessage(listener) {
						messageListener = listener;
						return () => {};
					},
					onClose(listener) {
						closeListeners.add(listener);
						return () => closeListeners.delete(listener);
					},
					onError() {
						return () => {};
					},
					disconnect() {
						for (const listener of closeListeners) listener(1006, "network failure");
					},
				};
				return adaptFakeGatewaySocket(socket);
			},
		},
	});
	client.on("error", () => {});
	client.on("ready", () => {
		readyCount++;
		if (readyCount === 2) resolveReconnected();
	});

	await client.login();
	const firstSocket = client.gateway;
	firstSocket.close();
	await Promise.race([
		reconnected,
		new Promise((_, reject) => setTimeout(() => reject(new Error("fresh-session reconnect timed out")), 1000)),
	]);
	assert.equal(identified.length, 3);
	assert.ok(identified[1].resume);
	assert.equal(identified[2].resume, undefined);
	assert.equal(identified[2].process_id, identified[0].process_id);
	client.destroy();
});

test("gateway close rejects pending requests", async () => {
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			if (JSON.parse(text).op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
	});
	const pending = connection.createMessage(
		{
			ownership_generation: 1,
			message: {
				message_id: "123",
				guild_id: "100",
				channel_id: "1001",
				author: { id: "42", username: "alice" },
				content: "pending",
				timestamp: 1,
			},
		},
		{ id: "pending-request" },
	);
	connection.close();
	await assert.rejects(pending, /closed by client/);
});

test("gateway inbound packet queue closes when the consumer stops reading", async () => {
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op !== "identify") return;
			messageListener(
				JSON.stringify({
					op: "ready",
					data: {
						session_id: "session-bounded-queue",
						gateway_id: "gateway-bounded-queue",
						process_id: packet.data.process_id,
						shard_count: 1,
						shard_ids: [0],
						heartbeat_interval: 30_000,
						server_time: 1,
						protocol_version: 1,
						resumed: false,
					},
				}),
			);
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => socket,
	});
	for (let sequence = 1; sequence <= 129; sequence++) {
		messageListener(JSON.stringify({ op: "test_event", sequence, data: {} }));
	}
	await assert.rejects(connection.read(), /inbound packet queue exceeded 128 packets/);
	connection.close();
});

test("gateway request IDs cannot be reused after timeout and late replies are ignored", async () => {
	let messageListener;
	const sent = [];
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			sent.push(packet);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
		autoHeartbeat: false,
		resume: { session_id: "session-1", sequence: 10 },
	});
	await assert.rejects(connection.request("first", {}, { id: "reused-id", timeoutMs: 5 }), /timed out/i);
	await assert.rejects(connection.request("second", {}, { id: "reused-id" }), /already completed or timed out/i);

	const next = connection.request("third", {}, { id: "next-id", responseOp: "ack" });
	messageListener(JSON.stringify({ op: "ack", id: "reused-id", data: { stale: true } }));
	messageListener(JSON.stringify({ op: "ack", id: "next-id", data: { current: true } }));
	assert.deepEqual((await next).data, { current: true });
	assert.equal(sent.filter(packet => packet.id === "reused-id").length, 1);
	connection.close();
});

test("gateway rejects malformed correlated packets instead of resolving pending work", async () => {
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						sequence: 1,
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
				messageListener(
					JSON.stringify({
						op: "config_sync",
						sequence: 2,
						data: { guilds: [], settings: { webhook_pool_size: 1 } },
					}),
				);
			} else if (packet.op === "message_create") {
				messageListener(JSON.stringify({ op: "message_ack", id: packet.id }));
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
		autoHeartbeat: false,
	});
	await assert.rejects(
		connection.createMessage(
			{
				ownership_generation: 1,
				message: {
					message_id: "123",
					guild_id: "100",
					channel_id: "1001",
					author: { id: "42", username: "alice" },
					content: "pending",
					timestamp: 1,
				},
			},
			{ id: "malformed-ack" },
		),
		/invalid operation or data payload/i,
	);
	connection.close();
});

test("gateway rejects dispatch sequence gaps", async () => {
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			if (JSON.parse(text).op !== "identify") return;
			messageListener(
				JSON.stringify({
					op: "ready",
					sequence: 1,
					data: {
						session_id: "session-1",
						gateway_id: "gateway-1",
						heartbeat_interval: 30_000,
						server_time: 1,
						protocol_version: 1,
						resumed: false,
					},
				}),
			);
			messageListener(
				JSON.stringify({
					op: "config_sync",
					sequence: 3,
					data: { guilds: [], settings: { webhook_pool_size: 1 } },
				}),
			);
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	await assert.rejects(
		connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
			socketFactory: () => adaptFakeGatewaySocket(socket),
			autoHeartbeat: false,
		}),
		/sequence gap/i,
	);
});

test("gateway accepts a forward sequence jump on resumed ready", async () => {
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			if (JSON.parse(text).op !== "identify") return;
			messageListener(
				JSON.stringify({
					op: "ready",
					sequence: 8,
					data: {
						session_id: "session-resumed",
						gateway_id: "gateway-1",
						heartbeat_interval: 30_000,
						server_time: 1,
						protocol_version: 1,
						resumed: true,
					},
				}),
			);
			messageListener(
				JSON.stringify({
					op: "config_sync",
					sequence: 9,
					data: { guilds: [], settings: { webhook_pool_size: 1 } },
				}),
			);
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
		autoHeartbeat: false,
		resume: { session_id: "session-resumed", process_id: "process-1", sequence: 4 },
	});
	assert.equal(connection.lastSequence, 9);
	connection.close();
});

test("gateway heartbeat acknowledgements are consumed instead of filling the event queue", async () => {
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
			} else if (packet.op === "heartbeat") {
				messageListener(
					JSON.stringify({
						op: "heartbeat_ack",
						id: packet.id,
						data: { server_time: 1 },
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
		autoHeartbeat: false,
	});
	connection.heartbeat();
	messageListener(JSON.stringify({ op: "gateway_status", data: {} }));
	assert.equal((await connection.read()).op, "gateway_status");
	connection.close();
});

test("TypeScript gateway payload matches the shared Go protocol fixture", async () => {
	const fixture = JSON.parse(
		await readFile(new URL("../../protocol-fixtures/message_create.json", import.meta.url), "utf8"),
	);
	let messageListener;
	let sentMessage;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
			} else if (packet.op === "message_create") {
				sentMessage = packet;
				messageListener(
					JSON.stringify({
						op: "message_ack",
						id: packet.id,
						data: { accepted: true, global_message_id: "global-1", status: "QUEUED", duplicate: false },
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
	});
	await connection.createMessage(fixture.data, { id: fixture.id });
	assert.equal(sentMessage.op, fixture.op);
	assert.equal(sentMessage.id, fixture.id);
	assert.deepEqual(sentMessage.data, fixture.data);
	connection.close();
});

test("TypeScript client preserves optional session status from shared config_sync fixture", async () => {
	const fixture = JSON.parse(
		await readFile(new URL("../../protocol-fixtures/config_sync_status.json", import.meta.url), "utf8"),
	);
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			if (JSON.parse(text).op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						sequence: 11,
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: true,
						},
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
		autoHeartbeat: false,
		resume: { session_id: "session-1", sequence: 10 },
	});
	const sync = new Promise(resolve => connection.onConfigSync(resolve));
	messageListener(JSON.stringify(fixture));
	const config = await sync;
	assert.equal(config.session.session_id, "sess_0123456789abcdef0123456789abcdef");
	assert.equal(config.session.latency_ms, 42);
	assert.equal(config.session.draining, false);
	connection.close();
});

test("gateway client accepts ArrayBuffer text frames and rejects oversized frames", async () => {
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(packet) {
			if (JSON.parse(packet).op === "identify") {
				messageListener(
					new TextEncoder().encode(
						JSON.stringify({
							op: "ready",
							data: {
								session_id: "session-1",
								gateway_id: "gateway-1",
								heartbeat_interval: 30_000,
								server_time: 1,
								protocol_version: 1,
								resumed: false,
							},
						}),
					).buffer,
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
	});
	assert.equal(connection.ready.session_id, "session-1");
	messageListener(new ArrayBuffer((1 << 20) + 1));
	await assert.rejects(connection.read(), /1 MiB/i);
	connection.close();
});

test("gateway client accepts a wrapper-provided socket adapter and sends plain wire JSON", async () => {
	const sent = [];
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			sent.push(packet);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
			} else if (packet.op === "message_create") {
				messageListener(
					JSON.stringify({
						op: "message_ack",
						id: packet.id,
						data: {
							accepted: true,
							global_message_id: "global-1",
							status: "ACCEPTED",
							duplicate: false,
						},
					}),
				);
			} else if (packet.op === "webhook_register") {
				messageListener(
					JSON.stringify({
						op: "config_sync",
						id: packet.id,
						data: {
							guilds: [],
							settings: { heartbeat_interval: 30_000, webhook_pool_size: 3 },
						},
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	let socketURL;
	const client = new SiGlobalClient({
		baseURL: "https://siglobal.example/base",
	});
	const connection = await connectWithFakeGateway(client.baseURL.toString(), "sg_gateway_test", {
		socketFactory: url => ((socketURL = url), adaptFakeGatewaySocket(socket)),
	});
	assert.equal(socketURL, "wss://siglobal.example/base/v1/gateway");
	assert.equal(connection.ready.session_id, "session-1");

	const ack = await connection.createMessage(
		{
			ownership_generation: 4,
			message: {
				message_id: "123",
				guild_id: "100",
				channel_id: "1001",
				author: { id: "42", username: "bot" },
				content: "hello",
				timestamp: 1,
			},
		},
		{ id: "event-1" },
	);
	assert.equal(ack.accepted, true);
	assert.equal(ack.global_message_id, "global-1");
	assert.equal(sent[0].op, "identify");
	assert.equal(sent[0].data.credential, "sg_gateway_test");
	assert.ok(sent[0].data.process_id);
	assert.equal(sent[1].op, "message_create");
	assert.equal(sent[1].id, "event-1");
	assert.equal(sent[1].data.message.content, "hello");
	const config = await connection.registerWebhook(
		{
			channel_id: "1001",
			ownership_generation: 4,
			webhook_id: "webhook-1",
			token: "secret",
		},
		{ id: "webhook-registration-1" },
	);
	assert.equal(config.settings.webhook_pool_size, 3);
	assert.equal(sent[2].id, "webhook-registration-1");
	connection.close();
});

test("gateway SDK provisions queued webhook requests and waits for config_sync readiness", async () => {
	let messageListener;
	let registrationCount = 0;
	let thirdRegistrationResolve;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
			} else if (packet.op === "webhook_register") {
				registrationCount++;
				messageListener(
					JSON.stringify({
						op: "config_sync",
						id: packet.id,
						data: {
							guilds: [
								{
									guild_id: "100",
									name: "Guild",
									status: "ACTIVE",
									channels: [
										{
											channel_id: "200",
											name: "general",
											status: "ACTIVE",
											owned: true,
											ownership_generation: 4,
											lease_expires_at: null,
											active_webhooks: registrationCount,
										},
									],
								},
							],
							settings: { heartbeat_interval: 30_000, webhook_pool_size: 2 },
						},
					}),
				);
				if (registrationCount === 3) thirdRegistrationResolve?.();
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
	});
	const created = [];
	const errors = [];
	const thirdRegistration = new Promise(resolve => {
		thirdRegistrationResolve = resolve;
	});
	messageListener(
		JSON.stringify({
			op: "webhook_create",
			data: {
				request_id: "request-1",
				guild_id: "100",
				channel_id: "200",
				ownership_generation: 4,
				count: 2,
			},
		}),
	);
	connection.handleWebhookRequests({
		async prepare() {
			return {
				async createWebhook(index) {
					created.push(index);
					return { webhook_id: `webhook-${index}`, token: `token-${index}` };
				},
				async deleteWebhook() {},
			};
		},
		onError(error) {
			errors.push(error);
		},
	});

	const activeWebhooks = await connection.waitForWebhookPool("200", 1000);
	assert.equal(activeWebhooks, 2);
	assert.equal(registrationCount, 2);
	assert.deepEqual(created, [1, 2]);
	assert.deepEqual(errors, []);

	messageListener(
		JSON.stringify({
			op: "webhook_repair",
			data: {
				request_id: "request-2",
				guild_id: "100",
				channel_id: "200",
				ownership_generation: 4,
				count: 1,
			},
		}),
	);
	await thirdRegistration;
	assert.equal(await connection.waitForWebhookPool("200", 1000), 3);
	assert.deepEqual(created, [1, 2, 1]);
	connection.close();
});

test("SiGlobal reuses a webhook after an ambiguous registration disconnect", async () => {
	const sockets = [];
	const created = [];
	const deleted = [];

	function configSync(activeWebhooks) {
		return {
			guilds: [
				{
					guild_id: "100",
					name: "Guild",
					status: "ACTIVE",
					channels: [
						{
							channel_id: "200",
							name: "general",
							status: activeWebhooks ? "ACTIVE" : "NEEDS_REPAIR",
							owned: true,
							ownership_generation: 4,
							lease_expires_at: null,
							active_webhooks: activeWebhooks,
						},
					],
				},
			],
			settings: { heartbeat_interval: 30_000, webhook_pool_size: 1 },
		};
	}

	function makeSocket(dropRegistrationAck) {
		let messageListener;
		const closeListeners = new Set();
		const registrations = [];
		const registrationWaiters = [];
		let closed = false;
		const emit = packet => messageListener?.(JSON.stringify(packet));
		const closeFromServer = () => {
			if (closed) return;
			closed = true;
			for (const listener of closeListeners) listener(1006, "connection lost");
		};
		const socket = {
			async open() {
				emit({ op: "hello", data: { heartbeat_interval: 30_000, protocol_version: 1 } });
			},
			send(text) {
				const packet = JSON.parse(text);
				if (packet.op === "identify") {
					emit({
						op: "ready",
						data: {
							session_id: `session-${sockets.length}`,
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					});
					emit({ op: "config_sync", data: configSync(0) });
				} else if (packet.op === "webhook_register") {
					registrations.push(packet.data);
					registrationWaiters.shift()?.(packet.data);
					if (dropRegistrationAck) {
						queueMicrotask(closeFromServer);
					} else {
						emit({ op: "config_sync", id: packet.id, data: configSync(1) });
					}
				}
			},
			close: closeFromServer,
			onMessage(listener) {
				messageListener = listener;
				return () => {};
			},
			onClose(listener) {
				closeListeners.add(listener);
				return () => closeListeners.delete(listener);
			},
			onError() {
				return () => {};
			},
			nextRegistration() {
				if (registrations.length > 0) return Promise.resolve(registrations.shift());
				return new Promise(resolve => registrationWaiters.push(resolve));
			},
			emit,
		};
		sockets.push(socket);
		return socket;
	}

	const siglobal = new SiGlobal({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_test",
		gateway: {
			socketFactory: () => adaptFakeGatewaySocket(makeSocket(sockets.length === 0)),
			autoHeartbeat: false,
		},
		webhooks: {
			async create(channelID, index) {
				const webhook = { id: `discord-webhook-${created.length + 1}`, token: `token-${created.length + 1}` };
				created.push({ channelID, index, webhook });
				return webhook;
			},
			async delete(channelID, webhookID) {
				deleted.push({ channelID, webhookID });
			},
		},
	});
	const closeNotice = new Promise(resolve => siglobal.on("close", resolve));
	siglobal.on("error", () => {});

	await siglobal.login();
	sockets[0].emit({
		op: "webhook_create",
		data: {
			request_id: "create-1",
			guild_id: "100",
			channel_id: "200",
			ownership_generation: 4,
			count: 1,
		},
	});
	const firstRegistration = sockets[0].nextRegistration();
	const firstWebhook = await firstRegistration;
	await closeNotice;
	assert.equal(firstWebhook.webhook_id, "discord-webhook-1");

	await siglobal.login();
	sockets[1].emit({
		op: "webhook_create",
		data: {
			request_id: "create-2",
			guild_id: "100",
			channel_id: "200",
			ownership_generation: 4,
			count: 1,
		},
	});
	const secondWebhook = await sockets[1].nextRegistration();
	assert.equal(secondWebhook.webhook_id, firstWebhook.webhook_id);
	assert.equal(created.length, 1);
	assert.deepEqual(deleted, []);
	siglobal.destroy();
});

test("SiGlobal cleans up a webhook created after its gateway disconnects", async () => {
	let messageListener;
	let resolveCreate;
	let resolveCreateStarted;
	let resolveDelete;
	let registerCount = 0;
	const createStarted = new Promise(resolve => (resolveCreateStarted = resolve));
	const deleted = new Promise(resolve => (resolveDelete = resolve));
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "session-provision-close",
							gateway_id: "gateway-provision-close",
							process_id: packet.data.process_id,
							shard_count: 1,
							shard_ids: [0],
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
				messageListener(
					JSON.stringify({
						op: "config_sync",
						sequence: 1,
						data: {
							guilds: [
								{
									guild_id: "100",
									name: "Guild",
									status: "ACTIVE",
									channels: [
										{
											channel_id: "200",
											name: "general",
											status: "NEEDS_REPAIR",
											owned: true,
											ownership_generation: 1,
											active_webhooks: 0,
										},
									],
								},
							],
							settings: { heartbeat_interval: 30_000, webhook_pool_size: 1 },
						},
					}),
				);
			} else if (packet.op === "webhook_register") {
				registerCount++;
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const client = new SiGlobal({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_test",
		reconnect: { enabled: false },
		webhooks: {
			create() {
				resolveCreateStarted();
				return new Promise(resolve => (resolveCreate = resolve));
			},
			async delete(_channelID, webhookID) {
				resolveDelete(webhookID);
			},
		},
		gateway: { socketFactory: () => adaptFakeGatewaySocket(socket), autoHeartbeat: false },
	});
	client.on("error", () => {});
	await client.login();
	messageListener(
		JSON.stringify({
			op: "webhook_create",
			data: {
				request_id: "provision-close",
				guild_id: "100",
				channel_id: "200",
				ownership_generation: 1,
				count: 1,
			},
		}),
	);
	await createStarted;
	client.gateway.close();
	resolveCreate({ id: "discord-webhook-unregistered", token: "secret-token" });
	assert.equal(await deleted, "discord-webhook-unregistered");
	assert.equal(registerCount, 0, "disconnected gateway attempted webhook registration");
	client.destroy();
});

test("SiGlobal keeps an unconfirmed webhook tracked when cleanup fails after ownership transfer", async () => {
	let messageListener;
	let sequence = 0;
	let createResolve;
	let createStartedResolve;
	let registerResolve;
	let deleteAttempts = 0;
	const registrations = [];
	const errors = [];
	const createStarted = new Promise(resolve => {
		createStartedResolve = resolve;
	});
	const registered = new Promise(resolve => {
		registerResolve = resolve;
	});
	const config = (generation, activeWebhooks) => ({
		guilds: [
			{
				guild_id: "100",
				name: "Guild",
				status: "ACTIVE",
				channels: [
					{
						channel_id: "200",
						name: "general",
						status: activeWebhooks ? "ACTIVE" : "NEEDS_REPAIR",
						owned: true,
						ownership_generation: generation,
						lease_expires_at: null,
						active_webhooks: activeWebhooks,
					},
				],
			},
		],
		settings: { heartbeat_interval: 30_000, webhook_pool_size: 1 },
	});
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
				messageListener(
					JSON.stringify({
						op: "config_sync",
						sequence: ++sequence,
						data: config(4, 0),
					}),
				);
			} else if (packet.op === "webhook_register") {
				registrations.push(packet.data);
				registerResolve(packet.data);
				messageListener(
					JSON.stringify({
						op: "config_sync",
						id: packet.id,
						sequence: ++sequence,
						data: config(5, 1),
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
		emit(packet) {
			messageListener(JSON.stringify(packet));
		},
	};
	const siglobal = new SiGlobal({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_test",
		webhooks: {
			create() {
				createStartedResolve();
				return new Promise(resolve => {
					createResolve = resolve;
				});
			},
			async delete() {
				deleteAttempts++;
				if (deleteAttempts === 1) throw new Error("temporary Discord cleanup failure");
			},
		},
		gateway: { socketFactory: () => adaptFakeGatewaySocket(socket), autoHeartbeat: false },
	});
	siglobal.on("error", error => errors.push(error));
	await siglobal.login();

	socket.emit({
		op: "webhook_create",
		data: {
			request_id: "old-owner-request",
			guild_id: "100",
			channel_id: "200",
			ownership_generation: 4,
			count: 1,
		},
	});
	await createStarted;
	socket.emit({
		op: "config_sync",
		sequence: ++sequence,
		data: config(5, 0),
	});
	createResolve({ id: "discord-webhook-1", token: "secret-token" });
	await new Promise(resolve => setImmediate(resolve));
	assert.equal(deleteAttempts, 1);
	assert.equal(errors.length, 1);

	socket.emit({
		op: "webhook_create",
		data: {
			request_id: "new-owner-request",
			guild_id: "100",
			channel_id: "200",
			ownership_generation: 5,
			count: 1,
		},
	});
	const registration = await registered;
	assert.equal(registration.webhook_id, "discord-webhook-1");
	assert.equal(registrations.length, 1);
	assert.equal(deleteAttempts, 1);
	siglobal.destroy();
});

test("gateway client fans 20 concurrent shard messages through one session", async () => {
	let messageListener;
	const seen = new Set();
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "shared-session",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
			} else if (packet.op === "message_create") {
				seen.add(packet.id);
				messageListener(
					JSON.stringify({
						op: "message_ack",
						id: packet.id,
						data: {
							accepted: true,
							global_message_id: packet.id,
							status: "ACCEPTED",
							duplicate: false,
						},
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
	});
	const relays = await Promise.all(
		Array.from({ length: 20 }, (_, shard) =>
			connection.createMessage(
				{
					ownership_generation: 1,
					message: {
						message_id: `message-${shard}`,
						guild_id: "100",
						channel_id: "200",
						author: { id: `user-${shard}`, username: `shard-${shard}` },
						content: `hello ${shard}`,
						timestamp: 1,
					},
				},
				{ id: `relay-${shard}` },
			),
		),
	);
	assert.equal(seen.size, 20);
	assert.equal(relays.length, 20);
	assert.equal(connection.ready.session_id, "shared-session");
	connection.close();
});

test("SiGlobal attaches many shard sources and deduplicates the same source message", async () => {
	let messageListener;
	let connections = 0;
	const sent = [];
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 30_000, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			sent.push(packet);
			if (packet.op === "identify") {
				connections++;
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "one-session",
							gateway_id: "gateway-1",
							heartbeat_interval: 30_000,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
				messageListener(
					JSON.stringify({
						op: "config_sync",
						sequence: 1,
						data: {
							guilds: [
								{
									guild_id: "100",
									name: "guild",
									status: "ACTIVE",
									channels: [
										{
											channel_id: "200",
											name: "channel",
											status: "ACTIVE",
											owned: true,
											ownership_generation: 2,
											lease_expires_at: 300,
											active_webhooks: 1,
										},
									],
								},
							],
							settings: { heartbeat_interval: 30_000, webhook_pool_size: 1 },
						},
					}),
				);
			} else if (packet.op === "message_create") {
				messageListener(
					JSON.stringify({
						op: "message_ack",
						id: packet.id,
						data: {
							accepted: true,
							global_message_id: packet.id,
							status: "ACCEPTED",
							duplicate: false,
						},
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const siglobal = new SiGlobal({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_test",
		webhooks: {
			async create() {
				return { id: "unused", token: "unused" };
			},
			async delete() {},
		},
		gateway: { socketFactory: () => adaptFakeGatewaySocket(socket) },
	});
	await siglobal.login();
	const sources = Array.from({ length: 20 }, () => {
		let listener;
		let detached = false;
		const unsubscribe = siglobal.attachShard({
			onMessageCreate(callback) {
				listener = callback;
				return () => {
					detached = true;
					listener = undefined;
				};
			},
		});
		return { emit: message => listener?.(message), isDetached: () => detached, unsubscribe };
	});
	const duplicate = {
		id: "same-message",
		guildID: "100",
		channelID: "200",
		author: { id: "user", username: "bot" },
		content: "same source message",
		createdAt: 1_000,
	};
	sources[0].emit(duplicate);
	sources[1].emit(duplicate);
	for (let shard = 2; shard < sources.length; shard++) {
		sources[shard].emit({ ...duplicate, id: `message-${shard}`, content: `shard ${shard}` });
	}
	await new Promise(resolve => setTimeout(resolve, 10));
	assert.equal(connections, 1);
	assert.equal(sent.filter(packet => packet.op === "message_create").length, 19);
	siglobal.destroy();
	assert.equal(
		sources.every(source => source.isDetached()),
		true,
	);
});

test("SiGlobal applies authoritative config_sync in dispatch order", async () => {
	let messageListener;
	let syncEvents = 0;
	const emit = packet => messageListener(JSON.stringify(packet));
	const config = owned => ({
		guilds: [
			{
				guild_id: "100",
				name: "guild",
				status: "ACTIVE",
				channels: [
					{
						channel_id: "200",
						name: "channel",
						status: "ACTIVE",
						owned,
						ownership_generation: owned ? 1 : null,
						lease_expires_at: null,
						active_webhooks: 1,
					},
				],
			},
		],
		settings: { heartbeat_interval: 30_000, webhook_pool_size: 1 },
	});
	const socket = {
		async open() {
			emit({ op: "hello", data: { heartbeat_interval: 30_000, protocol_version: 1 } });
		},
		send(text) {
			if (JSON.parse(text).op !== "identify") return;
			emit({
				op: "ready",
				data: {
					session_id: "ordered-session",
					gateway_id: "gateway-1",
					heartbeat_interval: 30_000,
					server_time: 1,
					protocol_version: 1,
					resumed: false,
				},
			});
			emit({ op: "config_sync", sequence: 1, data: config(true) });
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const siglobal = new SiGlobal({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_test",
		webhooks: {
			async create() {
				return { id: "unused", token: "unused" };
			},
			async delete() {},
		},
		gateway: { socketFactory: () => adaptFakeGatewaySocket(socket), autoHeartbeat: false },
	});
	siglobal.on("configSync", () => syncEvents++);
	await siglobal.login();
	assert.equal(siglobal.owns("200", "100"), true);
	assert.equal(syncEvents, 1);

	emit({
		op: "ownership_granted",
		sequence: 2,
		data: { channel_id: "200", guild_id: "100", ownership_generation: 2 },
	});
	emit({ op: "config_sync", sequence: 3, data: config(false) });
	await new Promise(resolve => setImmediate(resolve));

	assert.equal(siglobal.owns("200", "100"), false);
	assert.equal(syncEvents, 2);
	siglobal.destroy();
});

test("managed gateway reconnects with resume and stops promptly", async () => {
	const sockets = [];
	const identified = [];
	const states = [];
	let secondSocketResolve;
	const secondSocket = new Promise(resolve => {
		secondSocketResolve = resolve;
	});
	const managed = new ManagedGatewayConnection({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_test",
		minRetryDelayMs: 10,
		maxRetryDelayMs: 20,
		random: () => 1,
		onStateChange: state => states.push(state),
		connection: {
			socketFactory: () => {
				let messageListener;
				let closeListener;
				const socket = {
					async open() {
						messageListener(
							JSON.stringify({
								op: "hello",
								data: { heartbeat_interval: 30_000, protocol_version: 1 },
							}),
						);
					},
					send(text) {
						const packet = JSON.parse(text);
						if (packet.op !== "identify") return;
						identified.push(packet.data);
						const index = sockets.length - 1;
						messageListener(
							JSON.stringify({
								op: "ready",
								sequence: index ? 3 : 1,
								data: {
									session_id: "managed-session",
									gateway_id: "gateway-1",
									heartbeat_interval: 30_000,
									server_time: 1,
									protocol_version: 1,
									resumed: index > 0,
								},
							}),
						);
						messageListener(
							JSON.stringify({
								op: "config_sync",
								sequence: index ? 4 : 2,
								data: {
									guilds: [],
									settings: { heartbeat_interval: 30_000, webhook_pool_size: 1 },
								},
							}),
						);
					},
					close() {
						closeListener?.(1000, "closed");
					},
					onMessage(listener) {
						messageListener = listener;
						return () => {};
					},
					onClose(listener) {
						closeListener = listener;
						return () => {};
					},
					onError() {
						return () => {};
					},
					drop() {
						closeListener?.(1006, "network loss");
					},
				};
				sockets.push(socket);
				if (sockets.length === 2) secondSocketResolve(socket);
				return adaptFakeGatewaySocket(socket);
			},
		},
	});
	const packets = [];
	try {
		await managed.start(packet => packets.push(packet));
		assert.equal(managed.state, "ready");
		sockets[0].drop();
		await Promise.race([
			secondSocket,
			new Promise((_, reject) => setTimeout(() => reject(new Error("reconnect timed out")), 1000)),
		]);
		await new Promise(resolve => setTimeout(resolve, 0));
		assert.equal(identified.length, 2);
		assert.deepEqual(identified[1].resume, {
			session_id: "managed-session",
			process_id: identified[0].process_id,
			sequence: 2,
		});
		assert.equal(identified[1].process_id, identified[0].process_id);
		assert.equal(packets.filter(packet => packet.op === "config_sync").length, 2);
		assert.equal(states.filter(state => state === "ready").length, 2);
		assert.equal(states.includes("reconnecting"), true);
	} finally {
		await managed.close();
	}
	assert.equal(managed.state, "closed");
});

test("managed gateway cancellation stops a connection attempt before open", async () => {
	let socketCreatedResolve;
	const socketCreated = new Promise(resolve => {
		socketCreatedResolve = resolve;
	});
	const managed = new ManagedGatewayConnection({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_test",
		connection: {
			socketFactory: () => {
				let closeListener;
				const socket = {
					open: () => new Promise(() => {}),
					send() {},
					close() {
						closeListener?.(1000, "closed");
					},
					onMessage() {
						return () => {};
					},
					onClose(listener) {
						closeListener = listener;
						return () => {};
					},
					onError() {
						return () => {};
					},
				};
				socketCreatedResolve();
				return socket;
			},
		},
	});
	const started = managed.start(() => {});
	await socketCreated;
	await managed.close();
	await assert.rejects(started, /closed before initial config_sync/);
	assert.equal(managed.state, "closed");
});

test("managed gateway stops retrying after an authentication error", async () => {
	let attempts = 0;
	const errors = [];
	const managed = new ManagedGatewayConnection({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_test",
		minRetryDelayMs: 1,
		maxRetryDelayMs: 2,
		onError: error => errors.push(error),
		connection: {
			socketFactory: () => {
				attempts++;
				let messageListener;
				const socket = {
					async open() {
						messageListener(
							JSON.stringify({
								op: "hello",
								data: { heartbeat_interval: 30_000, protocol_version: 1 },
							}),
						);
					},
					send(text) {
						if (JSON.parse(text).op === "identify") {
							messageListener(
								JSON.stringify({
									op: "error",
									id: "identify-1",
									data: { code: "UNAUTHORIZED", message: "authentication failed" },
								}),
							);
						}
					},
					close() {},
					onMessage(listener) {
						messageListener = listener;
						return () => {};
					},
					onClose() {
						return () => {};
					},
					onError() {
						return () => {};
					},
				};
				return socket;
			},
		},
	});
	await assert.rejects(
		managed.start(() => {}),
		/UNAUTHORIZED/,
	);
	assert.equal(attempts, 1);
	assert.equal(managed.state, "closed");
	assert.equal(errors.length, 1);
});

test("SiGlobal destroy cancels login while the socket is opening", async () => {
	let socketCreatedResolve;
	const socketCreated = new Promise(resolve => {
		socketCreatedResolve = resolve;
	});
	const siglobal = new SiGlobal({
		baseURL: "https://siglobal.example",
		credential: "sg_gateway_test",
		webhooks: {
			async create() {
				return { id: "unused", token: "unused" };
			},
			async delete() {},
		},
		gateway: {
			socketFactory: () => {
				let closeListener;
				const socket = {
					open: () => new Promise(() => {}),
					send() {},
					close() {
						closeListener?.(1000, "closed");
					},
					onMessage() {
						return () => {};
					},
					onClose(listener) {
						closeListener = listener;
						return () => {};
					},
					onError() {
						return () => {};
					},
				};
				socketCreatedResolve();
				return socket;
			},
		},
	});
	const login = siglobal.login();
	await socketCreated;
	siglobal.destroy();
	await assert.rejects(login, /cancelled/i);
});

test("gateway client sends automatic heartbeats after ready", async () => {
	const sent = [];
	let messageListener;
	const socket = {
		async open() {
			messageListener(
				JSON.stringify({
					op: "hello",
					data: { heartbeat_interval: 100, protocol_version: 1 },
				}),
			);
		},
		send(text) {
			const packet = JSON.parse(text);
			sent.push(packet);
			if (packet.op === "identify") {
				messageListener(
					JSON.stringify({
						op: "ready",
						data: {
							session_id: "session-1",
							gateway_id: "gateway-1",
							heartbeat_interval: 100,
							server_time: 1,
							protocol_version: 1,
							resumed: false,
						},
					}),
				);
			}
		},
		close() {},
		onMessage(listener) {
			messageListener = listener;
			return () => {};
		},
		onClose() {
			return () => {};
		},
		onError() {
			return () => {};
		},
	};
	const connection = await connectWithFakeGateway("https://siglobal.example", "sg_gateway_test", {
		socketFactory: () => adaptFakeGatewaySocket(socket),
		autoHeartbeat: true,
	});
	await new Promise(resolve => setTimeout(resolve, 220));
	assert.ok(sent.some(packet => packet.op === "heartbeat"));
	connection.close();
});
