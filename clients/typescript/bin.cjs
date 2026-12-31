var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/index.ts
var index_exports = {};
__export(index_exports, {
  APIError: () => APIError,
  GatewayConnection: () => GatewayConnection,
  GatewayError: () => GatewayError,
  MAX_ATTACHMENTS: () => MAX_ATTACHMENTS,
  MAX_CONTENT_LENGTH: () => MAX_CONTENT_LENGTH,
  MAX_EMBEDS: () => MAX_EMBEDS,
  MAX_STICKERS: () => MAX_STICKERS,
  ManagedGatewayConnection: () => ManagedGatewayConnection,
  SiGlobal: () => SiGlobal,
  SiGlobalClient: () => SiGlobalClient,
  WebhookPoolTimeoutError: () => WebhookPoolTimeoutError,
  filterAttachments: () => filterAttachments,
  filterEmbeds: () => filterEmbeds,
  filterStickers: () => filterStickers,
  gatewayURL: () => gatewayURL,
  isDiscordMediaURL: () => isDiscordMediaURL,
  truncateContent: () => truncateContent
});
module.exports = __toCommonJS(index_exports);

// src/gateway.ts
var MAX_INBOUND_PACKETS = 128;
var MAX_PENDING_REQUESTS = 128;
var MAX_INFLIGHT_WEBHOOK_REQUESTS = 128;
var MAX_CONFIG_SYNC_LISTENERS = 128;
var MAX_WAITERS = 128;
var MAX_FRAME_BYTES = 1 << 20;
var processIDFallbackCounter = 0;
var GatewayError = class extends Error {
  code;
  constructor(code, message) {
    super(`SiGlobal gateway ${code}: ${message}`);
    this.name = "GatewayError";
    this.code = code;
  }
};
var WebhookPoolTimeoutError = class extends Error {
  channelID;
  constructor(channelID) {
    super(
      `Guild and channel are registered, but the webhook pool for channel ${channelID} is still pending. The owning gateway will continue provisioning; do not repeat setup.`
    );
    this.name = "WebhookPoolTimeoutError";
    this.channelID = channelID;
  }
};
function createProcessID() {
  if (globalThis.crypto?.getRandomValues) {
    const bytes = new Uint8Array(16);
    globalThis.crypto.getRandomValues(bytes);
    return `proc_${Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("")}`;
  }
  processIDFallbackCounter += 1;
  const random = Math.random().toString(36).slice(2).padEnd(10, "0");
  return `proc_${Date.now().toString(36)}_${processIDFallbackCounter.toString(36)}_${random}`;
}
function nativeSocketFactory(url) {
  if (typeof globalThis.WebSocket === "undefined") {
    throw new Error("No global WebSocket is available; provide a socketFactory adapter");
  }
  const socket = new globalThis.WebSocket(url);
  return {
    open: () => new Promise((resolve, reject) => {
      if (socket.readyState === WebSocket.OPEN) {
        resolve();
        return;
      }
      const onOpen = () => {
        cleanup();
        resolve();
      };
      const onError = () => {
        cleanup();
        reject(new Error("WebSocket connection failed"));
      };
      const onClose = () => {
        cleanup();
        reject(new Error("WebSocket closed before opening"));
      };
      const cleanup = () => {
        socket.removeEventListener("open", onOpen);
        socket.removeEventListener("error", onError);
        socket.removeEventListener("close", onClose);
      };
      socket.addEventListener("open", onOpen);
      socket.addEventListener("error", onError);
      socket.addEventListener("close", onClose);
    }),
    send: (text) => socket.send(text),
    close: () => socket.close(),
    onMessage: (listener) => {
      const handler = (event) => listener(event.data);
      socket.addEventListener("message", handler);
      return () => socket.removeEventListener("message", handler);
    },
    onClose: (listener) => {
      const handler = (event) => listener(event.code, event.reason);
      socket.addEventListener("close", handler);
      return () => socket.removeEventListener("close", handler);
    },
    onError: (listener) => {
      const handler = () => listener(new Error("WebSocket transport error"));
      socket.addEventListener("error", handler);
      return () => socket.removeEventListener("error", handler);
    }
  };
}
function isJSONRecord(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
var GatewayConnection = class _GatewayConnection {
  hello;
  ready;
  socket;
  queue = [];
  waiters = [];
  unsubscribe = [];
  disposed = false;
  pendingRequests = /* @__PURE__ */ new Map();
  webhookPoolWaiters = /* @__PURE__ */ new Set();
  webhookRequestsInFlight = /* @__PURE__ */ new Set();
  completedRequestIDs = /* @__PURE__ */ new Set();
  configListeners = /* @__PURE__ */ new Set();
  failure;
  requestID = 0;
  sequence = 0;
  heartbeatTimer;
  latestConfigSync;
  latestConfigSequence;
  webhookProvisioner;
  constructor(socket) {
    this.socket = socket;
    this.addUnsubscribe(socket.onMessage((data) => this.receive(data)));
    this.addUnsubscribe(
      socket.onClose(
        (code, reason) => this.fail(new Error(`Gateway socket closed (${code}${reason ? `: ${reason}` : ""})`))
      )
    );
    this.addUnsubscribe(socket.onError((error) => this.fail(error)));
  }
  addUnsubscribe(unsubscribe) {
    if (this.failure) unsubscribe();
    else this.unsubscribe.push(unsubscribe);
  }
  static async connectWithCredential(baseURL, credential, options = {}) {
    if (!credential) throw new TypeError("credential is required");
    return this.connectIdentity(baseURL, credential, options);
  }
  static async connectIdentity(baseURL, credential, options) {
    const protocolVersion = options.protocolVersion ?? 1;
    const shardCount = options.shardCount ?? 1;
    const shardIDs = options.shardIDs ?? [0];
    if (!Number.isSafeInteger(shardCount) || shardCount < 1 || shardCount > 1e4) {
      throw new TypeError("shardCount must be an integer between 1 and 10000");
    }
    if (!Array.isArray(shardIDs) || shardIDs.length < 1 || shardIDs.length > shardCount || shardIDs.some((id) => !Number.isSafeInteger(id) || id < 0 || id >= shardCount) || new Set(shardIDs).size !== shardIDs.length) {
      throw new TypeError("shardIDs must be unique integers within shardCount");
    }
    if (options.signal?.aborted) throw new Error("Gateway connect was cancelled");
    const processID = options.processID ?? options.resume?.process_id ?? createProcessID();
    if (options.resume?.process_id && options.resume.process_id !== processID) {
      throw new TypeError("resume process ID does not match the SDK process identity");
    }
    options.onStateChange?.("connecting");
    const socket = (options.socketFactory ?? nativeSocketFactory)(gatewayURL(baseURL));
    const connection = new _GatewayConnection(socket);
    if (options.resume) {
      if (!options.resume.session_id || options.resume.process_id !== void 0 && !options.resume.process_id || !Number.isSafeInteger(options.resume.sequence) || options.resume.sequence < 0) {
        connection.close();
        throw new TypeError("resume requires a session ID and non-negative safe sequence");
      }
      connection.sequence = options.resume.sequence;
    }
    let openTimer;
    let rejectAbort;
    const abortPromise = options.signal ? new Promise((_, reject) => {
      rejectAbort = () => reject(new Error("Gateway connect was cancelled"));
    }) : void 0;
    const onAbort = () => {
      connection.fail(new Error("Gateway connect was cancelled"));
      rejectAbort?.();
    };
    options.signal?.addEventListener("abort", onAbort, { once: true });
    try {
      const openTimeoutMs = options.openTimeoutMs ?? 15e3;
      if (!Number.isInteger(openTimeoutMs) || openTimeoutMs <= 0) {
        throw new TypeError("openTimeoutMs must be a positive integer");
      }
      await Promise.race([
        socket.open(),
        new Promise((_, reject) => {
          openTimer = setTimeout(
            () => reject(new Error("Timed out opening the gateway socket")),
            openTimeoutMs
          );
        }),
        ...abortPromise ? [abortPromise] : []
      ]);
      if (openTimer) clearTimeout(openTimer);
      const helloPacket = await connection.nextPacket();
      if (helloPacket.op !== "hello") {
        throw new Error(`Expected gateway hello, received ${helloPacket.op}`);
      }
      const hello = helloPacket.data;
      if (!hello || hello.protocol_version !== protocolVersion || !Number.isInteger(hello.heartbeat_interval) || hello.heartbeat_interval <= 0 || hello.heartbeat_interval > 3e5) {
        throw new Error(`Unsupported gateway protocol version ${hello?.protocol_version}`);
      }
      connection.hello = hello;
      options.onStateChange?.("identifying");
      connection.sendOperation(
        "identify",
        {
          credential,
          process_id: processID,
          shard_count: shardCount,
          shard_ids: shardIDs,
          protocol_version: protocolVersion,
          ...options.resume ? { resume: options.resume } : {}
        },
        "identify-1"
      );
      for (; ; ) {
        const packet = await connection.nextPacket();
        if (packet.op === "error") {
          const data = packet.data;
          throw new GatewayError(data?.code ?? "INTERNAL_ERROR", data?.message ?? "identify failed");
        }
        if (packet.op === "ready") {
          const ready = packet.data;
          if (!ready || ready.protocol_version !== protocolVersion || typeof ready.session_id !== "string" || !ready.session_id || typeof ready.gateway_id !== "string" || !ready.gateway_id || !Number.isInteger(ready.heartbeat_interval) || ready.heartbeat_interval <= 0 || ready.heartbeat_interval > 3e5) {
            throw new Error("Gateway sent an invalid ready packet");
          }
          if (ready.process_id !== processID || ready.shard_count !== shardCount || !Array.isArray(ready.shard_ids) || ready.shard_ids.length !== shardIDs.length || ready.shard_ids.some((id, index) => id !== shardIDs[index])) {
            throw new Error("Gateway sent an invalid process assignment");
          }
          connection.ready = ready;
          if (options.autoHeartbeat !== false) connection.startHeartbeat();
          options.onStateChange?.("ready");
          return connection;
        }
      }
    } catch (error) {
      if (openTimer) clearTimeout(openTimer);
      connection.close();
      throw error;
    } finally {
      options.signal?.removeEventListener("abort", onAbort);
    }
  }
  receive(data) {
    if (this.failure) return;
    if (typeof data === "string") {
      if (data.length > MAX_FRAME_BYTES || new TextEncoder().encode(data).byteLength > MAX_FRAME_BYTES) {
        this.fail(new Error("Gateway packet exceeded 1 MiB"));
        return;
      }
      this.receiveText(data);
      return;
    }
    if (data instanceof ArrayBuffer) {
      if (data.byteLength > MAX_FRAME_BYTES) {
        this.fail(new Error("Gateway packet exceeded 1 MiB"));
        return;
      }
      this.receiveText(new TextDecoder().decode(data));
      return;
    }
    if (ArrayBuffer.isView(data)) {
      if (data.byteLength > MAX_FRAME_BYTES) {
        this.fail(new Error("Gateway packet exceeded 1 MiB"));
        return;
      }
      this.receiveText(new TextDecoder().decode(data));
      return;
    }
    if (typeof Blob !== "undefined" && data instanceof Blob) {
      if (data.size > MAX_FRAME_BYTES) {
        this.fail(new Error("Gateway packet exceeded 1 MiB"));
        return;
      }
      void data.text().then((text) => this.receiveText(text)).catch(
        (error) => this.fail(error instanceof Error ? error : new Error("Could not decode WebSocket Blob"))
      );
      return;
    }
    this.fail(new Error("Gateway sent a non-text WebSocket frame"));
  }
  receiveText(data) {
    if (this.failure) return;
    let packet;
    try {
      packet = JSON.parse(data);
    } catch (error) {
      this.fail(new Error("Gateway sent invalid JSON", { cause: error }));
      return;
    }
    if (!packet || typeof packet.op !== "string" || packet.op.length === 0 || !isJSONRecord(packet.data)) {
      this.fail(new Error("Gateway packet has an invalid operation or data payload"));
      return;
    }
    if (packet.id !== void 0 && (typeof packet.id !== "string" || packet.id.length > 128)) {
      this.fail(new Error("Gateway packet has an invalid request ID"));
      return;
    }
    if (packet.sequence !== void 0) {
      if (!Number.isSafeInteger(packet.sequence) || packet.sequence < 0) {
        this.fail(new Error("Gateway packet has an invalid sequence"));
        return;
      }
      const resumed = packet.op === "ready" && packet.data.resumed === true;
      const validSequence = resumed ? packet.sequence > this.sequence : packet.sequence === (packet.op === "ready" ? 1 : this.sequence + 1);
      if (!validSequence) {
        let expected = this.sequence + 1;
        if (packet.op === "ready") {
          expected = resumed ? `greater than ${this.sequence}` : 1;
        }
        this.fail(new Error(`Gateway packet sequence gap: expected ${expected}, received ${packet.sequence}`));
        return;
      }
      this.sequence = packet.sequence;
    }
    this.observeConfigSync(packet);
    if (this.failure) return;
    if (this.dispatchWebhookRequest(packet)) return;
    if (packet.id) {
      const pending = this.pendingRequests.get(packet.id);
      if (pending) {
        clearTimeout(pending.timer);
        this.pendingRequests.delete(packet.id);
        this.rememberCompletedRequestID(packet.id);
        if (packet.op === "error") {
          const data2 = packet.data;
          pending.reject(new GatewayError(data2?.code ?? "INTERNAL_ERROR", data2?.message ?? "request failed"));
        } else if (pending.responseOp && packet.op !== pending.responseOp) {
          pending.reject(new Error(`Expected ${pending.responseOp}, received ${packet.op}`));
        } else {
          pending.resolve(packet);
        }
        return;
      }
    }
    if (packet.id && this.completedRequestIDs.has(packet.id)) return;
    if (packet.op === "heartbeat_ack") return;
    const waiter = this.waiters.shift();
    if (waiter) waiter.resolve(packet);
    else if (this.queue.length >= MAX_INBOUND_PACKETS) {
      this.fail(new Error("Gateway inbound packet queue exceeded 128 packets"));
    } else {
      this.queue.push(packet);
    }
  }
  fail(error) {
    if (this.failure) return;
    this.failure = error;
    this.stopHeartbeat();
    try {
      this.socket.close();
    } catch (closeError) {
      this.failure = new AggregateError(
        [error, closeError instanceof Error ? closeError : new Error("Gateway socket close failed")],
        "Gateway failure and socket cleanup both failed"
      );
    }
    const failure = this.failure;
    for (const waiter of this.waiters.splice(0)) waiter.reject(failure);
    for (const pending of this.pendingRequests.values()) {
      clearTimeout(pending.timer);
      pending.reject(failure);
    }
    this.pendingRequests.clear();
    for (const waiter of this.webhookPoolWaiters) {
      clearTimeout(waiter.timer);
      waiter.reject(failure);
    }
    this.webhookPoolWaiters.clear();
    this.dispose();
  }
  observeConfigSync(packet) {
    if (packet.op !== "config_sync") return true;
    if (!packet.data) {
      this.fail(new Error("Gateway sent an empty config_sync"));
      return false;
    }
    const config = JSON.parse(JSON.stringify(packet.data));
    if (!config.settings || !Number.isInteger(config.settings.webhook_pool_size) || config.settings.webhook_pool_size < 0 || !Array.isArray(config.guilds) || config.guilds.some((guild) => !guild || !Array.isArray(guild.channels))) {
      this.fail(new Error("Gateway sent an invalid config_sync"));
      return false;
    }
    this.latestConfigSync = config;
    this.latestConfigSequence = packet.sequence;
    for (const listener of this.configListeners) {
      try {
        listener(config, packet.sequence);
      } catch (listenerError) {
        console.error(
          "SiGlobal config sync listener failed:",
          listenerError instanceof Error ? listenerError.message : "unknown listener error"
        );
      }
    }
    for (const waiter of this.webhookPoolWaiters) {
      const channel = config.guilds.flatMap((guild) => guild.channels).find((entry) => entry.channel_id === waiter.channelID);
      if (channel?.status === "ACTIVE" && Number.isInteger(channel.active_webhooks) && config.settings.webhook_pool_size > 0 && channel.active_webhooks >= config.settings.webhook_pool_size) {
        clearTimeout(waiter.timer);
        this.webhookPoolWaiters.delete(waiter);
        waiter.resolve(channel.active_webhooks);
      }
    }
    return true;
  }
  dispatchWebhookRequest(packet) {
    if (!this.webhookProvisioner || packet.op !== "webhook_create" && packet.op !== "webhook_repair") {
      return false;
    }
    const data = packet.data;
    if (!data || typeof data.request_id !== "string" || !data.request_id || typeof data.guild_id !== "string" || typeof data.channel_id !== "string" || !Number.isInteger(data.ownership_generation) || !Number.isInteger(data.count) || data.count < 1 || data.count > 15) {
      this.reportWebhookError(this.webhookProvisioner, new Error("SiGlobal sent an invalid webhook request"));
      return true;
    }
    if (this.webhookRequestsInFlight.has(data.request_id)) return true;
    const request = data;
    if (this.webhookRequestsInFlight.size >= MAX_INFLIGHT_WEBHOOK_REQUESTS) {
      this.reportWebhookError(this.webhookProvisioner, new Error("Webhook provisioning queue is full"), request);
      return true;
    }
    this.webhookRequestsInFlight.add(data.request_id);
    const provisioner = this.webhookProvisioner;
    void this.provisionWebhooks(provisioner, request).catch(
      (error) => this.reportWebhookError(
        provisioner,
        error instanceof Error ? error : new Error("Webhook provisioning failed"),
        request
      )
    ).finally(() => this.webhookRequestsInFlight.delete(request.request_id));
    return true;
  }
  reportWebhookError(provisioner, error, request) {
    try {
      provisioner.onError(error, request);
    } catch (reportError) {
      this.fail(reportError instanceof Error ? reportError : new Error("Webhook error handler failed"));
    }
  }
  async provisionWebhooks(provisioner, request) {
    if (this.failure) throw this.failure;
    const adapter = await provisioner.prepare(request);
    for (let index = 1; index <= request.count; index++) {
      if (this.failure) throw this.failure;
      const webhook = await adapter.createWebhook(index);
      if (!webhook?.webhook_id || !webhook.token) {
        if (webhook?.webhook_id) await adapter.deleteWebhook(webhook.webhook_id);
        throw new Error("Discord returned a webhook without an ID or token");
      }
      if (this.failure) {
        try {
          await adapter.deleteWebhook(webhook.webhook_id);
        } catch (cleanupError) {
          throw new AggregateError(
            [
              this.failure,
              cleanupError instanceof Error ? cleanupError : new Error("Webhook cleanup failed")
            ],
            `Could not clean unregistered webhook ${webhook.webhook_id} after disconnect`
          );
        }
        throw this.failure;
      }
      try {
        await this.registerWebhook({
          channel_id: request.channel_id,
          ownership_generation: request.ownership_generation,
          webhook_id: webhook.webhook_id,
          token: webhook.token
        });
        adapter.webhookRegistered?.(webhook.webhook_id);
      } catch (error) {
        if (error instanceof GatewayError) {
          try {
            await adapter.deleteWebhook(webhook.webhook_id);
          } catch (cleanupError) {
            throw new AggregateError(
              [error, cleanupError],
              `SiGlobal rejected webhook ${webhook.webhook_id} and Discord cleanup failed`
            );
          }
        }
        throw error;
      }
    }
  }
  nextPacket() {
    if (this.failure) return Promise.reject(this.failure);
    const packet = this.queue.shift();
    if (packet) return Promise.resolve(packet);
    if (this.waiters.length >= MAX_WAITERS) {
      return Promise.reject(new Error("Gateway packet waiter queue is full"));
    }
    return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
  }
  rememberCompletedRequestID(id) {
    this.completedRequestIDs.add(id);
    if (this.completedRequestIDs.size > 1024) {
      const oldest = this.completedRequestIDs.values().next().value;
      if (typeof oldest === "string") this.completedRequestIDs.delete(oldest);
    }
  }
  /** Reads the next server event or response packet. */
  read() {
    return this.nextPacket();
  }
  /** Sends a protocol operation; payloads are ordinary JSON and wrapper-neutral. */
  sendOperation(op, data = {}, id) {
    if (this.failure) throw this.failure;
    if (!op.trim()) throw new TypeError("operation is required");
    const requestID = id ?? `client-${++this.requestID}`;
    if (!/^[A-Za-z0-9._:-]{1,128}$/.test(requestID)) {
      throw new TypeError(
        "request ID must be 1-128 characters: letters, digits, dot, underscore, colon or hyphen"
      );
    }
    this.socket.send(JSON.stringify({ op, id: requestID, data }));
  }
  /** Sends an operation and resolves with its correlated server reply. */
  request(op, data = {}, options = {}) {
    if (this.failure) return Promise.reject(this.failure);
    const id = options.id ?? `client-${++this.requestID}`;
    const timeoutMs = options.timeoutMs ?? 15e3;
    if (!Number.isInteger(timeoutMs) || timeoutMs <= 0) {
      return Promise.reject(new TypeError("timeoutMs must be a positive integer"));
    }
    if (this.pendingRequests.has(id)) {
      return Promise.reject(new Error(`A gateway request with ID ${id} is already pending`));
    }
    if (this.completedRequestIDs.has(id)) {
      return Promise.reject(new Error(`A gateway request with ID ${id} was already completed or timed out`));
    }
    if (this.pendingRequests.size >= MAX_PENDING_REQUESTS) {
      return Promise.reject(new Error("Gateway pending request queue is full"));
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingRequests.delete(id);
        this.rememberCompletedRequestID(id);
        reject(new Error(`Timed out waiting for the ${op} response`));
      }, timeoutMs);
      this.pendingRequests.set(id, {
        ...options.responseOp ? { responseOp: options.responseOp } : {},
        resolve: (packet) => resolve(packet),
        reject,
        timer
      });
      try {
        this.sendOperation(op, data, id);
      } catch (error) {
        clearTimeout(timer);
        this.pendingRequests.delete(id);
        this.rememberCompletedRequestID(id);
        reject(error instanceof Error ? error : new Error("Could not send gateway request"));
      }
    });
  }
  sendMessageCreate(data, id) {
    this.sendOperation("message_create", data, id);
  }
  async createMessage(data, options = {}) {
    const packet = await this.request("message_create", data, {
      ...options,
      responseOp: "message_ack"
    });
    if (!packet.data) throw new Error("SiGlobal returned an empty message acknowledgement");
    return packet.data;
  }
  /** Registers a webhook and returns the server's updated config snapshot. */
  async registerWebhook(data, options = {}) {
    const packet = await this.request("webhook_register", data, {
      ...options,
      responseOp: "config_sync"
    });
    if (!packet.data) throw new Error("SiGlobal returned an empty webhook registration confirmation");
    return packet.data;
  }
  /** Installs a wrapper adapter; the SDK then creates and registers requested webhooks. */
  handleWebhookRequests(provisioner) {
    if (this.webhookProvisioner) {
      throw new Error("A webhook provisioner is already installed on this gateway");
    }
    this.webhookProvisioner = provisioner;
    for (let index = 0; index < this.queue.length; ) {
      const packet = this.queue[index];
      if (packet?.op === "webhook_create" || packet?.op === "webhook_repair") {
        this.queue.splice(index, 1);
        this.dispatchWebhookRequest(packet);
      } else {
        index++;
      }
    }
    return () => {
      if (this.webhookProvisioner === provisioner) this.webhookProvisioner = void 0;
    };
  }
  /** Calls listener for every valid config_sync, including correlated replies. */
  onConfigSync(listener) {
    if (!this.configListeners.has(listener) && this.configListeners.size >= MAX_CONFIG_SYNC_LISTENERS) {
      throw new RangeError("Gateway config_sync listener limit exceeded");
    }
    this.configListeners.add(listener);
    if (this.latestConfigSync) {
      try {
        listener(
          JSON.parse(JSON.stringify(this.latestConfigSync)),
          this.latestConfigSequence
        );
      } catch (listenerError) {
        console.error(
          "SiGlobal config sync listener failed:",
          listenerError instanceof Error ? listenerError.message : "unknown listener error"
        );
      }
    }
    return () => this.configListeners.delete(listener);
  }
  /** Resolves once config_sync confirms the complete active webhook pool. */
  waitForWebhookPool(channelID, timeoutMs = 6e4) {
    if (!channelID.trim()) return Promise.reject(new TypeError("channelID is required"));
    if (!Number.isInteger(timeoutMs) || timeoutMs <= 0) {
      return Promise.reject(new TypeError("timeoutMs must be a positive integer"));
    }
    if (this.failure) return Promise.reject(this.failure);
    const existing = this.latestConfigSync;
    if (existing) {
      const channel = existing.guilds.flatMap((guild) => guild.channels).find((entry) => entry.channel_id === channelID);
      if (channel?.status === "ACTIVE" && Number.isInteger(channel.active_webhooks) && existing.settings.webhook_pool_size > 0 && channel.active_webhooks >= existing.settings.webhook_pool_size) {
        return Promise.resolve(channel.active_webhooks);
      }
    }
    return new Promise((resolve, reject) => {
      const waiter = {
        channelID,
        resolve,
        reject,
        timer: setTimeout(() => {
          this.webhookPoolWaiters.delete(waiter);
          reject(new WebhookPoolTimeoutError(channelID));
        }, timeoutMs)
      };
      this.webhookPoolWaiters.add(waiter);
    });
  }
  heartbeat() {
    this.sendOperation("heartbeat");
  }
  /** Starts automatic heartbeats; enabled by default by connect(). */
  startHeartbeat() {
    if (this.heartbeatTimer) return;
    if (!this.ready || this.ready.heartbeat_interval <= 0) {
      throw new Error("Cannot start heartbeats before gateway ready");
    }
    if (this.ready.heartbeat_interval < 100 || this.ready.heartbeat_interval > 3e5) {
      throw new Error(`Gateway heartbeat interval ${this.ready.heartbeat_interval}ms is outside 100-300000ms`);
    }
    this.heartbeatTimer = setInterval(() => {
      try {
        this.heartbeat();
      } catch (error) {
        this.fail(error instanceof Error ? error : new Error("Gateway heartbeat failed"));
      }
    }, this.ready.heartbeat_interval);
  }
  stopHeartbeat() {
    if (!this.heartbeatTimer) return;
    clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = void 0;
  }
  async *[Symbol.asyncIterator]() {
    while (!this.failure) yield await this.read();
  }
  close() {
    if (this.failure) {
      this.dispose();
      return;
    }
    this.fail(new Error("Gateway connection closed by client"));
  }
  get lastSequence() {
    return this.sequence;
  }
  dispose() {
    if (this.disposed) return;
    this.disposed = true;
    for (const unsubscribe of this.unsubscribe) unsubscribe();
    this.configListeners.clear();
  }
};
var ManagedGatewayConnection = class {
  constructor(options) {
    this.options = options;
  }
  options;
  stateValue = "idle";
  connection;
  stopController = new AbortController();
  loopPromise;
  started = false;
  lastSessionID;
  lastProcessID;
  lastSequence = 0;
  processID = createProcessID();
  readyResolve;
  readyReject;
  readySettled = false;
  get state() {
    return this.stateValue;
  }
  get current() {
    return this.connection;
  }
  /** Starts connecting and resolves after the first complete config_sync. */
  start(onPacket) {
    if (this.started) return Promise.reject(new Error("Managed gateway has already been started"));
    if (!this.options.baseURL || !this.options.credential) {
      return Promise.reject(new TypeError("baseURL and credential are required"));
    }
    const configSyncTimeout = this.options.configSyncTimeoutMs ?? 15e3;
    const minimumDelay = this.options.minRetryDelayMs ?? 500;
    const maximumDelay = this.options.maxRetryDelayMs ?? 3e4;
    if (!Number.isSafeInteger(configSyncTimeout) || configSyncTimeout <= 0) {
      return Promise.reject(new TypeError("configSyncTimeoutMs must be a positive integer"));
    }
    if (!Number.isSafeInteger(minimumDelay) || minimumDelay < 1 || !Number.isSafeInteger(maximumDelay) || maximumDelay < minimumDelay) {
      return Promise.reject(
        new TypeError("Retry delays must be positive integers and maxRetryDelayMs >= minRetryDelayMs")
      );
    }
    this.started = true;
    const ready = new Promise((resolve, reject) => {
      this.readyResolve = resolve;
      this.readyReject = reject;
    });
    this.loopPromise = this.run(onPacket).catch((error) => {
      const normalized = error instanceof Error ? error : new Error("Managed gateway loop failed");
      this.rejectInitial(normalized);
      this.report(normalized);
      this.setState("closed");
    });
    return ready;
  }
  async close() {
    if (!this.started || this.stateValue === "closed") return;
    this.setState("closing");
    this.stopController.abort();
    this.connection?.close();
    await this.loopPromise;
  }
  async run(onPacket) {
    let attempt = 0;
    try {
      while (!this.stopController.signal.aborted) {
        this.setState(attempt === 0 ? "connecting" : "reconnecting");
        try {
          const resume = this.lastSessionID === void 0 || this.lastProcessID === void 0 ? void 0 : {
            session_id: this.lastSessionID,
            process_id: this.lastProcessID,
            sequence: this.lastSequence
          };
          const connectionOptions = {
            ...this.options.connection,
            ...this.options.shardCount === void 0 ? {} : { shardCount: this.options.shardCount },
            ...this.options.shardIDs === void 0 ? {} : { shardIDs: this.options.shardIDs },
            processID: this.processID,
            signal: this.stopController.signal,
            onStateChange: (state) => {
              this.setState(state === "ready" ? "identifying" : state);
              try {
                this.options.connection?.onStateChange?.(state);
              } catch (error) {
                this.report(
                  error instanceof Error ? error : new Error("Gateway state listener failed")
                );
              }
            },
            ...resume ? { resume } : {}
          };
          const connection = await GatewayConnection.connectWithCredential(
            this.options.baseURL,
            this.options.credential,
            connectionOptions
          );
          this.connection = connection;
          const configSyncTimeout = this.options.configSyncTimeoutMs ?? 15e3;
          let configSyncTimer = setTimeout(
            () => connection.close(),
            configSyncTimeout
          );
          if (!connection.ready.resumed) {
            this.lastSessionID = connection.ready.session_id;
            this.lastProcessID = connection.ready.process_id;
            this.lastSequence = connection.lastSequence;
          }
          try {
            for await (const packet of connection) {
              if (packet.sequence !== void 0) {
                this.lastSequence = Math.max(this.lastSequence, packet.sequence);
              }
              if (packet.op === "config_sync") {
                if (configSyncTimer) clearTimeout(configSyncTimer);
                configSyncTimer = void 0;
                this.lastSessionID = connection.ready.session_id;
                this.lastProcessID = connection.ready.process_id;
                this.setState("ready");
                if (!this.readySettled) {
                  this.readySettled = true;
                  this.readyResolve?.();
                }
              }
              try {
                await onPacket(packet);
              } catch (error) {
                this.report(
                  error instanceof Error ? error : new Error("Gateway packet handler failed")
                );
              }
            }
          } finally {
            if (configSyncTimer) clearTimeout(configSyncTimer);
          }
          this.connection = void 0;
          if (this.stopController.signal.aborted) break;
          attempt++;
        } catch (error) {
          this.connection = void 0;
          if (this.stopController.signal.aborted) break;
          const normalized = error instanceof Error ? error : new Error("Gateway connection failed");
          if (this.isPermanent(normalized)) {
            this.rejectInitial(normalized);
            this.report(normalized);
            break;
          }
          this.report(normalized);
          attempt++;
        }
        if (this.stopController.signal.aborted) break;
        this.setState("reconnecting");
        const base = this.options.minRetryDelayMs ?? 500;
        const maximum = this.options.maxRetryDelayMs ?? 3e4;
        const delay = Math.min(maximum, base * 2 ** Math.min(attempt - 1, 30));
        const random = Math.min(1, Math.max(0, (this.options.random ?? Math.random)()));
        await this.sleep(Math.floor(delay * (0.5 + random * 0.5)));
      }
    } finally {
      this.connection?.close();
      this.connection = void 0;
      this.setState("closed");
      this.rejectInitial(new Error("Managed gateway closed before initial config_sync"));
    }
  }
  async sleep(ms) {
    const signal = this.stopController.signal;
    if (signal.aborted) return;
    await new Promise((resolve) => {
      const finish = () => {
        clearTimeout(timer);
        signal.removeEventListener("abort", finish);
        resolve();
      };
      const timer = setTimeout(finish, ms);
      signal.addEventListener("abort", finish, { once: true });
    });
  }
  isPermanent(error) {
    if (error instanceof GatewayError) {
      return error.code === "UNAUTHORIZED" || error.code === "FORBIDDEN" || error.code === "INVALID_REQUEST";
    }
    return /unsupported gateway protocol|unsupported protocol version/i.test(error.message);
  }
  rejectInitial(error) {
    if (this.readySettled) return;
    this.readySettled = true;
    this.readyReject?.(error);
  }
  report(error) {
    try {
      this.options.onError?.(error);
    } catch (reportError) {
      console.error("Managed gateway error handler failed:", reportError);
    }
  }
  setState(state) {
    if (this.stateValue === state) return;
    this.stateValue = state;
    try {
      this.options.onStateChange?.(state);
    } catch (error) {
      this.report(error instanceof Error ? error : new Error("Gateway state listener failed"));
    }
  }
};
function gatewayURL(baseURL) {
  const endpoint = new URL(baseURL);
  if (endpoint.protocol !== "http:" && endpoint.protocol !== "https:") {
    throw new TypeError("baseURL must use http or https");
  }
  if (endpoint.search || endpoint.hash || endpoint.username || endpoint.password) {
    throw new TypeError("baseURL must not contain credentials, a query, or a fragment");
  }
  endpoint.pathname = `${endpoint.pathname.replace(/\/+$/, "")}/v1/gateway`;
  endpoint.protocol = endpoint.protocol === "https:" ? "wss:" : "ws:";
  return endpoint.toString();
}

// src/client.ts
var MAX_RESPONSE_BYTES = 16 * 1024 * 1024;
var APIError = class extends Error {
  statusCode;
  code;
  requestID;
  constructor(statusCode, body, requestID = "") {
    super(`SiGlobal API ${body.code} (HTTP ${statusCode}): ${body.message}`);
    this.name = "APIError";
    this.statusCode = statusCode;
    this.code = body.code;
    this.requestID = requestID;
  }
};
async function readLimited(response) {
  if (!response.body) return "";
  const reader = response.body.getReader();
  const chunks = [];
  let total = 0;
  for (; ; ) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > MAX_RESPONSE_BYTES) {
      await reader.cancel();
      throw new Error("SiGlobal response exceeds the 16 MiB limit");
    }
    chunks.push(value);
  }
  const combined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(combined);
}
function encodeQuery(options = {}, filters = {}) {
  const query = new URLSearchParams();
  if (options.limit !== void 0) query.set("limit", String(options.limit));
  if (options.cursor !== void 0) query.set("cursor", options.cursor);
  if (options.order !== void 0) query.set("order", options.order);
  if (options.status !== void 0) query.set("status", options.status);
  for (const [key, value] of Object.entries(filters)) {
    if (value !== void 0 && value !== "") query.set(key, value);
  }
  const encoded = query.toString();
  return encoded ? `?${encoded}` : "";
}
var SiGlobalClient = class {
  baseURL;
  token;
  fetcher;
  constructor(options) {
    const baseURL = new URL(options.baseURL);
    if (baseURL.protocol !== "http:" && baseURL.protocol !== "https:") {
      throw new TypeError("baseURL must use http or https");
    }
    if (baseURL.search || baseURL.hash || baseURL.username || baseURL.password) {
      throw new TypeError("baseURL must not contain credentials, a query, or a fragment");
    }
    baseURL.pathname = `${baseURL.pathname.replace(/\/+$/, "")}/`;
    this.baseURL = baseURL;
    this.token = (options.token ?? "").trim();
    this.fetcher = options.fetcher ?? globalThis.fetch;
  }
  makeURL(path) {
    if (!path.startsWith("/") || path.startsWith("//") || path.includes("\\")) {
      throw new TypeError("API path must be an absolute path on the configured server");
    }
    const url = new URL(path.slice(1), this.baseURL);
    if (url.origin !== this.baseURL.origin || !url.pathname.startsWith(this.baseURL.pathname) || url.hash) {
      throw new TypeError("API path must stay within the configured server base URL");
    }
    return url;
  }
  /** Sends an authenticated request and unwraps the standard API envelope. */
  async request(path, init = {}) {
    const headers = new Headers(init.headers);
    headers.set("Accept", "application/json");
    if (this.token) headers.set("Authorization", `Bearer ${this.token}`);
    if (init.body !== void 0 && !headers.has("Content-Type")) {
      headers.set("Content-Type", "application/json");
    }
    const response = await this.fetcher(this.makeURL(path), {
      ...init,
      headers
    });
    const text = await readLimited(response);
    let envelope;
    try {
      envelope = JSON.parse(text);
    } catch (error) {
      throw new Error(`Could not decode SiGlobal response (HTTP ${response.status})`, {
        cause: error
      });
    }
    if (!response.ok || !envelope.success) {
      const body = "error" in envelope ? envelope.error : { code: "INTERNAL_ERROR", message: "request failed" };
      throw new APIError(response.status, body, envelope.request_id);
    }
    return envelope.data;
  }
  json(path, method, body) {
    return this.request(path, {
      method,
      ...body === void 0 ? {} : { body: JSON.stringify(body) }
    });
  }
  async list(path, options = {}, filters = {}) {
    return this.request(path + encodeQuery(options, filters));
  }
  async getMetrics() {
    const response = await this.fetcher(this.makeURL("/metrics"), {
      headers: {
        ...this.token ? { Authorization: `Bearer ${this.token}` } : {},
        Accept: "text/plain"
      }
    });
    const text = await readLimited(response);
    if (!response.ok) {
      let envelope;
      try {
        envelope = JSON.parse(text);
      } catch {
      }
      if (envelope?.error) {
        throw new APIError(response.status, envelope.error, envelope.request_id);
      }
      throw new Error(`Metrics request failed (HTTP ${response.status})`);
    }
    return text;
  }
  health(probe = "ready") {
    const path = probe === "health" ? "/health" : `/health/${probe}`;
    return this.request(path);
  }
  listAPIKeys(options) {
    return this.list("/v1/apikeys", options);
  }
  createAPIKey(body) {
    return this.json("/v1/apikeys", "POST", body);
  }
  getAPIKey(id) {
    return this.request(`/v1/apikeys/${id}`);
  }
  updateAPIKey(id, body) {
    return this.json(`/v1/apikeys/${id}`, "PATCH", body);
  }
  revokeAPIKey(id) {
    return this.json(`/v1/apikeys/${id}`, "DELETE");
  }
  listGateways(options) {
    return this.list("/v1/gateways", options);
  }
  createGateway(body) {
    return this.json("/v1/gateways", "POST", body);
  }
  getGateway(id) {
    return this.request(`/v1/gateways/${encodeURIComponent(id)}`);
  }
  updateGateway(id, body) {
    return this.json(`/v1/gateways/${encodeURIComponent(id)}`, "PATCH", body);
  }
  revokeGateway(id) {
    return this.json(`/v1/gateways/${encodeURIComponent(id)}`, "DELETE");
  }
  listGuilds(options) {
    return this.list("/v1/guilds", options);
  }
  createGuild(body) {
    return this.json("/v1/guilds", "POST", body);
  }
  getGuild(id) {
    return this.request(`/v1/guilds/${encodeURIComponent(id)}`);
  }
  updateGuild(id, body) {
    return this.json(`/v1/guilds/${encodeURIComponent(id)}`, "PATCH", body);
  }
  deleteGuild(id) {
    return this.json(`/v1/guilds/${encodeURIComponent(id)}`, "DELETE");
  }
  async listGuildGateways(guildID) {
    const result = await this.request(
      `/v1/guilds/${encodeURIComponent(guildID)}/gateways`
    );
    return result.items;
  }
  addGuildGateway(guildID, body) {
    return this.json(`/v1/guilds/${encodeURIComponent(guildID)}/gateways`, "POST", body);
  }
  /** Atomically registers a new guild, its first channel and its gateways. */
  async registerGuildChannel(options) {
    const guildID = options.guildID.trim();
    const guildName = options.guildName.trim();
    const channelID = options.channelID.trim();
    const channelName = options.channelName.trim();
    const gatewayIDs = [...new Set(options.gatewayIDs.map((id) => id.trim()))];
    if (!guildID || !guildName || !channelID || !channelName || gatewayIDs.length === 0 || gatewayIDs.length > 16 || gatewayIDs.some((id) => !id)) {
      throw new TypeError("guild/channel IDs and names, and 1-16 gateway IDs are required");
    }
    return this.json(`/v1/guilds/${encodeURIComponent(guildID)}/channels/${encodeURIComponent(channelID)}`, "PUT", {
      guild_name: guildName,
      channel_name: channelName,
      gateway_ids: gatewayIDs
    });
  }
  /** Registers a new channel and waits for its owner to provision the webhook pool. */
  async setupGuildChannel(options) {
    const connectedGatewayID = options.gateway.ready?.gateway_id;
    if (!connectedGatewayID || !options.gatewayIDs.some((gatewayID) => gatewayID.trim() === connectedGatewayID)) {
      throw new TypeError("gateway must be connected and included in gatewayIDs");
    }
    const channel = await this.registerGuildChannel(options);
    const activeWebhooks = await options.gateway.waitForWebhookPool(channel.channel_id, options.webhookTimeoutMs);
    return { channel, activeWebhooks };
  }
  /** Connects a process directly using its permanent gateway credential. */
  connectGatewayCredential(credential, options) {
    return GatewayConnection.connectWithCredential(this.baseURL.toString(), credential, options);
  }
  removeGuildGateway(guildID, gatewayID, channelID) {
    const suffix = channelID === void 0 ? "" : `?${new URLSearchParams({ channel_id: channelID })}`;
    return this.json(
      `/v1/guilds/${encodeURIComponent(guildID)}/gateways/${encodeURIComponent(gatewayID)}${suffix}`,
      "DELETE"
    );
  }
  listChannels(options, guildID) {
    return this.list("/v1/channels", options, { guild_id: guildID });
  }
  createChannel(body) {
    return this.json("/v1/channels", "POST", body);
  }
  getChannel(id) {
    return this.request(`/v1/channels/${encodeURIComponent(id)}`);
  }
  updateChannel(id, body) {
    return this.json(`/v1/channels/${encodeURIComponent(id)}`, "PATCH", body);
  }
  deleteChannel(id) {
    return this.json(`/v1/channels/${encodeURIComponent(id)}`, "DELETE");
  }
  listWebhooks(options, filters = {}) {
    return this.list("/v1/webhooks", options, filters);
  }
  registerWebhook(body) {
    return this.json("/v1/webhooks/register", "POST", body);
  }
  getWebhook(id) {
    return this.request(`/v1/webhooks/${encodeURIComponent(id)}`);
  }
  deleteWebhook(id) {
    return this.json(`/v1/webhooks/${encodeURIComponent(id)}`, "DELETE");
  }
  repairWebhook(id) {
    return this.json(`/v1/webhooks/${encodeURIComponent(id)}/repair`, "POST");
  }
  listMessages(options, filters = {}) {
    return this.list("/v1/messages", options, {
      guild_id: filters.guild_id,
      channel_id: filters.channel_id,
      author_id: filters.author_id
    });
  }
  getMessage(id) {
    return this.request(`/v1/messages/${encodeURIComponent(id)}`);
  }
  editMessage(id, content, reason = "") {
    return this.json(`/v1/messages/${encodeURIComponent(id)}`, "PATCH", {
      content,
      reason
    });
  }
  deleteMessage(id, reason) {
    const suffix = reason === void 0 ? "" : `?${new URLSearchParams({ reason })}`;
    return this.json(`/v1/messages/${encodeURIComponent(id)}${suffix}`, "DELETE");
  }
  getUser(id) {
    return this.request(`/v1/users/${encodeURIComponent(id)}`);
  }
  listUserBans(id, options) {
    return this.list(`/v1/users/${encodeURIComponent(id)}/bans`, options);
  }
  banUser(id, body) {
    return this.json(`/v1/users/${encodeURIComponent(id)}/ban`, "POST", body);
  }
  unbanUser(id) {
    return this.json(`/v1/users/${encodeURIComponent(id)}/ban`, "DELETE");
  }
  restrictGuildUser(guildID, userID, body) {
    return this.json(
      `/v1/guilds/${encodeURIComponent(guildID)}/users/${encodeURIComponent(userID)}/restriction`,
      "POST",
      body
    );
  }
  unrestrictGuildUser(guildID, userID) {
    return this.json(
      `/v1/guilds/${encodeURIComponent(guildID)}/users/${encodeURIComponent(userID)}/restriction`,
      "DELETE"
    );
  }
  restrictChannelUser(channelID, userID, body) {
    return this.json(
      `/v1/channels/${encodeURIComponent(channelID)}/users/${encodeURIComponent(userID)}/restriction`,
      "POST",
      body
    );
  }
  unrestrictChannelUser(channelID, userID) {
    return this.json(
      `/v1/channels/${encodeURIComponent(channelID)}/users/${encodeURIComponent(userID)}/restriction`,
      "DELETE"
    );
  }
  listUnknownDeliveries(options) {
    return this.list("/v1/deliveries/unknown", options);
  }
  reconcileDelivery(id, body) {
    return this.json(`/v1/deliveries/${id}/reconcile`, "POST", body);
  }
  listExclusions(options, filters = {}) {
    return this.list("/v1/routing/exclusions", options, filters);
  }
  createExclusion(body) {
    return this.json("/v1/routing/exclusions", "POST", body);
  }
  deleteExclusion(id) {
    return this.json(`/v1/routing/exclusions/${id}`, "DELETE");
  }
};

// src/filter.ts
var MAX_CONTENT_LENGTH = 4e3;
var MAX_ATTACHMENTS = 10;
var MAX_EMBEDS = 10;
var MAX_STICKERS = 3;
var MAX_URL_LENGTH = 2048;
var MAX_ATTACHMENT_BYTES = 512 * 1024 * 1024;
var MAX_DIMENSION = 2e4;
var MEDIA_HOSTS = /* @__PURE__ */ new Set(["cdn.discordapp.com", "media.discordapp.net"]);
var STICKER_FORMATS = /* @__PURE__ */ new Set([1, 2, 3, 4]);
var SNOWFLAKE = /^[0-9]{1,20}$/;
var SUPPORTED_TYPES = /* @__PURE__ */ new Set([
  "image/png",
  "image/jpeg",
  "image/gif",
  "image/webp",
  "image/avif",
  "image/apng",
  "video/mp4",
  "video/webm",
  "video/quicktime",
  "video/ogg",
  "audio/mpeg",
  "audio/ogg",
  "audio/wav",
  "audio/x-wav",
  "audio/webm",
  "audio/flac",
  "audio/mp4",
  "audio/aac",
  "audio/opus",
  "application/pdf",
  "text/plain"
]);
var EXTENSION_TYPES = {
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".gif": "image/gif",
  ".webp": "image/webp",
  ".avif": "image/avif",
  ".apng": "image/apng",
  ".mp4": "video/mp4",
  ".webm": "video/webm",
  ".mov": "video/quicktime",
  ".mp3": "audio/mpeg",
  ".ogg": "audio/ogg",
  ".wav": "audio/wav",
  ".flac": "audio/flac",
  ".m4a": "audio/mp4",
  ".aac": "audio/aac",
  ".opus": "audio/opus",
  ".pdf": "application/pdf",
  ".txt": "text/plain"
};
function isDiscordMediaURL(raw) {
  if (!raw || raw.length > MAX_URL_LENGTH) return false;
  let url;
  try {
    url = new URL(raw);
  } catch {
    return false;
  }
  return url.protocol === "https:" && url.username === "" && url.password === "" && url.port === "" && url.hash === "" && url.pathname.length > 1 && MEDIA_HOSTS.has(url.hostname);
}
function mediaType(attachment) {
  const declared = (attachment.content_type ?? "").split(";", 1)[0].trim().toLowerCase();
  if (declared) return declared;
  const dot = attachment.filename.lastIndexOf(".");
  return dot < 0 ? "" : EXTENSION_TYPES[attachment.filename.slice(dot).toLowerCase()] ?? "";
}
function truncateContent(content) {
  const characters = Array.from(content);
  return characters.length <= MAX_CONTENT_LENGTH ? content : characters.slice(0, MAX_CONTENT_LENGTH).join("");
}
function filterAttachments(attachments) {
  const seen = /* @__PURE__ */ new Set();
  const kept = [];
  for (const attachment of attachments) {
    if (kept.length >= MAX_ATTACHMENTS) break;
    if (!SNOWFLAKE.test(attachment.id) || seen.has(attachment.id)) continue;
    if (!SUPPORTED_TYPES.has(mediaType(attachment))) continue;
    if (!Number.isFinite(attachment.size) || attachment.size < 0 || attachment.size > MAX_ATTACHMENT_BYTES || !isDiscordMediaURL(attachment.url)) {
      continue;
    }
    seen.add(attachment.id);
    const validDimensions = attachment.width !== null && attachment.height !== null && attachment.width >= 1 && attachment.width <= MAX_DIMENSION && attachment.height >= 1 && attachment.height <= MAX_DIMENSION;
    const filename = attachment.filename.replace(/[/\\]/g, "_").trim();
    const { proxy_url: proxy, ...rest } = attachment;
    kept.push({
      ...rest,
      filename: filename || "attachment",
      width: validDimensions ? attachment.width : null,
      height: validDimensions ? attachment.height : null,
      ...proxy && isDiscordMediaURL(proxy) ? { proxy_url: proxy } : {}
    });
  }
  return kept;
}
function filterStickers(stickers) {
  const seen = /* @__PURE__ */ new Set();
  const kept = [];
  for (const sticker of stickers) {
    if (kept.length >= MAX_STICKERS) break;
    if (!SNOWFLAKE.test(sticker.id) || seen.has(sticker.id)) continue;
    if (!STICKER_FORMATS.has(sticker.format_type)) continue;
    seen.add(sticker.id);
    const { url, ...rest } = sticker;
    kept.push({ ...rest, ...isDiscordMediaURL(url) ? { url } : {} });
  }
  return kept;
}
function filterEmbeds(embeds) {
  return embeds.filter((embed) => typeof embed === "object" && embed !== null && !Array.isArray(embed)).slice(0, MAX_EMBEDS);
}

// src/bot.ts
var ACTIVE_CHANNEL_STATUSES = /* @__PURE__ */ new Set(["ACTIVE", "NEEDS_REPAIR"]);
var MAX_PENDING_WEBHOOK_CANDIDATES = 1024;
var SiGlobal = class {
  rest;
  options;
  channels = /* @__PURE__ */ new Map();
  listeners = {
    ready: /* @__PURE__ */ new Set(),
    configSync: /* @__PURE__ */ new Set(),
    error: /* @__PURE__ */ new Set(),
    close: /* @__PURE__ */ new Set()
  };
  connection;
  closing = false;
  configSequence = -1;
  processID;
  resume;
  loginPromise;
  loginController;
  reconnectController;
  reconnectPromise;
  relaysInFlight = /* @__PURE__ */ new Map();
  relayedMessages = /* @__PURE__ */ new Set();
  relayedMessageOrder = [];
  shardUnsubscribers = /* @__PURE__ */ new Set();
  pendingWebhooks = /* @__PURE__ */ new Map();
  pendingWebhookCount = 0;
  constructor(options) {
    if (!options.baseURL || !options.credential) {
      throw new TypeError("baseURL and credential are required");
    }
    const minRetryDelayMs = options.reconnect?.minRetryDelayMs ?? 500;
    const maxRetryDelayMs = options.reconnect?.maxRetryDelayMs ?? 3e4;
    if (!Number.isSafeInteger(minRetryDelayMs) || minRetryDelayMs < 1) {
      throw new TypeError("reconnect.minRetryDelayMs must be a positive integer");
    }
    if (!Number.isSafeInteger(maxRetryDelayMs) || maxRetryDelayMs < minRetryDelayMs) {
      throw new TypeError("reconnect.maxRetryDelayMs must be an integer >= minRetryDelayMs");
    }
    this.options = options;
    this.rest = new SiGlobalClient({
      baseURL: options.baseURL,
      token: options.restToken ?? "",
      ...options.fetcher ? { fetcher: options.fetcher } : {}
    });
  }
  get gateway() {
    if (!this.connection) throw new Error("SiGlobal is not logged in");
    return this.connection;
  }
  on(event, listener) {
    this.listeners[event].add(listener);
    return this;
  }
  off(event, listener) {
    this.listeners[event].delete(listener);
    return this;
  }
  async login() {
    if (this.connection) return this;
    if (this.loginPromise) return this.loginPromise;
    this.loginPromise = this.loginInternal();
    try {
      return await this.loginPromise;
    } finally {
      this.loginPromise = void 0;
    }
  }
  async loginInternal() {
    this.closing = false;
    const controller = new AbortController();
    this.loginController = controller;
    const externalSignal = this.options.gateway?.signal;
    const abortFromExternal = () => controller.abort();
    const reconnectSignal = this.reconnectController?.signal;
    const abortFromReconnect = () => controller.abort();
    if (externalSignal?.aborted) controller.abort();
    else externalSignal?.addEventListener("abort", abortFromExternal, { once: true });
    if (reconnectSignal?.aborted) controller.abort();
    else reconnectSignal?.addEventListener("abort", abortFromReconnect, { once: true });
    let connection;
    try {
      const gatewayOptions = {
        ...this.options.gateway,
        ...this.options.shardCount === void 0 ? {} : { shardCount: this.options.shardCount },
        ...this.options.shardIDs === void 0 ? {} : { shardIDs: this.options.shardIDs },
        ...this.processID ? { processID: this.processID } : {},
        ...this.resume ? { resume: this.resume } : {},
        signal: controller.signal
      };
      connection = await this.rest.connectGatewayCredential(this.options.credential, gatewayOptions);
    } finally {
      externalSignal?.removeEventListener("abort", abortFromExternal);
      reconnectSignal?.removeEventListener("abort", abortFromReconnect);
      if (this.loginController === controller) this.loginController = void 0;
    }
    if (this.closing) {
      connection.close();
      throw new Error("SiGlobal login was cancelled");
    }
    this.connection = connection;
    this.processID = connection.ready.process_id;
    if (!connection.ready.resumed) {
      this.configSequence = -1;
      this.resume = {
        session_id: connection.ready.session_id,
        process_id: connection.ready.process_id,
        sequence: connection.lastSequence
      };
    }
    let resolveSync;
    const synced = new Promise((resolve) => resolveSync = resolve);
    connection.onConfigSync((config, sequence) => {
      this.applyConfig(config, sequence);
      resolveSync();
    });
    connection.handleWebhookRequests({
      prepare: async (request) => {
        this.assertOwned(request.channel_id, request.guild_id, request.ownership_generation);
        return {
          createWebhook: async (index) => {
            this.assertOwned(request.channel_id, request.guild_id, request.ownership_generation);
            let webhook = this.pendingWebhooks.get(request.channel_id)?.[0];
            if (!webhook) {
              if (this.pendingWebhookCount >= MAX_PENDING_WEBHOOK_CANDIDATES) {
                throw new Error(
                  "Too many unconfirmed Discord webhooks; resolve pending provisioning first."
                );
              }
              const created = await this.options.webhooks.create(request.channel_id, index);
              if (!created?.id || !created.token) {
                if (created?.id) await this.options.webhooks.delete(request.channel_id, created.id);
                throw new Error("Discord returned a webhook without an ID or token.");
              }
              try {
                this.rememberPendingWebhook(request.channel_id, created);
              } catch (error) {
                try {
                  await this.options.webhooks.delete(request.channel_id, created.id);
                } catch (cleanupError) {
                  throw new AggregateError(
                    [
                      error instanceof Error ? error : new Error("Could not retain webhook candidate"),
                      cleanupError instanceof Error ? cleanupError : new Error("Webhook cleanup failed")
                    ],
                    "Could not retain or clean up the new Discord webhook"
                  );
                }
                throw error;
              }
              if (this.channels.get(request.channel_id)?.generation !== request.ownership_generation) {
                try {
                  await this.options.webhooks.delete(request.channel_id, created.id);
                  this.forgetPendingWebhook(request.channel_id, created.id);
                } catch (cleanupError) {
                  throw new AggregateError(
                    [
                      new Error("Channel ownership changed while creating webhooks."),
                      cleanupError instanceof Error ? cleanupError : new Error("Webhook cleanup failed")
                    ],
                    "Could not clean up a webhook created after ownership changed"
                  );
                }
                throw new Error("Channel ownership changed while creating webhooks.");
              }
              webhook = created;
            }
            return { webhook_id: webhook.id, token: webhook.token };
          },
          deleteWebhook: async (webhookID) => {
            await this.options.webhooks.delete(request.channel_id, webhookID);
            this.forgetPendingWebhook(request.channel_id, webhookID);
          },
          webhookRegistered: (webhookID) => this.forgetPendingWebhook(request.channel_id, webhookID)
        };
      },
      onError: (error) => this.emit("error", error)
    });
    const ended = this.pump(connection, resolveSync);
    const timeoutMs = this.options.syncTimeoutMs ?? 15e3;
    let timer;
    try {
      await Promise.race([
        synced,
        ended.then(() => {
          throw new Error("Gateway closed before SiGlobal sent config_sync");
        }),
        new Promise((_, reject) => {
          timer = setTimeout(
            () => reject(new Error("Timed out waiting for SiGlobal config_sync")),
            timeoutMs
          );
        })
      ]);
    } catch (error) {
      connection.close();
      if (this.connection === connection) {
        this.connection = void 0;
        this.channels.clear();
      }
      this.closing = false;
      throw error;
    } finally {
      clearTimeout(timer);
    }
    this.emit("ready");
    return this;
  }
  async setup(options) {
    return this.rest.setupGuildChannel({
      guildID: options.guild.id,
      guildName: options.guild.name,
      channelID: options.channel.id,
      channelName: options.channel.name,
      gatewayIDs: options.gatewayIDs ?? [this.gateway.ready.gateway_id],
      gateway: this.gateway,
      ...options.webhookTimeoutMs === void 0 ? {} : { webhookTimeoutMs: options.webhookTimeoutMs }
    });
  }
  owns(channelID, guildID) {
    const channel = this.channels.get(channelID);
    if (!channel || channel.generation === null) return false;
    return guildID === void 0 || channel.guildID === guildID;
  }
  async relay(message) {
    const channel = this.channels.get(message.channelID);
    if (!channel || channel.generation === null || channel.guildID !== message.guildID) {
      return null;
    }
    const content = message.content === void 0 ? void 0 : truncateContent(message.content);
    const attachments = filterAttachments(message.attachments ?? []);
    const embeds = filterEmbeds(message.embeds ?? []);
    const stickers = filterStickers(message.stickers ?? []);
    if ((content ?? "").trim() === "" && attachments.length === 0 && embeds.length === 0 && stickers.length === 0) {
      return null;
    }
    const createdAt = message.createdAt ?? Date.now();
    const milliseconds = createdAt instanceof Date ? createdAt.getTime() : createdAt;
    return this.gateway.createMessage(
      {
        ownership_generation: channel.generation,
        message: {
          message_id: message.id,
          guild_id: message.guildID,
          channel_id: message.channelID,
          author: {
            id: message.author.id,
            username: message.author.username,
            global_name: message.author.globalName ?? null,
            avatar_url: message.author.avatarURL ?? null,
            bot: message.author.bot ?? false
          },
          ...content === void 0 ? {} : { content },
          ...attachments.length > 0 ? { attachments } : {},
          ...embeds.length > 0 ? { embeds } : {},
          ...stickers.length > 0 ? { stickers } : {},
          ...message.components ? { components: message.components } : {},
          ...message.replyTo ? { reference: { message_id: message.replyTo } } : {},
          timestamp: Math.floor(milliseconds / 1e3)
        }
      },
      { id: `relay-${message.id}` }
    );
  }
  /**
   * Adds one Discord shard's normalized message stream to this shared gateway client.
   * The source adapter filters bot/webhook echoes and fetches partial messages as needed.
   *
   * Attach each local Discord shard source to this process's SiGlobal instance.
   * Multi-process workers each use their own instance and direct server connection,
   * with the same API key and a unique shard assignment.
   */
  attachShard(source) {
    const unsubscribeSource = source.onMessageCreate((message) => {
      const key = `${message.guildID}:${message.channelID}:${message.id}`;
      if (this.relayedMessages.has(key)) return;
      const existing = this.relaysInFlight.get(key);
      if (existing) return;
      const pending = this.relay(message).then((ack) => {
        if (ack) {
          this.relayedMessages.add(key);
          this.relayedMessageOrder.push(key);
          if (this.relayedMessageOrder.length > 1e4) {
            const oldest = this.relayedMessageOrder.shift();
            if (oldest) this.relayedMessages.delete(oldest);
          }
        }
        return ack;
      }).catch((error) => {
        this.emit("error", error instanceof Error ? error : new Error("Shard message relay failed"));
        return null;
      }).finally(() => this.relaysInFlight.delete(key));
      this.relaysInFlight.set(key, pending);
    });
    let attached = true;
    const unsubscribe = () => {
      if (!attached) return;
      attached = false;
      this.shardUnsubscribers.delete(unsubscribe);
      unsubscribeSource();
    };
    this.shardUnsubscribers.add(unsubscribe);
    return unsubscribe;
  }
  destroy() {
    this.closing = true;
    this.loginController?.abort();
    this.reconnectController?.abort();
    this.reconnectController = void 0;
    for (const unsubscribe of this.shardUnsubscribers) unsubscribe();
    this.shardUnsubscribers.clear();
    this.connection?.close();
    this.connection = void 0;
    this.channels.clear();
    this.pendingWebhooks.clear();
    this.pendingWebhookCount = 0;
    this.relayedMessages.clear();
    this.relayedMessageOrder.length = 0;
    this.relaysInFlight.clear();
  }
  assertOwned(channelID, guildID, generation) {
    const channel = this.channels.get(channelID);
    if (!channel || channel.guildID !== guildID || channel.generation !== generation) {
      throw new Error("Channel ownership changed; wait for ownership to stabilize.");
    }
  }
  rememberPendingWebhook(channelID, webhook) {
    const candidates = this.pendingWebhooks.get(channelID) ?? [];
    if (candidates.some((candidate) => candidate.id === webhook.id)) return;
    if (this.pendingWebhookCount >= MAX_PENDING_WEBHOOK_CANDIDATES) {
      throw new Error("Too many unconfirmed Discord webhooks; resolve pending provisioning first.");
    }
    candidates.push(webhook);
    this.pendingWebhooks.set(channelID, candidates);
    this.pendingWebhookCount++;
  }
  forgetPendingWebhook(channelID, webhookID) {
    const candidates = this.pendingWebhooks.get(channelID);
    if (!candidates) return;
    const remaining = candidates.filter((candidate) => candidate.id !== webhookID);
    this.pendingWebhookCount -= candidates.length - remaining.length;
    if (remaining.length === 0) this.pendingWebhooks.delete(channelID);
    else this.pendingWebhooks.set(channelID, remaining);
  }
  applyConfig(config, sequence) {
    if (sequence !== void 0 && sequence <= this.configSequence) return;
    if (sequence !== void 0) this.configSequence = sequence;
    this.channels.clear();
    for (const guild of config.guilds ?? []) {
      if (guild.status !== "ACTIVE") continue;
      for (const channel of guild.channels ?? []) {
        if (!ACTIVE_CHANNEL_STATUSES.has(channel.status)) continue;
        this.channels.set(channel.channel_id, {
          guildID: guild.guild_id,
          generation: channel.owned && typeof channel.ownership_generation === "number" ? channel.ownership_generation : null
        });
      }
    }
    this.emit("configSync", config);
  }
  observe(packet) {
    if (packet.op === "ownership_granted") {
      if (packet.sequence !== void 0 && packet.sequence <= this.configSequence) return;
      const event = packet.data;
      this.channels.set(event.channel_id, {
        guildID: event.guild_id,
        generation: event.ownership_generation
      });
    } else if (packet.op === "ownership_revoked") {
      if (packet.sequence !== void 0 && packet.sequence <= this.configSequence) return;
      const event = packet.data;
      const channel = this.channels.get(event.channel_id);
      if (channel && channel.generation === event.ownership_generation) {
        channel.generation = null;
      }
    } else if (packet.op === "error") {
      const data = packet.data;
      this.emit("error", new Error(`SiGlobal ${data?.code ?? "ERROR"}: ${data?.message ?? ""}`));
    }
  }
  async pump(connection, onConfigSync) {
    let failure;
    try {
      for await (const packet of connection) {
        if (packet.sequence !== void 0 && this.resume?.session_id === connection.ready.session_id) {
          this.resume.sequence = Math.max(this.resume.sequence, packet.sequence);
        }
        if (packet.op === "config_sync") onConfigSync();
        this.observe(packet);
      }
    } catch (error) {
      failure = error instanceof Error ? error : new Error("Gateway closed");
    }
    if (this.connection === connection) {
      this.connection = void 0;
      this.channels.clear();
    }
    if (!this.closing) {
      const error = failure ?? new Error("Gateway closed");
      this.emit("close", error);
      this.startReconnect();
    }
  }
  startReconnect() {
    if (this.closing || this.connection || this.options.reconnect?.enabled === false || this.reconnectPromise) {
      return;
    }
    const controller = new AbortController();
    this.reconnectController = controller;
    this.reconnectPromise = this.reconnectLoop(controller.signal).finally(() => {
      if (this.reconnectController === controller) this.reconnectController = void 0;
      this.reconnectPromise = void 0;
    });
  }
  async reconnectLoop(signal) {
    let attempt = 0;
    const minimum = this.options.reconnect?.minRetryDelayMs ?? 500;
    const maximum = this.options.reconnect?.maxRetryDelayMs ?? 3e4;
    while (!this.closing && !signal.aborted && !this.options.gateway?.signal?.aborted) {
      const backoff = Math.min(maximum, minimum * 2 ** Math.min(attempt, 30));
      const delay = Math.floor(backoff * (0.5 + Math.random() * 0.5));
      await this.waitForReconnect(delay, signal);
      if (this.closing || signal.aborted || this.options.gateway?.signal?.aborted) return;
      try {
        await this.login();
        return;
      } catch (error) {
        const normalized = error instanceof Error ? error : new Error("Gateway reconnect failed");
        this.emit("error", normalized);
        if (normalized instanceof GatewayError) {
          if (normalized.code === "INVALID_REQUEST") {
            if (this.resume) {
              this.resume = void 0;
              continue;
            }
            return;
          }
          if (normalized.code === "UNAUTHORIZED" || normalized.code === "FORBIDDEN") return;
        }
        attempt++;
      }
    }
  }
  async waitForReconnect(delay, signal) {
    if (signal.aborted) return;
    await new Promise((resolve) => {
      const finish = () => {
        clearTimeout(timer);
        signal.removeEventListener("abort", finish);
        resolve();
      };
      const timer = setTimeout(finish, delay);
      signal.addEventListener("abort", finish, { once: true });
    });
  }
  emit(event, ...args) {
    const set = this.listeners[event];
    if (set.size === 0) {
      if (event === "error") console.error(args[0]);
      return;
    }
    for (const listener of set) {
      try {
        listener(...args);
      } catch (listenerError) {
        if (event !== "error")
          console.error(
            listenerError instanceof Error ? listenerError : new Error("SiGlobal event listener failed")
          );
      }
    }
  }
};
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  APIError,
  GatewayConnection,
  GatewayError,
  MAX_ATTACHMENTS,
  MAX_CONTENT_LENGTH,
  MAX_EMBEDS,
  MAX_STICKERS,
  ManagedGatewayConnection,
  SiGlobal,
  SiGlobalClient,
  WebhookPoolTimeoutError,
  filterAttachments,
  filterEmbeds,
  filterStickers,
  gatewayURL,
  isDiscordMediaURL,
  truncateContent
});
