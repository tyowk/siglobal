import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const exampleDir = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const projectDir = resolve(exampleDir, "..");
const dataDir = join(exampleDir, ".data");
const binaryPath = join(dataDir, "siglobal");
const credentialsPath = join(dataDir, "credentials.json");
const encryptionKeyPath = join(dataDir, "encryption.key");
const socketPath = join(dataDir, "master.sock");
const envPath = join(exampleDir, ".env");
const botNames = ["example-bot-1", "example-bot-2"];
const botTokens = ["DISCORD_BOT_TOKEN_1", "DISCORD_BOT_TOKEN_2"];

let server;
const bots = [];
let stopping = false;
let requestedExitCode = 0;
let APIErrorClass;
let SiGlobalClientClass;
let resolveStop;
const stopSignal = new Promise(resolvePromise => {
	resolveStop = resolvePromise;
});

function requestStop(code = 0) {
	if (stopping) return;
	stopping = true;
	requestedExitCode = code;
	resolveStop();
}

function run(command, args, cwd) {
	execFileSync(command, args, { cwd, stdio: "inherit" });
}

function sleep(ms) {
	return new Promise(resolvePromise => setTimeout(resolvePromise, ms));
}

function ensureEnvironment() {
	if (!existsSync(envPath)) {
		throw new Error(
			"Missing examples/.env. Copy examples/.env.example to examples/.env and set both Discord bot tokens.",
		);
	}
	process.loadEnvFile(envPath);
	for (const name of botTokens) {
		if (!process.env[name]?.trim()) {
			throw new Error(`Set ${name} in examples/.env before starting the demo.`);
		}
	}
}

function ensureDependencies() {
	const sdkDir = join(projectDir, "clients", "typescript");
	if (!existsSync(join(sdkDir, "node_modules", "typescript"))) {
		console.info("Installing TypeScript SDK build dependencies...");
		run("npm", ["install"], sdkDir);
	}
	run("npm", ["run", "build"], sdkDir);

	if (
		!existsSync(join(exampleDir, "node_modules", "discord.js")) ||
		!existsSync(join(exampleDir, "node_modules", "@siglobal", "client"))
	) {
		console.info("Installing example bot dependencies...");
		run("npm", ["install"], exampleDir);
	}
	run("npm", ["run", "build"], exampleDir);
}

function saveCredentials(credentials) {
	const temporaryPath = `${credentialsPath}.tmp-${process.pid}`;
	writeFileSync(temporaryPath, `${JSON.stringify(credentials, null, 2)}\n`, {
		mode: 0o600,
	});
	renameSync(temporaryPath, credentialsPath);
	chmodSync(credentialsPath, 0o600);
}

function loadCredentials() {
	if (!existsSync(credentialsPath)) return undefined;
	const value = JSON.parse(readFileSync(credentialsPath, "utf8"));
	if ([1, 2, 3, 4].includes(value?.version)) {
		throw new Error(
			"examples/.data/credentials.json contains legacy local demo credentials. Back up this file, create replacement gateway credentials, update channel associations, then remove the old local state manually.",
		);
	}
	if (value?.version !== 5 || typeof value.api_key !== "string" || !Array.isArray(value.gateways)) {
		throw new Error(
			"examples/.data/credentials.json is invalid; inspect or remove that local demo state manually.",
		);
	}
	chmodSync(credentialsPath, 0o600);
	return value;
}

function encryptionKey() {
	let key = process.env.SIGLOBAL_ENCRYPTION_KEY?.trim();
	if (!key && existsSync(encryptionKeyPath)) {
		key = readFileSync(encryptionKeyPath, "utf8").trim();
	}
	if (!key) {
		key = randomBytes(32).toString("base64");
		writeFileSync(encryptionKeyPath, `${key}\n`, { mode: 0o600, flag: "wx" });
	}
	const decoded = Buffer.from(key, "base64");
	if (decoded.length !== 32 || decoded.toString("base64") !== key) {
		throw new Error("SIGLOBAL_ENCRYPTION_KEY or the local encryption.key must decode to exactly 32 bytes.");
	}
	if (existsSync(encryptionKeyPath)) chmodSync(encryptionKeyPath, 0o600);
	return key;
}

function masterKey() {
	const key = execFileSync(binaryPath, ["master-key", socketPath], {
		cwd: projectDir,
		encoding: "utf8",
	}).trim();
	if (!key.startsWith("sg_master_")) {
		throw new Error("The local master-key socket returned an invalid key.");
	}
	return key;
}

function isNotFound(error) {
	return error instanceof APIErrorClass && error.code === "RESOURCE_NOT_FOUND";
}

function isUnauthorized(error) {
	return error instanceof APIErrorClass && error.code === "UNAUTHORIZED";
}

async function createGateway(api, name) {
	const created = await api.createGateway({ name });
	return { id: created.gateway_id, credential: created.credential };
}

async function provisionCredentials(baseURL) {
	let credentials = loadCredentials();
	let api;

	if (credentials?.version === 5) {
		api = new SiGlobalClientClass({ baseURL, token: credentials.api_key });
		try {
			await api.listGateways({ limit: 1 });
		} catch (error) {
			if (!isUnauthorized(error)) throw error;
			api = undefined;
		}
	}

	if (!api) {
		const bootstrap = new SiGlobalClientClass({ baseURL, token: masterKey() });
		const created = await bootstrap.createAPIKey({
			name: "SiGlobal example provisioner",
			permissions: ["guild.manage", "channel.manage", "gateway.read", "gateway.manage"].map(permission => ({
				permission,
				guild_scope: null,
			})),
		});
		credentials = {
			version: 5,
			api_key: created.key,
			gateways: credentials?.gateways ?? [],
		};
		saveCredentials(credentials);
		api = new SiGlobalClientClass({ baseURL, token: credentials.api_key });
	}

	for (let index = 0; index < botNames.length; index++) {
		const existing = credentials.gateways[index];
		if (existing?.id && existing?.credential) {
			try {
				const gateway = await api.getGateway(existing.id);
				if (gateway.status === "ACTIVE") continue;
			} catch (error) {
				if (!isNotFound(error)) throw error;
			}
		}
		credentials.gateways[index] = await createGateway(api, botNames[index]);
		saveCredentials(credentials);
	}
	return { api, credentials };
}

async function waitForReady(baseURL, child) {
	const deadline = Date.now() + 60_000;
	while (Date.now() < deadline) {
		if (stopping) return;
		if (child.exitCode !== null) {
			throw new Error(`SiGlobal server exited early with code ${child.exitCode}.`);
		}
		try {
			const response = await fetch(`${baseURL}/health/ready`);
			if (response.ok) return;
		} catch {
			// The server may still be starting; retry until the bounded deadline.
		}
		await sleep(500);
	}
	throw new Error(`SiGlobal did not become ready at ${baseURL} within 60 seconds.`);
}

function monitor(child, label) {
	child.on("error", error => {
		console.error(`${label} process error: ${error.message}`);
		requestStop(1);
	});
	child.on("exit", (code, signal) => {
		if (!stopping) {
			console.error(`${label} exited unexpectedly (code=${code}, signal=${signal}).`);
			requestStop(code && code !== 0 ? code : 1);
		}
	});
}

async function stopChild(child) {
	if (!child || child.exitCode !== null || child.signalCode !== null) return;
	const exited = once(child, "exit").catch(() => []);
	child.kill("SIGTERM");
	const graceful = await Promise.race([exited.then(() => true), sleep(8_000).then(() => false)]);
	if (!graceful) {
		child.kill("SIGKILL");
		await exited;
	}
}

async function shutdown() {
	for (const bot of bots) await stopChild(bot);
	await stopChild(server);
}

async function main() {
	ensureEnvironment();
	ensureDependencies();
	({ APIError: APIErrorClass, SiGlobalClient: SiGlobalClientClass } = await import("@siglobal/client"));

	mkdirSync(dataDir, { recursive: true, mode: 0o700 });
	chmodSync(dataDir, 0o700);
	run("go", ["build", "-o", binaryPath, "./cmd/siglobal"], projectDir);

	const httpAddress = process.env.SIGLOBAL_HTTP_ADDR?.trim() || "127.0.0.1:8080";
	const baseURL = process.env.SIGLOBAL_EXAMPLE_BASE_URL?.trim() || `http://${httpAddress}`;
	const serverEnv = {
		...process.env,
		SIGLOBAL_ENV: "development",
		SIGLOBAL_HTTP_ADDR: httpAddress,
		SIGLOBAL_DATABASE_PATH: join(dataDir, "siglobal.db"),
		SIGLOBAL_BACKUP_DIR: join(dataDir, "backups"),
		SIGLOBAL_MASTER_KEY_SOCKET: socketPath,
		SIGLOBAL_MASTER_KEY_MODE: "ephemeral",
		SIGLOBAL_ENCRYPTION_KEY: encryptionKey(),
	};
	delete serverEnv.DISCORD_BOT_TOKEN_1;
	delete serverEnv.DISCORD_BOT_TOKEN_2;
	delete serverEnv.SIGLOBAL_GATEWAY_CREDENTIAL;

	server = spawn(binaryPath, [], {
		cwd: projectDir,
		env: serverEnv,
		stdio: "inherit",
	});
	monitor(server, "SiGlobal server");
	console.info(`Starting SiGlobal at ${baseURL}...`);
	await waitForReady(baseURL, server);
	if (stopping) {
		await shutdown();
		process.exitCode = requestedExitCode;
		return;
	}
	const provisioned = await provisionCredentials(baseURL);
	if (stopping) {
		await shutdown();
		process.exitCode = requestedExitCode;
		return;
	}

	console.info("Starting two Discord bots. In each target server, run /siglobal setup and choose a text channel.");
	const botEnv = { ...process.env };
	delete botEnv.DISCORD_BOT_TOKEN_1;
	delete botEnv.DISCORD_BOT_TOKEN_2;
	delete botEnv.SIGLOBAL_GATEWAY_CREDENTIAL;
	delete botEnv.SIGLOBAL_ENCRYPTION_KEY;
	delete botEnv.SIGLOBAL_MASTER_KEY_MODE;
	delete botEnv.SIGLOBAL_MASTER_KEY_SOCKET;
	for (let index = 0; index < botNames.length; index++) {
		const gateway = provisioned.credentials.gateways[index];
		const childEnv = {
			...botEnv,
			SIGLOBAL_BASE_URL: baseURL,
			SIGLOBAL_BOT_NAME: botNames[index],
			DISCORD_BOT_TOKEN: process.env[botTokens[index]],
		};
		childEnv.SIGLOBAL_GATEWAY_CREDENTIAL = gateway.credential;
		childEnv.SIGLOBAL_REST_TOKEN = provisioned.credentials.api_key;
		if (index === 0) {
			childEnv.SIGLOBAL_GATEWAY_IDS = provisioned.credentials.gateways.map(item => item.id).join(",");
		}
		const child = spawn(process.execPath, [join(exampleDir, "dist", "bot.js")], {
			cwd: exampleDir,
			env: childEnv,
			stdio: "inherit",
		});
		bots.push(child);
		monitor(child, botNames[index]);
	}

	await stopSignal;
	await shutdown();
	process.exitCode = requestedExitCode;
}

process.once("SIGINT", () => requestStop(0));
process.once("SIGTERM", () => requestStop(0));

main().catch(async error => {
	console.error(`Example startup failed: ${error instanceof Error ? error.message : "unknown error"}`);
	requestStop(1);
	await shutdown();
	process.exitCode = requestedExitCode;
});
