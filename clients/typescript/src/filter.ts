import type { Attachment, Sticker } from "./types.js";

export const MAX_CONTENT_LENGTH = 4000;
export const MAX_ATTACHMENTS = 10;
export const MAX_EMBEDS = 10;
export const MAX_STICKERS = 3;

const MAX_URL_LENGTH = 2048;
const MAX_ATTACHMENT_BYTES = 512 * 1024 * 1024;
const MAX_DIMENSION = 20000;
const MEDIA_HOSTS = new Set(["cdn.discordapp.com", "media.discordapp.net"]);
const STICKER_FORMATS = new Set([1, 2, 3, 4]);
const SNOWFLAKE = /^[0-9]{1,20}$/;

const SUPPORTED_TYPES = new Set([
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
	"text/plain",
]);

const EXTENSION_TYPES: Record<string, string> = {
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
	".txt": "text/plain",
};

export function isDiscordMediaURL(raw: string | null | undefined): boolean {
	if (!raw || raw.length > MAX_URL_LENGTH) return false;
	let url: URL;
	try {
		url = new URL(raw);
	} catch {
		return false;
	}
	return (
		url.protocol === "https:" &&
		url.username === "" &&
		url.password === "" &&
		url.port === "" &&
		url.hash === "" &&
		url.pathname.length > 1 &&
		MEDIA_HOSTS.has(url.hostname)
	);
}

function mediaType(attachment: Attachment): string {
	const declared = (attachment.content_type ?? "").split(";", 1)[0]!.trim().toLowerCase();
	if (declared) return declared;
	const dot = attachment.filename.lastIndexOf(".");
	return dot < 0 ? "" : (EXTENSION_TYPES[attachment.filename.slice(dot).toLowerCase()] ?? "");
}

export function truncateContent(content: string): string {
	const characters = Array.from(content);
	return characters.length <= MAX_CONTENT_LENGTH ? content : characters.slice(0, MAX_CONTENT_LENGTH).join("");
}

export function filterAttachments(attachments: Attachment[]): Attachment[] {
	const seen = new Set<string>();
	const kept: Attachment[] = [];
	for (const attachment of attachments) {
		if (kept.length >= MAX_ATTACHMENTS) break;
		if (!SNOWFLAKE.test(attachment.id) || seen.has(attachment.id)) continue;
		if (!SUPPORTED_TYPES.has(mediaType(attachment))) continue;
		if (
			!Number.isFinite(attachment.size) ||
			attachment.size < 0 ||
			attachment.size > MAX_ATTACHMENT_BYTES ||
			!isDiscordMediaURL(attachment.url)
		) {
			continue;
		}
		seen.add(attachment.id);
		const validDimensions =
			attachment.width !== null &&
			attachment.height !== null &&
			attachment.width >= 1 &&
			attachment.width <= MAX_DIMENSION &&
			attachment.height >= 1 &&
			attachment.height <= MAX_DIMENSION;
		const filename = attachment.filename.replace(/[/\\]/g, "_").trim();
		const { proxy_url: proxy, ...rest } = attachment;
		kept.push({
			...rest,
			filename: filename || "attachment",
			width: validDimensions ? attachment.width : null,
			height: validDimensions ? attachment.height : null,
			...(proxy && isDiscordMediaURL(proxy) ? { proxy_url: proxy } : {}),
		});
	}
	return kept;
}

export function filterStickers(stickers: Sticker[]): Sticker[] {
	const seen = new Set<string>();
	const kept: Sticker[] = [];
	for (const sticker of stickers) {
		if (kept.length >= MAX_STICKERS) break;
		if (!SNOWFLAKE.test(sticker.id) || seen.has(sticker.id)) continue;
		if (!STICKER_FORMATS.has(sticker.format_type)) continue;
		seen.add(sticker.id);
		const { url, ...rest } = sticker;
		kept.push({ ...rest, ...(isDiscordMediaURL(url) ? { url } : {}) });
	}
	return kept;
}

export function filterEmbeds(embeds: unknown[]): unknown[] {
	return embeds
		.filter(embed => typeof embed === "object" && embed !== null && !Array.isArray(embed))
		.slice(0, MAX_EMBEDS);
}
