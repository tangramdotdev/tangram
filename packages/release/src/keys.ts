import { createHash } from "node:crypto";
import * as path from "node:path";
import * as bootstrap from "./bootstrap.ts";
import * as file from "./file.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";
import { info, warn } from "./task.ts";
import * as tg from "./tg.ts";

/** The private bucket that holds the release's signing keys. Only this module reads or writes it. */
export const bucket = "keys-tangram-dev";

/** The group of the local Tangram secrets that hold the release's signing keys. */
export const group = "release";

/** The directory of the committed public keys. */
export const publicKeys = path.join(source.root, "packages/release/keys");

/** A signing key: its object in the bucket, its local Tangram secret, and how the secret encodes the object, which is the object's text or, for a binary object, its base64 encoding. */
export type Key = {
	encoding: "base64" | "text";
	object: string;
	secret: string;
};

/** The release's signing keys. */
export const keys = {
	/** The apk signing key, a PKCS#8 PEM RSA private key. */
	apk: { encoding: "text", object: "apk.rsa", secret: `${group}/apk` },

	/** The App Store Connect API key that notarizes the macOS release, a PKCS#8 PEM EC private key. */
	appStoreConnectKey: {
		encoding: "text",
		object: "app-store-connect.p8",
		secret: `${group}/app-store-connect-key`,
	},

	/** The IDs of the App Store Connect API key, as JSON with its `keyId` and its `issuerId`. */
	appStoreConnectKeyIds: {
		encoding: "text",
		object: "app-store-connect.json",
		secret: `${group}/app-store-connect-key-ids`,
	},

	/** The apt signing key, an unprotected armored OpenPGP secret key. */
	apt: { encoding: "text", object: "apt.asc", secret: `${group}/apt` },

	/** The Developer ID Application certificate and its private key, a PKCS#12 file with an empty password. */
	developerId: {
		encoding: "base64",
		object: "developer-id.p12",
		secret: `${group}/developer-id`,
	},

	/** The rpm signing key, an unprotected armored OpenPGP secret key. */
	rpm: { encoding: "text", object: "rpm.asc", secret: `${group}/rpm` },

	/** The Sparkle signing key, the base64 encoding of its 32-byte Ed25519 seed. */
	sparkle: {
		encoding: "text",
		object: "sparkle.key",
		secret: `${group}/sparkle`,
	},
} as const satisfies Record<string, Key>;

/** Download every signing key from the bucket with the authenticated cf CLI into memory, and create or update its local Tangram secret. Skip the keys that the bucket does not hold. */
export const sync = async () => {
	const missing: Array<string> = [];
	for (const key of Object.values(keys)) {
		if (!(await list(key.object)).includes(key.object)) {
			missing.push(key.object);
			continue;
		}
		const bytes = await download(key.object);
		await put(key, encode(key, bytes));
		info(`stored ${key.object} in the secret ${key.secret}`);
	}
	if (missing.length > 0) {
		warn(
			`the key bucket does not hold ${missing.join(", ")}, so their secrets are unchanged`,
		);
	}
};

/** Download an object from the bucket into memory. */
export const download = async (object: string) => {
	const output = await process_.run(
		["cf", "r2", "objects", "get", object, "--bucket-name", bucket],
		{ stderr: "capture", stdout: "capture" },
	);
	if (output.bytes.length === 0) {
		throw new Error(`the key bucket's ${object} is empty`);
	}

	return output.bytes;
};

/** Upload a key's object to the bucket from a temporary file that only this user can read. */
export const upload = async (key: Key, bytes: Uint8Array) => {
	await file.withPrivateDirectory(async (directory) => {
		const object = path.join(directory, key.object);
		await file.writePrivate(object, bytes);
		await process_.exec([
			"cf",
			"r2",
			"objects",
			"put",
			key.object,
			"--bucket-name",
			bucket,
			"--file",
			object,
		]);
	});
};

/** List the names of the objects in the bucket with a prefix. */
export const list = async (prefix: string) => {
	const output = await process_.text([
		"cf",
		"r2",
		"objects",
		"list",
		"--bucket-name",
		bucket,
		"--prefix",
		prefix,
	]);
	const entries = JSON.parse(output) as Array<{ key: string }>;

	return entries.map((entry) => entry.key);
};

/** Create or update a key's local Tangram secret with a value. */
export const put = async (key: Key, value: string) => {
	const existing = await process_.run(
		["tg", "secret", "get", "--local", key.secret],
		{ check: false, stderr: "capture", stdout: "ignore" },
	);
	const command =
		existing.exitCode === 0
			? ["tg", "secret", "write", "--local", key.secret]
			: ["tg", "secret", "create", "--local", "--create-ancestors", key.secret];
	await process_.run(command, {
		stderr: "capture",
		stdin: value,
		stdout: "ignore",
	});
};

/** Read the value of a key's local Tangram secret, or download it from the bucket with `--bootstrap`. */
export const read = async (key: Key) => {
	if (bootstrap.enabled) {
		return encode(key, await download(key.object));
	}
	const output = await process_
		.run(["tg", "secret", "read", "--local", key.secret], {
			stderr: "capture",
			stdout: "capture",
		})
		.catch((error: unknown) => {
			throw new Error(
				`failed to read the secret ${key.secret}, so run \`tg run ./packages/release#keys\``,
				{ cause: error },
			);
		});

	return output.stdout;
};

/** Read the bytes of a key, decoding a base64 secret and restoring the trailing line ending of a text secret. */
export const bytes = async (key: Key) => {
	const value = await read(key);
	if (value.length === 0) {
		throw new Error(`the secret ${key.secret} is empty`);
	}
	const output =
		key.encoding === "base64"
			? Buffer.from(value, "base64")
			: Buffer.from(`${value}\n`, "utf8");

	return output;
};

/** Get a key's local Tangram secret with the checksum of its current value, which a sandboxed build requires to read it. */
export const secret = async (key: Key) => {
	const value = await read(key);
	const checksum = `sha256:${createHash("sha256").update(value, "utf8").digest("hex")}`;
	const output = new tg.Secret(key.secret, checksum);

	return output;
};

/** Encode an object's bytes as its secret's value. A secret's value is UTF-8 text without a trailing line ending, so a text object loses one trailing line ending, which its readers restore. */
export const encode = (key: Key, bytes: Uint8Array) => {
	if (key.encoding === "base64") {
		return Buffer.from(bytes).toString("base64");
	}
	let value: string;
	try {
		value = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
	} catch {
		throw new Error(`the key bucket's ${key.object} is not UTF-8 text`);
	}
	value = value.replace(/\r?\n$/, "");
	if (value.length === 0) {
		throw new Error(`the key bucket's ${key.object} is empty`);
	}

	return value;
};
