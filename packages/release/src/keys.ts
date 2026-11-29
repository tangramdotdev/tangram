import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as process_ from "./process.ts";
import * as source from "./source.ts";

/** The private bucket that holds the release's signing keys. */
export const bucket = "keys-tangram-dev";

/** The directory of the committed public keys. */
export const publicKeys = path.join(source.root, "packages/release/keys");

/** Create a temporary directory for downloaded keys in keys/, which must be a directory that only this user can write, run a function with it, and remove it afterwards. */
export const withSigningDirectory = async <T>(
	f: (directory: string) => Promise<T>,
): Promise<T> => {
	await fs.mkdir("keys", { mode: 0o700 }).catch((error: unknown) => {
		if ((error as { code?: string }).code !== "EEXIST") {
			throw error;
		}
	});
	const info = await fs.lstat("keys");
	if (
		!info.isDirectory() ||
		info.uid !== process.getuid!() ||
		(info.mode & 0o022) !== 0
	) {
		throw new Error("keys/ must be a directory owned and writable only by you");
	}
	const directory = await fs.mkdtemp(path.resolve("keys", ".signing-"));
	try {
		return await f(directory);
	} finally {
		await fs.rm(directory, { force: true, recursive: true });
	}
};

/** Download a key from the bucket into a signing directory, readable only by this user, and get its path. */
export const download = async (directory: string, name: string) => {
	const key = path.join(directory, name);
	const handle = await fs.open(key, "wx", 0o600);
	try {
		await process_.run(
			["cf", "r2", "objects", "get", name, "--bucket-name", bucket],
			{ stdout: handle.fd },
		);
	} finally {
		await handle.close();
	}
	if ((await fs.stat(key)).size === 0) {
		throw new Error(`downloaded key is empty: ${name}`);
	}
	return key;
};

/** Upload a key from a signing directory to the bucket. */
export const upload = async (name: string, key: string) => {
	await process_.exec([
		"cf",
		"r2",
		"objects",
		"put",
		name,
		"--bucket-name",
		bucket,
		"--file",
		key,
	]);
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
