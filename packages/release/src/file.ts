import { createHash } from "node:crypto";
import * as fsSync from "node:fs";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { withCleanup } from "./interrupt.ts";

/** Get the SHA-256 checksum of bytes or a string, in hexadecimal. */
export const sha256 = (data: string | Uint8Array, algorithm = "sha256") =>
	createHash(algorithm).update(data).digest("hex");

/** Get the SHA-256 checksum of a file's contents, in hexadecimal. */
export const sha256File = async (file: string, algorithm = "sha256") => {
	const hash = createHash(algorithm);
	for await (const chunk of Bun.file(file).stream()) {
		hash.update(chunk);
	}
	return hash.digest("hex");
};

/** Get the type of the file system object at a path without following a symlink, or undefined if there is none. */
export const type = async (file: string) => {
	const stat = await fs.lstat(file).catch(() => undefined);
	if (stat === undefined) {
		return undefined;
	}
	return stat.isDirectory()
		? "directory"
		: stat.isFile()
			? "file"
			: stat.isSymbolicLink()
				? "symlink"
				: "other";
};

/** Check whether a path is a file, following a symlink. */
export const isFile = async (file: string) =>
	(await fs.stat(file).catch(() => undefined))?.isFile() ?? false;

/** Check whether a path is a directory, following a symlink. */
export const isDirectory = async (file: string) =>
	(await fs.stat(file).catch(() => undefined))?.isDirectory() ?? false;

/** Check whether a path exists. */
export const exists = async (file: string) => (await type(file)) !== undefined;

/** Check whether a path is an executable file. */
export const isExecutable = async (file: string) =>
	(await isFile(file)) &&
	(await fs.access(file, fs.constants.X_OK).then(
		() => true,
		() => false,
	));

/** Copy a file to a destination with a mode, like install(1). */
export const install = async (
	source: string,
	destination: string,
	mode: number,
) => {
	await fs.rm(destination, { force: true });
	await fs.copyFile(source, destination);
	await fs.chmod(destination, mode);
};

/** Move a file to its place in the release, replacing a file but not a directory. */
export const place = async (source: string, destination: string) => {
	if ((await type(destination)) === "directory") {
		throw new Error(`the release destination is a directory ${destination}`);
	}
	await fs.rename(source, destination);
};

/** Write a file by writing a temporary file beside it and renaming it into place. */
export const atomicWrite = async (file: string, data: string | Uint8Array) => {
	const temporary = path.join(
		path.dirname(file),
		`.${path.basename(file)}.${crypto.randomUUID()}`,
	);
	try {
		await Bun.write(temporary, data);
		await fs.rename(temporary, file);
	} finally {
		await fs.rm(temporary, { force: true });
	}
};

/** Create a temporary directory in a parent directory with a prefix, run a function with it, and remove it afterwards, also when SIGINT or SIGTERM interrupts the release. */
export const withTemporaryDirectory = async <T>(
	parent: string,
	prefix: string,
	f: (directory: string) => Promise<T>,
): Promise<T> => {
	await fs.mkdir(parent, { recursive: true });
	const directory = await fs.mkdtemp(path.join(parent, prefix));
	const cleanup = () => {
		Bun.spawnSync(["chmod", "-R", "u+w", directory]);
		fsSync.rmSync(directory, { force: true, recursive: true });
	};
	try {
		return await withCleanup(cleanup, async () => await f(directory));
	} finally {
		await remove(directory);
	}
};

/** Create a temporary directory that only this user can read in the system's temporary directory, for files that hold keys, run a function with it, and remove it afterwards, also when SIGINT or SIGTERM interrupts the release. */
export const withPrivateDirectory = async <T>(
	f: (directory: string) => Promise<T>,
): Promise<T> => {
	const directory = await fs.realpath(
		await fs.mkdtemp(path.join(os.tmpdir(), "tangram-keys-")),
	);
	const cleanup = () => {
		fsSync.rmSync(directory, { force: true, recursive: true });
	};
	try {
		return await withCleanup(cleanup, async () => {
			await fs.chmod(directory, 0o700);
			return await f(directory);
		});
	} finally {
		await remove(directory);
	}
};

/** Write a new file that only this user can read and write. */
export const writePrivate = async (file: string, data: string | Uint8Array) => {
	const handle = await fs.open(file, "wx", 0o600);
	try {
		await handle.writeFile(data);
	} finally {
		await handle.close();
	}
};

/** Remove a file or a directory tree, including the read-only directories of a checkout. */
export const remove = async (file: string) => {
	if ((await type(file)) === "directory") {
		await makeWritable(file);
	}
	await fs.rm(file, { force: true, recursive: true });
};

/** Write a value as JSON with sorted keys and two-space indentation, and a trailing newline. */
export const sortedJson = (value: unknown) =>
	`${JSON.stringify(sortKeys(value), null, 2)}\n`;

/** Sort the keys of every object in a value, so that equal values have equal JSON. */
export const sortKeys = (value: unknown): unknown => {
	if (Array.isArray(value)) {
		return value.map(sortKeys);
	}
	if (value !== null && typeof value === "object") {
		return Object.fromEntries(
			Object.entries(value)
				.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
				.map(([key, value]) => [key, sortKeys(value)]),
		);
	}
	return value;
};

/** Check whether two JSON values are equal. */
export const jsonEqual = (a: unknown, b: unknown) =>
	JSON.stringify(sortKeys(a)) === JSON.stringify(sortKeys(b));

const makeWritable = async (directory: string) => {
	await fs.chmod(directory, 0o700).catch(() => {});
	const entries = await fs.readdir(directory, { withFileTypes: true });
	for (const entry of entries) {
		if (entry.isDirectory()) {
			await makeWritable(path.join(directory, entry.name));
		}
	}
};
