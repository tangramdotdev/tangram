import * as fs from "node:fs/promises";
import * as bootstrap from "./bootstrap.ts";
import * as process_ from "./process.ts";

/** An artifact in the Tangram store, a directory or a file, which its path on the host identifies with `--bootstrap`. */
export class Artifact {
	readonly id: string;

	constructor(id: string) {
		if (!bootstrap.enabled && !/^(dir|fil)_[0-9a-z]+$/.test(id)) {
			throw new Error(`expected an artifact, got ${id}`);
		}
		this.id = id;
	}
}

/** A secret in the local Tangram server, with the checksum of its value, which a sandboxed build without network access requires to read it. */
export class Secret {
	readonly checksum: string;
	readonly specifier: string;

	constructor(specifier: string, checksum: string) {
		if (!/^[0-9A-Za-z._-]+(\/[0-9A-Za-z._-]+)+$/.test(specifier)) {
			throw new Error(`expected a secret specifier, got ${specifier}`);
		}
		if (!/^sha256:[0-9a-f]{64}$/.test(checksum)) {
			throw new Error("expected the SHA-256 checksum of a secret's value");
		}
		this.checksum = checksum;
		this.specifier = specifier;
	}
}

/** A value that a build takes as its arg, which is written in Tangram's value syntax: JSON with artifacts and secrets. */
export type Value =
	| Artifact
	| Secret
	| Array<Value>
	| boolean
	| number
	| string
	| undefined
	| { [key: string]: Value };

export type BuildOptions = {
	/** Require a new process instead of a cached one when false, for a build whose output must not be reused, such as a signature. */
	cached?: boolean | undefined;

	/** Retry failed builds. */
	retry?: boolean | undefined;
};

export type RunOptions = {
	/** Variables to set in the command's environment. */
	env?: Record<string, string | undefined> | undefined;

	/** Retry failed builds. */
	retry?: boolean | undefined;
};

/** Build an export of a module with an arg, and get the ID of its output. */
export const build = async (
	module: string,
	name: string,
	arg: Value,
	options: BuildOptions = {},
) => {
	if (bootstrap.enabled) {
		return await bootstrap.build(module, name, arg);
	}
	const output = await process_.text(buildCommand(module, name, arg, options));
	const id = reference(output);

	return id;
};

/** Build an export of a module with an arg, and check its output out at a path. */
export const buildCheckout = async (
	module: string,
	name: string,
	arg: Value,
	path: string,
	options: BuildOptions = {},
) => {
	if (bootstrap.enabled) {
		const output = await bootstrap.build(module, name, arg);
		await fs.cp(output, path, { recursive: true });
		return;
	}
	const command = [
		...buildCommand(module, name, arg, options),
		`--checkout=${path}`,
	];
	await process_.run(command, { stdout: "ignore" });
};

/** Build an export of a module whose output is an artifact, and get the artifact. */
export const buildArtifact = async (
	module: string,
	name: string,
	arg: Value,
	options: BuildOptions = {},
) => {
	const id = await build(module, name, arg, options);
	const artifact = new Artifact(id);

	return artifact;
};

/** Check in a file or directory, and get its artifact. */
export const checkin = async (path: string) => {
	if (bootstrap.enabled) {
		return new Artifact(path);
	}
	const output = await process_.text([
		"tg",
		"checkin",
		"--root",
		"--no-lock",
		path,
	]);
	const artifact = new Artifact(reference(output));

	return artifact;
};

/** Check out an artifact at a path. */
export const checkout = async (artifact: Artifact, path: string) => {
	if (bootstrap.enabled) {
		await fs.cp(artifact.id, path, { recursive: true });
		return;
	}
	await process_.run(["tg", "checkout", artifact.id, "--path", path], {
		stdout: "ignore",
	});
};

/** Run a command on the host, such as the one that a build created, printing its output. */
export const run = async (command: string, options: RunOptions = {}) => {
	await process_.exec(
		bootstrap.enabled
			? ["bash", "-euo", "pipefail", "-c", command]
			: ["tg", "run", ...(options.retry === true ? ["--retry"] : []), command],
		{ env: options.env },
	);
};

/** Write a value in Tangram's value syntax. */
export const serialize = (value: Value): string => {
	if (value instanceof Artifact) {
		return value.id;
	}
	if (value instanceof Secret) {
		return `tg.secret(${JSON.stringify(value.specifier)},${JSON.stringify(value.checksum)})`;
	}
	if (Array.isArray(value)) {
		return `[${value.map(serialize).join(",")}]`;
	}
	if (typeof value === "object") {
		const entries = Object.entries(value)
			.filter(([, value]) => value !== undefined)
			.map(([key, value]) => `${JSON.stringify(key)}:${serialize(value)}`);
		return `{${entries.join(",")}}`;
	}
	if (value === undefined) {
		throw new Error("expected a value");
	}
	return JSON.stringify(value);
};

/** Create the command line of a build. Only the helpers in this module know how to invoke tg. */
const buildCommand = (
	module: string,
	name: string,
	arg: Value,
	options: BuildOptions,
) => [
	"tg",
	"build",
	`${module}#${name}`,
	...(options.cached === false ? ["--cached=false"] : []),
	...(options.retry === true ? ["--retry"] : []),
	...(arg === undefined ? [] : ["--arg-value", serialize(arg)]),
];

/** Get the ID from a printed reference, without its options and tokens. */
const reference = (output: string) => {
	const id = output.trim().split("?")[0]!;
	if (!/^[a-z]{3}_[0-9a-z]+$/.test(id)) {
		throw new Error(`expected an ID, got ${id}`);
	}
	return id;
};
