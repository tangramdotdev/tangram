import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as bootstrap from "./bootstrap.ts";
import * as file from "./file.ts";
import * as source from "./source.ts";
import { binaryName, isDarwin, providerName, type Target } from "./target.ts";
import { Artifact } from "./tg.ts";

/** The provenance of a staged target, in release/tangram_<target>.json: the source revision that it was compiled from, the compiled artifact that packaging builds from, which a compilation with `--bootstrap` does not have, and the checksum of every compiled file. */
export type Provenance = {
	artifact?: string | undefined;
	commit: string;
	files: Record<string, string>;
	target: Target;
};

/** A compiled file of a target and its mode. */
export type StagedFile = {
	mode: number;
	name: string;
};

/** The directory that holds the staged targets. */
export const directory = "release";

/** Describe the complete set of compiled files for one release target. */
export const files = (target: Target): Array<StagedFile> => {
	const binary = { mode: 0o755, name: binaryName(target) };
	return isDarwin(target)
		? [binary, { mode: 0o644, name: providerName(target) }]
		: [binary];
};

/** Get the name of a target's provenance record. */
export const metadataName = (target: Target) => `tangram_${target}.json`;

/** Record the source revision, the compiled artifact, and the contents of every compiled file. */
export const record = async (
	directory: string,
	target: Target,
	commit: string,
	artifact: string | undefined,
) => {
	for (const { name } of files(target)) {
		if ((await file.type(path.join(directory, name))) !== "file") {
			throw new Error(`the release target is missing ${name}`);
		}
	}
	const checksums: Record<string, string> = {};
	for (const { name } of files(target)) {
		checksums[name] = await file.sha256File(path.join(directory, name));
	}
	const provenance: Provenance = {
		artifact,
		commit,
		files: checksums,
		target,
	};
	await Bun.write(
		path.join(directory, metadataName(target)),
		JSON.stringify(provenance, null, 2),
	);
};

/** Read a target's provenance record. */
export const read = async (directory: string, target: Target) => {
	const recordPath = path.join(directory, metadataName(target));
	if ((await file.type(recordPath)) !== "file") {
		throw new Error(
			`the release metadata is missing for ${target}; compile the target again`,
		);
	}
	const provenance = JSON.parse(
		await Bun.file(recordPath).text(),
	) as Partial<Provenance>;

	return provenance;
};

/** Reject stale source revisions, changed files, and incomplete pairs of a tangram executable and its VFS provider library. */
export const validate = async (
	directory: string,
	target: Target,
	commit: string,
) => {
	const provenance = await read(directory, target);
	if (provenance.target !== target || provenance.commit !== commit) {
		throw new Error(
			`the staged release for ${target} does not match the current source revision; compile the target again`,
		);
	}
	for (const { name } of files(target)) {
		const stagedPath = path.join(directory, name);
		if ((await file.type(stagedPath)) !== "file") {
			throw new Error(`the release target is missing ${name}`);
		}
		const expected = provenance.files?.[name];
		if (
			expected === undefined ||
			(await file.sha256File(stagedPath)) !== expected
		) {
			throw new Error(
				`the release checksum does not match for ${name}; compile or pull the target again`,
			);
		}
	}
};

/** Get the compiled artifact of a validated target, the directory that its compile built, which packaging builds from, or a directory with its staged executable with `--bootstrap`. */
export const artifact = async (directory: string, target: Target) => {
	if (bootstrap.enabled) {
		const executable = path.resolve(directory, binaryName(target));
		return new Artifact(await bootstrap.release(executable));
	}
	const provenance = await read(directory, target);
	if (
		typeof provenance.artifact !== "string" ||
		!/^dir_[0-9a-z]+$/.test(provenance.artifact)
	) {
		throw new Error(
			`the release metadata has no compiled artifact for ${target}; compile the target again without --bootstrap, or package it with --bootstrap`,
		);
	}
	return new Artifact(provenance.artifact);
};

/** Validate and copy the complete target before replacing any staged file, then install its metadata last. */
export const install = async (
	staging: string,
	target: Target,
	commit: string,
) => {
	await validate(staging, target, commit);
	await fs.mkdir(directory, { recursive: true });
	const names = [...files(target), { mode: 0o644, name: metadataName(target) }];
	for (const { name } of names) {
		const destination = path.join(directory, name);
		if ((await file.type(destination)) === "directory") {
			throw new Error(`the release destination is a directory ${destination}`);
		}
	}
	await file.withTemporaryDirectory(directory, ".stage.", async (temporary) => {
		for (const { mode, name } of names) {
			await file.install(
				path.join(staging, name),
				path.join(temporary, name),
				mode,
			);
		}
		await validate(temporary, target, commit);
		for (const { name } of names) {
			await fs.rename(path.join(temporary, name), path.join(directory, name));
		}
	});
};

/** Check a target's staged files against the source, and get its compiled artifact. */
export const validated = async (target: Target) => {
	const commit = await source.revision();
	await validate(directory, target, commit);
	const output = await artifact(directory, target);

	return output;
};

/** Get the path of a target's staged executable. */
export const binary = (target: Target) =>
	path.join(directory, binaryName(target));
