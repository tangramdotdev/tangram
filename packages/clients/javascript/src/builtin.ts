import * as tg from "./index.ts";

export type ArchiveFormat = "tar" | "zip";

export type CompressionFormat = "bz2" | "gz" | "xz" | "zst";

export type DownloadOptions = {
	checksum?: tg.Checksum.Algorithm | null;
	mode?: "raw" | "decompress" | "extract" | null;
};

/** Archive an artifact. */
export let archive = async (
	artifact: tg.Artifact,
	format: ArchiveFormat,
	compression?: tg.CompressionFormat | null,
): Promise<tg.Blob> => {
	await validateArchiveArtifact(artifact);
	let args = [
		"builtin",
		"archive",
		...(compression !== undefined && compression !== null
			? ["--compression", compression]
			: []),
		"--format",
		format,
		"--input",
		artifact,
		"--output",
		tg.output,
	];
	let value = await tg
		.build()
		.host(tg.host.current)
		.executable("tg")
		.args(args)
		.named("archive");
	tg.assert(value instanceof tg.File);
	return await value.contents;
};

let validateArchiveArtifact = async (artifact: tg.Artifact): Promise<void> => {
	if (artifact instanceof tg.Directory) {
		for (let child of Object.values(await artifact.entries)) {
			await validateArchiveArtifact(child);
		}
	} else if (artifact instanceof tg.File) {
		if (Object.keys(await artifact.dependencies).length > 0) {
			throw new Error("cannot archive a file with dependencies");
		}
	} else {
		if ((await artifact.artifact) !== null) {
			throw new Error("cannot archive a symlink with an artifact");
		}
		if ((await artifact.path) === null) {
			throw new Error("cannot archive a symlink without a path");
		}
	}
};

/** Compress a blob. */
export let compress = async (
	blob: tg.Blob,
	format: tg.CompressionFormat,
): Promise<tg.Blob> => {
	let input = await tg.file(blob);
	let args = [
		"builtin",
		"compress",
		"--format",
		format,
		"--input",
		input,
		"--output",
		tg.output,
	];
	let value = await tg
		.build()
		.host(tg.host.current)
		.executable("tg")
		.args(args)
		.named("compress");
	tg.assert(value instanceof tg.File);
	return await value.contents;
};

/** Decompress a blob. */
export let decompress = async (blob: tg.Blob): Promise<tg.Blob> => {
	let input = await tg.file(blob);
	let args = ["builtin", "decompress", "--input", input, "--output", tg.output];
	let value = await tg
		.build()
		.host(tg.host.current)
		.executable("tg")
		.args(args)
		.named("decompress");
	tg.assert(value instanceof tg.File);
	return await value.contents;
};

/** Download an artifact. */
export let download = async (
	url: string,
	checksum?: tg.Checksum | null,
	options?: DownloadOptions | null,
): Promise<tg.Blob | tg.Artifact> => {
	const checksum_ = checksum ?? "sha256:none";
	options = options ?? {};
	options.checksum ??= tg.Checksum.algorithm(checksum_);
	let mode = options.mode ?? "raw";
	let args = [
		"builtin",
		"download",
		...(options.checksum !== undefined && options.checksum !== null
			? ["--checksum", options.checksum]
			: []),
		"--mode",
		mode,
		"--output",
		tg.output,
		url,
	];
	let value = await tg
		.build()
		.host(tg.host.current)
		.executable("tg")
		.args(args)
		.checksum(checksum_)
		.named("download")
		.network(true);
	if (mode === "raw") {
		tg.assert(value instanceof tg.File);
		return await value.contents;
	}
	tg.assert(tg.Artifact.is(value));
	return value;
};

/** Extract an artifact from an archive. */
export let extract = async (blob: tg.Blob): Promise<tg.Artifact> => {
	let input = await tg.file(blob);
	let args = ["builtin", "extract", "--input", input, "--output", tg.output];
	let value = await tg
		.build()
		.host(tg.host.current)
		.executable("tg")
		.args(args)
		.named("extract");
	tg.assert(tg.Artifact.is(value));
	return value;
};
