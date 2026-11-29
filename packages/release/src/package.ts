import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as codesign from "./codesign.ts";
import * as file from "./file.ts";
import * as source from "./source.ts";
import * as stage from "./stage.ts";
import {
	apkName,
	architecture,
	debName,
	gnuArchitectures,
	isDarwin,
	isGnu,
	muslArchitectures,
	rpmName,
	type Target,
	tarballName,
} from "./target.ts";
import { info } from "./task.ts";
import * as tg from "./tg.ts";

export type Options = {
	retry: boolean;
};

/** Check a target's staged files against the source, and archive its binary with the tg symlink and the tgx wrapper in a sandboxed build at release/tangram_<target>.tar.gz. Sign and notarize a copy of a macOS binary first when signing, and archive the signed copy. */
export const tarball = async (
	target: Target,
	options: Options & { sign: boolean },
) => {
	const compiled = await stage.validated(target);
	const binary = stage.binary(target);
	if (!(await file.isExecutable(binary))) {
		throw new Error(`expected a staged executable at ${binary}`);
	}
	const destination = path.join(stage.directory, tarballName(target));
	await file.withTemporaryDirectory(
		stage.directory,
		".package.",
		async (temporary) => {
			// Sign a copy outside the sandbox so that packaging preserves the compiled files and their provenance, and archive the copy.
			let release = compiled;
			if (isDarwin(target) && options.sign) {
				const copy = path.join(temporary, path.basename(binary));
				await file.install(binary, copy, 0o755);
				await codesign.sign(path.resolve(temporary), [target]);
				const signed = path.join(temporary, "signed");
				await fs.mkdir(signed);
				await fs.rename(copy, path.join(signed, "tangram"));
				release = await tg.checkin(signed);
			}
			const arg = { release, sourceDateEpoch: await source.sourceDateEpoch() };
			await buildFile("tarball", arg, destination, options);
		},
	);
	info(`packaged ${destination}`);
};

/** Build the Debian package of a GNU Linux target in a sandboxed build, and place it in release/apt/. */
export const deb = (target: Target, version: string, options: Options) =>
	buildPackage("deb", target, version, "release/apt", options);

/** Build the unsigned RPM package of a GNU Linux target in a sandboxed build, and place it in release/rpm/. */
export const rpm = (target: Target, version: string, options: Options) =>
	buildPackage("rpm", target, version, "release/rpm", options);

/** Build the unsigned Alpine package of a musl Linux target in a sandboxed build, and place it in release/apk/<architecture>/. */
export const apk = (target: Target, version: string, options: Options) =>
	buildPackage(
		"apk",
		target,
		version,
		path.join("release/apk", architecture(target)),
		options,
	);

/** Prepare the AUR source package for the packaged GNU Linux tarballs in a sandboxed build, and place it in release/aur/. */
export const aur = async (
	version: string,
	targets: Array<Target>,
	options: Options,
) => {
	if (targets.length === 0 || targets.some((target) => !isGnu(target))) {
		throw new Error("expected GNU Linux targets for the AUR package");
	}
	const archives: Record<string, string> = {};
	for (const target of targets) {
		archives[architecture(target)] = await file.sha256File(
			path.join(stage.directory, tarballName(target)),
		);
	}
	await buildDirectory("aur", { archives, version }, "release/aur", options);
	info("prepared release/aur");
};

/** Generate the unsigned repository metadata over the packages of the targets in release/ in a sandboxed build: the apt Packages and Release files, the rpm repodata, and the APKINDEX of each architecture. Run it after signing the packages, because the rpm and apk metadata cover the signed packages. */
export const repository = async (
	version: string,
	targets: Array<Target>,
	options: Options,
) => {
	// Collect the packages of each repository.
	const gnu = gnuArchitectures(targets);
	const musl = muslArchitectures(targets);
	const repositories = [
		{
			files: gnu.map((architecture) => `apt/${debName(version, architecture)}`),
			name: "apt",
		},
		{
			files: gnu.map((architecture) => `rpm/${rpmName(version, architecture)}`),
			name: "rpm",
		},
		{
			files: musl.map(
				(architecture) => `apk/${architecture}/${apkName(version)}`,
			),
			name: "apk",
		},
	].filter((repository) => repository.files.length > 0);
	if (repositories.length === 0) {
		return;
	}

	// Check in a copy of each repository's packages, so that the metadata covers exactly these files.
	await file.withTemporaryDirectory(
		stage.directory,
		".repository.",
		async (temporary) => {
			const artifacts: Record<string, tg.Artifact> = {};
			for (const repository of repositories) {
				for (const name of repository.files) {
					const packagePath = path.join(stage.directory, name);
					if ((await file.type(packagePath)) !== "file") {
						throw new Error(`expected a package at ${packagePath}`);
					}
					const destination = path.join(temporary, "packages", name);
					await fs.mkdir(path.dirname(destination), { recursive: true });
					await fs.copyFile(packagePath, destination);
				}
				artifacts[repository.name] = await tg.checkin(
					path.resolve(temporary, "packages", repository.name),
				);
			}

			// Build the metadata, and place it beside the packages, replacing the rpm repodata as a whole and removing an earlier signature of the apt release file.
			const output = path.join(temporary, "output");
			const arg = {
				...artifacts,
				sourceDateEpoch: await source.sourceDateEpoch(),
			};
			await tg.buildCheckout(source.builds, "repository", arg, output, options);
			if (await file.isDirectory(path.join(output, "apt"))) {
				for (const name of ["Packages", "Packages.gz", "Release"]) {
					await file.place(
						path.join(output, "apt", name),
						path.join("release/apt", name),
					);
				}
				await fs.rm("release/apt/InRelease", { force: true });
			}
			if (await file.isDirectory(path.join(output, "rpm"))) {
				if (await file.exists("release/rpm/repodata")) {
					await fs.rename(
						"release/rpm/repodata",
						path.join(temporary, "previous-repodata"),
					);
				}
				await fs.rename(
					path.join(output, "rpm", "repodata"),
					"release/rpm/repodata",
				);
			}
			for (const architecture of musl) {
				await file.place(
					path.join(output, "apk", architecture, "APKINDEX.tar.gz"),
					path.join("release/apk", architecture, "APKINDEX.tar.gz"),
				);
			}
		},
	);
	const names = repositories.map((repository) => repository.name).join(", ");
	info(`generated the ${names} repository metadata`);
};

/** Build a target's package in a sandboxed build from its compiled artifact, and place each file of the output in the destination directory. */
const buildPackage = async (
	name: string,
	target: Target,
	version: string,
	destination: string,
	options: Options,
) => {
	const release = await stage.validated(target);
	const arg = {
		release,
		sourceDateEpoch: await source.sourceDateEpoch(),
		target,
		version,
	};
	await buildDirectory(name, arg, destination, options);
};

/** Build a file with an export of the packaging builds, and place it at the destination. */
const buildFile = async (
	name: string,
	arg: tg.Value,
	destination: string,
	options: Options,
) => {
	await file.withTemporaryDirectory(
		stage.directory,
		".build.",
		async (temporary) => {
			const output = path.join(temporary, "output");
			await tg.buildCheckout(source.builds, name, arg, output, options);
			await file.place(output, destination);
		},
	);
};

/** Build a directory with an export of the packaging builds, and place each of its files in the destination directory. */
const buildDirectory = async (
	name: string,
	arg: tg.Value,
	destination: string,
	options: Options,
) => {
	await file.withTemporaryDirectory(
		stage.directory,
		".build.",
		async (temporary) => {
			const output = path.join(temporary, "output");
			await tg.buildCheckout(source.builds, name, arg, output, options);
			await fs.mkdir(destination, { recursive: true });
			for (const entry of await fs.readdir(output)) {
				const placed = path.join(destination, entry);
				await file.place(path.join(output, entry), placed);
				info(`packaged ${placed}`);
			}
		},
	);
};
