import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as file from "./file.ts";
import * as keys from "./keys.ts";
import * as source from "./source.ts";
import * as stage from "./stage.ts";
import {
	apkName,
	gnuArchitectures,
	muslArchitectures,
	rpmName,
	type Target,
} from "./target.ts";
import { info } from "./task.ts";
import * as tg from "./tg.ts";

/** A signing build: the export of the signing module, the files of a repository in release/ that it takes, how to give them to the build, which is as a checked in directory of the files or, for a build that takes one file, as the checked in file, and the key that it reads from its secret. */
type Signing = {
	arg: (artifact: tg.Artifact) => Record<string, tg.Value>;
	files: Array<string>;
	input: "directory" | "file";
	key: keys.Key;
	name: string;
	root: string;
};

/** Sign the rpm and apk packages of the targets in release/ in sandboxed builds, which the repository metadata then covers. */
export const signPackages = async (version: string, targets: Array<Target>) => {
	const gnu = gnuArchitectures(targets);
	const musl = muslArchitectures(targets);
	await sign("packages", [
		{
			arg: (packages) => ({ packages }),
			files: gnu.map((architecture) => rpmName(version, architecture)),
			input: "directory",
			key: keys.keys.rpm,
			name: "rpmPackages",
			root: "rpm",
		},
		{
			arg: (packages) => ({ packages }),
			files: musl.map((architecture) => `${architecture}/${apkName(version)}`),
			input: "directory",
			key: keys.keys.apk,
			name: "apkPackages",
			root: "apk",
		},
	]);
};

/** Sign the repository metadata in release/ that was generated over the signed packages of the targets in sandboxed builds: the apt Release file, the rpm repomd.xml, and the APKINDEX of each architecture. Date the apt Release file and revise the rpm repomd.xml at the publication time, which this captures once, because the metadata builds date them at the reproducible source date. */
export const signRepositories = async (
	_version: string,
	targets: Array<Target>,
) => {
	const gnu = gnuArchitectures(targets);
	const musl = muslArchitectures(targets);
	const time = Math.floor(Date.now() / 1000);
	await sign("repositories", [
		{
			arg: (release) => ({ release, time }),
			files: gnu.length > 0 ? ["Release"] : [],
			input: "file",
			key: keys.keys.apt,
			name: "apt",
			root: "apt",
		},
		{
			arg: (repomd) => ({ repomd, time }),
			files: gnu.length > 0 ? ["repodata/repomd.xml"] : [],
			input: "file",
			key: keys.keys.rpm,
			name: "rpmMetadata",
			root: "rpm",
		},
		{
			arg: (indexes) => ({ indexes }),
			files: musl.map((architecture) => `${architecture}/APKINDEX.tar.gz`),
			input: "directory",
			key: keys.keys.apk,
			name: "apkIndex",
			root: "apk",
		},
	]);
};

/** Run each signing build over copies of its files, and then place every output in release/, the packages before the signatures and the public keys. A signing build is never cached, because a signature embeds the time that it was made. */
const sign = async (action: string, signings: Array<Signing>) => {
	const selected = signings.filter((signing) => signing.files.length > 0);
	if (selected.length === 0) {
		return;
	}
	await file.withTemporaryDirectory(
		stage.directory,
		".signing.",
		async (temporary) => {
			// Run each signing build over a checked in copy of its files.
			const outputs: Array<{ directory: string; root: string }> = [];
			for (const [index, signing] of selected.entries()) {
				const input = path.join(temporary, `${index}`, "input");
				for (const relative of signing.files) {
					const destination = path.join(input, relative);
					await fs.mkdir(path.dirname(destination), { recursive: true });
					await fs.copyFile(
						path.join(stage.directory, signing.root, relative),
						destination,
					);
				}
				info(`Signing the ${signing.root} ${action}.`);
				const artifact = await tg.checkin(
					signing.input === "file"
						? path.join(input, signing.files[0]!)
						: input,
				);
				const secret = await keys.secret(signing.key);
				const output = path.join(temporary, `${index}`, "output");
				await tg.buildCheckout(
					source.signing,
					signing.name,
					{ ...signing.arg(artifact), key: secret },
					output,
					{ cached: false },
				);
				outputs.push({ directory: output, root: signing.root });
			}

			// Place the packages before the signatures and the public keys.
			const placements: Array<{ destination: string; source: string }> = [];
			for (const { directory, root } of outputs) {
				for (const output of await walk(directory)) {
					const destination = path.join(
						stage.directory,
						root,
						path.relative(directory, output),
					);
					placements.push({ destination, source: output });
				}
			}
			placements.sort(
				(a, b) =>
					Number(!isPackage(a.destination)) - Number(!isPackage(b.destination)),
			);
			for (const { destination, source } of placements) {
				await fs.mkdir(path.dirname(destination), { recursive: true });
				await file.install(source, `${destination}.signed`, 0o644);
				await fs.rename(`${destination}.signed`, destination);
			}
		},
	);
};

const isPackage = (name: string) =>
	[".deb", ".rpm", ".apk"].includes(path.extname(name));

/** List the files in a directory tree. */
const walk = async (directory: string): Promise<Array<string>> => {
	const entries = await fs.readdir(directory, {
		recursive: true,
		withFileTypes: true,
	});
	return entries
		.filter((entry) => entry.isFile())
		.map((entry) => path.join(entry.parentPath, entry.name));
};
