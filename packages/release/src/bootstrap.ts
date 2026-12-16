import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { glibcVersion } from "../glibc.tg.ts";
import * as file from "./file.ts";
import * as keys from "./keys.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";
import * as stage from "./stage.ts";
import {
	isDarwin,
	isGnu,
	isMusl,
	os,
	type Stage,
	type Target,
	targets,
} from "./target.ts";
import * as tg from "./tg.ts";

/**
 * The release without a Tangram server. With `--bootstrap`, `tg.ts` gives each build to this module, which compiles with Cargo alone, and runs the same packaging, signing, and smoke test builds as Tangram does from `build.tg.ts` and `sign.tg.ts`, but as shell scripts on the host with the host's programs. It implements only the parts of `tg` and `std` that those two modules use.
 */

/** Whether the release runs without a Tangram server. */
export let enabled = false;

/** The private directory that holds the files of the builds. */
let directory = "";

/** The programs that the builds run from each package that they depend on. */
/** The C libraries that the compilation of a Linux target links statically, which are not part of the system. */
const staticLibraries = ["cap-ng", "seccomp"];

const programs: Record<string, Array<string>> = {
	"apk-tools": ["apk"],
	"rpm-sign": ["rpmkeys", "rpmsign"],
	"util-linux": ["unshare"],
	uidmap: ["newgidmap", "newuidmap"],
	abuild: ["abuild-gzsplit", "abuild-tar"],
	apt: ["apt-ftparchive"],
	createrepo_c: ["createrepo_c"],
	dpkg: ["dpkg-deb"],
	gnupg: ["gpg", "gpg-agent", "gpg-connect-agent"],
	jq: ["jq"],
	openssl: ["openssl"],
	pacman: ["makepkg"],
	rpm: ["rpmbuild"],
};

/** Run a function of the release without a Tangram server. */
export const run = async (f: () => Promise<void>) => {
	// Load the modules of the builds with their packages and files bound to this module, because Bun cannot resolve Tangram's imports.
	Object.assign(globalThis, { tg: tangram });
	Bun.plugin({
		name: "tangram",
		setup: (build) => {
			build.onLoad({ filter: /\/release\/(build|sign)\.tg\.ts$/ }, (module) => {
				const contents = readFileSync(module.path, "utf8").replace(
					/^import (?:\* as )?(\w+) from "([^"]+)" with \{\s*(?:source|type): "([^"]+)",?\s*\};$/gm,
					(_, name: string, specifier: string, attribute: string) => {
						const resolved = path.resolve(path.dirname(module.path), specifier);
						const value = ["directory", "file"].includes(attribute)
							? `tg.path(${JSON.stringify(resolved)}, "${attribute}")`
							: `tg.package("${specifier}")`;
						return `const ${name} = ${value};`;
					},
				);
				return { contents, loader: "ts" };
			});
		},
	});

	// Keep the files of the builds, which include keys, in a private directory.
	await file.withPrivateDirectory(async (private_) => {
		directory = private_;
		enabled = true;
		await f();
	});
};

/** Get the targets that this machine compiles without a cross toolchain: both macOS targets on a Mac, and the targets of the machine's architecture and C library on Linux. */
export const hostTargets = async (): Promise<Array<Target>> => {
	if (os() === "darwin") {
		return targets.filter(isDarwin);
	}
	const output = await process_.text(["rustc", "-vV"]);
	const host = /^host: (\w+)-unknown-(linux-\w+)$/m.exec(output);
	if (host === null) {
		throw new Error("expected rustc to name a Linux host");
	}

	return targets.filter((target) => target.startsWith(`${host[1]}-${host[2]}`));
};

/** Check that the host has the programs that the stages of the targets run, and the static libraries that the compilation of a Linux target links, before any work starts. */
export const check = async (
	stages: Array<Stage>,
	selected: Array<Target>,
	sign: boolean,
) => {
	const required = ["bash"];
	if (stages.includes("compile")) {
		required.push("awk", "bun", "bunx", "cargo", "curl", "tar");
		required.push(
			...(os() === "darwin" ? ["otool"] : ["pkg-config", "readelf"]),
		);
	}
	const packages: Array<string> = [];
	if (stages.includes("package")) {
		required.push(os() === "darwin" ? "gtar" : "tar");
		if (selected.some(isGnu)) {
			required.push("docker");
			packages.push("apt", "createrepo_c", "dpkg", "pacman", "rpm");
			packages.push("util-linux", ...(sign ? ["gnupg", "rpm-sign"] : []));
		}
		if (selected.some(isMusl)) {
			packages.push("abuild", "apk-tools", ...(sign ? ["openssl"] : []));
		}
		if (sign) {
			required.push("cf");
		}
	}
	if (stages.includes("smoke")) {
		packages.push("jq", "uidmap", "util-linux");
	}
	required.push(...packages.flatMap((name) => programs[name]!));
	const missing = [...new Set(required)].filter(
		(program) => !process_.which(program),
	);
	if (missing.length > 0) {
		throw new Error(
			`--bootstrap requires programs that are missing from the path: ${missing.sort().join(", ")}`,
		);
	}
	if (stages.includes("compile") && os() === "linux") {
		for (const name of staticLibraries) {
			const variable = `${libraryVariable(name)}_LIB_PATH`;
			const directory =
				process.env[variable] ??
				(await process_.text([
					"pkg-config",
					"--variable=libdir",
					`lib${name}`,
				]));
			const library = path.join(directory.trim(), `lib${name}.a`);
			if (!(await file.exists(library))) {
				throw new Error(
					`--bootstrap links lib${name} statically, but ${library} does not exist, so install the static library, or set ${variable} to the directory of one`,
				);
			}
		}
	}
};

/** Run an export of a module with an arg on the host, and get the path of its output. */
export const build = async (
	module: string,
	name: string,
	arg: tg.Value,
): Promise<string> => {
	if (module === "./build.tg.ts" && name === "release") {
		return compile(
			arg as { commit: string; target: Target; targetDir: string },
		);
	}
	const exports = (await import(path.join(source.root, module))) as Record<
		string,
		(arg: unknown) => Promise<File | Directory>
	>;
	const input: Record<string, unknown> = {};
	for (const [key, value] of Object.entries(arg as Record<string, tg.Value>)) {
		input[key] =
			value instanceof tg.Artifact ? await fromPath(value.id) : value;
	}

	// Make the Debian package depend on the version of glibc that its executable requires.
	if (name === "deb") {
		const tangram = path.join((input.release as Directory).path, "tangram");
		input.glibcVersion = await requiredGlibc(tangram);
	}
	const output = await exports[name]!(input);

	return output.path;
};

/** Create the directory that the package builds take from a target's staged executable. */
export const release = async (executable: string) => {
	const output = await tangram.directory({ tangram: new File(executable) });

	return output.path;
};

/** Get the newest version of glibc whose symbols an executable requires. */
export const requiredGlibc = async (executable: string) => {
	const output = await process_.text([
		"readelf",
		"--version-info",
		"--wide",
		executable,
	]);
	const versions = [...output.matchAll(/Name: GLIBC_([0-9.]+)/g)]
		.map((match) => match[1]!)
		.sort(Bun.semver.order);
	const version = versions.at(-1);
	if (version === undefined) {
		throw new Error(`expected ${executable} to require glibc`);
	}

	return version;
};

/** Check that the staged executable of a GNU Linux target does not require a newer glibc than the release supports, which depends on the machine that compiled it. */
export const checkGlibc = async (target: Target) => {
	const version = await requiredGlibc(stage.binary(target));
	if (Bun.semver.order(version, glibcVersion) > 0) {
		throw new Error(
			`${target} requires glibc ${version}, but the release supports glibc ${glibcVersion}, so compile it on an older distribution, or pass --no-sign for a local build`,
		);
	}
};

/** Get the prefix of the variables that configure the linking of a C library. */
const libraryVariable = (name: string) =>
	`LIB${name.replace("-", "").toUpperCase()}`;

/** Create the command that compiles a target with Cargo alone. Link the C libraries of a Linux target that are not part of the system statically, as Tangram does. */
const compile = async (arg: {
	commit: string;
	target: Target;
	targetDir: string;
}) => {
	const { buildScript } = await import(
		path.resolve(source.root, "../packages/packages/rust/build_script.tg.ts")
	);
	const { commit, target } = arg;
	const [arch, platform, environment, static_] = target.split("-");
	const triple =
		platform === "darwin"
			? `${arch}-apple-darwin`
			: `${arch}-unknown-linux-${environment}`;
	const lines = [`export TANGRAM_CLI_COMMIT_HASH=${commit}`];
	if (platform === "linux") {
		for (const name of staticLibraries) {
			const variable = libraryVariable(name);
			lines.push(
				`export ${variable}_LIB_PATH="\${${variable}_LIB_PATH:-$(pkg-config --variable=libdir lib${name})}"`,
				`export ${variable}_LINK_TYPE=static`,
			);
		}
	}
	if (environment === "musl") {
		const flag = static_ === undefined ? "-crt-static" : "+crt-static";
		const linker = `CARGO_TARGET_${triple.toUpperCase().replaceAll("-", "_")}_LINKER`;
		lines.push(
			`export RUSTFLAGS="\${RUSTFLAGS:-} -C target-feature=${flag}"`,
			`export ${linker}="$PWD/packages/release/musl/cc.sh"`,
		);
	}
	const packages = [
		"tangram_cli",
		...(platform === "darwin" ? ["tangram_vfs_provider"] : []),
	];
	const { prepare, build, install } = buildScript({
		packages,
		target: triple,
		targetDir: arg.targetDir,
		locked: true,
		network: true,
	});
	const output = await temporaryPath();
	await process_.exec(
		[
			"bash",
			"-euo",
			"pipefail",
			"-c",
			[...lines, prepare, build, install].join("\n"),
		],
		{
			env: { TANGRAM_OUTPUT: output },
		},
	);
	const binary = await unwrap(
		new File(path.join(output, "bin/tangram")),
		triple,
	);
	const release = await temporaryPath();
	await fs.mkdir(release);
	await fs.copyFile(binary.path, path.join(release, "tangram"));
	if (platform === "darwin") {
		const library = "libtangram_vfs_provider.a";
		await fs.copyFile(
			path.join(output, "lib", library),
			path.join(release, library),
		);
	}
	return release;
};

/** Check that an executable requires only libraries that its system has, as `std.unwrap` does. */
const unwrap = async ({ path }: File, host: string) => {
	const darwin = host.endsWith("-darwin");
	const output = await process_.text(
		darwin ? ["otool", "-L", path] : ["readelf", "--dynamic", "--wide", path],
	);
	const libraries = darwin
		? [...output.matchAll(/^\t(\S+) \(/gm)]
		: [...output.matchAll(/\(NEEDED\).*\[(.+)\]/g)];
	const system = darwin
		? /^\/(usr\/lib|System\/Library)\//
		: /^(ld-.*\.so\.\d+|lib(c|dl|gcc_s|m|pthread|resolv|rt|stdc\+\+)\.so(\.\d+)?|libc\.musl-.*\.so\.1)$/;
	const missing = libraries
		.map((match) => match[1]!)
		.filter((name) => !system.test(name));
	if (missing.length > 0) {
		throw new Error(
			`the executable requires libraries that are not part of the system: ${missing.join(", ")}`,
		);
	}

	return new File(path);
};

/** A file on the host. */
class File {
	static expect = (value: unknown) => value as File;

	constructor(readonly path: string) {}

	get bytes() {
		return Bun.file(this.path).bytes();
	}

	get text() {
		return Bun.file(this.path).text();
	}
}

/** A directory on the host. */
class Directory {
	static expect = (value: unknown) => value as Directory;

	constructor(readonly path: string) {}

	get(name: string) {
		return fromPath(path.join(this.path, name));
	}
}

/** A shell script that runs on the host when it is awaited, and whose output is the file or the directory that it creates. */
class Builder {
	#env: Record<string, unknown> = {};
	#name = "build";

	constructor(readonly script: Promise<string>) {}

	cached() {
		return this;
	}

	checksum() {
		return this;
	}

	env(...args: Array<Record<string, unknown>>) {
		Object.assign(this.#env, ...args);
		return this;
	}

	named(name: string) {
		this.#name = name;
		return this;
	}

	network() {
		return this;
	}

	// oxlint-disable-next-line unicorn/no-thenable -- A Tangram build runs when it is awaited.
	then<T, U>(
		resolve?: ((value: File | Directory) => T | PromiseLike<T>) | null,
		reject?: ((reason: unknown) => U | PromiseLike<U>) | null,
	) {
		return this.#run().then(resolve, reject);
	}

	async #run() {
		// Set the output, the source date that std sets, and the variables that the build sets, reading the key of a secret.
		const temporary = await temporaryPath();
		const work = path.join(temporary, "work");
		const output = path.join(temporary, "output");
		await fs.mkdir(work, { recursive: true });
		const env: Record<string, string> = {
			SOURCE_DATE_EPOCH: "946684800",
			TANGRAM_OUTPUT: output,
		};
		for (const [name, value] of Object.entries(this.#env)) {
			if (value instanceof tg.Secret) {
				const key = Object.values(keys.keys).find(
					(key) => key.secret === value.specifier,
				);
				env[name] = await keys.read(key!);
			} else if (typeof value === "string") {
				env[name] = value;
			}
		}

		// Use GNU tar on macOS.
		if (os() === "darwin") {
			const bin = path.join(temporary, "bin");
			await fs.mkdir(bin);
			await fs.symlink(Bun.which("gtar")!, path.join(bin, "tar"));
			env.PATH = `${bin}:${process.env.PATH}`;
		}

		// Run a smoke test as the root of a user namespace that maps the user's subordinate IDs, like a Tangram sandbox, and remove its files there too, because their owners are subordinate IDs.
		const command = ["bash", "-euo", "pipefail", "-c", await this.script];
		if (this.#name.startsWith("test ")) {
			const namespace = ["unshare", "--map-root-user", "--map-auto"];
			const flags = ["--mount", "--pid", "--fork", "--kill-child"];
			try {
				await process_.exec(
					[...namespace, ...flags, "--mount-proc", ...command],
					{ cwd: work, env },
				);
			} finally {
				await process_.run([...namespace, "rm", "-rf", work]);
			}
		} else {
			await process_.exec(command, { cwd: work, env });
		}

		return fromPath(output);
	}
}

/** Create the builder of a shell script from a template. */
const shell = (strings: TemplateStringsArray, ...values: Array<unknown>) =>
	new Builder(render(strings, ...values));

/** Render a template with the paths of its files and directories. */
const render = async (
	strings: TemplateStringsArray,
	...values: Array<unknown>
) => {
	let output = strings[0]!;
	for (const [index, value_] of values.entries()) {
		const value = await value_;
		output +=
			value instanceof File || value instanceof Directory
				? value.path
				: String(value);
		output += strings[index + 1]!;
	}

	return output;
};

/** The parts of the `tg` global that the builds use. */
const tangram = Object.assign(render, {
	Blob: File,
	Directory,
	File,
	Mutation: { suffix: () => undefined },
	assert: (condition: unknown, message?: string) => {
		if (!condition) {
			throw new Error(message ?? "failed assertion");
		}
	},
	build: (builder: Builder) => builder,
	checksum: async (contents: string | Uint8Array, algorithm: string) =>
		`${algorithm}:${createHash(algorithm).update(contents).digest("hex")}`,
	directory: async (
		...args: Array<
			| Directory
			| Promise<Directory>
			| Record<string, File | Directory | PromiseLike<File | Directory>>
		>
	) => {
		const output = await temporaryPath();
		await fs.mkdir(output);
		for (const arg_ of args) {
			const arg = await arg_;
			const entries = arg instanceof Directory ? { ".": arg } : arg;
			for (const [name, entry] of Object.entries(entries)) {
				const destination = path.join(output, name);
				await fs.mkdir(path.dirname(destination), { recursive: true });
				await fs.cp((await entry).path, destination, { recursive: true });
			}
		}

		return new Directory(output);
	},
	download: async (
		url: string,
		checksum: string,
		options?: { mode?: "extract" },
	) => {
		const response = await fetch(url);
		if (!response.ok) {
			throw new Error(`failed to download ${url}: ${response.status}`);
		}
		const bytes = await response.bytes();
		if ((await tangram.checksum(bytes, "sha256")) !== checksum) {
			throw new Error(`the checksum of ${url} does not match`);
		}
		const archive = await tangram.file(bytes);
		if (options?.mode !== "extract") {
			return archive;
		}

		return shell`mkdir ${tangram.output} && tar -xf ${archive} -C ${tangram.output}`;
	},
	file: async (
		contents_: string | Uint8Array | File | PromiseLike<string | File>,
	) => {
		const contents = await contents_;
		if (contents instanceof File) {
			return contents;
		}
		const output = await temporaryPath();
		await Bun.write(output, contents);

		return new File(output);
	},
	output: "$TANGRAM_OUTPUT",
	package: (name: string) =>
		name === "std"
			? { build: shell, sh: () => shell, unwrap }
			: { build: () => ({}) },
	path: (path: string, type: string) =>
		type === "directory" ? new Directory(path) : new File(path),
});

/** Get the file or the directory at a path. */
const fromPath = async (path: string) =>
	(await file.isDirectory(path)) ? new Directory(path) : new File(path);

/** Get an unused path in the directory of the builds. */
const temporaryPath = async () =>
	path.join(await fs.mkdtemp(path.join(directory, "build.")), "output");
