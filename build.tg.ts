import cloudHypervisor from "cloud-hypervisor" with {
	source: "../packages/packages/cloud-hypervisor.tg.ts",
};
import curl from "curl" with { source: "../packages/packages/curl.tg.ts" };
import foundationdb from "foundationdb" with {
	source: "../packages/packages/foundationdb.tg.ts",
};
import iptables from "iptables" with {
	source: "../packages/packages/iptables.tg.ts",
};
import libfuse from "libfuse" with {
	source: "../packages/packages/libfuse.tg.ts",
};
import nftables from "nftables" with {
	source: "../packages/packages/nftables.tg.ts",
};
import passt from "passt" with { source: "../packages/packages/passt.tg.ts" };
import { cargo } from "rust" with {
	source: "../packages/packages/rust",
};
import squashfsTools from "squashfs-tools" with {
	source: "../packages/packages/squashfs-tools.tg.ts",
};
import * as std from "std" with { source: "../packages/packages/std" };
import utilLinux from "util-linux" with {
	source: "../packages/packages/util-linux.tg.ts",
};
import xz from "xz" with { source: "../packages/packages/xz.tg.ts" };
import zlib from "zlib-ng" with {
	source: "../packages/packages/zlib-ng.tg.ts",
};
import { $ } from "std" with { source: "../packages/packages/std" };

import { glibcVersion } from "./packages/release/glibc.tg.ts";
import imageConfig from "./packages/release/config.json" with { type: "file" };
import entrypoint from "./packages/release/image/entrypoint.sh" with { type: "file" };
import {
	type Arg,
	buildArg,
	hasFeature,
	localSdk,
	workspaceTools,
} from "./scripts/environment.tg.ts";
import { repositoryRoot } from "./scripts/root.tg.ts";
import { workspace } from "./scripts/workspace.tg.ts";

export {
	type Arg,
	development,
	shell,
	type ShellArg,
} from "./scripts/environment.tg.ts";
export {
	type IntegrationArg,
	testIntegration,
} from "./scripts/integration.tg.ts";

/** The path from the root of the repository to the file that holds the id of the target directory that the last warm build kept. */
const warmTargetDirectoryPath = "target/.tangram-target-directory";

export type CliArg = cargo.Features & {
	bootstrap?: boolean;
	debug?: boolean;
	targetDir?: string;
	unwrapped?: boolean;
};

/** Package the CLI. Only a local target or a host toolchain needs the live workspace. */
export const cli = async (...args: tg.Args<CliArg>) => {
	const {
		bootstrap = false,
		debug = false,
		targetDir,
		unwrapped = false,
		...features
	} = await tg.Args.apply<CliArg, tg.ValueOrMaybeMutationMap<CliArg>, CliArg>({
		args,
		map: (arg) => arg,
		reduce: { features: "append" },
	});
	if (debug && !features.disableDefaultFeatures && !features.features?.length)
		features.allFeatures ??= true;
	const host = std.triple.host();
	const darwin = std.triple.os(host) === "darwin";
	const libraries: string[] = [];
	if (hasFeature(features, "foundationdb")) {
		libraries.push(darwin ? "libfdb_c.dylib" : "libfdb_c.so");
	}
	if (bootstrap && !darwin) libraries.push("libcap-ng.so.0", "libseccomp.so.2");
	const options: Arg = {
		...features,
		bootstrap,
		...(targetDir && !bootstrap
			? { passthrough: !unwrapped, sdk: localSdk(host) }
			: {}),
		profile: debug ? "debug" : "release",
		packages: ["tangram_cli"],
		unwrapped: unwrapped && { libraries },
	};
	if (!bootstrap && !targetDir) return self(options);
	const local = {
		source: await repositoryRoot(),
		...std.args.optional("targetDir", targetDir),
		network: true,
		useCargoVendor: false,
	};

	// Use the same toolchain as the all-features check so Cargo can reuse its build script inputs.
	if (debug && features.allFeatures && !bootstrap && !unwrapped) {
		const cert = tg`${std.caCertificates()}/cacert.pem`;
		const output = await cargo.build({
			...options,
			...local,
			bootstrap: true,
			env: await std.env.compose(workspaceTools({ allFeatures: true }), {
				SSL_CERT_FILE: cert,
				CARGO_HTTP_CAINFO: cert,
			}),
			locked: true,
		});
		return wrapCli(options, output);
	}
	return packageCli({ ...(await buildArg(options)), ...local });
};

// Build targets.

export const self = async (...args: tg.Args<Arg>) => {
	const options = await mergeArgs(args);
	return packageCli(await buildArg(options));
};

export default self;

const packageCli = async (options: cargo.Arg) =>
	wrapCli(options, await cargo.build(options));

const wrapCli = async (options: cargo.Arg, output: tg.Directory) => {
	const bin = {
		"bin/tg": tg.symlink("tangram"),
		"bin/tgx": tg.symlink("tangram"),
	};
	if (options.bootstrap || options.unwrapped) return tg.directory(output, bin);

	const host = options.host ?? std.triple.host();
	const build = options.build ?? host;
	const libraries = [xz({ build, host })];
	if (hasFeature(options, "foundationdb"))
		libraries.push(zlib({ build, host }));
	const libraryPaths = libraries.map(async (directory) =>
		(await directory).get("lib").then(tg.Directory.expect),
	);
	const executable = output.get("bin/tangram").then(tg.File.expect);
	return tg.directory(output, bin, {
		"bin/tangram": std.wrap(executable, { host, libraryPaths }),
	});
};

/** Build Tangram in a sandbox from the target directory that the last such build kept, so that Cargo compiles only what changed, and keep the new target directory. Run it with `tg run ./build.tg.ts#warm` from within the repository. The id of the kept directory is in `target/.tangram-target-directory`, and a build starts from an empty target directory when the file is missing or its directory is no longer available. */
export const warm = async (...args: tg.Args<Arg>) => {
	const cwd = await repositoryRoot();
	const path = tg.path.join(cwd, warmTargetDirectoryPath);

	// Read the target directory that the last build kept.
	let warmTargetDir: tg.Directory | undefined;
	if (await tg.host.exists(path)) {
		try {
			const id = tg.encoding.utf8.decode(await tg.host.readFile(path)).trim();
			const directory = tg.Directory.withId(id as tg.Directory.Id);
			await directory.entries;
			warmTargetDir = directory;
		} catch {
			warmTargetDir = undefined;
		}
	}

	// Build from the target directory and keep the new one.
	const output = await self(...args, {
		keepTargetDir: true,
		...std.args.optional("warmTargetDir", warmTargetDir),
	});

	// Write the id of the new target directory.
	const target = await output.get("target").then(tg.Directory.expect);
	await tg.run`mkdir -p "$(dirname "$1")" && printf '%s\n' "$2" > "$1"`
		.executable("sh")
		.args(["--", warmTargetDirectoryPath, target.id])
		.cwd(cwd);

	return output;
};

/** Build a native executable that runs after checkout without a Tangram wrapper or artifact store. */
export const unwrapped = async (...args: tg.Args<Arg>) =>
	self(...args, { unwrapped: { glibcVersion: "2.39" } });

/** Build the static library that the macOS app's FSKit extension links. */
export const vfsProvider = async (
	...args: tg.Args<{ build?: string; host?: string }>
) => {
	const { build, host } = await std.packages.applyArgs<{
		build?: string;
		host?: string;
	}>(...args);
	tg.assert(
		std.triple.os(host) === "darwin",
		"the vfs provider is only available for macOS hosts",
	);

	const output = await cargo.build({
		build,
		host,
		packages: ["tangram_vfs_provider"],
		source: workspace(),
		unwrapped: true,
		useCargoVendor: true,
	});

	return output.get("lib/libtangram_vfs_provider.a").then(tg.File.expect);
};

export const cloud = async (...args: tg.Args<Arg>) => {
	const merged = await mergeArgs(args);
	if (std.triple.os(merged.host) !== "linux") {
		throw new Error(
			"the cloud configuration is only available for Linux hosts",
		);
	}
	const features = [
		"foundationdb",
		"nats",
		"postgres",
		"scylla",
		...(merged.features ?? []),
	];
	return packageCli(await buildArg({ ...merged, features }));
};

const fileFrom = (directory: Promise<tg.Directory>, path: string) =>
	directory.then((directory) => directory.get(path)).then(tg.File.expect);

export type ImageArg = {
	build?: string;
	host?: string;
	release?: tg.Directory;
	source?: tg.Directory;
	wrapped?: boolean;
};

/** Build the server's container image for a Linux host from the directory with the `tangram` executable that the release compiles for the image, as a file that `docker load` reads. With `wrapped`, build tangram with every feature as a wrapped executable instead, so that tangram and its libraries are artifacts in the image's store. */
export const image = async (...args: tg.Args<ImageArg>) => {
	const arg = await tg.Args.apply<
		ImageArg,
		tg.ValueOrMaybeMutationMap<ImageArg>,
		ImageArg
	>({ args, map: (arg) => arg, reduce: {} });
	const machine = std.triple.host();
	const host = arg.host ?? machine;
	const buildMachine = arg.build ?? machine;

	const wrapped = arg.wrapped ?? false;
	if (std.triple.os(host) !== "linux") {
		throw new Error("the container image is only available for Linux hosts");
	}
	if (!wrapped && arg.release === undefined) {
		throw new Error(
			"the container image requires the release directory unless it is wrapped",
		);
	}

	const packageArg = {
		build: buildMachine,
		...(wrapped
			? {}
			: { env: { TANGRAM_LINKER_LIBRARY_PATH_STRATEGY: "isolate" } }),
		host,
	};

	// Collect the programs that the server runs, the entrypoint, and the GNU env that the entrypoint uses to give a command the default actions for SIGINT and SIGQUIT, which the utilities' env cannot do, without the rest of their packages.
	const squashfs = squashfsTools(packageArg);
	const xtables = iptables(packageArg);
	const bin: Record<string, tg.Unresolved<tg.Artifact>> = {
		"cloud-hypervisor": fileFrom(
			cloudHypervisor({ host }),
			"bin/cloud-hypervisor",
		),
		curl: fileFrom(curl(packageArg), "bin/curl"),
		"docker-entrypoint.sh": arg.source
			? arg.source
					.get("packages/release/image/entrypoint.sh")
					.then(tg.File.expect)
			: entrypoint,
		env: fileFrom(std.utils.coreutils.build(packageArg), "bin/env"),
		fusermount3: fileFrom(libfuse(packageArg), "bin/fusermount3"),
		mksquashfs: fileFrom(squashfs, "bin/mksquashfs"),
		nft: fileFrom(nftables(packageArg), "bin/nft"),
		passt: fileFrom(passt(packageArg), "bin/passt"),
		pasta: tg.symlink("passt"),
		unsquashfs: fileFrom(squashfs, "bin/unsquashfs"),
		"xtables-legacy-multi": fileFrom(xtables, "bin/xtables-legacy-multi"),
		"xtables-nft-multi": fileFrom(xtables, "bin/xtables-nft-multi"),
	};

	// Make iptables use the nftables backend, like the distributions that the server otherwise runs on, and keep the legacy backend under its own names.
	for (const name of ["iptables", "ip6tables"]) {
		for (const suffix of ["", "-restore", "-save"]) {
			bin[`${name}${suffix}`] = tg.symlink("xtables-nft-multi");
			bin[`${name}-legacy${suffix}`] = tg.symlink("xtables-legacy-multi");
		}
	}

	// Add tangram, either wrapped, so that it and its libraries are artifacts, or as an unwrapped executable that finds its libraries in the image. The server starts itself again inside each sandbox from the file that holds its code, with the loader and the libraries that it has loaded, so a wrapped tangram's wrapper is a separate file rather than embedded in that file.
	const tangram = wrapped
		? self({
				allFeatures: true,
				build: buildMachine,
				host,
				sdk: { embedWrapper: false },
				...std.args.optional("source", arg.source),
			})
				.then((directory) => directory.get("bin/tangram"))
				.then(tg.File.expect)
		: arg.release!.get("tangram").then(tg.File.expect);
	bin["tangram"] = tangram;
	bin["tg"] = tg.symlink("tangram");
	bin["tgx"] = tg.symlink("tangram");

	// Collect the libraries that the unwrapped executable needs in the image.
	const lib = wrapped
		? undefined
		: await unwrappedLibraries({ build: buildMachine, host });

	// Create the root directory with the same layout as the Linux packages: the packaged configuration, the state directory, the certificate bundle, and the files and directories that the server and its programs expect.
	const stateDirectory = "/var/lib/tangram";
	const configPath = "/etc/tangram/config.json";
	const root = await tg.directory({
		bin,
		"etc/group": tg.file("root:x:0:\n"),
		"etc/passwd": tg.file("root:x:0:0:root:/root:/bin/sh\n"),
		"etc/ssl/certs/ca-certificates.crt": std
			.caCertificates()
			.then((directory) => directory.get("cacert.pem")),
		[configPath.slice(1)]: arg.source
			? arg.source.get("packages/release/config.json").then(tg.File.expect)
			: imageConfig,
		...(lib === undefined ? {} : { lib, lib64: tg.symlink("lib") }),
		root: tg.directory(),
		tmp: tg.directory(),
		[stateDirectory.slice(1)]: tg.directory(),
	});

	// Add a shell and the basic utilities as a layer of their own.
	const utils = await std.bootstrap.utils(host).then(tg.Directory.expect);

	// Run the server by default, start a server on demand for any other command, and keep the state directory in a volume. The entrypoint runs a server command directly, and stops the server that any other command started when the command exits. The CLI reads the packaged configuration, which serves from the state directory, by default. Trim the wrapped image to the libraries its programs need at startup.
	return std.image({
		cmd: ["serve"],
		entrypoint: ["/bin/docker-entrypoint.sh"],
		env: { TANGRAM_START: "true" },
		labels: {
			"org.opencontainers.image.description":
				"Tangram build system and package manager",
			"org.opencontainers.image.source":
				"https://github.com/tangramdotdev/tangram",
			"org.opencontainers.image.title": "Tangram",
			"org.opencontainers.image.url": "https://tangram.dev",
		},
		layers: [utils, root],
		runtime: wrapped,
		system: host,
		volumes: [stateDirectory],
	});
};

/** Collect the C library and loader from the SDK, the FoundationDB client, and the zlib and xz libraries that the unwrapped executable needs in the image. */
const unwrappedLibraries = async (arg: { build: string; host: string }) => {
	const { build: buildMachine, host } = arg;
	const sdk =
		buildMachine === host
			? std.sdk()
			: std.sdk({ host: buildMachine, target: host });
	const { ldso, libDir } = await std.sdk.toolchainComponents({
		env: await std.env.compose(await sdk),
		host: buildMachine,
		target: host,
	});
	tg.assert(ldso, "could not find the loader");
	const fdb = foundationdb({ build: buildMachine, host });
	const lib: Record<string, tg.Unresolved<tg.Artifact>> = {
		[std.triple.arch(host) === "aarch64"
			? "ld-linux-aarch64.so.1"
			: "ld-linux-x86-64.so.2"]: ldso,
		"libfdb_c.so": fileFrom(fdb, "lib/libfdb_c.so"),
		"liblzma.so.5": fileFrom(
			xz({ build: buildMachine, host }),
			"lib/liblzma.so.5",
		),
		"libz.so.1": fileFrom(zlib({ build: buildMachine, host }), "lib/libz.so.1"),
	};
	for (const name of [
		"libc.so.6",
		"libdl.so.2",
		"libgcc_s.so.1",
		"libm.so.6",
		"libpthread.so.0",
		"librt.so.1",
		"libstdc++.so.6",
	]) {
		lib[name] = libDir.get(name).then(tg.File.expect);
	}

	return lib;
};

export type ReleaseArg = {
	targetDir: string;
	commit: string;
	image?: boolean;
	profile?: string;
	target: string;
};

/** Compile a release in its own host target directory and return the files that staging consumes. */
export const release = async (...args: tg.Args<ReleaseArg>) => {
	const arg = await tg.Args.apply<
		ReleaseArg,
		tg.ValueOrMaybeMutationMap<ReleaseArg>,
		ReleaseArg
	>({
		args,
		map: (arg) => arg,
		reduce: { commit: "set", target: "set", targetDir: "set" },
	});
	const build = std.triple.host();
	const match =
		/^(aarch64|x86_64)-(darwin|linux-gnu|linux-musl)(-static)?$/.exec(
			arg.target,
		);
	if (match === null || (match[3] !== undefined && match[2] !== "linux-musl")) {
		throw new Error(`unsupported release target ${arg.target}`);
	}
	const [, arch, platform, static_] = match;
	const target =
		platform === "darwin"
			? `${arch}-apple-darwin`
			: `${arch}-unknown-${platform}`;
	const host =
		std.sdk.canonicalTriple(build) === std.sdk.canonicalTriple(target)
			? build
			: target;
	const darwin = platform === "darwin";
	const image = arg.image ?? false;
	if (image && platform !== "linux-gnu") {
		throw new Error("the container image requires a GNU Linux target");
	}
	const unwrapped: boolean | std.sdk.UnwrappedArg = image
		? { glibcVersion: "2.39", libraries: ["libfdb_c.so"] }
		: platform === "linux-gnu"
			? { glibcVersion }
			: true;

	// Give the image's executable the path of the image's libraries. Link the C runtime of a musl target dynamically, or statically for the static target, because Rust links it statically by default. The static target links as a static position-independent executable, which is what rustc produces for musl with a static C runtime. Link it with the default linker, because mold gives a static executable a program interpreter, which makes it crash at start.
	const flags = image
		? "-C link-arg=-Wl,-rpath,/lib"
		: platform === "linux-musl"
			? static_ === undefined
				? "-C target-feature=-crt-static"
				: "-C target-feature=+crt-static"
			: undefined;
	const env = {
		TANGRAM_CLI_COMMIT_HASH: arg.commit,
		...(flags === undefined
			? {}
			: { RUSTFLAGS: await tg.Mutation.suffix(flags, " ") }),
	};

	// Select the release profile and deployment libraries.
	const options = await buildArg({
		allFeatures: image,
		build,
		env,
		host,
		...std.args.optional("profile", arg.profile),
		...(darwin || static_ !== undefined ? {} : { sdk: localSdk(build) }),
		unwrapped,
	});
	const packages = ["tangram_cli", ...(darwin ? ["tangram_vfs_provider"] : [])];
	const cwd = await repositoryRoot();
	const output = await cargo.build({
		...options,
		source: cwd,
		packages,
		targetDir: arg.targetDir,
	});
	return tg.directory({
		tangram: output.get("bin/tangram").then(tg.File.expect),
		...(darwin
			? {
					"libtangram_vfs_provider.a": output
						.get("lib/libtangram_vfs_provider.a")
						.then(tg.File.expect),
				}
			: {}),
	});
};

// Test targets.

export const test = async () => {
	await assertHelp(self());
};

export const testCloud = async () => {
	await assertHelp(cloud());
};

export const testProxy = async () => {
	await assertHelp(self({ profile: "debug", proxy: true }));
};

const mergeArgs = async (args: tg.Args<Arg>) => {
	const merged = await cargo.arg({ source: workspace() }, ...args);
	tg.Directory.assert(merged.source);
	return { ...merged, source: merged.source };
};

const assertHelp = async (env: tg.Unresolved<std.env.Arg>) => {
	const output = await $`tg --help > ${tg.output}`
		.env(env)
		.then(tg.File.expect)
		.then((f) => f.text);
	tg.assert(output.includes("Usage:"));
};
