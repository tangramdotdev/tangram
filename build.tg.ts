import nextest from "cargo-nextest" with {
	source: "../packages/packages/cargo-nextest.tg.ts",
};
import fd from "fd" with { source: "../packages/packages/fd.tg.ts" };
import pkgconf from "pkgconf" with {
	source: "../packages/packages/pkgconf.tg.ts",
};
import uv from "uv" with { source: "../packages/packages/uv" };
import bubblewrap from "bubblewrap" with {
	source: "../packages/packages/bubblewrap.tg.ts",
};
import bun from "bun" with { source: "../packages/packages/bun.tg.ts" };
import cloudHypervisor from "cloud-hypervisor" with {
	source: "../packages/packages/cloud-hypervisor.tg.ts",
};
import curl from "curl" with { source: "../packages/packages/curl.tg.ts" };
import dash from "dash" with { source: "../packages/packages/dash.tg.ts" };
import delta from "delta" with { source: "../packages/packages/delta.tg.ts" };
import foundationdb from "foundationdb" with {
	source: "../packages/packages/foundationdb.tg.ts",
};
import iptables from "iptables" with {
	source: "../packages/packages/iptables.tg.ts",
};
import libcapNg from "libcap-ng" with {
	source: "../packages/packages/libcap-ng.tg.ts",
};
import libfuse from "libfuse" with {
	source: "../packages/packages/libfuse.tg.ts",
};
import libseccomp from "libseccomp" with {
	source: "../packages/packages/libseccomp.tg.ts",
};
import { libclang, llvmMajorVersion } from "llvm" with {
	source: "../packages/packages/llvm",
};
import nftables from "nftables" with {
	source: "../packages/packages/nftables.tg.ts",
};
import nodejs from "nodejs" with {
	source: "../packages/packages/nodejs.tg.ts",
};
import nushell from "nushell" with {
	source: "../packages/packages/nushell.tg.ts",
};
import passt from "passt" with { source: "../packages/packages/passt.tg.ts" };
import procps from "procps" with {
	source: "../packages/packages/procps.tg.ts",
};
import python from "python" with { source: "../packages/packages/python" };
import rust, { cargo, rustTriple, type ToolchainArg } from "rust" with {
	source: "../packages/packages/rust",
};
import sqlite from "sqlite" with {
	source: "../packages/packages/sqlite.tg.ts",
};
import squashfsTools from "squashfs-tools" with {
	source: "../packages/packages/squashfs-tools.tg.ts",
};
import utilLinux from "util-linux" with {
	source: "../packages/packages/util-linux.tg.ts",
};
import xz from "xz" with { source: "../packages/packages/xz.tg.ts" };
import zlib from "zlib-ng" with {
	source: "../packages/packages/zlib-ng.tg.ts",
};
import * as std from "std" with { source: "../packages/packages/std" };
import { $ } from "std" with { source: "../packages/packages/std" };

import source from "." with { type: "directory" };
import { glibcVersion } from "./packages/release/glibc.tg.ts";
import { repositoryRoot } from "./scripts/root.tg.ts";

/** The path from the root of the repository to the file that holds the id of the target directory that the last warm build kept. */
const warmTargetDirectoryPath = "target/.tangram-target-directory";

export type Arg = cargo.Arg & { source?: tg.Directory };

/** Check the CLI features that require native libraries. Cargo resolves the feature graph. */
const hasFeature = (arg: cargo.Features, name: string) =>
	arg.allFeatures ||
	arg.features?.some(
		(feature) => feature === name || feature === `tangram_cli/${name}`,
	);

const localSdk = (host: string): std.sdk.Arg =>
	std.triple.os(host) === "linux" ? { linker: "mold" } : {};

export type ShellArg = ToolchainArg;

/** Provide the tools for every feature, independently of the CLI being built. */
export const development = async (...args: tg.Args<ShellArg>) => {
	const arg = await tg.Args.apply<
		ShellArg,
		tg.ValueOrMaybeMutationMap<ShellArg>,
		ShellArg
	>({
		args,
		map: (arg) => arg,
		reduce: { sdk: std.sdk.mergeArg, targets: "append" },
	});
	const host = arg.host ?? std.triple.host();
	const sdk = arg.sdk ?? localSdk(host);
	const { env } = await buildArg({ ...arg, allFeatures: true, sdk });
	return std.env.arg(
		std.sdk(std.sdk.argObject(sdk) ?? {}, { host, target: host }),
		arg.target && rustTriple(arg.target) !== rustTriple(host)
			? std.sdk(std.sdk.argObject(sdk) ?? {}, { host, target: arg.target })
			: null,
		rust({ ...arg, sdk }),
		env ?? null,
		nodejs({ host }),
		python({ host }),
		uv({ host }),
		nushell({ host }),
		nextest({ host }),
		fd({ host }),
		pkgconf({ host }),
		sqlite({ host }),
		{ TGRUSTC_PASSTHROUGH: arg.unwrapped ? "0" : "1" },
	);
};

export const shell = (...args: tg.Args<ShellArg>) =>
	std.shell(development(...args));

export type CliArg = cargo.Features & {
	bootstrap?: boolean;
	dev?: boolean;
	targetDir?: string;
	unwrapped?: boolean;
};

/** Package the CLI. Only a local target or a host toolchain needs the live workspace. */
export const cli = async (...args: tg.Args<CliArg>) => {
	const {
		bootstrap = false,
		dev = false,
		targetDir,
		unwrapped = false,
		...features
	} = await tg.Args.apply<CliArg, tg.ValueOrMaybeMutationMap<CliArg>, CliArg>({
		args,
		map: (arg) => arg,
		reduce: { features: "append" },
	});
	if (dev && !features.disableDefaultFeatures && !features.features?.length)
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
		profile: dev ? "dev" : "release",
		packages: ["tangram_cli"],
		unwrapped: unwrapped && { libraries },
	};
	if (!bootstrap && !targetDir) return packageCli(await buildArg(options));
	const local = {
		source: await repositoryRoot(),
		...std.args.optional("targetDir", targetDir),
		network: true,
		useCargoVendor: false,
	};

	// Use the shell's toolchain once so that switching commands preserves Cargo's build script inputs.
	if (dev && features.allFeatures && !bootstrap && !unwrapped) {
		const cert = tg`${std.caCertificates()}/cacert.pem`;
		const output = await cargo.build({
			...options,
			...local,
			bootstrap: true,
			env: await std.env.compose(development(), {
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
	const options = await buildArg(await mergeArgs(args));
	return packageCli(options);
};

export default self;

const packageCli = async (options: cargo.Arg) => {
	if (options.source instanceof tg.Directory && options.source.id === source.id)
		options = { ...options, source: await cargoSource() };
	return wrapCli(options, await cargo.build(options));
};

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

// Omit the Tangram build modules that import the workspace when preparing the source for Cargo.
const cargoSource = async () => {
	const root = await source.object();
	if (!("index" in root)) return source;
	const graph = root.graph.id;

	const visit = async (directory: tg.Directory): Promise<tg.Directory> => {
		const entries: Record<string, tg.Unresolved<tg.Artifact>> = {};
		for await (const [name, artifact] of directory) {
			entries[name] = artifact;
			if (artifact instanceof tg.Directory) {
				const object = await artifact.object();
				if ("index" in object && object.graph.id === graph)
					entries[name] = visit(artifact);
			} else if (
				artifact instanceof tg.File &&
				(name === "tangram.ts" || name.endsWith(".tg.ts"))
			) {
				const object = await artifact.object();
				if ("index" in object && object.graph.id === graph)
					delete entries[name];
			}
		}
		return tg.directory(entries);
	};

	return visit(source);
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
		source,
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
	const source_ = arg.source ?? source;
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
	const executable = (directory: Promise<tg.Directory>, path: string) =>
		directory.then((directory) => directory.get(path)).then(tg.File.expect);

	// Collect the programs that the server runs, the entrypoint, and the GNU env that the entrypoint uses to give a command the default actions for SIGINT and SIGQUIT, which the utilities' env cannot do, without the rest of their packages.
	const squashfs = squashfsTools(packageArg);
	const xtables = iptables(packageArg);
	const bin: Record<string, tg.Unresolved<tg.Artifact>> = {
		"cloud-hypervisor": executable(
			cloudHypervisor({ host }),
			"bin/cloud-hypervisor",
		),
		curl: executable(curl(packageArg), "bin/curl"),
		"docker-entrypoint.sh": source_
			.get("packages/release/image/entrypoint.sh")
			.then(tg.File.expect),
		env: executable(std.utils.coreutils.build(packageArg), "bin/env"),
		fusermount3: executable(libfuse(packageArg), "bin/fusermount3"),
		mksquashfs: executable(squashfs, "bin/mksquashfs"),
		nft: executable(nftables(packageArg), "bin/nft"),
		passt: executable(passt(packageArg), "bin/passt"),
		pasta: tg.symlink("passt"),
		unsquashfs: executable(squashfs, "bin/unsquashfs"),
		"xtables-legacy-multi": executable(xtables, "bin/xtables-legacy-multi"),
		"xtables-nft-multi": executable(xtables, "bin/xtables-nft-multi"),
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
				source: source_,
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
		[configPath.slice(1)]: source_
			.get("packages/release/config.json")
			.then(tg.File.expect),
		...(lib === undefined ? {} : { lib, lib64: tg.symlink("lib") }),
		root: tg.directory(),
		tmp: tg.directory(),
		[stateDirectory.slice(1)]: tg.directory(),
	});

	// Add a shell and the basic utilities as a layer of their own.
	const utils = await std.bootstrap.utils(host).then(tg.Directory.expect);

	// Run the server by default, start a server on demand for any other command, and keep the state directory in a volume. The entrypoint runs a server command directly, and stops the server that any other command started when the command exits. The CLI reads the packaged configuration, which serves from the state directory, by default. Trim the wrapped image to the libraries its programs need at startup.
	return await std.image({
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
	const executable = (directory: Promise<tg.Directory>, path: string) =>
		directory.then((directory) => directory.get(path)).then(tg.File.expect);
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
		"libfdb_c.so": executable(fdb, "lib/libfdb_c.so"),
		"liblzma.so.5": executable(
			xz({ build: buildMachine, host }),
			"lib/liblzma.so.5",
		),
		"libz.so.1": executable(
			zlib({ build: buildMachine, host }),
			"lib/libz.so.1",
		),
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
	await assertHelp(self({ profile: "dev", proxy: true }));
};

export type IntegrationArg = {
	/** The greatest number of tests from one directory that run in one sandbox. A change to a test runs the other tests of its sandbox again. Default: 16. */
	batchSize?: number;

	/** Regular expressions that select tests by their paths relative to packages/tests/tests. */
	filters?: Array<string>;

	/** The number of tests that run at the same time in one sandbox. Default: 1. */
	jobs?: number;
};

/** Run the integration tests in cached sandboxes, with Tangram and the test runner built on the host in target/integration. Run it with `tg run ./build.tg.ts#testIntegration`. */
export const testIntegration = async (...args: tg.Args<IntegrationArg>) => {
	const {
		batchSize = 16,
		filters = [],
		jobs = 1,
	} = await tg.Args.apply<
		IntegrationArg,
		tg.ValueOrMaybeMutationMap<IntegrationArg>,
		IntegrationArg
	>({
		args,
		map: (arg) => arg,
		reduce: { filters: "append" },
	});
	tg.assert(
		Number.isInteger(batchSize) && batchSize >= 1,
		"the batch size must be a positive integer",
	);
	tg.assert(
		Number.isInteger(jobs) && jobs >= 1,
		"the number of jobs must be a positive integer",
	);
	const host = std.triple.host();
	const root = await repositoryRoot();

	// Configure PyO3 for the test interpreter, as packages/clients/python/build.py does.
	const pythonArtifact = python({ enableOptimizations: false });
	const pyo3Config = await std.build`
		python3 -c 'import sys; print("implementation=CPython"); print("version=%d.%d" % sys.version_info[:2]); print("shared=true"); print("suppress_build_script_link_lines=true")' > ${tg.output}
	`
		.env(pythonArtifact)
		.then(tg.File.expect);

	// Build Tangram, the test runner, the test supervisor, and the client extensions on the host.
	const tangram = await buildIntegration({ host, pyo3Config, root });
	const extensions = await tangram.get("lib").then(tg.Directory.expect);

	// Get the dynamic loader that the executables request, and std's loader and libraries.
	const metadata = await tangram
		.get("bin/tangram")
		.then(tg.File.expect)
		.then(std.file.executableMetadata);
	tg.assert(
		metadata.format === "elf" && metadata.interpreter !== undefined,
		"expected a dynamically linked ELF executable",
	);
	const interpreter = metadata.interpreter;
	const { ldso, libDir } = await std.sdk.toolchainComponents({
		env: await std.env.arg(std.sdk()),
	});
	tg.assert(ldso !== undefined, "expected a dynamic loader");

	// Compile the JavaScript client with its native extension.
	const modules = await nodeModules();
	const arch = std.triple.arch(host) === "aarch64" ? "arm64" : "x64";
	const javascriptClient = await std.build`
		cd ${modules}/packages/clients/javascript
		tsc --outDir ${tg.output} --typeRoots ${modules}/node_modules/@types
		mkdir -p ${tg.output}/host
		cp ${extensions}/libtangram_javascript_native.so ${tg.output}/host/tangram_javascript_native.linux-${arch}.node
	`
		.env({
			PATH: tg.Mutation.prefix(tg`${modules}/node_modules/.bin`, ":"),
		})
		.then(tg.Directory.expect);

	// Create the repository that the tests mount with only what they read, the Node.js packages with the JavaScript client and the test utilities with the module that they import, so that a change to another file does not run the tests again. The runner finds the repository relative to its own package, so that directory must exist.
	const testsDirectory = await source
		.get("packages/tests/tests")
		.then(tg.Directory.expect);
	const repository = await tg.directory(modules, {
		"packages/clients/javascript/dist": javascriptClient,
		"packages/macos/scripts/identifiers.nu": source.get(
			"packages/macos/scripts/identifiers.nu",
		),
		"packages/tests/packages/runner": tg.directory(),
		"packages/tests/util": source.get("packages/tests/util"),
	});

	// Install the Python client and the dependencies that uv.lock pins for it.
	const lock = tg.encoding.toml.decode(
		await source
			.get("uv.lock")
			.then(tg.File.expect)
			.then((file) => file.text),
	) as UvLock;
	const packages = new Map(lock.package.map((entry) => [entry.name, entry]));
	const wheels: Array<Promise<tg.Directory>> = [];
	const install = (name: string, seen: Set<string>) => {
		const entry = packages.get(name);
		tg.assert(entry !== undefined, `uv.lock does not contain ${name}`);
		for (const dependency of entry.dependencies ?? []) {
			if (seen.has(dependency.name)) {
				continue;
			}
			seen.add(dependency.name);
			const wheel = packages
				.get(dependency.name)
				?.wheels?.find((wheel) => wheel.url.endsWith("-none-any.whl"));
			tg.assert(wheel !== undefined, `no wheel for ${dependency.name}`);
			wheels.push(
				std
					.download({ checksum: wheel.hash as tg.Checksum, url: wheel.url })
					.then(tg.Blob.expect)
					.then(tg.extract)
					.then(tg.Directory.expect),
			);
			install(dependency.name, seen);
		}
	};
	install("tangram", new Set());
	const pythonClient = await tg.directory(...(await Promise.all(wheels)), {
		tangram: tg.directory(
			source
				.get("packages/clients/python/src/tangram")
				.then(tg.Directory.expect),
			{
				"_native.so": extensions.get("libtangram_python_native.so"),
			},
		),
	});

	// Find the tests.
	const tests: Array<string> = [];
	const find = async (directory: tg.Directory, path: string) => {
		for await (const [name, artifact] of directory) {
			const subpath = path === "" ? name : `${path}/${name}`;
			if (artifact instanceof tg.Directory) {
				await find(artifact, subpath);
			} else if (name.endsWith(".nu")) {
				tests.push(subpath);
			}
		}
	};
	await find(testsDirectory, "");
	const selected = tests.filter(
		(test) =>
			filters.length === 0 ||
			filters.some((filter) => new RegExp(filter).test(test)),
	);

	// Create the environment for the tests.
	const env = await std.env.arg(
		std.sdk(),
		pythonArtifact,
		std.utils.attr.build(),
		bubblewrap(),
		bun(),
		curl(),
		delta(),
		libfuse(),
		nodejs(),
		nushell(),
		passt(),
		procps(),
		sqlite(),
		utilLinux(),
		{
			PYTHONPATH: pythonClient,
			SSL_CERT_FILE: tg`${std.caCertificates()}/cacert.pem`,
		},
	);

	// Group the tests into batches of at most the batch size from one directory.
	const directories = new Map<string, Array<string>>();
	for (const test of selected) {
		const directory = test.includes("/")
			? test.slice(0, test.lastIndexOf("/"))
			: "";
		const tests = directories.get(directory) ?? [];
		tests.push(test);
		directories.set(directory, tests);
	}
	const batches: Array<{ directory: string; tests: Array<string> }> = [];
	for (const [directory, tests] of directories) {
		for (let start = 0; start < tests.length; start += batchSize) {
			batches.push({ directory, tests: tests.slice(start, start + batchSize) });
		}
	}

	// Run tests from one directory in a sandbox, and read each test's result from the runner's output. A run name makes the command unique, so that its result does not come from the cache.
	const runTests = async (
		directory: string,
		tests: Array<string>,
		run?: string,
	) => {
		const marker = run === undefined ? "" : `# Run ${run}.`;

		// Add the batch's directory to the repository, or only the files of the tests directory for the tests that are directly in it.
		const batchDirectory =
			directory === ""
				? await topLevelFiles(testsDirectory)
				: await testsDirectory.get(directory).then(tg.Directory.expect);
		const path =
			directory === ""
				? "packages/tests/tests"
				: `packages/tests/tests/${directory}`;
		const batchRepository = await tg.directory(repository, {
			[path]: batchDirectory,
		});
		const filters = tests
			.map(
				(test) =>
					`'/packages/tests/tests/${test.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$'`,
			)
			.join(" ");
		const text = await std.build`
			${marker}

			# Install std's loader at the path that the executables request, and its libraries in /lib.
			mkdir -p /lib "$(dirname ${interpreter})"
			ln -s ${ldso} ${interpreter}
			ln -s ${libDir}/* /lib/ 2> /dev/null || true

			# Copy the directory to a writable directory for the tests' snapshots.
			cp -R ${batchDirectory}/. copy
			chmod -R u+w copy

			# Create the hosts file, so that the tests resolve localhost without a name server.
			[ -e /etc/hosts ] || echo '127.0.0.1 localhost' > /etc/hosts

			# Create a user database with the user that the tests run as, which fusermount3 looks up.
			{ cat /etc/passwd; echo 'tangram:x:1000:1000::/tmp:/bin/sh'; } > passwd

			# Remove the connection to this server.
			unset TANGRAM_OUTPUT TANGRAM_TOKEN TANGRAM_URL
			for name in $(env | grep -o '^TANGRAM_ENV_[^=]*'); do
				unset "$name"
			done

			# Mount the repository at the path that the runner was built from, with the writable copy over the directory and the user database over the sandbox's, and run the tests as a user other than root, so that the test servers configure their sandboxes as they do for a user.
			export PATH="${tangram}/bin:$PATH"
			mkdir -p '${root}'
			unshare --user --map-user 1000 --map-group 1000 --mount --keep-caps \\
				sh -c 'mount --bind "$1" "$2" && mount --bind "$3" "$4" && mount --bind "$5" /etc/passwd && shift 5 && exec tangram_tests_runner "$@"' \\
				sh ${batchRepository} '${root}' "$PWD/copy" '${root}/${path}' "$PWD/passwd" \\
				run --jobs ${`${jobs}`} --no-progress-details -- ${filters} 2> log || true
			cat log >&2
			cp log ${tg.output}
		`
			.named(directory === "" ? "tests" : directory)
			.network(true)
			.checksum("sha256:any")
			.env(env)
			.then(tg.File.expect)
			.then((file) => file.text);
		const results = readResults(removeColors(text));

		return results;
	};

	// Run each batch, and run its failed tests again in a command that is unique to this run, because a batch's result is cached with its failures, so that a test that failed once does not fail until its inputs change.
	const run = `${Date.now()}`;
	const failed: Record<string, string> = {};
	let passed = 0;
	let skipped = 0;
	const runBatch = async (batch: {
		directory: string;
		tests: Array<string>;
	}) => {
		const { directory, tests } = batch;
		const results = await runTests(directory, tests);
		const retried = tests.filter((test) => {
			const kind = results.get(test)?.kind;
			return kind !== "passed" && kind !== "skipped";
		});
		if (retried.length > 0) {
			for (const [test, result] of await runTests(directory, retried, run)) {
				results.set(test, result);
			}
		}
		for (const test of tests) {
			const result = results.get(test);
			if (result === undefined) {
				failed[test] = "the runner reported no result";
			} else if (result.kind === "failed") {
				failed[test] = result.message;
			} else if (result.kind === "skipped") {
				skipped += 1;
			} else {
				passed += 1;
			}
		}
	};
	await Promise.all(batches.map(runBatch));

	// Report the failed tests with their errors.
	const failedTests = Object.keys(failed).sort();
	const summary = `${passed} passed, ${skipped} skipped, ${failedTests.length} failed`;
	if (failedTests.length > 0) {
		const lines = failedTests.map((test) => `${test}: ${failed[test]}`);
		throw new Error(`${summary}:\n${lines.join("\n")}`);
	}

	return summary;
};

// Internal helpers.

/** Build Tangram, the test runner, the test supervisor, and the client extensions on the host, and output the executables in bin and the extensions in lib. */
const buildIntegration = async (arg: {
	host: string;
	pyo3Config: tg.File;
	root: string;
}) => {
	const { host, pyo3Config, root } = arg;
	const linker = `CARGO_TARGET_${rustTriple(host).toUpperCase().replaceAll("-", "_")}_LINKER`;

	const sdk = { linker: "mold" as const };
	const compiler = tg.build(std.sdk, sdk, { host });

	// Link libcap-ng and libseccomp statically, because the test sandboxes do not contain the host's libraries.
	const capNg = libcapNg({ build: host, host });
	const seccomp = libseccomp({ build: host, host });
	const env = await std.env.arg(bunEnvArg(host), {
		LIBCAPNG_LIB_PATH: tg`${capNg}/lib`,
		LIBCAPNG_LINK_TYPE: "static",
		LIBSECCOMP_LIB_PATH: tg`${seccomp}/lib`,
		LIBSECCOMP_LINK_TYPE: "static",
	});

	const options = {
		host,
		sdk,
		source: root,
		profile: "dev",
		passthrough: true,
		locked: true,
		network: true,
		env: await std.env.compose(env, {
			TANGRAM_LINKER_PASSTHROUGH: "1",
			CC: tg`${compiler}/bin/cc`,
			CXX: tg`${compiler}/bin/c++`,
			[linker]: tg`${compiler}/bin/cc`,
		}),
	};
	const binaries = await cargo.build(options, {
		targetDir: "target/integration",
		features: ["fjall", "quickjs", "rocksdb", "turso"],
		packages: [
			"tangram_cli",
			"tangram_tests_runner",
			"tangram_tests_supervisor",
		],
	});
	const extensions = await cargo.build(options, {
		targetDir: "target/integration-extensions",
		env: { PYO3_BUILD_EXTENSION_MODULE: "1", PYO3_CONFIG_FILE: pyo3Config },
		packages: ["tangram_javascript_native", "tangram_python_native"],
	});
	return tg.directory(binaries, {
		"bin/tg": tg.symlink("tangram"),
		"bin/tgx": tg.symlink("tangram"),
		lib: extensions.get("lib").then(tg.Directory.expect),
	});
};

const buildArg = async (
	merged: Arg,
): Promise<cargo.Arg & { source: tg.Directory }> => {
	const {
		build: build_,
		env: env_,
		host: host_,
		proxy,
		sdk,
		source: source_ = source,
		unwrapped = false,
	} = merged;
	const host = host_ ?? std.triple.host();
	const build = build_ ?? host;
	const options = { ...merged, source: source_, locked: true };
	if (merged.bootstrap) return options;
	const machine = rustTriple(build);
	const target = rustTriple(host);
	const defaults =
		!merged.disableDefaultFeatures || hasFeature(merged, "default");
	const useFoundationdb = hasFeature(merged, "foundationdb");
	const useV8 = defaults || hasFeature(merged, "v8");

	// Use the deployment libc's headers to compile the C libraries that an unwrapped Linux build links statically. Only the compiler flags apply, because the libraries' own executables link them dynamically.
	let cLibraryEnv: std.env.Arg | undefined;
	if (unwrapped && std.triple.os(host) === "linux") {
		const options = await std.sdk.unwrapped({
			...(typeof unwrapped === "object" ? unwrapped : {}),
			host: build,
			target: host,
		});
		const compileFlags = tg.Template.join(" ", ...options.compileArgs);
		cLibraryEnv = {
			CFLAGS: await tg.Mutation.suffix(compileFlags, " "),
			CXXFLAGS: await tg.Mutation.suffix(compileFlags, " "),
		};
	}
	const cLibraryArg = {
		build,
		host,
		...std.args.optional("env", cLibraryEnv),
	};

	// Collect environment.
	const envs: tg.Args<std.env.Arg> = [bunEnvArg(build), sandboxRootfs(host)];
	if (useV8) {
		const cargoLock = await source_.get("Cargo.lock").then(tg.File.expect);
		envs.push(librustyv8(cargoLock, build, host));
	}
	if (defaults || hasFeature(merged, "cpython") || hasFeature(merged, "ty")) {
		envs.push(libpython(source_, build, host));
	}

	// Run the v8 build script directly rather than in the rustc proxy's sandbox, because it writes the V8 library outside of its `OUT_DIR`, where the sandbox does not keep it.
	if (useV8 && proxy !== false) {
		envs.push({ TGRUSTC_RUNNER_PASSTHROUGH: "v8" });
	}

	// On Linux, `tangram_vfs` links virtiofsd, which needs libcap-ng and libseccomp. On macOS, neither library is in the dependency graph. Unwrapped builds link them statically.
	if (std.triple.os(host) === "linux") {
		const capNg = libcapNg(cLibraryArg);
		const seccomp = libseccomp(cLibraryArg);
		envs.push(capNg, seccomp);
		// Only Linux cross builds provide pkg-config with libraries for the target.
		if (machine !== target) envs.push({ PKG_CONFIG_ALLOW_CROSS: "1" });
		if (unwrapped) {
			envs.push({
				LIBCAPNG_LIB_PATH: tg`${capNg}/lib`,
				LIBCAPNG_LINK_TYPE: "static",
				LIBSECCOMP_LIB_PATH: tg`${seccomp}/lib`,
				LIBSECCOMP_LINK_TYPE: "static",
				PKG_CONFIG_ALL_STATIC: "1",
			});
		}
	}

	// Build node_modules and set NODE_PATH for esbuild and build scripts.
	const nodeModulesArtifact = nodeModules(build);
	envs.push({
		NODE_PATH: tg`${nodeModulesArtifact}/node_modules`,
		PATH: tg.Mutation.prefix(tg`${nodeModulesArtifact}/node_modules/.bin`, ":"),
	});

	// Bindgen runs on the build machine and parses headers for the target.
	if (useFoundationdb || hasFeature(merged, "rocksdb")) {
		const clang = libclang({
			host: build,
			...std.args.optional("sdk", machine === target ? sdk : undefined),
			targets: [],
		});
		const args = [
			tg`-resource-dir ${clang}/lib/clang/${llvmMajorVersion() ?? null}`,
		];
		if (machine !== target) args.push(tg`--target=${target}`);
		if (std.triple.os(host) === "linux") {
			const compiler = tg.build(std.sdk, {
				...std.sdk.argObject(sdk),
				host: machine,
				target,
			});
			const sysroot =
				machine === target ? compiler : tg`${compiler}/${target}/sysroot`;
			args.push(tg`-isystem ${sysroot}/include`);
		}
		if (std.triple.os(build) === "linux") {
			envs.push({ LD_LIBRARY_PATH: tg.Mutation.prefix(tg`${clang}/lib`, ":") });
		}
		envs.push({
			BINDGEN_EXTRA_CLANG_ARGS: tg.Template.join(" ", ...args),
			LIBCLANG_PATH: tg`${clang}/lib`,
		});
	}

	if (useFoundationdb) {
		const fdb = foundationdb({ build, host });
		envs.push(fdb, { FDB_LIB_PATH: tg`${fdb}/lib` });
	}

	const env = await std.env.compose(...envs, env_ ?? null);
	return {
		...options,
		build,
		host,
		env,
		useCargoVendor: merged.useCargoVendor ?? true,
	};
};

const mergeArgs = async (args: tg.Args<Arg>) => {
	const merged = await cargo.arg({ source }, ...args);
	tg.Directory.assert(merged.source);
	return { ...merged, source: merged.source };
};

// Get a directory with only the files that are directly in a directory.
const topLevelFiles = async (directory: tg.Directory) => {
	const entries: Record<string, tg.Artifact> = {};
	for await (const [name, artifact] of directory) {
		if (!(artifact instanceof tg.Directory)) {
			entries[name] = artifact;
		}
	}
	return tg.directory(entries);
};

// Remove the colors that the runner writes around the symbol of each result.
const removeColors = (text: string): string =>
	text.replaceAll(new RegExp(`${String.fromCharCode(27)}\\[[0-9;]*m`, "g"), "");

type TestResult =
	| { kind: "failed"; message: string }
	| { kind: "passed" }
	| { kind: "skipped" };

// Read each test's first result from the runner's output: ✓ passed, ⊘ skipped, and ✗ failed, followed by the test's output.
const readResults = (text: string): Map<string, TestResult> => {
	const results = new Map<string, TestResult>();
	const lines = text.split("\n");
	const marker = /^([✓⊘✗]) (\S+\.nu) /;
	for (const [index, line] of lines.entries()) {
		const match = marker.exec(line);
		if (match === null) {
			continue;
		}
		const [, symbol, test] = match;
		if (test === undefined || results.has(test)) {
			continue;
		}
		if (symbol === "✓") {
			results.set(test, { kind: "passed" });
		} else if (symbol === "⊘") {
			results.set(test, { kind: "skipped" });
		} else {
			const rest = lines.slice(index + 1);
			const end = rest.findIndex((line) => marker.test(line));
			const block = end === -1 ? rest : rest.slice(0, end);
			const message =
				block
					.map((line) => line.trim())
					.find((line) => line.startsWith("x ")) ?? "the test failed";
			results.set(test, { kind: "failed", message });
		}
	}
	return results;
};

const assertHelp = async (env: tg.Unresolved<std.env.Arg>) => {
	const output = await $`tg --help > ${tg.output}`
		.env(env)
		.then(tg.File.expect)
		.then((f) => f.text);
	tg.assert(output.includes("Usage:"));
};

const nodeModules = async (hostArg?: string) => {
	const host = hostArg ?? std.triple.host();

	// Create subset of source relevant for bun install.
	const packageJson = source.get("package.json").then(tg.File.expect);
	const bunLock = source.get("bun.lock").then(tg.File.expect);
	const clientsJavaScript = source
		.get("packages/clients/javascript")
		.then(tg.Directory.expect);
	const javascript = source
		.get("packages/javascript")
		.then(tg.Directory.expect);
	const vscode = source.get("packages/vscode").then(tg.Directory.expect);

	const workspaceSource = tg.directory({
		"package.json": packageJson,
		"bun.lock": bunLock,
		packages: {
			clients: {
				javascript: tg.directory(clientsJavaScript, { "tangram.ts": null }),
			},
			javascript: tg.directory(javascript, { "tangram.ts": null }),
			"release/package.json": source.get("packages/release/package.json"),
			vscode: tg.directory(vscode, { "tangram.ts": null }),
		},
	});

	const output = await std.build`
			cp -R ${workspaceSource}/. ${tg.output}
			chmod -R u+w ${tg.output}
			cd ${tg.output}
			bun install --frozen-lockfile --linker=hoisted
			mkdir -p packages/javascript/node_modules/@tangramdotdev
			ln -sf ../../../../clients/javascript packages/javascript/node_modules/@tangramdotdev/client
		`
		.checksum("sha256:any")
		.network(true)
		.env(bunEnvArg(host))
		.then(tg.Directory.expect);

	// Wrap the shebang scripts in node_modules/.bin as native executables with explicit interpreters so they do not need /usr/bin/env in the sandbox.
	const bunBin = await bun({ host })
		.then((d) => d.get("bin/bun"))
		.then(tg.File.expect);
	const dashBin = await dash({ host })
		.then((d) => d.get("bin/dash"))
		.then(tg.File.expect);
	const interpreters = { node: bunBin, sh: dashBin, bash: dashBin };
	const binDir = await output
		.get("node_modules/.bin")
		.then(tg.Directory.expect);
	const wrappedBin = await wrapShebangs(binDir, output, host, interpreters);
	// Provide `node` (bun) in .bin since many scripts use #!/usr/bin/env node.
	return tg.directory(output, {
		"node_modules/.bin": tg.directory(wrappedBin, { node: bunBin }),
	});
};

const wrapShebangs = async (
	binDir: tg.Directory,
	root: tg.Directory,
	host: string,
	interpreters: Record<string, tg.File>,
) => {
	let result = binDir;
	for await (const [name, artifact] of binDir) {
		// Resolve the entry to a file for metadata detection.
		let file: tg.File;
		if (artifact instanceof tg.Symlink) {
			try {
				const resolved = await root.get(`node_modules/.bin/${name}`);
				if (!(resolved instanceof tg.File)) continue;
				file = resolved;
			} catch {
				continue;
			}
		} else if (artifact instanceof tg.File) {
			file = artifact;
		} else {
			continue;
		}
		if (!(await file.executable)) continue;

		const metadata = await std.file.tryExecutableMetadata(file);
		if (!metadata || metadata.format !== "shebang") continue;

		let interpreter: tg.File | undefined;
		if (metadata.interpreter === "/usr/bin/env") {
			// For env shebangs, read the first line to get the command argument.
			const bytes = await file.read({ length: 128 });
			const text = tg.encoding.utf8.decode(bytes);
			const line = text.split("\n")[0] ?? "";
			const cmd = line.match(/^#!\s*\S+\s+(\S+)/)?.[1];
			if (cmd) {
				interpreter = interpreters[cmd];
			}
		} else {
			// Direct interpreter shebangs like #!/bin/sh or #!/bin/bash.
			const base = metadata.interpreter.split("/").pop();
			if (base) {
				interpreter = interpreters[base];
			}
		}
		if (!interpreter) continue;

		// Reference the script through a symlink into the root so the wrapper resolves it as a path rather than content, keeping the directory context that package.json subpath imports need.
		const executableRef = tg.symlink({
			artifact: root,
			path: `node_modules/.bin/${name}`,
		});
		const wrapped = await std.wrap({
			executable: executableRef,
			interpreter,
			host,
		});
		result = await tg.directory(result, { [name]: wrapped });
	}
	return result;
};

const bunEnvArg = async (hostArg?: string) => {
	const host = hostArg ?? std.triple.host();
	const bunArtifact = bun({ host });
	return std.env.arg(
		bunArtifact,
		tg.directory({ ["bin/node"]: tg.symlink(tg`${bunArtifact}/bin/bun`) }),
	);
};

const sandboxRootfs = async (hostArg?: string) => {
	const host = hostArg ?? std.triple.host();
	if (std.triple.os(host) !== "linux") {
		return {};
	}
	const arch = std.triple.arch(host);
	let archiveName: string;
	let checksum: tg.Checksum;
	if (arch === "aarch64") {
		archiveName = "sandbox_aarch64_linux.tar.zst";
		checksum =
			"sha256:fa149313fbef0bb0287ceb9c3282ee2c31edd060e09a5c0cddf3d84361780710";
	} else if (arch === "x86_64") {
		archiveName = "sandbox_x86_64_linux.tar.zst";
		checksum =
			"sha256:cce4a90d4cc1893fc7a3f6b06f75661b865b8270b25b20555fea193069a98506";
	} else {
		throw new Error(`unsupported linux sandbox arch ${arch}`);
	}
	const url = `https://github.com/tangramdotdev/bootstrap/releases/download/v2026.09.16/${archiveName}`;
	const rootfs = await std.download
		.extractArchive({ checksum, url })
		.then(tg.Directory.expect);
	return { TANGRAM_SANDBOX_ROOTFS: rootfs };
};

const librustyv8 = async (lockfile: tg.File, ...hosts: Array<string>) => {
	const version = await getRustyV8Version(lockfile);
	const download = (name: string) =>
		std
			.download({
				checksum: "sha256:any",
				url: `https://github.com/denoland/rusty_v8/releases/download/v${version}/${name}`,
			})
			.then((b) => {
				tg.assert(b instanceof tg.Blob);
				return tg.file(b);
			});

	// A RUSTY_V8_ARCHIVE directory is searched for the library and src binding matching the build script's own TARGET, so one directory serves every triple.
	const entries: Record<string, Promise<tg.File>> = {};
	for (const host of new Set(hosts)) {
		let os: string;
		if (std.triple.os(host) === "darwin") {
			os = "apple-darwin";
		} else if (std.triple.os(host) === "linux") {
			os = `unknown-linux-${std.triple.environment(host) === "musl" ? "musl" : "gnu"}`;
		} else {
			throw new Error(`unsupported host ${host}`);
		}
		const triple = `${std.triple.arch(host)}-${os}`;
		const library = `librusty_v8_release_${triple}.a.gz`;
		const binding = `src_binding_release_${triple}.rs`;
		entries[library] = download(library);
		entries[binding] = download(binding);
	}
	const archive = await tg.directory(entries);

	return { RUSTY_V8_ARCHIVE: archive };
};

const getRustyV8Version = async (lockfile: tg.File) => {
	const v8 = await lockfile.text
		.then((t) => tg.encoding.toml.decode(t))
		.then((toml) =>
			(toml as CargoLock).package.find((pkg) => pkg.name === "v8"),
		);
	if (v8 === undefined) {
		throw new Error("could not find the v8 package in the lockfile");
	}
	return v8.version;
};

const libpython = async (source: tg.Directory, build: string, host: string) => {
	const manifest = await source
		.get("packages/python/packages/build/distributions.json")
		.then(tg.File.expect)
		.then((file) => file.text)
		.then((text) => JSON.parse(text) as PythonDistributions);
	const buildTriple = rustTriple(build);
	const hostTriple = rustTriple(host);
	const triples = new Set([buildTriple, hostTriple]);
	if (hostTriple.endsWith("-musl")) {
		triples.add(`${hostTriple}+static`);
	}

	// Supply both musl variants so the build script selects using Cargo's actual CRT flags.
	const entries: Record<string, Promise<tg.Directory>> = {};
	for (const triple of triples) {
		const artifact = manifest.targets[triple];
		if (artifact === undefined) {
			throw new Error(`unsupported Python target ${triple}`);
		}
		entries[triple] = std.download
			.extractArchive({
				checksum: `sha256:${artifact.sha256}`,
				url: artifact.url,
			})
			.then(tg.Directory.expect)
			.then((directory) => directory.get("python"))
			.then(tg.Directory.expect);
	}
	const distributions = await tg.directory(entries);
	const distribution = await distributions
		.get(buildTriple)
		.then(tg.Directory.expect);
	const metadata = await distribution
		.get("PYTHON.json")
		.then(tg.File.expect)
		.then((file) => file.text)
		.then((text) => JSON.parse(text) as { python_exe: string });

	// Preserve the interpreter's directory context so isolated Python can locate its standard library.
	const executable = await std.wrap({
		executable: tg.symlink({
			artifact: distribution,
			path: metadata.python_exe,
		}),
		host: build,
		libraryPaths: [{ path: tg`${distribution}/install/lib`, preserve: true }],
	});
	const hostDistribution = await tg.directory(distribution, {
		[metadata.python_exe]: executable,
	});
	const python = tg`${hostDistribution}/${metadata.python_exe}`;

	// Prepare the locked wheels separately, keeping Cargo's build scripts offline.
	const workspace = tg.directory({
		"uv.lock": source.get("uv.lock"),
	});
	const script = source.get("packages/python/packages/build/packages.py");
	const packages = await std.build`
		packages=$(${python} -I ${script} ${workspace} "$PWD/packages" ${python})
		cp -R "$packages" ${tg.output}
	`
		// A process host uses the arch and OS form, so accept a full build triple as well.
		.host(std.triple.archAndOs(build))
		.checksum("sha256:any")
		.network(true)
		.then(tg.Directory.expect);

	return {
		TANGRAM_PYTHON_DISTRIBUTION: distributions,
		TANGRAM_PYTHON_HOST_DISTRIBUTION: hostDistribution,
		TANGRAM_PYTHON_PACKAGES: packages,
	};
};

type PythonDistributions = {
	targets: Record<string, { sha256: string; url: string }>;
};

type CargoLock = {
	package: Array<{ name: string; version: string }>;
};

type UvLock = {
	package: Array<{
		dependencies?: Array<{ name: string }>;
		name: string;
		wheels?: Array<{ hash: string; url: string }>;
	}>;
};
