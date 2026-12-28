import nextest from "cargo-nextest" with {
	source: "../../packages/packages/cargo-nextest.tg.ts",
};
import fd from "fd" with { source: "../../packages/packages/fd.tg.ts" };
import foundationdb from "foundationdb" with {
	source: "../../packages/packages/foundationdb.tg.ts",
};
import libcapNg from "libcap-ng" with {
	source: "../../packages/packages/libcap-ng.tg.ts",
};
import libseccomp from "libseccomp" with {
	source: "../../packages/packages/libseccomp.tg.ts",
};
import { libclang, llvmMajorVersion } from "llvm" with {
	source: "../../packages/packages/llvm",
};
import nodejs from "nodejs" with {
	source: "../../packages/packages/nodejs.tg.ts",
};
import nushell from "nushell" with {
	source: "../../packages/packages/nushell.tg.ts",
};
import pkgconf from "pkgconf" with {
	source: "../../packages/packages/pkgconf.tg.ts",
};
import python from "python" with { source: "../../packages/packages/python" };
import rust, { cargo, rustTriple, type ToolchainArg } from "rust" with {
	source: "../../packages/packages/rust",
};
import sqlite from "sqlite" with {
	source: "../../packages/packages/sqlite.tg.ts",
};
import * as std from "std" with { source: "../../packages/packages/std" };
import uv from "uv" with { source: "../../packages/packages/uv" };

import lock from "../Cargo.lock" with { type: "file" };
import pythonBuild from "../packages/python/packages/build" with { type: "directory" };
import uvLock from "../uv.lock" with { type: "file" };
import { bunEnvArg, nodeModules } from "./node.tg.ts";

export type Arg = cargo.Arg & { source?: tg.Directory };

/** Check the CLI features that require native libraries. Cargo resolves the feature graph. */
export const hasFeature = (arg: cargo.Features, name: string) =>
	arg.allFeatures ||
	arg.features?.some(
		(feature) => feature === name || feature === `tangram_cli/${name}`,
	);

export const localSdk = (host: string): std.sdk.Arg =>
	std.triple.os(host) === "linux" ? { linker: "mold" } : {};

export type EnvArg = ToolchainArg;

/** Provide the tools for every feature, independently of the CLI being built. */
export const development = async (...args: tg.Args<EnvArg>) => {
	const arg = await tg.Args.apply<
		EnvArg,
		tg.ValueOrMaybeMutationMap<EnvArg>,
		EnvArg
	>({
		args,
		map: (arg) => arg,
		reduce: { sdk: std.sdk.mergeArg, targets: "append" },
	});
	const host = arg.host ?? std.triple.host();
	return std.env.arg(
		workspaceTools({ ...arg, allFeatures: true }),
		nodejs({ host }),
		python({ host }),
		uv({ host }),
		nushell({ host }),
		nextest({ host }),
		fd({ host }),
		sqlite({ host }),
	);
};

/** Compile the workspace with the native libraries for the selected features. */
export const workspaceTools = async ({
	allFeatures = false,
	...arg
}: EnvArg & { allFeatures?: boolean } = {}) => {
	const host = arg.host ?? std.triple.host();
	const sdk = arg.sdk ?? localSdk(host);
	const { env } = await buildArg({ ...arg, allFeatures, sdk });
	return std.env.compose(
		std.sdk(std.sdk.argObject(sdk) ?? {}, { host, target: host }),
		arg.target && rustTriple(arg.target) !== rustTriple(host)
			? std.sdk(std.sdk.argObject(sdk) ?? {}, { host, target: arg.target })
			: null,
		rust({ ...arg, sdk }),
		env ?? null,
		pkgconf({ host }),
		{ TGRUSTC_PASSTHROUGH: arg.unwrapped ? "0" : "1" },
	);
};

/** Build the development environment for activation or a single command. */
export const env = (...args: tg.Args<EnvArg>) => std.env(development(...args));

export const buildArg = async (merged: Arg) => {
	const {
		build: build_,
		env: env_,
		host: host_,
		proxy,
		sdk,
		source,
		unwrapped = false,
	} = merged;
	const host = host_ ?? std.triple.host();
	const build = build_ ?? host;
	const options = { ...merged, locked: true };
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
		const cargoLock = source
			? await source.get("Cargo.lock").then(tg.File.expect)
			: lock;
		envs.push(librustyv8(cargoLock, build, host));
	}
	if (defaults || hasFeature(merged, "cpython") || hasFeature(merged, "ty")) {
		envs.push(libpython(source, build, host));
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

const sandboxRootfs = async (host: string) => {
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
	const { package: packages } = tg.encoding.toml.decode(
		await lockfile.text,
	) as CargoLock;
	const v8 = packages.find((pkg) => pkg.name === "v8");
	if (v8 === undefined) {
		throw new Error("could not find the v8 package in the lockfile");
	}
	return v8.version;
};

const libpython = async (
	source: tg.Directory | undefined,
	build: string,
	host: string,
) => {
	const inputs = source
		? await source
				.get("packages/python/packages/build")
				.then(tg.Directory.expect)
		: pythonBuild;
	const manifest = await inputs
		.get("distributions.json")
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
		"uv.lock": source ? source.get("uv.lock") : uvLock,
	});
	const script = inputs.get("packages.py");
	const packages = await std.build`
		packages=$(${python} -I ${script} ${workspace} "$PWD/packages" ${python})
		cp -R "$packages" ${tg.output}
	`
		// A process host uses the arch and OS form, so accept a full build triple as well.
		.host(std.triple.archAndOs(build))
		.checksum("sha256:any")
		.network(true)
		.then(tg.Directory.expect);

	// PyO3 records the absolute path from Cargo's configuration. Keep it stable when the sandbox moves.
	const config = source
		? tg.Mutation.setIfUnset(tg`${inputs.get("pyo3.txt")}`)
		: undefined;
	return {
		...std.args.optional("PYO3_CONFIG_FILE", config),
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
