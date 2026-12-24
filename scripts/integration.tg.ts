import bubblewrap from "bubblewrap" with {
	source: "../../packages/packages/bubblewrap.tg.ts",
};
import bun from "bun" with { source: "../../packages/packages/bun.tg.ts" };
import curl from "curl" with { source: "../../packages/packages/curl.tg.ts" };
import delta from "delta" with {
	source: "../../packages/packages/delta.tg.ts",
};
import libcapNg from "libcap-ng" with {
	source: "../../packages/packages/libcap-ng.tg.ts",
};
import libfuse from "libfuse" with {
	source: "../../packages/packages/libfuse.tg.ts",
};
import libseccomp from "libseccomp" with {
	source: "../../packages/packages/libseccomp.tg.ts",
};
import nodejs from "nodejs" with {
	source: "../../packages/packages/nodejs.tg.ts",
};
import nushell from "nushell" with {
	source: "../../packages/packages/nushell.tg.ts",
};
import passt from "passt" with {
	source: "../../packages/packages/passt.tg.ts",
};
import procps from "procps" with {
	source: "../../packages/packages/procps.tg.ts",
};
import python from "python" with { source: "../../packages/packages/python" };
import { cargo, rustTriple } from "rust" with {
	source: "../../packages/packages/rust",
};
import sqlite from "sqlite" with {
	source: "../../packages/packages/sqlite.tg.ts",
};
import * as std from "std" with { source: "../../packages/packages/std" };
import utilLinux from "util-linux" with {
	source: "../../packages/packages/util-linux.tg.ts",
};

import javascriptSource from "../packages/clients/javascript/src" with { type: "directory" };
import tsconfig from "../packages/clients/javascript/tsconfig.json" with { type: "file" };
import pythonSource from "../packages/clients/python/src/tangram" with { type: "directory" };
import identifiers from "../packages/macos/scripts/identifiers.nu" with { type: "file" };
import testsDirectory from "../packages/tests/tests" with { type: "directory" };
import testUtil from "../packages/tests/util" with { type: "directory" };
import uvLock from "../uv.lock" with { type: "file" };
import { bunEnvArg, nodeModules } from "./node.tg.ts";
import { repositoryRoot } from "./root.tg.ts";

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
	const modules = await tg.directory(nodeModules(), {
		"packages/clients/javascript/src": javascriptSource,
		"packages/clients/javascript/tsconfig.json": tsconfig,
	});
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
	const repository = await tg.directory(modules, {
		"packages/clients/javascript/dist": javascriptClient,
		"packages/macos/scripts/identifiers.nu": identifiers,
		"packages/tests/packages/runner": tg.directory(),
		"packages/tests/util": testUtil,
	});

	// Install the Python client and the dependencies that uv.lock pins for it.
	const lock = tg.encoding.toml.decode(await uvLock.text) as UvLock;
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
		tangram: tg.directory(pythonSource, {
			"_native.so": extensions.get("libtangram_python_native.so"),
		}),
	});

	// Select and batch tests while visiting each directory.
	type Batch = { directory: string; tests: string[] };
	const batches: Batch[] = [];
	const patterns = filters.map((filter) => new RegExp(filter));
	const find = async (directory: tg.Directory, path: string) => {
		const tests: string[] = [];
		for await (const [name, artifact] of directory) {
			const subpath = path === "" ? name : `${path}/${name}`;
			if (artifact instanceof tg.Directory) {
				await find(artifact, subpath);
			} else if (
				name.endsWith(".nu") &&
				(patterns.length === 0 ||
					patterns.some((pattern) => pattern.test(subpath)))
			) {
				tests.push(subpath);
			}
		}
		for (let start = 0; start < tests.length; start += batchSize) {
			batches.push({
				directory: path,
				tests: tests.slice(start, start + batchSize),
			});
		}
	};
	await find(testsDirectory, "");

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
		return readResults(removeColors(text));
	};

	// Run each batch, and run its failed tests again in a command that is unique to this run, because a batch's result is cached with its failures, so that a test that failed once does not fail until its inputs change.
	const run = `${Date.now()}`;
	const failed: Record<string, string> = {};
	let passed = 0;
	let skipped = 0;
	const runBatch = async ({ directory, tests }: Batch) => {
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

/** Build Tangram, the test runner, the test supervisor, and the client extensions on the host, and output the executables in bin and the extensions in lib. */
const buildIntegration = async (arg: {
	host: string;
	pyo3Config: tg.File;
	root: string;
}) => {
	const { host, pyo3Config, root } = arg;
	const linker = `CARGO_TARGET_${rustTriple(host).toUpperCase().replaceAll("-", "_")}_LINKER`;

	const sdk: std.sdk.Arg = { linker: "mold" };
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
		profile: "debug",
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

type UvLock = {
	package: Array<{
		dependencies?: Array<{ name: string }>;
		name: string;
		wheels?: Array<{ hash: string; url: string }>;
	}>;
};
