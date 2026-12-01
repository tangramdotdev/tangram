/**
 * The release tests' helpers. Each test runs the real release program in a fake repository, against a temporary Tangram server, with stand-ins for the packaging builds, the signing, and the services that publishing writes to.
 *
 * The tests run the `tangram` executable at the path in `TANGRAM_RELEASE_TEST_TANGRAM`, or else the one on the path. They start a server with it in a temporary directory, and put it first on the path as `tangram` and `tg`, so that the release program runs it too.
 */
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { sha256File, type } from "../src/file.ts";
import { type Registry, type GithubRelease, load } from "./services.ts";

/** The repository that holds the release program. */
const repository = path.resolve(import.meta.dir, "../../..");

/** The files of the repository that the fake repository copies. */
const copies = [
	"packages/release/sparkle.tg.ts",
	"packages/release/tangram.ts",
	"rust-toolchain.toml",
	"scripts/context.tg.ts",
	"scripts/task.tg.ts",
	"scripts/version.py",
];

/** The time that a test may take. */
export const timeout = 60_000;

/** A test's environment: its temporary directory, its server, its fake repository, and the environment that runs the release. */
export type Context = {
	env: Record<string, string>;
	path: string;
	temporary: string;
};

/** The output of a command. */
export type Output = {
	exitCode: number;
	stderr: string;
	stdout: string;
};

/** What the release has published to the stand-ins: the checksum of every file in the bucket, the GitHub releases, the container registry, and the commits of the AUR repository. */
export type Published = {
	aur: Array<string>;
	bucket: Record<string, string>;
	github: Record<string, GithubRelease>;
	registry: Registry;
};

export type Options = {
	/** Change the fake repository before its commit is tagged. */
	edit?: (path: string) => Promise<void>;
};

/** Run a test with a temporary server, a fake repository tagged v1.0.0, and stand-ins for publishing, and clean up afterwards. */
export const withRelease = async (
	f: (context: Context) => Promise<void>,
	options: Options = {},
) => {
	const temporary = await fs.realpath(
		await fs.mkdtemp(path.join(os.tmpdir(), "tangram-release-test-")),
	);
	const stops: Array<() => Promise<void>> = [];
	try {
		const env = await environment(temporary);
		stops.push(await startServer(temporary, env));
		stops.push(await startBucket(temporary, env));
		const repositoryPath = path.join(temporary, "repository");
		await fixture(repositoryPath, env, options);
		await f({ env, path: repositoryPath, temporary });
	} finally {
		for (const stop of stops.reverse()) {
			await stop();
		}
		await removeTree(temporary);
	}
};

/** Run the release in a directory with arguments. */
export const release = (context: Context, args: Array<string>, cwd?: string) =>
	run(["tg", "run", ".#release", "--", ...args], {
		cwd: cwd ?? context.path,
		env: context.env,
	});

/** Run a command, and get its exit code and output. */
export const run = async (
	command: Array<string>,
	options: { cwd: string; env: Record<string, string> },
): Promise<Output> => {
	const subprocess = Bun.spawn(command, {
		cwd: options.cwd,
		env: options.env,
		stderr: "pipe",
		stdin: "ignore",
		stdout: "pipe",
	});
	const [stdout, stderr, exitCode] = await Promise.all([
		new Response(subprocess.stdout).text(),
		new Response(subprocess.stderr).text(),
		subprocess.exited,
	]);
	return { exitCode, stderr, stdout };
};

/** Run a command, and fail if it fails. */
export const check = async (
	command: Array<string>,
	options: { cwd: string; env: Record<string, string> },
) => {
	const output = await run(command, options);
	if (output.exitCode !== 0) {
		throw new Error(
			`${command.join(" ")} failed with exit code ${output.exitCode}\n${output.stderr}`,
		);
	}
	return output.stdout.trim();
};

/** Run a command in the fake repository, or another directory, and get its standard output, failing if it fails. */
export const stdout = (
	context: Context,
	command: Array<string>,
	cwd?: string,
) => check(command, { cwd: cwd ?? context.path, env: context.env });

/** Commit every change in the fake repository. */
export const commit = async (
	context: Context,
	message: string,
	cwd?: string,
) => {
	await check(["git", "add", "--all"], {
		cwd: cwd ?? context.path,
		env: context.env,
	});
	await check(["git", "commit", "-qm", message], {
		cwd: cwd ?? context.path,
		env: context.env,
	});
};

/** Get the commit of the fake repository. */
export const head = (context: Context, cwd?: string) =>
	check(["git", "rev-parse", "HEAD"], {
		cwd: cwd ?? context.path,
		env: context.env,
	});

/** Get the source revision of the fake repository, as the release computes it. */
export const revision = (context: Context) =>
	check(["python3", "scripts/version.py"], {
		cwd: context.path,
		env: context.env,
	});

/** Get the release target of this machine. */
export const hostTarget = () => {
	const architecture = process.arch === "arm64" ? "aarch64" : "x86_64";
	return process.platform === "darwin"
		? `${architecture}-darwin`
		: `${architecture}-linux-gnu`;
};

/** Read a file of the fake repository. */
export const read = (context: Context, name: string) =>
	Bun.file(path.join(context.path, name)).text();

/** Check whether a file of the fake repository exists. */
export const exists = async (context: Context, name: string) =>
	(await type(path.join(context.path, name))) !== undefined;

/** Get the directory of the stand-ins' state. */
export const state = (context: Context) =>
	path.join(context.temporary, "state");

/** Get what the release has published to the stand-ins. */
export const published = async (context: Context): Promise<Published> => {
	const directory = state(context);
	const bucket: Record<string, string> = {};
	const bucketPath = path.join(directory, "bucket");
	for (const entry of (
		await fs.readdir(bucketPath, { recursive: true })
	).sort()) {
		const file = path.join(bucketPath, entry);
		if ((await type(file)) === "file") {
			bucket[entry] = await sha256File(file);
		}
	}
	const log = await check(["git", "log", "--format=%H", "master"], {
		cwd: path.join(directory, "aur.git"),
		env: context.env,
	}).catch(() => "");
	const aur = log.split("\n").filter((line) => line.length > 0);
	const github = await load<Record<string, GithubRelease>>(
		path.join(directory, "github.json"),
		{},
	);
	const registry = await load<Registry>(path.join(directory, "registry.json"), {
		images: {},
		indexes: {},
		pushed: {},
	});
	return { aur, bucket, github, registry };
};

/** Create the environment of a test: the stand-ins and the tangram executable first on the path, the server's config and directory, an AUR repository, and Git configuration that commits without signing. */
const environment = async (temporary: string) => {
	// Find the tangram executable.
	const tangram =
		process.env.TANGRAM_RELEASE_TEST_TANGRAM ?? Bun.which("tangram");
	if (tangram === null) {
		throw new Error(
			"expected tangram on the path or TANGRAM_RELEASE_TEST_TANGRAM",
		);
	}

	// Put tangram, tg, and the cf, gh, and docker stand-ins on the path.
	const state = path.join(temporary, "state");
	const bin = path.join(temporary, "bin");
	await fs.mkdir(bin, { recursive: true });
	await fs.mkdir(state, { recursive: true });
	await fs.symlink(path.resolve(tangram), path.join(bin, "tangram"));
	await fs.symlink(path.resolve(tangram), path.join(bin, "tg"));
	const services = path.join(import.meta.dir, "services.ts");
	for (const command of ["cf", "docker", "gh"]) {
		const script = path.join(bin, command);
		await Bun.write(
			script,
			`#!/bin/sh\nexec bun '${services}' '${state}' ${command} "$@"\n`,
		);
		await fs.chmod(script, 0o755);
	}

	// Create the AUR repository that publishing clones and pushes to.
	const aur = path.join(state, "aur.git");
	await check(["git", "init", "-q", "--bare", "--initial-branch=master", aur], {
		cwd: temporary,
		env: process.env as Record<string, string>,
	});

	// Inherit the environment without the variables that select a server.
	const env: Record<string, string> = {};
	for (const [key, value] of Object.entries(process.env)) {
		if (
			value !== undefined &&
			!key.startsWith("TANGRAM_") &&
			!key.startsWith("GIT_CONFIG_")
		) {
			env[key] = value;
		}
	}
	env.PATH = `${bin}:${process.env.PATH ?? ""}`;
	env.TANGRAM_CONFIG = path.join(temporary, "config.json");
	env.TANGRAM_DIRECTORY = path.join(temporary, "server");
	const entries = [
		[
			`url.file://${aur}.insteadOf`,
			"ssh://aur@aur.archlinux.org/tangramdotdev-bin.git",
		],
		["commit.gpgsign", "false"],
		["core.fsmonitor", "false"],
		["tag.gpgsign", "false"],
		["user.email", "test@example.com"],
		["user.name", "test"],
	];
	env.GIT_CONFIG_COUNT = `${entries.length}`;
	for (const [index, [key, value]] of entries.entries()) {
		env[`GIT_CONFIG_KEY_${index}`] = key!;
		env[`GIT_CONFIG_VALUE_${index}`] = value!;
	}
	return env;
};

/** Start a Tangram server in the test's directory, and get a function that stops it. */
const startServer = async (temporary: string, env: Record<string, string>) => {
	const config = {
		advanced: { disable_version_check: true },
		remotes: {},
	};
	await Bun.write(env.TANGRAM_CONFIG!, JSON.stringify(config));
	await check(["tangram", "server", "start"], { cwd: temporary, env });
	return async () => {
		await check(["tangram", "server", "stop"], { cwd: temporary, env });
	};
};

/** Serve the package bucket of the stand-ins over HTTP, and get a function that stops the server. */
const startBucket = async (temporary: string, env: Record<string, string>) => {
	const bucket = path.join(temporary, "state", "bucket");
	await fs.mkdir(bucket, { recursive: true });
	const server = Bun.serve({
		fetch: async (request) => {
			const key = decodeURIComponent(new URL(request.url).pathname).slice(1);
			const file = path.join(bucket, key);
			if (!file.startsWith(`${bucket}/`) || (await type(file)) !== "file") {
				return new Response("Not Found", { status: 404 });
			}
			return new Response(Bun.file(file));
		},
		hostname: "127.0.0.1",
		port: 0,
	});
	env.TANGRAM_PACKAGE_HOST = `http://127.0.0.1:${server.port}`;
	return async () => {
		await server.stop(true);
	};
};

/** Create the fake repository with the release program, whose packaging builds, image build, and signing stand in for the real ones, and commit and tag it v1.0.0. */
const fixture = async (
	repositoryPath: string,
	env: Record<string, string>,
	options: Options,
) => {
	// Write the files.
	const files: Record<string, string> = {
		".gitignore": "/release\n/target\n__pycache__\n",
		"Cargo.toml": '[workspace.package]\nversion = "0.0.0"\n',
		"build.tg.ts": await Bun.file(
			path.join(import.meta.dir, "fixture/build.tg.ts"),
		).text(),
		"packages/release/build.tg.ts": await Bun.file(
			path.join(import.meta.dir, "fixture/release.tg.ts"),
		).text(),
		"source.txt": "source",
		"tangram.ts":
			'import release_ from "./packages/release";\n\nexport const release = async (...args: Array<string>) => {\n\tawait release_(...args);\n};\n',
	};
	for (const name of copies) {
		files[name] = await Bun.file(path.join(repository, name)).text();
	}
	const sources = path.join(repository, "packages/release/src");
	for (const name of await fs.readdir(sources)) {
		files[`packages/release/src/${name}`] = await Bun.file(
			path.join(sources, name),
		).text();
	}
	const sign = await Bun.file(
		path.join(import.meta.dir, "fixture/sign.ts"),
	).text();
	files["packages/release/src/sign.ts"] = sign.replaceAll('"../../src/', '"./');
	for (const [name, contents] of Object.entries(files)) {
		await fs.mkdir(path.dirname(path.join(repositoryPath, name)), {
			recursive: true,
		});
		await Bun.write(path.join(repositoryPath, name), contents);
	}
	await options.edit?.(repositoryPath);

	// Commit and tag the repository.
	const git = { cwd: repositoryPath, env };
	await check(["git", "init", "-q"], git);
	await check(["git", "add", "."], git);
	await check(["git", "commit", "-qm", "fixture"], git);
	await check(["git", "tag", "v1.0.0"], git);
};

const removeTree = async (directory: string) => {
	await check(["chmod", "-R", "u+rwx", directory], {
		cwd: os.tmpdir(),
		env: process.env as Record<string, string>,
	}).catch(() => {});
	await fs.rm(directory, { force: true, recursive: true });
};
