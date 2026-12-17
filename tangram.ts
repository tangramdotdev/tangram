import * as project from "./build.tg.ts";
import { repositoryRoot } from "./scripts/root.tg.ts";
import * as javascriptClient from "./packages/clients/javascript";
import * as pythonClient from "./packages/clients/python";
import * as javascript from "./packages/javascript";
import * as python from "./packages/python";
import * as release_ from "./packages/release";
import * as tests from "./packages/tests";
import * as vscode from "./packages/vscode";
import { context } from "./scripts/context.tg.ts";
import { task } from "./scripts/task.tg.ts";

export { build as default, cli as tg };

/** Build an environment for tg run --build, or run a command in it directly. */
export const env = async (...args: string[]) => {
	if (args.length === 0) return project.env();
	const { cwd, env } = await context(".", args.slice(0, 1));
	const command = args[0] === "--bootstrap" ? args.slice(1) : args;
	await tg.run`exec "$@"`
		.executable("sh")
		.args(["--", ...command])
		.cwd(cwd)
		.env(env);
};

const packages = [
	javascriptClient,
	pythonClient,
	javascript,
	python,
	release_,
	tests,
	vscode,
];

/** Parse only leading build flags so the CLI receives the rest of its arguments unchanged. */
const parse = (args: string[], run = false) => {
	let dev = run;
	let targetDir = run ? "target" : undefined;
	let bootstrap = false;
	let unwrapped = false;
	let allFeatures = false;
	let disableDefaultFeatures = false;
	const features: string[] = [];
	while (args.length) {
		const flag = args.shift()!;
		if (flag === "--bootstrap") bootstrap = true;
		else if (flag === "--dev") dev = true;
		else if (flag === "--unwrapped") unwrapped = true;
		else if (flag === "--all-features") allFeatures = true;
		else if (flag === "--no-default-features") disableDefaultFeatures = true;
		else if (
			flag === "--features" ||
			flag.startsWith("--features=") ||
			flag.startsWith("-F")
		) {
			const value =
				flag === "--features" || flag === "-F"
					? args.shift()
					: flag.replace(/^(--features=|-F=?)/, "");
			const names = value?.split(/[,\s]+/).filter(Boolean);
			if (!names?.length || value?.startsWith("-"))
				throw new Error(`expected a feature list after ${flag}`);
			features.push(...names);
		} else if (flag === "--target-dir") {
			targetDir = args.shift();
			if (!targetDir || targetDir.startsWith("--"))
				throw new Error("expected a path after --target-dir");
		} else if (run) {
			if (flag !== "--") args.unshift(flag);
			break;
		} else throw new Error(`unknown build flag ${flag}`);
	}
	// An explicit feature selection takes precedence over the development default.
	if (dev && !disableDefaultFeatures && features.length === 0)
		allFeatures = true;
	return {
		allFeatures,
		bootstrap,
		dev,
		disableDefaultFeatures,
		features,
		unwrapped,
		...(targetDir ? { targetDir } : {}),
	};
};

export const check = async (...args: Array<string>) => {
	await checkRust(...args);
	await checkPackages(...args);
};

const checkPackages = async (...args: string[]) => {
	await Promise.all([
		...packages.map((pkg) => pkg.check(...args)),
		checkScripts(...args),
	]);
};

export const checkRust = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`cargo clippy --all-features --all-targets --workspace`
		.cwd(cwd)
		.env(env);
};

const checkScripts = async (...args: string[]) => {
	const { cwd, env, js } = await context(".", args);
	await task(
		"scripts",
		"check",
		tg.run`${js("oxlint")} tangram.ts build.tg.ts packages/release/*.tg.ts scripts/canary.ts scripts/*.tg.ts packages/*/tangram.ts packages/clients/*/tangram.ts scripts/*/tangram.ts && uv run --locked python -m ruff check scripts/*.py`
			.cwd(cwd)
			.env(env),
	);
};

export const format = async (...args: string[]) => {
	await formatRust(...args);
	await formatPackages(...args);
};

const formatPackages = async (...args: string[]) => {
	await Promise.all([
		...packages.map((pkg) => pkg.format(...args)),
		formatScripts(...args),
	]);
};

export const formatRust = async (...args: string[]) => {
	const { cwd, env } = await context(".", args);
	await task("rust", "format", tg.run`cargo fmt --all`.cwd(cwd).env(env));
};

const formatScripts = async (...args: string[]) => {
	const { cwd, env, js } = await context(".", args);
	await task(
		"scripts",
		"format",
		tg.run`${js("oxfmt")} --write tangram.ts build.tg.ts packages/release/*.tg.ts scripts/canary.ts scripts/*.tg.ts packages/*/tangram.ts packages/clients/*/tangram.ts scripts/*/tangram.ts && uv run --locked python -m ruff format scripts/*.py`
			.cwd(cwd)
			.env(env),
	);
};

export const build = (...args: string[]) => project.cli(parse(args));

export const canary = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`bun scripts/canary.ts "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const clean = async () => {
	const cwd = await repositoryRoot();
	await tg.run`rm -rf .tangram node_modules target`.cwd(cwd);
};

const cli = async (...args: string[]) => {
	const options = parse(args, true);
	const { cwd, env } = await context(
		".",
		options.bootstrap ? ["--bootstrap"] : [],
	);
	const output = await project.cli(options);
	await tg.run`exec "${output}/bin/tangram" -c .config/tangram/config.json -d .tangram "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

/** Build the container image with Tangram and load it into Docker. With `--bootstrap-and-monkey-patch [<image>]`, build the CLI with Cargo alone instead, and replace the executable of an existing image with it, which is the published image by default. */
export const image = async (...args_: Array<string>) => {
	const { cwd, env } = await context(".", args_);
	const index = args_.indexOf("--bootstrap-and-monkey-patch");
	if (index === -1) {
		await tg.run`bun packages/release/src/release.ts image build "$@"`
			.executable("sh")
			.args(["--", ...args_])
			.cwd(cwd)
			.env(env);
		return;
	}

	// Take the image that follows the flag, if there is one, as the image whose executable to replace.
	const next = args_[index + 1];
	const base = next !== undefined && !next.startsWith("--") ? [next] : [];
	const args = [
		"--bootstrap",
		...base.flatMap((image) => ["--base", image]),
		...args_.slice(0, index),
		...args_.slice(index + 1 + base.length),
	];
	await tg.run`nu scripts/image.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const imagePush = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`revision=$(python3 scripts/version.py) && docker push ghcr.io/tangramdotdev/tangram:"$revision" "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const imagePublish = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`bun packages/release/src/release.ts image publish "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const install = async (...args: Array<string>) => {
	const { cwd, env } = await context(".", args);
	await tg.run`nu scripts/install.nu "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const release = async (...args: Array<string>) => {
	await release_.default(...args);
};

export const test = async (...args: Array<string>) => {
	const flags = args.filter((arg) => arg === "--bootstrap");
	await javascriptClient.test(...flags);
	await pythonClient.test(...flags);
	await testRust(...flags);
	await tests.test(...args);
};

export const testRust = async (...args_: Array<string>) => {
	const { cwd, env } = await context(".", args_);
	const args = args_.filter((arg) => arg !== "--bootstrap");
	await tg.run`cargo nextest run --all-features --no-fail-fast --workspace "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};
