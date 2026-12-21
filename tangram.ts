import * as project from "./build.tg.ts";
import { repositoryRoot } from "./scripts/root.tg.ts";
import * as javascriptClient from "./packages/clients/javascript";
import * as pythonClient from "./packages/clients/python";
import * as javascript from "./packages/javascript";
import * as python from "./packages/python";
import release, * as releasePackage from "./packages/release";
import * as tests from "./packages/tests";
import * as vscode from "./packages/vscode";
import { context, script, tools } from "./scripts/context.tg.ts";
import { task } from "./scripts/task.tg.ts";

export const metadata = { name: "tangram", run: "tangram" };

export { self as default, cli as tg, release };

const flags = <T extends tg.Value>(
	args: string[] | tg.Args<T>,
): args is string[] => args.every((arg) => typeof arg === "string");

/** Build an environment for tg run --build, or run a command in it directly. */
export const shell = async (...args: string[] | tg.Args<project.ShellArg>) => {
	if (!flags(args)) return project.shell(...args);
	if (args.length === 0) return project.shell();
	const bootstrap = args[0] === "--bootstrap";
	if (bootstrap) args.shift();
	const executable = args.shift();
	if (!executable)
		throw new Error("expected a command to run in the environment");
	await tg.run({
		args,
		cwd: await repositoryRoot(),
		env: await tools.shell(bootstrap),
		executable,
	});
};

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
	return {
		...(allFeatures ? { allFeatures } : {}),
		bootstrap,
		dev,
		disableDefaultFeatures,
		features,
		unwrapped,
		...(targetDir ? { targetDir } : {}),
	};
};

const scriptFiles =
	"tangram.ts build.tg.ts packages/release/*.tg.ts scripts/canary.ts scripts/*.tg.ts packages/*/tangram.ts packages/clients/*/tangram.ts scripts/*/tangram.ts";

export const check = async (...args: string[]) => {
	await checkRust(...args);
	await Promise.all(tasks.map((task) => task.check(...args)));
};

export const checkRust = async (...args: string[]) => {
	const { cwd, env } = await context(".", args, tools.allFeatures);
	await tg.run({
		args: ["clippy", "--all-features", "--all-targets", "--workspace"],
		cwd,
		env,
		executable: "cargo",
	});
};

const scriptTools = [tools.javascript, tools.pythonChecks];

const checkScripts = async (...args: string[]) => {
	const { cwd, env, js } = await context(".", args, scriptTools);
	await task(
		"scripts",
		"check",
		tg.run`${js("oxlint")} ${scriptFiles} && python -m ruff check scripts/*.py`
			.cwd(cwd)
			.env(env),
	);
};

export const format = async (...args: string[]) => {
	await formatRust(...args);
	await Promise.all(tasks.map((task) => task.format(...args)));
};

export const formatRust = async (...args: string[]) => {
	const { cwd, env } = await context(".", args, tools.cargo);
	await task(
		"rust",
		"format",
		tg.run({ args: ["fmt", "--all"], cwd, env, executable: "cargo" }),
	);
};

const formatScripts = async (...args: string[]) => {
	const { cwd, env, js } = await context(".", args, scriptTools);
	await task(
		"scripts",
		"format",
		tg.run`${js("oxfmt")} --write ${scriptFiles} && python -m ruff format scripts/*.py`
			.cwd(cwd)
			.env(env),
	);
};

const tasks = [
	javascriptClient,
	pythonClient,
	javascript,
	python,
	releasePackage,
	tests,
	vscode,
	{ check: checkScripts, format: formatScripts },
];

export const self = (...args: string[] | tg.Args<project.CliArg>) =>
	flags(args) ? project.cli(parse(args)) : project.cli(...args);

export const canary = script("bun", "scripts/canary.ts", [
	tools.bun,
	tools.python,
]);

export const clean = async () => {
	await tg.run({
		args: ["-rf", ".tangram", "node_modules", "target"],
		cwd: await repositoryRoot(),
		executable: "rm",
	});
};

const cli = async (...args: string[]) => {
	const options = parse(args, true);
	const output = await self(options);
	await tg.run({
		args: ["-c", ".config/tangram/config.json", "-d", ".tangram", ...args],
		cwd: await repositoryRoot(),
		env: await tools.shell(options.bootstrap),
		executable: { artifact: output, path: "bin/tangram" },
	});
};

const bootstrapImage = script("nu", "scripts/image.nu", tools.nu);

/** Build and load the container image. With `--bootstrap-and-monkey-patch [<image>]`, replace the CLI in the supplied or published image with a host Cargo build. */
export const image = async (...args: string[]) => {
	const index = args.indexOf("--bootstrap-and-monkey-patch");
	if (index === -1) return release("image", "build", ...args);

	// The optional base image immediately follows the flag.
	const base = args[index + 1];
	if (base && !base.startsWith("--")) args[index] = "--base";
	else args.splice(index, 1);
	if (!args.includes("--bootstrap")) args.unshift("--bootstrap");
	await bootstrapImage(...args);
};

export const imagePush = async (...flags: string[]) => {
	const { args, cwd, env } = await context(".", flags, tools.python);
	await tg.run`revision=$(python3 scripts/version.py) && docker push ghcr.io/tangramdotdev/tangram:"$revision" "$@"`
		.executable("sh")
		.args(["--", ...args])
		.cwd(cwd)
		.env(env);
};

export const imagePublish = (...args: string[]) =>
	release("image", "publish", ...args);

export const install = script("nu", "scripts/install.nu", [
	tools.allFeatures,
	tools.nu,
	tools.python,
]);

export const test = async (...args: string[]) => {
	const flags = args.filter((arg) => arg === "--bootstrap");
	await javascriptClient.test(...flags);
	await pythonClient.test(...flags);
	await testRust(...flags);
	await tests.test(...args);
};

export const testRust = async (...flags: string[]) => {
	const { args, cwd, env } = await context(".", flags, [
		tools.allFeatures,
		tools.nextest,
	]);
	await tg.run({
		args: [
			"nextest",
			"run",
			"--all-features",
			"--no-fail-fast",
			"--workspace",
			...args,
		],
		cwd,
		env,
		executable: "cargo",
	});
};
