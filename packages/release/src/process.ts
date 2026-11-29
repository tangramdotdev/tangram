import { forward } from "./task.ts";

/** How to run a host command. */
export type Options = {
	/** Whether a nonzero exit code is an error, which is the default. */
	check?: boolean | undefined;

	/** The working directory, which defaults to the repository's root, the working directory of the release. */
	cwd?: string | undefined;

	/** Variables to set in the environment, or to remove from it with undefined. */
	env?: Record<string, string | undefined> | undefined;

	/** Capture standard error, instead of printing it with the task's label. */
	stderr?: "capture" | "forward" | undefined;

	/** What to give the command on standard input, which is nothing by default. */
	stdin?: string | Uint8Array | "inherit" | undefined;

	/** Capture standard output, which is the default, print it with the task's label, ignore it, or write it to a file descriptor. */
	stdout?: "capture" | "forward" | "ignore" | number | undefined;

	/** The time in milliseconds after which the command is killed. */
	timeout?: number | undefined;
};

/** The result of a host command. */
export type Output = {
	bytes: Uint8Array;
	exitCode: number;
	stderr: string;
	stdout: string;
};

/** Run a host command, and get its captured output. */
export const run = async (
	command: Array<string>,
	options: Options = {},
): Promise<Output> => {
	// Spawn the command.
	const env = environment(options.env);
	const stdin =
		options.stdin === undefined
			? "ignore"
			: options.stdin === "inherit"
				? "inherit"
				: typeof options.stdin === "string"
					? new TextEncoder().encode(options.stdin)
					: options.stdin;
	const stdout =
		options.stdout === undefined || options.stdout === "capture"
			? "pipe"
			: options.stdout === "forward"
				? "pipe"
				: options.stdout;
	let subprocess;
	try {
		subprocess = Bun.spawn(command, {
			...(options.cwd === undefined ? {} : { cwd: options.cwd }),
			env,
			stderr: "pipe",
			stdin,
			stdout,
			...(options.timeout === undefined ? {} : { timeout: options.timeout }),
		});
	} catch (error) {
		throw new Error(`failed to run ${command[0]}`, { cause: error });
	}

	// Collect or print the output.
	const capture = async (stream: ReadableStream<Uint8Array>) =>
		new Uint8Array(await new Response(stream).arrayBuffer());
	const stdoutStream = subprocess.stdout as
		| ReadableStream<Uint8Array>
		| undefined
		| number;
	const stdoutPromise =
		stdoutStream instanceof ReadableStream
			? options.stdout === "forward"
				? forward(stdoutStream, 1).then(() => new Uint8Array())
				: capture(stdoutStream)
			: Promise.resolve(new Uint8Array());
	const stderrPromise =
		options.stderr === "capture"
			? capture(subprocess.stderr)
			: forward(subprocess.stderr, 2).then(() => new Uint8Array());
	const [bytes, stderrBytes, exitCode] = await Promise.all([
		stdoutPromise,
		stderrPromise,
		subprocess.exited,
	]);
	const decoder = new TextDecoder();
	const output = {
		bytes,
		exitCode,
		stderr: decoder.decode(stderrBytes),
		stdout: decoder.decode(bytes),
	};

	// Check the exit code.
	if ((options.check ?? true) && exitCode !== 0) {
		const detail =
			options.stderr === "capture" && output.stderr.trim().length > 0
				? `: ${output.stderr.trim()}`
				: "";
		throw new Error(
			`${commandName(command)} failed with exit code ${exitCode}${detail}`,
		);
	}

	return output;
};

/** Run a host command, and get its standard output without its surrounding whitespace. */
export const text = async (command: Array<string>, options: Options = {}) => {
	const output = await run(command, { ...options, stdout: "capture" });

	return output.stdout.trim();
};

/** Run a host command, printing its output with the task's label. */
export const exec = async (command: Array<string>, options: Options = {}) => {
	await run(command, { ...options, stdout: "forward" });
};

/** Check whether a program is on the path. */
export const which = (name: string) => Bun.which(name) !== null;

const environment = (overrides: Options["env"]) => {
	const env: Record<string, string> = {};
	for (const [key, value] of Object.entries(process.env)) {
		if (value !== undefined) {
			env[key] = value;
		}
	}
	for (const [key, value] of Object.entries(overrides ?? {})) {
		if (value === undefined) {
			delete env[key];
		} else {
			env[key] = value;
		}
	}
	return env;
};

const commandName = (command: Array<string>) => {
	const words = command.slice(0, 3).filter((word) => !word.startsWith("-"));
	return words.join(" ");
};
