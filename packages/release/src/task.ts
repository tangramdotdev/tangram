import { AsyncLocalStorage } from "node:async_hooks";

/** The label of the task that the current code runs in, which prefixes every line that it and its subprocesses print. */
const storage = new AsyncLocalStorage<string>();

/** Run a step of the release under a label, printing when it starts and how it ended, with every line that it prints prefixed with the label. */
export const task = async <T>(
	label: string,
	action: string,
	f: () => Promise<T>,
): Promise<T> => {
	const started = Date.now();
	const status = (message: string) => {
		writeLine(2, `${labelText(2, label)} ${message}`);
	};
	status(action);
	let output: T;
	try {
		output = await storage.run(label, f);
	} catch (error) {
		status(`${color(2, "✗", "31")} ${action} (${elapsed(started)})`);
		throw error;
	}
	status(`${color(2, "✓", "32")} ${action} (${elapsed(started)})`);

	return output;
};

/** Wait for every step, and then fail with the first failure, so that no step is left running. */
export const all = async (promises: Array<Promise<unknown>>) => {
	const results = await Promise.allSettled(promises);
	for (const result of results) {
		if (result.status === "rejected") {
			throw result.reason;
		}
	}
};

/** Print a line of the release's output, prefixed with the label of the current task. */
export const info = (message: string) => {
	for (const line of message.split("\n")) {
		output(1, line);
	}
};

/** Print a line of the release's diagnostics, prefixed with the label of the current task. */
export const warn = (message: string) => {
	for (const line of message.split("\n")) {
		output(2, line);
	}
};

/** Print a line to standard output or standard error, prefixed with the label of the current task if there is one. */
export const output = (fd: 1 | 2, line: string) => {
	const label = storage.getStore();
	const text = line.replace(/\r/g, "");
	writeLine(fd, label === undefined ? text : `${labelText(fd, label)} ${text}`);
};

/** Copy a stream of a subprocess's output to standard output or standard error line by line, prefixed with the label of the current task. */
export const forward = async (
	stream: ReadableStream<Uint8Array>,
	fd: 1 | 2,
) => {
	const decoder = new TextDecoder();
	let pending = "";
	for await (const chunk of stream) {
		pending += decoder.decode(chunk, { stream: true });
		const lines = pending.split("\n");
		pending = lines.pop()!;
		for (const line of lines) {
			output(fd, line);
		}
	}
	pending += decoder.decode();
	if (pending.length > 0) {
		output(fd, pending);
	}
};

const writeLine = (fd: 1 | 2, line: string) => {
	const stream = fd === 1 ? process.stdout : process.stderr;
	stream.write(`${line}\n`);
};

const elapsed = (started: number) =>
	`${((Date.now() - started) / 1000).toFixed(2)}s`;

const labelText = (fd: 1 | 2, label: string) => {
	const colors = ["36", "35", "34", "33", "92", "94"];
	let hash = 0;
	for (const character of label) {
		hash = (hash * 31 + character.codePointAt(0)!) >>> 0;
	}
	return color(fd, `[${label}]`, `1;${colors[hash % colors.length]}`);
};

const color = (fd: 1 | 2, text: string, code: string) => {
	const stream = fd === 1 ? process.stdout : process.stderr;
	const enabled =
		stream.isTTY === true &&
		process.env.NO_COLOR === undefined &&
		process.env.TERM !== "dumb";
	return enabled ? `\x1b[${code}m${text}\x1b[0m` : text;
};
