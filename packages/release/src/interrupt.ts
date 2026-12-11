/** The cleanups to run when the release is interrupted, in the order that they were registered. */
const cleanups = new Set<() => void>();

/** Whether the signal handlers are installed. */
let installed = false;

/** Run a function, and run a synchronous cleanup if SIGINT or SIGTERM interrupts the release before the function returns, such as removing files that hold keys. The function's own cleanup runs when it returns or throws. */
export const withCleanup = async <T>(
	cleanup: () => void,
	f: () => Promise<T>,
): Promise<T> => {
	install();
	cleanups.add(cleanup);
	try {
		return await f();
	} finally {
		cleanups.delete(cleanup);
	}
};

/** Install the handlers of SIGINT and SIGTERM, which send the signal to every process that the release started, run the registered cleanups, the latest first, and exit with the signal's status. A signal that is sent to the release alone, and not to its process group as a terminal does, would otherwise leave a compilation running. */
export const install = () => {
	if (installed) {
		return;
	}
	installed = true;
	const signals = [
		["SIGINT", 130],
		["SIGTERM", 143],
	] as const;
	for (const [signal, status] of signals) {
		process.on(signal, () => {
			for (const pid of descendants()) {
				try {
					process.kill(pid, signal);
				} catch {
					// Signal the remaining processes.
				}
			}
			for (const cleanup of [...cleanups].reverse()) {
				try {
					cleanup();
				} catch {
					// Run the remaining cleanups.
				}
			}
			process.exit(status);
		});
	}
};

/** Get the processes that descend from the release, from the nearest to the furthest. */
const descendants = () => {
	const output = Bun.spawnSync(["ps", "-A", "-o", "pid=,ppid="]);
	const children = new Map<number, Array<number>>();
	for (const line of output.stdout.toString().split("\n")) {
		const [pid, parent] = line.trim().split(/\s+/).map(Number);
		if (pid === undefined || parent === undefined || pid === output.pid) {
			continue;
		}
		children.set(parent, [...(children.get(parent) ?? []), pid]);
	}
	const pids = [...(children.get(process.pid) ?? [])];
	for (const pid of pids) {
		pids.push(...(children.get(pid) ?? []));
	}

	return pids;
};
