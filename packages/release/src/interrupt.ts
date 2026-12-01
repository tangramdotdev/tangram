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

/** Install the handlers of SIGINT and SIGTERM, which run the registered cleanups, the latest first, and exit with the signal's status. */
const install = () => {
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
