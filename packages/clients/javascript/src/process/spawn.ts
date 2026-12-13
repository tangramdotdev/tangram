import { readError, readOutcome, readOutput } from "../file/xattrs.ts";
import * as tg from "../index.ts";
import { Connection } from "./attach.ts";
import * as stdio from "./stdio.ts";

export let builder = (...args: any): any => {
	if (
		typeof args[0] === "function" &&
		!(args[0] instanceof tg.Command.Builder)
	) {
		let command = tg.Command.javascriptArg(args[0], args.slice(1)).then(
			(command) => ({
				command,
			}),
		);
		return new tg.Process.Builder("spawn", command);
	} else if (Array.isArray(args[0]) && "raw" in args[0]) {
		let strings = args[0] as TemplateStringsArray;
		let placeholders = args.slice(1);
		let template = tg.template(strings, ...placeholders);
		let executable = tg.process.env.SHELL ?? "sh";
		tg.assert(tg.Command.Arg.Executable.is(executable));
		let arg = {
			executable,
			args: ["-c", template],
		};
		return new tg.Process.Builder("spawn", arg);
	} else {
		return new tg.Process.Builder("spawn", ...args);
	}
};

export let spawnArg = async (
	...args: tg.Args<tg.Process.Arg>
): Promise<{
	arg: tg.Process.Spawn.Arg;
	options: tg.Referent.Options;
}> => {
	let resolved = await Promise.all(args.map(tg.resolve));
	let arg = await tg.Process.argResolved(...resolved);
	let sandbox = normalizeSandbox(sandboxArgFromResolved(arg));
	let defaults =
		sandbox === undefined
			? [{ cwd: tg.process.cwd, env: { ...tg.process.env } }]
			: [];
	arg = await tg.Process.argResolved(...defaults, ...resolved);
	return await spawnArgFromResolvedWithSandbox(arg, sandbox);
};

export let spawnArgFromResolved = async (
	arg: tg.Process.ArgObject,
): Promise<{
	arg: tg.Process.Spawn.Arg;
	options: tg.Referent.Options;
}> => {
	let sandbox = normalizeSandbox(sandboxArgFromResolved(arg));
	let defaults =
		sandbox === undefined
			? [{ cwd: tg.process.cwd, env: { ...tg.process.env } }]
			: [];
	arg = await tg.Process.argResolved(...defaults, arg);
	return await spawnArgFromResolvedWithSandbox(arg, sandbox);
};

let spawnArgFromResolvedWithSandbox = async (
	arg: tg.Process.ArgObject,
	sandbox: Exclude<tg.Process.Spawn.Arg["sandbox"], undefined> | undefined,
): Promise<{
	arg: tg.Process.Spawn.Arg;
	options: tg.Referent.Options;
}> => {
	if (sandbox !== undefined) {
		if (
			arg.executable !== undefined &&
			arg.executable === tg.process.env.SHELL
		) {
			arg.executable = "sh";
		}
	}

	let command_: tg.Command | tg.Command.ResolvedArg | undefined;
	let options: tg.Referent.Options = {};
	if (arg.command !== undefined && arg.command !== null) {
		if (
			typeof arg.command === "object" &&
			arg.command !== null &&
			"node" in arg.command
		) {
			command_ = arg.command.node;
			options = { ...arg.command.options };
		} else {
			command_ = arg.command;
		}
		if (command_ instanceof tg.Command) {
			options.tokens ??= {};
			tg.Authorization.Tokens.Data.inherit(
				options.tokens,
				command_.state.tokens,
			);
		}
	}
	if (arg.name !== undefined) {
		options.name = arg.name;
	}
	let executable: tg.Command.Arg.Executable | null | undefined;
	if (arg.executable !== undefined) {
		executable = arg.executable;
	}

	let checksum = arg.checksum;
	let processStdin: tg.Process.Stdio | undefined;
	let commandStdin: tg.Blob.Arg | null | undefined;
	if (arg.stdin !== undefined) {
		if (arg.stdin === null) {
			commandStdin = null;
		} else if (
			arg.stdin === "inherit" ||
			arg.stdin === "log" ||
			arg.stdin === "null" ||
			arg.stdin === "pipe" ||
			arg.stdin === "tty"
		) {
			processStdin = arg.stdin;
		} else {
			commandStdin = arg.stdin;
		}
	}
	let stdout = arg.stdout;
	let stderr = arg.stderr;
	let tty = arg.tty;

	let commandArgs: tg.Args<tg.Command.Arg> = [];
	if (command_ !== undefined) {
		commandArgs.push(command_);
	}
	if (arg.args !== undefined) {
		commandArgs.push({ args: arg.args });
	}
	if (arg.cwd !== undefined) {
		commandArgs.push({ cwd: arg.cwd });
	}
	if (arg.env !== undefined) {
		commandArgs.push({ env: arg.env });
	}
	if (executable !== undefined) {
		commandArgs.push({ executable });
	}
	if (arg.host !== undefined) {
		commandArgs.push({ host: arg.host });
	}
	if (arg.user !== undefined) {
		commandArgs.push({ user: arg.user });
	}
	if (commandStdin !== undefined) {
		commandArgs.push({ stdin: commandStdin });
	}
	let resolvedCommand = await tg.Command.arg(...commandArgs);
	let executable_: tg.Command.Executable;
	if (tg.Artifact.is(resolvedCommand.executable)) {
		executable_ = { artifact: resolvedCommand.executable, path: null };
	} else if (typeof resolvedCommand.executable === "string") {
		executable_ = { artifact: null, path: resolvedCommand.executable };
	} else if (
		resolvedCommand.executable !== undefined &&
		resolvedCommand.executable !== null
	) {
		executable_ = {
			artifact: resolvedCommand.executable.artifact ?? null,
			path: resolvedCommand.executable.path ?? null,
		};
	} else {
		throw new Error("cannot create a command without an executable");
	}
	let args = resolvedCommand.args ?? [];
	let cwd = resolvedCommand.cwd ?? null;
	let env = resolvedCommand.env ?? {};
	let host = resolvedCommand.host ?? null;
	let stdin =
		resolvedCommand.stdin === undefined || resolvedCommand.stdin === null
			? null
			: await tg.blob(resolvedCommand.stdin);
	let user = resolvedCommand.user ?? null;
	let objects = [
		...args.flatMap(tg.Command.Value.children),
		...globalThis.Object.entries(env).flatMap(([_, value]) =>
			tg.Command.Value.children(value),
		),
		...tg.Command.Executable.children(executable_),
		...(stdin === null ? [] : [stdin]),
	];
	await tg.Value.store(objects);
	let executableData = tg.Command.Executable.toData(executable_);
	let executableReferent: tg.Referent<tg.Command.Data.Executable> = {
		node: executableData,
		...(executable_.artifact === null
			? {}
			: { options: tg.Object.toReferent(executable_.artifact).options }),
	};
	let command: tg.Process.Spawn.CommandArg = {
		args: args.map(tg.Command.Value.toData),
		env: globalThis.Object.fromEntries(
			globalThis.Object.entries(env).map(([key, value]) => [
				key,
				tg.Command.Value.toData(value),
			]),
		),
		executable: executableReferent,
	};
	if (cwd !== null) {
		command.cwd = cwd;
	}
	if (host !== null) {
		command.host = host;
	}
	if (stdin !== null) {
		command.stdin = tg.Object.toReferent(stdin);
	}
	if (user !== null) {
		command.user = user;
	}
	let commandReferent: tg.Referent<
		tg.Process.Spawn.CommandArg | tg.Command.Id
	> = {
		node: command,
		options,
	};

	let debug =
		arg.debug === undefined || arg.debug === false
			? undefined
			: arg.debug === true
				? {}
				: arg.debug;
	let spawnArg: tg.Process.Spawn.Arg = {
		command: commandReferent,
		public: false,
		retry: false,
		stderr: stderr ?? "inherit",
		stdin: processStdin ?? "inherit",
		stdout: stdout ?? "inherit",
	};
	if (arg.cached !== undefined && arg.cached !== null) {
		spawnArg.cached = arg.cached;
	}
	if (arg.cache_location !== undefined) {
		spawnArg.cacheLocation = arg.cache_location;
	}
	if (checksum !== undefined) {
		spawnArg.checksum = checksum;
	}
	if (debug !== undefined) {
		spawnArg.debug = debug;
	}
	if (arg.location !== undefined) {
		spawnArg.location = arg.location;
	}
	if (sandbox !== undefined) {
		spawnArg.sandbox = sandbox;
	}
	if (tty !== undefined) {
		spawnArg.tty = tty;
	}

	return { arg: spawnArg, options };
};

let sandboxArgFromResolved = (
	arg: tg.Process.ArgObject,
): Pick<
	tg.Process.ArgObject,
	"cpu" | "memory" | "mounts" | "network" | "ports" | "sandbox"
> => {
	let output: Pick<
		tg.Process.ArgObject,
		"cpu" | "memory" | "mounts" | "network" | "ports" | "sandbox"
	> = {};
	if (arg.cpu !== undefined) {
		output.cpu = arg.cpu;
	}
	if (arg.memory !== undefined) {
		output.memory = arg.memory;
	}
	if (arg.mounts !== undefined) {
		output.mounts = arg.mounts;
	}
	if (arg.network !== undefined) {
		output.network = arg.network;
	}
	if (arg.ports !== undefined) {
		output.ports = arg.ports;
	}
	if (arg.sandbox !== undefined) {
		output.sandbox = arg.sandbox;
	}
	return output;
};

export let spawnUnsandboxed = async <O extends tg.Value = tg.Value>(
	arg: tg.Process.Spawn.Arg,
	options?: tg.Referent.Options | null,
): Promise<tg.Process<O>> => {
	let prepared = await prepareUnsandboxedCommand(arg);
	let spawnOutput = await tg.host.spawn({
		args: prepared.args,
		cwd: prepared.cwd,
		env: prepared.env,
		executable: prepared.executable,
		stderr: renderStdio(arg.stderr ?? "inherit", "stderr"),
		stdin: renderStdio(arg.stdin ?? "inherit", "stdin"),
		stdout: renderStdio(arg.stdout ?? "inherit", "stdout"),
	});
	let stdin = new tg.Process.Stdio.Writer({
		...(spawnOutput.stdin !== null ? { fd: spawnOutput.stdin } : {}),
		unavailable: spawnOutput.stdin === null,
		stream: "stdin",
	});
	let stdout = new tg.Process.Stdio.Reader({
		...(spawnOutput.stdout !== null ? { fd: spawnOutput.stdout } : {}),
		unavailable: spawnOutput.stdout === null,
		stream: "stdout",
	});
	let stderr = new tg.Process.Stdio.Reader({
		...(spawnOutput.stderr !== null ? { fd: spawnOutput.stderr } : {}),
		unavailable: spawnOutput.stderr === null,
		stream: "stderr",
	});
	let id = spawnOutput.pid;
	let stopper = await tg.host.stopperOpen();
	let promise = waitUnsandboxed(
		id,
		{
			stderr,
			stdin,
			stdout,
		},
		stopper,
		prepared.tempPath,
		prepared.outputPath,
	);
	return new tg.Process<O>({
		id,
		options: options ?? {},
		promise,
		stderr,
		stdin,
		stopper,
		stdout,
	});
};

export let waitUnsandboxed = async (
	pid: number,
	stdio: {
		stderr: tg.Process.Stdio.Reader;
		stdin: tg.Process.Stdio.Writer;
		stdout: tg.Process.Stdio.Reader;
	},
	stopper: tg.Host.Stopper,
	tempPath: string,
	outputPath: string,
): Promise<tg.Process.Outcome> => {
	let outcome: tg.Process.Outcome | null = null;
	let waitError: unknown = null;
	let waitFailed = false;
	try {
		let hostOutcome = await tg.host.wait(pid, stopper);
		let outcome_: tg.Process.Outcome = {
			checksum: null,
			error: null,
			exit: hostOutcome.exit,
		};
		outcome = outcome_;
		let exists = await tg.host.exists(outputPath);
		if (exists) {
			let outcomeBytes = await readOutcome(outputPath);
			if (outcomeBytes !== null) {
				let data = JSON.parse(
					tg.encoding.utf8.decode(outcomeBytes),
				) as tg.Process.Outcome.Data;
				let value = tg.Process.Outcome.fromData(data);
				outcome_.checksum = value.checksum;
				outcome_.error = value.error;
				if (value.output !== undefined) {
					outcome_.output = value.output;
				}
			} else {
				let outputBytes = await readOutput(outputPath);
				if (outputBytes !== null) {
					let tgon = tg.encoding.utf8.decode(outputBytes);
					outcome_.output = tg.Value.parse(tgon);
				}
				let errorBytes = await readError(outputPath);
				if (errorBytes !== null) {
					let string = tg.encoding.utf8.decode(errorBytes);
					try {
						let value = tg.encoding.json.decode(string) as
							| tg.Error.Data
							| tg.Error.Id;
						outcome_.error =
							typeof value === "string"
								? tg.Error.withId(value)
								: tg.Error.fromData(value);
					} catch {
						let referent = tg.Referent.fromDataString(
							string,
							(id) => id as tg.Error.Id,
						);
						outcome_.error = tg.Error.withReferent(referent);
					}
				}
			}

			if (outcome_.checksum === null) {
				let checksumBytes = await tg.host.getxattr(
					outputPath,
					"user.tangram.checksum",
				);
				if (checksumBytes !== null) {
					let checksum = tg.encoding.utf8.decode(checksumBytes);
					tg.assert(tg.Checksum.is(checksum));
					outcome_.checksum = checksum;
				}
			}
			if (
				outcomeBytes === null &&
				outcome_.error === null &&
				outcome_.output === undefined
			) {
				// Check in the output and then remove it.
				let stream = await tg.client.checkin({
					options: {
						checkoutPointers: true,
						deterministic: true,
						ignore: false,
						localDependencies: true,
						locked: true,
						root: true,
						solve: true,
						unsolvedDependencies: false,
						watch: false,
					},
					path: outputPath,
					updates: [],
				});
				let output = await tg.Progress.lastOutput(stream);
				if (output === null) {
					throw new Error("stream ended without output");
				}
				await tg.host.remove(outputPath);
				let artifact = tg.Artifact.withReferent(output.artifact);
				outcome_.output = artifact;
			}
		}
	} catch (error) {
		waitError = error;
		waitFailed = true;
	}
	try {
		await tg.host.stopperClose(stopper);
	} catch (error) {
		if (!waitFailed) {
			waitError = error;
			waitFailed = true;
		}
	}
	try {
		// Close stdin and let the output readers close their pipes after draining them.
		await stdio.stdin.close();
		await tg.host.remove(tempPath);
	} catch (error) {
		if (!waitFailed) {
			waitError = error;
			waitFailed = true;
		}
	}
	if (waitFailed) {
		throw waitError;
	}
	tg.assert(outcome !== null);
	return outcome;
};

export let prepareUnsandboxedCommand = async (
	arg: tg.Process.Spawn.Arg,
	outputPath?: string | null,
): Promise<tg.Process.PreparedUnsandboxedCommandOutput> => {
	if (arg.tty !== undefined) {
		throw new Error("tty is not supported for unsandboxed processes");
	}
	if (arg.sandbox !== undefined) {
		throw new Error("sandboxing is not supported for unsandboxed processes");
	}
	if ((arg.stdin ?? "inherit").startsWith("blb_")) {
		throw new Error("blob stdin is not supported for unsandboxed processes");
	}

	let command: tg.Command.Object;
	if (typeof arg.command.node === "string") {
		command = await tg.Command.withReferent(
			arg.command as tg.Referent<tg.Command.Id>,
		).object();
	} else {
		let commandArg = arg.command.node;
		let { executable, stdin, ...commandData } = commandArg;
		command = tg.Command.Object.fromData({
			...commandData,
			executable: executable.node,
			host: commandArg.host ?? tg.host.current,
			...(stdin === undefined || stdin === null ? {} : { stdin: stdin.node }),
		});
		if (command.executable.artifact !== null) {
			command.executable.artifact = tg.Artifact.withReferent({
				node: command.executable.artifact.id,
				...(executable.options === undefined
					? {}
					: { options: executable.options }),
			});
		}
		if (stdin !== undefined && stdin !== null) {
			command.stdin = tg.Blob.withReferent(stdin);
		}
	}
	if (command.stdin !== null) {
		throw new Error(
			"command stdin blobs are not supported for unsandboxed processes",
		);
	}
	if (command.user !== null) {
		throw new Error(
			"setting a user is not supported for unsandboxed processes",
		);
	}

	let tempPath = await tg.host.mkdtemp();
	outputPath ??= tg.path.join(tempPath, "output");
	let artifacts = await checkoutArtifacts(command, arg.command.options ?? {});
	let secrets = await readSecrets(command);
	let env = await renderEnv(command.env, artifacts, secrets, outputPath);
	env.TANGRAM_JAVASCRIPT_ENGINE =
		typeof tg.process.env.TANGRAM_JAVASCRIPT_ENGINE === "string"
			? tg.process.env.TANGRAM_JAVASCRIPT_ENGINE
			: "auto";
	if (arg.debug !== undefined && arg.debug !== null) {
		env.TANGRAM_JAVASCRIPT_DEBUG = "true";
		if (arg.debug.addr !== undefined && arg.debug.addr !== null) {
			env.TANGRAM_JAVASCRIPT_DEBUG_ADDR = arg.debug.addr;
		}
		if (
			arg.debug.mode !== undefined &&
			arg.debug.mode !== null &&
			arg.debug.mode !== "normal"
		) {
			env.TANGRAM_JAVASCRIPT_DEBUG_MODE = arg.debug.mode;
		}
	}
	let { args, executable } = renderCommand(
		command,
		artifacts,
		secrets,
		outputPath,
	);
	return {
		args,
		cwd: command.cwd,
		env,
		executable,
		tempPath,
		outputPath,
	};
};

export let spawnSandboxed = async <O extends tg.Value = tg.Value>(
	arg: tg.Process.Spawn.Arg,
	options?: tg.Referent.Options | null,
	mode: tg.Process.Attach.Mode = "spawn",
): Promise<tg.Process<O>> => {
	let noTty = arg.tty === false;
	let provideStderr = arg.stderr === "pipe" || arg.stderr === "tty";
	let provideStdin = arg.stdin === "pipe" || arg.stdin === "tty";
	let provideStdout = arg.stdout === "pipe" || arg.stdout === "tty";
	let stdinIsTty = tg.host.isTty(0);
	let stdinIsForegroundControllingTty = tg.host.isForegroundControllingTty(0);
	let stdoutIsForegroundControllingTty = tg.host.isForegroundControllingTty(1);
	let stderrIsForegroundControllingTty = tg.host.isForegroundControllingTty(2);
	let hasForegroundTty =
		stdinIsForegroundControllingTty ||
		stdoutIsForegroundControllingTty ||
		stderrIsForegroundControllingTty;
	let resolveInheritedStdio = (
		stdio: string | undefined,
		foregroundTty: boolean,
		background: "pipe" | "null",
	): { local: "pipe" | "tty" | null; spawn: tg.Process.Stdio } => {
		let original = (stdio ?? "inherit") as tg.Process.Stdio;
		if (original !== "inherit") {
			return { local: null, spawn: original };
		}
		let spawn: tg.Process.Stdio = !noTty && foregroundTty ? "tty" : background;
		return {
			local: spawn === "null" ? null : (spawn as "pipe" | "tty"),
			spawn,
		};
	};
	let tty: tg.Process.Tty | null = null;
	if (arg.tty === true) {
		let size = tg.host.getTtySize();
		if (size !== null) {
			tty = { size };
		}
	} else if (arg.tty !== undefined && arg.tty !== null && arg.tty !== false) {
		tty = arg.tty;
	}
	let { local: stdin, spawn: spawnStdin } = resolveInheritedStdio(
		arg.stdin,
		stdinIsForegroundControllingTty,
		stdinIsTty ? "null" : "pipe",
	);
	let { local: stdout, spawn: spawnStdout } = resolveInheritedStdio(
		arg.stdout,
		stdoutIsForegroundControllingTty,
		"pipe",
	);
	let { local: stderr, spawn: spawnStderr } = resolveInheritedStdio(
		arg.stderr,
		stderrIsForegroundControllingTty,
		"pipe",
	);
	if (
		tty === null &&
		(spawnStdin === "tty" || spawnStdout === "tty" || spawnStderr === "tty")
	) {
		let size = tg.host.getTtySize();
		if (size !== null) {
			tty = { size };
		}
	}
	let localTty = tty !== null && hasForegroundTty;
	if (
		tty !== null &&
		(spawnStdin === "tty" || spawnStdout === "tty" || spawnStderr === "tty") &&
		(tg.process.env.COLORTERM !== undefined ||
			tg.process.env.TERM !== undefined)
	) {
		if (typeof arg.command.node === "string") {
			let command = await tg.Command.withReferent(
				arg.command as tg.Referent<tg.Command.Id>,
			).object();
			let env = { ...command.env };
			let changed = false;
			for (let name of ["COLORTERM", "TERM"] as const) {
				let value = tg.process.env[name];
				if (
					value !== undefined &&
					!Object.prototype.hasOwnProperty.call(env, name)
				) {
					env[name] = tg.Command.Value.string(value);
					changed = true;
				}
			}
			if (changed) {
				let newCommand = tg.Command.withObject({
					...command,
					env,
				});
				let commandId = await newCommand.store();
				arg.command.node = commandId;
				let tokens = newCommand.state.tokens.toData();
				arg.command.options = {
					...arg.command.options,
					tokens,
				};
			}
		} else {
			let env = { ...arg.command.node.env };
			let changed = false;
			for (let name of ["COLORTERM", "TERM"] as const) {
				let value = tg.process.env[name];
				if (
					value !== undefined &&
					!Object.prototype.hasOwnProperty.call(env, name)
				) {
					env[name] = tg.Command.Value.toData(tg.Command.Value.string(value));
					changed = true;
				}
			}
			if (changed) {
				arg.command.node.env = env;
			}
		}
	}
	let spawnArg: tg.Process.Spawn.Arg = {
		...arg,
		retry: arg.retry ?? false,
		stderr: spawnStderr ?? "inherit",
		stdin: spawnStdin ?? "inherit",
		stdout: spawnStdout ?? "inherit",
	};
	if (tty !== null) {
		spawnArg.tty = tty;
	} else {
		delete spawnArg.tty;
	}
	let spawnLocation = spawnArg.location ?? null;
	delete spawnArg.location;

	// Name the attach with a nonce, and start the stdio task with it and the attach's location, so that the stdio requests open concurrently with the attach and route to its server.
	let nonce =
		stdin !== null || stdout !== null || stderr !== null || localTty
			? createNonce()
			: null;
	let open: Array<tg.Process.Stdio.Stream> = [];
	if (nonce !== null) {
		if (stdin !== null) open.push("stdin");
		if (stdout !== null) open.push("stdout");
		if (stderr !== null) open.push("stderr");
	}
	let opening = Connection.open({
		location: spawnLocation,
		mode,
		...(nonce !== null ? { nonce, open } : {}),
		process: spawnArg,
	});
	let stdioPromise =
		nonce !== null
			? stdio.task(
					spawnLocation,
					nonce,
					stdin,
					stdout,
					stderr,
					localTty,
					opening.then(({ connection }) =>
						mode === "run" ? connection : null,
					),
				)
			: null;

	// Attach.
	let opened;
	try {
		opened = await opening;
	} catch (error) {
		stdioPromise?.catch(() => {});
		throw error;
	}
	let output = opened.output;
	let connection = mode === "run" ? opened.connection : null;
	let outcome =
		output.outcome !== undefined && output.outcome !== null
			? tg.Process.Outcome.fromData(output.outcome)
			: null;
	let location =
		output.location !== undefined && output.location !== null
			? tg.Location.Arg.fromLocation(output.location)
			: null;
	if (typeof output.process !== "string") {
		throw new Error("expected a sandboxed process id");
	}
	let process = new tg.Process<O>({
		connection,
		id: output.process,
		location,
		options: options ?? {},
		stderr: new tg.Process.Stdio.Reader({
			unavailable: !provideStderr,
			stream: "stderr",
		}),
		stdin: new tg.Process.Stdio.Writer({
			unavailable: !provideStdin,
			stream: "stdin",
		}),
		stdioPromise,
		...(output.lease !== undefined && output.lease !== null
			? { lease: output.lease }
			: {}),
		stdout: new tg.Process.Stdio.Reader({
			unavailable: !provideStdout,
			stream: "stdout",
		}),
		...(output.tokens !== undefined && output.tokens !== null
			? { tokens: output.tokens }
			: {}),
		outcome,
	});
	return process;
};

async function checkoutArtifacts(
	command: tg.Command.Object,
	options: tg.Referent.Options,
): Promise<Map<tg.Artifact.Id, string>> {
	let artifacts = new Map<tg.Artifact.Id, tg.Referent<tg.Artifact.Id>>();
	for (let object of tg.Command.Object.children(command)) {
		if (!tg.Artifact.is(object)) {
			continue;
		}
		let referent = tg.Object.toReferent(object);
		referent.options ??= {};
		referent.options.tokens ??= {};
		tg.Authorization.Tokens.Data.inherit(
			referent.options.tokens,
			options.tokens ?? {},
			referent.node,
		);
		if (
			(referent.options.location === undefined ||
				referent.options.location === null) &&
			options.location !== undefined
		) {
			referent.options.location = options.location;
		}
		let existing = artifacts.get(object.id);
		if (existing === undefined) {
			artifacts.set(object.id, referent);
		} else {
			existing.options ??= {};
			existing.options.tokens ??= {};
			tg.Authorization.Tokens.Data.inherit(
				existing.options.tokens,
				referent.options.tokens,
				existing.node,
			);
			if (
				(existing.options.location === undefined ||
					existing.options.location === null) &&
				referent.options.location !== undefined
			) {
				existing.options.location = referent.options.location;
			}
		}
	}
	let output = new Map<tg.Artifact.Id, string>();
	if (artifacts.size > 0) {
		let nodes = [...artifacts.values()];
		let stream = await tg.client.checkout({
			dependencies: true,
			force: false,
			nodes,
		});
		let event = await tg.Progress.lastOutput(stream);
		if (event === null) {
			throw new Error("stream ended without output");
		}
		for (let [index, referent] of nodes.entries()) {
			let path = event.paths[index];
			if (path === undefined) {
				throw new Error("checkout returned no paths");
			}
			output.set(referent.node, path);
		}
	}
	return output;
}

/** Read the value of each secret that the command renders. */
async function readSecrets(
	command: tg.Command.Object,
): Promise<Map<string, string>> {
	let secrets = new Map<string, string>();
	let values = [...command.args, ...Object.values(command.env)];
	for (let value of values) {
		if (value.kind !== "string") {
			continue;
		}
		let components =
			value.value instanceof tg.Template
				? value.value.components
				: [value.value];
		for (let component of components) {
			if (!(component instanceof tg.Secret)) {
				continue;
			}
			let key = secretKey(component);
			if (secrets.has(key)) {
				continue;
			}
			secrets.set(key, await component.read());
		}
	}
	return secrets;
}

function secretKey(secret: tg.Secret): string {
	return `${secret.selector}\0${secret.checksum ?? ""}`;
}

function renderSecret(secret: tg.Secret, secrets: Map<string, string>): string {
	let value = secrets.get(secretKey(secret));
	if (value === undefined) {
		throw new Error(
			`failed to find the value of the secret ${secret.selector}`,
		);
	}
	return value;
}

function renderCommand(
	command: tg.Command.Object,
	artifacts: Map<tg.Artifact.Id, string>,
	secrets: Map<string, string>,
	outputPath: string,
): { args: Array<string>; executable: string } {
	let args = renderArgs(command.args, artifacts, secrets, outputPath);
	return {
		args,
		executable: renderExecutable(command.executable, artifacts),
	};
}

function renderExecutable(
	executable: tg.Command.Executable,
	artifacts: Map<tg.Artifact.Id, string>,
): string {
	if (executable.artifact !== null) {
		let path = artifacts.get(executable.artifact.id);
		if (path === undefined) {
			throw new Error("failed to find the executable artifact path");
		}
		return executable.path !== undefined && executable.path !== null
			? tg.path.join(path, executable.path)
			: path;
	} else if (executable.path !== null) {
		return executable.path;
	}
	throw new Error("invalid executable");
}

function renderArgs(
	args: Array<tg.Command.Value>,
	artifacts: Map<tg.Artifact.Id, string>,
	secrets: Map<string, string>,
	outputPath: string,
): Array<string> {
	return args.map((arg) => {
		if (arg.kind === "string") {
			return renderValueString(arg.value, artifacts, secrets, outputPath);
		} else {
			return tg.Value.stringify(arg.value);
		}
	});
}

async function renderEnv(
	env: { [key: string]: tg.Command.Value },
	artifacts: Map<tg.Artifact.Id, string>,
	secrets: Map<string, string>,
	outputPath: string,
): Promise<{ [key: string]: string }> {
	for (let key of Object.keys(env)) {
		if (key.startsWith("TANGRAM_ENV_")) {
			throw new Error("env vars prefixed with TANGRAM_ENV_ are reserved");
		}
	}
	let rendered: { [key: string]: string } = {};
	for (let [key, value] of Object.entries(env)) {
		if (value.kind === "string") {
			rendered[key] = renderValueString(
				value.value,
				artifacts,
				secrets,
				outputPath,
			);
		} else {
			rendered[key] = tg.Value.stringify(value.value);
		}
	}
	for (let [key, value] of Object.entries(env)) {
		if (value.kind === "string" && typeof value.value === "string") {
			continue;
		}
		rendered[`TANGRAM_ENV_${key}`] = tg.Value.stringify(value.value);
	}
	for (let key of [
		"TANGRAM_CONFIG",
		"TANGRAM_DIRECTORY",
		"TANGRAM_JAVASCRIPT_DEBUG",
		"TANGRAM_JAVASCRIPT_DEBUG_ADDR",
		"TANGRAM_JAVASCRIPT_DEBUG_MODE",
		"TANGRAM_JAVASCRIPT_ENGINE",
		"TANGRAM_OUTPUT",
		"TANGRAM_START",
		"TANGRAM_TOKEN",
		"TANGRAM_TRACING",
		"TANGRAM_URL",
	]) {
		delete rendered[key];
	}
	let arg = tg.client.arg();
	rendered.TANGRAM_OUTPUT = outputPath;
	if (arg.token !== undefined) {
		rendered.TANGRAM_TOKEN = arg.token;
	}
	if (arg.url !== undefined) {
		rendered.TANGRAM_URL = arg.url;
	}
	return rendered;
}

function renderValueString(
	value: tg.Value,
	artifacts: Map<tg.Artifact.Id, string>,
	secrets: Map<string, string>,
	outputPath: string,
): string {
	if (typeof value === "string") {
		return value;
	}
	if (tg.Artifact.is(value)) {
		let path = artifacts.get(value.id);
		if (path === undefined) {
			throw new Error("failed to find the artifact path");
		}
		return path;
	}
	if (value instanceof tg.Template) {
		return value.components
			.map((component) => {
				if (typeof component === "string") {
					return component;
				}
				if (tg.Artifact.is(component)) {
					let path = artifacts.get(component.id);
					if (path === undefined) {
						throw new Error("failed to find the artifact path");
					}
					return path;
				}
				if (component instanceof tg.Secret) {
					return renderSecret(component, secrets);
				}
				if (component.name === "output") {
					return outputPath;
				}
				throw new Error("invalid placeholder");
			})
			.join("");
	}
	if (value instanceof tg.Secret) {
		return renderSecret(value, secrets);
	}
	if (value instanceof tg.Placeholder) {
		if (value.name === "output") {
			return outputPath;
		}
		throw new Error("invalid placeholder");
	}
	return tg.Value.stringify(value);
}

function renderStdio(
	stdio: string,
	stream: "stdin" | "stdout" | "stderr",
): "inherit" | "null" | "pipe" {
	switch (stdio) {
		case "inherit":
		case "null":
		case "pipe": {
			return stdio;
		}
		case "log": {
			throw new Error("log stdio is not supported for unsandboxed processes");
		}
		case "tty": {
			throw new Error("tty stdio is not supported for unsandboxed processes");
		}
		default: {
			if (stream === "stdin") {
				throw new Error(
					"blob stdin is not supported for unsandboxed processes",
				);
			}
			throw new Error("blob stdio is not supported for unsandboxed processes");
		}
	}
}

export let isSandboxArg = (value: unknown): value is tg.Sandbox.Arg => {
	return typeof value === "object" && value !== null && !Array.isArray(value);
};

export let isNetworkEnabled = (
	value?: boolean | tg.Sandbox.Network | null,
): boolean => {
	if (value) {
		if (typeof value === "boolean") {
			return value;
		}
		return true;
	} else {
		return false;
	}
};

let normalizeSandbox = (
	arg: Pick<
		tg.Process.ArgObject,
		"cpu" | "memory" | "mounts" | "network" | "owner" | "ports" | "sandbox"
	>,
): Exclude<tg.Process.Spawn.Arg["sandbox"], undefined> | undefined => {
	// Collect the sandbox overrides.
	let hasCpu = arg.cpu !== undefined && arg.cpu !== null;
	let cpu = arg.cpu;
	let hasMemory = arg.memory !== undefined && arg.memory !== null;
	let memory = arg.memory;
	let mounts = arg.mounts ?? [];
	let hasNetwork = arg.network !== undefined && arg.network !== null;
	let network = arg.network;
	let hasOwner = arg.owner !== undefined && arg.owner !== null;
	let owner = arg.owner;
	let ports = arg.ports ?? [];
	let hasPorts = ports.length > 0;
	let sandbox = arg.sandbox;
	let hasSandboxFields =
		hasCpu ||
		hasMemory ||
		mounts.length > 0 ||
		hasNetwork ||
		hasOwner ||
		hasPorts;
	let defaultTimeToLive = typeof sandbox !== "string";

	// Resolve the sandbox reference or creation request.
	if (typeof sandbox === "string") {
		if (hasSandboxFields) {
			throw new Error(
				"cpu, memory, mounts, network, owner, and ports are not supported for existing sandboxes",
			);
		}
		return sandbox;
	}
	if (sandbox === undefined || sandbox === null || sandbox === false) {
		if (!hasSandboxFields) {
			return undefined;
		}
		sandbox = {};
	}
	if (sandbox === true) {
		sandbox = {};
	}

	// Convert the sandbox settings.
	let output: tg.Sandbox.DataArg = {};
	let sandboxNetwork: boolean | tg.Sandbox.Network | null | undefined;
	if (isSandboxArg(sandbox)) {
		if (sandbox.cpu !== undefined) {
			output.cpu =
				sandbox.cpu === null ? null : tg.Sandbox.Cpu.from(sandbox.cpu);
		}
		if (sandbox.hostname !== undefined) {
			output.hostname = sandbox.hostname;
		}
		if (sandbox.location !== undefined) {
			output.location =
				sandbox.location === null
					? null
					: tg.Location.Arg.toDataString(sandbox.location);
		}
		if (sandbox.memory !== undefined) {
			output.memory = sandbox.memory;
		}
		if (sandbox.storage !== undefined) {
			output.storage =
				sandbox.storage === null
					? null
					: tg.Sandbox.Resource.from(sandbox.storage);
		}
		if (sandbox.mounts !== undefined && sandbox.mounts !== null) {
			output.mounts = sandbox.mounts.map(tg.Sandbox.Mount.toDataString);
		}
		sandboxNetwork = sandbox.network;
		let networkData = normalizeNetworkForPorts(
			sandbox.ports ?? [],
			sandbox.network,
		);
		if (networkData !== undefined) {
			output.network = networkData;
		}
		if (networkData?.kind === "bridge") {
			sandboxNetwork = networkData;
		}
		let timeToLive = tg.Sandbox.Arg.normalizeTimeToLive(sandbox).timeToLive;
		if (timeToLive !== undefined) {
			output.time_to_live = timeToLive;
		} else if (defaultTimeToLive) {
			output.time_to_live = 0;
		}
		if (sandbox.timeToStop !== undefined) {
			output.time_to_stop = sandbox.timeToStop;
		}
		if (sandbox.owner !== undefined) {
			output.owner = sandbox.owner;
		}
	}

	// Apply the process overrides.
	if (cpu !== undefined && cpu !== null) {
		output.cpu = tg.Sandbox.Cpu.from(cpu);
	}
	if (memory !== undefined && memory !== null) {
		output.memory = memory;
	}
	if (mounts.length > 0) {
		output.mounts = [
			...(output.mounts ?? []),
			...mounts.map(tg.Sandbox.Mount.toDataString),
		];
	}
	if (hasNetwork || hasPorts) {
		let networkData = normalizeNetworkForPorts(
			ports,
			hasNetwork ? network : sandboxNetwork,
		);
		if (networkData !== undefined) {
			output.network = networkData;
		}
	}
	if (owner !== undefined && owner !== null) {
		output.owner = owner;
	}

	return output;
};

let normalizeNetwork = (
	value?: boolean | tg.Sandbox.Network | null,
): tg.Sandbox.Network.Data | undefined => {
	if (value === undefined || value === null || value === false) {
		return undefined;
	}
	if (typeof value === "boolean") {
		return { kind: "default" };
	}
	return tg.Sandbox.Network.toData(value);
};

let normalizeNetworkForPorts = (
	ports: Array<tg.Sandbox.Port>,
	value?: boolean | tg.Sandbox.Network | null,
): tg.Sandbox.Network.Data | undefined => {
	if (ports.length === 0) {
		return normalizeNetwork(value);
	}
	if (value === false) {
		throw new Error("ports require networking");
	}
	if (value === "host") {
		throw new Error("ports are not supported with host networking");
	}
	let network = normalizeNetwork(value);
	let portData = ports.map(tg.Sandbox.Port.toDataString);
	if (network?.kind === "host") {
		throw new Error("ports are not supported with host networking");
	}
	if (network?.kind === "bridge") {
		return {
			...network,
			ports: [...(network.ports ?? []), ...portData],
		};
	}
	return {
		kind: "bridge",
		ports: portData,
	};
};

/** Create a nonce that names an attach from 128 random bits, encoded with the symbols of IDs. */
function createNonce(): string {
	let symbols = "0123456789abcdefghjkmnpqrstvwxyz";
	let bytes = tg.host.randomBytes(16);
	let nonce = "";
	let buffer = 0;
	let bits = 0;
	for (let byte of bytes) {
		buffer = (buffer << 8) | byte;
		bits += 8;
		while (bits >= 5) {
			bits -= 5;
			nonce += symbols[(buffer >> bits) & 31];
		}
		buffer &= (1 << bits) - 1;
	}
	if (bits > 0) {
		nonce += symbols[(buffer << (5 - bits)) & 31];
	}
	return nonce;
}
