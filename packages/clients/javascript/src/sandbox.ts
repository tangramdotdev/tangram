import * as tg from "./index.ts";

export class Sandbox {
	#id: tg.Sandbox.Id;
	#location: tg.Location.Arg | null;
	#owned: boolean;
	#state: tg.Sandbox.Get.Output | null;
	#tokens: tg.Authorization.Tokens;

	constructor(arg: tg.Sandbox.ConstructorArg) {
		this.#id = arg.id;
		this.#location = arg.location ?? null;
		this.#owned = arg.owned ?? false;
		this.#state = arg.state ?? null;
		this.#tokens = tg.Authorization.Tokens.fromData(arg.tokens);
		this.#tokens.normalize();
		if (this.#state !== null) {
			this.#tokens.inherit(
				tg.Authorization.Tokens.fromData(this.#state.tokens),
			);
		}
	}

	static create(...args: tg.Args<tg.Sandbox.Arg>): tg.Sandbox.Builder {
		return new tg.Sandbox.Builder(...args);
	}

	static withId(
		id: tg.Sandbox.Id,
		location?: tg.Location.Arg | null,
	): tg.Sandbox {
		return new tg.Sandbox({
			id,
			...(location !== undefined ? { location } : {}),
		});
	}

	/** Expect that a value is a `tg.Sandbox`. */
	static expect(value: unknown): tg.Sandbox {
		tg.assert(value instanceof Sandbox);
		return value;
	}

	/** Assert that a value is a `tg.Sandbox`. */
	static assert(value: unknown): asserts value is tg.Sandbox {
		tg.assert(value instanceof Sandbox);
	}

	/** Load the sandbox's state. */
	async load(client = tg.client): Promise<void> {
		let arg: tg.Sandbox.Get.Arg = { tokens: this.#tokens.toData() };
		if (this.#location !== null) {
			arg.location = this.#location;
		}
		let output = await client.getSandbox(this.#id, arg);
		if (
			output.tokens !== undefined &&
			output.tokens !== null &&
			!tg.Authorization.Tokens.Data.isEmpty(output.tokens)
		) {
			let tokens = tg.Authorization.Tokens.fromData(output.tokens);
			tokens.inherit(this.#tokens);
			this.#tokens = tokens;
		}
		this.#location =
			output.location === undefined || output.location === null
				? null
				: tg.Location.Arg.fromLocation(output.location);
		this.#state = output;
	}

	/** Reload the sandbox's state. */
	async reload(client = tg.client): Promise<void> {
		await this.load(client);
	}

	/** Destroy this sandbox. */
	async destroy(
		client = tg.client,
		options: { wait?: boolean } = {},
	): Promise<void> {
		let arg: tg.Sandbox.Destroy.Arg = {};
		if (this.#location !== null) {
			arg.location = this.#location;
		}
		if (options.wait) {
			arg.wait = options.wait;
		}
		await client.destroySandbox(this.#id, arg);
		this.detach();
	}

	/** Start this sandbox if it is stopped. */
	async start(
		client = tg.client,
		options: { wait?: boolean } = {},
	): Promise<void> {
		let arg: tg.Sandbox.Start.Arg = {};
		if (this.#location !== null) {
			arg.location = this.#location;
		}
		if (options.wait) {
			arg.wait = options.wait;
		}
		await client.startSandbox(this.#id, arg);
	}

	/** Stop this sandbox, keeping its files so that it can start again. */
	async stop(
		client = tg.client,
		options: { wait?: boolean } = {},
	): Promise<void> {
		let arg: tg.Sandbox.Stop.Arg = {};
		if (this.#location !== null) {
			arg.location = this.#location;
		}
		if (options.wait) {
			arg.wait = options.wait;
		}
		await client.stopSandbox(this.#id, arg);
	}

	/** Detach this sandbox from this handle's lifetime. */
	detach(): void {
		if (!this.#owned) {
			return;
		}
		this.#owned = false;
	}

	async [Symbol.asyncDispose](): Promise<void> {
		if (!this.#owned) {
			return;
		}
		let arg: tg.Sandbox.Destroy.Arg = {};
		if (this.#location !== null) {
			arg.location = this.#location;
		}
		await tg.client.tryDestroySandbox(this.#id, arg);
		this.detach();
	}

	/** Get this sandbox's ID. */
	get id(): tg.Sandbox.Id {
		return this.#id;
	}

	/** Get this sandbox's location arg. */
	get location(): tg.Location.Arg | null {
		return this.#location;
	}

	/** Get this sandbox's loaded state. */
	get state(): tg.Sandbox.Get.Output | null {
		return this.#state;
	}

	get tokens(): tg.Authorization.Tokens {
		return this.#tokens.clone();
	}

	run<A extends tg.UnresolvedArgs<Array<tg.Value>>, O extends tg.ReturnValue>(
		function_: (...args: A) => O,
	): tg.Process.Builder<"run", [], tg.ResolvedReturnValue<O>>;
	run<A extends tg.UnresolvedArgs<Array<tg.Value>>, O extends tg.ReturnValue>(
		function_: (...args: A) => O,
		...args: tg.UnresolvedArgs<tg.ResolvedArgs<A>>
	): tg.Process.Builder<"run", [], tg.ResolvedReturnValue<O>>;
	run(
		strings: TemplateStringsArray,
		...placeholders: tg.Args<tg.Template.Arg>
	): tg.Process.Builder<"run", Array<tg.Value>, tg.Value>;
	run(
		...args: tg.Args<tg.Process.Arg>
	): tg.Process.Builder<"run", Array<tg.Value>, tg.Value>;
	run(...args: any): any {
		let builder = tg.Process.run(...args).sandbox(this.#id);
		if (this.#location !== null) {
			builder.location(this.#location);
		}
		return builder;
	}
}

export namespace Sandbox {
	export type Id = string;

	export type DataArg = {
		cpu?: tg.Sandbox.Cpu | null;
		host?: string | null;
		hostname?: string | null;
		location?: string | null;
		memory?: number | tg.Sandbox.Resource | null;
		storage?: number | tg.Sandbox.Resource | null;
		mounts?: Array<tg.Sandbox.Mount.Data>;
		network?: tg.Sandbox.Network.Data | null;
		owner?: string | null;
		time_to_live?: number | null;
		time_to_stop?: number | null;
		wait?: boolean;
	};

	export type Allocation = {
		cpu: Cpu;
		memory: Resource;
		sandboxes: number;
		storage: Resource;
	};

	export type Data = {
		allocation?: Allocation;
		boot?: number;
		cpu?: tg.Sandbox.Cpu | null;
		creator?: string;
		error?: tg.Error.Data | tg.Error.Id | null;
		expires_at?: number | null;
		hostname?: string | null;
		id: tg.Sandbox.Id;
		memory?: number | tg.Sandbox.Resource | null;
		storage?: number | tg.Sandbox.Resource | null;
		mounts?: Array<tg.Sandbox.Mount.Data>;
		network?: tg.Sandbox.Network.Data | null;
		owner?: string;
		status: tg.Sandbox.Status;
		stopped_at?: number | null;
		time_to_live?: number | null;
		time_to_stop?: number | null;
		usage?: tg.Sandbox.Usage | null;
	};

	export type Usage = {
		cpu: ResourceUsage;
		memory: ResourceUsage;
		storage: ResourceUsage;
	};

	export type ResourceUsage = { consumption: number; reservation: number };
	export type Resource = { min?: number; max?: number };
	export type Cpu = Resource;

	export namespace Resource {
		export let from = (value: number | Resource, cpu = false): Resource => {
			let resource = typeof value === "number" ? { max: value } : value;
			tg.assert(
				Object.keys(resource).every((key) => key === "min" || key === "max"),
				"unknown resource property",
			);
			let min = resource.min ?? 0;
			let max = resource.max;
			for (let amount of max === undefined ? [min] : [min, max]) {
				tg.assert(
					Number.isFinite(amount) && amount >= 0,
					"resource amounts must be finite and nonnegative",
				);
				tg.assert(
					cpu
						? Number.isSafeInteger(Math.round(amount * 1000)) &&
								Math.abs(amount * 1000 - Math.round(amount * 1000)) < 0.000001
						: Number.isSafeInteger(amount),
					cpu
						? "CPU must be a multiple of 0.001"
						: "resource bytes must be safe integers",
				);
			}
			if (max === undefined) {
				return { min };
			}
			tg.assert(min <= max, "resource min must not exceed max");
			if (cpu) tg.assert(max > 0, "CPU max must be greater than zero");
			return { max, min };
		};
	}

	export namespace Cpu {
		export let from = (value: number | Cpu): Cpu => Resource.from(value, true);
	}

	export namespace Get {
		export type Arg = {
			location?: tg.Location.Arg | null;
			tokens?: tg.Authorization.Tokens.Data | undefined;
		};

		export type Output = {
			data: tg.Sandbox.Data;
			location?: tg.Location | null;
			tokens?: tg.Authorization.Tokens.Data | null;
		};
	}

	export namespace Id {
		export let is = (value: unknown): value is tg.Sandbox.Id => {
			return typeof value === "string" && value.startsWith("sbx_");
		};
	}

	export type Arg = {
		cpu?: number | tg.Sandbox.Cpu | null;
		host?: string | null;
		hostname?: string | null;
		location?: tg.Location.Arg | null;
		memory?: number | tg.Sandbox.Resource | null;
		storage?: number | tg.Sandbox.Resource | null;
		mounts?: Array<tg.Sandbox.Mount> | null;
		network?: boolean | tg.Sandbox.Network | null;
		owner?: string | null;
		ports?: Array<tg.Sandbox.Port> | null;
		timeToLive?: number | null;
		timeToStop?: number | null;

		/** An alias for `timeToLive`. */
		ttl?: number | null;

		/** Wait for the sandbox to start. */
		wait?: boolean | null;
	};

	export namespace Arg {
		export let toData = (arg: tg.Sandbox.Arg): tg.Sandbox.DataArg => {
			// Convert the sandbox identity and location settings.
			let output: tg.Sandbox.DataArg = {};
			if (arg.cpu !== undefined) {
				output.cpu = arg.cpu === null ? null : tg.Sandbox.Cpu.from(arg.cpu);
			}
			if (arg.host !== undefined) {
				output.host = arg.host;
			}
			if (arg.hostname !== undefined) {
				output.hostname = arg.hostname;
			}
			if (arg.location !== undefined) {
				output.location =
					arg.location === null
						? null
						: tg.Location.Arg.toDataString(arg.location);
			}

			// Convert the resource settings.
			if (arg.memory !== undefined) {
				output.memory =
					arg.memory === null ? null : tg.Sandbox.Resource.from(arg.memory);
			}
			if (arg.storage !== undefined) {
				output.storage =
					arg.storage === null ? null : tg.Sandbox.Resource.from(arg.storage);
			}

			// Convert the mount and network settings.
			if (arg.mounts !== undefined && arg.mounts !== null) {
				output.mounts = arg.mounts.map(tg.Sandbox.Mount.toDataString);
			}
			let network = normalizeNetwork(arg.network, arg.ports ?? []);
			if (network !== undefined) {
				output.network = network;
			}

			// Copy the owner and lifetime settings.
			if (arg.owner !== undefined) {
				output.owner = arg.owner;
			}
			let timeToLive = tg.Sandbox.Arg.normalizeTimeToLive(arg).timeToLive;
			if (timeToLive !== undefined) {
				output.time_to_live = timeToLive;
			}
			if (arg.timeToStop !== undefined) {
				output.time_to_stop = arg.timeToStop;
			}
			if (arg.wait) {
				output.wait = arg.wait;
			}

			return output;
		};

		/** Replace the `ttl` alias with `timeToLive`, throwing if an arg sets both. */
		export let normalizeTimeToLive = <
			T extends { timeToLive?: unknown; ttl?: unknown },
		>(
			arg: T,
		): Omit<T, "ttl"> => {
			if (arg.ttl === undefined) {
				return arg;
			}
			if (arg.timeToLive !== undefined) {
				throw new Error("ttl and timeToLive may not both be set");
			}
			let { ttl, ...rest } = arg;
			return { ...rest, timeToLive: ttl };
		};
	}

	export class Builder {
		#args: tg.Args<tg.Sandbox.Arg>;

		constructor(...args: tg.Args<tg.Sandbox.Arg>) {
			this.#args = args;
		}

		cpu(
			cpu: tg.Unresolved<tg.MaybeMutation<number | tg.Sandbox.Cpu> | null>,
		): this {
			this.#args.push({ cpu });
			return this;
		}

		host(host: tg.Unresolved<tg.MaybeMutation<string> | null>): this {
			this.#args.push({ host });
			return this;
		}

		hostname(hostname: tg.Unresolved<tg.MaybeMutation<string> | null>): this {
			this.#args.push({ hostname });
			return this;
		}

		location(
			location: tg.Unresolved<tg.MaybeMutation<tg.Location.Arg> | null>,
		): this {
			this.#args.push({ location });
			return this;
		}

		memory(
			memory: tg.Unresolved<tg.MaybeMutation<
				number | tg.Sandbox.Resource
			> | null>,
		): this {
			this.#args.push({ memory });
			return this;
		}

		wait(wait: tg.Unresolved<tg.MaybeMutation<boolean> | null>): this {
			this.#args.push({ wait });
			return this;
		}

		storage(
			storage: tg.Unresolved<tg.MaybeMutation<
				number | tg.Sandbox.Resource
			> | null>,
		): this {
			this.#args.push({ storage });
			return this;
		}

		mount(...mounts: Array<tg.Unresolved<tg.Sandbox.Mount>>): this {
			this.#args.push({ mounts });
			return this;
		}

		mounts(
			...mounts: Array<
				tg.Unresolved<tg.MaybeMutation<Array<tg.Sandbox.Mount>> | null>
			>
		): this {
			this.#args.push(...mounts.map((mounts) => ({ mounts })));
			return this;
		}

		network(): this;
		network(
			network: tg.Unresolved<tg.MaybeMutation<
				boolean | tg.Sandbox.Network
			> | null>,
		): this;
		network(
			network?: tg.Unresolved<tg.MaybeMutation<
				boolean | tg.Sandbox.Network
			> | null>,
		): this {
			this.#args.push({ network: network === undefined ? true : network });
			return this;
		}

		owner(owner: tg.Unresolved<tg.MaybeMutation<string> | null>): this {
			this.#args.push({ owner });
			return this;
		}

		port(...ports: Array<tg.Unresolved<tg.Sandbox.Port>>): this {
			this.#args.push({ ports });
			return this;
		}

		ports(
			...ports: Array<
				tg.Unresolved<tg.MaybeMutation<Array<tg.Sandbox.Port>> | null>
			>
		): this {
			this.#args.push(...ports.map((ports) => ({ ports })));
			return this;
		}

		timeToLive(
			timeToLive: tg.Unresolved<tg.MaybeMutation<number> | null>,
		): this {
			this.#args.push({ timeToLive });
			return this;
		}

		timeToStop(
			timeToStop: tg.Unresolved<tg.MaybeMutation<number> | null>,
		): this {
			this.#args.push({ timeToStop });
			return this;
		}

		/** An alias for `timeToLive`. */
		ttl(ttl: tg.Unresolved<tg.MaybeMutation<number> | null>): this {
			return this.timeToLive(ttl);
		}

		then<TResult1 = tg.Sandbox, TResult2 = never>(
			onfulfilled?:
				| ((value: tg.Sandbox) => TResult1 | PromiseLike<TResult1>)
				| undefined
				| null,
			onrejected?:
				| ((reason: any) => TResult2 | PromiseLike<TResult2>)
				| undefined
				| null,
		): PromiseLike<TResult1 | TResult2> {
			return this.#thenInner().then(onfulfilled, onrejected);
		}

		async #thenInner(): Promise<tg.Sandbox> {
			let arg = await tg.Args.apply<
				tg.Sandbox.Arg,
				tg.ValueOrMaybeMutationMap<tg.Sandbox.Arg>,
				tg.Sandbox.Arg
			>({
				args: [{ host: tg.host.current }, ...this.#args],
				map: async (arg) => tg.Sandbox.Arg.normalizeTimeToLive(arg),
				reduce: {
					mounts: "append",
					ports: "append",
				},
			});
			let output = await tg.client.createSandbox(tg.Sandbox.Arg.toData(arg));
			let state: tg.Sandbox.Get.Output = {
				data: output.data,
				...(output.location !== undefined ? { location: output.location } : {}),
				...(output.tokens !== undefined ? { tokens: output.tokens } : {}),
			};
			return new tg.Sandbox({
				id: output.data.id,
				...(output.location !== undefined && output.location !== null
					? { location: tg.Location.Arg.fromLocation(output.location) }
					: {}),
				owned: true,
				state,
			});
		}
	}

	export type ConstructorArg = {
		id: tg.Sandbox.Id;
		location?: tg.Location.Arg | null;
		owned?: boolean;
		state?: tg.Sandbox.Get.Output | null;
		tokens?: tg.Authorization.Tokens.Data | null;
	};

	export namespace Create {
		export type Arg = tg.Sandbox.DataArg;

		export type Output = {
			data: tg.Sandbox.Data;
			location?: tg.Location | null;
			tokens?: tg.Authorization.Tokens.Data | null;
		};
	}

	export namespace Destroy {
		export type Arg = {
			location?: tg.Location.Arg | null;
			wait?: boolean;
		};
	}

	export namespace Start {
		export type Arg = {
			location?: tg.Location.Arg | null;
			wait?: boolean;
		};
	}

	export namespace Stop {
		export type Arg = {
			location?: tg.Location.Arg | null;
			wait?: boolean;
		};
	}

	export type Network =
		| "default"
		| "host"
		| "bridge"
		| tg.Sandbox.Network.Bridge;

	export namespace Network {
		export type Bridge = {
			kind?: "bridge";
			ports?: Array<tg.Sandbox.Port>;
		};

		export type Data =
			| { kind: "default" }
			| { kind: "host" }
			| {
					kind: "bridge";
					ports?: Array<tg.Sandbox.Port.Data>;
			  };

		export let toData = (
			value: tg.Sandbox.Network,
		): tg.Sandbox.Network.Data => {
			if (typeof value === "string") {
				return { kind: value };
			}
			if (value.ports === undefined) {
				return { kind: "bridge" };
			}
			return {
				kind: "bridge",
				ports: value.ports.map(tg.Sandbox.Port.toDataString),
			};
		};

		export let fromData = (
			data: tg.Sandbox.Network.Data,
		): tg.Sandbox.Network => {
			if (data.kind !== "bridge") {
				return data.kind;
			}
			if (data.ports === undefined || data.ports.length === 0) {
				return "bridge";
			}
			return {
				kind: "bridge",
				ports: data.ports.map(tg.Sandbox.Port.fromDataString),
			};
		};
	}

	export type Status =
		| "destroyed"
		| "destroying"
		| "started"
		| "starting"
		| "stopped"
		| "stopping";

	export type Port = string;

	export namespace Port {
		export type Data = string;

		export let toDataString = (
			value: tg.Sandbox.Port,
		): tg.Sandbox.Port.Data => {
			return value;
		};

		export let fromDataString = (
			data: tg.Sandbox.Port.Data,
		): tg.Sandbox.Port => {
			return data;
		};
	}

	export type Mount = {
		source: string;
		target: string;
		readonly?: boolean;
	};

	export namespace Mount {
		export type Data = string;

		export let toDataString = (
			value: tg.Sandbox.Mount,
		): tg.Sandbox.Mount.Data => {
			let output = `${value.source}:${value.target}`;
			if (value.readonly === true) {
				output += ",ro";
			}
			return output;
		};

		export let fromDataString = (
			data: tg.Sandbox.Mount.Data,
		): tg.Sandbox.Mount => {
			let readonly = false;
			let string = data;
			let separator = data.indexOf(",");
			if (separator !== -1) {
				string = data.slice(0, separator);
				let option = data.slice(separator + 1);
				if (option === "ro") {
					readonly = true;
				} else if (option !== "rw") {
					throw new Error(`unknown option: ${option}`);
				}
			}
			let split = string.indexOf(":");
			if (split === -1) {
				throw new Error("expected a target path");
			}
			let source = string.slice(0, split);
			let target = string.slice(split + 1);
			if (!target.startsWith("/")) {
				throw new Error("expected an absolute path");
			}
			return {
				source,
				target,
				readonly,
			};
		};
	}
}

let normalizeNetwork = (
	value: boolean | tg.Sandbox.Network | null | undefined,
	ports: Array<tg.Sandbox.Port>,
): tg.Sandbox.Network.Data | undefined => {
	if (ports.length > 0) {
		if (value === false) {
			throw new Error("ports require networking");
		}
		if (value === "host") {
			throw new Error("ports are not supported with host networking");
		}
		let network =
			value === undefined || value === null || value === true
				? undefined
				: tg.Sandbox.Network.toData(value);
		return {
			kind: "bridge",
			ports: [
				...(network?.kind === "bridge" ? (network.ports ?? []) : []),
				...ports.map(tg.Sandbox.Port.toDataString),
			],
		};
	}
	if (value === undefined || value === null || value === false) {
		return undefined;
	}
	if (value === true) {
		return { kind: "default" };
	}
	return tg.Sandbox.Network.toData(value);
};
