import * as tg from "./index.ts";
import { Resolve } from "./resolve.ts";

/** Create a reference to a secret, with an optional checksum of its value. */
export function secret(
	selector: string,
	checksum?: tg.Checksum | null,
): tg.Secret {
	return new tg.Secret(selector, checksum ?? null);
}

/** A reference to a secret, which is not the secret's value. */
export class Secret {
	[Resolve.atomic]: null;
	#checksum: tg.Checksum | null;
	#selector: string;

	constructor(selector: string, checksum?: tg.Checksum | null) {
		this[Resolve.atomic] = null;
		this.#checksum = checksum ?? null;
		this.#selector = selector;
	}

	/** Expect that a value is a `tg.Secret`. */
	static expect(value: unknown): tg.Secret {
		tg.assert(value instanceof tg.Secret);
		return value;
	}

	/** Assert that a value is a `tg.Secret`. */
	static assert(value: unknown): asserts value is tg.Secret {
		tg.assert(value instanceof tg.Secret);
	}

	static toData(value: tg.Secret): tg.Secret.Data {
		let data: tg.Secret.Data = { selector: value.selector };
		if (value.checksum !== null) {
			data.checksum = value.checksum;
		}
		return data;
	}

	static fromData(data: tg.Secret.Data): tg.Secret {
		return new tg.Secret(data.selector, data.checksum ?? null);
	}

	/** Get this secret's checksum. */
	get checksum(): tg.Checksum | null {
		return this.#checksum;
	}

	/** Get this secret's selector, which is its specifier or its ID. */
	get selector(): string {
		return this.#selector;
	}

	/** Read this secret's value as the process's owner. */
	async read(client = tg.client): Promise<string> {
		let arg: tg.Secret.Read.Arg = {};
		if (this.#checksum !== null) {
			arg.checksum = this.#checksum;
		}
		let output = await client.readSecret(this.#selector, arg);
		return output.value;
	}
}

export namespace Secret {
	export type Data = {
		checksum?: tg.Checksum;
		selector: string;
	};

	export namespace Read {
		export type Arg = {
			checksum?: tg.Checksum;
		};

		export type Output = {
			value: string;
		};
	}
}
