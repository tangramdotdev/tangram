import type * as tg from "./index.ts";

export namespace Node {
	export type Arg<T = string> =
		| T
		| { ancestors?: Array<tg.Object.Id>; node: T };
}
