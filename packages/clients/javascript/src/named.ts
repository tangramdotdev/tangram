import type * as tg from "./index.ts";

export type Name = {
	custom?: string | null;
	id?: tg.Object.Id | null;
	path?: string | null;
	tag?: tg.Tag | null;
};

export type Named<T> = {
	name?: Name;
	node: T;
};

export namespace Named {
	export let map = <T, U>(value: Named<T>, f: (node: T) => U): Named<U> => ({
		...value,
		node: f(value.node),
	});
}
