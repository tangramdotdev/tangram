import type * as tg from "./index.ts";

export type MaybePromise<T> = T | Promise<T> | PromiseLike<T>;

export type MaybeMutation<T extends tg.Value = tg.Value> = T | tg.Mutation<T>;

export type MutationMap<
	T extends { [key: string]: tg.Value } = { [key: string]: tg.Value },
> = string extends keyof T
	? { [key: string]: tg.Mutation<Exclude<T[string & keyof T], undefined>> }
	: { [K in keyof T]?: tg.Mutation<Exclude<T[K], undefined>> };

export type MaybeMutationMap<
	T extends { [key: string]: tg.Value } = { [key: string]: tg.Value },
> = string extends keyof T
	? { [key: string]: tg.MaybeMutation<Exclude<T[string & keyof T], undefined>> }
	: { [K in keyof T]?: tg.MaybeMutation<Exclude<T[K], undefined>> };

export type ValueOrMaybeMutationMap<T = tg.Value> = T extends
	| null
	| boolean
	| number
	| string
	| tg.Object
	| Uint8Array
	| tg.Mutation
	| tg.Module
	| tg.Template
	| tg.Placeholder
	| tg.Secret
	| Array<unknown>
	? T
	: T extends tg.Resolve.Atomic
		? T
		: T extends object
			? string extends keyof T
				? {
						[key: string]: Exclude<
							T[string & keyof T],
							undefined
						> extends tg.Value
							? tg.MaybeMutation<Exclude<T[string & keyof T], undefined>>
							: Exclude<T[string & keyof T], undefined>;
					}
				: {
						[K in keyof T]?: Exclude<T[K], undefined> extends tg.Value
							? tg.MaybeMutation<Exclude<T[K], undefined>>
							: Exclude<T[K], undefined>;
					}
			: T;

export type MaybeReferent<T> = T | tg.Referent<T>;

export type UnresolvedArgs<T extends Array<tg.Value>> = {
	[K in keyof T]: tg.Unresolved<T[K]>;
};

export type ResolvedArgs<T extends Array<tg.Unresolved<tg.Value>>> = {
	[K in keyof T]: tg.Resolved<T[K]>;
};

export type Function<
	A extends tg.UnresolvedArgs<Array<tg.Value>>,
	O extends tg.ReturnValue,
> = (...args: A) => O;

export type ReturnValue<T extends tg.Value = tg.Value> =
	| (T extends null ? tg.MaybePromise<void> : never)
	| tg.Unresolved<T>;

export type ResolvedReturnValue<T extends tg.ReturnValue> =
	T extends tg.MaybePromise<void>
		? null
		: T extends tg.Unresolved<tg.Value>
			? tg.Resolved<T>
			: never;
