export namespace Node {
	export type Arg<T = string> = T | { ancestors?: Array<string>; node: T };
}
