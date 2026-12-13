use ../../util/test.nu *

# Anonymous builds reuse cached nested child processes without requiring a permission search.

let search = {
	ancestor: { max_depth: 0, max_edges: 32, max_nodes: 16, page_size: 32 },
	descendant: { max_depth: 0, max_edges: 32, max_nodes: 16, page_size: 32 },
	subtree: { max_depth: 0, max_objects: 16, max_processes: 8 },
}
let local = server spawn --config {
	authentication: { anonymous_ownership: true, users: { providers: { insecure: true } } },
	verification: { permissions: { initial: $search, final: $search } },
}

let path = artifact {
	tangram.ts: '
		export function leaf() { return tg.file("leaf_output"); }
		export async function middle(label: string) {
			await tg.build(leaf).named("leaf");
			return label;
		}
		export async function first() {
			return await tg.build(middle, "first").named("middle");
		}
		export async function second() {
			return await tg.build(middle, "second").named("middle");
		}
	',
}

let first = tg build --detach --verbose $"($path)#first" | from json
success (tg wait $first.process | complete)
let first_middle = tg process children --no-tokens $first.process | from json | get 0.process
let first_leaf = tg process children --no-tokens $first_middle | from json | get 0.process

let second = tg build --detach --verbose $"($path)#second" | from json
success (tg wait $second.process | complete)
let second_middle = tg process children --no-tokens $second.process | from json | get 0.process
let second_leaf = tg process children --no-tokens $second_middle | from json | get 0.process

assert equal $first_leaf $second_leaf "the nested child should be reused across anonymous builds without a permission search"
