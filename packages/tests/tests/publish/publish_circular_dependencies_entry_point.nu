use ../../util/test.nu *

# Bug: Publishing from different entry points in a cycle produces different IDs.

let remote = server spawn --cloud --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}
# Create a cycle: A -> B -> C -> A
let root = artifact {
	packages: {
		a: {
			tangram.ts: '
				import b from "b" with { source: "../b" };
				export let metadata = { tag: "a/0" };
			'
		}
		b: {
			tangram.ts: '
				import c from "c" with { source: "../c" };
				export let metadata = { tag: "b/0" };
			'
		}
		c: {
			tangram.ts: '
				import a from "a" with { source: "../a" };
				export let metadata = { tag: "c/0" };
			'
		}
	}
}

# Publish from A.
tg publish ($root | path join "packages/a")
let a_from_a = tg tag get a/0 | from json | get target.id

# Publish from B (without deleting tags).
tg publish --force ($root | path join "packages/b")
let a_from_b = tg tag get a/0 | from json | get target.id

# A should have the same ID regardless of entry point.
assert ($a_from_a == $a_from_b) $"A has different IDs when published from A vs B. From A: ($a_from_a), from B: ($a_from_b)"
