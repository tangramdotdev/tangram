use ../../util/test.nu *

# The default lock mode reuses an existing lockfile for a file dependency lock.

let local = server spawn

let a_path = artifact {
	tangram.ts: '// a 1.0.0'
}
tg tag -p a/1.0.0 $a_path

let a_path = artifact {
	tangram.ts: '// a 1.1.0'
}
tg tag -p a/1.1.0 $a_path

let a_id = tg tag get a/1.0.0 | from json | get target.id
let lock = {
	nodes: [
		{
			kind: "file",
			dependencies: {
				"a/^1": {
					node: null,
					options: {
						id: $a_id,
						tag: "a/1.0.0"
					}
				}
			}
			module: "typescript"
		},
	]
} | to json

let path = artifact {
	foo.tg.ts: '
		import a from "a/^1";
	'
	foo.tg.ts.lock: $lock
}

tg checkin --no-tokens ($path | path join 'foo.tg.ts') --update a | referent node

let lock = open ($path | path join 'foo.tg.ts.lock') | from json
assert (($lock | get nodes.0.dependencies."a/^1".options.tag) == "a/1.1.0")

# The xattr should not exist.
let xattrs = xattr_list ($path | path join 'foo.tg.ts') | where { |name| $name == 'user.tangram.lock' }
assert ($xattrs | is-empty)
