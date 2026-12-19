use ../../util/test.nu *

# Checking in a graph member only reveals the pointer to a caller who can read the graph.
let root = random chars
let local = server spawn --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
	vfs: false
}
let bob = tg login --verbose --name bob | from json
let graph = 'tg.graph({ "nodes": [
	{ "kind": "symlink", "artifact": 1 },
	{ "kind": "directory", "entries": { "secret": tg.file("private") } }
] })'
let id = tg --token $root put $graph | referent node
let link = tg --token $root put ('tg.symlink({ "graph": ' + $graph + ', "index": 0, "kind": "symlink" })') | referent node
let path = tg --token $root checkout $link | str trim | path expand
let target = $path | path basename
tg --token $root index

# The path alone gives Bob no permission on the pointer.
assert equal (tg --token $bob.token checkin $path | referent node) $target
failure (tg --token $bob.token object get $target | complete) "Bob should not learn the pointer from the path"

# Bob can reconstruct the pointer from the graph, but cannot publish its subtree.
tg --token $root grant $bob.user.id object_node $id
tg --token $root index --database
assert equal (tg --token $bob.token checkin $path | referent node) $target
tg --token $bob.token object get $target | ignore
failure (tg --token $bob.token checkin --public $path | complete) "Bob should not publish the pointer with only node access"
