use ../../util/test.nu *

# Getting a graph directory pointer preserves its identity.

let local = server spawn
let artifact = '
	tg.graph({
		"nodes": [
			{
				"kind": "directory",
				"entries": {
					"hello.txt": tg.file({ "contents": tg.blob("Hello, World!") })
				}
			}
		]
	})
'
let graph = tg put $artifact | referent node
let output = tg get $"graph=($graph)&index=0&kind=directory" --pretty | complete
success $output
assert equal ($output.stdout | lines) [
	"{"
	$'  "graph": "($graph)",'
	'  "index": 0,'
	'  "kind": "directory"'
	"}"
]
let pointer = $"graph=($graph)&index=0&kind=directory"
let raw = tg get $pointer --raw | from json
assert equal $raw {kind: pointer, value: ($output.stdout | from json)}
assert equal (tg resolve $pointer --raw | from json | get referent | referent node) $pointer
failure (tg get $pointer --metadata --raw | complete)
