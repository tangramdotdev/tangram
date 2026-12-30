use ../../util/test.nu *

# Publishing publicly grants anonymous read access to the package and its dependency tags.

let remote = server spawn --name remote --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg --url $remote.url login --raw --name alice | from json
let root_token = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root_token } }
	remotes: { entries: { default: { url: $remote.url, token: $alice.token } } }
}
let config = mktemp
{} | to json | save -f $config

let dependency = artifact {
	'tangram.ts': '
		export default function () { return "public dependency"; }
		export let metadata = { tag: "dep/1.0.0" };
	'
}
let path = artifact {
	'tangram.ts': '
		import dep from "dep";
		export default function () { return dep(); }
		export let metadata = { tag: "main/1.0.0" };
	'
}
tg --token $root_token tag put -p dep/1.0.0 $dependency
tg --token $root_token index
let output = tg --token $root_token publish --no-quiet --public $path | complete
success $output
assert equal $output.stdout ""
assert equal $output.stderr ""
tg --url $remote.url --token $alice.token index

with-env { TANGRAM_CONFIG: $config } {
	let main = tg --url $remote.url get --depth=inf --blobs "main/1.0.0?follow=true"
	assert ($main | str contains 'import dep')
	let dependency = tg --url $remote.url get --depth=inf --blobs "dep/1.0.0?follow=true"
	assert ($dependency | str contains 'public dependency')
}
