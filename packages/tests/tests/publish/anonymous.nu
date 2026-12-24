use ../../util/test.nu *

# Anonymous publishing pushes the ancestor groups before putting the source and build tags.

let remote = server spawn --name remote --config {
	authentication: { anonymous_ownership: true, users: { providers: { insecure: true } } }
}
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}
let path = artifact {
	tangram.ts: '
		export default function () { return "hello"; }
		export let metadata = { tag: "example/1.0.0", builds: true };
	'
}
let host = current_host
assert equal (tg --url $local.url whoami -r) anonymous
tg --url $local.url publish --host $host $path
let source = tg --url $remote.url tag get example/1.0.0 | from json
assert equal $source.target.kind object
let tag = $"example/builds/1.0.0/default/($host)"
let process = tg --url $remote.url tag get $tag | from json | get target.id
assert equal (tg --url $remote.url process output --json $process | from json) hello

# Publishing to an otherwise identical server without anonymous ownership cannot claim a group.
let restricted = server spawn --name restricted --config {
	authentication: { users: { providers: { insecure: true } } }
}
let client = server spawn --name client --config {
	remotes: { entries: { default: { url: $restricted.url } } }
}
let output = tg --url $client.url publish --no-builds $path | complete
failure $output "anonymous publishing should require anonymous ownership"
assert ($output.stderr | str contains 'unauthorized')
