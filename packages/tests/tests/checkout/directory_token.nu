use ../../util/test.nu *

# External directory checkouts retain exact permanent tokens on roots and nested directories.

let server = server spawn --config { vfs: false }
let nested = tg put --no-tokens 'tg.directory({})' | referent node
let directory = tg put --no-tokens 'tg.directory({ "nested": tg.directory({}) })' | referent node

let external = (mktemp --directory) | path join checkout
tg checkout $directory --path $external | ignore

for entry in [
	{ path: $external, id: $directory },
	{ path: ($external | path join nested), id: $nested },
] {
	let token = xattr_read user.tangram.token $entry.path
	let body = $token | token body
	assert equal $body.resource $entry.id
	assert equal $body.permissions [object_subtree]
	assert equal $body.expires_at 9223372036854775807
}
