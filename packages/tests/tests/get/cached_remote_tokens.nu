use ../../util/test.nu *

# Only the caller presenting a live parent token can recover the remote child token offline.
for kind in [lmdb memory fjall rocksdb] {
	let remote = server spawn --name $'remote-($kind)' --now 2026-01-01T00:00:00Z --config {
		object: { permission_ttl: 5 }
		verification: { permissions: { initial: false, final: false } }
	}
	let builder = server spawn --name $'builder-($kind)' --now 2026-01-01T00:00:00Z --config {
		remotes: { default: { url: $remote.url } }
	}
	let local = server spawn --name $'local-($kind)' --now 2026-01-01T00:00:00Z --config {
		cache: { kind: $kind }
		remotes: { default: { url: $remote.url } }
	}
	let path = artifact { tangram.ts: 'export default () => tg.directory({ lib: tg.directory({}) });' }

	let a = tg --url $builder.url build --remote $path
	advance_time $remote 2sec
	tg get $a
	tg index
	server stop $remote

	# Read the server response before the client inherits the parent token onto the child.
	let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
	let get_child = {|reference|
		let data = http get --headers { Accept: 'application/json' } --unix-socket $socket $'http://localhost/objects/($reference)'
		$data.children | values | first | get tokens
	}
	let child = do $get_child $a
	assert ('remote' in $child)
	let id = $a | referent node
	let bare = do $get_child $id
	assert not ('remote' in $bare)

	# A token signed by another server for the same directory must miss.
	let other = tg put --tokens 'tg.directory({ "lib": tg.directory({}) })' | str replace 'tokens[local]' 'tokens[remote]'
	assert equal ($other | referent node) $id
	assert ($other | str contains 'tokens[remote]')
	let unrelated = do $get_child $other
	assert not ('remote' in $unrelated)

	advance_time $local 6sec
	let expired = do $get_child $a
	assert not ('remote' in $expired)
	tg clean
	server stop $local
}
