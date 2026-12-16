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

	# Read the server response before the client inherits the parent token onto the child.
	let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
	let get_object = {|reference|
		http get --headers { Accept: 'application/json' } --unix-socket $socket $'http://localhost/objects/($reference)'
	}
	let data = do $get_object $a
	let parent = $data.tokens.remote.0
	tg index
	server stop $remote

	let get_child = {|reference|
		let data = do $get_object $reference
		$data.children | values | first | get tokens
	}
	let child = do $get_child $a
	assert ('remote' in $child)
	let local_child = do $get_child $'($a)&location=local'
	assert ('remote' in $local_child)
	let id = $a | referent node
	let bare = do $get_child $id
	assert not ('remote' in $bare)

	# A token signed by another server for the same directory must miss.
	let other = tg put --tokens 'tg.directory({ "lib": tg.directory({}) })' | str replace 'tokens[local]' 'tokens[remote]'
	assert equal ($other | referent node) $id
	assert ($other | str contains 'tokens[remote]')
	let unrelated = do $get_child $other
	assert not ('remote' in $unrelated)

	# The renewed parent still grants child access after the original parent expires.
	advance_time $local 6sec
	let expired = do $get_child $a
	assert not ('remote' in $expired)
	let renewed = do $get_child $'($id)?tokens[remote][0]=($parent)'
	assert ('remote' in $renewed)
	tg clean
	server stop $local
}
