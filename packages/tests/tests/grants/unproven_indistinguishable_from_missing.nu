use ../../util/test.nu *

# A user without permissions cannot tell an object or a process that exists from one that does not, whether the permission search is disabled or finishes.

let missing = {
	object: 'blb_010000000000000000000000000000000000000000000000000000',
	process: 'pcs_0006hb7qf6d5rcqcvbc17nk7hmcm',
}
let commands = {
	object: [[get --bytes] [metadata] [availability] [touch]],
	process: [[get] [metadata] [availability] [touch] [status] [children] [output] [wait] [signal]],
}
let path = artifact { tangram.ts: 'export default () => 5;' }

for search in [disabled enabled] {
	let searches = if $search == 'disabled' { {} } else { { verification: { permissions: { searches: true } } } }
	let local = server spawn --name $search --config (
		{ authentication: { users: { providers: { insecure: true } } } } | merge $searches
	)
	let alice = tg --url $local.url login --raw --name alice | from json
	let bob = tg --url $local.url login --raw --name bob | from json

	# Alice creates an object and a finished process, on which Bob has no permissions.
	let existing = {
		object: (tg --url $local.url --token $alice.token put 'tg.blob("existing object")' | referent node),
		process: (tg --url $local.url --token $alice.token build --detach $path | str trim),
	}
	success (tg --url $local.url --token $alice.token wait $existing.process | complete)
	tg --url $local.url --token $alice.token index

	# Bob gets the same answer for each item that exists and each item that does not.
	for kind in [object process] {
		for command in ($commands | get $kind) {
			let outputs = [$existing $missing] | each {|ids|
				let id = $ids | get $kind
				let output = tg --url $local.url --token $bob.token $kind ...$command $id | complete
				$output | update stderr { str replace --all $id ID }
			}
			let name = $"($kind) ($command | first) with the search ($search)"
			failure $outputs.0 $"($name) should fail without permissions"
			assert equal $outputs.0 $outputs.1 $"($name) should not reveal whether the item exists"
		}
	}
}
