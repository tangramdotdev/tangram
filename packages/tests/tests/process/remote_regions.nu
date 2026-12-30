use ../../util/test.nu *

let instance = instance --cloud --primary-region east --regions [{ name: east } { name: west }] --config {
	cache: { kind: lmdb, map_size: 10_485_760 },
	checkout: { enabled: true },
	index: { kind: lmdb, map_size: 10_485_760 },
	multi_server: false,
	roles: [api indexer scheduler runner],
}
let east = server spawn --instance $instance --region east --url (instance region url $instance east) --name east
let path = artifact { tangram.ts: 'export default () => "east";' }
let spawned = tg build --detach --raw $path | from json
tg wait $spawned.process | ignore
tg index
let west = server spawn --instance $instance --region west --url (instance region url $instance west) --name west

# A spawn forwarded to west can still get its cache hit from east.
let hit = tg --url $east.url build --location 'local(west)' --cached=true --detach --raw $path | from json
assert equal $hit.process $spawned.process
assert equal $hit.location 'local(east)'

let client = server spawn --name client --config {
	remotes: { entries: { default: { url: $west.url } } }
}

# The location on each item must identify the region that answered.
let processes = tg process list --any-status --location 'remote(west,east)' --columns id,location --json | from json
assert equal ($processes | where id == $spawned.process | get location) ['remote(east)']
let sandboxes = tg sandbox list --any-status --location 'remote(west,east)' --columns id,location --json | from json
assert equal ($sandboxes | get location | uniq) ['remote(east)']

# The remote entry point has no cached process for this command.
let socket = $client.url | str replace 'http+unix://' '' | url decode | path expand
for location in ['remote(west)' 'remote(west,east)' remote] {
	let arg = {
		cached: true,
		cache_location: $location,
		command: $spawned.command,
		sandbox: {},
		stdin: 'null',
		stdout: log,
		stderr: log,
	} | to json --raw
	let events = http post --raw --max-time 30sec --unix-socket $socket --headers { Accept: 'text/event-stream', 'Content-Type': 'application/json' } 'http://localhost/processes/spawn' $arg
	assert (not ($events | str contains 'event: error'))
	let output = $events | lines | where { $in starts-with 'data: ' } | last | str substring 6.. | from json
	if $location == 'remote(west)' {
		assert equal $output null
		continue
	}
	assert equal $output.process $spawned.process
	assert equal $output.location 'remote(east)'
}
