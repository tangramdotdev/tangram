use ../../util/test.nu *

# Run a process in east with a single lease.
let instance = instance --cloud --primary-region east --regions [{ name: east } { name: west } { name: north }]
let east = server spawn --instance $instance --region east --name east --url (instance region url $instance east) --config {
	cache: { kind: lmdb, map_size: 10_485_760 },
	checkout: { enabled: true },
	index: { kind: lmdb, map_size: 10_485_760 },
	multi_server: false,
	roles: [api indexer scheduler runner],
}
let path = artifact { tangram.ts: 'export default async () => { await tg.sleep(300); };' }
let spawned = tg build --detach --raw $path | from json
let process = $spawned.process | referent node
tg process status --until started $process | ignore
let north = server spawn --instance $instance --region north --name north --url (instance region url $instance north)
let west = server spawn --instance $instance --region west --name west --url (instance region url $instance west) --config { checkpoints: true }
let client = server spawn --name client --config {
	checkpoints: true,
	remotes: { entries: { default: { url: $west.url } } }
}
let socket = $client.url | str replace 'http+unix://' '' | url decode | path expand

# A wait excluding east cannot take the lease.
let query = { lease: $spawned.lease, location: 'remote(west,north)' } | url build-query
let response = http post --full --allow-errors --max-time 10sec --unix-socket $socket --headers { Accept: 'text/event-stream' } $'http://localhost/processes/($process)/wait?($query)' ''
assert equal $response.status 404
assert equal (tg --url $east.url process status --timeout 0 $process | from json | get status) [started]

# Block local cancellation in west. Disconnecting a wait restricted to north and east must still release the lease in east.
let blocked = checkpoint watch process.cancel.index --url $west.url --params { process: $process }
let attached = checkpoint watch process.wait.attach --params { process: $process }
let query = { lease: $spawned.lease, location: 'remote(north,east)' } | url build-query
let wait = job spawn {
	^curl --silent --unix-socket $socket --request POST --header 'Accept: text/event-stream' $'http://localhost/processes/($process)/wait?($query)' | ignore
}
checkpoint wait $attached | ignore
job kill $wait
checkpoint unwatch $attached
let outcome = timeout 20s tg --url $east.url wait $process | from json
checkpoint unwatch $blocked
assert equal $outcome.exit 1
assert ($outcome.error? | is-not-empty)
