use ../../util/test.nu *

# Synthetic checksum results have no sandbox and must not appear in sandbox process lists.

for location in [local remote] {
	let root_token = random chars
	let local_owner = server spawn --name $'local-owner-($location)' --config {
		authentication: { root: { token: $root_token } },
		indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
		roles: (if $location == local { [api indexer runner scheduler] } else { [api indexer scheduler] }),
		runner: { process_state_ttl: 0 },
		scheduler: { durable: true },
	}
	let runner = if $location == remote {
		let created = tg --url $local_owner.url --token $root_token runner create | from json
		server spawn --name runner --config {
			remotes: { entries: { default: { token: $root_token, trusted: true, url: $local_owner.url } } },
			roles: [api indexer runner],
			runner: { id: $created.data.id, process_state_ttl: 0, remote: default, token: $created.token.string },
		}
	} else {
		$local_owner
	}
	let path = artifact { tangram.ts: 'export default () => tg.file("done");' }
	let id = checkin push $local_owner $path --token $root_token
	let first = tg --url $local_owner.url --token $root_token build --detach --checksum 'sha256:0000000000000000000000000000000000000000000000000000000000000000' $id | referent node
	tg --url $local_owner.url --token $root_token wait $first | ignore
	tg --url $local_owner.url --token $root_token index | ignore

	# Reusing a checksum mismatch creates a new result without assigning a sandbox.
	let second = tg --url $local_owner.url --token $root_token build --detach --cached=true --checksum 'sha256:1111111111111111111111111111111111111111111111111111111111111111' $id | referent node
	tg --url $local_owner.url --token $root_token wait $second | ignore
	let first_data = tg --url $local_owner.url --token $root_token get $first | from json
	let second_data = tg --url $local_owner.url --token $root_token get $second | from json
	let sandbox = $first_data.sandbox
	assert ($first != $second)
	assert equal $second_data.sandbox? null
	assert equal $second_data.started_at? null
	assert equal $second_data.status finished
	tg --url $local_owner.url --token $root_token index | ignore

	tg --url $local_owner.url --token $root_token sandbox wait $sandbox | ignore
	tg --url $local_owner.url --token $root_token index

	let socket = $runner.url | str replace 'http+unix://' '' | url decode | path expand
	let headers = { Accept: 'text/event-stream' }
	let headers = if $location == local { $headers | insert Authorization $'Bearer ($root_token)' } else { $headers }
	let processes = http get --raw --max-time 10sec --unix-socket $socket --headers $headers $'http://localhost/sandboxes/($sandbox)/processes?location=($location)&size=1&timeout=0'
	let chunks = $processes | lines | where { str starts-with 'data: {' } | each { str replace 'data: ' '' | from json }
	assert equal ($chunks | get position) [0]
	assert equal ($chunks | get data | flatten) [$first]
	assert ($processes | str contains 'event: end')

	let tail = http get --raw --max-time 10sec --unix-socket $socket --headers $headers $'http://localhost/sandboxes/($sandbox)/processes?location=($location)&position=end.-1&timeout=0'
	assert ($tail | str contains $first)
	assert (not ($tail | str contains $second))
}
