use ../../util/test.nu *

# A read on another server follows the same push when it reconnects.
let root_token = random chars
let instance = instance --cloud
let config = {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
}
let remote = server spawn --instance $instance --name remote --config $config
let reader = server spawn --instance $instance --name reader --config $config
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Hold the blob until the reader has reached the first attempt.
let blob = tg --url $local.url put 'tg.blob("hello")' | referent node
let store = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $blob }
let ack = checkpoint watch sync.service.ack --url $reader.url --token $root_token --params { node: $blob }
let failed = checkpoint watch push.attempt.failed --url $local.url
let push = job spawn {
	let id = job id
	tg --url $local.url push $blob | complete | job send --tag $id 0
}
checkpoint wait $store | ignore
let read = job spawn {
	let id = job id
	tg --url $reader.url --token $alice.token read $blob | complete | job send --tag $id 0
}
checkpoint wait $ack | ignore
checkpoint unwatch $ack

# Restart the destination before allowing the push to retry.
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid
checkpoint wait $failed | ignore
let remote = server start $remote
let resumed = checkpoint watch sync.get.store.object --url $remote.url --token $root_token --params { id: $blob }
let waiting = checkpoint watch sync.service.ack --url $reader.url --token $root_token --params { node: $blob }
checkpoint unwatch $failed

# Let the new attempt deliver the blob once the pending read has reached it.
checkpoint wait $resumed | ignore
checkpoint wait $waiting | ignore
checkpoint unwatch $waiting
checkpoint unwatch $resumed
success (job recv --tag $push --timeout 20sec)
let output = job recv --tag $read --timeout 20sec
success $output
assert equal $output.stdout 'hello'
