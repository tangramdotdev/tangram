use ../../util/test.nu *

# A read waiting on a disconnected push gets the same result as a later read of the missing object.
let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	sync: { service: { request_ack_timeout: 0.2, retry: { backoff: 0.05, jitter: 0.05, max_delay: 0.2, max_retries: 2 } } },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	checkpoints: true,
	sync: { put: { store: { object_batch_size: 1, object_concurrency: 2 } } },
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Hold the blob at the source until the remote accepts the read.
let blob = tg --url $local.url put 'tg.blob("hello")' | referent node
let store = checkpoint watch sync.put.store.object --url $local.url --params { id: $blob }
let other = tg --url $local.url put 'tg.blob("other")' | referent node
let stored = checkpoint watch sync.get.store.object.stored --url $remote.url --token $root_token --params { id: $other }
let ack = checkpoint watch sync.service.ack --url $remote.url --token $root_token --params { node: $blob }
let push = job spawn {
	let id = job id
	tg --url $local.url push $other $blob | complete | job send --tag $id 0
}
checkpoint wait $store | ignore
checkpoint wait $stored | ignore
checkpoint unwatch $stored
let read = job spawn {
	let id = job id
	tg --url $remote.url --token $alice.token object get $blob --bytes | complete | job send --tag $id 0
}
checkpoint wait $ack | ignore
checkpoint unwatch $ack

# Disconnect the source before it can send the blob.
let pid = server_pid $local.directory
kill --signal 9 $pid
wait_for_exit $pid
failure (job recv --tag $push --timeout 10sec)
let pending = job recv --tag $read --timeout 10sec
let later = tg --url $remote.url --token $alice.token object get $blob --bytes | complete
for output in [$pending $later] {
	failure $output
	assert ($output.stderr | str contains 'failed to find the object, or to prove permission to it') $output.stderr
}

# The same push proved access to the other blob before the disconnect.
assert equal (tg --url $remote.url --token $alice.token read $other) 'other'
