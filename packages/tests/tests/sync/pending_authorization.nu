use ../../util/test.nu *

# Access to objects in a pending push is scoped to the uploading principal.
let root_token = random chars
let store = { object_concurrency: 8, object_max_batch: 1 }
let remote = server spawn --cloud --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	sync: {
		service: { request_ack_timeout: 0.2, retry: { backoff: 0.05, jitter: 0.05, max_delay: 0.2, max_retries: 2 } },
		get: { store: { lmdb: $store, memory: $store, scylla: $store } },
	},
}
let alice = tg --url $remote.url login --raw --name alice | from json
let bob = tg --url $remote.url login --raw --name bob | from json
let alice_local = server spawn --name alice-local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}
let bob_local = server spawn --name bob-local --config {
	remotes: { entries: { default: { token: $bob.token, url: $remote.url } } },

}

# Hold Alice's private object before storage and leave a second object held to keep the sync open.
let private = tg --url $alice_local.url put 'tg.file("private")' | referent node
let blocker = tg --url $alice_local.url put 'tg.file("blocker")' | referent node
let private_watch = tg --url $remote.url --token $root_token checkpoint watch sync.get.store.object --params ({ id: $private } | to json --raw) | from json | get watch
let blocker_watch = tg --url $remote.url --token $root_token checkpoint watch sync.get.store.object --params ({ id: $blocker } | to json --raw) | from json | get watch
let ack_watch = tg --url $remote.url --token $root_token checkpoint watch sync.service.ack --params ({ node: $private } | to json --raw) | from json | get watch
let push = job spawn {
	let job_id = job id
	let output = tg --url $alice_local.url push $private $blocker | complete
	$output | job send --tag $job_id 0
}
tg --url $remote.url --token $root_token checkpoint wait --timeout 10s sync.get.store.object $private_watch | ignore
# Alice can read her upload as it becomes available.
let socket = $remote.url | str replace 'http+unix://' '' | url decode | path expand
let read = job spawn {
	let job_id = job id
	let output = http get --allow-errors --full --max-time 30sec --unix-socket $socket --headers {
		Accept: 'application/json',
		Authorization: $'Bearer ($alice.token)',
	} $'http://localhost/objects/($private)'
	$output | job send --tag $job_id 0
}
tg --url $remote.url --token $root_token checkpoint wait --timeout 10s sync.service.ack $ack_watch | ignore
tg --url $remote.url --token $root_token checkpoint unwatch sync.service.ack $ack_watch
tg --url $remote.url --token $root_token checkpoint unwatch sync.get.store.object $private_watch
# The concurrent storage lookup saw missing bytes; the authorized read retries after availability is proven.
assert equal (job recv --tag $read --timeout 10sec | get status) 200
let output = http get --allow-errors --full --max-time 10sec --unix-socket $socket --headers {
	Accept: 'application/json',
	Authorization: $'Bearer ($alice.token)',
} $'http://localhost/objects/($private)'
assert equal $output.status 200
tg --url $remote.url --token $root_token checkpoint wait --timeout 10s sync.get.store.object $blocker_watch | ignore
tg --url $remote.url --token $root_token checkpoint unwatch sync.get.store.object $blocker_watch
success (job recv --tag $push --timeout 10sec) "Alice's push must finish"

# Polling must not expose stored bytes without authorization.
failure (tg --url $remote.url --token $bob.token get --local $private | complete) "storage alone must not authorize Bob's read"
