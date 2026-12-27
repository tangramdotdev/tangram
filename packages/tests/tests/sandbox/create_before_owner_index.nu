use ../../util/test.nu *

# A user creates a sandbox before the index has the user.

let root_token = random chars
let local = server spawn --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	checkpoints: true,
}

# Hold the user's write in the database index queue.
let queue = checkpoint watch indexer.database_index_queue.named_node --token $root_token
let alice = tg login --raw --name alice | from json
checkpoint wait $queue | ignore

# Create a sandbox, and let the index have the user once the create waits for it.
let wait = checkpoint watch index.wait.database_index_queue --token $root_token
let create = job spawn {
	let id = job id
	timeout 50s tg --token $alice.token sandbox create --no-network | complete | job send --tag $id 0
}
checkpoint wait $wait | ignore
checkpoint unwatch $queue
checkpoint unwatch $wait
let output = job recv --tag $create --timeout 50sec
success $output "the user should create the sandbox"
tg --token $alice.token sandbox destroy ($output.stdout | referent node)
