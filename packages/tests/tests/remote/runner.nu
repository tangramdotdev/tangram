use ../../util/test.nu *

# A runner owns no remotes, so it lists none, fails to find a named remote, and may not add or delete one.

let remote = server spawn --name remote
let root = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } },
}
let runner = tg --token $root runner create | from json
let token = tg --token $root token create --principal $runner.data.id | from json
assert equal (tg --token $token.string whoami) $runner.data.id "the runner token should authenticate as the runner"

# The root principal owns a remote.
tg --token $root remote put default $remote.url
let default = tg --token $root remote get default | from json
assert equal $default.url $remote.url "the root principal should own the remote"

# A runner lists no remotes.
assert equal (tg --token $token.string remote list | from json) [] "a runner should own no remotes"

# A runner fails to find a named remote.
let output = tg --token $token.string remote get default | complete
failure $output "a runner should not find a named remote"
assert ($output.stderr | str contains "failed to find the remote") $"the request should fail to find the remote: ($output.stderr)"

# A runner may not add a remote, or delete one by ID.
let output = tg --token $token.string remote put other $remote.url | complete
failure $output "a runner should not add a remote"
assert ($output.stderr | str contains "a runner cannot own remotes; set runner.remote in the runner's configuration") $"the request should tell the runner to configure its remote: ($output.stderr)"
let output = tg --token $token.string remote delete $default.id | complete
failure $output "a runner should not delete a remote by ID"
assert ($output.stderr | str contains "a runner cannot own remotes; set runner.remote in the runner's configuration") $"the request should tell the runner to configure its remote: ($output.stderr)"
assert equal (tg --token $root remote get default | from json).url $remote.url "the remote should remain"
