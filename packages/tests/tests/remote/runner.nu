use ../../util/test.nu *

# A runner owns its own remotes: it lists only its own, fails to find the root principal's, adds and deletes its own, and may not delete the root principal's or add a trusted remote.

let remote = server spawn --name remote
let root = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } },
}
let runner = tg --token $root runner create | from json
let token = tg --token $root runner token create $runner.data.id | from json
assert equal (tg --token $token.token whoami) $runner.data.id "the runner token should authenticate as the runner"

# The root principal owns a remote.
tg --token $root remote put default $remote.url
let default = tg --token $root remote get default | from json
assert equal $default.url $remote.url "the root principal should own the remote"

# A runner lists none of the root principal's remotes.
assert equal (tg --token $token.token remote list | from json) [] "a runner should own no remotes yet"

# A runner fails to find the root principal's remote.
let output = tg --token $token.token remote get default | complete
failure $output "a runner should not find the root principal's remote"
assert ($output.stderr | str contains "failed to find the remote") $"the request should fail to find the remote: ($output.stderr)"

# A runner adds its own remote, which the root principal does not see.
tg --token $token.token remote put other $remote.url
let remotes = tg --token $token.token remote list --expand | from json | get data | select name url
assert equal $remotes [{ name: other, url: $remote.url }] "the runner should own its remote"
let remotes = tg --token $root remote list --expand | from json | get data.name
assert equal $remotes [default] "the root principal should not see the runner's remote"

# A runner may not add a trusted remote.
let output = tg --token $token.token remote put --trusted trusted $remote.url | complete
failure $output "a runner should not add a trusted remote"
assert ($output.stderr | str contains "unauthorized") $"the request should be unauthorized: ($output.stderr)"

# A runner may not delete the root principal's remote by ID.
let output = tg --token $token.token remote delete $default.id | complete
failure $output "a runner should not delete the root principal's remote by ID"
assert equal (tg --token $root remote get default | from json).url $remote.url "the remote should remain"

# A runner deletes its own remote.
tg --token $token.token remote delete other
assert equal (tg --token $token.token remote list | from json) [] "the runner's remote should be deleted"
