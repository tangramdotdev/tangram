use ../../util/test.nu *

# A name resolves to the first remote in the order of the remotes' names that has it, and a remote before that one that fails is an error, while an ID is found on any remote that has it.

let remote = server spawn --name remote
let stopped = server spawn --name stopped

# Tag a different object on each remote.
let object = tg --url $remote.url put 'tg.file("remote")' | referent node
tg --url $remote.url tag foo $object
let tag = tg --url $remote.url tag get foo | from json | get id
let stopped_object = tg --url $stopped.url put 'tg.file("stopped")' | referent node
tg --url $stopped.url tag foo $stopped_object

# Resolve with a response ttl of zero, so that every get asks the remotes.
let first_stopped = server spawn --name first-stopped --config {
	responses: { ttl: 0 }
	remotes: { entries: { a: { url: $stopped.url }, b: { url: $remote.url } } }
}
let second_stopped = server spawn --name second-stopped --config {
	responses: { ttl: 0 }
	remotes: { entries: { a: { url: $remote.url }, b: { url: $stopped.url } } }
}

# Each server prefers its first remote while both are running.
assert equal (tg --url $first_stopped.url tag get foo | from json | get target.id) $stopped_object
assert equal (tg --url $second_stopped.url tag get foo | from json | get target.id) $object

server stop $stopped

# The failure of the first remote is reported instead of the item of the second.
let output = timeout 30s tg --url $first_stopped.url tag get foo | complete
failure $output "the failure of a remote before the one that has the tag should be reported"
assert ($output.stderr | str contains "remote = a")

# The failure of the second remote does not matter when the first has the tag.
let output = timeout 30s tg --url $second_stopped.url tag get foo | complete
success $output "the failure of a remote after the one that has the tag should not matter"
assert equal ($output.stdout | from json | get target.id) $object

# The failure of the second remote is reported when the first does not have the tag.
let output = timeout 30s tg --url $second_stopped.url tag get missing | complete
failure $output
assert ($output.stderr | str contains "remote = b")

# An ID is found on the running remote in either order.
for local in [$first_stopped $second_stopped] {
	let output = timeout 30s tg --url $local.url tag get $tag | complete
	success $output "the tag's ID should be found on the running remote"
	assert equal ($output.stdout | from json | get target.id) $object
	let output = timeout 30s tg --url $local.url object get --bytes $object | complete
	success $output "the object's ID should be found on the running remote"
}

# A name on the server itself is found although its first remote fails.
let local_object = tg --url $first_stopped.url put 'tg.file("local")' | referent node
tg --url $first_stopped.url tag --local foo $local_object
let output = timeout 30s tg --url $first_stopped.url tag get foo | complete
success $output "a local tag should not depend on the remotes"
assert equal ($output.stdout | from json | get target.id) $local_object
