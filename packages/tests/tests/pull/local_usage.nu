use ../../util/test.nu *

# A pull charges the caller for the entire subtree.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } },
	object: { ttt: 0 },
	usage: true,
}
let alice = tg login --verbose --name alice | from json
let eve = tg login --verbose --name eve | from json

# Alice stores a directory with a file and shares its referent with Eve.
let referent = tg --token $alice.token put 'tg.directory({ "file": tg.file("hello") })' | str trim
tg index
let alice_usage = tg --token $alice.token user usage | from json
assert ($alice_usage.object_count > 1) "the directory should have children"

tg --token $alice.token grant $eve.user.id object_subtree ($referent | referent node)
tg index --database
let output = tg --no-quiet --token $eve.token pull $referent | complete
success $output
tg index

# Eve is charged for the same objects as Alice.
let eve_usage = tg --token $eve.token user usage | from json
assert equal $eve_usage.object_count $alice_usage.object_count
assert equal $eve_usage.object_size $alice_usage.object_size
