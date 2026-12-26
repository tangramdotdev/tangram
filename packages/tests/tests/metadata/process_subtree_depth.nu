use ../../util/test.nu *

# The metadata of a process with a child reports the depth of the process subtree only to a caller with the process subtree permission.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } },
	verification: { permissions: { searches: { unnamed: true } } },
}

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let eve = tg login --raw --name eve | from json

# Put a process with a child as Alice.
let child = "pcs_00081061050r3gg28a1c60t3gf20"
let parent = "pcs_01041061050r3gg28a1c60t3gf208h44rm2mb1e60s38dhr78y3wg0"
let process_data = {
	command: "cmd_01041061050r3gg28a1c60t3gf208h44rm2mb1e60s38dhr78y3wg0",
	created_at: 0,
	finished_at: 0,
	host: "x86_64-linux",
	sandbox: "sbx_00041061050r3gg28a1c60t3gf20",
	status: "finished",
}
tg --token $alice.token process put --children '[]' ($process_data | insert id $child | to json)
let children = [{ process: { node: $child } }]
tg --token $alice.token process put --children ($children | to json) ($process_data | insert id $parent | to json)
tg --token $alice.token grant $bob.user.id process_subtree $parent | ignore
tg --token $alice.token grant $eve.user.id process_node $parent | ignore
tg --token $alice.token index

# Bob has the process subtree permission.
let metadata = tg --token $bob.token process metadata $parent | from json
assert equal $metadata.subtree.count 2
assert equal ($metadata.subtree | get --optional depth) 2 "the depth should be reported with the process subtree permission"

# Eve has only the process node permission.
let metadata = tg --token $eve.token process metadata $parent | from json
assert equal ($metadata.subtree | get --optional count) null
assert equal ($metadata.subtree | get --optional depth) null "the depth should not be reported without the process subtree permission"
