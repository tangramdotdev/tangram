use ../../util/test.nu *

# Metadata is masked by the indexed permissions for the authenticated principal.

let local = server spawn --config { verification: { permissions: { searches: { unnamed: true } } }, authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

let directory = tg --token $alice.token put 'tg.directory({ "a.txt": tg.file("aaa"), "b.txt": tg.file("bbb") })' | referent node
tg --token $alice.token index

let alice_object_metadata = tg --token $alice.token metadata $directory | from json
assert equal $alice_object_metadata.subtree.count 5 "Alice should see the object subtree metadata after indexing."
assert ($alice_object_metadata.subtree.size > $alice_object_metadata.node.size) "Alice should see the full object subtree metadata."

let output = tg --token $bob.token metadata $directory | complete
failure $output "Bob should not be able to get Alice's object metadata without permission."
snapshot --normalize-ids $output.stderr '
	error an error occurred
	-> failed to get the object metadata
	   id = dir_010000000000000000000000000000000000000000000000000000
	-> failed to find the object, or to prove permission to it

'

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
tg --token $alice.token index

let alice_process_metadata = tg --token $alice.token metadata $parent | from json
assert equal $alice_process_metadata.subtree.count 2 "Alice should see the process subtree metadata after indexing."
assert equal ($alice_process_metadata.node | columns) [error_objects log_objects output_objects] "Alice should see complete process aspects with no objects."

let output = tg --token $bob.token metadata $parent | complete
failure $output "Complete process aspects with no objects should not reveal to Bob that the process exists."

tg --token $alice.token grant $bob.user.id process_node $parent | ignore
let bob_process_metadata = tg --token $bob.token metadata $parent | from json
assert equal ($bob_process_metadata.node | columns) [error_objects log_objects output_objects] "Bob should see complete process node aspects with no objects."
assert equal ($bob_process_metadata.subtree | columns) [error_objects log_objects output_objects] "Bob should see complete process subtree aspects with no objects."
