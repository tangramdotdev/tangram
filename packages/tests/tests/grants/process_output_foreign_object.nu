use ../../util/test.nu *

# A process can name an unreadable object as its output without gaining access to it.

let local = server spawn --config { verification: { permissions: { searches: { unnamed: true } } }, authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let eve = tg login --raw --name eve | from json

# Alice builds a private file.
let alice_path = artifact { tangram.ts: 'export default function () { return tg.file("topsecret"); }' }
let alice_process = tg --token $alice.token build --detach $alice_path | referent node
let file = (tg --token $alice.token wait $alice_process | from json).output.value | split row '?' | first

# Eve cannot read Alice's private file.
let denied = tg --token $eve.token get $file | complete
failure $denied "Eve should not read Alice's private file before the exploit."

# Eve builds a process whose output is Alice's private file, referenced by id.
let source = 'export default function () { return tg.File.withId("FILE_ID"); }' | str replace "FILE_ID" $file
let eve_path = artifact { tangram.ts: $source }
let eve_process = tg --token $eve.token build --detach $eve_path | referent node
let outcome = tg --token $eve.token wait $eve_process | from json
assert equal $outcome.exit 0 "a process may name an unreadable object as its output."
assert equal ($outcome.output.value | split row '?' | first) $file

# The relationship is stored on the process.
let process = tg --token $eve.token get $eve_process | from json
assert equal ($process.output.value | split row '?' | first) $file

# Reading the output fails only when Eve requests the object.
let leaked = tg --token $eve.token get $file | complete
failure $leaked "Eve must not read Alice's private file after naming it as her process output."
snapshot --normalize-ids $leaked.stderr '
	error an error occurred
	-> failed to get the reference
	   reference = fil_010000000000000000000000000000000000000000000000000000

'
