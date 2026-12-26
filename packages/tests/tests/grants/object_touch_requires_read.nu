use ../../util/test.nu *

# Touching an object must require read access: a principal that cannot read an object must not be able to touch it. An unreadable object should be masked as not found, otherwise touch is an existence oracle and lets any principal keep arbitrary objects alive against garbage collection.

let local = server spawn --config { verification: { permissions: { searches: { unnamed: true } } }, authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
let eve = tg login --raw --name eve | from json

# Alice builds a private file (object).
let path = artifact { tangram.ts: 'export default function () { return tg.file("topsecret"); }' }
let process = tg --token $alice.token build --detach $path | referent node
let file = (tg --token $alice.token wait $process | from json).output.value | split row '?' | first

# Eve cannot read Alice's private object.
let denied = tg --token $eve.token get $file | complete
failure $denied "Eve should not read Alice's private object."
snapshot --normalize-ids $denied.stderr '
	error an error occurred
	-> failed to get the reference
	   reference = fil_010000000000000000000000000000000000000000000000000000

'

# Eve must not be able to touch an object she cannot read; it should be masked as not found.
let touched = tg --token $eve.token object touch $file | complete
failure $touched "Eve must not touch an object she cannot read."
snapshot --normalize-ids $touched.stderr '
	error an error occurred
	-> failed to touch the object
	   id = fil_010000000000000000000000000000000000000000000000000000
	-> failed to find the object, or to prove permission to it

'
