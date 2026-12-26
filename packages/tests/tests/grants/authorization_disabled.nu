use ../../util/test.nu *

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } },
	verification: { permissions: { unnamed: false } },
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

# Bob can read the file by ID while Alice's tag remains private.
let file = tg --token $alice.token put 'tg.file("hello")' | referent node
tg --token $alice.token tag put alice/greeting $file
success (tg --token $alice.token tag get alice/greeting | complete)
failure (tg --token $bob.token tag get alice/greeting | complete)
success (tg --token $bob.token get $file | complete)

# Bob can read the process by ID. Only Alice can signal it.
let path = artifact { tangram.ts: 'export default async function () { await tg.sleep(30); }' }
let process = tg --token $alice.token run --network=true --detach $path | referent node
success (tg --token $bob.token get $process | complete)
failure (tg --token $bob.token process signal $process --signal KILL | complete)
success (tg --token $alice.token process signal $process --signal KILL | complete)

# Reading the sandbox does not give Bob control over it.
let sandbox = tg --token $alice.token sandbox create --wait | referent node
success (tg --token $bob.token sandbox get $sandbox | complete)
failure (tg --token $bob.token sandbox destroy $sandbox | complete)
success (tg --token $alice.token sandbox destroy $sandbox | complete)
