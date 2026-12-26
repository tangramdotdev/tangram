use ../../util/test.nu *

# Write on a process's owner confers parent authority on the process and its descendants, and so does an explicit parent grant.

let local = server spawn --config { verification: { permissions: { searches: { unnamed: true } } }, authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let eve = tg login --raw --name eve | from json

tg --token $alice.token group create team
tg --token $alice.token grant $bob.user.id write team

let parent_path = artifact { tangram.ts: 'export default async () => { console.log(tg.process.env.TANGRAM_TOKEN); await tg.sleep(30); }' }
let parent = tg --token $alice.token run --network=true --detach --raw --owner team $parent_path | from json
timeout 30s tg --token $alice.token log --no-timeout --length 1 $parent.process | ignore
let token = tg --token $alice.token log $parent.process

let child_path = artifact { tangram.ts: 'export default async () => { await tg.sleep(30); }' }
let child_object = tg --token $alice.token checkin $child_path | referent node
tg --token $alice.token grant public object_subtree $child_object
let child = tg --token $token run --network=true --detach $child_object | referent node
tg --token $alice.token index --database

success (tg --token $bob.token process get $child | complete) "write on the owner should permit reading a descendant process"
let signaled = tg --token $eve.token process signal $child --signal KILL | complete
failure $signaled "a principal without write on the owner must not signal a descendant process"
failure (tg --token $eve.token process get $child | complete) "a principal without write on the owner must not read a process"

tg --token $alice.token grant $eve.user.id process_parent $parent.process
success (tg --token $eve.token process signal $child --signal KILL | complete) "an explicit parent grant should permit signaling a descendant process"

tg --token $alice.token process wait $child | complete | ignore
assert equal (tg --token $alice.token process status $child | from json | get status | get 0) "finished" "the child should finish after Eve signals it"
tg --token $alice.token process signal $parent.process --signal KILL | complete | ignore
