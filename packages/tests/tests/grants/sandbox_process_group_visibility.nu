use ../../util/test.nu *

# Group members can read processes owned by their group, and an explicit process grant confers access to others.

let local = server spawn --config { verification: { permissions: { searches: { unnamed: true } } }, authentication: { users: { providers: { insecure: true } } } }

let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let carol = tg login --raw --name carol | from json
let eve = tg login --raw --name eve | from json

tg --token $alice.token group create team
tg --token $alice.token group members add team $bob.user.id
tg --token $alice.token group members add team $carol.user.id

# Bob builds a private process and another in a sandbox owned by the team.
let private_path = artifact { tangram.ts: 'export default function () { return tg.file("group-visibility-private"); }' }
let private = tg --token $bob.token build --detach $private_path | referent node
tg --token $bob.token wait $private | complete | ignore

let team_path = artifact { tangram.ts: 'export default function () { return tg.file("group-visibility-team"); }' }
let process = tg --token $bob.token build --detach --group team $team_path | referent node
tg --token $bob.token wait $process | complete | ignore

# Carol can read the team-owned process through her group membership, but not Bob's private process.
success (tg --token $carol.token get $process | complete) "a group member should read a process owned by the group"
failure (tg --token $carol.token get $private | complete) "a group member must not read another member's private process"
let denied = tg --token $eve.token get $process | complete
failure $denied "an outsider must not read a process owned by a group"
snapshot --normalize-ids $denied.stderr '
	error an error occurred
	-> failed to get the reference
	   reference = pcs_0000000000000000000000000000

'

# An explicit process grant provides access to someone outside the group.
tg --token $bob.token grant $eve.user.id process_subtree $process
success (tg --token $eve.token get $process | complete) "a process grant should allow reading the process"
