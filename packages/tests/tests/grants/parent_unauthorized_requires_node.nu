use ../../util/test.nu *

# Acting on a process or a sandbox that the caller can read without the parent permission is unauthorized, and acting on one that the caller cannot read fails as if it did not exist.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } },
	verification: { permissions: { searches: true } },
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let eve = tg login --raw --name eve | from json

# Alice creates a running process and a sandbox, which Bob can read and Eve cannot.
let path = artifact {
	tangram.ts: '
		export default async () => {
			let child = await tg.spawn`while read -r line; do echo "$line"; done`.stdin("pipe").stdout("pipe").sandbox().network(true);
			console.log(child.id);
			await child.wait();
		};
	'
}
let parent = tg --token $alice.token run --network=true --detach --raw $path | from json | get process | referent node
let length = ($parent | str length) + 1
let process = timeout 30s tg --token $alice.token log --no-timeout --length $length $parent | str trim
success (timeout 30s tg --token $alice.token process status --until started $process | complete)
let sandbox = tg --token $alice.token sandbox create --no-time-to-live --wait | referent node
tg --token $alice.token grant $bob.user.id node $process
tg --token $alice.token grant $bob.user.id node $sandbox
tg --token $alice.token index

let run_path = artifact { tangram.ts: 'export default () => 5;' }
let commands = [
	[command, existing, missing];
	[{|id| [process signal --signal USR1 $id] }, $process, pcs_0006hb7qf6d5rcqcvbc17nk7hmcm]
	[{|id| [process stdio write --streams stdin $id] }, $process, pcs_0006hb7qf6d5rcqcvbc17nk7hmcm]
	[{|id| [process stdio write --streams stdout $id] }, $process, pcs_0006hb7qf6d5rcqcvbc17nk7hmcm]
	[{|id| [process stdio read --streams stdout $id] }, $process, pcs_0006hb7qf6d5rcqcvbc17nk7hmcm]
	[{|id| [sandbox stop $id] }, $sandbox, sbx_0006hb7qf6d5rcqcvbc17nk7hmcm]
	[{|id| [sandbox start $id] }, $sandbox, sbx_0006hb7qf6d5rcqcvbc17nk7hmcm]
	[{|id| [sandbox destroy $id] }, $sandbox, sbx_0006hb7qf6d5rcqcvbc17nk7hmcm]
	[{|id| [run $"--sandbox=($id)" $run_path] }, $sandbox, sbx_0006hb7qf6d5rcqcvbc17nk7hmcm]
]
for row in $commands {
	let run = {|token, id|
		let output = "input\n" | timeout 30s tg --token $token ...(do $row.command $id) | complete
		$output | update stderr { str replace --all $id ID }
	}
	let title = do $row.command ID | first 3 | str join ' '
	let output = do $run $bob.token $row.existing
	failure $output $"($title) should fail without the parent permission"
	# A spawn reports its error in a stream, whose status does not carry the kind.
	if ($title !~ '^run') {
		assert ($output.stderr | str contains '403 Forbidden') $"($title) should be forbidden: ($output.stderr)"
	}
	assert ($output.stderr | str contains 'unauthorized') $"($title) should be unauthorized: ($output.stderr)"

	let expected = do $run $eve.token $row.missing
	let output = do $run $eve.token $row.existing
	failure $expected $"($title) should fail for a missing item"
	assert not ($expected.stderr | str contains 'unauthorized') $"($title) should not be unauthorized for a missing item: ($expected.stderr)"
	assert equal $output $expected $"($title) should not reveal whether the item exists"
}
success (tg --token $alice.token sandbox get $sandbox | complete) "the sandbox should not be destroyed"
