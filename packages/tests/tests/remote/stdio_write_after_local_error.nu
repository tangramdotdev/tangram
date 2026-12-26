use ../../util/test.nu *

# A write to a process's stdin that this server refuses still reaches the process on a remote, and the refusal is reported when no other location has the process.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { users: { providers: { insecure: true } } },
}
let remote_alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
}
let alice = tg --url $local.url login --local --raw --name alice | from json
tg --url $local.url --token $alice.token remote put default $remote.url
tg --url $local.url --token $alice.token login --remote=default --name alice | ignore

# Start a process on the remote that reads its stdin.
let path = artifact {
	tangram.ts: '
		export default async () => {
			let child = await tg.spawn`read -r line; echo "$line"`.stdin("pipe").stdout("pipe").sandbox().network(true);
			console.log(child.id);
			let output = await child.stdout.text();
			await child.wait();
			return output;
		};
	'
}
let parent = tg --url $remote.url --token $remote_alice.token run --network=true --detach --raw $path | from json | get process | referent node
let length = ($parent | str length) + 1
let process = timeout 30s tg --url $remote.url --token $remote_alice.token log --no-timeout --length $length $parent | str trim

# Put public records of the process and of a process that no other server has on the local server, where only the root may write to them.
let command = tg --url $local.url --token $root_token put 'tg.command({ "executable": "/bin/true", "host": "x86_64-linux" })' | referent node
def put_process [id: string] {
	let data = { command: $command, created_at: 0, exit: 0, finished_at: 1, host: 'x86_64-linux', id: $id, status: 'finished', stdin: 'pipe' }
	$data | to json --raw | tg --url $local.url --token $root_token process put --children '[]' --local --public | ignore
}
let missing = 'pcs_00081061050r3gg28a1c60t3gf20'
put_process $process
put_process $missing
tg --url $local.url --token $root_token index

# The write reaches the process on the remote.
let output = "input\n" | timeout 30s tg --url $local.url --token $alice.token process stdio write --streams stdin $process | complete
success $output "the write should reach the process on the remote"
let outcome = timeout 30s tg --url $remote.url --token $remote_alice.token wait $parent | from json
assert equal $outcome.output "input\n" "the process on the remote should read the input"

# The local error is reported when no other location has the process.
let output = "input\n" | timeout 30s tg --url $local.url --token $alice.token process stdio write --streams stdin $missing | complete
failure $output
assert ($output.stderr | str contains 'unauthorized') "the local error should be reported"
