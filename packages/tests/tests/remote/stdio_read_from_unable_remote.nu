use ../../util/test.nu *

# A remote that has a copy of a process without the process's stdio, or that is down, does not answer a stdio read that the local server can serve.

let root_token = random chars
let remote = server spawn --name remote
let local = server spawn --name local --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	checkpoints: true,
	control: { read_timeout: 60 },
	verification: { permissions: { searches: { unnamed: true } } },
}
let alice = tg --url $local.url login --raw --name alice | from json
let eve = tg --url $local.url login --raw --name eve | from json
for user in [$alice $eve] {
	tg --url $local.url --token $user.token remote put default $remote.url
}

# Finish a process whose child writes its stdout to a log or a pipe, and push a copy of the child without its stdout.
def push_child [stdout: string, text: string] {
	let path = artifact {
		tangram.ts: '
			export default async (stdout: "log" | "pipe", text: string) => {
				const child = await tg.spawn`echo ${text}`.stdout(stdout).sandbox().network(true);
				if (stdout === "pipe") {
					await child.stdout.text();
				}
				await child.wait();
				return child.id;
			};
		',
	}
	let parent = tg --url $local.url --token $alice.token run --network=true --detach --raw --arg-string $stdout --arg-string $text $path | from json | get process | referent node
	let child = tg --url $local.url --token $alice.token wait $parent | from json | get output
	tg --url $local.url --token $alice.token push --eager $child
	tg --url $remote.url index
	{ child: $child, parent: $parent, text: $text }
}

# The remote answers that it cannot serve a read of either copy.
let copies = [(push_child log first) (push_child pipe second)]
for copy in $copies {
	let output = timeout 20s tg --url $remote.url process stdio read --no-timeout --streams stdout $copy.child | complete
	failure $output 'a copy without its stdout should not be readable'
	assert ($output.stderr | str contains 'failed to find the process') 'the remote should report that the read was not found'
}

# Read the log of a copied process as Eve, whose permission on the parent the local server finds only with a search, and hold the search until the remotes have answered.
def read_log [copy: record, name: string] {
	for permission in [process_subtree process_subtree_log_objects] {
		tg --url $local.url --token $alice.token grant $eve.user.id $permission $copy.parent | ignore
	}
	tg --url $local.url --token $alice.token index --database
	let params = { process: $copy.child }
	let index = checkpoint watch process.get.index --params $params --token $root_token --url $local.url
	let remotes = checkpoint watch process.stdio.read.remotes --params $params --token $root_token --url $local.url
	let url = $local.url
	let read = job spawn {
		let id = job id
		timeout 20s tg --url $url --token $eve.token process stdio read --no-timeout --streams stdout $copy.child | complete | job send --tag $id 0
	}
	checkpoint pass $index | ignore
	checkpoint wait $index --after 0 | ignore
	checkpoint pass $remotes | ignore
	checkpoint unwatch $index
	let output = job recv --tag $read --timeout 30sec
	checkpoint unwatch $remotes
	success $output $'the local server should serve the log with ($name)'
	assert equal $output.stdout $"($copy.text)\n"
}
read_log $copies.0 'a copy without the log on the remote'
# Write a different log, because Eve's permission to the first log is cached.
let copy = push_child log third
server stop $remote
read_log $copy 'the remote down'
