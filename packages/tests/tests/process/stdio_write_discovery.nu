use ../../util/test.nu *

# A writer with just a process ID finds the remote with the process and sends it the entire stdin stream.
let remote = server spawn --name remote
let other = server spawn --name other
let local = server spawn --name local --config {
	remotes: { default: { url: $remote.url }, other: { url: $other.url } },
}
let path = artifact {
	tangram.ts: '
		export default async () => {
			let child = await tg.spawn`while read -r line; do echo "$line"; done`
				.stdin("pipe")
				.stdout("log")
				.sandbox()
				.network(true);
			console.log(child.id);
			await child.wait();
		};
	'
}

for locations in [[] ["--remote=other,default"]] {
	let parent = tg --url $remote.url run --network=true --detach --verbose $path | from json
	let length = ($parent.process | referent node | str length) + 1
	let child = timeout 30s tg --url $remote.url log --no-timeout --length $length $parent.process | str trim

	# A local-only write must not reach the remote.
	let local_write = "local\n" | timeout 10s tg --url $local.url process stdio write --local $child --stream stdin | complete
	failure $local_write "the child only runs on the remote"
	assert not equal $local_write.exit_code 124

	let input = "hello\nworld\n"
	success ($input | timeout 30s tg --url $local.url process stdio write ...$locations $child --stream stdin | complete)
	timeout 30s tg --url $remote.url wait $parent.process | ignore
	let output = timeout 30s tg --url $remote.url process stdio read --stream stdout $child | complete
	success $output
	assert equal $output.stdout $input
}
