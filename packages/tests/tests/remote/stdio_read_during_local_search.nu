use ../../util/test.nu *

# A stdio read of a process that only a remote has is served there while the local server still searches for the process, and delivers every byte once.

let remote = server spawn --name remote
let local = server spawn --name local --config {
	checkpoints: true,
	control: { read_timeout: 60 },
	remotes: { entries: { default: { url: $remote.url } } },
}

# Read stdout through the local server, let the pass without a search miss, and hold every later read, so that only the remote can answer whether or not the search reached its read before the remote answered.
def read_during_search [process: string] {
	let watch = checkpoint watch process.get.index --params { process: $process } --url $local.url
	let url = $local.url
	let read = job spawn {
		let id = job id
		timeout 20s tg --url $url process stdio read --no-timeout --streams stdout $process | complete | job send --tag $id 0
	}
	checkpoint pass $watch | ignore
	{ read: $read, watch: $watch }
}

# Read the pipe of a running process, which writes more than one chunk once its input ends.
let path = artifact {
	tangram.ts: '
		export default async () => {
			const child = await tg.spawn`while read -r line; do :; done; i=0; while [ $i -lt 20000 ]; do echo "line $i"; i=$((i + 1)); done`
				.stdin("pipe")
				.stdout("pipe")
				.sandbox()
				.network(true);
			console.log(child.id);
			await child.wait();
		};
	',
}
let parent = tg --url $remote.url run --network=true --detach --raw $path | from json | get process | referent node
let length = ($parent | str length) + 1
let child = timeout 30s tg --url $remote.url log --no-timeout --length $length $parent | str trim
let search = read_during_search $child
success ("" | timeout 30s tg --url $remote.url process stdio write --streams stdin $child | complete)
let output = job recv --tag $search.read --timeout 30sec
checkpoint unwatch $search.watch
success $output 'the remote should serve the pipe during the local search'
let expected = 0..<20000 | each { |i| $"line ($i)\n" } | str join
assert ($output.stdout == $expected) 'the read should deliver every byte of the pipe once'
timeout 30s tg --url $remote.url wait $parent | ignore

# Read the log of a finished process.
let path = artifact {
	tangram.ts: 'export default () => { console.log("first"); console.log("second"); };'
}
let process = tg --url $remote.url build --detach $path | referent node
tg --url $remote.url wait $process | ignore
tg --url $remote.url index
let search = read_during_search $process
let output = job recv --tag $search.read --timeout 30sec
checkpoint unwatch $search.watch
success $output 'the remote should serve the log during the local search'
assert equal $output.stdout "first\nsecond\n"
