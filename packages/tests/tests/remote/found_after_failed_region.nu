use ../../util/test.nu *

# A region that fails does not prevent the server from finding an item on another remote.

# Start a region that answers every request with an error.
const failed_server_path = path self ../../util/failed_server.js
let instance = instance --primary-region west --regions [{ name: west }, { name: east }]
let socket = instance region url $instance east | str replace 'http+unix://' '' | url decode
mkdir ($socket | path dirname)
let supervisor = mktemp -d
track_supervisor $supervisor
tangram_tests_supervisor start --directory $supervisor --name region --ready-fd 3 -- node $failed_server_path $socket
let remote = server spawn --name remote
let local = server spawn --instance $instance --region west --directory (mktemp -d) --name local --url (instance region url $instance west)
tg --url $local.url remote put default $remote.url

# Each command finds an object or a finished process on the remote. Each gets its own item, because the server stores what it finds.
let path = artifact { tangram.ts: 'export default (name: string) => name;' }
let commands = [
	[object get --bytes]
	[object metadata]
	[object availability]
	[object touch]
	[process get]
	[process metadata]
	[process availability]
	[process touch]
	[process status]
	[process children]
	[process output]
	[process wait]
]
for command in $commands {
	let name = $command | str join ' '
	let id = if ($command | first) == process {
		let process = tg --url $remote.url build --detach --arg-string $name $path | str trim
		success (tg --url $remote.url wait $process | complete)
		$process
	} else {
		tg --url $remote.url put $"tg.blob\(($name | to json)\)" | referent node
	}
	tg --url $remote.url index
	let output = timeout 30s tg --url $local.url ...$command $id | complete
	success $output $"($name) should reach the remote"
}

# Each command finds a running process on the remote.
let path = artifact {
	tangram.ts: '
		export default async () => {
			let child = await tg.spawn`trap "" USR1; echo ready >&2; while read -r line; do echo "$line"; done`.stdin("pipe").stdout("log").stderr("log").sandbox().network(true);
			console.log(child.id);
			await child.wait();
		};
	'
}
let parent = tg --url $remote.url run --network=true --detach --raw $path | from json | get process | referent node
let length = ($parent | str length) + 1
let running = timeout 30s tg --url $remote.url log --no-timeout --length $length $parent | str trim

# Wait for the process to ignore the signal before sending it.
let output = timeout 30s tg --url $remote.url log $running --no-timeout --streams stderr --length 6 | complete
success $output
assert equal $output.stderr "ready\n" "the process should ignore the signal"
success (timeout 30s tg --url $local.url process signal --signal USR1 $running | complete) "a signal should reach the remote"
let attach = artifact {
	tangram.ts: $"
		export default async \(\) => {
			let process = await tg.Process.attach\('($running)'\);
			await process.detach\(\);
		};
	"
}
success (timeout 30s tg --url $local.url run $attach | complete) "an attach should reach the remote"
success ("input\n" | timeout 30s tg --url $local.url process stdio write --streams stdin $running | complete) "a stdio write should reach the remote"
success (timeout 30s tg --url $remote.url wait $running | complete)
let output = timeout 30s tg --url $local.url process stdio read --streams stdout $running | complete
success $output "a stdio read should reach the remote"
assert equal $output.stdout "input\n"

# Each command finds a sandbox on the remote.
let sandbox = tg --url $remote.url sandbox create --no-time-to-live --wait | referent node
for command in [[get] [processes] [status --until started] [stop] [start] [destroy] [wait]] {
	let output = timeout 30s tg --url $local.url sandbox ...$command $sandbox | complete
	success $output $"sandbox ($command | first) should reach the remote"
}

# The failure of the region is reported when no location has the item.
let output = tg --url $local.url object get --bytes blb_010000000000000000000000000000000000000000000000000000 | complete
failure $output
assert ($output.stderr | str contains "the server failed")

# The regions are not asked for the ID of a named node, because they share its names, unless the location names only them.
let missing = tg --url $remote.url group create missing | from json | get id
tg --url $remote.url group delete missing
let output = timeout 30s tg --url $local.url group get $missing | complete
failure $output
assert not ($output.stderr | str contains "the server failed") "the region should not be asked for the ID of a group"
let output = timeout 30s tg --url $local.url group get --location='local(east)' $missing | complete
failure $output
assert ($output.stderr | str contains "the server failed") "the region should be asked when the location names only it"
