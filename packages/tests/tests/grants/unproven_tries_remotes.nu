use ../../util/test.nu *

# A local item to which the client proves no permission does not prevent the server from trying the remotes.

let remote = server spawn --name remote
let local = server spawn --name local --config {
	authentication: { users: { providers: { insecure: true } } },
}
let alice = tg --url $local.url login --raw --name alice | from json
let bob = tg --url $local.url login --raw --name bob | from json
for user in [$alice $bob] {
	tg --url $local.url --token $user.token remote put default $remote.url
}

let commands = [
	...([[get --bytes] [metadata] [availability] [touch]] | each {|command| { command: $command, kind: object } })
	...([[get] [metadata] [availability] [touch] [status] [children] [output]] | each {|command| { command: $command, kind: process } })
]
let path = artifact { tangram.ts: 'export default (name: string) => name;' }
for item in $commands {
	let name = $'($item.kind) ($item.command | first)'

	# Store the same item on both servers, on the local server as Alice, with its own item for each command because the server remembers the permissions that Bob proves.
	let id = if $item.kind == 'object' {
		tg --url $remote.url put $"tg.blob\(($name | to json)\)" | referent node
	} else {
		let process = tg --url $remote.url build --detach --arg-string $name $path | str trim
		success (tg --url $remote.url wait $process | complete)
		$process
	}
	tg --url $remote.url index
	tg --url $local.url --token $alice.token pull $id
	tg --url $local.url --token $alice.token index

	# Bob finds the item on the remote.
	let output = tg --url $local.url --token $bob.token $item.kind ...$item.command $id | complete
	success $output $'($name) should reach the remote'
}
