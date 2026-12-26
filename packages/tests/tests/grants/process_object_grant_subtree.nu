use ../../util/test.nu *

# A direct grant and a cached subtree grant authorize spawning commands.

let root = random chars
let local = server spawn --config {
	verification: { permissions: { searches: { unnamed: true } } },
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
}
let bob = tg login --raw --name bob | from json
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let host = $'((^uname -m | str replace arm64 aarch64))-((^uname -s | str lowercase))'

def command-id [root: string, host: string, executable: string] {
	let command = { executable: $executable, host: $host } | to json --raw
	tg --token $root put $"tg.command\(($command))" | referent node
}

let proven = command-id $root $host '/bin/true'
let granted = command-id $root $host '/bin/false'
tg --token $root grant $bob.user.id object_subtree $granted | ignore
tg --token $root index --database

let headers = { Authorization: $'Bearer ($bob.token)', 'Content-Type': 'application/json' }
let denied = http get --allow-errors --full --headers $headers --unix-socket $socket $'http://localhost/objects/($proven)'
assert equal $denied.status 404
tg --token $root grant $bob.user.id object_subtree $proven
tg --token $root index --database
tg --token $bob.token object get $proven | ignore

def spawn [socket: string, headers: record, command: string] {
	let arg = { command: $command, sandbox: {}, stderr: 'null', stdin: 'null', stdout: 'null' } | to json --raw
	let response = http post --raw --max-time 10sec --headers ($headers | insert Accept 'text/event-stream') --unix-socket $socket 'http://localhost/processes/spawn' $arg
	let output = $response | lines | where { $in starts-with 'data: ' } | last | str substring 6.. | from json
	assert ($output.process? != null) $'the spawn must be authorized: ($response)'
}

spawn $socket $headers $proven
spawn $socket $headers $granted
