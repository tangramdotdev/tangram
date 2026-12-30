use ../../util/test.nu *

# Build two outputs so GET and pull each start with a missing file.
let token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
}
let alice = tg login --raw --name alice | from json
let path = artifact { tangram.ts: 'export const first = () => tg.file("first"); export const second = () => tg.file("second");' }
let outputs = [first second] | each {|name|
	let process = tg --token $alice.token build --detach $'($path)#($name)' | referent node
	let file = (tg --token $alice.token wait $process | from json).output.value | referent node
	{ process: $process, file: $file }
}
tg --token $token index

# Fetch the processes as a local user without granting local access to their outputs.
let root = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
}
let user = tg login --raw --name user | from json
tg --token $user.token remote put default $remote.url
tg --token $user.token login --remote=default --name alice | ignore
for output in $outputs {
	tg --token $user.token get -r $output.process | ignore
}
tg --token $root index
advance_time $remote 2hr

# The processes are readable ancestors. The remote authorizes both file reads.
for output in $outputs {
	failure (tg --token $user.token get --local $output.file | complete)
	let paths = tg --token $user.token ancestors $output.file --until process --json | from json
	assert equal $paths [[$output.process]]
}
success (tg --token $user.token get -r $outputs.0.file | complete)
success (tg --token $user.token pull --eager $outputs.1.file | complete)
