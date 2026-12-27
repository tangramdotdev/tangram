use ../../util/test.nu *

# A remote answers for the metadata and the availability of a process that only the remote has, and a touch of it, without waiting for the local server to find that the process has no holder.

let remote = server spawn --name remote
let local = server spawn --name local --config {
	control: { read_timeout: 30 },
	remotes: { entries: { default: { url: $remote.url } } },
}

# Finish a process on the remote.
let path = artifact {
	tangram.ts: 'export default () => "remote";'
}
let process = tg --url $remote.url build --detach $path | referent node
tg --url $remote.url wait $process | ignore
tg --url $remote.url index

# Read and touch the process through the local server in less time than it waits for a holder.
for operation in [metadata availability touch] {
	let output = timeout 10s tg --url $local.url process $operation $process | complete
	success $output $'the remote should answer the ($operation) without waiting for a local holder'
}
