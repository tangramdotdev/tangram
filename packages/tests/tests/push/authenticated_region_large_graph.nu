use ../../util/test.nu *

# Pushing a large graph to an authenticated region in a multi-region cloud
# instance completes under bidirectional backpressure.

# Use sync channels of one message and small HTTP/2 stream windows, so that a graph of a few hundred objects fills them in both directions.
let backpressure = {
	http: { http2: { connection_window_size: 65_535, stream_window_size: 1_024 } },
	sync: {
		channel_capacity: 1,
		get: { channel_capacity: 1 },
		message_channel_capacity: 1,
		push_channel_capacity: 1,
		put: { channel_capacity: 1 },
	},
}
let regions = [
	{ name: a },
	{ name: b },
]
let instance = instance --cloud --primary-region a --regions $regions --config ($backpressure | merge {
	authentication: { users: { providers: { insecure: true } } },
})
let remote_region_a = server spawn --instance $instance --region a --name remote-region-a --url (instance region url $instance a)
let remote_region_b = server spawn --instance $instance --region b --name remote-region-b --url (instance region url $instance b)
assert ($instance.directory? == null) 'a cloud instance must not own a directory'
assert ($remote_region_a.directory != $remote_region_b.directory) 'cloud servers must own separate directories'
let alice = tg --url $remote_region_a.url login --verbose --name alice | from json
let local = server spawn --name local --config ($backpressure | merge {
	remotes: { default: { token: $alice.token, url: $remote_region_b.url } },
})

# Create enough distinct files to exercise backpressure in both directions.
let path = mktemp -d | path join source
mkdir $path
for directory_index in 0..<5 {
	let child = $path | path join $'directory_($directory_index)'
	mkdir $child
	for file_index in 0..<40 {
		$'contents ($directory_index) ($file_index)' | save ($child | path join $'file_($file_index).txt')
	}
}
let directory = tg --url $local.url checkin --no-tokens $path | referent node
tg --url $local.url index
let metadata = tg --url $local.url object metadata $directory | from json
assert ($metadata.subtree.count > 400)

let push = job spawn {
	let job_id = job id
	let output = tg --url $local.url push $directory | complete
	$output | job send --tag $job_id 0
}
let output = try { job recv --tag $push --timeout 10sec } catch { null }
if $output == null {
	error make { msg: 'the push timed out' }
}
success $output

tg --url $remote_region_b.url index
let availability = tg --url $remote_region_b.url --token $alice.token object availability $directory --local | from json
assert equal $availability.subtree true
