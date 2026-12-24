use ../../util/test.nu *

# Getting a local directory recursively can require reading a file from a remote.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}
let directory = tg --url $remote.url put 'tg.directory({ "file": tg.file("hello") })' | referent node
let bytes = tg --url $remote.url get --bytes $directory
let local_directory = $bytes | tg put --bytes --kind dir
assert equal $local_directory $directory

failure (tg get --local --depth 2 $directory | complete)
let output = tg get --depth 2 $directory | complete
success $output
assert ($output.stdout | str contains '"contents"')
