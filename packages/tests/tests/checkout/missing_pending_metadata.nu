use ../../util/test.nu *

# Pull a missing directory without waiting for an unrelated local file's metadata.
let remote = server spawn --name remote
let id = tg --url $remote.url put --no-tokens 'tg.directory({"file": tg.file("remote")})' | referent node
tg --url $remote.url index
let local = server spawn --name local --config {
	advanced: { checkpoints: true }
	remotes: { default: { url: $remote.url } }
}
let path = $env.TMPDIR | path join 'checkout_remote'

# Pause storage updates before the unrelated file reaches the index.
let batch = checkpoint watch indexer.update.storage_and_metadata.batch
checkpoint wait $batch | ignore
tg put --no-tokens 'tg.file("unrelated")' | ignore
tg index --no-updates
let output = timeout 10s tg checkout $id --path $path | complete
checkpoint unwatch $batch
success $output "the checkout should pull the missing directory while metadata updates are paused"
assert equal (open --raw ($path | path join file)) 'remote'
