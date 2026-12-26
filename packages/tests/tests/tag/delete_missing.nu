use ../../util/test.nu *

# Deleting tags fails with not found when there is nothing to delete, on the server and on a remote.

let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}

for location in [[] [--remote]] {
	for arg in [[missing] [--recursive missing] [--recursive 'missing/*']] {
		let output = tg --url $local.url tag delete ...$location ...$arg | complete
		failure $output $"deleting ($arg | str join ' ') should fail"
		assert ($output.stderr | str contains "404 Not Found") $"deleting ($arg | str join ' ') should fail with not found: ($output.stderr)"
		assert ($output.stderr | str contains "failed to find the tag")
	}
}

# A second delete of a tag fails with not found.
let id = tg --url $local.url put 'tg.file("test")' | referent node
tg --url $local.url tag foo $id
let output = tg --url $local.url tag delete foo | from json
assert equal $output.deleted.specifier [foo]
let output = tg --url $local.url tag delete foo | complete
failure $output
assert ($output.stderr | str contains "404 Not Found")
