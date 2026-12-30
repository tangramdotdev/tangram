use ../../util/test.nu *

# Three processes produce the same file.
let source = server spawn --name source
let path = artifact {
	tangram.ts: '
		export const first = () => tg.file("shared");
		export const second = () => tg.file("shared");
		export const third = () => tg.file("shared");
	'
}
let processes = [first second third] | each {|name|
	let process = tg build --detach $'($path)#($name)' | referent node
	tg wait $process | ignore
	$process
} | sort
let file = tg process output $processes.0 --json | from json | get value | referent node
tg index

# Cache the first process under a different remote name. Each page can visit one parent.
let cache = server spawn --name cache --config {
	remotes: { entries: { default: { url: $source.url }, other: { url: $source.url } } }
	verification: { permissions: { max_ancestor_visits: 1 } }
}
tg get --remote=other $processes.0 | ignore
tg get --remote=default $processes.1 | ignore
tg get --remote=default $processes.2 | ignore
tg index
let expected = [[$processes.1] [$processes.2]]
let page = tg ancestors $file --local --until process --until-remote default --raw | from json
assert equal $page.paths []
assert equal $page.next [$processes.0]
assert equal (tg ancestors $file --until process --until-remote default --all --json | from json) $expected
assert equal (tg ancestors $file --local --until process --until-remote other --all --json | from json) [[$processes.0]]
assert equal (tg ancestors $file --remote --until process --until-remote default --all --json | from json) []
failure (tg ancestors $file --local --remote | complete)
failure (tg ancestors $file --until-remote default | complete)
failure (tg ancestors $file --until directory --until-remote default | complete)

# Route the walk to the cache and interpret the filter in that index.
let client = server spawn --name client --config {
	remotes: { entries: { cache: { url: $cache.url } } }
}
assert equal (tg ancestors $file --json | from json) []
assert equal (tg ancestors $file --remote=cache --until process --until-remote default --all --json | from json) $expected
assert equal (tg ancestors $file --location remote:cache --until process --until-remote other --all --json | from json) [[$processes.0]]
