use ../../util/test.nu *

# Enter all registered ancestors and restore them after leaving an isolated child.
let local = server spawn
$env.XDG_STATE_HOME = $env.TMPDIR
let path = artifact {
	home: {
		tangram.ts: 'export const env = () => tg.file("#!/bin/sh\nexec env \"$@\" STACK=$STACK/home", { executable: true });'
	}
	code: {
		tangram.ts: 'export const env = () => tg.file("#!/bin/sh\nexec env \"$@\" STACK=$STACK/code", { executable: true });'
		website: {
			tangram.ts: 'export const env = () => tg.file("#!/bin/sh\nexec env \"$@\" STACK=$STACK/web", { executable: true });'
			src: { file: 'hello' }
		}
		compiler: {
			tangram.ts: 'export const env = () => tg.file("#!/bin/sh\nexec env \"$@\" STACK=$STACK/rust", { executable: true });'
		}
	}
}
cd $path
tg env directory add code/website
tg environment directory add code
tg env directory add --no-inherit code/compiler
assert equal (tg env directory list --json | from json | get inherit) [true false true]

let output = ^bash -ec '
	unset TANGRAM_ENVIRONMENT_STATE PROMPT_COMMAND
	export STACK=host
	cd code/website/src
	eval "$(tg shell integration bash)"
	tg env activate --protect ../../../home#env
	show() {
		eval "$PROMPT_COMMAND"
		echo "$STACK"
	}
	show
	cd ..
	show
	sed "s|/code|/workspace|" ../tangram.ts > updated
	mv updated ../tangram.ts
	tg env reload
	show
	cd ../compiler
	show
	cd ..
	show
	cd website
	show
	tg env deactivate
	show
	cd ../..
	show
	cd code/website
	show
' | complete
success $output
snapshot $output.stdout '
	host/home/code/web
	host/home/code/web
	host/home/workspace/web
	host/rust
	host/home/workspace
	host/home/workspace/web
	host/home/workspace
	host/home
	host/home/workspace/web

'
