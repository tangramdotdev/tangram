use ../../util/test.nu *

# Reload a lower environment in place, keeping manual path edits and the layers above it.
let local = server spawn
$env.XDG_STATE_HOME = $env.TMPDIR
let path = artifact {
	home: {
		tangram.ts: 'export const env = () => tg.file("#!/bin/sh\nexec env \"$@\" PATH=\"/first:$PATH\" STACK=\"$STACK/home\" OLD=yes", { executable: true });'
	}
	updated: {
		tangram.ts: 'export const env = () => tg.file("#!/bin/sh\nexec env \"$@\" PATH=\"/second:$PATH\" STACK=\"$STACK/new\"", { executable: true });'
	}
	broken: {
		tangram.ts: 'export function env() { throw new Error("broken"); }'
	}
	project: {
		tangram.ts: 'export const env = () => tg.file("#!/bin/sh\nexec env \"$@\" STACK=\"$STACK/project\"", { executable: true });'
	}
}
cd $path
let output = ^bash -ec '
	unset TANGRAM_ENVIRONMENT_STATE PROMPT_COMMAND OLD
	export STACK=host
	original=$PATH
	eval "$(tg shell integration bash)"
	tg env activate --lock ./home#env
	export PATH=/user:$PATH
	tangram environment activate ./project#env
	echo "$STACK $OLD"
	bash -ec "
		eval \"\$(tg shell integration bash)\"
		tg env activate --lock ./home#env
		test \"\$STACK\" = host/home/project
		test \"\$PATH\" = \"/first:/user:$original\"
	"
	cp updated/tangram.ts home/tangram.ts
	cd project
	tg env activate ../home#env
	test "$PATH" = "/second:/user:$original"
	echo "$STACK ${OLD-unset}"
	tg env reload
	test "$PATH" = "/second:/user:$original"
	cp ../broken/tangram.ts tangram.ts
	sed "s|/second|/third|g" ../updated/tangram.ts > ../home/tangram.ts
	if tg env reload; then exit 1; fi
	test "$PATH" = "/second:/user:$original"
	echo "$STACK"
	tg env deactivate
	echo "$STACK"
	if tg env deactivate; then exit 1; fi
	echo "$STACK"
	tg env deactivate --force
	test "$PATH" = "/user:$original"
	echo "$STACK"
' | complete
success $output
snapshot $output.stdout '
	host/home/project yes
	host/new/project unset
	host/new/project
	host/new
	host/new
	host

'
