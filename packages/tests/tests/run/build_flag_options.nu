use ../../util/test.nu *

let local = server spawn

# The build and the run each receive their own arguments, environment and working directory.
let path = artifact {
	tangram.ts: '
		export default (...args) => {
			const { cwd, env } = tg.process;
			const build = [cwd, env.FIRST, env.SECOND, ...args].join(":");
			return tg.directory({
				start: tg.file(`#!/bin/sh\necho "${build}"\necho "$PWD:$FIRST:$SECOND:$#:$1:$2:$3"`, { executable: true }),
			});
		}
	'
	make: (file --executable "#!/bin/sh\nexit 42")
}
let cwd = mktemp -d | path expand
let args = [
	--build-cwd /
	--build-env-string FIRST=one --build-env-value 'SECOND="two"'
	--build-arg-string a --build-arg-value 2 --build-arg-string c
	-x start -C $cwd -e FIRST=three -E SECOND=4
	-a d -A 5 $path f
]
for output in [(tg run -b ...$args | complete) (tgx ...$args | complete)] {
	success $output
	assert equal $output.stdout $"/:one:two:a:2:c\n($cwd):three:4:3:d:5:f\n"
}

# An explicit build executable overrides the root module.
let output = tg run -b --build-executable make $path | complete
assert equal $output.exit_code 42

# Build options require a build, even when the option explicitly disables caching.
for flags in [[--build-cached=false] [--build-local] [--build-retry] [--build-arg-string a]] {
	let output = tg run ...$flags $path | complete
	failure $output
	assert ($output.stderr | str contains 'require --build')
}
