use ../../util/test.nu *

# Checking a config validates the config and its interface without running its check export.

let local = server spawn
let runtime = 'export default () => { throw new Error("the runtime check failed"); };'
let interface = 'export declare const check: tg.Command<[], null>;'
let path = artifact {
	env.tg.json: '{ "runtime": "./runtime" }'
	runtime: { config.tgi.ts: $interface, tangram.ts: $runtime }
}
let config = $path | path join env.tg.json
success (tg check $config | complete)
let output = tg $'($config)#check' | complete
failure $output
assert ($output.stderr | str contains 'the runtime check failed') $output.stderr

# An invalid interface fails checking.
let path = artifact {
	env.tg.json: '{ "runtime": "./runtime" }'
	env.tgi.ts: 'export declare const check: number[;'
	runtime: { tangram.ts: $runtime }
}
let output = tg check ($path | path join env.tg.json) | complete
failure $output
assert ($output.stderr | str contains 'invalid interface') $output.stderr

# An invalid config fails checking.
let path = artifact {
	env.tg.json: '{ "runtime": "./runtime", "imports": {} }'
	runtime: { config.tgi.ts: $interface, tangram.ts: $runtime }
}
let output = tg check ($path | path join env.tg.json) | complete
failure $output
assert ($output.stderr | str contains 'unknown field') $output.stderr
