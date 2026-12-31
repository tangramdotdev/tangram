use ../../util/test.nu *

# A build parses each `--arg-value` value kind into the corresponding JavaScript type, unlike `--arg-string` which always produces a string.

let local = server spawn

let path = artifact {
	tangram.ts: 'export default function (v: unknown) { return `${typeof v} ${JSON.stringify(v)}`; }'
}

snapshot (tg build --arg-string '42' $path) '"string \"42\""'
snapshot (tg build --arg-value '42' $path) '"number 42"'
snapshot (tg build --arg-value 'true' $path) '"boolean true"'
snapshot (tg build --arg-value 'null' $path) '"object null"'
snapshot (tg build --arg-value '[1,2,3]' $path) '"object [1,2,3]"'
snapshot (tg build --arg-value '{"a":1}' $path) '"object {\"a\":1}"'
snapshot (tg build --arg-value '"Tangram"' $path) '"string \"Tangram\""'
snapshot (tg build --arg-string '-x' $path) '"string \"-x\""'
snapshot (tg build --arg-value '-1' $path) '"number -1"'
