use ../../util/test.nu *

# A secret is created, read, written, and deleted through the CLI, its checksum is the checksum of its value, and getting it prints neither its value nor its checksum.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json
tg --token $alice.token group create team

# Create the secret and check that the printed checksum is the value's checksum.
let checksum = "first value" | tg --token $alice.token secret create team/key | str trim
let expected = $"sha256:("first value" | hash sha256)"
assert equal $checksum $expected "the printed checksum should be the value's checksum"

# Get the secret, which prints neither its value nor its checksum, and verifies a given checksum.
let output = tg --token $alice.token secret get team/key
assert ($output !~ "first value") "getting the secret should not print its value"
assert ($output !~ ($checksum | str replace 'sha256:' '')) "getting the secret should not print its checksum"
let data = $output | from json
assert equal $data.specifier "team/key" "the secret should have its specifier"
tg --token $alice.token secret get --checksum $checksum team/key | ignore
let wrong = $"sha256:("other" | hash sha256)"
let output = tg --token $alice.token secret get --checksum $wrong team/key | complete
failure $output "getting the secret with a wrong checksum should fail"
assert ($output.stderr !~ ($checksum | str replace 'sha256:' '')) "the error should not contain the secret's checksum"

# Read the secret.
let value = tg --token $alice.token secret read team/key
assert equal $value "first value" "reading the secret should print its value"

# Write a new value and read it.
let checksum = "second value" | tg --token $alice.token secret write team/key | str trim
let expected = $"sha256:("second value" | hash sha256)"
assert equal $checksum $expected "the printed checksum should be the new value's checksum"
let value = tg --token $alice.token secret read team/key
assert equal $value "second value" "reading the secret should print its new value"

# The printed checksum uses the requested algorithm, and a read verifies a checksum of any algorithm.
let blake3 = "second value" | tg --token $alice.token secret write --algorithm blake3 team/key | str trim
assert ($blake3 | str starts-with "blake3:") "the printed checksum should use the requested algorithm"
let sha512 = "second value" | tg --token $alice.token secret write --algorithm sha512 team/key | str trim
assert equal $sha512 $"sha512:("second value" | hash sha512)" "the printed checksum should be the value's sha512 checksum"
for checksum in [$blake3 $sha512] {
	assert equal (tg --token $alice.token secret read --checksum $checksum team/key) "second value" "a read should verify a checksum of any algorithm"
}

# A value from stdin is stored without one trailing line ending.
"third value\n" | tg --token $alice.token secret write team/key | ignore
assert equal (tg --token $alice.token secret read team/key) "third value" "a trailing line ending should be stripped from stdin"

# Delete the secret.
tg --token $alice.token secret delete team/key
let output = tg --token $alice.token secret get team/key | complete
failure $output "getting a deleted secret should fail"
