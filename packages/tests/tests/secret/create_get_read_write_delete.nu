use ../../util/test.nu *

# Creating, getting, and writing a secret print its metadata. Only a read prints its value.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
tg --token $alice.token group create team

# Create the secret.
let created = "first value" | tg --token $alice.token secret create team/key | from json
let checksum = $"sha256:("first value" | hash sha256)"

# Get the secret, which prints neither its value nor its checksum, and verifies a given checksum.
let output = tg --token $alice.token secret get team/key
assert ($output !~ "first value") "getting the secret should not print its value"
assert ($output !~ ($checksum | str replace 'sha256:' '')) "getting the secret should not print its checksum"
let data = $output | from json
assert equal $created $data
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
let written = "abc" | tg --token $alice.token secret write team/key | from json
assert equal $written $data
assert equal (tg --token $alice.token secret read team/key) "abc"

# A read verifies a checksum of any algorithm.
let blake3 = "blake3:6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"
let sha512 = $"sha512:("abc" | hash sha512)"
for checksum in [$blake3 $sha512] {
	assert equal (tg --token $alice.token secret read --checksum $checksum team/key) "abc"
}

# A value from stdin is stored without one trailing line ending.
"third value\n" | tg --token $alice.token secret write team/key | ignore
assert equal (tg --token $alice.token secret read team/key) "third value" "a trailing line ending should be stripped from stdin"

# Delete the secret.
tg --token $alice.token secret delete team/key
let output = tg --token $alice.token secret get team/key | complete
failure $output "getting a deleted secret should fail"
