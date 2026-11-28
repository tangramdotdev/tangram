use ../../util/test.nu *

# A secret is created, read, written, and deleted through the CLI, its checksum is the checksum of its value, and getting it never prints the value.

let local = server spawn --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json
tg --token $alice.token group create team

# Create the secret and check that the printed checksum is the value's checksum.
let checksum = "first value" | tg --token $alice.token secret create team/key | str trim
let expected = $"sha256:("first value" | hash sha256)"
assert equal $checksum $expected "the printed checksum should be the value's checksum"

# Get the secret, which prints its checksum and not its value.
let output = tg --token $alice.token secret get team/key
assert ($output !~ "first value") "getting the secret should not print its value"
let data = $output | from json
assert equal $data.checksum $checksum "the secret's checksum should be the printed checksum"
assert equal $data.specifier "team/key" "the secret should have its specifier"

# Read the secret.
let value = tg --token $alice.token secret read team/key
assert equal $value "first value" "reading the secret should print its value"

# Write a new value and read it.
let checksum = "second value" | tg --token $alice.token secret write team/key | str trim
let expected = $"sha256:("second value" | hash sha256)"
assert equal $checksum $expected "the printed checksum should be the new value's checksum"
let value = tg --token $alice.token secret read team/key
assert equal $value "second value" "reading the secret should print its new value"

# Delete the secret.
tg --token $alice.token secret delete team/key
let output = tg --token $alice.token secret get team/key | complete
failure $output "getting a deleted secret should fail"
