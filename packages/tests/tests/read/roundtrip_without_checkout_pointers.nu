use ../../util/test.nu *

# A blob with several leaves that is written without checkout pointers can be read back after indexing, whether the configuration or the request turns the pointers off.

let data = 0..<20000 | each { |i| $"line ($i)" } | str join "\n"

# Write with checkout pointers turned off in the configuration.
let local = server spawn --config { write: { checkout_pointers: false } }
let blob = $data | tg write --no-tokens | referent node
tg index
let output = tg read $blob | complete
success $output "the blob written without checkout pointers should be readable"
assert equal $output.stdout $data "the read contents should match the written contents"

# Write with checkout pointers turned off in the request.
let blob = $"($data)\nrequest" | tg write --no-tokens --no-checkout-pointers | referent node
tg index
let output = tg read $blob | complete
success $output "the blob written without checkout pointers by request should be readable"
assert equal $output.stdout $"($data)\nrequest" "the read contents should match the written contents"
