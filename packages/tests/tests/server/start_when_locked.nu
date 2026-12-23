use ../../util/test.nu *

# Starting a server in a directory whose lock another server holds reports that the other server is running or shutting down.

let directory = mktemp --directory | path join 'server'
let server = stubborn_server $directory
let output = tg --no-remotes --directory $directory serve | complete
failure $output
assert ($output.stderr | str contains 'another server is running or shutting down') 'the error must say that another server holds the directory'
stubborn_server ping $server
job kill $server.job
