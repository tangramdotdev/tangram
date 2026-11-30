use ../../util/test.nu *

# A sandbox keeps its connection to its gateway when another networked sandbox is destroyed.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux network namespaces'
}

let mounts = [/usr /lib /lib64 /bin] | where { path exists } | each {|path| [--mount $'($path | path expand):($path),ro'] } | flatten

# Send again when signaled, without waiting for traffic that could refresh the sandbox's gateway entry.
let listen = '
import signal, socket
signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGUSR1])
with socket.socket() as listener:
    listener.bind(("0.0.0.0", 8080))
    listener.listen()
    print("ready", flush=True)
    connection, _ = listener.accept()
    with connection:
        connection.recv(4)
        connection.sendall(b"a")
        signal.sigwait([signal.SIGUSR1])
        with open("/proc/net/arp") as neighbors:
            next(neighbors)
            gateway = next(row.split()[3] for row in neighbors if row.split()[0] == "172.18.0.1")
        connection.sendall(gateway.encode() + b"\n")
        connection.recv(1)
'

# Check the gateway MAC even if removing the other port would leave an automatically selected MAC unchanged.
let connect = '
import socket, sys
with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=10) as connection:
    connection.sendall(b"ping")
    assert connection.recv(1) == b"a"
    open(sys.argv[2], "w").close()
    open(sys.argv[3]).close()
    connection.settimeout(5)
    with connection.makefile("rb") as reply:
        gateway = reply.readline().decode().strip()
    assert gateway == "02:84:76:00:00:01", f"unexpected gateway MAC: {gateway}"
'

let server = server spawn --root --config {
	runner: { backend: { kind: builtin }, sandbox_pool_size: 0 },
}

# Start another networked sandbox so that its port joins the bridge.
let other = tg sandbox create --no-tokens --no-ttl --network ...$mounts | referent node
tg run --no-tokens $'--sandbox=($other)' --executable /usr/bin/python3 -- -c 'pass'

# Connect to a sandbox, so that it caches its gateway.
let directory = mktemp -d
let connected = $directory | path join connected
let resume = $directory | path join resume
^mkfifo $connected $resume
let sandbox = tg sandbox create --no-tokens --no-ttl --network --port 127.0.0.1::8080 ...$mounts | referent node
let process = tg spawn --no-tokens $'--sandbox=($sandbox)' --executable /usr/bin/python3 -- -c $listen | referent node
let output = timeout 30s tg log --no-timeout --length 6 $process | complete
success $output 'the listener should start'
assert equal $output.stdout "ready\n"
let port = tg sandbox get $sandbox | from json | get data.network.ports.0 | split row ':' | get 1
let job = job spawn {
	let job_id = job id
	python3 -c $connect $port $connected $resume | complete | job send --tag $job_id 0
}
let output = timeout 30s cat $connected | complete
success $output 'the sandbox should be reachable'

# Destroy the other sandbox.
tg sandbox destroy --wait $other

# Send from the sandbox.
let output = timeout 10s sh -c ': > "$0"' $resume | complete
success $output 'the client should be ready for the next reply'
tg signal --signal USR1 $process
let output = job recv --tag $job --timeout 10sec
success $output 'the sandbox should still reach the gateway using its fixed MAC address'
let output = tg wait $process | from json
assert equal $output.exit 0
