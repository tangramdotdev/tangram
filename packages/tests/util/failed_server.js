import { closeSync, writeSync } from "node:fs";
import net from "node:net";

// Answer every HTTP/2 request on a socket with an internal server error, writing the frames directly because the HTTP/2 server rejects the authority of a socket's URL.
const [socketPath] = process.argv.slice(2);
const preface = 24;
const types = { data: 0, headers: 1, settings: 4, ping: 6 };
const frame = (type, flags, id, payload) => {
	const header = Buffer.alloc(9);
	header.writeUIntBE(payload.length, 0, 3);
	header.writeUInt8(type, 3);
	header.writeUInt8(flags, 4);
	header.writeUInt32BE(id, 5);
	return Buffer.concat([header, payload]);
};
const body = Buffer.from(JSON.stringify({ message: "the server failed" }));
const server = net.createServer((socket) => {
	let buffer = Buffer.alloc(0);
	let started = false;
	socket.on("error", () => socket.destroy());
	socket.write(frame(types.settings, 0, 0, Buffer.alloc(0)));
	socket.on("data", (chunk) => {
		buffer = Buffer.concat([buffer, chunk]);
		if (!started) {
			if (buffer.length < preface) {
				return;
			}
			buffer = buffer.subarray(preface);
			started = true;
		}
		while (buffer.length >= 9 && buffer.length >= 9 + buffer.readUIntBE(0, 3)) {
			const length = buffer.readUIntBE(0, 3);
			const type = buffer.readUInt8(3);
			const flags = buffer.readUInt8(4);
			const id = buffer.readUInt32BE(5);
			const payload = buffer.subarray(9, 9 + length);
			buffer = buffer.subarray(9 + length);
			const ack = (flags & 1) === 1;
			if (type === types.headers) {
				// Send the indexed header field for the status 500, and then the error.
				socket.write(frame(types.headers, 4, id, Buffer.from([0x8e])));
				socket.write(frame(types.data, 1, id, body));
			} else if (type === types.settings && !ack) {
				socket.write(frame(types.settings, 1, 0, Buffer.alloc(0)));
			} else if (type === types.ping && !ack) {
				socket.write(frame(types.ping, 1, 0, payload));
			}
		}
	});
});
server.listen(socketPath, () => {
	writeSync(3, new Uint8Array([0]));
	closeSync(3);
});
