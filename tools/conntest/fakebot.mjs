// Stand-in for the MC Linker bot's socket.io endpoint, for testing the plugin's connection handling.
// Mirrors the parts of MC-Linker/api/MCLinkerAPI.js that matter here:
//  - socket.io 4 defaults (pingInterval 25 s, pingTimeout 20 s)
//  - 'chat' is acked as soon as it arrives (ackEarly)
//  - a reconnect with the same token replaces the old socket, then disconnects the old one, so the old socket's
//    disconnect does NOT post "Server Disconnected"
//  - any other disconnect of the current socket (ping timeout, transport close/error) posts "Server Disconnected"
// Prints one line per event, prefixed with seconds since start, so a test can grep it.
import { Server } from 'socket.io';

const port = Number(process.argv[2] ?? 4800);
const io = new Server(port, { pingInterval: 25000, pingTimeout: 20000 });
const t0 = Date.now();
const log = (...a) => { const d = new Date(); console.log(`${d.toTimeString().slice(0, 8)}.${String(d.getMilliseconds()).padStart(3, "0")[0]} [bot]`, ...a); };
let current = null; // the one live socket for our single server, like server.protocol.socket

io.on('connection', socket => {
    const old = current;
    current = socket;
    log(`CONNECT ${socket.id}${old ? ` (replaces ${old.id})` : ''}`);
    if(old && old !== socket) old.disconnect(true);

    socket.on('chat', (data, cb) => {
        cb?.({ status: 'success' });
        let msg;
        try { msg = JSON.parse(data).message; } catch { msg = String(data); }
        log(`CHAT ${msg}`);
    });
    socket.onAny(event => { if(event !== 'chat') log(`EVENT ${event}`); });

    socket.on('disconnect', reason => {
        if(current !== socket) { log(`DISCONNECT ${socket.id} ${reason} (already replaced, no message)`); return; }
        current = null;
        if(!['server namespace disconnect', 'client namespace disconnect'].includes(reason))
            log(`EMBED "Server Disconnected" (${reason})`);
        else log(`DISCONNECT ${socket.id} ${reason}`);
    });
});
log(`listening on ${port}`);
