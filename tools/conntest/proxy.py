"""TCP proxy that can fake network failures between the plugin and the (fake) bot.

    python proxy.py <listen_port> <target_port> <control_file>

Write one word to the control file to change mode:
  ok       forward normally
  freeze   black hole: stop forwarding in both directions without closing anything (a dead route; neither side
           is told). Open connections die for good; new ones are accepted but go nowhere until "ok".
  reset    close every open connection now (both sides see the connection drop), then back to "ok"
"""
import os
import socket
import sys
import threading
import time

listen_port, target_port, control = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
lock = threading.Lock()
conns = []  # [client, upstream, dead]


def mode():
    try:
        with open(control) as f:
            return f.read().strip() or "ok"
    except OSError:
        return "ok"


def pump(src, dst, entry):
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            if entry[2] or mode() == "freeze":
                entry[2] = True  # swallowed: this connection is dead for good
                continue
            dst.sendall(data)
    except OSError:
        pass
    finally:
        if not entry[2]:
            for s in (src, dst):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


def watch():
    while True:
        m = mode()
        if m == "freeze":
            with lock:
                for entry in conns:
                    entry[2] = True  # every open connection is dead for good
        if m == "reset":
            with lock:
                for c, u, _ in conns:
                    for s in (c, u):
                        try:
                            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
                            s.close()
                        except OSError:
                            pass
                conns.clear()
            with open(control, "w") as f:
                f.write("ok")
            print("proxy: reset all connections", flush=True)
        time.sleep(0.2)


threading.Thread(target=watch, daemon=True).start()
srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", listen_port))
srv.listen()
print(f"proxy: {listen_port} -> {target_port}", flush=True)
while True:
    client, _ = srv.accept()
    if mode() == "freeze":
        with lock:
            conns.append([client, client, True])  # accepted, never answered
        continue
    upstream = socket.create_connection(("127.0.0.1", target_port))
    entry = [client, upstream, False]
    with lock:
        conns.append(entry)
    threading.Thread(target=pump, args=(client, upstream, entry), daemon=True).start()
    threading.Thread(target=pump, args=(upstream, client, entry), daemon=True).start()
