// Opens ws://127.0.0.1:<port><path>, sends one frame, and prints what happens for 5 s.
const [port, path = "/ws"] = process.argv.slice(2);
const events = [];
const ws = new WebSocket(`ws://127.0.0.1:${port}${path}`);
ws.onopen = () => { events.push("open"); ws.send(JSON.stringify({ _tag: "Ping" })); };
ws.onmessage = (e) => events.push(`message ${String(e.data).slice(0, 200)}`);
ws.onerror = () => events.push("error");
ws.onclose = (e) => { events.push(`close ${e.code} ${e.reason}`); done(); };
const timer = setTimeout(() => { events.push("still open after 5s"); ws.close(); done(); }, 5000);
function done() { clearTimeout(timer); console.log(JSON.stringify(events)); process.exit(0); }
