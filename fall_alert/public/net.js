// FallAlert - shared networking code for the sender, receiver and dashboard pages.
//
// - One WebSocket (over TCP) to /ws that reconnects by itself with
//   exponential backoff (1 s, 2 s, 4 s, 8 s...).
// - A "ping" every second. The server answers "pong" with the same
//   timestamp, so RTT = now - timestamp. The pings are also a heartbeat:
//   if no pong comes back for 5 s the connection is treated as dead and
//   reopened (needed for airplane mode, where the browser never hears a
//   TCP FIN/RST and the socket stays "open" forever).
// - RTT statistics: last, min, avg, max, jitter, and the smoothed RTT
//   (SRTT/RTTVAR) that TCP uses to compute its retransmission timeout
//   (RFC 6298).
(function () {
    const PING_INTERVAL_MS = 1000;
    const DEAD_AFTER_MS = 5000;        // no pong for this long = dead connection
    const CONNECT_TIMEOUT_MS = 6000;   // give up on a connection attempt after this
    const BACKOFF_START_MS = 1000;
    const BACKOFF_MAX_MS = 8000;
    const HISTORY = 60;                // RTT samples kept (one per second = 1 minute)

    function formatMs(ms) {
        if (ms === null || ms === undefined || isNaN(ms)) return "--";
        if (ms >= 1000) return (ms / 1000).toFixed(ms >= 10000 ? 0 : 1) + " s";
        return Math.round(ms) + " ms";
    }

    function createConnection(options) {
        const net = {
            online: false,
            reconnects: 0,          // successful reconnections after the first connection
            attempt: 0,             // failed attempts in a row
            retryAt: 0,
            lostReason: "",
            outbox: [],             // important messages waiting for the connection
            impairment: null,       // simulated network problems set on the dashboard
            rtt: {
                last: null, min: null, max: null, avg: null, jitter: null,
                srtt: null, rttvar: null,
                history: [],        // [{ t, v }]
                sent: 0, received: 0
            },
            send: send,
            rto: rto
        };

        let websocket = null;
        let connectStartedAt = 0;
        let everConnected = false;
        let pingSeq = 0;
        let lastPongAt = 0;

        function connect() {
            const protocol = window.location.protocol === "https:" ? "wss" : "ws";
            const ws = new WebSocket(`${protocol}://${window.location.host}/ws`);
            websocket = ws;
            connectStartedAt = Date.now();
            renderPill();

            ws.onopen = function () {
                if (ws !== websocket) return;
                if (everConnected) net.reconnects += 1;
                everConnected = true;
                net.online = true;
                net.attempt = 0;
                net.lostReason = "";
                lastPongAt = Date.now();
                ws.send(JSON.stringify(options.register()));
                while (net.outbox.length) ws.send(net.outbox.shift());
                sendPing();
                renderPill();
                if (options.onOpen) options.onOpen();
            };
            ws.onmessage = function (event) {
                if (ws !== websocket) return;
                let message;
                try { message = JSON.parse(event.data); } catch (e) { return; }
                if (message.type === "pong") { onPong(message); return; }
                if (message.type === "please_register") {
                    ws.send(JSON.stringify(options.register()));
                    return;
                }
                if (message.type === "impairment") {
                    net.impairment = message;
                    renderImpairment();
                }
                if (options.onMessage) options.onMessage(message);
            };
            ws.onclose = function () {
                if (ws !== websocket) return;
                connectionLost(net.online ? "Connection closed" : "Could not connect");
            };
        }

        function connectionLost(reason) {
            const ws = websocket;
            websocket = null;
            if (ws) {
                ws.onopen = ws.onmessage = ws.onclose = null;
                try { ws.close(); } catch (e) {}
            }
            const wasOnline = net.online;
            net.online = false;
            net.lostReason = reason;
            net.attempt += 1;
            // Exponential backoff: 1, 2, 4, 8, 8... seconds
            const delay = Math.min(BACKOFF_MAX_MS, BACKOFF_START_MS * Math.pow(2, net.attempt - 1));
            net.retryAt = Date.now() + delay;
            setTimeout(connect, delay);
            renderPill();
            if (wasOnline && options.onClose) options.onClose(reason);
        }

        // important = keep it and send it later if we are offline right now
        function send(message, important) {
            const text = JSON.stringify(message);
            if (net.online && websocket && websocket.readyState === WebSocket.OPEN) {
                websocket.send(text);
                return true;
            }
            if (important) net.outbox.push(text);
            return false;
        }

        function sendPing() {
            if (!net.online || !websocket || websocket.readyState !== WebSocket.OPEN) return;
            const r = net.rtt;
            pingSeq += 1;
            r.sent += 1;
            websocket.send(JSON.stringify({
                type: "ping", seq: pingSeq, t: performance.now(),
                // our own numbers, so the dashboard can show them
                rtt: r.last, avg: r.avg, min: r.min, max: r.max, jitter: r.jitter,
                srtt: r.srtt, rttvar: r.rttvar,
                reconnects: net.reconnects, queued: net.outbox.length
            }));
        }

        function onPong(message) {
            if (typeof message.t !== "number") return;
            const sample = performance.now() - message.t;
            lastPongAt = Date.now();
            const r = net.rtt;
            r.received += 1;
            r.last = sample;
            r.history.push({ t: Date.now(), v: sample });
            if (r.history.length > HISTORY) r.history.shift();
            const values = r.history.map((p) => p.v);
            r.min = Math.min.apply(null, values);
            r.max = Math.max.apply(null, values);
            r.avg = values.reduce((a, b) => a + b, 0) / values.length;
            // jitter = average change between consecutive RTT samples
            let change = 0;
            for (let i = 1; i < values.length; i++) change += Math.abs(values[i] - values[i - 1]);
            r.jitter = values.length > 1 ? change / (values.length - 1) : 0;
            // RFC 6298 (the way TCP estimates the RTT)
            if (r.srtt === null) {
                r.srtt = sample;
                r.rttvar = sample / 2;
            } else {
                r.rttvar = 0.75 * r.rttvar + 0.25 * Math.abs(r.srtt - sample);
                r.srtt = 0.875 * r.srtt + 0.125 * sample;
            }
            renderPill();
        }

        // Retransmission timeout for one hop (phone <-> server), like TCP.
        function rto() {
            const r = net.rtt;
            if (r.srtt === null) return null;
            return Math.max(1000, r.srtt + 4 * r.rttvar);
        }

        // Heartbeat + watchdog
        setInterval(function () {
            if (net.online) {
                if (Date.now() - lastPongAt > DEAD_AFTER_MS) {
                    connectionLost("No reply from the server for " + DEAD_AFTER_MS / 1000 + " s");
                    return;
                }
                sendPing();
            } else if (websocket && websocket.readyState === WebSocket.CONNECTING &&
                       Date.now() - connectStartedAt > CONNECT_TIMEOUT_MS) {
                connectionLost("Connection attempt timed out");
            }
        }, PING_INTERVAL_MS);

        // ----- connection pill in the header -----
        function renderPill() {
            const pill = document.getElementById("conn");
            const text = document.getElementById("connText");
            if (!pill || !text) return;
            pill.className = "conn " + (net.online ? "online" : "offline");
            if (net.online) {
                text.textContent = "Online" + (net.rtt.last !== null ? " · " + formatMs(net.rtt.last) : "");
            } else if (websocket && websocket.readyState === WebSocket.CONNECTING) {
                text.textContent = net.attempt ? "Connecting… (try " + (net.attempt + 1) + ")" : "Connecting…";
            } else {
                const left = Math.max(0, Math.ceil((net.retryAt - Date.now()) / 1000));
                text.textContent = "Reconnecting in " + left + " s";
            }
        }
        setInterval(renderPill, 250);

        // ----- "test mode" strip when the dashboard is simulating a bad network -----
        function renderImpairment() {
            const app = document.querySelector(".app");
            if (!app) return;
            let strip = document.getElementById("impairmentStrip");
            if (!strip) {
                strip = document.createElement("div");
                strip.id = "impairmentStrip";
                strip.className = "impairment-strip hidden";
                const header = app.querySelector(".header");
                if (header && header.nextSibling) app.insertBefore(strip, header.nextSibling);
                else app.appendChild(strip);
            }
            const m = net.impairment || {};
            const parts = [];
            if (m.loss_pct) parts.push(m.loss_pct + "% packet loss");
            if (m.delay_ms) parts.push("+" + m.delay_ms + " ms delay");
            if (m.drop_next_alert) parts.push("next alert will be dropped");
            if (m.drop_next_ack) parts.push("next ACK will be dropped");
            strip.textContent = "🧪 Network test mode: " + parts.join(" · ");
            strip.classList.toggle("hidden", parts.length === 0);
        }

        connect();
        return net;
    }

    // ----- "Network" card: RTT, jitter, sparkline -----
    function mountNetworkCard(element, net, options) {
        options = options || {};
        element.classList.add("card");
        element.innerHTML =
            '<div class="card-title"><span>Network</span><span>WebSocket · TCP/IP</span></div>' +
            '<div class="net-top">' +
                '<div class="net-big"><span class="net-rtt">--</span><span class="net-unit">RTT to server</span></div>' +
                '<canvas class="net-spark"></canvas>' +
            "</div>" +
            '<div class="net-stats">' +
                '<div><span>min</span><b data-k="min">--</b></div>' +
                '<div><span>avg</span><b data-k="avg">--</b></div>' +
                '<div><span>max</span><b data-k="max">--</b></div>' +
                '<div><span>jitter</span><b data-k="jitter">--</b></div>' +
            "</div>" +
            '<div class="net-stats">' +
                '<div><span>' + (options.extraLabel || "RTO") + '</span><b data-k="extra">--</b></div>' +
                '<div><span>reconnect</span><b data-k="reconnects">0</b></div>' +
                '<div><span>queued</span><b data-k="queued">0</b></div>' +
                '<div><span>pongs</span><b data-k="pongs">0/0</b></div>' +
            "</div>" +
            '<div class="net-note" data-k="note"></div>';

        const q = (k) => element.querySelector('[data-k="' + k + '"]');
        const canvas = element.querySelector(".net-spark");
        const ctx = canvas.getContext("2d");

        function draw() {
            const r = net.rtt;
            element.querySelector(".net-rtt").textContent = net.online ? formatMs(r.last) : "offline";
            q("min").textContent = formatMs(r.min);
            q("avg").textContent = formatMs(r.avg);
            q("max").textContent = formatMs(r.max);
            q("jitter").textContent = formatMs(r.jitter);
            q("extra").textContent = options.extra ? options.extra() : formatMs(net.rto());
            q("reconnects").textContent = net.reconnects;
            q("queued").textContent = net.outbox.length;
            q("pongs").textContent = r.received + "/" + r.sent;
            q("note").textContent = net.online ? "" : "⚠️ " + (net.lostReason || "Offline");

            const dpr = window.devicePixelRatio || 1;
            const w = canvas.clientWidth, h = canvas.clientHeight;
            if (!w || !h) return;
            if (canvas.width !== w * dpr || canvas.height !== h * dpr) {
                canvas.width = w * dpr;
                canvas.height = h * dpr;
            }
            ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
            ctx.clearRect(0, 0, w, h);
            const pts = r.history;
            if (pts.length < 2) return;
            const maxV = Math.max(50, Math.max.apply(null, pts.map((p) => p.v)) * 1.15);
            const now = Date.now(), span = HISTORY * 1000;
            const x = (t) => w - ((now - t) / span) * w;
            const y = (v) => h - 2 - (v / maxV) * (h - 4);
            ctx.strokeStyle = "#4f8cff";
            ctx.lineWidth = 2;
            ctx.lineJoin = "round";
            ctx.beginPath();
            pts.forEach((p, i) => (i ? ctx.lineTo(x(p.t), y(p.v)) : ctx.moveTo(x(p.t), y(p.v))));
            ctx.stroke();
            ctx.fillStyle = "#8a93b0";
            ctx.font = "10px -apple-system, Segoe UI, Roboto, sans-serif";
            ctx.textAlign = "right";
            ctx.fillText(formatMs(maxV), w - 2, 10);
        }
        setInterval(draw, 500);
        draw();
    }

    window.FallNet = { createConnection: createConnection, mountNetworkCard: mountNetworkCard, formatMs: formatMs };
})();
