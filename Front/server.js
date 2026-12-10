const express = require("express");
const net = require("net");
const path = require("path");

const app = express();
const HTTP_PORT = process.env.PORT || 3000;

const SERVER_IP = process.env.CENTRAL_SOCKET_HOST || "junction.proxy.rlwy.net";
const SOCKET_PORT = Number(process.env.CENTRAL_SOCKET_PORT || 13363);
const HEADER_SIZE = 64;
const FORMAT = "utf-8";

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

let clientSocket = null;
let connected = false;
let socketQueue = Promise.resolve();

function enqueueSocketTask(fn) {
    const next = socketQueue.then(fn, fn);
    socketQueue = next.catch(() => { });
    return next;
}

function conectarServidor() {
    return new Promise((resolve) => {
        if (clientSocket && connected) {
            return resolve(true);
        }

        if (clientSocket) {
            clientSocket.destroy();
            clientSocket = null;
        }

        const sock = new net.Socket();
        let settled = false;

        const finish = (ok) => {
            if (!settled) {
                settled = true;
                resolve(ok);
            }
        };

        sock.setTimeout(10000);

        sock.connect(SOCKET_PORT, SERVER_IP, () => {
            sock.setTimeout(0);
            clientSocket = sock;
            connected = true;
            console.log(`[CONECTADO] Conectado exitosamente al servidor en ${SERVER_IP}:${SOCKET_PORT}`);
            finish(true);
        });

        sock.on("error", (err) => {
            console.error(`[ERROR DE CONEXIÓN] El servidor en Railway está apagado o inaccesible: ${err.message}`);
            connected = false;
            if (clientSocket === sock) {
                clientSocket = null;
            }
            finish(false);
        });

        sock.on("close", () => {
            connected = false;
            if (clientSocket === sock) {
                clientSocket = null;
            }
            finish(false);
        });
    });
}

function readExactBytes(sock, length) {
    return new Promise((resolve, reject) => {
        if (length === 0) return resolve(Buffer.alloc(0));

        let chunks = [];
        let totalRead = 0;

        const onData = (chunk) => {
            chunks.push(chunk);
            totalRead += chunk.length;

            if (totalRead >= length) {
                cleanup();
                const full = Buffer.concat(chunks);
                const exact = full.subarray(0, length);
                const extra = full.subarray(length);
                if (extra.length > 0) {
                    sock.unshift(extra);
                }
                resolve(exact);
            }
        };

        const onClose = () => {
            cleanup();
            resolve(null);
        };

        const onError = (err) => {
            cleanup();
            reject(err);
        };

        const cleanup = () => {
            sock.off("data", onData);
            sock.off("close", onClose);
            sock.off("error", onError);
        };

        sock.on("data", onData);
        sock.on("close", onClose);
        sock.on("error", onError);
    });
}

async function sendRaw(msg) {
    const ok = await conectarServidor();
    if (!ok || !clientSocket) {
        throw new Error("No hay conexión activa con el servidor.");
    }

    const messageBuf = Buffer.from(msg, FORMAT);
    const lengthStr = String(messageBuf.length);
    if (lengthStr.length > HEADER_SIZE) {
        throw new Error("La longitud del mensaje supera la cabecera de 64 bytes.");
    }

    const headerBuf = Buffer.from(lengthStr.padEnd(HEADER_SIZE, " "), FORMAT);

    await new Promise((resolve, reject) => {
        clientSocket.write(headerBuf, (err) => {
            if (err) return reject(err);
            clientSocket.write(messageBuf, (err2) => {
                if (err2) return reject(err2);
                resolve();
            });
        });
    });
}

async function recvMsg() {
    if (!clientSocket || !connected) return null;
    const headerData = await readExactBytes(clientSocket, HEADER_SIZE);
    if (!headerData || headerData.length < HEADER_SIZE) {
        return null;
    }

    const msgLength = parseInt(headerData.toString(FORMAT).trim(), 10);
    if (Number.isNaN(msgLength) || msgLength < 0) {
        throw new Error("Cabecera de longitud inválida recibida del servidor.");
    }

    const bodyData = await readExactBytes(clientSocket, msgLength);
    if (!bodyData || bodyData.length < msgLength) {
        return null;
    }

    return bodyData.toString(FORMAT);
}

app.get("/api/ws", async (req, res) => {
    try {
        const data = await enqueueSocketTask(async () => {
            await sendRaw("GET_ALL_WS");
            const jsonStr = await recvMsg();
            if (!jsonStr) {
                throw new Error("No se recibió respuesta del servidor para GET_ALL_WS.");
            }
            return JSON.parse(jsonStr);
        });

        res.json({ ok: true, connected: true, data });
    } catch (err) {
        connected = false;
        res.status(503).json({
            ok: false,
            connected: false,
            error: err.message
        });
    }
});

app.post("/api/command", async (req, res) => {
    const { command } = req.body || {};
    if (!command || typeof command !== "string") {
        return res.status(400).json({ ok: false, error: "Comando no válido." });
    }

    try {
        await enqueueSocketTask(async () => {
            await sendRaw(command);
        });

        res.json({ ok: true, sent: command });
    } catch (err) {
        connected = false;
        res.status(503).json({ ok: false, error: err.message });
    }
});

app.listen(HTTP_PORT, () => {
    console.log(`Iniciando Grafico Central (Node.js) en http://localhost:${HTTP_PORT}`);
    conectarServidor().then((ok) => {
        if (!ok) {
            console.log("[AVISO] El servidor en Railway no respondió al inicio; se reintentará al consultar.");
        }
    });
});