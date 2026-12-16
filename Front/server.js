const express = require("express");
const path = require("path");

const app = express();
const HTTP_PORT = process.env.PORT || 3000;

const API_CENTRAL_URL = (
    process.env.API_CENTRAL_URL || "http://thomas.proxy.rlwy.net:49874"
).replace(/\/+$/, "");
const ESTADOS_VALIDOS = ["AVAILABLE", "WATERING", "LEAK", "OUT_OF_SERVICE", "OFFLINE"];

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

async function apiCentralRequest(endpoint, options = {}, retries = 1) {
    const url = `${API_CENTRAL_URL}${endpoint}`;
    let lastErr;

    for (let attempt = 0; attempt <= retries; attempt++) {
        const controller = new AbortController();
        const timeoutId = setTimeout(() => controller.abort(), options.timeoutMs || 10000);
        const inicio = Date.now();

        try {
            const res = await fetch(url, {
                ...options,
                headers: {
                    "Content-Type": "application/json",
                    ...(options.headers || {})
                },
                signal: controller.signal
            });

            const payload = await res.json().catch(() => ({}));
            if (!res.ok || payload.ok === false) {
                throw new Error(
                    payload.error || `Error HTTP ${res.status} desde API_Central`
                );
            }
            return payload;
        } catch (err) {
            lastErr = err.name === "AbortError"
                ? new Error("Tiempo de espera agotado al conectar con API_Central.")
                : err;
            if (attempt < retries) {
                await new Promise((r) => setTimeout(r, 250));
            }
        } finally {
            clearTimeout(timeoutId);
            const ms = Date.now() - inicio;
            if (ms > 1000) console.warn(`[LENTO] ${endpoint} ha tardado ${ms} ms`);
        }
    }

    throw lastErr;
}

app.get("/api/ws", async (req, res) => {
    try {
        const result = await apiCentralRequest("/ws", { method: "GET", timeoutMs: 3000 }, 0);
        const estacionesObj = Array.isArray(result.estaciones) ? result.estaciones : [];
        const estaciones = estacionesObj.map((est) => [
            est.id,
            est.location,
            est.volume,
            est.status,
            est.weather ?? null
        ]);
        const conteo = {
            AVAILABLE: 0,
            WATERING: 0,
            LEAK: 0,
            OUT_OF_SERVICE: 0,
            OFFLINE: 0
        };

        for (const est of estacionesObj) {
            if (ESTADOS_VALIDOS.includes(est.status)) {
                conteo[est.status] += 1;
            }
        }

        res.json({
            ok: true,
            connected: true,
            data: {
                ...conteo,
                estaciones,
                logs_kafka: Array.isArray(result.logs_kafka) ? result.logs_kafka : []
            }
        });
    } catch (err) {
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
    const partes = command.split("#");
    const accion = partes[0];
    try {
        if (accion === "DELETE" && partes.length === 2) {
            const wsId = encodeURIComponent(partes[1]);
            await apiCentralRequest(`/ws/${wsId}`, { method: "DELETE" }, 0);
            return res.json({ ok: true, sent: command });
        }

        if (accion === "REVOKE" && partes.length === 2) {
            const wsId = encodeURIComponent(partes[1]);
            await apiCentralRequest(`/ws/${wsId}/revoke`, { method: "POST" }, 0);
            return res.json({ ok: true, sent: command });
        }

        if (accion === "ACTIVATE" && partes.length === 2) {
            const wsId = encodeURIComponent(partes[1]);
            await apiCentralRequest(`/ws/${wsId}/status`, {
                method: "PATCH",
                body: JSON.stringify({ status: "AVAILABLE" })
            }, 0);
            return res.json({ ok: true, sent: command });
        }

        if (accion === "SOLENOID" && partes.length === 3) {
            const wsId = encodeURIComponent(partes[1]);
            const estadoObjetivo = partes[2] === "OPEN" ? "WATERING" : "OUT_OF_SERVICE";
            await apiCentralRequest(`/ws/${wsId}/status`, {
                method: "PATCH",
                body: JSON.stringify({ status: estadoObjetivo })
            }, 0);
            return res.json({ ok: true, sent: command });
        }

        return res.status(400).json({
            ok: false,
            error: `Comando no soportado por API_Central: ${command}`
        });
    } catch (err) {
        const isNetworkError =
            err.message.includes("fetch failed") ||
            err.message.includes("Tiempo de espera") ||
            err.message.includes("ECONNREFUSED") ||
            err.message.includes("503");

        res.status(isNetworkError ? 503 : 400).json({
            ok: false,
            connected: !isNetworkError,
            error: err.message
        });
    }
});

app.listen(HTTP_PORT, () => {
    console.log(`Front (Node.js) escuchando en http://localhost:${HTTP_PORT}`);
    console.log(`Apuntando a API_CENTRAL_URL: ${API_CENTRAL_URL}`);
});