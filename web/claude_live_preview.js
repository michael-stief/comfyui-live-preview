import { app } from "../../scripts/app.js";

const WS_PATH = "/claude_preview/ws";

function wsUrl() {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    return `${proto}//${location.host}${WS_PATH}`;
}

class ClaudeLivePreviewConnection {
    constructor() {
        this.img = null;
        this.hasFrame = false;
        this.statusText = "connecting…";
        this.listeners = new Set();
        this._pendingMeta = null;
        this._objUrl = null;
        this._connect();
    }

    _connect() {
        let ws;
        try {
            ws = new WebSocket(wsUrl());
        } catch (e) {
            this.statusText = "connect failed, retrying…";
            this._notify();
            this._retry();
            return;
        }
        ws.binaryType = "arraybuffer";
        this.ws = ws;

        ws.onopen = () => {
            this.statusText = "connected — waiting for activity";
            this._notify();
        };

        ws.onmessage = (ev) => {
            if (typeof ev.data === "string") {
                let meta;
                try {
                    meta = JSON.parse(ev.data);
                } catch (e) {
                    return;
                }
                if (meta.type === "idle") {
                    this.statusText = "idle";
                    this._notify();
                } else if (meta.type === "finished") {
                    this.statusText = "finished";
                    this._notify();
                } else if (meta.type === "progress") {
                    this.statusText = `node ${meta.node_id} — step ${meta.value}/${meta.max}`;
                    if (meta.has_image) {
                        this._pendingMeta = meta;
                    } else {
                        this._notify();
                    }
                }
            } else {
                const meta = this._pendingMeta;
                this._pendingMeta = null;
                const mime = (meta && meta.mime) || "image/jpeg";
                const blob = new Blob([ev.data], { type: mime });
                const url = URL.createObjectURL(blob);
                const prevUrl = this._objUrl;
                const im = new Image();
                im.onload = () => {
                    this.img = im;
                    this.hasFrame = true;
                    this._objUrl = url;
                    if (prevUrl) URL.revokeObjectURL(prevUrl);
                    this._notify();
                };
                im.onerror = () => {
                    URL.revokeObjectURL(url);
                };
                im.src = url;
            }
        };

        ws.onclose = () => {
            this.statusText = "disconnected, retrying…";
            this._notify();
            this._retry();
        };

        ws.onerror = () => {
            try {
                ws.close();
            } catch (e) {
                /* ignore */
            }
        };
    }

    _retry() {
        setTimeout(() => this._connect(), 2000);
    }

    _notify() {
        for (const fn of this.listeners) {
            try {
                fn();
            } catch (e) {
                /* ignore listener errors */
            }
        }
    }

    subscribe(fn) {
        this.listeners.add(fn);
        return () => this.listeners.delete(fn);
    }
}

// One shared connection for the whole page, no matter how many of these
// nodes are placed in the graph.
let sharedConn = null;
function getSharedConnection() {
    if (!sharedConn) {
        sharedConn = new ClaudeLivePreviewConnection();
    }
    return sharedConn;
}

app.registerExtension({
    name: "claude.LivePreview",
    async beforeRegisterNodeDef(nodeType, nodeData) {
        if (nodeData.name !== "ClaudeLivePreview") {
            return;
        }

        const onNodeCreated = nodeType.prototype.onNodeCreated;
        nodeType.prototype.onNodeCreated = function () {
            const r = onNodeCreated ? onNodeCreated.apply(this, arguments) : undefined;

            const conn = getSharedConnection();
            if (!this.size || this.size[1] < 220) {
                this.size = [300, 260];
            }

            const widget = {
                type: "customCanvas",
                name: "claude_live_preview",
                draw: (ctx, node, widgetWidth, widgetY) => {
                    const margin = 8;
                    const headerH = 16;
                    const w = widgetWidth - margin * 2;
                    const availH = Math.max(0, node.size[1] - widgetY - margin - headerH);
                    if (w <= 0 || availH <= 0) {
                        return;
                    }

                    ctx.fillStyle = "#111";
                    ctx.fillRect(margin, widgetY, w, availH);

                    if (conn.hasFrame && conn.img && conn.img.width) {
                        const imgAspect = conn.img.width / conn.img.height;
                        const boxAspect = w / availH;
                        let dw, dh;
                        if (imgAspect > boxAspect) {
                            dw = w;
                            dh = w / imgAspect;
                        } else {
                            dh = availH;
                            dw = availH * imgAspect;
                        }
                        const dx = margin + (w - dw) / 2;
                        const dy = widgetY + (availH - dh) / 2;
                        ctx.drawImage(conn.img, dx, dy, dw, dh);
                    } else {
                        ctx.fillStyle = "#666";
                        ctx.font = "12px sans-serif";
                        ctx.textAlign = "center";
                        ctx.fillText("no frame yet", margin + w / 2, widgetY + availH / 2);
                        ctx.textAlign = "left";
                    }

                    ctx.fillStyle = "#aaa";
                    ctx.font = "11px sans-serif";
                    ctx.textAlign = "left";
                    const label = conn.statusText || "";
                    ctx.fillText(
                        label.length > 42 ? label.slice(0, 42) + "…" : label,
                        margin,
                        widgetY + availH + headerH - 4
                    );
                },
            };

            widget.computeSize = (nodeWidth) => [nodeWidth, Math.max(160, this.size[1] - 60)];

            this.addCustomWidget(widget);

            const unsubscribe = conn.subscribe(() => {
                app.graph.setDirtyCanvas(true, false);
            });
            const onRemoved = this.onRemoved;
            this.onRemoved = function () {
                unsubscribe();
                return onRemoved ? onRemoved.apply(this, arguments) : undefined;
            };

            return r;
        };
    },
});
