const STREAM_PREFIX = "/__pdf_stream_download__/";
const ENTRY_TTL_MS = 120000;
const pendingDownloads = new Map();

self.addEventListener("install", () => {
  self.skipWaiting();
});

self.addEventListener("activate", (event) => {
  event.waitUntil(self.clients.claim());
});

function buildContentDisposition(filename) {
  const safeName = String(filename || "document.pdf").replace(/[\r\n]/g, "_");
  const asciiFallback = safeName
    .replace(/[^\x20-\x7e]/g, "_")
    .replace(/["\\]/g, "_")
    .trim() || "document.pdf";
  const encodedUtf8 = encodeURIComponent(safeName).replace(
    /[!'()*]/g,
    (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`
  );
  return `attachment; filename="${asciiFallback}"; filename*=UTF-8''${encodedUtf8}`;
}

function pruneExpiredEntries() {
  const now = Date.now();
  for (const [id, entry] of pendingDownloads.entries()) {
    if (now - entry.createdAt > ENTRY_TTL_MS) {
      try {
        entry.port.close();
      } catch (_) {}
      pendingDownloads.delete(id);
    }
  }
}

self.addEventListener("message", (event) => {
  const data = event.data;
  if (!data || data.type !== "REGISTER_DOWNLOAD") return;

  const port = event.ports && event.ports[0];
  if (!port || !data.streamId) return;

  pruneExpiredEntries();
  pendingDownloads.set(data.streamId, {
    port,
    filename: data.filename || "document.pdf",
    size: Number(data.size) || 0,
    mimeType: data.mimeType || "application/pdf",
    createdAt: Date.now(),
  });

  port.postMessage({ type: "ACK", streamId: data.streamId });
});

self.addEventListener("fetch", (event) => {
  const url = new URL(event.request.url);
  const prefixIdx = url.pathname.indexOf(STREAM_PREFIX);
  if (prefixIdx === -1) return;

  const rest = url.pathname.slice(prefixIdx + STREAM_PREFIX.length);
  const streamId = rest.split("/")[0];
  const entry = pendingDownloads.get(streamId);

  if (!entry) {
    event.respondWith(
      new Response("Download stream expired or not found.", {
        status: 404,
        headers: { "Content-Type": "text/plain; charset=utf-8" },
      })
    );
    return;
  }

  const headers = new Headers({
    "Content-Type": entry.mimeType,
    "Content-Disposition": buildContentDisposition(entry.filename),
    "Cache-Control": "no-store",
  });
  if (entry.size > 0) {
    headers.set("Content-Length", String(entry.size));
  }

  if (event.request.method === "HEAD") {
    event.respondWith(new Response(null, { status: 200, headers }));
    return;
  }

  pendingDownloads.delete(streamId);

  const port = entry.port;
  let pendingResolve = null;
  let pendingReject = null;
  const queuedMessages = [];
  let resolveStreamDone = null;
  const streamDonePromise = new Promise((resolve) => {
    resolveStreamDone = resolve;
  });
  const finishStream = () => {
    if (resolveStreamDone) {
      const done = resolveStreamDone;
      resolveStreamDone = null;
      done();
    }
  };

  port.onmessage = (msgEvent) => {
    const msg = msgEvent.data;
    if (pendingResolve) {
      const resolve = pendingResolve;
      pendingResolve = null;
      pendingReject = null;
      resolve(msg);
    } else {
      queuedMessages.push(msg);
    }
  };

  port.onmessageerror = () => {
    if (pendingReject) {
      const reject = pendingReject;
      pendingResolve = null;
      pendingReject = null;
      reject(new Error("MessagePort transfer error"));
    }
  };

  try {
    port.postMessage({ type: "FETCH_HIT" });
  } catch (_) {}

  const stream = new ReadableStream({
    async pull(controller) {
      try {
        port.postMessage({ type: "PULL" });
        const msg =
          queuedMessages.length > 0
            ? queuedMessages.shift()
            : await new Promise((resolve, reject) => {
                pendingResolve = resolve;
                pendingReject = reject;
              });

        if (!msg || msg.type === "END") {
          try {
            port.close();
          } catch (_) {}
          finishStream();
          controller.close();
          return;
        }

        if (msg.type === "CHUNK") {
          const chunk = msg.chunk instanceof Uint8Array ? msg.chunk : new Uint8Array(msg.chunk);
          controller.enqueue(chunk);
          return;
        }

        try {
          port.close();
        } catch (_) {}
        finishStream();
        controller.error(new Error(msg.message || "Stream aborted"));
      } catch (err) {
        try {
          port.close();
        } catch (_) {}
        finishStream();
        controller.error(err);
      }
    },

    cancel() {
      try {
        port.postMessage({ type: "CANCEL" });
      } catch (_) {}
      try {
        port.close();
      } catch (_) {}
      finishStream();
    },
  });

  event.waitUntil(streamDonePromise);
  event.respondWith(new Response(stream, { status: 200, headers }));
});
