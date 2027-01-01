// Service worker v6: makes the page installable as an app, and acts
// as the download middleman for direct downloads: the browser still
// takes over the actual saving (first tap works), but the file
// streams through here so the page gets real progress + completion.
// Network-first for everything else; API/media requests are never cached.
self.addEventListener('install', (event) => {
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.map((key) => caches.delete(key))))
      .then(() => self.clients.claim())
  );
});

// Version handshake: the page only routes downloads through this
// worker after it answers a ping, so a stale worker never swallows
// a download request it does not understand.
self.addEventListener('message', (event) => {
  if (event.data && event.data.kind === 'dl-ping' && event.source) {
    event.source.postMessage({ kind: 'dl-pong', version: 6 });
  }
});

async function notifyClients(message) {
  const clients = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
  clients.forEach((client) => client.postMessage(message));
}

function typeMismatch(expected, contentType) {
  if (!expected || !contentType) return false;
  if (expected === 'video' && /^image\//i.test(contentType)) return true;
  if (expected === 'image' && /^video\//i.test(contentType)) return true;
  if (expected === 'audio' && /^image\//i.test(contentType)) return true;
  return false;
}

// Domestic helper caps a single response around 6MB, so large files
// are pulled in 4MB Range chunks and stitched into one stream here.
async function chunkedStream(url, token, expected) {
  let probe;
  try {
    probe = await fetch(url, { mode: 'cors', credentials: 'omit', headers: { Range: 'bytes=0-0' } });
  } catch (e) {
    return null;
  }
  if (probe.status !== 206) {
    try { await probe.body?.cancel(); } catch (e) {}
    return null;
  }
  const range = probe.headers.get('content-range') || '';
  const total = parseInt((range.split('/')[1] || '0'), 10);
  const contentType = probe.headers.get('content-type') || '';
  try { await probe.body?.cancel(); } catch (e) {}
  if (!total || total <= 5 * 1024 * 1024) return null; // small: normal path
  if (typeMismatch(expected, contentType)) {
    throw new Error('拿到的文件类型对不上，已拦下避免下错，请重新解析再试');
  }
  const CHUNK = 4 * 1024 * 1024;
  let start = 0;
  let loaded = 0;
  let lastNotify = 0;
  let lastPercent = -1;
  const stream = new ReadableStream({
    async pull(controller) {
      if (start >= total) {
        controller.close();
        notifyClients({ kind: 'dl-done', token, loaded, total });
        return;
      }
      const end = Math.min(start + CHUNK - 1, total - 1);
      let res;
      try {
        res = await fetch(url, { mode: 'cors', credentials: 'omit', headers: { Range: `bytes=${start}-${end}` } });
      } catch (e) {
        notifyClients({ kind: 'dl-error', token, message: '分段下载失败，请重新解析再试' });
        controller.error(e);
        return;
      }
      if (res.status !== 206) {
        notifyClients({ kind: 'dl-error', token, message: `分段下载失败（HTTP ${res.status}），请重新解析再试` });
        controller.error(new Error('chunk failed'));
        return;
      }
      const buf = new Uint8Array(await res.arrayBuffer());
      if (!buf.byteLength) {
        notifyClients({ kind: 'dl-error', token, message: '获取到的文件内容为空' });
        controller.error(new Error('empty chunk'));
        return;
      }
      start = end + 1;
      loaded += buf.byteLength;
      const now = Date.now();
      const percent = Math.floor((loaded / total) * 100);
      if (now - lastNotify > 120 || percent !== lastPercent || loaded >= total) {
        lastNotify = now;
        lastPercent = percent;
        notifyClients({ kind: 'dl-progress', token, loaded, total });
      }
      controller.enqueue(buf);
    }
  });
  return { stream, total, contentType };
}

async function handleDownload(url) {
  const target = url.searchParams.get('u') || '';
  const filename = (url.searchParams.get('name') || 'download').replace(/[\\/:*?"<>|]/g, '_').slice(0, 120);
  const token = url.searchParams.get('token') || '';
  const expected = url.searchParams.get('type') || '';
  const chunked = url.searchParams.get('chunk') === '1';

  let parsed;
  try {
    parsed = new URL(target);
  } catch (e) {
    parsed = null;
  }
  if (!parsed || parsed.protocol !== 'https:' || parsed.pathname !== '/api/media') {
    notifyClients({ kind: 'dl-error', token, message: '下载地址不对，请重新解析再试' });
    return new Response('bad download url', { status: 400, headers: { 'Content-Type': 'text/plain' } });
  }

  const disposition = `attachment; filename*=UTF-8''${encodeURIComponent(filename)}`;

  try {
    if (chunked) {
      const stitched = await chunkedStream(target, token, expected);
      if (stitched) {
        return new Response(stitched.stream, {
          headers: {
            'Content-Type': stitched.contentType || 'application/octet-stream',
            'Content-Length': String(stitched.total),
            'Content-Disposition': disposition
          }
        });
      }
    }

    const upstream = await fetch(target, { mode: 'cors', credentials: 'omit' });
    if (!upstream.ok || !upstream.body) {
      let detail = '';
      try {
        const errBody = await upstream.clone().json();
        if (errBody && errBody.error) detail = errBody.error;
      } catch (e) {}
      notifyClients({ kind: 'dl-error', token, message: detail || `下载失败（HTTP ${upstream.status}），链接可能已过期，请重新解析` });
      return new Response('download failed', { status: 502, headers: { 'Content-Type': 'text/plain' } });
    }
    const contentType = upstream.headers.get('content-type') || '';
    if (typeMismatch(expected, contentType)) {
      try { await upstream.body.cancel(); } catch (e) {}
      notifyClients({ kind: 'dl-error', token, message: '拿到的文件类型对不上，已拦下避免下错，请重新解析再试' });
      return new Response('type mismatch', { status: 502, headers: { 'Content-Type': 'text/plain' } });
    }
    const total = parseInt(upstream.headers.get('content-length') || '0', 10) || 0;
    let loaded = 0;
    let lastNotify = 0;
    let lastPercent = -1;
    const counting = new TransformStream({
      transform(chunk, controller) {
        loaded += chunk.byteLength;
        const now = Date.now();
        const percent = total ? Math.floor((loaded / total) * 100) : -1;
        if (now - lastNotify > 120 || percent !== lastPercent || (total && loaded >= total)) {
          lastNotify = now;
          lastPercent = percent;
          notifyClients({ kind: 'dl-progress', token, loaded, total });
        }
        controller.enqueue(chunk);
      },
      flush() {
        notifyClients({ kind: 'dl-done', token, loaded, total: total || loaded });
      }
    });
    const headers = {
      'Content-Type': contentType || 'application/octet-stream',
      'Content-Disposition': disposition
    };
    if (total) headers['Content-Length'] = String(total);
    return new Response(upstream.body.pipeThrough(counting), { headers });
  } catch (err) {
    notifyClients({ kind: 'dl-error', token, message: (err && err.message) || '下载失败，请稍后重试' });
    return new Response('download failed', { status: 502, headers: { 'Content-Type': 'text/plain' } });
  }
}

self.addEventListener('fetch', (event) => {
  const url = new URL(event.request.url);
  // Direct-download middleman: same-origin /__dl navigations stream
  // through here with progress reporting to the page.
  if (url.origin === self.location.origin && url.pathname.endsWith('/__dl')) {
    event.respondWith(handleDownload(url));
    return;
  }
  // Never intercept cross-origin requests (parse APIs, media proxies/CDNs).
  if (url.origin !== self.location.origin) return;
  // Network-first; fall back to cache only if the network fails.
  event.respondWith(
    fetch(event.request).catch(() => caches.match(event.request))
  );
});
