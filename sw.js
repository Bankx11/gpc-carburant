const V = 'gpc-carburant-v101';
const SHELL = ['./', 'index.html', 'shim.js', 'manifest.webmanifest', 'vendor/supabase.js', 'vendor/jspdf.umd.min.js', 'icons/icon-192.png', 'icons/icon-512.png'];
self.addEventListener('install', e => { e.waitUntil(caches.open(V).then(c => c.addAll(SHELL)).then(() => self.skipWaiting())); });
self.addEventListener('activate', e => { e.waitUntil(caches.keys().then(ks => Promise.all(ks.filter(k => k !== V).map(k => caches.delete(k)))).then(() => self.clients.claim())); });
self.addEventListener('fetch', e => {
  const r = e.request; if (r.method !== 'GET') return;
  const u = new URL(r.url);
  if (u.hostname.endsWith('supabase.co')) return; // données : toujours en direct
  if (u.origin === location.origin) {
    if (/\/(vendor|icons)\//.test(u.pathname)) { e.respondWith(caches.match(r).then(m => m || fetch(r).then(x => { const c = x.clone(); caches.open(V).then(k => k.put(r, c)); return x; }))); return; }
    e.respondWith(fetch(r, { cache: 'no-cache' }).then(x => { const c = x.clone(); caches.open(V).then(k => k.put(r, c)); return x; }).catch(() => caches.match(r).then(m => m || caches.match('index.html'))));
    return;
  }
  if (/fonts\.(googleapis|gstatic)\.com$/.test(u.hostname)) {
    e.respondWith(caches.match(r).then(m => { const n = fetch(r).then(x => { const c = x.clone(); caches.open(V).then(k => k.put(r, c)); return x; }).catch(() => m); return m || n; }));
  }
});

self.addEventListener('push', e => {
  let d = {}; try { d = e.data.json(); } catch (x) {}
  e.waitUntil(self.registration.showNotification(d.title || 'GPC Carburant', {
    body: d.body || '', tag: d.tag || 'gpc', renotify: true, requireInteraction: true, silent: false,
    vibrate: [300, 150, 300, 150, 300, 150, 600], icon: 'icons/icon-192.png', badge: 'icons/icon-192.png', data: { url: './' }
  }));
});
self.addEventListener('notificationclick', e => {
  e.notification.close();
  e.waitUntil(self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then(cs => {
    for (const c of cs) { if ('focus' in c) { c.navigate && c.navigate('./#demandes').catch(() => {}); return c.focus(); } }
    return self.clients.openWindow('./#demandes');
  }));
});
