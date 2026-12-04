/* GPC Carburant — couche de compatibilité : fait fonctionner l'application d'origine
   (écrite pour la plateforme Claude) sur Supabase : base de données, connexion, photos, téléchargements. */
(function () {
  'use strict';
  var SB_URL = 'https://jmanirymqgaibxfjqjyi.supabase.co';
  var SB_KEY = 'sb_publishable_Tv6PBUwZNlQx4MA30pxDIg_RehbDdgX';
  var sb = supabase.createClient(SB_URL, SB_KEY, {
    auth: { persistSession: true, autoRefreshToken: true, detectSessionInUrl: false }
  });
  window.gpcSB = sb;
  var COLS = 'path,coll,data,version';
  var subs = new Set();

  function mkErr(code, msg) { var e = new Error(msg || code); e.code = code; return e; }
  function mapErr(e) {
    var m = String((e && e.message) || '');
    if (/forbidden|row-level security|permission denied/i.test(m)) return mkErr('permission_denied', m);
    if (/not_found/.test(m)) return mkErr('not_found', m);
    if (/not_authenticated|JWT/i.test(m)) return mkErr('unauthenticated', m);
    if (/fetch|network|Failed|Load failed/i.test(m)) return mkErr('unavailable', m);
    return mkErr('invalid_argument', m);
  }
  var idOf = function (r) { return r.path.slice(r.path.indexOf('/') + 1); };
  var docSnap = function (r) {
    return { exists: !!r, id: r ? idOf(r) : undefined, data: function () { return r ? r.data : undefined; }, metadata: { fromCache: false } };
  };
  var collSnap = function (rows) {
    var docs = rows.map(function (r) { return { id: idOf(r), data: function () { return r.data; } }; });
    return { docs: docs, size: docs.length, metadata: { fromCache: false }, forEach: function (f) { docs.forEach(f); } };
  };

  async function fetchRow(path) {
    var res = await sb.from('docs').select(COLS).eq('path', path).maybeSingle();
    if (res.error) throw mapErr(res.error);
    return res.data;
  }
  async function fetchColl(coll, filters) {
    var q = sb.from('docs').select(COLS).eq('coll', coll);
    filters.forEach(function (f) {
      var col = 'data->>' + f[0], op = f[1], v = f[2];
      q = op === '>=' ? q.gte(col, v) : op === '>' ? q.gt(col, v) : op === '<=' ? q.lte(col, v) : op === '<' ? q.lt(col, v) : q.eq(col, v);
    });
    var res = await q.limit(5000);
    if (res.error) throw mapErr(res.error);
    return res.data || [];
  }
  function matches(row, filters) {
    return filters.every(function (f) {
      var x = row.data && row.data[f[0]], op = f[1], v = f[2];
      if (x === undefined || x === null) return false;
      x = String(x); v = String(v);
      return op === '>=' ? x >= v : op === '>' ? x > v : op === '<=' ? x <= v : op === '<' ? x < v : x === v;
    });
  }

  function subscribeColl(coll, filters, cb, err) {
    var rows = new Map(), alive = true, ready = false;
    var emit = function () { if (alive) cb(collSnap(Array.from(rows.values()))); };
    var load = async function () {
      try { var r = await fetchColl(coll, filters); rows.clear(); r.forEach(function (x) { rows.set(x.path, x); }); emit(); }
      catch (e) { if (err) err(e); }
    };
    var sub = {
      reload: load,
      apply: function (row) { if (!alive || row.coll !== coll) return; if (matches(row, filters)) rows.set(row.path, row); else rows.delete(row.path); emit(); },
      remove: function (path) { if (alive && rows.delete(path)) emit(); }
    };
    subs.add(sub);
    load();
    var ch = sb.channel('c-' + coll + '-' + Math.random().toString(36).slice(2))
      .on('postgres_changes', { event: '*', schema: 'public', table: 'docs', filter: 'coll=eq.' + coll }, async function (p) {
        if (p.eventType === 'DELETE') { if (p.old && p.old.path) sub.remove(p.old.path); return; }
        var path = p.new && p.new.path; if (!path) return;
        try { var r = await fetchRow(path); if (r) sub.apply(r); } catch (e) { /* ignoré */ }
      })
      .subscribe(function (st) { if (st === 'SUBSCRIBED') { if (ready) load(); ready = true; } });
    return function () { alive = false; subs.delete(sub); sb.removeChannel(ch); };
  }

  function subscribeDoc(path, cb, err) {
    var cur = null, alive = true, ready = false;
    var emit = function () { if (alive) cb(docSnap(cur)); };
    var load = async function () { try { cur = await fetchRow(path); emit(); } catch (e) { if (err) err(e); } };
    var sub = {
      reload: load,
      apply: function (row) { if (alive && row.path === path) { cur = row; emit(); } },
      remove: function (p) { if (alive && p === path) { cur = null; emit(); } }
    };
    subs.add(sub);
    load();
    var ch = sb.channel('d-' + path.replace(/\W/g, '') + '-' + Math.random().toString(36).slice(2))
      .on('postgres_changes', { event: '*', schema: 'public', table: 'docs', filter: 'path=eq.' + path }, async function (p) {
        if (p.eventType === 'DELETE') { sub.remove(path); return; }
        try { var r = await fetchRow(path); if (r) sub.apply(r); } catch (e) { /* ignoré */ }
      })
      .subscribe(function (st) { if (st === 'SUBSCRIBED') { if (ready) load(); ready = true; } });
    return function () { alive = false; subs.delete(sub); sb.removeChannel(ch); };
  }

  async function write(op, path, data) {
    var res = await sb.rpc('doc_write', { p_op: op, p_path: path, p_data: data || {} });
    if (res.error) throw mapErr(res.error);
    if (op === 'delete') subs.forEach(function (s) { s.remove(path); });
    else if (res.data) subs.forEach(function (s) { s.apply(res.data); });
    return res.data;
  }

  function query(coll, filters) {
    return {
      where: function (f, op, v) { return query(coll, filters.concat([[f, op, v]])); },
      onSnapshot: function (cb, err) { return subscribeColl(coll, filters, cb, err); },
      get: async function () { return collSnap(await fetchColl(coll, filters)); }
    };
  }
  var db = {
    collection: function (name) { return query(name, []); },
    doc: function (path) {
      return {
        get: async function () { return docSnap(await fetchRow(path)); },
        set: function (o) { return write('set', path, o); },
        update: function (o) { return write('update', path, o); },
        delete: function () { return write('delete', path); },
        onSnapshot: function (cb, err) { return subscribeDoc(path, cb, err); }
      };
    }
  };
  function reloadAll() { subs.forEach(function (s) { s.reload(); }); }
  window.addEventListener('online', reloadAll);
  document.addEventListener('visibilitychange', function () { if (!document.hidden) reloadAll(); });

  /* ---------- photos ---------- */
  function shrink(file) {
    return new Promise(function (resolve) {
      if (!file || !/^image\/(jpeg|png|webp)$/.test(file.type || '') || file.size < 250000) return resolve(file);
      var img = new Image(), url = URL.createObjectURL(file);
      img.onload = function () {
        var max = 1280, sc = Math.min(1, max / Math.max(img.width, img.height));
        var c = document.createElement('canvas'); c.width = Math.round(img.width * sc); c.height = Math.round(img.height * sc);
        c.getContext('2d').drawImage(img, 0, 0, c.width, c.height);
        URL.revokeObjectURL(url);
        c.toBlob(function (b) { resolve(b || file); }, 'image/jpeg', 0.8);
      };
      img.onerror = function () { URL.revokeObjectURL(url); resolve(file); };
      img.src = url;
    });
  }
  var assets = {
    upload: async function (file) {
      var blob = await shrink(file);
      var id = (crypto.randomUUID ? crypto.randomUUID() : String(Date.now()) + Math.random().toString(16).slice(2));
      var res = await sb.storage.from('assets').upload(id, blob, { contentType: blob.type || 'image/jpeg', upsert: false });
      if (res.error) throw mapErr(res.error);
      return { id: id };
    }
  };
  var downloads = {
    save: async function (o) {
      var blob = o.data instanceof Blob ? o.data : new Blob([o.data], { type: 'text/csv;charset=utf-8' });
      var a = document.createElement('a'), u = URL.createObjectURL(blob);
      a.href = u; a.download = o.filename; document.body.appendChild(a); a.click();
      setTimeout(function () { URL.revokeObjectURL(u); a.remove(); }, 4000);
    }
  };

  /* ---------- connexion ---------- */
  var me = { id: null, admin: false };
  var sessP = null;
  var T = {
    'Invalid login credentials': 'E-mail ou mot de passe incorrect.',
    deja_inscrit: 'Cet e-mail a déjà un compte : connectez-vous.',
    mot_de_passe_court: 'Mot de passe : 8 caractères minimum.',
    email_invalide: 'Adresse e-mail non valide.'
  };
  function loginUI() {
    return new Promise(function (resolve) {
      var mode = 'in';
      var ov = document.createElement('div');
      ov.style.cssText = 'position:fixed;inset:0;z-index:99999;background:var(--bg);display:flex;align-items:center;justify-content:center;padding:16px;overflow:auto';
      document.body.appendChild(ov);
      function draw(msg) {
        var up = mode === 'up';
        ov.innerHTML = '<form id="gpc-login" class="card" style="width:100%;max-width:400px;display:flex;flex-direction:column;gap:14px" novalidate>' +
          '<img src="icons/icon-192.png" alt="GPC" style="width:64px;height:64px;border-radius:14px;align-self:center">' +
          '<div style="text-align:center"><div class="mut sm" style="font-weight:700">Gestion du carburant</div><h1 style="margin:4px 0 0;font-size:24px">' + (up ? 'Créer mon compte' : 'Connexion') + '</h1></div>' +
          '<div class="f"><label for="lg-e">Adresse e-mail</label><input id="lg-e" type="email" autocomplete="email" inputmode="email" required></div>' +
          '<div class="f"><label for="lg-p">Mot de passe' + (up ? ' (8 caractères minimum)' : '') + '</label><input id="lg-p" type="password" autocomplete="' + (up ? 'new-password' : 'current-password') + '" required></div>' +
          (up ? '<div class="f"><label for="lg-p2">Confirmer le mot de passe</label><input id="lg-p2" type="password" autocomplete="new-password" required></div>' : '') +
          '<div id="lg-m" class="note red red" role="alert" ' + (msg ? '' : 'hidden') + '>' + (msg || '') + '</div>' +
          '<button class="btn" type="submit" id="lg-b">' + (up ? 'Créer mon compte' : 'Se connecter') + '</button>' +
          '<button class="btn ghost" type="button" id="lg-t">' + (up ? 'J\'ai déjà un compte' : 'Première visite ? Créer mon compte') + '</button>' +
          '</form>';
        ov.querySelector('#lg-t').onclick = function () { mode = up ? 'in' : 'up'; draw(''); };
        ov.querySelector('#gpc-login').onsubmit = async function (ev) {
          ev.preventDefault();
          var email = ov.querySelector('#lg-e').value.trim().toLowerCase(), pw = ov.querySelector('#lg-p').value;
          var btn = ov.querySelector('#lg-b'), box = ov.querySelector('#lg-m');
          var fail = function (t) { box.hidden = false; box.textContent = t; btn.disabled = false; };
          if (!email || !pw) return fail('Saisissez votre e-mail et votre mot de passe.');
          if (up && pw !== ov.querySelector('#lg-p2').value) return fail('Les deux mots de passe ne sont pas identiques.');
          btn.disabled = true; box.hidden = true;
          try {
            if (up) {
              var r = await fetch(SB_URL + '/functions/v1/signup', { method: 'POST', headers: { 'Content-Type': 'application/json', apikey: SB_KEY }, body: JSON.stringify({ email: email, password: pw }) });
              var j = await r.json().catch(function () { return {}; });
              if (!r.ok) return fail(T[j.error] || 'Création du compte impossible. Réessayez.');
            }
            var s = await sb.auth.signInWithPassword({ email: email, password: pw });
            if (s.error) return fail(T[s.error.message] || 'Connexion impossible. Vérifiez internet puis réessayez.');
            ov.remove(); resolve(s.data.session);
          } catch (e) { fail('Pas de connexion internet. Réessayez.'); }
        };
      }
      draw('');
    });
  }
  function ensureSession() {
    if (!sessP) sessP = (async function () {
      var g = await sb.auth.getSession(), session = g.data && g.data.session;
      while (!session) session = await loginUI();
      me.id = session.user.id;
      try { var a = await sb.rpc('is_admin'); me.admin = a.data === true; } catch (e) { me.admin = false; }
      return session;
    })();
    return sessP;
  }
  window.gpcLogout = async function () { try { await sb.auth.signOut(); } catch (e) { /* ignoré */ } location.reload(); };

  var user = {
    id: async function () { return me.id; },
    isOwner: async function () { return me.admin; },
    canEdit: async function () { return me.admin; }
  };
  window.claude = {
    use: async function (name) {
      if (name === 'db' || name === 'user') { await ensureSession(); return name === 'db' ? db : user; }
      if (name === 'assets') { await ensureSession(); return assets; }
      if (name === 'downloads') return downloads;
      return null;
    }
  };
})();

/* ---- Notifications push (son + vibration) et bip dans l'application ---- */
(function () {
  var VAPID = 'BELwdTDFoulxOgf0H0r66TYBPjCcEsR2jBQnXKIfzx8Jjq7EA5NMcfey01BfAEEUTLO4dov4zVPAoNg19aQRrM8';
  var sb = window.gpcSB;
  var ac;
  function b64(s) { s = (s + '='.repeat((4 - s.length % 4) % 4)).replace(/-/g, '+').replace(/_/g, '/'); var r = atob(s), o = new Uint8Array(r.length); for (var i = 0; i < r.length; i++) o[i] = r.charCodeAt(i); return o; }
  var P = window.gpcPush = {
    ok: !!(('serviceWorker' in navigator) && window.PushManager && window.Notification),
    on: false,
    needs: function () { return P.ok && !P.on && Notification.permission !== 'denied'; },
    denied: function () { return P.ok && Notification.permission === 'denied'; },
    beep: function () {
      try {
        ac = ac || new (window.AudioContext || window.webkitAudioContext)();
        if (ac.state === 'suspended') ac.resume();
        [0, 0.28, 0.56].forEach(function (t, i) {
          var o = ac.createOscillator(), g = ac.createGain(); o.type = 'sine'; o.frequency.value = i === 2 ? 1180 : 880;
          g.gain.setValueAtTime(0.0001, ac.currentTime + t); g.gain.exponentialRampToValueAtTime(0.5, ac.currentTime + t + 0.02); g.gain.exponentialRampToValueAtTime(0.0001, ac.currentTime + t + 0.24);
          o.connect(g); g.connect(ac.destination); o.start(ac.currentTime + t); o.stop(ac.currentTime + t + 0.26);
        });
      } catch (e) {}
    },
    sync: async function (ask) {
      if (!P.ok) return false;
      try {
        P.err = '';
        if (Notification.permission === 'default' && ask) await Notification.requestPermission();
        var u = (await sb.auth.getSession()).data.session; if (!u) { P.err = 'non connecté'; return false; }
        if (Notification.permission !== 'granted') { P.on = false; P.err = 'notifications refusées'; return false; }
        var reg = await navigator.serviceWorker.ready, sub = await reg.pushManager.getSubscription();
        if (!sub) sub = await reg.pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: b64(VAPID) });
        var j = sub.toJSON();
        var r = await sb.from('push_subs').upsert({ endpoint: j.endpoint, uid: u.user.id, sub: j }, { onConflict: 'endpoint' });
        if (r.error) P.err = 'enregistrement : ' + r.error.message; P.on = !r.error; return P.on;
      } catch (e) { P.err = String(e && e.message || e).slice(0, 80); return false; }
    }
  };
  document.addEventListener('click', function () {
    if (ac && ac.state === 'suspended') ac.resume();
    if (P.ok && !P.auto && Notification.permission === 'default') { P.auto = 1; setTimeout(function () { P.sync(true).then(function () { window.dispatchEvent(new Event('gpcpush')); }); }, 50); }
  }, true);
  sb.auth.onAuthStateChange(function (ev, s) { if (s && Notification && Notification.permission === 'granted') P.sync(false).then(function () { window.dispatchEvent(new Event('gpcpush')); }); });
})();

/* ---- Installation de l'application (Android, iPhone, ordinateur) ---- */
(function () {
  var I = window.gpcInstall = {
    ev: null,
    standalone: function () { try { return window.matchMedia('(display-mode: standalone)').matches || window.navigator.standalone === true; } catch (e) { return false; } },
    ios: function () { return /iphone|ipad|ipod/i.test(navigator.userAgent) || (navigator.platform === 'MacIntel' && navigator.maxTouchPoints > 1); },
    later: function () { try { var t = +localStorage.getItem('instLater') || 0; return Date.now() - t < 2 * 86400000; } catch (e) { return false; } },
    show: function () { return !I.standalone() && !I.later(); },
    dismiss: function () { try { localStorage.setItem('instLater', String(Date.now())); } catch (e) {} },
    help: function () {
      if (I.ios()) return 'Sur iPhone : touchez le bouton Partager (carré avec une flèche) en bas de Safari, puis « Sur l’écran d’accueil ».';
      return 'Touchez les 3 points ⋮ en haut à droite du navigateur, puis « Installer l’application » (ou « Ajouter à l’écran d’accueil »).';
    },
    go: async function () {
      if (I.ev) { try { I.ev.prompt(); var r = await I.ev.userChoice; I.ev = null; return r && r.outcome === 'accepted'; } catch (e) { return false; } }
      return null;
    }
  };
  window.addEventListener('beforeinstallprompt', function (e) { e.preventDefault(); I.ev = e; window.dispatchEvent(new Event('gpcpush')); });
  window.addEventListener('appinstalled', function () { I.ev = null; I.dismiss(); window.dispatchEvent(new Event('gpcpush')); });
})();
