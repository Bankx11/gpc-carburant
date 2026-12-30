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
  /* lien « mot de passe oublié » : le jeton arrive dans l'adresse (#access_token=...&type=recovery) ; on le garde puis on nettoie l'adresse */
  var REC = null;
  try {
    var hp = new URLSearchParams(String(location.hash || '').replace(/^#/, ''));
    if (hp.get('type') === 'recovery' && hp.get('access_token')) {
      REC = { access_token: hp.get('access_token'), refresh_token: hp.get('refresh_token') || '' };
      history.replaceState(null, '', location.pathname + location.search);
    } else if (hp.get('error_code') || hp.get('error_description')) {
      REC = { error: true };
      history.replaceState(null, '', location.pathname + location.search);
    }
  } catch (e) { /* ignoré */ }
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
      function forgot(email0) {
        ov.innerHTML = '<form id="gpc-forgot" class="card" style="width:100%;max-width:400px;display:flex;flex-direction:column;gap:14px" novalidate>' +
          '<img src="icons/icon-192.png" alt="GPC" style="width:64px;height:64px;border-radius:14px;align-self:center">' +
          '<div style="text-align:center"><h1 style="margin:4px 0 0;font-size:22px">Mot de passe oublié</h1><div class="mut sm" style="margin-top:6px">Écrivez votre adresse e-mail : vous recevrez un lien pour choisir un nouveau mot de passe.</div></div>' +
          '<div class="f"><label for="fg-e">Adresse e-mail</label><input id="fg-e" type="email" autocomplete="email" inputmode="email" required value="' + String(email0 || '').replace(/"/g, '') + '"></div>' +
          '<div id="fg-m" class="note" role="alert" hidden></div>' +
          '<button class="btn" type="submit" id="fg-b">Envoyer le lien</button>' +
          '<button class="btn ghost" type="button" id="fg-r">Retour à la connexion</button></form>';
        ov.querySelector('#fg-r').onclick = function () { draw(''); };
        ov.querySelector('#gpc-forgot').onsubmit = async function (ev) {
          ev.preventDefault();
          var em = ov.querySelector('#fg-e').value.trim().toLowerCase(), b = ov.querySelector('#fg-b'), m = ov.querySelector('#fg-m');
          var say = function (t, bad) { m.hidden = false; m.className = 'note' + (bad ? ' red' : ' grn'); m.textContent = t; };
          if (!em || em.indexOf('@') < 1) return say('Écrivez une adresse e-mail valide.', true);
          b.disabled = true;
          try {
            var r = await sb.auth.resetPasswordForEmail(em, { redirectTo: location.origin + location.pathname });
            if (r.error) {
              b.disabled = false;
              return say(/rate|limit|seconds/i.test(String(r.error.message)) ? 'Trop de demandes : attendez quelques minutes puis réessayez.' : 'Envoi impossible pour le moment. Réessayez, ou demandez à l’administrateur.', true);
            }
            say('Si cette adresse a un compte, un e-mail vient d’être envoyé. Ouvrez-le sur ce téléphone et touchez le lien. Pensez à regarder aussi les courriers indésirables (spam).');
            setTimeout(function () { b.disabled = false; }, 30000);
          } catch (e) { b.disabled = false; say('Pas de connexion internet. Réessayez.', true); }
        };
      }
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
          (up ? '' : '<button class="btn ghost" type="button" id="lg-f">Mot de passe oublié ?</button>') +
          '</form>';
        ov.querySelector('#lg-t').onclick = function () { mode = up ? 'in' : 'up'; draw(''); };
        var lf = ov.querySelector('#lg-f');
        if (lf) lf.onclick = function () { forgot(ov.querySelector('#lg-e').value.trim()); };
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
      draw(REC && REC.error ? 'Ce lien a expiré ou a déjà servi. Touchez « Mot de passe oublié ? » pour en recevoir un nouveau.' : '');
    });
  }
  function recoveryUI() {
    return new Promise(function (resolve) {
      var ov = document.createElement('div');
      ov.style.cssText = 'position:fixed;inset:0;z-index:99999;background:var(--bg);display:flex;align-items:center;justify-content:center;padding:16px;overflow:auto';
      document.body.appendChild(ov);
      sb.auth.setSession({ access_token: REC.access_token, refresh_token: REC.refresh_token }).then(function (r) {
        if (r.error || !r.data || !r.data.session) { ov.remove(); resolve(null); return; }
        ov.innerHTML = '<form id="gpc-newpw" class="card" style="width:100%;max-width:400px;display:flex;flex-direction:column;gap:14px" novalidate>' +
          '<img src="icons/icon-192.png" alt="GPC" style="width:64px;height:64px;border-radius:14px;align-self:center">' +
          '<div style="text-align:center"><h1 style="margin:4px 0 0;font-size:22px">Nouveau mot de passe</h1><div class="mut sm" style="margin-top:6px">Choisissez un mot de passe (8 caractères minimum) que vous retiendrez.</div></div>' +
          '<div class="f"><label for="np-1">Nouveau mot de passe</label><input id="np-1" type="password" autocomplete="new-password" required></div>' +
          '<div class="f"><label for="np-2">Confirmer le mot de passe</label><input id="np-2" type="password" autocomplete="new-password" required></div>' +
          '<div id="np-m" class="note red" role="alert" hidden></div><button class="btn" type="submit" id="np-b">Enregistrer et entrer</button></form>';
        ov.querySelector('#gpc-newpw').onsubmit = async function (ev) {
          ev.preventDefault();
          var p1 = ov.querySelector('#np-1').value, p2 = ov.querySelector('#np-2').value, m = ov.querySelector('#np-m'), b = ov.querySelector('#np-b');
          var bad = function (t) { m.hidden = false; m.textContent = t; b.disabled = false; };
          if (p1.length < 8) return bad('Mot de passe : 8 caractères minimum.');
          if (p1 !== p2) return bad('Les deux mots de passe ne sont pas identiques.');
          b.disabled = true;
          try {
            var u = await sb.auth.updateUser({ password: p1 });
            if (u.error) return bad('Changement impossible : ' + (/same|different/i.test(String(u.error.message)) ? 'choisissez un mot de passe différent de l’ancien.' : 'réessayez, ou redemandez un lien.'));
            ov.remove(); resolve(r.data.session);
          } catch (e) { bad('Pas de connexion internet. Réessayez.'); }
        };
      }).catch(function () { ov.remove(); resolve(null); });
    });
  }
  function ensureSession() {
    if (!sessP) sessP = (async function () {
      var session = null;
      if (REC && REC.access_token) { try { session = await recoveryUI(); } catch (e) { session = null; } }
      var g = session ? { data: { session: session } } : await sb.auth.getSession(); session = g.data && g.data.session;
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
