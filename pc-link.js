// Links the roulette, the quiz maker and the quiz game when they are open on different PCs.
// Open each page with the same "#link=SECRET" and they find each other; without it nothing is sent.
// Messages travel over free public MQTT brokers, so they are encrypted with a key made from the secret.
// The secret is never written in this repository. Brokers drop the stored copies after 30 minutes.
(function () {
  'use strict';
  var BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  var ROOT = 'fidia-intro-quiz/link1/';
  var KEEP_SEC = 30 * 60;
  var MQTT_SRC = 'https://unpkg.com/mqtt@5.10.1/dist/mqtt.min.js';
  var BEAT_MS = 20000;
  var SEEN_MS = 130000;   // background tabs may only wake once a minute

  var m = location.hash.match(/(?:^#|&)link=([A-Za-z0-9]{12,})/);
  var secret = m ? m[1] : '';
  var me = Math.random().toString(36).slice(2, 12);
  var opts = null, key = null, base = '', clients = [], peers = {}, chain = Promise.resolve();

  function b64(bytes) {
    var s = '';
    for (var i = 0; i < bytes.length; i++) s += String.fromCharCode(bytes[i]);
    return btoa(s);
  }
  function unb64(s) { return Uint8Array.from(atob(s), function (c) { return c.charCodeAt(0); }); }
  function hash(text) { return crypto.subtle.digest('SHA-256', new TextEncoder().encode(text)); }

  function seal(obj) {
    var iv = crypto.getRandomValues(new Uint8Array(12));
    return crypto.subtle.encrypt({ name: 'AES-GCM', iv: iv }, key, new TextEncoder().encode(JSON.stringify(obj)))
      .then(function (buf) { return b64(iv) + '.' + b64(new Uint8Array(buf)); });
  }
  function unseal(text) {
    var p = text.split('.');
    return crypto.subtle.decrypt({ name: 'AES-GCM', iv: unb64(p[0]) }, key, unb64(p[1]))
      .then(function (buf) { return JSON.parse(new TextDecoder().decode(buf)); });
  }

  // Both brokers carry everything, so two PCs meet even if one of them can reach only one broker.
  function push(kind, data, stored) {
    if (!key) return;
    chain = chain.then(function () { return seal({ from: me, data: data }); }).then(function (text) {
      clients.forEach(function (c) {
        if (!c.connected) return;
        c.publish(base + kind, text, { qos: 1, retain: stored !== false, properties: { messageExpiryInterval: KEEP_SEC } });
      });
    }).catch(function () { /* the next change is sent again */ });
  }
  function beat(ask) { push('x', { role: opts.role(), ask: !!ask }, false); }

  function status() {
    var now = Date.now(), roles = {};
    Object.keys(peers).forEach(function (id) {
      if (now - peers[id].at > SEEN_MS) delete peers[id]; else roles[peers[id].role] = true;
    });
    opts.onStatus({ online: clients.some(function (c) { return c.connected; }), roles: Object.keys(roles) });
  }

  function receive(kind, payload) {
    if (!payload || !payload.length) return;
    unseal(payload.toString()).then(function (msg) {
      if (!msg || msg.from === me) return;
      if (kind === 'x') {
        peers[msg.from] = { role: String(msg.data.role), at: Date.now() };
        status();
        if (msg.data.ask) { beat(false); opts.onHello(); }
      } else opts.onData(kind, msg.data);
    }).catch(function () { /* not ours */ });
  }

  function open(url) {
    var c = window.mqtt.connect(url, {
      protocolVersion: 5, clientId: 'fl_' + Math.random().toString(36).slice(2, 12),
      clean: true, keepalive: 30, connectTimeout: 8000, reconnectPeriod: 4000
    });
    c.on('connect', function () {
      c.subscribe(base + '+', { qos: 1 }, function () {
        beat(true);
        // Let the stored copies arrive and merge first, then add what this PC has.
        setTimeout(function () { opts.onHello(); }, 1500);
      });
      status();
    });
    c.on('close', status);
    c.on('error', function () { /* retried */ });
    c.on('message', function (t, payload) { receive(t.slice(base.length), payload); });
    clients.push(c);
  }

  function loadMqtt() {
    if (window.mqtt) return Promise.resolve();
    return new Promise(function (ok, ng) {
      var s = document.createElement('script');
      s.src = MQTT_SRC; s.onload = ok; s.onerror = ng;
      document.head.appendChild(s);
    });
  }

  function init(o) {
    if (!secret) return;
    opts = o;
    opts.onStatus({ online: false, roles: [] });
    Promise.all([hash('topic:' + secret), hash('key:' + secret), loadMqtt()]).then(function (r) {
      base = ROOT + Array.from(new Uint8Array(r[0])).slice(0, 16).map(function (b) { return ('0' + b.toString(16)).slice(-2); }).join('') + '/';
      return crypto.subtle.importKey('raw', r[1], 'AES-GCM', false, ['encrypt', 'decrypt']);
    }).then(function (k) {
      key = k;
      BROKERS.forEach(open);
      setInterval(function () { beat(false); status(); }, BEAT_MS);
    }).catch(function () { opts.onStatus({ online: false, failed: true, roles: [] }); });
  }

  // ---------- quiz data: two copies merge to the same result in any order ----------
  // doc = { items: [{id, at, made, ...}], gone: {id: at}, names: {name: at}, nameGone: {name: at} }
  function maxMap(a, b) {
    var out = Object.assign({}, a);
    Object.keys(b || {}).forEach(function (k) { out[k] = Math.max(out[k] || 0, b[k]); });
    return out;
  }
  function norm(d) {
    d = d || {};
    return { items: d.items || [], gone: d.gone || {}, names: d.names || {}, nameGone: d.nameGone || {} };
  }
  function stable(o) { return JSON.stringify(o, Object.keys(o).sort()); }
  function merge(a, b) {
    a = norm(a); b = norm(b);
    var gone = maxMap(a.gone, b.gone), byId = {};
    a.items.concat(b.items).forEach(function (it) {
      if (!it || !it.id || gone[it.id]) return;
      var cur = byId[it.id];
      if (!cur || it.at > cur.at || (it.at === cur.at && stable(it) > stable(cur))) byId[it.id] = it;
    });
    var items = Object.keys(byId).map(function (k) { return byId[k]; }).sort(function (x, y) {
      return (x.made - y.made) || (x.id < y.id ? -1 : 1);
    });
    return { items: items, gone: gone, names: maxMap(a.names, b.names), nameGone: maxMap(a.nameGone, b.nameGone) };
  }
  function sortedMap(o) { return Object.keys(o).sort().map(function (k) { return [k, o[k]]; }); }
  function same(a, b) {
    function f(d) { return JSON.stringify([d.items.map(stable), sortedMap(d.gone), sortedMap(d.names), sortedMap(d.nameGone)]); }
    return f(merge(a, {})) === f(merge(b, {}));
  }

  var ROLE_NAMES = { roulette: 'ルーレット', maker: 'クイズづくり', game: 'クイズゲーム' };
  function statusText(s) {
    if (s.failed) return '連動：つながりません';
    if (!s.online) return '連動：接続中…';
    var names = ['roulette', 'maker', 'game'].filter(function (r) { return s.roles.indexOf(r) !== -1; }).map(function (r) { return ROLE_NAMES[r]; });
    return names.length ? '連動中：' + names.join('・') : '連動：相手を待っています';
  }

  window.PCLink = { on: !!secret, init: init, push: push, merge: merge, same: same, statusText: statusText };
})();
