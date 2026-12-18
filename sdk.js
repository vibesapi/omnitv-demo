// src/sdk/cache.js
var TTLCache = class {
  constructor(capacity = 1e3, { store = null, persistMs = 10 * 6e4, maxBytes = 1024 * 1024 } = {}) {
    this.capacity = capacity;
    this.values = /* @__PURE__ */ new Map();
    this.running = /* @__PURE__ */ new Map();
    this.store = store;
    this.persistMs = persistMs;
    this.maxBytes = maxBytes;
  }
  get(key) {
    const entry = this.values.get(key);
    if (entry) {
      if (entry.expires >= Date.now()) return entry.value;
      this.values.delete(key);
      return void 0;
    }
    return this.stored(key);
  }
  /** A value kept by the host from an earlier run. */
  stored(key) {
    if (!this.store) return void 0;
    try {
      const text = this.store.get(key);
      if (typeof text !== "string") return void 0;
      const { v, e } = JSON.parse(text);
      if (!(e >= Date.now()) || v === void 0) return void 0;
      this.remember(key, v, e);
      return v;
    } catch {
      return void 0;
    }
  }
  remember(key, value, expires) {
    this.values.delete(key);
    this.values.set(key, { value, expires });
    while (this.values.size > this.capacity) this.values.delete(this.values.keys().next().value);
  }
  set(key, value, ttlMs) {
    this.values.delete(key);
    if (!(ttlMs > 0)) {
      if (this.store) try {
        this.store.set(key, null, 0);
      } catch {
      }
      return;
    }
    const expires = Date.now() + ttlMs;
    this.remember(key, value, expires);
    if (this.store && ttlMs >= this.persistMs && value !== void 0) {
      try {
        const text = JSON.stringify({ v: value, e: expires });
        if (text.length <= this.maxBytes) this.store.set(key, text, expires);
      } catch {
      }
    }
  }
  /** The cached value, or `load()`'s. `ttl` is milliseconds or a function of the value. Failed
   *  loads aren't kept, so the next caller tries again. */
  async value(key, ttl, load) {
    const cached = this.get(key);
    if (cached !== void 0) return cached;
    if (this.running.has(key)) return this.running.get(key);
    const task = (async () => load())();
    this.running.set(key, task);
    try {
      const value = await task;
      this.set(key, value, typeof ttl === "function" ? ttl(value) : ttl);
      return value;
    } finally {
      this.running.delete(key);
    }
  }
  /** The same cache seen with every key under `prefix`. */
  scoped(prefix) {
    return {
      get: (key) => this.get(`${prefix}:${key}`),
      set: (key, value, ttl) => this.set(`${prefix}:${key}`, value, ttl),
      value: (key, ttl, load) => this.value(`${prefix}:${key}`, ttl, load)
    };
  }
};

// src/sdk/util.js
var hostOf = (url) => {
  try {
    return new URL(url).host;
  } catch {
    return "";
  }
};
function absolute(href, base) {
  try {
    return new URL(String(href).trim(), base).href;
  } catch {
    return null;
  }
}
function anySignal(signals) {
  const list = signals.filter(Boolean);
  if (list.length === 1) return list[0];
  if (typeof AbortSignal.any === "function") return AbortSignal.any(list);
  const controller = new AbortController();
  for (const signal of list) {
    if (signal.aborted) {
      controller.abort(signal.reason);
      break;
    }
    signal.addEventListener("abort", () => controller.abort(signal.reason), { once: true });
  }
  return controller.signal;
}
var timeoutSignal = (ms, parent) => anySignal([AbortSignal.timeout(ms), parent]);
var isTimeout = (error) => error && (error.name === "TimeoutError" || /timed? ?out/i.test(error.message || ""));
var sleep = (ms, signal) => new Promise((resolve, reject) => {
  if (signal?.aborted) return reject(signal.reason);
  const timer = setTimeout(resolve, ms);
  signal?.addEventListener("abort", () => {
    clearTimeout(timer);
    reject(signal.reason);
  }, { once: true });
});
var Limiter = class {
  constructor(size) {
    this.size = size;
    this.active = 0;
    this.queue = [];
  }
  async run(task, signal) {
    if (this.active >= this.size) {
      await new Promise((resolve, reject) => {
        const entry = { resolve, reject };
        this.queue.push(entry);
        signal?.addEventListener("abort", () => {
          const index = this.queue.indexOf(entry);
          if (index >= 0) {
            this.queue.splice(index, 1);
            reject(signal.reason);
          }
        }, { once: true });
      });
    }
    this.active++;
    try {
      return await task();
    } finally {
      this.active--;
      this.queue.shift()?.resolve();
    }
  }
};
function qualityOf(height) {
  if (!height) return null;
  if (height >= 2e3) return "2160p";
  if (height >= 1400) return "1440p";
  if (height >= 1e3) return "1080p";
  if (height >= 700) return "720p";
  if (height >= 470) return "480p";
  if (height >= 330) return "360p";
  if (height >= 220) return "240p";
  return "144p";
}
var heightOf = (quality) => parseInt(quality, 10) || 0;

// src/sdk/http.js
async function request(fetch, url, { headers, timeout = 15e3, signal, method = "GET", body, retries = 1 } = {}) {
  for (let attempt = 0; ; attempt++) {
    try {
      const response = await fetch(url, { method, headers, body, redirect: "follow", signal: timeoutSignal(timeout, signal) });
      if (response.status >= 500 && attempt < retries) {
        await cancel(response);
        await sleep(300 * (attempt + 1), signal);
        continue;
      }
      return response;
    } catch (error) {
      if (signal?.aborted || attempt >= retries) throw error;
      await sleep(300 * (attempt + 1), signal);
    }
  }
}
async function cancel(response) {
  try {
    await response.body?.cancel();
  } catch {
  }
}
async function readCapped(response, limit = 1 << 20) {
  const reader = response.body?.getReader?.();
  if (!reader) return (await response.text()).slice(0, limit);
  const chunks = [];
  let size = 0;
  while (size < limit) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    size += value.length;
  }
  if (size >= limit) reader.cancel().catch(() => {
  });
  const bytes = new Uint8Array(Math.min(size, limit));
  let offset = 0;
  for (const chunk of chunks) {
    const part = chunk.subarray(0, Math.min(chunk.length, bytes.length - offset));
    bytes.set(part, offset);
    offset += part.length;
  }
  return new TextDecoder().decode(bytes);
}
var contentType = (response) => (response.headers.get("content-type") || "").toLowerCase();
function totalSize(response) {
  const range = /\/(\d+)\s*$/.exec(response.headers.get("content-range") || "");
  if (range) return Number(range[1]);
  if (response.status === 200) {
    const length = Number(response.headers.get("content-length"));
    return length > 0 ? length : null;
  }
  return null;
}

// src/sdk/hls.js
function attributes(text) {
  const result = {};
  for (const match of String(text).matchAll(/([A-Z0-9-]+)=("[^"]*"|[^,]*)/g)) {
    result[match[1]] = match[2].replace(/^"|"$/g, "");
  }
  return result;
}
var DRM_KEYFORMATS = /streamingkeydelivery|edef8ba9|9a04f079|com\.microsoft\.playready|com\.widevine/i;
function parsePlaylist(text, base) {
  const variants = [];
  const segments = [];
  let pending = null;
  let ended = false;
  let encrypted = false;
  let drm = false;
  for (const raw of String(text).split(/\r?\n/)) {
    const line = raw.trim();
    if (!line) continue;
    if (line.startsWith("#EXT-X-STREAM-INF:")) {
      pending = attributes(line.slice(18));
    } else if (line === "#EXT-X-ENDLIST" || line === "#EXT-X-PLAYLIST-TYPE:VOD") {
      ended = true;
    } else if (line.startsWith("#EXT-X-KEY:") || line.startsWith("#EXT-X-SESSION-KEY:")) {
      const key = attributes(line.slice(line.indexOf(":") + 1));
      if (key.METHOD && key.METHOD !== "NONE") encrypted = true;
      if (DRM_KEYFORMATS.test(key.KEYFORMAT || "") || /^skd:/i.test(key.URI || "")) drm = true;
    } else if (!line.startsWith("#")) {
      const url = absolute(line, base);
      if (!url) continue;
      if (pending) {
        const height = Number((/\d+x(\d+)/.exec(pending.RESOLUTION || "") || [])[1]) || null;
        variants.push({ url, bandwidth: Number(pending.BANDWIDTH) || null, height });
        pending = null;
      } else {
        segments.push(url);
      }
    }
  }
  return { isMaster: variants.length > 0, variants, segments, live: !ended, encrypted, drm };
}
var isPlaylist = (text) => /^﻿?\s*#EXTM3U/.test(text);
var isMPD = (text) => /<MPD[\s>]/.test(text.slice(0, 4e3));
var isHTML = (text, type = "") => type.includes("text/html") || /^\s*(<!doctype html|<html)/i.test(text.slice(0, 500));

// src/sdk/magnet.js
var DEFAULT_TRACKERS = [
  "udp://tracker.opentrackr.org:1337/announce",
  "udp://open.demonii.com:1337/announce",
  "udp://open.stealth.si:80/announce",
  "udp://tracker.torrent.eu.org:451/announce",
  "udp://exodus.desync.com:6969/announce",
  "udp://tracker.openbittorrent.com:6969/announce",
  "https://tracker.gbitt.info:443/announce"
];
var BASE32 = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
function base32ToHex(text) {
  let bits = "";
  for (const char of text.toUpperCase()) {
    const value = BASE32.indexOf(char);
    if (value < 0) return null;
    bits += value.toString(2).padStart(5, "0");
  }
  let hex = "";
  for (let i = 0; i + 4 <= bits.length; i += 4) hex += parseInt(bits.slice(i, i + 4), 2).toString(16);
  return hex.length === 40 ? hex : null;
}
function normalizeInfoHash(text) {
  const value = String(text || "").trim();
  if (/^[0-9a-f]{40}$/i.test(value)) return value.toLowerCase();
  if (/^[a-z2-7]{32}$/i.test(value)) return base32ToHex(value);
  return null;
}
function hexToBytes(hex) {
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i++) bytes[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  return bytes;
}
var decode = (text) => {
  try {
    return decodeURIComponent(text.replace(/\+/g, " "));
  } catch {
    return text;
  }
};
function parseMagnet(uri) {
  const text = String(uri || "").trim();
  if (!/^magnet:\?/i.test(text)) return null;
  let infoHash = null;
  let name = null;
  let size = null;
  const trackers = [];
  for (const pair of text.slice(8).split("&")) {
    const index = pair.indexOf("=");
    if (index < 0) continue;
    const key = pair.slice(0, index).toLowerCase().replace(/\.\d+$/, "");
    const value = decode(pair.slice(index + 1));
    if (key === "xt" && /^urn:btih:/i.test(value) && !infoHash) infoHash = normalizeInfoHash(value.slice(9));
    else if (key === "dn") name = value;
    else if (key === "tr" && /^(udp|https?|wss?):\/\//i.test(value)) trackers.push(value);
    else if (key === "xl" && /^\d+$/.test(value)) size = Number(value);
  }
  return infoHash ? { infoHash, name, trackers: [...new Set(trackers)], size } : null;
}
function buildMagnet({ infoHash, name, trackers = [] }) {
  let uri = `magnet:?xt=urn:btih:${infoHash}`;
  if (name) uri += `&dn=${encodeURIComponent(name)}`;
  for (const tracker of trackers) uri += `&tr=${encodeURIComponent(tracker)}`;
  return uri;
}

// src/sdk/tracker.js
function bdecode(bytes) {
  let i = 0;
  const latin1 = (from, to) => {
    let text = "";
    for (let k = from; k < to; k++) text += String.fromCharCode(bytes[k]);
    return text;
  };
  const expect = (condition) => {
    if (!condition) throw new Error("not bencode");
  };
  const next = () => {
    expect(i < bytes.length);
    const c = bytes[i];
    if (c === 105) {
      const end2 = bytes.indexOf(101, i);
      expect(end2 > i);
      const value = Number(latin1(i + 1, end2));
      i = end2 + 1;
      return value;
    }
    if (c === 108 || c === 100) {
      i++;
      const list = [];
      while (i < bytes.length && bytes[i] !== 101) list.push(next());
      expect(i < bytes.length);
      i++;
      if (c === 108) return list;
      const dict = {};
      for (let k = 0; k + 1 < list.length; k += 2) dict[list[k]] = list[k + 1];
      return dict;
    }
    expect(c >= 48 && c <= 57);
    const colon = bytes.indexOf(58, i);
    expect(colon > i);
    const start = colon + 1;
    const end = start + Number(latin1(i, colon));
    expect(end <= bytes.length);
    i = end;
    return latin1(start, end);
  };
  return next();
}
function scrapeURL(announce) {
  const url = new URL(announce);
  const parts = url.pathname.split("/");
  const last = parts.pop();
  if (!last.startsWith("announce")) return null;
  parts.push("scrape" + last.slice("announce".length));
  url.pathname = parts.join("/");
  return url.href;
}
async function httpScrape(fetch, announce, infoHash, { timeout = 5e3, signal } = {}) {
  const base = scrapeURL(announce);
  if (!base) throw new Error("tracker has no scrape address");
  const bytes = hexToBytes(infoHash);
  const encoded = [...bytes].map((b) => "%" + b.toString(16).padStart(2, "0")).join("");
  const response = await request(fetch, `${base}${base.includes("?") ? "&" : "?"}info_hash=${encoded}`, { timeout, signal, retries: 0 });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  const data = bdecode(new Uint8Array(await response.arrayBuffer()));
  if (data["failure reason"]) throw new Error(String(data["failure reason"]));
  const entry = data.files?.[String.fromCharCode(...bytes)];
  return { seeders: entry?.complete || 0, leechers: entry?.incomplete || 0, completed: entry?.downloaded || 0 };
}
var view = (bytes) => new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
var randomID = () => Math.random() * 4294967295 >>> 0;
async function udpScrape(udp, announce, infoHash, { timeout = 5e3 } = {}) {
  const url = new URL(announce);
  const port = Number(url.port);
  if (!port) throw new Error("UDP tracker without a port");
  const connect = new Uint8Array(16);
  const connectID = randomID();
  view(connect).setUint32(0, 1047);
  view(connect).setUint32(4, 655366528);
  view(connect).setUint32(8, 0);
  view(connect).setUint32(12, connectID);
  const connected = await udp.request(url.hostname, port, connect, timeout);
  if (connected.length < 16 || view(connected).getUint32(0) !== 0 || view(connected).getUint32(4) !== connectID) {
    throw new Error("bad connect reply");
  }
  const scrape2 = new Uint8Array(36);
  const scrapeID = randomID();
  scrape2.set(connected.subarray(8, 16), 0);
  view(scrape2).setUint32(8, 2);
  view(scrape2).setUint32(12, scrapeID);
  scrape2.set(hexToBytes(infoHash), 16);
  const reply = await udp.request(url.hostname, port, scrape2, timeout);
  if (reply.length >= 8 && view(reply).getUint32(0) === 3) throw new Error(new TextDecoder().decode(reply.subarray(8)) || "tracker error");
  if (reply.length < 20 || view(reply).getUint32(0) !== 2 || view(reply).getUint32(4) !== scrapeID) throw new Error("bad scrape reply");
  return { seeders: view(reply).getUint32(8), completed: view(reply).getUint32(12), leechers: view(reply).getUint32(16) };
}
var ENOUGH_ANSWERS = 3;
function scrape({ fetch, udp }, infoHash, trackers, { timeout = 5e3, signal, max = 6 } = {}) {
  const usable = [...new Set(trackers)].filter((tracker) => {
    if (/^https?:/i.test(tracker)) return true;
    return !!udp && /^udp:/i.test(tracker);
  }).slice(0, max);
  if (!usable.length) return Promise.resolve({ answered: 0, asked: 0, reason: "no tracker this host can reach" });
  return new Promise((resolve) => {
    const answers = [];
    let reason = null;
    let left = usable.length;
    let settled = false;
    const summary = () => ({
      answered: answers.length,
      asked: usable.length,
      seeders: Math.max(...answers.map((a) => a.seeders)),
      leechers: Math.max(...answers.map((a) => a.leechers)),
      completed: Math.max(...answers.map((a) => a.completed))
    });
    const finish = () => {
      if (settled) return;
      settled = true;
      resolve(answers.length ? summary() : { answered: 0, asked: usable.length, reason });
    };
    for (const tracker of usable) {
      const ask = /^udp:/i.test(tracker) ? udpScrape(udp, tracker, infoHash, { timeout }) : httpScrape(fetch, tracker, infoHash, { timeout, signal });
      ask.then((answer) => {
        answers.push(answer);
        if (answer.seeders > 0 || answers.length >= ENOUGH_ANSWERS) finish();
      }, (error) => {
        reason = reason || error?.message;
      }).finally(() => {
        if (--left === 0) finish();
      });
    }
  });
}

// src/sdk/check.js
var LIFETIME = { ok: 10 * 6e4, dead: 3 * 6e4, unknown: 6e4 };
var RANGE = "bytes=0-1023";
var EMBED_BYTES = 32 * 1024;
var SLOW_LIMIT = 2;
var SLOW_WINDOW = 6e4;
function megaFileId(url) {
  const match = /^https?:\/\/(?:www\.)?mega\.(?:nz|co\.nz|io)\/(?:(?:embed|file)\/|#!)([\w-]{8})(?=[#!]|$)/i.exec(String(url || ""));
  return match ? match[1] : null;
}
function checkKey(stream) {
  if (stream.type === "torrent") {
    const hash = normalizeInfoHash(stream.infoHash) || parseMagnet(stream.magnet)?.infoHash;
    return hash ? `bt:${hash}` : null;
  }
  if (!stream.url) return null;
  const headers = stream.headers ? JSON.stringify(stream.headers) : "";
  return `${stream.type}:${stream.url}${headers}`;
}
function createChecker({
  fetch,
  udp = null,
  cache = new TTLCache(4e3),
  concurrency = 16,
  perHost = 4,
  timeout = 7e3,
  trackers: extraTrackers = DEFAULT_TRACKERS,
  // a segment slower than this to start would play badly anyway (it's "unknown", never dead)
  segmentTimeout = Math.min(timeout, 3e3)
} = {}) {
  const all = new Limiter(concurrency);
  const hosts = /* @__PURE__ */ new Map();
  const slow = /* @__PURE__ */ new Map();
  const isSlow = (host, limit = SLOW_LIMIT) => {
    const times = (slow.get(host) || []).filter((time) => Date.now() - time < SLOW_WINDOW);
    if (times.length) slow.set(host, times);
    else slow.delete(host);
    return times.length >= limit;
  };
  const wasSlow = (host) => slow.set(host, [...slow.get(host) || [], Date.now()].slice(-SLOW_LIMIT));
  const hostLimiter = (url) => {
    const host = hostOf(url) || "trackers";
    if (!hosts.has(host)) hosts.set(host, new Limiter(perHost));
    return hosts.get(host);
  };
  const done = (started, status, type, reason, info = {}) => ({
    status,
    type,
    reason: reason || void 0,
    info,
    latencyMs: Date.now() - started,
    checkedAt: Date.now()
  });
  async function get(url, headers, signal, extra = {}, wait = timeout) {
    return request(fetch, url, { headers: { ...headers, ...extra }, timeout: wait, signal, retries: 0 });
  }
  async function probe(url, headers, signal, wait = timeout) {
    const response = await get(url, headers, signal, { Range: RANGE }, wait);
    const type = contentType(response);
    const size = totalSize(response);
    await cancel(response);
    return { ok: response.status === 200 || response.status === 206, status: response.status, type, size };
  }
  async function hls(stream, signal, started) {
    const headers = stream.headers || {};
    const host = hostOf(stream.url);
    let response = await get(stream.url, headers, signal);
    if (!response.ok) {
      await cancel(response);
      return done(started, "dead", "hls", `HTTP ${response.status}`);
    }
    const type = contentType(response);
    if (/^(video|audio)\//.test(type) && !type.includes("mpegurl")) {
      await cancel(response);
      return file({ ...stream, type: "file" }, signal, started);
    }
    let text = await readCapped(response);
    if (isMPD(text)) return dashBody(text, started);
    if (!isPlaylist(text)) return done(started, "dead", "hls", isHTML(text, type) ? "a web page instead of a playlist" : "not a playlist");
    let playlist = parsePlaylist(text, response.url || stream.url);
    const info = { variants: playlist.variants.length || void 0 };
    if (playlist.isMaster) {
      info.height = Math.max(0, ...playlist.variants.map((v) => v.height || 0)) || void 0;
      let media = null;
      let reason = "no variant answered";
      for (const variant of playlist.variants.slice(0, 2)) {
        response = await get(variant.url, headers, signal);
        if (!response.ok) {
          await cancel(response);
          reason = `variant HTTP ${response.status}`;
          continue;
        }
        text = await readCapped(response);
        if (!isPlaylist(text)) {
          reason = "variant is not a playlist";
          continue;
        }
        media = parsePlaylist(text, response.url || variant.url);
        break;
      }
      if (!media) return done(started, "dead", "hls", reason, info);
      playlist = { ...media, drm: media.drm || playlist.drm };
    }
    info.live = playlist.live;
    info.quality = qualityOf(info.height);
    if (playlist.drm) return done(started, "dead", "hls", "DRM-protected", info);
    if (!playlist.segments.length) return done(started, "dead", "hls", "empty playlist", info);
    const segment = playlist.live ? playlist.segments[playlist.segments.length - 1] : playlist.segments[0];
    try {
      const result = await probe(segment, headers, signal, segmentTimeout);
      if (!result.ok) return done(started, "dead", "hls", `segment HTTP ${result.status}`, info);
      if (result.type.includes("text/html")) return done(started, "dead", "hls", "segment is a web page", info);
    } catch (error) {
      if (signal?.aborted) throw error;
      if (!isTimeout(error)) return done(started, "unknown", "hls", `segment: ${error.message}`, info);
      if (host) wasSlow(host);
      return done(started, "unknown", "hls", "segment too slow", info);
    }
    return done(started, "ok", "hls", null, info);
  }
  function dashBody(text, started) {
    if (!isMPD(text)) return done(started, "dead", "dash", "not a DASH manifest");
    const heights = [...text.matchAll(/\bheight="(\d+)"/g)].map((m) => Number(m[1]));
    const info = {
      live: /type="dynamic"/.test(text),
      height: heights.length ? Math.max(...heights) : void 0
    };
    info.quality = qualityOf(info.height);
    if (/<ContentProtection[^>]*(edef8ba9|9a04f079|94ce86fb)/i.test(text)) return done(started, "dead", "dash", "DRM-protected", info);
    return done(started, "ok", "dash", null, info);
  }
  async function dash(stream, signal, started) {
    const response = await get(stream.url, stream.headers, signal);
    if (!response.ok) {
      await cancel(response);
      return done(started, "dead", "dash", `HTTP ${response.status}`);
    }
    const text = await readCapped(response);
    if (isPlaylist(text)) return hls({ ...stream, type: "hls" }, signal, started);
    return dashBody(text, started);
  }
  async function file(stream, signal, started) {
    let result;
    try {
      result = await probe(stream.url, stream.headers, signal);
    } catch (error) {
      if (!signal?.aborted && isTimeout(error) && hostOf(stream.url)) wasSlow(hostOf(stream.url));
      throw error;
    }
    if (!result.ok) return done(started, "dead", "file", `HTTP ${result.status}`);
    if (result.type.includes("mpegurl")) return hls({ ...stream, type: "hls" }, signal, started);
    if (result.type.includes("dash+xml")) return dash({ ...stream, type: "dash" }, signal, started);
    if (result.type.includes("text/html")) return done(started, "dead", "file", "a web page instead of a file");
    return done(started, "ok", "file", null, { size: result.size || void 0, contentType: result.type || void 0 });
  }
  async function youtube(stream, signal, started) {
    const id = stream.ytId || youtubeID(stream.url);
    if (!id) return done(started, "unknown", "youtube", "no video id (channel live page)");
    const response = await get(`https://www.youtube.com/oembed?format=json&url=${encodeURIComponent(`https://www.youtube.com/watch?v=${id}`)}`, {}, signal);
    await cancel(response);
    if (response.ok) return done(started, "ok", "youtube");
    if (response.status === 401 || response.status === 403) return done(started, "dead", "youtube", "embedding disabled");
    if (response.status === 400 || response.status === 404) return done(started, "dead", "youtube", "video unavailable");
    return done(started, "unknown", "youtube", `oEmbed HTTP ${response.status}`);
  }
  async function mega(id, signal, started) {
    const response = await request(fetch, "https://g.api.mega.co.nz/cs", {
      method: "POST",
      body: JSON.stringify([{ a: "g", p: id }]),
      headers: { "Content-Type": "application/json" },
      timeout,
      signal,
      retries: 0
    });
    if (!response.ok) {
      await cancel(response);
      return done(started, "unknown", "embed", `MEGA HTTP ${response.status}`, { needsBrowser: true });
    }
    const answer = await response.json().catch(() => null);
    const value = Array.isArray(answer) ? answer[0] : answer;
    if (value && typeof value === "object" && value.s > 0) return done(started, "ok", "embed", null, { needsBrowser: true, size: value.s });
    if (value === -9 || value === -11 || value === -16) return done(started, "dead", "embed", value === -16 ? "MEGA account blocked" : "file removed from MEGA");
    return done(started, "unknown", "embed", `MEGA answered ${JSON.stringify(value)}`, { needsBrowser: true });
  }
  async function embed(stream, signal, started) {
    const megaId = megaFileId(stream.url);
    if (megaId) return mega(megaId, signal, started);
    const response = await get(stream.url, stream.headers, signal);
    if (!response.ok) {
      await cancel(response);
      if ([401, 403, 429, 503].includes(response.status)) return done(started, "unknown", "embed", `HTTP ${response.status} (refuses non-browser checks)`, { needsBrowser: true });
      return done(started, "dead", "embed", `HTTP ${response.status}`);
    }
    const text = await readCapped(response, EMBED_BYTES);
    const title = (/<title[^>]*>([\s\S]*?)<\/title>/i.exec(text) || [])[1] || "";
    if (/not found|404|removed|deleted|no longer available|unavailable|does not exist|blocked/i.test(title)) {
      return done(started, "dead", "embed", `page says \u201C${title.trim().slice(0, 60)}\u201D`);
    }
    return done(started, "ok", "embed", null, { needsBrowser: true });
  }
  async function torrent(stream, signal, started) {
    const magnet = parseMagnet(stream.magnet);
    const hash = normalizeInfoHash(stream.infoHash) || magnet?.infoHash;
    if (!hash) return done(started, "dead", "torrent", "no valid info hash");
    const own = [...stream.trackers || [], ...magnet?.trackers || []];
    const trackers = [.../* @__PURE__ */ new Set([...extraTrackers, ...own])];
    const swarm = await scrape({ fetch, udp }, hash, trackers, { timeout: Math.min(timeout, 4e3), signal, max: 8 });
    if (!swarm.answered) return done(started, "unknown", "torrent", `no tracker answered${swarm.reason ? ` (${swarm.reason})` : ""}`);
    const info = { seeders: swarm.seeders, leechers: swarm.leechers, trackers: swarm.answered };
    if (swarm.seeders === 0) return done(started, "dead", "torrent", "no seeders", info);
    return done(started, "ok", "torrent", null, info);
  }
  const handlers = { hls, dash, file, youtube, embed, torrent };
  async function run(stream, signal) {
    const started = Date.now();
    const handler = handlers[stream.type];
    if (!handler) return done(started, "unknown", stream.type, `can\u2019t check \u201C${stream.type}\u201D`);
    const limiter = stream.type === "torrent" ? null : hostLimiter(stream.type === "youtube" ? "https://www.youtube.com" : stream.url);
    const host = stream.type === "torrent" || stream.type === "youtube" ? null : hostOf(stream.url);
    const queued = !!limiter && limiter.active >= limiter.size;
    const task = () => host && isSlow(host, queued ? 1 : SLOW_LIMIT) ? done(started, "unknown", stream.type, "server too slow lately") : handler(stream, signal, started);
    try {
      return await all.run(() => limiter ? limiter.run(task, signal) : task(), signal);
    } catch (error) {
      if (signal?.aborted) throw error;
      if (isTimeout(error)) return done(started, "unknown", stream.type, "timed out");
      return done(started, "dead", stream.type, error?.cause?.code || error?.message || String(error));
    }
  }
  return function check(stream, { signal, fresh = false } = {}) {
    const key = checkKey(stream);
    if (!key) return Promise.resolve(done(Date.now(), "dead", stream.type, "no address"));
    if (fresh) cache.set(key, void 0, 0);
    return cache.value(key, (result) => LIFETIME[result.status], () => run(stream, signal));
  };
}
function youtubeID(url) {
  const match = /(?:youtu\.be\/|[?&]v=|\/(?:embed|live|shorts|v)\/)([A-Za-z0-9_-]{11})(?![A-Za-z0-9_-])/.exec(String(url || ""));
  return match ? match[1] : null;
}

// src/sdk/streams.js
var STREAM_TYPES = ["hls", "dash", "file", "torrent", "youtube", "embed"];
function normalizeStream(raw) {
  if (!raw || typeof raw !== "object") return null;
  const stream = { ...raw };
  if (!stream.type && stream.magnet) stream.type = "torrent";
  if (!STREAM_TYPES.includes(stream.type)) return null;
  if (stream.type === "torrent") {
    const magnet = parseMagnet(stream.magnet);
    const infoHash = normalizeInfoHash(stream.infoHash) || magnet?.infoHash;
    if (!infoHash) return null;
    const trackers = [.../* @__PURE__ */ new Set([...stream.trackers || [], ...magnet?.trackers || []])];
    stream.infoHash = infoHash;
    stream.trackers = trackers;
    stream.magnet = stream.magnet || buildMagnet({ infoHash, name: stream.fileName || stream.title, trackers: trackers.length ? trackers : DEFAULT_TRACKERS });
    delete stream.url;
  } else {
    try {
      const url = new URL(stream.url);
      if (!/^https?:$/.test(url.protocol)) return null;
      stream.url = url.href;
    } catch {
      return null;
    }
    if (stream.type === "youtube") {
      stream.ytId = stream.ytId || youtubeID(stream.url) || void 0;
    }
  }
  stream.title = stream.title || stream.type.toUpperCase();
  return stream;
}
var identity = (stream) => stream.type === "torrent" ? `bt:${stream.infoHash}:${stream.fileIndex ?? ""}` : stream.type === "youtube" && stream.ytId ? `yt:${stream.ytId}` : `url:${stream.url}`;
function dedupe(streams) {
  const seen = /* @__PURE__ */ new Set();
  return streams.filter((stream) => {
    const key = identity(stream);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}
var STATUS_ORDER = { ok: 0, unknown: 1, dead: 2 };
var TYPE_ORDER = { hls: 0, file: 0, dash: 1, torrent: 2, youtube: 3, embed: 4 };
function rank(streams) {
  const key = (stream) => [
    STATUS_ORDER[stream.check?.status ?? "unknown"],
    stream.geoBlocked && stream.check?.status !== "ok" ? 1 : 0,
    TYPE_ORDER[stream.type] ?? 5,
    -heightOf(stream.quality),
    -(stream.seeders || 0),
    stream.check?.latencyMs ?? 1e9
  ];
  return streams.map((stream, index) => ({ stream, key: [...key(stream), index] })).sort((a, b) => {
    for (let i = 0; i < a.key.length; i++) if (a.key[i] !== b.key[i]) return a.key[i] - b.key[i];
    return 0;
  }).map((entry) => entry.stream);
}
function withCheck(stream, result) {
  const next = { ...stream, check: result };
  if (result.type && result.type !== stream.type && STREAM_TYPES.includes(result.type)) next.type = result.type;
  const info = result.info || {};
  if (!next.quality && info.quality) next.quality = info.quality;
  if (!next.size && info.size) next.size = info.size;
  if (info.seeders !== void 0) next.seeders = info.seeders;
  if (info.leechers !== void 0) next.leechers = info.leechers;
  if (info.live !== void 0 && next.live === void 0) next.live = info.live;
  return next;
}

// src/engine.js
var PROTOCOL = 1;
var KINDS = ["live", "movie", "series"];
function validateSource(source) {
  const problems = [];
  if (!source || typeof source !== "object") return ["not an object"];
  if (source.protocol !== PROTOCOL) problems.push(`protocol must be ${PROTOCOL}`);
  if (!/^[a-z0-9][a-z0-9-]*$/.test(source.id || "")) problems.push("id must be lowercase letters, digits and dashes");
  if (!source.name) problems.push("name is missing");
  if (!/^\d+\.\d+\.\d+$/.test(source.version || "")) problems.push("version must look like 1.0.0");
  if (!Array.isArray(source.kinds) || !source.kinds.length || source.kinds.some((kind) => !KINDS.includes(kind))) problems.push(`kinds must be some of ${KINDS.join(", ")}`);
  for (const name of ["catalog", "search", "meta", "streams"]) if (typeof source[name] !== "function") problems.push(`${name}() is missing`);
  for (const catalog of source.catalogs || []) if (!catalog.id || !catalog.name || !KINDS.includes(catalog.kind)) problems.push(`catalog ${catalog.id} needs id, name and kind`);
  if (source.requires !== void 0 && (!Array.isArray(source.requires) || source.requires.some((need) => !CAPABILITIES.includes(need)))) {
    problems.push(`requires may only list ${CAPABILITIES.join(", ")}`);
  }
  return problems;
}
var CAPABILITIES = ["browser"];
var page = (result) => ({ items: Array.isArray(result?.items) ? result.items.filter((item) => item && item.id && item.title) : [], next: result?.next ?? null });
function createEngine({ fetch = globalThis.fetch?.bind(globalThis), udp = null, log = () => {
}, settings = {}, checker, capabilities = [], store = null } = {}) {
  if (!fetch) throw new Error("createEngine needs a fetch function");
  const runnable = (owner) => (owner.requires || []).every((need) => capabilities.includes(need));
  const sources = /* @__PURE__ */ new Map();
  const cache = new TTLCache(2e3, { store });
  const shared = cache.scoped("shared");
  const check = checker || createChecker({ fetch, udp });
  const context = (source2, signal, hint) => ({
    fetch,
    signal,
    // per version: a new version's cached values may look different
    cache: cache.scoped(`${source2.id}@${source2.version}`),
    // for data every source reads the same way (Cinemeta's records): fetched once for all
    shared,
    // what the host already knows about the title asked for ({ name, year, genres }), if anything
    hint: hint && typeof hint === "object" ? hint : void 0,
    // the source's defaults ({ key: { value, label, type } }), then what the user set
    settings: {
      ...Object.fromEntries(Object.entries(source2.settings || {}).map(([key, definition]) => [key, definition?.value])),
      ...settings[source2.id] || {}
    },
    log: (...parts) => log(`[${source2.id}]`, ...parts)
  });
  function source(id) {
    const found = sources.get(id);
    if (!found) throw new Error(`no source \u201C${id}\u201D`);
    return found;
  }
  async function* checkAll(streams, { deadlineMs = 12e3, want = Infinity, signal, fresh = false } = {}) {
    const stop = new AbortController();
    const limit = anySignal([stop.signal, signal, AbortSignal.timeout(deadlineMs)]);
    const finished = [];
    let wake = null;
    const pending = new Set(streams.map((stream, index) => {
      check(stream, { signal: limit, fresh }).then((result) => ({ index, result }), (error) => ({ index, error })).then((outcome) => {
        finished.push(outcome);
        if (wake) {
          wake();
          wake = null;
        }
      });
      return index;
    }));
    let working = 0;
    try {
      while (pending.size && working < want) {
        if (!finished.length) await new Promise((resolve) => {
          wake = resolve;
        });
        const { index, result, error } = finished.shift();
        pending.delete(index);
        if (signal?.aborted) throw signal.reason;
        const outcome = result || { status: "unknown", type: streams[index].type, reason: limit.aborted ? "check stopped at the deadline" : error?.message, checkedAt: Date.now(), info: {} };
        if (outcome.status === "ok") working++;
        yield withCheck(streams[index], outcome);
      }
    } finally {
      stop.abort();
    }
    for (const index of pending.keys()) {
      yield withCheck(streams[index], { status: "unknown", type: streams[index].type, reason: "not checked", checkedAt: Date.now(), info: {} });
    }
  }
  async function candidates(sourceId, id, signal, hint) {
    const owner = source(sourceId);
    const raw = await owner.streams(context(owner, signal, hint), id);
    return dedupe((Array.isArray(raw) ? raw : []).map(normalizeStream).filter(Boolean)).map((stream) => ({ ...stream, source: sourceId }));
  }
  return {
    PROTOCOL,
    add(module) {
      const definition = module?.default || module;
      const problems = validateSource(definition);
      if (problems.length) throw new Error(`source ${definition?.id || "?"}: ${problems.join("; ")}`);
      sources.set(definition.id, definition);
      return definition;
    },
    remove: (id) => sources.delete(id),
    get sources() {
      return [...sources.values()];
    },
    source,
    async catalog(sourceId, { catalog, cursor = null, filters = {} } = {}, { signal } = {}) {
      const owner = source(sourceId);
      return page(await owner.catalog(context(owner, signal), { catalog: catalog || owner.catalogs?.[0]?.id, cursor, filters }));
    },
    async search(sourceId, query, { cursor = null, kind } = {}, { signal } = {}) {
      const owner = source(sourceId);
      return page(await owner.search(context(owner, signal), { query: String(query || "").trim(), cursor, kind }));
    },
    /** Every source searched at once; a slow or broken source doesn't hold up the rest. */
    async searchAll(query, { kind, deadlineMs = 15e3, signal } = {}) {
      const limit = anySignal([signal, AbortSignal.timeout(deadlineMs)]);
      const owners = this.runnableSources.filter((owner) => !kind || owner.kinds.includes(kind));
      const results = await Promise.allSettled(owners.map((owner) => this.search(owner.id, query, { kind }, { signal: limit })));
      return owners.map((owner, index) => ({
        source: owner.id,
        items: results[index].status === "fulfilled" ? results[index].value.items : [],
        error: results[index].status === "rejected" ? String(results[index].reason?.message || results[index].reason) : void 0
      }));
    },
    async meta(sourceId, id, { signal } = {}) {
      const owner = source(sourceId);
      return owner.meta(context(owner, signal), id);
    },
    /** Streams as each check finishes (fastest working first): for a player that starts at once. */
    async *streamsLive(sourceId, id, { check: shouldCheck = true, hint, ...options } = {}) {
      const streams = await candidates(sourceId, id, options.signal, hint);
      if (!shouldCheck) {
        yield* rank(streams);
        return;
      }
      yield* checkAll(streams, options);
    },
    /** All streams, checked and ranked. Dead ones are left out unless `includeDead`. */
    async streams(sourceId, id, { includeDead = false, ...options } = {}) {
      const all = [];
      for await (const stream of this.streamsLive(sourceId, id, options)) all.push(stream);
      const ranked = rank(all);
      return includeDead ? ranked : ranked.filter((stream) => stream.check?.status !== "dead");
    },
    /** One title from several sources at once (`[{ source, id }]`): a source that fails is skipped,
     *  a player two sources share is checked once. */
    async streamsFrom(requests, { includeDead = false, hint, ...options } = {}) {
      const lists = await Promise.allSettled(requests.map(({ source: sourceId, id }) => candidates(sourceId, id, options.signal, hint)));
      const streams = dedupe(lists.flatMap((result) => result.status === "fulfilled" ? result.value : []));
      const all = [];
      for await (const stream of checkAll(streams, options)) all.push(stream);
      const ranked = rank(all);
      return includeDead ? ranked : ranked.filter((stream) => stream.check?.status !== "dead");
    },
    /** Sources this host can run: those needing a browser only where the host has one. Others
     *  can still be called by id; they report what they miss. */
    get runnableSources() {
      return this.sources.filter(runnable);
    },
    /** Runnable sources that take `movie:tt…` / `series:tt…:s:e` ids for any IMDb title. */
    get imdbSources() {
      return this.runnableSources.filter((owner) => owner.imdbIds);
    },
    /** Checks streams that came from anywhere (a pasted link, another app). */
    async checkStreams(streams, options = {}) {
      const all = [];
      for await (const stream of checkAll(dedupe(streams.map(normalizeStream).filter(Boolean)), options)) all.push(stream);
      return rank(all);
    }
  };
}
export {
  DEFAULT_TRACKERS,
  PROTOCOL,
  buildMagnet,
  checkKey,
  createChecker,
  createEngine,
  dedupe,
  normalizeInfoHash,
  normalizeStream,
  parseMagnet,
  parsePlaylist,
  rank,
  scrape,
  validateSource,
  youtubeID
};
