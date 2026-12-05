/* ===================== 统一节拍器（v1.29.0） =====================
   以前全文件散着 20 个 setInterval：1 秒的 6 个，还有 250/400/500/700/900ms 各一个，
   切到后台也各按各的节奏唤醒 WebView —— 挂着一起听比听歌本身还费电。
   现在只留一个主循环按需派发，后台统一放缓 4 倍；
   真正需要后台继续跑的（MQTT 心跳/看门狗、WebRTC 心跳、锁屏进度、桌面歌词、
   悬浮窗、淡入淡出、等文件、播完检测）继续用原生定时器 setIntervalNative()，节奏不变。 */
const SCHED = { tasks: new Map(), seq: 1000000000, timer: null };
const _nativeSI = window.setInterval.bind(window);
const _nativeCI = window.clearInterval.bind(window);
function setIntervalNative(fn, ms) { return _nativeSI(fn, ms); }
window.setInterval = function (fn, ms) {
  if (typeof fn !== "function") return _nativeSI(fn, ms);
  const every = Math.max(20, Number(ms) || 0);
  const id = ++SCHED.seq;
  SCHED.tasks.set(id, { fn: fn, ms: every, next: performance.now() + every });
  if (!SCHED.timer) SCHED.timer = setTimeout(schedTick, every);
  return id;
};
window.clearInterval = function (id) {
  if (SCHED.tasks.delete(id)) return;
  return _nativeCI(id);
};
function schedTick() {
  SCHED.timer = null;
  const now = performance.now();
  const hidden = document.hidden;
  const slow = hidden ? 4 : 1;
  let nearest = 0;
  SCHED.tasks.forEach(function (t) {
    if (now < t.next) {
      const left = t.next - now;
      if (!nearest || left < nearest) nearest = left;
      return;
    }
    /* 先排下一拍再执行：任务里就算改了定时器表也不会乱 */
    t.next = now + t.ms * slow;
    try { t.fn(); } catch (e) { try { if (window.DIAG) DIAG.push("定时器", String((e && e.message) || e)); } catch (e2) {} }
    const left2 = Math.max(0, t.next - now);
    if (!nearest || left2 < nearest) nearest = left2;
  });
  if (!SCHED.tasks.size) return;
  const gap = hidden ? Math.min(1000, Math.max(400, nearest)) : Math.min(200, Math.max(50, nearest));
  SCHED.timer = setTimeout(schedTick, gap);
}
/* 回到前台：把积压的到期时间推到现在之后，别让一堆任务同时补跑 */
document.addEventListener("visibilitychange", function () {
  const now = performance.now();
  SCHED.tasks.forEach(function (t) { t.next = now + t.ms; });
});

"use strict";

/* ===================== 基础工具 ===================== */
const $ = (s) => document.querySelector(s);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const clamp = (v, a, b) => Math.max(a, Math.min(b, v));

function fmtTime(t) {
  if (!isFinite(t) || t < 0) t = 0;
  const m = Math.floor(t / 60);
  const s = Math.floor(t % 60);
  return m + ":" + String(s).padStart(2, "0");
}

function randCode() {
  const A = "23456789ABCDEFGHJKLMNPQRSTUVWXYZ";
  let out = "";
  const buf = new Uint32Array(6);
  crypto.getRandomValues(buf);
  for (let i = 0; i < 6; i++) out += A[buf[i] % A.length];
  return out;
}

function newId() {
  return "t" + Math.random().toString(36).slice(2, 9);
}

const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, (c) =>
  ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);

/* 按扩展名兜底猜一个音频类型（传过来的 Blob 需要正确的 MIME 才能解码） */
function guessMime(name, fallbackType) {
  const n = String(name || "").toLowerCase();
  const m = {
    mp3: "audio/mpeg", m4a: "audio/mp4", mp4: "audio/mp4", aac: "audio/aac",
    flac: "audio/flac", wav: "audio/wav", ogg: "audio/ogg", oga: "audio/ogg",
    opus: "audio/ogg", webm: "audio/webm", amr: "audio/amr", wma: "audio/x-ms-wma",
    ape: "audio/x-ape", mka: "audio/x-matroska",
  };
  for (const k in m) {
    if (n.endsWith("." + k)) return m[k];
  }
  return fallbackType || "audio/mpeg";
}

/* ===================== 极简 MQTT 客户端（WebSocket 版） =====================
   只做「连接 / 订阅 / 发布 / 心跳」，用公共免费中转，不需要自建服务器。 */
class MqttWS {
  constructor(brokers, clientId, onMessage) {
    this.brokers = brokers;
    this.clientId = clientId;
    this.onMessage = onMessage;
    this.idx = 0;
    this.connected = false;
    this.pid = 0;
    this.queue = [];
    this.topic = null;
    this.onLost = null;
    this.onOnline = null;
    this._keep = null;
    this._retryTimer = null;
    this._connecting = null;
    this.lastRx = 0;        // 最后一次收到任何字节（含 PINGRESP）的时间：用来识别「假在线」
    this._wd = null;        // 假死看门狗
    this._pid1 = 0;         // QoS1 的消息编号
    /* 退出房间 / 换房间时这条连接就「判死」了。
       以前只关 ws 并把 onLost 置空，但 onclose 里仍然会 _scheduleRetry()，
       于是退房后旧连接每隔几秒自己连回来、还订阅着旧房间；
       又因为 ClientId 和下一个房间一样，两边互相顶号 —— 表现就是
       「已经退出了还在一直重连，新房间也建不起来」。 */
    this._closed = false;
  }

  /* 彻底废弃：清定时器、摘掉所有回调、关 socket，之后任何路径都不会再重连 */
  dispose() {
    if (this._closed) return;
    this._closed = true;
    clearTimeout(this._retryTimer);
    this._retryTimer = null;
    clearInterval(this._keep);
    this._keep = null;
    clearInterval(this._wd);
    this._wd = null;
    this.connected = false;
    this.queue = [];
    this.onLost = null;
    this.onOnline = null;
    this.onMessage = null;
    const ws = this.ws;
    this.ws = null;
    if (ws) {
      try { ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null; } catch (e) {}
      try { ws.close(); } catch (e) {}
    }
  }

  static encRL(n) {
    const out = [];
    do {
      let d = n % 128;
      n = Math.floor(n / 128);
      if (n > 0) d |= 0x80;
      out.push(d);
    } while (n > 0);
    return out;
  }

  static mk(type, flags, body) {
    return new Uint8Array([(type << 4) | flags, ...MqttWS.encRL(body.length), ...body]);
  }

  connect() {
    /* 已经废弃的连接（退出房间后）绝不能再自己连回来 */
    if (this._closed) return Promise.reject(new Error("连接已关闭"));
    /* 防止自动重连和手动重连同时开跑，出现两条同一个 ClientId 的连接互相踢 */
    clearTimeout(this._retryTimer);
    this._retryTimer = null;
    if (this.connected) return Promise.resolve();
    if (this._connecting) return this._connecting;
    /* 两个中转站同时连，谁先握手成功就用谁；以前是一个一个等，最坏要干等 40 秒 */
    const p = new Promise((resolve, reject) => {
      const socks = [];
      const t0 = Date.now();
      let done = false;

      const finish = (ws) => {
        if (done) return;
        done = true;
        clearTimeout(deadline);
        if (this._closed) {                // 握手期间被退房了：直接丢，别留下活连接
          try { ws.close(); } catch (e) {}
          reject(new Error("连接已关闭"));
          return;
        }
        this.ws = ws;
        this.connected = true;
        this._retryN = 0;
        this.lastRx = Date.now();
        /* 记一下这个站这次握手用了多久，下次进来按耗时排序 */
        const used = ws.__url || this.brokers[0];
        try { brokerNote(used, Date.now() - t0); } catch (e) {}
        if (window.DIAG) DIAG.push("中转", String(used || "").replace(/^wss?:\/\//, "") + " 已连接");
        socks.forEach((s) => { if (s !== ws) { try { s.close(); } catch (e) {} } });
        this._afterConnect();
        resolve();
      };

      /* 总时限要盖住「公共站故意晚一点才开始握手」那条路径：
         现在公共站延后 1.2 秒起步、单站自己还有 20 秒超时，
         24 秒的总线会把这条还差一口气的连接直接判死（表现是异地永远慢半拍）。 */
      const deadline = setTimeout(() => {
        if (done) return;
        done = true;
        socks.forEach((s) => { try { s.close(); } catch (e) {} });
        reject(new Error("连不上中转服务器"));
      }, 32000);

      this.brokers.forEach((url) => {
        let ws;
        try {
          ws = new WebSocket(url, "mqtt");
          ws.__url = url;            // 记住这条连接对应哪个站，后面记耗时/写日志才不会张冠李戴
        } catch (e) {
          return;
        }
        socks.push(ws);
        ws.binaryType = "arraybuffer";
        let settled = false;

        const timer = setTimeout(() => {
          if (settled) return;
          settled = true;
          try { ws.close(); } catch (e) {}
        }, 20000);

        ws.onopen = () => {
          // CONNECT：MQTT 3.1.1 + 清除会话 + keepalive 60
          // ClientId 前必须带 2 字节长度，否则服务器直接断开
          const cid = new TextEncoder().encode(this.clientId);
          ws.send(MqttWS.mk(1, 0, [0, 4, 77, 81, 84, 84, 4, 0x02, 0, 60, 0, cid.length, ...cid]));
        };

        ws.onmessage = (ev) => {
          this.lastRx = Date.now();
          this._scan(new Uint8Array(ev.data), (type) => {
            if (type !== 2 || settled) return;
            settled = true;
            clearTimeout(timer);
            finish(ws);
          });
        };

        ws.onerror = () => {};

        ws.onclose = () => {
          clearTimeout(timer);
          if (this._closed) return;         // 主动废弃的连接：不许再排重连
          if (!done) return;                 // 还在等其他备选连上
          if (this.ws !== ws) return;        // 备选连接被主动关掉
          const wasConnected = this.connected;
          this.connected = false;
          clearInterval(this._keep);
          clearInterval(this._wd);
          if (wasConnected) {
            if (window.DIAG) DIAG.push("中转", String(ws.__url || this.brokers[0] || "").replace(/^wss?:\/\//, "") + " 断开");
            if (this.onLost) this.onLost();
            this._scheduleRetry();
          }
        };
      });
    });
    this._connecting = p;
    p.then(() => { this._connecting = null; }, () => { this._connecting = null; });
    return p;
  }

  _scan(u8, ackCb) {
    let i = 0;
    while (i < u8.length) {
      const type = u8[i] >> 4;
      let len = 0;
      let mul = 1;
      let j = i + 1;
      while (true) {
        const d = u8[j++];
        len += (d & 127) * mul;
        if (!(d & 128)) break;
        mul *= 128;
        if (j > u8.length) return;
      }
      const body = u8.slice(j, j + len);
      if (ackCb) ackCb(type);
      if (type === 3) {
        const tl = (body[0] << 8) | body[1];
        const topic = new TextDecoder().decode(body.slice(2, 2 + tl));
        if (this._closed || !this.onMessage) return;   // 已废弃的连接收到迟到消息：直接丢
        this.onMessage(topic, body.slice(2 + tl));
      }
      i = j + len;
    }
  }

  _decode(payload) {
    try { return JSON.parse(new TextDecoder().decode(payload)); } catch (e) { return null; }
  }

  _afterConnect() {
    if (this._closed) return;
    this._doSubscribe();
    const pending = this.queue;
    this.queue = [];
    pending.forEach(([t, p, q]) => this.publish(t, p, q));
    this.lastRx = Date.now();
    clearInterval(this._keep);
    this._keep = setIntervalNative(() => {
      if (this.connected) {
        try { this.ws.send(MqttWS.mk(12, 0, [])); } catch (e) {}
      }
    }, 20000);
    /* 假死看门狗：换 WiFi/4G 后旧连接常常「看着是开的、其实早断了」，
       浏览器不会马上报 close。以前 PING 30 秒一次、判死 55 秒，
       切网之后要干等将近一分钟才开始重连；现在 20 秒一次 PING、
       30 秒没有任何字节（房间里有 6 秒一次的 ping，正常时每 6 秒就有一包）
       就主动掐掉重连。原来的 38 秒对「公共站偶尔限流」是够宽的，
       但异地时它意味着断网后要傻等半分钟，体感就是「一断就很久回不来」。 */
    clearInterval(this._wd);
    this._wd = setIntervalNative(() => {
      if (!this.connected) return;
      if (Date.now() - (this.lastRx || 0) > 30000) {
        try { this.ws.close(); } catch (e) {}
        return;
      }
      if (this.ws && this.ws.readyState !== 1) {
        try { this.ws.close(); } catch (e) {}
      }
    }, 8000);
    if (this.onOnline) { try { this.onOnline(); } catch (e) {} }
  }

  /* 这条中转现在「真的活着」：已连接、socket 开着、最近 30 秒内收到过数据 */
  alive() {
    return !!(this.connected && this.ws && this.ws.readyState === 1 &&
      Date.now() - (this.lastRx || 0) < 30000);
  }

  _doSubscribe() {
    if (!this.connected || !this.topic) return;
    const tb = new TextEncoder().encode(this.topic);
    this.pid = (this.pid + 1) & 0xffff || 1;
    this.ws.send(MqttWS.mk(8, 2, [(this.pid >> 8) & 255, this.pid & 255, 0, tb.length, ...tb, 0]));
  }

  subscribe(topic) {
    this.topic = topic;
    this._doSubscribe();
  }

  publish(topic, payload, qos) {
    if (this._closed) return;              // 已退房：什么都不用再发了
    const q = qos === 1 ? 1 : 0;
    if (!this.connected) {
      if (this.queue.length < 50) this.queue.push([topic, payload, q]);
      return;
    }
    const tb = new TextEncoder().encode(topic);
    const p = typeof payload === "string" ? new TextEncoder().encode(payload) : payload;
    const body = [(tb.length >> 8) & 255, tb.length & 255, ...tb];
    /* QoS1：PUBLISH 头里要多带 2 字节消息号，服务器会回 PUBACK；
       信令用 QoS1，公共中转偶尔丢包也不会把 offer/ice 丢掉 */
    if (q === 1) {
      this._pid1 = ((this._pid1 || 0) + 1) & 0xffff || 1;
      body.push((this._pid1 >> 8) & 255, this._pid1 & 255);
    }
    body.push(...p);
    try { this.ws.send(MqttWS.mk(3, q === 1 ? 2 : 0, body)); } catch (e) {}
  }

  _scheduleRetry() {
    if (this._closed) return;              // 已退房：不再安排了
    clearTimeout(this._retryTimer);
    this.idx = 0;
    /* 退避重连：1.0s → 1.6s → 2.6s → 4.1s → 6.6s → 8s 封顶，加一点随机抖动，
       避免多台设备同一秒同时重连把免费中转挤爆；连上后计数清零。
       原来最多要等 20 秒才再试一次，公共站抽一下就要空等小半分钟，
       异地用户感知就是「莫名其妙断了、半天连不回来」。 */
    this._retryN = Math.min((this._retryN || 0) + 1, 6);
    const wait = Math.min(8000, 1000 * Math.pow(1.6, this._retryN - 1)) + Math.random() * 500;
    this._retryTimer = setTimeout(() => {
      if (this._closed) return;
      this.connect().catch(() => this._scheduleRetry());
    }, wait);
  }
}

/* ===================== 配置 ===================== */
/* 只留两个能用的公共中转。hivemq 实测 TLS 握手要 7.7 秒（国内基本被限速），
   挂在列表里不但连不上，每条消息还要往它多推一份，正好撞公共站的速率限制，
   表现就是「用着用着突然断一下」。 */
/* 自己的信令中转：跑在班级网站那台电脑上，只走局域网直连（见下面的 LAN_HUB_*）。
   以前还挂过一条 cloudflared 隧道（trycloudflare 域名）给「在外面也能一起听」用，1.33.0 起彻底去掉：
   隧道每重启一次域名就变、失效后还要白等一次握手超时，实测经常连不上，不如不要。
   公共站保留成最后的备胎 —— 实测 broker-cn 和 broker 解析到同一台境外机器（AWS 爱尔兰），
   延迟 207~254ms、握手 1.5 秒，还带公共站限流，两人房间经常连不上。 */
const PUBLIC_BROKERS = [
  "wss://broker-cn.emqx.io:8084/mqtt",
  "wss://broker.emqx.io:8084/mqtt",
];
const HUB_KEY = "duet_hub_v2";
/* 老版本会自动把隧道地址写进本地存储（refreshHubFromLan 那套），升级后得清掉，
   否则每次进房间都先拿一个已经不存在的域名去握手。 */
/* 1.33.0 曾在这里主动清除 trycloudflare 地址（当时隧道被砍了）。
   1.38.0 重新支持公网中转，函数留着当空壳：老调用点（含测试探针）不至于报错。 */
function purgeOldTunnel() { return false; }
/* 1.38.0 起不再自动清除 trycloudflare / ngrok 地址：公网中转重新启用。
   失效地址由握手超时兜底（连不上就换下一个候选），比一刀切删掉安全。 */
/* 现在 hubUrl 只代表「用户手动指定的另一台中转」，默认空 —— 正常情况全走局域网那套。 */
function hubUrl() {
  try {
    const v = String(localStorage.getItem(HUB_KEY) || "").trim();
    if (/^wss?:\/\/\S+$/i.test(v)) return withToken(v);
    /* 没有手填就看地址簿下发的隧道地址（见下面的 tunnelHubDir） */
    const a = String(localStorage.getItem(HUB_AUTO_KEY) || "").trim();
    if (/^wss?:\/\/\S+$/i.test(a)) return withToken(a);
  } catch (e) {}
  return "";
}

/* ===================== 公网地址簿（v1.54.0） =====================
   没有域名也能做异地穿透：cloudflared 的 quick tunnel 免费、不用账号，
   但每次重启会换一个随机域名 —— 变的是域名，不是入口。
   守护脚本把最新域名写到 GitHub Pages 上的 hub.json（固定地址、带 CORS），
   App 进房前拉一次，自动换成新域名，用户不用再手动粘贴。
   令牌绝不写进 Pages（那是公开仓库）：地址簿只放域名，token 由 App 本地拼。 */
const HUB_AUTO_KEY = "duet_hub_auto";
/* 地址簿里的 direct：本机的 IPv6 直连地址（sslip.io 编码）。和隧道地址分开存 ——
   隧道地址是信令用的 wss；direct 是传歌用的 http，只在 App 内（允许明文）才用得上。 */
const HUB_DIRECT_KEY = "duet_hub_direct";
function hubDirect() {
  try { return String(localStorage.getItem(HUB_DIRECT_KEY) || ""); } catch (e) { return ""; }
}
const HUB_DIRECTORY = "https://luohuayu-design.github.io/duet-listen/hub.json";
const HUB_DIR_FRESH_MS = 7 * 86400 * 1000;   // 地址簿超过 7 天视为失效，别拿旧域名死磕
let _hubDirAt = 0, _hubDirP = null;

function hubDirectory() { return HUB_DIRECTORY; }

/* force：忽略 45 秒节流。隧道换了域名、所有连接都连不上时用这个。 */
/* 地址簿有三条来源，谁先回有效内容就用谁：
   ① GitHub Pages（固定地址，国内时通时不通）
   ② api.github.com 同仓库的文件内容（实测 github.com:443 被墙时它仍然通，且不走 CDN 缓存）
   ③ jsDelivr 镜像（海外节点，拿得到但不及时，只当最后一道）
   只有一条来源的话，Pages 一被墙 App 就永远拿不到新域名 —— 异地等于彻底断掉。 */
function hubDirSources() {
  const list = [];
  const base = hubDirectory();
  if (base) list.push({ url: base, json: false });
  list.push({ url: "https://api.github.com/repos/luohuayu-design/duet-listen/contents/hub.json", json: true });
  list.push({ url: "https://cdn.jsdelivr.net/gh/luohuayu-design/duet-listen@main/hub.json", json: false });
  return list;
}

function tunnelHubDir(force) {
  const now = Date.now();
  if (!force && now - _hubDirAt < 45000) return Promise.resolve("");
  if (_hubDirP) return _hubDirP;
  _hubDirAt = now;
  _hubDirP = new Promise((resolve) => {
    let done = false;
    const srcs = hubDirSources();
    let left = srcs.length;
    const fin = (v) => { if (!done) { done = true; resolve(v); } };
    const timer = setTimeout(() => fin(""), 7000);
    srcs.forEach((s) => {
      const opt = { cache: "no-store" };
      /* GitHub 内容接口要 raw 才能直接拿到文件正文，否则是 base64 的 JSON 外壳 */
      if (s.json) opt.headers = { Accept: "application/vnd.github.raw" };
      const url = s.url + (s.url.indexOf("?") >= 0 ? "&" : "?") + "t=" + now;
      let p;
      try { p = fetch(url, opt); } catch (e) { p = Promise.reject(e); }
      p.then((r) => (r && r.ok ? r.json() : null))
        .then((j) => {
          const u = j && String(j.url || "").trim();
          const ts = Number(j && j.ts) || 0;
          /* direct 独立解析：隧道地址无效时它也可能有效（反过来也一样） */
          const d = j && String(j.direct || "").trim();
          if (/^https?:\/\/\S+$/i.test(d)) { try { localStorage.setItem(HUB_DIRECT_KEY, d); } catch (e) {} }
          if (!/^wss?:\/\/\S+$/i.test(u)) return;
          if (ts && now - ts * 1000 > HUB_DIR_FRESH_MS) return;
          try { localStorage.setItem(HUB_AUTO_KEY, u); } catch (e) {}
          try { if (window.DIAG) DIAG.push("中转", "地址簿 → " + u.replace(/^wss?:\/\//, "").split("/")[0]); } catch (e) {}
          clearTimeout(timer);
          fin(u);
        })
        .catch(() => {})
        .then(() => {
          if (--left <= 0) { clearTimeout(timer); fin(""); }
        });
    });
  });
  _hubDirP.then(() => { _hubDirP = null; }, () => { _hubDirP = null; });
  return _hubDirP;
}

/* 启动后空闲时先取一次：等用户点「进房间」时地址已经在手里，不用再等 1.5 秒。
   失败无所谓（离线、Pages 打不开），进房那一刻会再试。 */
setTimeout(() => { try { tunnelHubDir(false).catch(() => {}); } catch (e) {} }, 2500);
function setHubUrl(u) {
  try {
    const v = String(u || "").trim();
    if (/^wss?:\/\/\S+$/i.test(v)) { localStorage.setItem(HUB_KEY, v); return true; }
  } catch (e) {}
  return false;
}
/* 同一个 Wi-Fi 下直接连这台电脑：延迟几毫秒，比绕隧道稳得多。
   地址来源四层：① 设置里手填的；② 网页版当前所在局域网地址；③ 「本机服务器」那台机器
   （更新检查连通过会自动记住）；④ 兜底默认。以前只有第④条——路由器一换网段，地址就得改代码重发版。 */
const LAN_HUB_KEY = "duet_lan_v1";
const LAN_HUB_DEFAULT = "ws://10.198.98.86:8080/mqtt";
/* ===== 一起听信令令牌 =====
   8080 一旦经隧道暴露到公网，/mqtt 就是零鉴权的开放 broker，谁扫到域名都能白用。
   令牌写死在这里，和后端 duet_token.txt 保持一致（服务端文件为空 = 不校验）。
   故意不通过任何接口下发：能公开拿到的东西挡不住扫描器。 */
const DUET_TOKEN = "daeba8d13bcb8df7775ebb7aff62f313";
function withToken(u) {
  if (!u || !DUET_TOKEN) return u;
  if (/[?&]t=/.test(u)) return u;
  return u + (u.indexOf("?") >= 0 ? "&" : "?") + "t=" + DUET_TOKEN;
}
function stripToken(u) {
  return String(u || "").replace(/([?&])t=[^&]*&?/, "$1").replace(/[?&]$/, "");
}
/* 当前信令是不是走公网（隧道域名）。走公网时禁用「整首上传中转」：
   ngrok 免费额度只有 1GB/月，一首无损就顶掉四分之一，比听不了更糟。
   只要配了任何公网地址就按公网算（保守）：候选是并行握手的，谁快用谁，
   分不清哪条会被选中，就按最费流量的那条来防。 */
function hubIsPublic() {
  const cands = [];
  try { cands.push(hubUrl(), lanHubManual()); } catch (e) {}
  for (let i = 0; i < cands.length; i++) {
    const u = cands[i];
    if (!u) continue;
    try {
      const h = new URL(u.replace(/^ws/i, "http")).hostname;
      if (!h) continue;
      if (/^(\d{1,3}\.){3}\d{1,3}$/.test(h)) continue;      // 纯 IP：局域网或本机
      if (h === "localhost" || /\.local$/i.test(h)) continue;
      return true;
    } catch (e) {}
  }
  return false;
}
/* 用户可能填 192.168.1.5:8080 / http://… / 完整 ws 地址，统一成 ws://host:port/mqtt。
   主机名只收 ASCII 的 IP 或名字：填中文/空格这种直接判为无效，不能悄悄变成一个连不上的地址。
   公网域名（ngrok-free.app / trycloudflare.com）也走这里，端口不写就按 443 走 wss。 */
function normLanHub(v) {
  let s = String(v || "").trim();
  if (!s) return "";
  if (!/^[a-z]+:\/\//i.test(s)) s = "ws://" + s;
  s = s.replace(/^http:/i, "ws:").replace(/^https:/i, "wss:");
  const m = /^(wss?):\/\/([^\/\s]+)/i.exec(s);
  if (!m) return "";
  const pm = /^([^:]+)(?::(\d+))?$/.exec(m[2]);
  if (!pm) return "";
  const host = pm[1], port = pm[2] || "";
  if (!/^[A-Za-z0-9.\-]+$/.test(host)) return "";
  if (/^\d+$/.test(host)) return "";              /* 纯数字但不是 IP */
  if (host.split(".").some((x) => x === "")) return "";
  if (port && !(Number(port) > 0 && Number(port) < 65536)) return "";
  return m[1].toLowerCase() + "://" + host + (port ? ":" + port : "") + "/mqtt";
}
function lanHubFromKnown() {
  try {
    const bases = [APP.updLocal, APP.updBase];
    for (let i = 0; i < bases.length; i++) {
      const b = typeof normUpdBase === "function" ? normUpdBase(bases[i]) : "";
      if (!b || /github|ghfast|gh-proxy/i.test(b)) continue;
      const u = new URL(b);
      return (u.protocol === "https:" ? "wss://" : "ws://") + u.host + "/mqtt";
    }
  } catch (e) {}
  return "";
}
function lanHubManual() {
  try { return normLanHub(localStorage.getItem(LAN_HUB_KEY) || ""); } catch (e) { return ""; }
}
/* 网页版直接开在局域网地址上（http://192.168.x.x:8080/duet/）时，当前页面的主机就是那台电脑。
   APK 里是 capacitor://localhost、GitHub Pages 上是 github.io，都不算，只认局域网 IP。 */
function lanHubFromPage() {
  try {
    if (!/^https?:$/.test(location.protocol)) return "";
    const h = location.hostname;
    if (!/^(\d{1,3}\.){3}\d{1,3}$/.test(h) && !/\.local$/i.test(h)) return "";
    if (/^(127\.|0\.)/.test(h)) return "";
    return (location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/mqtt";
  } catch (e) { return ""; }
}
function lanHubUrl() {
  return withToken(lanHubManual() || lanHubFromPage() || lanHubFromKnown() || LAN_HUB_DEFAULT);
}
function setLanHubUrl(u) {
  try {
    const v = normLanHub(u);
    if (!v) { localStorage.removeItem(LAN_HUB_KEY); return true; }
    localStorage.setItem(LAN_HUB_KEY, v);
    return true;
  } catch (e) { return false; }
}
/* 大厅也用同一套地址（本机优先、公共站兜底）。以前大厅只连公共站，
   在家没外网时「在线房间」永远是空的 —— 明明同一个 Wi-Fi 里就有人开着房间。 */
function brokerList() { return brokerRanked(); }
/* 中转打分：记下每个站的握手耗时，下次进房间把最快的排前面。
   心跳/播放状态这类只发一条的消息走第一条能用的，越快越不容易堆积。 */
const BROKER_MS_KEY = "duet_broker_ms_v2";
function brokerScores() {
  try { const o = JSON.parse(localStorage.getItem(BROKER_MS_KEY) || "{}"); return o && typeof o === "object" ? o : {}; } catch (e) { return {}; }
}
function brokerNote(url, ms) {
  if (!url || !(ms >= 0)) return;
  try {
    const o = brokerScores();
    /* 取最近几次里较好的那个：偶发一次抖动不该把好站降级 */
    o[url] = o[url] ? Math.round((o[url] * 0.4) + Number(ms) * 0.6) : Math.round(Number(ms));
    localStorage.setItem(BROKER_MS_KEY, JSON.stringify(o));
  } catch (e) {}
}
function brokerRanked() {
  const s = brokerScores();
  const pub = PUBLIC_BROKERS.slice().sort((a, b) => (s[a] || 99999) - (s[b] || 99999));
  const hub = hubUrl();
  /* 自己的站固定排第一：独享、不限流；局域网直连最快，排在最前；
     公共站只当备胎。连接时几个站并行握手，谁先成功用谁。 */
  const lan = typeof lanHubUrl === "function" ? lanHubUrl() : "";
  const mine = [];
  /* 信令也走 IPv6 直连：App 里页面是 https://localhost 且允许混合内容，
     所以能直接 ws:// 连自己的电脑，不必绕隧道。
     12-05 三条隧道（Cloudflare 限流、serveo 黑洞、localhost.run 不给域名）同时挂过，
     而这条 IPv6 是端到端通的 —— 有它，手机端进房就不再依赖隧道。
     两端连的是同一台机器上的同一个 broker，只是网络路径不同，消息照样互通。 */
  try {
    if (typeof canPlainHttp === "function" && canPlainHttp() && typeof hubDirect === "function") {
      const d = String(hubDirect() || "");
      if (/^https?:\/\//i.test(d)) {
        const ws = d.replace(/^http/i, "ws").replace(/\/+$/, "") + "/mqtt";
        if (ws !== lan && ws !== hub) mine.push(ws);
      }
    }
  } catch (e) {}
  if (lan && lan !== hub) mine.push(lan);
  if (hub) mine.push(hub);
  return mine.concat(pub);
}
/* 首轮只带 3 组常用 STUN：候选少、收集快，正常网络秒连。
   免费 TURN 经常排队/挂掉，放到「连续失败后」的重试里再启用，避免拖慢正常建连。 */
const ICE_STUN = {
  iceServers: [
    { urls: ["stun:stun.miwifi.com:3478", "stun:stun.chat.bilibili.com:3478"] },
    { urls: ["stun:stun.cloudflare.com:3478", "stun:stun.l.google.com:19302"] },
    /* 原来还挂了 stun.qq.com 和 stun.aliyun.com，实测全是坏的：
       qq 的 3478 端口 UDP 一直超时，aliyun 那个域名根本不存在（DNS 查不到）。
       它们不会让打洞变好，只会让每次建连白等超时、把候选收集拖慢好几秒。 */
  ],
  iceCandidatePoolSize: 4,
};
const ICE_TURN = {
  /* 这里原本挂的是 openrelay.metered.ca 的公共 TURN，实测已经彻底失效：
     ① 域名在国内被 DNS 污染，解析成 192.0.2.1（RFC 保留的文档专用地址，不存在的主机）；
     ② 就算换成能解析的 global.relay.metered.ca，那组公开账号（openrelayproject）
        也早被官方废弃，实测拿不到任何一个 relay 中继候选。
     挂着它不但没有兜底，还让每次建连多等 9 秒。现在只留 STUN；
     P2P 真打不通时走「整首上传到自己的服务器让对方下载」，比中继实时音频更省流量、音质也不掉。 */
  iceServers: ICE_STUN.iceServers.concat([]),
  iceCandidatePoolSize: 4,
};
const TOPIC_PREFIX = "duetlisten/v1/";

/* 内置头像（SVG data URI，离线可用，来源 DiceBear Adventurer） */
const AVATARS = {
  sunny: "data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA3NjIgNzYyIiBmaWxsPSJub25lIiBzaGFwZS1yZW5kZXJpbmc9ImF1dG8iPjxtZXRhZGF0YSB4bWxuczpyZGY9Imh0dHA6Ly93d3cudzMub3JnLzE5OTkvMDIvMjItcmRmLXN5bnRheC1ucyMiIHhtbG5zOnhzaT0iaHR0cDovL3d3dy53My5vcmcvMjAwMS9YTUxTY2hlbWEtaW5zdGFuY2UiIHhtbG5zOmRjPSJodHRwOi8vcHVybC5vcmcvZGMvZWxlbWVudHMvMS4xLyIgeG1sbnM6ZGN0ZXJtcz0iaHR0cDovL3B1cmwub3JnL2RjL3Rlcm1zLyI+PHJkZjpSREY+PHJkZjpEZXNjcmlwdGlvbj48ZGM6dGl0bGU+QWR2ZW50dXJlcjwvZGM6dGl0bGU+PGRjOmNyZWF0b3I+TGlzYSBXaXNjaG9mc2t5PC9kYzpjcmVhdG9yPjxkYzpzb3VyY2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL3d3dy5maWdtYS5jb20vY29tbXVuaXR5L2ZpbGUvMTE4NDU5NTE4NDEzNzg4MTc5NjwvZGM6c291cmNlPjxkY3Rlcm1zOmxpY2Vuc2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLzwvZGN0ZXJtczpsaWNlbnNlPjxkYzpyaWdodHM+UmVtaXggb2Yg4oCeQWR2ZW50dXJlcuKAnSAoaHR0cHM6Ly93d3cuZmlnbWEuY29tL2NvbW11bml0eS9maWxlLzExODQ1OTUxODQxMzc4ODE3OTYpIGJ5IOKAnkxpc2EgV2lzY2hvZnNreeKAnSwgbGljZW5zZWQgdW5kZXIg4oCeQ0MgQlkgNC4w4oCdIChodHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLyk8L2RjOnJpZ2h0cz48L3JkZjpEZXNjcmlwdGlvbj48L3JkZjpSREY+PC9tZXRhZGF0YT48bWFzayBpZD0idmlld2JveE1hc2siPjxyZWN0IHdpZHRoPSI3NjIiIGhlaWdodD0iNzYyIiByeD0iMCIgcnk9IjAiIHg9IjAiIHk9IjAiIGZpbGw9IiNmZmYiIC8+PC9tYXNrPjxnIG1hc2s9InVybCgjdmlld2JveE1hc2spIj48cmVjdCBmaWxsPSIjNWI4Y2ZmIiB3aWR0aD0iNzYyIiBoZWlnaHQ9Ijc2MiIgeD0iMCIgeT0iMCIgLz48cGF0aCBkPSJNMzk2IDE2NC44YTIyNC44IDIyNC44IDAgMCAxIDEwNC44IDQyLjRjNi4yIDQuOSAxMi41IDkuNCAxOCAxNWEyMjUuNCAyMjUuNCAwIDAgMSA3MS44IDE0OSA1OC41IDU4LjUgMCAwIDEgNTAuOSA0Mi4yIDcxIDcxIDAgMCAxLTI3LjYgNzYuNWMtMTEgNy43LTI0LjUgMTItMzggMTEuNy01IDAtMTAtMS42LTE1LTEuOC0xLjkgMi4yLTMuMyA0LjktNC44IDcuM0EyMjMuMyAyMjMuMyAwIDAgMSAzODkgNjA5LjhjLTExIC43LTIxLjkgMi0zMyAuN2EyMjMuNyAyMjMuNyAwIDAgMS0xNzguOC0zNDIuM0EyMjMuNCAyMjMuNCAwIDAgMSAzNTIgMTYzLjVjMTQuNi0xLjQgMjkuNC0uMyA0NCAxLjNaIiBmaWxsPSIjMDAwIi8+PHBhdGggZmlsbC1ydWxlPSJldmVub2RkIiBjbGlwLXJ1bGU9ImV2ZW5vZGQiIGQ9Ik00OTguOCAyMTMuMkEyMTYgMjE2IDAgMCAwIDM2MyAxNjljLTEzLS4yLTI2LjIgMS42LTM5IDRhMjE4IDIxOCAwIDAgMC0xMTMuNiAzNjUuNSAyMTguNSAyMTguNSAwIDAgMCAyNjAuNCA0MC4yYzM1LTE4LjggNjQuMi00Ny4zIDg0LjQtODEuNWwtMy0xLjZjLTIuOC0xLjQtNS43LTMtOC01LTIuMi0yLS4zLTUuOCAyLjctNC43IDEuNS43IDMgMS42IDQuNCAyLjRhNTUgNTUgMCAwIDAgNTkuNi0zLjYgNjQuNSA2NC41IDAgMCAwIDI1LTY5LjggNTMuMSA1My4xIDAgMCAwLTI0LTMxIDUyLjYgNTIuNiAwIDAgMC00Ny0yLjhjLTEuNi44LTMuNCAxLjUtNSAxLjMtMi41LS4yLTIuOC00LjItLjYtNS4yIDgtNCAxNi41LTUuNiAyNS40LTYuNGEyMTcgMjE3IDAgMCAwLTcyLTE0Ni40Yy00LjQtNC04LjctOC4xLTEzLjktMTEuM1ptMTA3LjYgMTk2LjJjMi0xLjIgMS4zLTUuMS0xLjQtNS0yIDAtNC4yLjgtNi4yIDEuNmwtMS40LjRhOTUuMSA5NS4xIDAgMCAwLTI1LjUgMTIuNGMtMi4yIDItMi4yIDQuNC4xIDYuMmE5MiA5MiAwIDAgMCA1LjIgMi44IDM2IDM2IDAgMCAxIDEzIDkuMmMtLjIgMS45LTIgMy40LTMuNCA0LjVsLS4yLjJjLTMuOSAzLTguOCA1LTEzLjYgNy0yLjUgMS00LjkgMi03LjEgMy4xLTEuNy44LTIuNiAyLjItMS42IDMuOSAxIDIgMy4yIDEuMSA1IC41bC42LS4yIDUuNC0yLjNjNS40LTIuMyAxMS00LjUgMTUuNC04IDIuNy0yLjEgNS4xLTUuMSA1LjQtOC43LS41LTMuNC0yLjctNS43LTUuMy03LjhhODMgODMgMCAwIDAtMTEuNi03LjJsLTEuMS0uNmM1LjQtMyAxMC44LTUuNiAxNi42LTcuN2w1LTEuN2E1MiA1MiAwIDAgMCA2LjctMi42WiIgZmlsbD0iI2YyZDNiMSIvPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PHBhdGggZD0iTTU0Ny41IDQyNC44YTY1LjIgNjUuMiAwIDEgMSAxOC44IDEyOSA2NS4yIDY1LjIgMCAwIDEtMTguOC0xMjlaIiBmaWxsPSIjMDAwIi8+PHBhdGggZD0iTTU0OS4yIDQzMC4zYTU5LjYgNTkuNiAwIDEgMSAxNS4zIDExOC4zIDU5LjYgNTkuNiAwIDAgMS0xNS4zLTExOC4zWiIgZmlsbD0iI2ZmZiIvPjxwYXRoIGQ9Ik0zODEuMiA0NDcuMWE1NS4zIDU1LjMgMCAwIDEgNjAgNDUuNCA1NC45IDU0LjkgMCAwIDEtMTAzLjggMzMuMSA1NC4yIDU0LjIgMCAwIDEtNC43LTMyLjYgNTQuNSA1NC41IDAgMCAxIDQ4LjUtNDUuOVoiIGZpbGw9IiMwMDAiLz48cGF0aCBkPSJNMzc4LjIgNDUzLjNhNDkuNCA0OS40IDAgMSAxLTYgOTUuNUE0OS41IDQ5LjUgMCAwIDEgMzUyIDQ2N2M3LjEtNy4xIDE2LjMtMTEuOSAyNi4yLTEzLjdaIiBmaWxsPSIjZmZmIi8+PHBhdGggZD0iTTU1OC44IDQ1Ni43Yy0zLjkgNC02LjcgOC42LTYuNyAxNC4zYTIwLjcgMjAuNyAwIDAgMCAxMi41IDIwLjRjNiAyLjUgMTIuMyAxLjQgMTcuNy0yYTM2LjMgMzYuMyAwIDEgMS01Mi44LTMxIDM4LjUgMzguNSAwIDAgMSAyOS4zLTEuN1pNMzkyIDQ2Ny45YTM1IDM1IDAgMCAxIDIyLjcgNC4zYy0zIDMtNS40IDYuMy01LjUgMTAuOGExNC42IDE0LjYgMCAwIDAgMTEuOCAxNS41YzMuNC42IDYuMi0uNSA5LjQtMS40YTM0LjQgMzQuNCAwIDAgMS0xNC44IDMxLjUgMzMuMyAzMy4zIDAgMSAxLTIzLjYtNjAuN1oiIGZpbGw9IiMwMDAiLz48cGF0aCBkPSJNNTI3LjQgNDg5LjVjMi4zLTEgNC44LTEuMyA3IC4yIDMuNSAyLjMgMy41IDcuNS44IDEwLjVzLTcuOCAzLjItMTAuNC0uMWMtMi44LTMuNC0xLjMtOC43IDIuNi0xMC42Wk0zNzkuNCA0OTUuNmM0LjgtMS43IDkuNCAzLjUgNy4xIDgtMS42IDMuNi03IDQuMy05LjQgMS4zLTIuNi0zLTEuNS04IDIuMy05LjNaTTUzNi41IDUwNC43YzIuNS0uOCA1LjMtLjYgNy44LjEgNi4xIDIuNCA4IDExLjIgMy42IDE2LTQgNC44LTExLjggNS0xNS44IDAtNC40LTUuMy0yLjQtMTMuOSA0LjQtMTYuMVpNMzg2LjUgNTEyLjdjMy40LTEgNy4xLS42IDkuNiAyLjIgMy41IDMuNCAzLjQgOS42LS42IDEyLjYtNCAzLjUtMTAuNyAxLjgtMTMuMi0yLjgtMi42LTQuMy0uNi0xMC4zIDQuMi0xMloiIGZpbGw9IiNmZmYiLz48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48cGF0aCBkPSJNNTMxIDM1My45YzE3IDIgMzQgNy40IDQ4LjYgMTYuNWE1NyA1NyAwIDAgMSAxOC4zIDE2LjljLjkgMS4yIDEuMiAzLjUtLjIgNC4zLTEuMiAxLjItMi45LjUtNC4yIDBhMTQzIDE0MyAwIDAgMC01NC0xNWMtMTMuNC0uOS0yOC4yLTEtNDEgMy44LTMgMS01LjYgMy04LjUgMy44LTEuNC4zLTIuNS0xLTMtMi4yYTE4IDE4IDAgMCAxIC4zLTE0LjggMjMgMjMgMCAwIDEgMTMuMy0xMC43QTcyLjUgNzIuNSAwIDAgMSA1MzEgMzU0Wk00MTQgNDA4YzguMiAyLjQgMTQuNiAxMC45IDEzLjYgMTkuNS0xLjkuNi0zLjYgMS01LjYuN2ExMDggMTA4IDAgMCAwLTQyLjggNS45Yy0xNCA0LjctMjguNSAxMS42LTM5LjQgMjEuOC0xLjQgMS4zLTQuMyAzLTUuNi43LTEuNy0yLjMgMC00IDEuNC02YTEyOCAxMjggMCAwIDEgNDktMzljOC44LTMuNiAyMC02LjUgMjkuNC0zLjVaIiBmaWxsPSIjMDAwIi8+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PHBhdGggZD0iTTUzNSA1NjNhMzEuNCAzMS40IDAgMCAxIDIyLjcgMTcuMyA0OCA0OCAwIDAgMSAzLjUgMjMuNyA1MyA1MyAwIDAgMS0xNSAzMC4yIDY1LjcgNjUuNyAwIDAgMS0zMy4yIDE4LjkgMTQwLjUgMTQwLjUgMCAwIDEtNjIgLjMgODUuNCA4NS40IDAgMCAxLTM4LjYtMTkuOGMtNC41LTQuMi05LTkuMS0xMS0xNUEzMCAzMCAwIDAgMSA0MDMgNTk1YzMuMy02LjMgOS45LTEwLjUgMTctMTAuNyAxMi43LS43IDIzLjkgNC4yIDM2IDQuOCA3LjggMCAxNS45LTEuMSAyMy4yLTQgMTEuMy00LjggMjEuMy0xNC41IDMyLjgtMTkuMSA3LjQtMyAxNS4xLTQuNiAyMy0zWiIgZmlsbD0iIzAwMCIvPjxwYXRoIGQ9Ik01MzggNTY5LjljNyAyLjUgMTIuNyA3LjkgMTUuMSAxNS0zIDIuNS01LjggNS05IDcuMy0zLjYgMi42LTcuMiA0LjQtOS45IDgtMy4yIDQtNiA5LjktMTAuNCAxMi41LTMuNC0uNC02LjYtMi45LTkuOC00LTIuNC0uNy01LjQuNC03LjggMWExNjcuMyAxNjcuMyAwIDAgMS0zNy4yIDUuOSA0NiA0NiAwIDAgMC05LjYgMWMwIDEuMiAwIDIuNC4zIDMuNiAxLjkgMS41IDUgMS4zIDcuMyAxLjUgMTUuMy0uNiAzMC4zLTMuMiA0NS03LjMgMy43IDAgOS40IDUuMiAxMy45IDMuNSA1LjMtMi41IDktOSAxMi40LTEzLjYgMS45LTIuOCA0LjUtNCA3LjEtNS45IDMuNC0yLjIgNi41LTQuNyA5LjYtNy4zYTQ2IDQ2IDAgMCAxLS40IDE3Yy0yLjIgOS4zLTguMSAxNy45LTE1IDI0LjVhNjYuNSA2Ni41IDAgMCAxLTM3LjEgMTYuNiAxNDEgMTQxIDAgMCAxLTM2LjUuOCA4Ny4yIDg3LjIgMCAwIDEtNDguNC0xOS42Yy01LTQuNy05LjgtOC45LTExLjItMTYtMi4zLTguNi40LTIwLjcgMTAuMS0yMy41IDguMi0yIDE3LjguNSAyNiAyLjIgMTIgMi44IDI1IDIuNCAzNi43LTEuNyAxNC00LjkgMjUtMTcgMzguOC0yMS4zYTMwIDMwIDAgMCAxIDIwLS4yWiIgZmlsbD0iI2ZmZiIvPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjxwYXRoIGQ9Ik01MTQgMjEzYzE5LjgtLjQgNDAuMi4yIDU5LjggMy40QzU5MCAyMTkuMyA2MDcgMjIzIDYyMiAyMzBjMTUuMiA3IDI4LjYgMTggMzguNiAzMS40YTI0IDI0IDAgMCAxIDQuNCAxMi4yIDEzNyAxMzcgMCAwIDEgNTQuNyAxOC43QTEyNyAxMjcgMCAwIDEgNzcyIDM1M2ExMjYgMTI2IDAgMCAxIDkgNDNjMCAyMi01LjcgNDQuMS0xNyA2My4yYTQgNCAwIDAgMS00IDJjLTMuNy0uMS03LjMtLjgtMTEtMS4yYTcxLjIgNzEuMiAwIDAgMS0yMC4yIDM2IDExNC41IDExNC41IDAgMCAxLTQ2LjcgMjhjLTIuMS42LTUuMyAxLjctNi42LS43LTItMyAuMy04IC43LTExLjNBMTczIDE3MyAwIDAgMCA2MzUgMzY3YTEyNS4yIDEyNS4yIDAgMCAwLTY4LTQwYy0xLjgtLjUtMy45LS43LTQtMy0uMi01LjktMy0xMC43LTcuNi0xNC4zLTctNS4yLTE1LjktNy42LTI0LjQtNS42LTE3IDMuNC0zMyAxMy42LTQ1LjkgMjVhMTcwIDE3MCAwIDAgMC0zNy43IDUyLjNjLTExLjMgMjIuNC0yMC44IDQ2LTMxLjEgNjguOEEzMjEuMiAzMjEuMiAwIDAgMSAzODMgNTA5Yy0xMSAxNS0yMy44IDI5LTM4LjUgNDAuNWExNzAuOCAxNzAuOCAwIDAgMS00MyAyNC4yQTExMCAxMTAgMCAwIDEgMjcxIDU4MWMtMi41LjEtNC42LTIuNS02LjItNC4xIDIuMy01IDYuOC01LjIgMTAuNy04LjUgNi4xLTUgMTAuMi0xMyAxMi0yMC42IDIuMi05LjYgMi45LTE5IDMuMy0yOC44LjMtMTMtMi42LTI0LjYtNC44LTM3LjItMi41LTE0LjUtNC44LTI5LTYuMi00My44LTEuOC0xNi4xLS40LTMzIDIuNS00OSA0LjMtMjQgMTMuNi00NiAyNS41LTY3LjJhMTczLjUgMTczLjUgMCAwIDEgMzUuNC00Mi41YzMyLTI4LjMgNzAuNi00OC44IDExMi01OSAxOS40LTQuOCAzOC44LTYuNSA1OC44LTcuNFpNNzE5IDU3NmMyLjktLjUgNiAxLjcgOSAyIDIuOC42IDYgLjMgOC44IDEuMSAxLjYgMSAxLjIgMy4yIDEuNCA0LjktLjEgNS44LS4zIDExLjMgMSAxNyAuNSAyLjkgMS43IDYgMS41IDguOC0uMSAyLjMtMyAyLjctNC43IDIuMy04LTEuMi0xNi01LjMtMjMuMi04LjktMi43LTEuNC03LTQuNy02LTguMiAyLjEtNCA1LjktNyA3LjktMTEuMyAxLjQtMi40IDIuMi01LjkgNC40LTcuN1oiIGZpbGw9IiMwMDAiLz48cGF0aCBkPSJNNTQ1LjkgMjE5LjNjMTAuNC45IDIwLjggMS43IDMxIDMuNyAxNSAzIDMwLjkgNi43IDQ0LjYgMTMuNWE5OC41IDk4LjUgMCAwIDEgMzMuOCAyNy4yYzIgMi44IDQuMSA1LjcgMy44IDkuMy4xIDIuMS0uOCA0LjMgMS4yIDUuNyAyIC44IDQuNC44IDYuNSAxLjEgMTkuOSAyLjggMzkuMiAxMC4yIDU1LjggMjEuNWExMTkuOSAxMTkuOSAwIDAgMSA0Ni43IDYxLjRjMTAuMSAzMC43IDYuMyA2NS0xMCA5Mi45LTMtLjUtNi4yLS44LTkuMy0xLS42LTEuMy0xLTQtMy0zLjktMi4xLS4zLTMuMiAxLjYtMy4zIDMuNS0uNiAxMS4yLTYgMjEuOS0xMyAzMC42YTEwNS42IDEwNS42IDAgMCAxLTQ5LjQgMzMuMmM1LjctMjYuMyA0LjktNTMuNy0xLjktNzkuOGExNzMgMTczIDAgMCAwLTU1LTg5LjYgMTI3LjkgMTI3LjkgMCAwIDAtNTUuOC0yNy43Yy0yLTguMi02LjUtMTQuNS0xNC0xOC42YTM4LjggMzguOCAwIDAgMC0zMS4xLTIuNiAxMTQuMyAxMTQuMyAwIDAgMC00Mi42IDI1LjIgMTQ4LjUgMTQ4LjUgMCAwIDAtMjguNyAzNS4zQzQ0MSAzNzkgNDMxLjggNDAwIDQyMyA0MjBjLTExLjQgMjYuNC0yMiA1MS43LTM4IDc1LjgtMTYuNyAyNS0zOC42IDQ4LjUtNjUuMyA2Mi44LTEyLjggNi45LTI2LjkgMTMtNDEuMiAxNS40YTQ4LjcgNDguNyAwIDAgMCAxNi41LTMzYzItMTQgMi44LTI5LjEuMi00My4yLTIuMi0xMi4yLTQuNS0yNC41LTYuNC0zNi44LTEuOC0xMy4yLTMuOC0yNS43LTMuNi0zOSAwLTExLjIgMS4zLTIyLjIgMy40LTMzLjIgNC4yLTIyLjUgMTMtNDMuMyAyNC02My4yYTE3Mi41IDE3Mi41IDAgMCAxIDQwLjQtNDYuN0EyNTMuMSAyNTMuMSAwIDAgMSA0OTYgMjIwYzE2LjQtMS43IDMzLjQtMS40IDQ5LjktLjhaTTcyMS45IDU4Mi41YzMuNS42IDcgMS41IDEwLjYgMS44LS41IDcuMy41IDE0LjQgMS42IDIxLjVhOTggOTggMCAwIDEtMjEuNC05LjggNzIgNzIgMCAwIDAgOS4yLTEzLjVaIiBmaWxsPSIjNTYyMzA2Ii8+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PC9nPjwvZz48L3N2Zz4=",
  mint: "data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA3NjIgNzYyIiBmaWxsPSJub25lIiBzaGFwZS1yZW5kZXJpbmc9ImF1dG8iPjxtZXRhZGF0YSB4bWxuczpyZGY9Imh0dHA6Ly93d3cudzMub3JnLzE5OTkvMDIvMjItcmRmLXN5bnRheC1ucyMiIHhtbG5zOnhzaT0iaHR0cDovL3d3dy53My5vcmcvMjAwMS9YTUxTY2hlbWEtaW5zdGFuY2UiIHhtbG5zOmRjPSJodHRwOi8vcHVybC5vcmcvZGMvZWxlbWVudHMvMS4xLyIgeG1sbnM6ZGN0ZXJtcz0iaHR0cDovL3B1cmwub3JnL2RjL3Rlcm1zLyI+PHJkZjpSREY+PHJkZjpEZXNjcmlwdGlvbj48ZGM6dGl0bGU+QWR2ZW50dXJlcjwvZGM6dGl0bGU+PGRjOmNyZWF0b3I+TGlzYSBXaXNjaG9mc2t5PC9kYzpjcmVhdG9yPjxkYzpzb3VyY2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL3d3dy5maWdtYS5jb20vY29tbXVuaXR5L2ZpbGUvMTE4NDU5NTE4NDEzNzg4MTc5NjwvZGM6c291cmNlPjxkY3Rlcm1zOmxpY2Vuc2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLzwvZGN0ZXJtczpsaWNlbnNlPjxkYzpyaWdodHM+UmVtaXggb2Yg4oCeQWR2ZW50dXJlcuKAnSAoaHR0cHM6Ly93d3cuZmlnbWEuY29tL2NvbW11bml0eS9maWxlLzExODQ1OTUxODQxMzc4ODE3OTYpIGJ5IOKAnkxpc2EgV2lzY2hvZnNreeKAnSwgbGljZW5zZWQgdW5kZXIg4oCeQ0MgQlkgNC4w4oCdIChodHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLyk8L2RjOnJpZ2h0cz48L3JkZjpEZXNjcmlwdGlvbj48L3JkZjpSREY+PC9tZXRhZGF0YT48bWFzayBpZD0idmlld2JveE1hc2siPjxyZWN0IHdpZHRoPSI3NjIiIGhlaWdodD0iNzYyIiByeD0iMCIgcnk9IjAiIHg9IjAiIHk9IjAiIGZpbGw9IiNmZmYiIC8+PC9tYXNrPjxnIG1hc2s9InVybCgjdmlld2JveE1hc2spIj48cmVjdCBmaWxsPSIjZmZiNDNjIiB3aWR0aD0iNzYyIiBoZWlnaHQ9Ijc2MiIgeD0iMCIgeT0iMCIgLz48cGF0aCBkPSJNMzk2IDE2NC44YTIyNC44IDIyNC44IDAgMCAxIDEwNC44IDQyLjRjNi4yIDQuOSAxMi41IDkuNCAxOCAxNWEyMjUuNCAyMjUuNCAwIDAgMSA3MS44IDE0OSA1OC41IDU4LjUgMCAwIDEgNTAuOSA0Mi4yIDcxIDcxIDAgMCAxLTI3LjYgNzYuNWMtMTEgNy43LTI0LjUgMTItMzggMTEuNy01IDAtMTAtMS42LTE1LTEuOC0xLjkgMi4yLTMuMyA0LjktNC44IDcuM0EyMjMuMyAyMjMuMyAwIDAgMSAzODkgNjA5LjhjLTExIC43LTIxLjkgMi0zMyAuN2EyMjMuNyAyMjMuNyAwIDAgMS0xNzguOC0zNDIuM0EyMjMuNCAyMjMuNCAwIDAgMSAzNTIgMTYzLjVjMTQuNi0xLjQgMjkuNC0uMyA0NCAxLjNaIiBmaWxsPSIjMDAwIi8+PHBhdGggZmlsbC1ydWxlPSJldmVub2RkIiBjbGlwLXJ1bGU9ImV2ZW5vZGQiIGQ9Ik00OTguOCAyMTMuMkEyMTYgMjE2IDAgMCAwIDM2MyAxNjljLTEzLS4yLTI2LjIgMS42LTM5IDRhMjE4IDIxOCAwIDAgMC0xMTMuNiAzNjUuNSAyMTguNSAyMTguNSAwIDAgMCAyNjAuNCA0MC4yYzM1LTE4LjggNjQuMi00Ny4zIDg0LjQtODEuNWwtMy0xLjZjLTIuOC0xLjQtNS43LTMtOC01LTIuMi0yLS4zLTUuOCAyLjctNC43IDEuNS43IDMgMS42IDQuNCAyLjRhNTUgNTUgMCAwIDAgNTkuNi0zLjYgNjQuNSA2NC41IDAgMCAwIDI1LTY5LjggNTMuMSA1My4xIDAgMCAwLTI0LTMxIDUyLjYgNTIuNiAwIDAgMC00Ny0yLjhjLTEuNi44LTMuNCAxLjUtNSAxLjMtMi41LS4yLTIuOC00LjItLjYtNS4yIDgtNCAxNi41LTUuNiAyNS40LTYuNGEyMTcgMjE3IDAgMCAwLTcyLTE0Ni40Yy00LjQtNC04LjctOC4xLTEzLjktMTEuM1ptMTA3LjYgMTk2LjJjMi0xLjIgMS4zLTUuMS0xLjQtNS0yIDAtNC4yLjgtNi4yIDEuNmwtMS40LjRhOTUuMSA5NS4xIDAgMCAwLTI1LjUgMTIuNGMtMi4yIDItMi4yIDQuNC4xIDYuMmE5MiA5MiAwIDAgMCA1LjIgMi44IDM2IDM2IDAgMCAxIDEzIDkuMmMtLjIgMS45LTIgMy40LTMuNCA0LjVsLS4yLjJjLTMuOSAzLTguOCA1LTEzLjYgNy0yLjUgMS00LjkgMi03LjEgMy4xLTEuNy44LTIuNiAyLjItMS42IDMuOSAxIDIgMy4yIDEuMSA1IC41bC42LS4yIDUuNC0yLjNjNS40LTIuMyAxMS00LjUgMTUuNC04IDIuNy0yLjEgNS4xLTUuMSA1LjQtOC43LS41LTMuNC0yLjctNS43LTUuMy03LjhhODMgODMgMCAwIDAtMTEuNi03LjJsLTEuMS0uNmM1LjQtMyAxMC44LTUuNiAxNi42LTcuN2w1LTEuN2E1MiA1MiAwIDAgMCA2LjctMi42WiIgZmlsbD0iI2VjYWQ4MCIvPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PHBhdGggZD0iTTM4MC4yIDQ0Ny4yYTU1LjIgNTUuMiAwIDAgMSA2MSA0NS41IDU1IDU1IDAgMSAxLTYxLTQ1LjVaIiBmaWxsPSIjMDAwIi8+PHBhdGggZD0iTTM3OC4yIDQ1My4zYTQ5LjQgNDkuNCAwIDAgMSA1NyA1OC4yIDQ5LjMgNDkuMyAwIDEgMS01Ny01OC4yWiIgZmlsbD0iI2ZmZiIvPjxwYXRoIGQ9Ik01OTAgNDc1YzEzLS43IDI3LTEuNCAzOS44IDEuNCAyLjIuNiAzIDEuMyAyLjMgMy43LTIgMS43LTYgMy4zLTYuOCA2IDAgNiA5IDYgOS43IDEwLjktLjMgMy0yLjQgMy4zLTUgMy4xLTcuNi0uNi0xNS4zLTEuMi0yMy0xLjQtMTYgMC0zMi0uMi00OCAuOS03LjYuNy0xNS4yLjYtMjIuOCAxLjItMTEgMS0yMi4xIDEuMy0zMy4xIDMuMy0yLjcuNS01LjUgMS4xLTguMiAxLTItMS4yLTMuMS01LjUtLjYtNi44IDUuMy0zIDExLjMtNSAxNy4yLTYuOCAxNS01IDMwLjctOC4zIDQ2LjItMTEuNyAxMC43LTIuNCAyMS41LTMuNyAzMi4zLTQuOVpNNDA1LjQgNDc5LjdhMjAuMiAyMC4yIDAgMSAxIDQuNSAzOS41IDIwLjEgMjAuMSAwIDAgMS00LjUtMzkuNVoiIGZpbGw9IiMwMDAiLz48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48cGF0aCBkPSJNNDU2IDM4MC40YzIuMy0uMSAyLjkgMS43IDIuNyAzLjYtLjUgNC43LS44IDkuOC0yLjQgMTQuMi0xLjMuNC0yLjYuNi00IC45LTEuMS00LjggMC0xMC4zLjctMTUuMS40LTEuNy44LTMuOSAzLTMuNlpNNDc2LjggMzg2LjZjMCAzLjMtLjQgNi40LS43IDkuNiA0MS43LjUgODMuMy40IDEyNSAuOCAyLjIgMCA0IC44IDYgMS42LS43IDEuNS0uMyAzLjgtMi4zIDQtOCAxLjQtMTYuNi42LTI0LjggMS0xNy4zLjYtMzQuNyAxLTUyIDEuNS0xNyAuMi0zNCAxLjItNTEgMS40LTMuNC40LTYuMS0yLjctNy4zLTUuNSAwLTQuNCAxLTkuMSAyLTEzLjUgMS40LTIuNCAzLTEuNiA1LS45Wk00MzkuOCAzOTIuMmMwIDQuOSAwIDEwLjgtMi4yIDE1LjItMy4zIDEuNS03LjIgMS44LTEwLjYgMi41bC03NyAxNGMtNC4yLjgtOC43IDIuMi0xMyAyLjEtMi42LS41LTMuMy0zLjctLjktNSAzLjItMS40IDctMS43IDEwLjQtMi42bDg3LjItMjAuMyAxLjMtNS43YzEuNi0uMiAzLjItLjIgNC44LS4yWiIgZmlsbD0iIzAwMCIvPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjxwYXRoIGQ9Ik01MTkgNTcyLjdjMTIuMy4yIDI0LjUgMiAzNiA2LjVhOTIuNiA5Mi42IDAgMCAxIDQzLjggMzVjMS4yIDEuNS44IDMuNSAxIDUuNC03LjMuNS0xNC41IDAtMjEuNy43LjEgNy40IDAgMTQuNC0zLjggMjEtMi4xIDMuOC01LjYgNy4yLTEwLjMgNy4yLTQuNSAwLTguMi0zLjUtMTAuNC03LjFhNDQuMiA0NC4yIDAgMCAxLTQuNC0yMWMtMjUuNCAwLTUwLjguMi03Ni4yLjQtNy40LS4zLTE0LjYuNi0yMiAuNC03LjUtLjItMTQuMi44LTIxLjUtLjggMC0xLjYtLjUtNCAuNi01LjNhMTIzLjMgMTIzLjMgMCAwIDEgODguOS00Mi40WiIgZmlsbD0iIzAwMCIvPjxwYXRoIGQ9Ik01MDkgNTc5LjVjNy0uNiAxNC0uNSAyMSAwYTg5IDg5IDAgMCAxIDQ4LjcgMjAuOGMtMTEuMy40LTIyLjUuNi0zMy43LjYtMzEgMS4xLTYyIC44LTkzIDEuOCA2LjItNC4yIDEyLjItOC40IDE4LjktMTEuNyAxMS45LTYgMjQuOC0xMCAzOC0xMS41WiIgZmlsbD0iIzhGMkU0NSIvPjxwYXRoIGQ9Ik01NjkgNjA2LjRjNS4yIDAgMTAuNi0uNiAxNS43IDAgMi40IDIgNC4zIDQuOCA2LjMgNy4xLTUuOS42LTExLjkgMC0xNy43LjgtMS4yIDcuMS0uMyAxNi42LTMuNiAyMy40LTEuMiAyLjctMy4zIDQtNS43IDUuNi0yLjMtMS42LTQuNS0zLTUuNy01LjYtMy40LTYuOC0zLjMtMTUuNy00LTIzLjItNS44LS41LTExLjUgMC0xNy4zLS4xLTMyLjguMi02NS42LjItOTguNC41IDIuMi0yIDQuNi01LjYgNy41LTYuMiAxOC0uOCAzNi0uMyA1NC0xLjEgMTEtLjUgMjItLjEgMzMtLjYgMTItLjMgMjQtLjEgMzYtLjZaIiBmaWxsPSIjNkZBOTQyIi8+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PGcgZmlsbD0iIzAwMCI+PHBhdGggZD0iTTU1OCAyNDhjMzcuNyA1IDc0IDE5LjkgMTA0LjQgNDIuNyA0IDMuMyA4LjMgNi4yIDEyLjIgOS43QTIyMy42IDIyMy42IDAgMCAxIDc0OS43IDQzOGMxIDYuNyAyIDEzLjMgMS41IDIwLjItNC4xIDIuOS04LjIgMS42LTEzIDIuNS01LjguNy0xMC44IDMuMS0xNi4yIDUtMi44LjEtMi43LTItMy42LTQgNy41LTUuMyAxOC4yLTcgMjcuMy03LjhhMjE3LjggMjE3LjggMCAwIDAtNzMuMS0xNDcuNGMtNi02LjEtMTMtMTAuMi0xOS43LTE1LjQtMzIuNy0yMy03Mi0zNi41LTExMS45LTM4LjktMTIuOC0uMi0yNi4xLS42LTM4LjggMS4yYTIxOC4zIDIxOC4zIDAgMCAwLTE0MyA3OC42bC00LTEuNmMuNi0xLjkuNy0zLjYgMi01LjJBMjIzLjYgMjIzLjYgMCAwIDEgNTA0IDI0Ny4zbDEyLjUtMWMxNC0xIDI3LjcgMCA0MS41IDEuN1oiLz48cGF0aCBvcGFjaXR5PSIuMSIgZD0iTTU0MSAyNTIuMmM0MCAyLjQgNzkuMiAxNiAxMTIgMzkgNi42IDUgMTMuNyA5LjIgMTkuNSAxNS4zQTIxNy44IDIxNy44IDAgMCAxIDc0NS43IDQ1NGMtOSAuOS0xOS44IDIuNS0yNy4zIDcuOS0zIDIuMi02LjIgNC41LTkuOCA1LjgtMS41LjctMy4zLTEuMi0zLjItMi43LjMtMy41IDEuNS02LjkgMi0xMC40IDIuMi0xMy45LjYtMjguNC00LjYtNDEuNC01LjUuNC0xMC43LjctMTYtMS05LjgtMi45LTE3LjUtOS4yLTI0LjQtMTYuNS04LjUtOS0xNS41LTE5LjgtMjEuMi0zMC44LTkuNy0xOC43LTE2LjQtMzktMjAuOC01OS42YTE4MCAxODAgMCAwIDEtMzUgMTIuNGMtMzggMTAuMS03Ni4zIDE1LjUtMTE1LjQgMTguOC0xNSAxLTMwIDItNDUgMi0xMy43IDAtMjcuNC0uMS00MS0xLjctOC41LS42LTE2LjUtMi45LTI0LjgtNC43YTIxNy45IDIxNy45IDAgMCAxIDE0My03OC42YzEyLjctMS44IDI2LTEuNCAzOC44LTEuMloiLz48L2c+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PC9nPjwvZz48L3N2Zz4=",
  berry: "data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA3NjIgNzYyIiBmaWxsPSJub25lIiBzaGFwZS1yZW5kZXJpbmc9ImF1dG8iPjxtZXRhZGF0YSB4bWxuczpyZGY9Imh0dHA6Ly93d3cudzMub3JnLzE5OTkvMDIvMjItcmRmLXN5bnRheC1ucyMiIHhtbG5zOnhzaT0iaHR0cDovL3d3dy53My5vcmcvMjAwMS9YTUxTY2hlbWEtaW5zdGFuY2UiIHhtbG5zOmRjPSJodHRwOi8vcHVybC5vcmcvZGMvZWxlbWVudHMvMS4xLyIgeG1sbnM6ZGN0ZXJtcz0iaHR0cDovL3B1cmwub3JnL2RjL3Rlcm1zLyI+PHJkZjpSREY+PHJkZjpEZXNjcmlwdGlvbj48ZGM6dGl0bGU+QWR2ZW50dXJlcjwvZGM6dGl0bGU+PGRjOmNyZWF0b3I+TGlzYSBXaXNjaG9mc2t5PC9kYzpjcmVhdG9yPjxkYzpzb3VyY2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL3d3dy5maWdtYS5jb20vY29tbXVuaXR5L2ZpbGUvMTE4NDU5NTE4NDEzNzg4MTc5NjwvZGM6c291cmNlPjxkY3Rlcm1zOmxpY2Vuc2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLzwvZGN0ZXJtczpsaWNlbnNlPjxkYzpyaWdodHM+UmVtaXggb2Yg4oCeQWR2ZW50dXJlcuKAnSAoaHR0cHM6Ly93d3cuZmlnbWEuY29tL2NvbW11bml0eS9maWxlLzExODQ1OTUxODQxMzc4ODE3OTYpIGJ5IOKAnkxpc2EgV2lzY2hvZnNreeKAnSwgbGljZW5zZWQgdW5kZXIg4oCeQ0MgQlkgNC4w4oCdIChodHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLyk8L2RjOnJpZ2h0cz48L3JkZjpEZXNjcmlwdGlvbj48L3JkZjpSREY+PC9tZXRhZGF0YT48bWFzayBpZD0idmlld2JveE1hc2siPjxyZWN0IHdpZHRoPSI3NjIiIGhlaWdodD0iNzYyIiByeD0iMCIgcnk9IjAiIHg9IjAiIHk9IjAiIGZpbGw9IiNmZmYiIC8+PC9tYXNrPjxnIG1hc2s9InVybCgjdmlld2JveE1hc2spIj48cmVjdCBmaWxsPSIjNWI4Y2ZmIiB3aWR0aD0iNzYyIiBoZWlnaHQ9Ijc2MiIgeD0iMCIgeT0iMCIgLz48cGF0aCBkPSJNMzk2IDE2NC44YTIyNC44IDIyNC44IDAgMCAxIDEwNC44IDQyLjRjNi4yIDQuOSAxMi41IDkuNCAxOCAxNWEyMjUuNCAyMjUuNCAwIDAgMSA3MS44IDE0OSA1OC41IDU4LjUgMCAwIDEgNTAuOSA0Mi4yIDcxIDcxIDAgMCAxLTI3LjYgNzYuNWMtMTEgNy43LTI0LjUgMTItMzggMTEuNy01IDAtMTAtMS42LTE1LTEuOC0xLjkgMi4yLTMuMyA0LjktNC44IDcuM0EyMjMuMyAyMjMuMyAwIDAgMSAzODkgNjA5LjhjLTExIC43LTIxLjkgMi0zMyAuN2EyMjMuNyAyMjMuNyAwIDAgMS0xNzguOC0zNDIuM0EyMjMuNCAyMjMuNCAwIDAgMSAzNTIgMTYzLjVjMTQuNi0xLjQgMjkuNC0uMyA0NCAxLjNaIiBmaWxsPSIjMDAwIi8+PHBhdGggZmlsbC1ydWxlPSJldmVub2RkIiBjbGlwLXJ1bGU9ImV2ZW5vZGQiIGQ9Ik00OTguOCAyMTMuMkEyMTYgMjE2IDAgMCAwIDM2MyAxNjljLTEzLS4yLTI2LjIgMS42LTM5IDRhMjE4IDIxOCAwIDAgMC0xMTMuNiAzNjUuNSAyMTguNSAyMTguNSAwIDAgMCAyNjAuNCA0MC4yYzM1LTE4LjggNjQuMi00Ny4zIDg0LjQtODEuNWwtMy0xLjZjLTIuOC0xLjQtNS43LTMtOC01LTIuMi0yLS4zLTUuOCAyLjctNC43IDEuNS43IDMgMS42IDQuNCAyLjRhNTUgNTUgMCAwIDAgNTkuNi0zLjYgNjQuNSA2NC41IDAgMCAwIDI1LTY5LjggNTMuMSA1My4xIDAgMCAwLTI0LTMxIDUyLjYgNTIuNiAwIDAgMC00Ny0yLjhjLTEuNi44LTMuNCAxLjUtNSAxLjMtMi41LS4yLTIuOC00LjItLjYtNS4yIDgtNCAxNi41LTUuNiAyNS40LTYuNGEyMTcgMjE3IDAgMCAwLTcyLTE0Ni40Yy00LjQtNC04LjctOC4xLTEzLjktMTEuM1ptMTA3LjYgMTk2LjJjMi0xLjIgMS4zLTUuMS0xLjQtNS0yIDAtNC4yLjgtNi4yIDEuNmwtMS40LjRhOTUuMSA5NS4xIDAgMCAwLTI1LjUgMTIuNGMtMi4yIDItMi4yIDQuNC4xIDYuMmE5MiA5MiAwIDAgMCA1LjIgMi44IDM2IDM2IDAgMCAxIDEzIDkuMmMtLjIgMS45LTIgMy40LTMuNCA0LjVsLS4yLjJjLTMuOSAzLTguOCA1LTEzLjYgNy0yLjUgMS00LjkgMi03LjEgMy4xLTEuNy44LTIuNiAyLjItMS42IDMuOSAxIDIgMy4yIDEuMSA1IC41bC42LS4yIDUuNC0yLjNjNS40LTIuMyAxMS00LjUgMTUuNC04IDIuNy0yLjEgNS4xLTUuMSA1LjQtOC43LS41LTMuNC0yLjctNS43LTUuMy03LjhhODMgODMgMCAwIDAtMTEuNi03LjJsLTEuMS0uNmM1LjQtMyAxMC44LTUuNiAxNi42LTcuN2w1LTEuN2E1MiA1MiAwIDAgMCA2LjctMi42WiIgZmlsbD0iIzllNTYyMiIvPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PHBhdGggZD0iTTU1MC4zIDQyNC40YTY1LjcgNjUuNyAwIDAgMSA2OC4yIDQzLjNBNjUgNjUgMCAwIDEgNTk4IDU0MGE2NS40IDY1LjQgMCAxIDEtNDcuNy0xMTUuNloiIGZpbGw9IiMwMDAiLz48cGF0aCBkPSJNNTQ5LjMgNDMwLjNhNTkuNiA1OS42IDAgMSAxIDE1LjEgMTE4LjMgNTkuNiA1OS42IDAgMCAxLTE1LjEtMTE4LjNaIiBmaWxsPSIjZmZmIi8+PHBhdGggZD0iTTM4MS4yIDQ0N0E1NS4zIDU1LjMgMCAwIDEgNDQxIDQ5MmE1NSA1NSAwIDEgMS01OS44LTQ0LjhaIiBmaWxsPSIjMDAwIi8+PHBhdGggZD0iTTM3OC4yIDQ1My4zYTQ5LjEgNDkuMSAwIDAgMSA1Ny4yIDU3LjQgNDkuNCA0OS40IDAgMSAxLTU3LjEtNTcuNFoiIGZpbGw9IiNmZmYiLz48cGF0aCBkPSJNNTI3LjIgNDY2LjJhMjMuOCAyMy44IDAgMSAxIDUuNyA0Ny4xIDIzLjggMjMuOCAwIDAgMS01LjYtNDcuMVpNMzU4LjUgNDgwLjlhMjEuOCAyMS44IDAgMCAxIDI4IDE2LjVBMjEuNyAyMS43IDAgMCAxIDM2OSA1MjNhMjEuOSAyMS45IDAgMCAxLTI0LjYtMTQuMiAyMi4zIDIyLjMgMCAwIDEgMTQuMS0yOFoiIGZpbGw9IiMwMDAiLz48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48cGF0aCBkPSJNNjA3IDM5Ny42YzEuNS0uNCAzLjIuNiA0LjcgMSAwIDEuMi0uMSAyLjQtLjQgMy42LTEuNiAxLjUtMy42IDIuNi01LjQgMy44YTgwMy42IDgwMy42IDAgMCAxLTcwLjQgNDAuNkEyODkuOSAyODkuOSAwIDAgMSA1MDAgNDYyYTUwIDUwIDAgMCAxLTIxIDMuNWMtMy4zLS40LTYuMi0zLTYuMi02LjUgMC00LjIgMy04LjYgNS0xMi4xIDEuMy0yLjcgNC41LTMgNy00LjFsMTExLjctNDEuNWMzLjUtMS4yIDctMi44IDEwLjUtMy43Wk0zMzkgNDMyLjZsOTAgMThjMi4zLjQgNC42LjEgNi45LjUgMi40IDIuMyAzLjYgNi4yIDQuNSA5LjQgMS4yIDQtLjEgOC44LTQgMTEtNCAyLjYtOS44IDIuMS0xNC40IDEuOS04LjgtMS0xNy40LTMuOC0yNS43LTYuOGE0MTggNDE4IDAgMCAxLTU3LTI3Yy0xLjYtLjktMy42LTEuOS00LjgtMy41LS4zLTIuOSAxLjktNC4xIDQuNS0zLjVaIiBmaWxsPSIjMDAwIi8+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PHBhdGggZD0iTTUwNSA2MDkuNmM0LjcgMS4zIDkgNC43IDEyLjIgOC4yIDEuNCAxLjcgMy42IDMuOSAzIDYuMi0uNCAyLjUtMy43IDMtNSAuOGEyNy41IDI3LjUgMCAwIDAtOS40LTguNWMtMi4zLTEuNS02LjgtLjYtNi43LTQuMi41LTMgMy42LTIuOSA2LTIuNVpNNDk4IDYyM2M1IDEuNSA4LjQgNS44IDguOCAxMSAxLjMgMTMuMi05LjQgMjUuOC0yMS44IDI5LjItMTIuNCAzLjctMjguOC0xLTM1LTEzLjItMi41LTQuMi0zLjgtOS4yLTItMTQgMS44LTQgNS44LTUuNiAxMC02IDUtLjYgOS41IDEgMTMuOSAzLjUgMy44LTQgNy43LTcuNiAxMi45LTkuOCA0LTEuOCA5LTIgMTMuMi0uN1oiIGZpbGw9IiMwMDAiLz48cGF0aCBkPSJNNDk5IDYzMGMzLjIgMy41IDIuMiA5LjYuNCAxMy41YTI1LjUgMjUuNSAwIDAgMS0yNiAxNWMtNy4yLTEuMi0xNC4yLTQuMS0xOC4xLTEwLjgtMS40LTIuNi0zLjQtNi42LTItOS40IDIuMi0zLjggOC43LTMuMiAxMi4yLTEuOCAyLjguNyA1LjYgNCA4LjQgMy41IDMuNy0zLjUgNi41LTcuNCAxMS4yLTkuOCA0LjMtMi40IDkuNi0zLjMgMTMuOC0uMVoiIGZpbGw9IiM4RjJFNDUiLz48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48cGF0aCBkPSJNNjA0LjQgNTY4LjRjNC0yLjQgOS40IDAgMTEgNC4yIDEuOCA0LjQtMS44IDkuOS02LjUgMTAuMmE3LjggNy44IDAgMCAxLTgtNC44IDcuOCA3LjggMCAwIDEgMy41LTkuNloiIGZpbGw9IiMwMDAiLz48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48cGF0aCBkPSJNNTMzIDIyOS41YzE4LjktLjcgMzcuOC4zIDU2LjUgMi45IDE1LjIgMiAzMC4yIDQuMiA0NSA4IDExLjggMi43IDIzIDYuMyAzNCAxMSAxMS41IDUuMiAyMi43IDEwIDMzLjYgMTYuNSA2LjcgNC4xIDEzLjIgOC43IDE5LjMgMTMuNyAxNiAxMyAyOSAzMC42IDQwLjMgNDcuOCA5LjQgMTUgMTcuNiAzMC45IDI1IDQ3YTk2Mi43IDk2Mi43IDAgMCAxIDM5IDEwNGMxMCAzMi44IDE3LjIgNjcuMiAxOS4zIDEwMS42LjUgMTMuNy0uOCAyNy43LTQuMiA0MS00LjYgMTYuMi0xMSAzMS44LTE5LjMgNDYuNUE5NS42IDk1LjYgMCAwIDEgODEwIDY4NWMtMS43IDEuNy0zIDMuNy01LjcgMi43LTItLjgtMS4yLTQuMy0xLTUuOSAxLjUtNy4zIDIuMi0xNC41IDIuNS0yMkE4OS45IDg5LjkgMCAwIDEgNzk4IDY3OGMtNiAxMS4yLTEzLjYgMjEuNC0yMi41IDMwLjVhMzMzLjcgMzMzLjcgMCAwIDEtNzAuNCA1Mi42Yy0xNCA4LjQtMjguOCAxNS4yLTQzLjMgMjIuNy0xLjguOS0zLjcgMS01LS43LTEtMS41LS4zLTIuNi4yLTQuMWExNzMuNSAxNzMuNSAwIDAgMCAxMy44LTQ4IDE1Ny4yIDE1Ny4yIDAgMCAxLTMzIDU1LjljLTEuNiAyLTQuNiAzLTYgLjIgMC0zLjIgMS44LTYuNSAyLjctOS42IDEwLTMwLjMgMTYtNjEuNyAxOC42LTkzLjUgMS4xLTkuNiAxLjQtMTkuMyAyLjMtMjkgMS43LTMxLjIgMy42LTYyLjcgMy4zLTk0IDAtMTAgLjItMjAtLjYtMzBhNjE1IDYxNSAwIDAgMC05LTg3LjIgNTkwLjcgNTkwLjcgMCAwIDEtMTc2LjQtNjMuNSAzNTcuNCAzNTcuNCAwIDAgMS01NS42LTM3LjVjLTcuNi02LjQtMTQuOS0xMy4zLTIxLjMtMjAuOWEyOTUuNyAyOTUuNyAwIDAgMC01Mi41IDQ5LjVjLTEuNSAyLTEuNCA1LjItMiA3LjYtMi4yIDEzLjQtNC41IDI2LjgtNi41IDQwLjItNi4zIDQwLjItOS44IDgxLTkuNiAxMjEuOC4yIDQuMi0uNCA4LjYgMS40IDEyLjRhMjE4LjkgMjE4LjkgMCAwIDAgMTI4LjggMTIyLjFjMi4yLjcgMy42IDEuOCA1LjIgMy41LTMuMyA0LjYtOC44IDcuNy0xMy4yIDExLjRhNDA5LjUgNDA5LjUgMCAwIDAtNTggNTdjLTIgMi0zLjIgNS4xLTUuNCA2LjgtOSAuMi0xOC0yLTI3LTIuNy0xMC40LS42LTIwLjgtMi4xLTMxLjItMyAyLjQgOCA2LjMgMTUuNSA5LjUgMjMuMiAxLjcgMi42LTIuNSA2LjMtNSA1YTc1IDc1IDAgMCAxLTIzLTE4Yy0xMi4yLTE0LTIyLjktMzAuMi0yOS40LTQ3LjdhMTk0LjkgMTk0LjkgMCAwIDEtMTEuNS00N2MtLjctNy4zLTEuNy0xNC42LTEuOC0yMmE1MDEuMiA1MDEuMiAwIDAgMSAxMC0xMTAuOGMzLjctMjAuNyA4LjYtNDEgMTQtNjEuNC43LTMgMi41LTYuOCAxLjQtOS44YTE0NiAxNDYgMCAwIDEtNC41LTIyIDEyMiAxMjIgMCAwIDEgMi4yLTM0LjUgMTM2IDEzNiAwIDAgMSAxMS0yOS44IDM4NCAzODQgMCAwIDEgMzMuNi01My4zYzcuMy05LjYgMTUtMTkuMSAyMy40LTI3LjcgOS4yLTkgMTkuNi0xNi43IDMwLjQtMjMuNiAxMS4yLTcuNiAyNi05LjQgMzguOS0xMi4xIDUuNS0xIDEwLjctMyAxNi00LjYgNC0uOCA3LjItMy43IDEwLjktNS42IDExLjUtNi42IDI0LTExLjEgMzcuMS0xMy43IDE0LjUtMi42IDI5LjMtMy40IDQ0LTMuNloiIGZpbGw9IiMwMDAiLz48cGF0aCBkPSJNNTU3IDIzNS4yYzIwLjUgMSA0MC44IDMuNyA2MSA3LjQgMTEuMyAyLjMgMjIuNiA1LjMgMzMuNyA4LjdhMzE5IDMxOSAwIDAgMSAzNy44IDE2LjIgMTUwIDE1MCAwIDAgMSA0MS4yIDMwLjhjMjQuNiAyNi42IDQyIDU5LjcgNTYuMSA5Mi45YTk2NCA5NjQgMCAwIDEgMzMuMyA5MC43QTQ2My42IDQ2My42IDAgMCAxIDgzNyA1NThjMi44IDIxLjMgMy43IDQ1LTIuNCA2NS44QTIyNi4zIDIyNi4zIDAgMCAxIDgxNiA2NjhjLTEuNyAzLTMuOCA2LTYgOC43IDEuMy0xMS4yIDEuNi0yMi41IDEuNS0zMy43LS44LTguNy43LTE3LjMuOC0yNiAxLTguNyAxLTE3LjMuNy0yNiAuMS0yLjgtMy41LTUtNC44LTEuOC0uOSA0LjcgMCAxMC0uNSAxNC44LTEgMTQtMS4yIDI5LTQuMyA0Mi44LTQuNCAyMi41LTE3LjQgNDMtMzMuNCA1OS4yYTM0Mi4zIDM0Mi4zIDAgMCAxLTcxIDUyYy0xMS4yIDYuNS0yMi44IDEyLTM0LjMgMTcuOGEyMTIuNiAyMTIuNiAwIDAgMCAxNC44LTcyLjhjMC0xLjctLjYtMy0xLjEtNC42bC0zLjUuNGMtLjkgMS0xLjIgMi0xLjQgMy4yYTE5Ni4xIDE5Ni4xIDAgMCAxLTE2LjUgNDcuMWMtNC40IDkuMS05LjggMTcuNC0xNS43IDI1LjUgMS44LTYuOCA0LTEzLjUgNS44LTIwLjQgOS40LTM0IDEyLjMtNzEgMTQuNC0xMDYuMi44LTcuMy43LTE0LjcgMS4yLTIyIDEtMTMuMyAxLjEtMjYuNiAxLjUtNDAgLjEtMjUuNC41LTUxLjItMS4zLTc2LjUtLjktMTMuMi0yLjQtMjYuMy0zLjktMzkuNGwtMy44LTI1LjRjOS44IDEuOCAxOS44IDMgMjkuOCAzLjggMy41LjMgNy40IDEgMTAuOC40IDIuNi0xLjcgMi00LjgtMS01LjQtMzIuOC0xLjktNjYtOC44LTk3LjYtMThhNjE2LjMgNjE2LjMgMCAwIDEtOTgtMzcuOWMtMTkuNS05LjctMzktMjAuNS01Ni44LTMzLTE4LjQtMTIuNy0zNy43LTI4LjEtNTAtNDctMS40LTIuMi0zLTEuNi01LjItMS4yLS44IDQuOCAyLjYgNy4yIDUgMTAuOS00LjQgMy42LTkgNy0xMy4zIDEwLjZhMjcxLjIgMjcxLjIgMCAwIDAtNjEuNSA3MC41Yy0uNyAxLjQtMS43IDMtMS43IDQuNi0uNCAyLjMgMy40IDMuNSA0LjUgMS40IDQuNS04LjQgMTAtMTYgMTUuNy0yMy44QTc3MS44IDc3MS44IDAgMCAwIDMxOS44IDU1MmMuMiAzOS42IDQuNyA3OS4zIDEyIDExOC4yLjYgMi41IDIuNiAyIDQuNiAyLjQuNy0xLjkgMS0zLjUuNi01LjUtMy45LTIxLjgtNy4zLTQ0LTktNjYuMS0xLjUtMTEuOC0xLjYtMjMuOC0yLjMtMzUuNkEyMjUuNSAyMjUuNSAwIDAgMCA0NTEgNjgwLjJjLTEwLjcgOC4zLTIxIDE2LjgtMzAuOSAyNmEzOTMuNyAzOTMuNyAwIDAgMC0zOC40IDQyLjNjLTMuOC0uMi03LjUtLjYtMTEuMy0xLjItMTEuOC0xLjYtMjMuNy0yLjItMzUuNS0zLjYtNC0uMS05LjMtMS45LTEyLjguMy0zIDItMS44IDYtLjkgOC44IDIuMSA1LjUgNC43IDEwLjggNyAxNi4yYTk3LjcgOTcuNyAwIDAgMS0yNy0yNy4yYy04LjItMTEuMy0xNS0yMy42LTE5LjQtMzYuOGExOTAuNyAxOTAuNyAwIDAgMS05LjEtMzYuMmMtMi0xNC41LTMtMjkuMS0yLjYtNDMuOC0uNC05LjcuOS0xOS4zIDEuMi0yOSAxLjUtMTkuOCA0LjEtMzkuNSA3LjktNTkgNC4zLTIzLjIgOS40LTQ2LjIgMTUuMy02OSAuNi0yLjggMi4yLTYgMS4yLTguOGExMTIuOCAxMTIuOCAwIDAgMS01LTMxLjJjLjMtMTAuMiAxLjMtMjAuMiA0LjMtMzAgNS4yLTE3LjEgMTQuNC0zMyAyMy45LTQ4YTM2NSAzNjUgMCAwIDEgMzYuOS00OS4xQTE2Ny44IDE2Ny44IDAgMCAxIDM4OSAyNzRjMTIuOS04LjYgMzAtOS41IDQ0LjYtMTMuNy0zLjQgMy40LTYuOSA2LjYtMTAuNCA5LjctMSAxLTIuOCAyLjQtMi42IDQtLjQgMi4yIDIuNyAzIDQuMiAxLjcgNS00LjQgOS44LTguOSAxNC42LTEzLjQgNy02LjYgMTYuMS0xMS4zIDI0LjctMTUuMyAxMy02IDI2LjctOSA0MS0xMC40IDE3LjMtMS4zIDM0LjUtMi4yIDUyLTEuNVoiIGZpbGw9IiNlNWQ3YTMiLz48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48L2c+PC9nPjwvc3ZnPg==",
  sky: "data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA3NjIgNzYyIiBmaWxsPSJub25lIiBzaGFwZS1yZW5kZXJpbmc9ImF1dG8iPjxtZXRhZGF0YSB4bWxuczpyZGY9Imh0dHA6Ly93d3cudzMub3JnLzE5OTkvMDIvMjItcmRmLXN5bnRheC1ucyMiIHhtbG5zOnhzaT0iaHR0cDovL3d3dy53My5vcmcvMjAwMS9YTUxTY2hlbWEtaW5zdGFuY2UiIHhtbG5zOmRjPSJodHRwOi8vcHVybC5vcmcvZGMvZWxlbWVudHMvMS4xLyIgeG1sbnM6ZGN0ZXJtcz0iaHR0cDovL3B1cmwub3JnL2RjL3Rlcm1zLyI+PHJkZjpSREY+PHJkZjpEZXNjcmlwdGlvbj48ZGM6dGl0bGU+QWR2ZW50dXJlcjwvZGM6dGl0bGU+PGRjOmNyZWF0b3I+TGlzYSBXaXNjaG9mc2t5PC9kYzpjcmVhdG9yPjxkYzpzb3VyY2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL3d3dy5maWdtYS5jb20vY29tbXVuaXR5L2ZpbGUvMTE4NDU5NTE4NDEzNzg4MTc5NjwvZGM6c291cmNlPjxkY3Rlcm1zOmxpY2Vuc2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLzwvZGN0ZXJtczpsaWNlbnNlPjxkYzpyaWdodHM+UmVtaXggb2Yg4oCeQWR2ZW50dXJlcuKAnSAoaHR0cHM6Ly93d3cuZmlnbWEuY29tL2NvbW11bml0eS9maWxlLzExODQ1OTUxODQxMzc4ODE3OTYpIGJ5IOKAnkxpc2EgV2lzY2hvZnNreeKAnSwgbGljZW5zZWQgdW5kZXIg4oCeQ0MgQlkgNC4w4oCdIChodHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLyk8L2RjOnJpZ2h0cz48L3JkZjpEZXNjcmlwdGlvbj48L3JkZjpSREY+PC9tZXRhZGF0YT48bWFzayBpZD0idmlld2JveE1hc2siPjxyZWN0IHdpZHRoPSI3NjIiIGhlaWdodD0iNzYyIiByeD0iMCIgcnk9IjAiIHg9IjAiIHk9IjAiIGZpbGw9IiNmZmYiIC8+PC9tYXNrPjxnIG1hc2s9InVybCgjdmlld2JveE1hc2spIj48cmVjdCBmaWxsPSIjOGE2YmZmIiB3aWR0aD0iNzYyIiBoZWlnaHQ9Ijc2MiIgeD0iMCIgeT0iMCIgLz48cGF0aCBkPSJNMzk2IDE2NC44YTIyNC44IDIyNC44IDAgMCAxIDEwNC44IDQyLjRjNi4yIDQuOSAxMi41IDkuNCAxOCAxNWEyMjUuNCAyMjUuNCAwIDAgMSA3MS44IDE0OSA1OC41IDU4LjUgMCAwIDEgNTAuOSA0Mi4yIDcxIDcxIDAgMCAxLTI3LjYgNzYuNWMtMTEgNy43LTI0LjUgMTItMzggMTEuNy01IDAtMTAtMS42LTE1LTEuOC0xLjkgMi4yLTMuMyA0LjktNC44IDcuM0EyMjMuMyAyMjMuMyAwIDAgMSAzODkgNjA5LjhjLTExIC43LTIxLjkgMi0zMyAuN2EyMjMuNyAyMjMuNyAwIDAgMS0xNzguOC0zNDIuM0EyMjMuNCAyMjMuNCAwIDAgMSAzNTIgMTYzLjVjMTQuNi0xLjQgMjkuNC0uMyA0NCAxLjNaIiBmaWxsPSIjMDAwIi8+PHBhdGggZmlsbC1ydWxlPSJldmVub2RkIiBjbGlwLXJ1bGU9ImV2ZW5vZGQiIGQ9Ik00OTguOCAyMTMuMkEyMTYgMjE2IDAgMCAwIDM2MyAxNjljLTEzLS4yLTI2LjIgMS42LTM5IDRhMjE4IDIxOCAwIDAgMC0xMTMuNiAzNjUuNSAyMTguNSAyMTguNSAwIDAgMCAyNjAuNCA0MC4yYzM1LTE4LjggNjQuMi00Ny4zIDg0LjQtODEuNWwtMy0xLjZjLTIuOC0xLjQtNS43LTMtOC01LTIuMi0yLS4zLTUuOCAyLjctNC43IDEuNS43IDMgMS42IDQuNCAyLjRhNTUgNTUgMCAwIDAgNTkuNi0zLjYgNjQuNSA2NC41IDAgMCAwIDI1LTY5LjggNTMuMSA1My4xIDAgMCAwLTI0LTMxIDUyLjYgNTIuNiAwIDAgMC00Ny0yLjhjLTEuNi44LTMuNCAxLjUtNSAxLjMtMi41LS4yLTIuOC00LjItLjYtNS4yIDgtNCAxNi41LTUuNiAyNS40LTYuNGEyMTcgMjE3IDAgMCAwLTcyLTE0Ni40Yy00LjQtNC04LjctOC4xLTEzLjktMTEuM1ptMTA3LjYgMTk2LjJjMi0xLjIgMS4zLTUuMS0xLjQtNS0yIDAtNC4yLjgtNi4yIDEuNmwtMS40LjRhOTUuMSA5NS4xIDAgMCAwLTI1LjUgMTIuNGMtMi4yIDItMi4yIDQuNC4xIDYuMmE5MiA5MiAwIDAgMCA1LjIgMi44IDM2IDM2IDAgMCAxIDEzIDkuMmMtLjIgMS45LTIgMy40LTMuNCA0LjVsLS4yLjJjLTMuOSAzLTguOCA1LTEzLjYgNy0yLjUgMS00LjkgMi03LjEgMy4xLTEuNy44LTIuNiAyLjItMS42IDMuOSAxIDIgMy4yIDEuMSA1IC41bC42LS4yIDUuNC0yLjNjNS40LTIuMyAxMS00LjUgMTUuNC04IDIuNy0yLjEgNS4xLTUuMSA1LjQtOC43LS41LTMuNC0yLjctNS43LTUuMy03LjhhODMgODMgMCAwIDAtMTEuNi03LjJsLTEuMS0uNmM1LjQtMyAxMC44LTUuNiAxNi42LTcuN2w1LTEuN2E1MiA1MiAwIDAgMCA2LjctMi42WiIgZmlsbD0iIzllNTYyMiIvPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PHBhdGggZD0iTTYxNy4yIDQ2OC44YzEuMiAxLjQgMi40IDIuNCAyLjkgNC4yYTY1LjUgNjUuNSAwIDAgMS03OSA3OS42IDY1LjIgNjUuMiAwIDAgMS00OS03MS42Yy42LTMuNCAxLjgtNy4yIDUuNy04IDguNi0xLjYgMTcuNS0xLjQgMjYuMi0yLjRhOTk5IDk5OSAwIDAgMSA3My0yYzYuOC0uNCAxMy41LjQgMjAuMi4yWiIgZmlsbD0iIzAwMCIvPjxwYXRoIGQ9Im02MDcgNDc0LjMgNy41LjNhNTkgNTkgMCAwIDEtMzcuMiA3MC42IDU5LjMgNTkuMyAwIDAgMS03OS02NmMxLjgtLjcgMy43LTEuMyA1LjctMS40IDE2LjktMS40IDMzLjgtMi40IDUwLjgtMy0uNSA1LjItLjIgMTAuNCAyIDE1LjRhMjYuNyAyNi43IDAgMCAwIDE4LjcgMTVjNC45LjkgOS45LjYgMTQuNi0xLjEgOC4yLTIuOCAxNC4zLTEwIDE2LjQtMTguMyAxLTMuOS43LTcuNi42LTExLjVaIiBmaWxsPSIjZmZmIi8+PHBhdGggZD0iTTQzMiA0ODAuN2MyLS4zIDMuOC4zIDUuOC43YTU1IDU1IDAgMSAxLTEwNiAxOC42YzYuNS0zLjMgMTMuMS0zLjggMjAuNC01LjUgMjAuNS00LjIgNDEuMS04LjEgNjEuOC0xMS4zIDYtMSAxMi0yIDE4LTIuNVoiIGZpbGw9IiMwMDAiLz48cGF0aCBkPSJNNDMzLjcgNDg2YTU0LjcgNTQuNyAwIDAgMSAyLjYgMTYgNDkuNiA0OS42IDAgMCAxLTU0LjMgNDguOSA0OS43IDQ5LjcgMCAwIDEtNDQuNC00Ny4zYzE0LjQtMy42IDI5LjEtNi4yIDQzLjctOWEyNC43IDI0LjcgMCAwIDAgMTAuMSAxNiAyNCAyNCAwIDAgMCAzMC0yLjMgMjUgMjUgMCAwIDAgNy4yLTIxLjdsNS4xLS41WiIgZmlsbD0iI2ZmZiIvPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjxwYXRoIGQ9Ik01NDUgMzc4LjVjMjQuNyAxIDQ4IDkgNjkuNSAyMSAyLjIgMS4zIDQuOSAyLjUgNi44IDQuMyAxLjMgMi40LS40IDUuMS0zLjIgNC4yYTIzNC4yIDIzNC4yIDAgMCAwLTUxLTEyYy0yMC40LTIuNC00MC0zLjctNjAuMy0uMS0zLjIuNC02LjkgMi4xLTEwIDEuNi0yLjctMS43LTEuMy02LjEgMS4yLTcuNGE3OC42IDc4LjYgMCAwIDEgNDctMTEuNlpNNDA4IDM5N2MzLjUuNiA2LjYgMS44IDkuNiAzLjdhNTQgNTQgMCAwIDAtLjMgMy42Yy0yLjcuOC01LjUgMS4xLTguMiAxLjRhMTUyIDE1MiAwIDAgMC0zOC45IDkuNyAxNDAuNiAxNDAuNiAwIDAgMC0zNS4xIDE4LjdjLTIuOSAyLTQuMiA0LjgtOC4xIDQuNGwtMS41LTIuNmMuOS0xLjYgMS42LTMuMiAyLjctNC43YTkwIDkwIDAgMCAxIDM4LjYtMjkuM2MxMi43LTUuMiAyNy42LTggNDEuMi01WiIgZmlsbD0iIzAwMCIvPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjxwYXRoIGQ9Ik01MjIuOCA1NjNjMTEgMS40IDIxLjkgNyAyNy4yIDE3YTMxLjQgMzEuNCAwIDAgMSAzLjMgMjEuMiA1My42IDUzLjYgMCAwIDEtMTQuNSAyNy42IDc3IDc3IDAgMCAxLTQ0LjggMjMgOTIuNyA5Mi43IDAgMCAxLTQyLjktMyA3Ny40IDc3LjQgMCAwIDEtMjMuOC0xMyA2Mi4yIDYyLjIgMCAwIDEtMTkuNS0yNS42QTMzIDMzIDAgMCAxIDQwNiA1OTNhMjEgMjEgMCAwIDEgMTIuOC0xNS4zIDM3IDM3IDAgMCAxIDIxLjItMS44YzkgMS4yIDE2LjcgNSAyNC43IDkuMWE3MS42IDcxLjYgMCAwIDEgNTguMS0yMloiIGZpbGw9IiMwMDAiLz48cGF0aCBkPSJNNTE4IDU2OC41YzguOC40IDE3LjQgMy4zIDIzLjcgOS43LTMgMy43LTYuOSA2LjMtMTEgOC41LTEuNy45LTMuNyAxLjctNSAzLTIuNSAzLTMuNyA4LjItNi43IDEwLjUtMy42LTEuMi02LjgtMy45LTEwLTUuOGExNzUuNCAxNzUuNCAwIDAgMS00NCA0LjVjLTExIC4zLTIyLS42LTMzLTIuNC0xLjgtLjMtNC0xLTUuOC0uNC0yLjIgMS41LTQgMy42LTUuOCA1LjRsLTUuNS04LjUtMi43LTEuMmMyLjctNiA4LjQtOS42IDE0LjgtMTAuNGE1NCA1NCAwIDAgMSAzNCA4LjZjMiAxIDMuNiAyLjMgNS44LjkgMi44LTIuMiA1LjEtNSA4LTcuMSAxMi05LjYgMjcuNy0xNiA0My4yLTE1LjJaIiBmaWxsPSIjZmZmIi8+PHBhdGggZD0iTTU0NS4zIDU4My4zYTI5LjIgMjkuMiAwIDAgMSAyLjIgMTcuN2MtMiA5LjUtNyAxNy44LTEzLjkgMjQuNmE3NS4yIDc1LjIgMCAwIDEtNDEuNiAyMC43IDg4LjggODguOCAwIDAgMS0zNC0xLjcgNzAuNiA3MC42IDAgMCAxLTM3LjYtMjQgMzguOCAzOC44IDAgMCAxLTkuMy0yM2MyLjYgMi43IDMuOCA2LjMgNi4zIDkgNC4yIDMuMyA3LjctMi4xIDEwLjUtNC43YTIxOC42IDIxOC42IDAgMCAwIDgwLjItMS4yYzMuNyAxLjUgOC40IDYgMTIuNyA1IDYtMi4zIDYtMTEuOSAxMi4zLTEzLjZhNDIuNyA0Mi43IDAgMCAwIDEyLjItOC44WiIgZmlsbD0iIzhGMkU0NSIvPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjxwYXRoIGZpbGwtcnVsZT0iZXZlbm9kZCIgY2xpcC1ydWxlPSJldmVub2RkIiBkPSJNNTc3IDQxNi4xYTc5LjkgNzkuOSAwIDAgMSAzOSAxNDEgNzkuNiA3OS42IDAgMCAxLTkyLjUgNi40IDgwIDgwIDAgMCAxLTM4LjItNjkuM2MtNS01LjMtMTAuNy05LjYtMTguMy05LjctNy44LjEtMTQuMyA1LjctMTcuMiAxMi42LjcgNi43IDEuNSAxMy4zLjYgMjBhNjkuOCA2OS44IDAgMCAxLTEzNS44IDE1LjMgNjkuNyA2OS43IDAgMCAxIDIxLTc1LjcgNzEgNzEgMCAwIDEgNDYuNC0xNi44IDY5LjggNjkuOCAwIDAgMSA2NSA0Ny40YzQuOS01LjcgMTEuMy0xMCAxOS0xMCA3LjQtLjMgMTQuMiAyLjYgMTkuNyA3LjMgMS43LTguNyAzLjgtMTcgOC0yNWE4MCA4MCAwIDAgMSA4My4zLTQzLjVabS0yNS41IDcuOGE3Mi40IDcyLjQgMCAwIDEgODUuOSA4MCA3Mi43IDcyLjcgMCAxIDEtODUuOS04MFptLTE0Ny40IDI4YTYyLjYgNjIuNiAwIDEgMC0zNy45IDExOC45YzE1LjUgMy40IDMyLjEgMS4zIDQ1LjktNi43YTYzLjMgNjMuMyAwIDAgMCAzMC00MS45IDYyLjcgNjIuNyAwIDAgMC0zOC03MC40WiIgZmlsbD0iIzAwMCIvPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjxnIGZpbGw9IiMwMDAiPjxwYXRoIGQ9Ik00NTMuMiAyMjEuNmMyLjItLjMgNS0xIDcgLjIgMS4yIDEuNCAxLjQgMy4yLjIgNC43LTEuOCAyLjEtNC4yIDMuOC02LjQgNS41YTc1LjggNzUuOCAwIDAgMC05LjMgOSAzODcuOCAzODcuOCAwIDAgMSAxMjkuMy03LjdjMjkuMSAzLjIgNTkuMiA5LjYgODYgMjEuNyAxNC41IDYuNiAyOSAxNS4zIDM5LjkgMjcuMWE1MiA1MiAwIDAgMSAxNC43IDMxLjhjNCAuOCA4IDEuNiAxMS41IDRBNTEgNTEgMCAwIDEgNzQzIDM0MGExNTkgMTU5IDAgMCAxIDExLjMgNDQuN2MxLjQgMTQuMiAyLjIgMjguNCAxLjQgNDIuNy0uOCA5LjUtMS4zIDE5LTMgMjguNS0uMiAxLjMtLjMgMi41LTEuOCAzLTYuNy43LTE0LjQuNy0yMC43IDMuMi05IDMuNS0xNy42IDcuMi0yNS43IDEyLjMtMS4zLjctMyAyLTQuNSAxLjdhMyAzIDAgMCAxLTIuMy00LjVjMi41LTUuNCA1LjctMTAuNSA4LjctMTUuOC02IDIuNy0xMi4xIDUuMS0xNy43IDguNi0xLjctMS4yLTMuNC0yLjEtMy42LTQuNS0uOC0xMC40LS42LTIxLTEuNi0zMS40LTEuNC0xLjMtMy0yLjQtNC42LTMuNWExNjcgMTY3IDAgMCAxLTE4LjEtMTMuOWMtMS42LTEuNC0zLTMtNC01YTIzOC42IDIzOC42IDAgMCAxLTIwLTc0LjhjLTcuOSAwLTE1LjUtLjYtMjMuMy0xLjYgMiAxLjggNC44IDMuNSA1LjYgNi4yLS42IDIuNC0yLjUgMy00LjUgMy45YTEzOSAxMzkgMCAwIDEtNTEuNiA4LjNjLTI4LjItLjMtNTYuNC02LjUtODIuNC0xNy4zIDMuNSA0IDcgNy45IDExLjIgMTEuMyAxLjUgMS40IDMuNiAyLjkgNC40IDQuOC0uNCAyLjgtMi40IDQuMi01LjIgMy45LTE3LjUtMS42LTM0LjYtNS01Mi04LjMgMCA1LjkgMS4zIDExLjYgMS42IDE3LjUtLjUgMi0zIDIuNC00LjYgMS40LTEuNS0xLTIuOC0yLjItNC0zLjQtOS04LjYtMTcuNy0xNy0yNS40LTI2LjYtMS40LTEuNS0yLjctMy43LTQuOC0zLjktNy41LTEtMTUuMi0yLjMtMjIuOC0yLjUtNC0uMy04LjEgMi41LTExLjcgNC4xLTQgMi4yLTguNyAzLjktMTIuMiA2LjgtMy44IDQuNi03IDkuOS0xMC4zIDE0LjlhMyAzIDAgMCAxLTEuOCAxLjQgNDAuNyA0MC43IDAgMCAxLTIyLjQtMTFBNzQgNzQgMCAwIDEgMzAzIDMxMGMtLjYtMi0xLjMtNC45LjktNi4yIDEuOC0xLjIgNC41LjMgNi4zIDEgNi40IDMuMSAxMi4zIDYuNiAxOS4zIDguM2EzMiAzMiAwIDAgMS0yLTE4LjkgNjUuOCA2NS44IDAgMCAxIDI0LjQtNDAuM2MzLTIuMyA2LjQtNSAxMC02LjIgMi45LTEgNS4yIDEuNiA0LjYgNC4zLTEuMyA1LjMtMy42IDEwLjMtNSAxNS42YTE4NSAxODUgMCAwIDEgNDAtMjkuMiAxODIgMTgyIDAgMCAxIDUxLjctMTYuOFoiLz48cGF0aCBkPSJNNzEyLjMgNDcyLjNjMi4yLTEuMiA0LjcgMS4zIDMuNyAzLjUtMS42IDEuOC00IDMtNi4xIDQuMS02LjEgMy4zLTEyIDYuOC0xNy45IDEwLjRsLTIuNy0xLjFjLjItMS4zIDAtMi45IDEuMS0zLjggMy0yLjYgNy00LjQgMTAuNC02LjYgMy45LTIuMSA3LjYtNC42IDExLjUtNi41WiIvPjwvZz48cGF0aCBkPSJNNDUwLjEgMjI4Yy01LjIgNC44LTEwIDkuNS0xMy44IDE1LjQtLjggMS4yLTEgMi40LS43IDMuOCAxLjkgMS44IDMuNyAxIDYgLjYgNDAuNS0xMC41IDgzLjctMTMgMTI1LjQtOS41IDI5LjUgMi44IDU5LjkgOC44IDg3LjIgMjAuNWExMjcuOCAxMjcuOCAwIDAgMSAzOC4xIDIzLjlBNTEgNTEgMCAwIDEgNzA4IDMwOWMuNyAyLjkuMSA2LjcgMS43IDkuMyAxLjQgMi40IDQgMS42IDYuMyAyIDUgLjIgOS44IDQgMTMgNy43YTc3IDc3IDAgMCAxIDEzLjUgMjcuNWMzLjkgMTMuMSA2IDI2LjkgNyA0MC41IDEgMTkuMy43IDM4LjctMi4xIDU3LjktNi42LjgtMTIuOS45LTE5LjIgMy4yLTcuNCAxLjgtMTQuMyA1LjktMjEuMiA5LjEgMi0zLjcgNC40LTcuNCA2LTExLjNhNiA2IDAgMCAwIDAtNC44Yy0yLTEuNi00LTEtNi4xLS4yLTUuNSAyLjItMTAuOCA0LjctMTYgNy4zLTEtMTAuMi0uOS0yMS0xLjgtMzEuMS0yLjQtMy02LjItNC43LTkuMi03LTUuOC00LjEtMTIuMy04LjMtMTcuMS0xMy41YTI5MiAyOTIgMCAwIDEtMTUtNDIuNiAxNzEuNyAxNzEuNyAwIDAgMS01LjctMzVjLTEtMS40LTMuNC0yLTUtMi05LS4zLTE4LjMtLjQtMjctMi4zLTIuNC0uNS00LjUtLjgtNi4xLTIuNi0zLjUtMy4yLTYuMy03LjQtMTAuMi0xMC0zLS42LTQuNCAyLjMtMi42IDQuNiA2LjMgNi44IDEyLjkgMTMuMyAxOS45IDE5LjMtMTUgNS43LTMyIDcuNi00OC4xIDcuNi0zMC0uNy02MC4xLTcuNi04Ny40LTIwLjMtMi40LTEtMy44LTEtNiAuNC0xLjMgMi41LjIgNCAxLjcgNiA0LjYgNS41IDkuOCAxMC43IDE0LjggMTUuOC0xNS0xLjUtMzAuMS00LjUtNDUtNy4yLTIuOS0uNS01LjktLjItNyAyLjktMSA0LjEgMCA5IC42IDEzLjItNy41LTcuNS0xNS4yLTE1LTIxLjktMjMuMi01LjMtNi40LTEwLjQtMTMtMTUuNC0xOS42LTEtMS4xLTIuNi0yLjktNC4yLTIuMy0yIC42LTIuMiAzLTEuMiA0LjYgMiAzIDQuNSA1LjkgNi42IDguOS02LTEuMy0xMi0xLjQtMTgtMi4yLTIuNC0uMi00LjQtLjctNi42LjQtNy40IDMuNC0xNC43IDcuMS0yMS44IDExLjEtNC4yIDQuMy03LjIgMTAuMS0xMC43IDE1LTYtMS4yLTExLjctNC4xLTE2LjItOC40YTY2LjcgNjYuNyAwIDAgMS0xNi4yLTI3LjJjNi43IDMuMSAxNC40IDcuNiAyMS45IDcuOCAyLjIgMCA1IC4yIDYuMy0yIDEuMi0xLjgtLjQtMy0xLjMtNC40LTMuNC00LjItMy40LTEwLjEtMy0xNS4zQTYyIDYyIDAgMCAxIDM2MCAyNTVjLTIgNi40LTQuNiAxMy4zLTUgMjAtLjIgMy4xIDMuMyA0LjIgNS4yIDIuMmExODUuMyAxODUuMyAwIDAgMSA0Mi4zLTMyLjhjMTUtOCAzMS0xMyA0Ny43LTE2LjRaIiBmaWxsPSIjNmE0ZTM1Ii8+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PC9nPjwvZz48L3N2Zz4=",
  peach: "data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA3NjIgNzYyIiBmaWxsPSJub25lIiBzaGFwZS1yZW5kZXJpbmc9ImF1dG8iPjxtZXRhZGF0YSB4bWxuczpyZGY9Imh0dHA6Ly93d3cudzMub3JnLzE5OTkvMDIvMjItcmRmLXN5bnRheC1ucyMiIHhtbG5zOnhzaT0iaHR0cDovL3d3dy53My5vcmcvMjAwMS9YTUxTY2hlbWEtaW5zdGFuY2UiIHhtbG5zOmRjPSJodHRwOi8vcHVybC5vcmcvZGMvZWxlbWVudHMvMS4xLyIgeG1sbnM6ZGN0ZXJtcz0iaHR0cDovL3B1cmwub3JnL2RjL3Rlcm1zLyI+PHJkZjpSREY+PHJkZjpEZXNjcmlwdGlvbj48ZGM6dGl0bGU+QWR2ZW50dXJlcjwvZGM6dGl0bGU+PGRjOmNyZWF0b3I+TGlzYSBXaXNjaG9mc2t5PC9kYzpjcmVhdG9yPjxkYzpzb3VyY2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL3d3dy5maWdtYS5jb20vY29tbXVuaXR5L2ZpbGUvMTE4NDU5NTE4NDEzNzg4MTc5NjwvZGM6c291cmNlPjxkY3Rlcm1zOmxpY2Vuc2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLzwvZGN0ZXJtczpsaWNlbnNlPjxkYzpyaWdodHM+UmVtaXggb2Yg4oCeQWR2ZW50dXJlcuKAnSAoaHR0cHM6Ly93d3cuZmlnbWEuY29tL2NvbW11bml0eS9maWxlLzExODQ1OTUxODQxMzc4ODE3OTYpIGJ5IOKAnkxpc2EgV2lzY2hvZnNreeKAnSwgbGljZW5zZWQgdW5kZXIg4oCeQ0MgQlkgNC4w4oCdIChodHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLyk8L2RjOnJpZ2h0cz48L3JkZjpEZXNjcmlwdGlvbj48L3JkZjpSREY+PC9tZXRhZGF0YT48bWFzayBpZD0idmlld2JveE1hc2siPjxyZWN0IHdpZHRoPSI3NjIiIGhlaWdodD0iNzYyIiByeD0iMCIgcnk9IjAiIHg9IjAiIHk9IjAiIGZpbGw9IiNmZmYiIC8+PC9tYXNrPjxnIG1hc2s9InVybCgjdmlld2JveE1hc2spIj48cmVjdCBmaWxsPSIjNWI4Y2ZmIiB3aWR0aD0iNzYyIiBoZWlnaHQ9Ijc2MiIgeD0iMCIgeT0iMCIgLz48cGF0aCBkPSJNMzk2IDE2NC44YTIyNC44IDIyNC44IDAgMCAxIDEwNC44IDQyLjRjNi4yIDQuOSAxMi41IDkuNCAxOCAxNWEyMjUuNCAyMjUuNCAwIDAgMSA3MS44IDE0OSA1OC41IDU4LjUgMCAwIDEgNTAuOSA0Mi4yIDcxIDcxIDAgMCAxLTI3LjYgNzYuNWMtMTEgNy43LTI0LjUgMTItMzggMTEuNy01IDAtMTAtMS42LTE1LTEuOC0xLjkgMi4yLTMuMyA0LjktNC44IDcuM0EyMjMuMyAyMjMuMyAwIDAgMSAzODkgNjA5LjhjLTExIC43LTIxLjkgMi0zMyAuN2EyMjMuNyAyMjMuNyAwIDAgMS0xNzguOC0zNDIuM0EyMjMuNCAyMjMuNCAwIDAgMSAzNTIgMTYzLjVjMTQuNi0xLjQgMjkuNC0uMyA0NCAxLjNaIiBmaWxsPSIjMDAwIi8+PHBhdGggZmlsbC1ydWxlPSJldmVub2RkIiBjbGlwLXJ1bGU9ImV2ZW5vZGQiIGQ9Ik00OTguOCAyMTMuMkEyMTYgMjE2IDAgMCAwIDM2MyAxNjljLTEzLS4yLTI2LjIgMS42LTM5IDRhMjE4IDIxOCAwIDAgMC0xMTMuNiAzNjUuNSAyMTguNSAyMTguNSAwIDAgMCAyNjAuNCA0MC4yYzM1LTE4LjggNjQuMi00Ny4zIDg0LjQtODEuNWwtMy0xLjZjLTIuOC0xLjQtNS43LTMtOC01LTIuMi0yLS4zLTUuOCAyLjctNC43IDEuNS43IDMgMS42IDQuNCAyLjRhNTUgNTUgMCAwIDAgNTkuNi0zLjYgNjQuNSA2NC41IDAgMCAwIDI1LTY5LjggNTMuMSA1My4xIDAgMCAwLTI0LTMxIDUyLjYgNTIuNiAwIDAgMC00Ny0yLjhjLTEuNi44LTMuNCAxLjUtNSAxLjMtMi41LS4yLTIuOC00LjItLjYtNS4yIDgtNCAxNi41LTUuNiAyNS40LTYuNGEyMTcgMjE3IDAgMCAwLTcyLTE0Ni40Yy00LjQtNC04LjctOC4xLTEzLjktMTEuM1ptMTA3LjYgMTk2LjJjMi0xLjIgMS4zLTUuMS0xLjQtNS0yIDAtNC4yLjgtNi4yIDEuNmwtMS40LjRhOTUuMSA5NS4xIDAgMCAwLTI1LjUgMTIuNGMtMi4yIDItMi4yIDQuNC4xIDYuMmE5MiA5MiAwIDAgMCA1LjIgMi44IDM2IDM2IDAgMCAxIDEzIDkuMmMtLjIgMS45LTIgMy40LTMuNCA0LjVsLS4yLjJjLTMuOSAzLTguOCA1LTEzLjYgNy0yLjUgMS00LjkgMi03LjEgMy4xLTEuNy44LTIuNiAyLjItMS42IDMuOSAxIDIgMy4yIDEuMSA1IC41bC42LS4yIDUuNC0yLjNjNS40LTIuMyAxMS00LjUgMTUuNC04IDIuNy0yLjEgNS4xLTUuMSA1LjQtOC43LS41LTMuNC0yLjctNS43LTUuMy03LjhhODMgODMgMCAwIDAtMTEuNi03LjJsLTEuMS0uNmM1LjQtMyAxMC44LTUuNiAxNi42LTcuN2w1LTEuN2E1MiA1MiAwIDAgMCA2LjctMi42WiIgZmlsbD0iI2VjYWQ4MCIvPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PHBhdGggZD0iTTU1MC4zIDQyNC40YTY1LjkgNjUuOSAwIDAgMSA2MiAzMC40QTY0LjkgNjQuOSAwIDAgMSA1OTggNTQwYTY1LjQgNjUuNCAwIDEgMS00Ny43LTExNS42WiIgZmlsbD0iIzAwMCIvPjxwYXRoIGQ9Ik01NDkuMiA0MzAuM2E1OS43IDU5LjcgMCAxIDEgMTUuMSAxMTguMyA1OS43IDU5LjcgMCAwIDEtMTUtMTE4LjNaIiBmaWxsPSIjZmZmIi8+PHBhdGggZD0iTTUyMS4yIDQ2Ny4zYTIyLjIgMjIuMiAwIDEgMSAxMC44IDQzIDIyLjIgMjIuMiAwIDAgMS0xMC44LTQzWk0zMzMgNDc4LjVjMTQuNC43IDI4LjggMS41IDQzIDMuOSAyMS4xIDMuNCA0Mi45IDkgNjIuMSAxOC40IDIuOSAxLjYgMi41IDMuMyAxLjYgNi4xLTIuNCAwLTQuNC0uMi02LjctMS0xMS4xLTMuNC0yMi41LTUuMy0zNC03LjItMTAuNC0xLjQtMjAuNi0zLjItMzEtMy43LTExLTEtMjEuOS0uNy0zMy0uNi0yLS4xLTUgLjYtNi42LS44LS43LTIuMS44LTQuNyAxLjMtNi44LS45LTEuNi0zLTMuNC0yLjQtNS40IDEtMi40IDMuNC0zIDUuNy0zWiIgZmlsbD0iIzAwMCIvPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjxwYXRoIGQ9Ik01MzEgMzUzLjljMTcgMiAzNCA3LjQgNDguNiAxNi41YTU3IDU3IDAgMCAxIDE4LjMgMTYuOWMuOSAxLjIgMS4yIDMuNS0uMiA0LjMtMS4yIDEuMi0yLjkuNS00LjIgMGExNDMgMTQzIDAgMCAwLTU0LTE1Yy0xMy40LS45LTI4LjItMS00MSAzLjgtMyAxLTUuNiAzLTguNSAzLjgtMS40LjMtMi41LTEtMy0yLjJhMTggMTggMCAwIDEgLjMtMTQuOCAyMyAyMyAwIDAgMSAxMy4zLTEwLjdBNzIuNSA3Mi41IDAgMCAxIDUzMSAzNTRaTTQxNCA0MDhjOC4yIDIuNCAxNC42IDEwLjkgMTMuNiAxOS41LTEuOS42LTMuNiAxLTUuNi43YTEwOCAxMDggMCAwIDAtNDIuOCA1LjljLTE0IDQuNy0yOC41IDExLjYtMzkuNCAyMS44LTEuNCAxLjMtNC4zIDMtNS42LjctMS43LTIuMyAwLTQgMS40LTZhMTI4IDEyOCAwIDAgMSA0OS0zOWM4LjgtMy42IDIwLTYuNSAyOS40LTMuNVoiIGZpbGw9IiMwMDAiLz48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48cGF0aCBkPSJtNTI1IDU2My43IDEuMiAyLjNjLjQgMi43LTIgMy40LTMuOCA0LjRhMTg0IDE4NCAwIDAgMS04NS44IDE3Yy01LS42LTEwLjItLjctMTUtMi0yLjMtMS0yLjYtNC0uMy01LjIgMi43IDAgNS41LjkgOC4yIDEgNy4yIDEgMTQuMy43IDIxLjUuNyAyMi41LS44IDQ1LTYuOCA2NS43LTE1LjUgMi44LTEuMiA1LjItMi42IDguMy0yLjdaIiBmaWxsPSIjMDAwIi8+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PGcgZmlsbD0iIzAwMCI+PHBhdGggZD0iTTQ0MC4yIDE4OS4yYzEuOC0uMSAzLjYtMSA0LjcgMSAxLjYgMiAxLjEgMy40LS42IDVhNjIuMiA2Mi4yIDAgMCAwLTE4LjMgMjkuM2MzMC0xMy4xIDYzLjQtMTkuNiA5Ni0yMSA5LjQtLjcgMTguNi0uNyAyOCAwYTI4MSAyODEgMCAwIDEgODAuNSAxNC44YzE4LjUgNi41IDM3IDE1LjYgNTIgMjguM2E3Ny44IDc3LjggMCAwIDEgMjYuNSAzOS4xYzMuOC0uMiA3LjMtLjQgMTAuNyAxLjYgNy4zIDMuOCAxMi40IDEyIDE2IDE5LjFhMTgyLjQgMTgyLjQgMCAwIDEgMTQuNSA0Ni42YzMuMyAxNy4yIDQuOCAzNC42IDUuOCA1MiAuMSAxMyAuNiAyNi4xLS44IDM5LS40IDQuMy0uMyA4LjctMS4zIDEyLjktMSAzLTQuNCAyLjctNi45IDMtOC4zLjMtMTcuOCAxLjctMjUgNi4yLTEuMyAyLjUtMS41IDUuNi0yLjcgOC4yLTIgMi4zLTQuOCA0LTcuMiA1LjgtNi4zIDQuMy0xMi4zIDkuMS0xOC41IDEzLjUtMS44IDEuMS00LjEgMi43LTYgLjYtMS4zLTEuMi0xLjMtMi41LTEtNC4yIDMuMi0xOS42IDIuOS00MC4yIDIuMi02MCAuMS03LjgtLjktMTUuNC0xLjMtMjMuMmE1My43IDUzLjcgMCAwIDEtMTkuMy01QTc3LjkgNzcuOSAwIDAgMSA2MzQgMzY5Yy02LTExLTkuNC0yMy40LTguMi0zNkExMDEzLjUgMTAxMy41IDAgMCAxIDQ2NiAzNDYuMmMtMTAuOC0uMy0yMS41IDAtMzIuMi0xLTE0LjQtLjYtMjguNi0xLjgtNDIuOC00LTExLjItMS43LTIyLjYtNC0zMy4zLTgtNC45IDUtOCAxMC43LTExLjkgMTYuNS0yLjMgMy41LTQgNy40LTYuMyAxMC43LTEgMS42LTMuMiAxLjgtNC40LjMtMS4yLTIuMy0xLjYtNS4yLTIuMS03LjhhNjEuNiA2MS42IDAgMCAxIDQtMzdjLTIuNC00LjUtNC42LTktNS44LTE0YTYyIDYyIDAgMCAxIDYuNS00NC4zYzkuMy0xNy44IDI0LjktMzIuNSA0MS42LTQzLjRhMTgyLjIgMTgyLjIgMCAwIDEgNjEtMjVaIi8+PHBhdGggZD0iTTM0MC41IDMyMS4yYzMuMSA0LjMgNy4yIDcuMiAxMS44IDkuNy01IDYuNi05LjYgMTMuNS0xNCAyMC41LTEuMi05LTEuNS0xNy44IDEuMi0yNi42bDEtMy42Wk03MTguMiA0ODAuNmMyIDEuMSAxLjYgMy4zIDAgNC42LTggNi44LTE2LjQgMTMtMjUgMTktMS41IDEtMy4yIDItNC42LjItMS44LTEuNyAwLTMuMyAxLjMtNC41IDMuNy0zIDcuOC01LjUgMTEuNi04LjQgNC0yLjkgNy45LTYuMiAxMS44LTkuMiAxLjYtMSAzLTIuMyA1LTEuN1oiLz48L2c+PHBhdGggZD0iTTQzNiAxOTYuMWE2MyA2MyAwIDAgMC0xNS40IDI3Yy0uMyAyLTEuMyA0LjctLjIgNi41IDEuNS44IDMgMS4yIDQuNiAxLjcgNDEuOC0xOSA4OC41LTI0LjUgMTM0LTIxLjUgMjkgMi4yIDU4LjQgOC4zIDg1LjEgMjAuMSAxNS4yIDYuOCAzMC40IDE2IDQyIDI4YTYzLjcgNjMuNyAwIDAgMSAxOCAzM2wxLjggMS4zYzQuMS0uNyA3LjYtMS44IDExLjUuNCA2LjQgMy43IDEwLjggMTEuNSAxNCAxOGExOTguNyAxOTguNyAwIDAgMSAxNC40IDUwLjRjMiAxMi42IDMuNSAyNS4zIDQgMzggLjEgOCAuOSAxNiAuNiAyNC0uNCAxMC41LS42IDIxLTEuOCAzMS40LTcuOC4zLTE1LjIgMS0yMi42IDMuNy0yLjggMS02LjQgMi4yLTguNCA0LjUtMS41IDIuNy0yIDYtMyA5TDY5MyA0ODcuMmMxLjYtOS4zIDEuNC0xOC43IDIuMS0yOC4yLjUtOS40LS42LTE4LjYtLjctMjgtLjItNS40LS4yLTEwLjctLjgtMTYtLjUtNC43LS41LTktMi0xMy41LTUuNy0uOC0xMS4yLTEtMTYuNi0zLjJhNzAuNiA3MC42IDAgMCAxLTM3LTM0LjIgNTIgNTIgMCAwIDEtNS41LTM0LjdjLTIuNi0zLjQtNy4zLTIuMi0xMC45LTEuN0E5NjQuNSA5NjQuNSAwIDAgMSA0NDcgMzQwYy0xMC0uMS0yMC0uNS0zMC0xLjQtMTctMS41LTM0LjYtMy42LTUxLTguNmE1NyA1NyAwIDAgMS0xNy04IDQ3LjcgNDcuNyAwIDAgMS0xMi43LTQzYzMtMTYgMTIuNi0zMC41IDIzLjktNDEuOGExNjUgMTY1IDAgMCAxIDc1LjctNDFaIiBmaWxsPSIjYWZhZmFmIi8+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PC9nPjwvZz48L3N2Zz4=",
  lime: "data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA3NjIgNzYyIiBmaWxsPSJub25lIiBzaGFwZS1yZW5kZXJpbmc9ImF1dG8iPjxtZXRhZGF0YSB4bWxuczpyZGY9Imh0dHA6Ly93d3cudzMub3JnLzE5OTkvMDIvMjItcmRmLXN5bnRheC1ucyMiIHhtbG5zOnhzaT0iaHR0cDovL3d3dy53My5vcmcvMjAwMS9YTUxTY2hlbWEtaW5zdGFuY2UiIHhtbG5zOmRjPSJodHRwOi8vcHVybC5vcmcvZGMvZWxlbWVudHMvMS4xLyIgeG1sbnM6ZGN0ZXJtcz0iaHR0cDovL3B1cmwub3JnL2RjL3Rlcm1zLyI+PHJkZjpSREY+PHJkZjpEZXNjcmlwdGlvbj48ZGM6dGl0bGU+QWR2ZW50dXJlcjwvZGM6dGl0bGU+PGRjOmNyZWF0b3I+TGlzYSBXaXNjaG9mc2t5PC9kYzpjcmVhdG9yPjxkYzpzb3VyY2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL3d3dy5maWdtYS5jb20vY29tbXVuaXR5L2ZpbGUvMTE4NDU5NTE4NDEzNzg4MTc5NjwvZGM6c291cmNlPjxkY3Rlcm1zOmxpY2Vuc2UgeHNpOnR5cGU9ImRjdGVybXM6VVJJIj5odHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLzwvZGN0ZXJtczpsaWNlbnNlPjxkYzpyaWdodHM+UmVtaXggb2Yg4oCeQWR2ZW50dXJlcuKAnSAoaHR0cHM6Ly93d3cuZmlnbWEuY29tL2NvbW11bml0eS9maWxlLzExODQ1OTUxODQxMzc4ODE3OTYpIGJ5IOKAnkxpc2EgV2lzY2hvZnNreeKAnSwgbGljZW5zZWQgdW5kZXIg4oCeQ0MgQlkgNC4w4oCdIChodHRwczovL2NyZWF0aXZlY29tbW9ucy5vcmcvbGljZW5zZXMvYnkvNC4wLyk8L2RjOnJpZ2h0cz48L3JkZjpEZXNjcmlwdGlvbj48L3JkZjpSREY+PC9tZXRhZGF0YT48bWFzayBpZD0idmlld2JveE1hc2siPjxyZWN0IHdpZHRoPSI3NjIiIGhlaWdodD0iNzYyIiByeD0iMCIgcnk9IjAiIHg9IjAiIHk9IjAiIGZpbGw9IiNmZmYiIC8+PC9tYXNrPjxnIG1hc2s9InVybCgjdmlld2JveE1hc2spIj48cmVjdCBmaWxsPSIjM2RkYzg0IiB3aWR0aD0iNzYyIiBoZWlnaHQ9Ijc2MiIgeD0iMCIgeT0iMCIgLz48cGF0aCBkPSJNMzk2IDE2NC44YTIyNC44IDIyNC44IDAgMCAxIDEwNC44IDQyLjRjNi4yIDQuOSAxMi41IDkuNCAxOCAxNWEyMjUuNCAyMjUuNCAwIDAgMSA3MS44IDE0OSA1OC41IDU4LjUgMCAwIDEgNTAuOSA0Mi4yIDcxIDcxIDAgMCAxLTI3LjYgNzYuNWMtMTEgNy43LTI0LjUgMTItMzggMTEuNy01IDAtMTAtMS42LTE1LTEuOC0xLjkgMi4yLTMuMyA0LjktNC44IDcuM0EyMjMuMyAyMjMuMyAwIDAgMSAzODkgNjA5LjhjLTExIC43LTIxLjkgMi0zMyAuN2EyMjMuNyAyMjMuNyAwIDAgMS0xNzguOC0zNDIuM0EyMjMuNCAyMjMuNCAwIDAgMSAzNTIgMTYzLjVjMTQuNi0xLjQgMjkuNC0uMyA0NCAxLjNaIiBmaWxsPSIjMDAwIi8+PHBhdGggZmlsbC1ydWxlPSJldmVub2RkIiBjbGlwLXJ1bGU9ImV2ZW5vZGQiIGQ9Ik00OTguOCAyMTMuMkEyMTYgMjE2IDAgMCAwIDM2MyAxNjljLTEzLS4yLTI2LjIgMS42LTM5IDRhMjE4IDIxOCAwIDAgMC0xMTMuNiAzNjUuNSAyMTguNSAyMTguNSAwIDAgMCAyNjAuNCA0MC4yYzM1LTE4LjggNjQuMi00Ny4zIDg0LjQtODEuNWwtMy0xLjZjLTIuOC0xLjQtNS43LTMtOC01LTIuMi0yLS4zLTUuOCAyLjctNC43IDEuNS43IDMgMS42IDQuNCAyLjRhNTUgNTUgMCAwIDAgNTkuNi0zLjYgNjQuNSA2NC41IDAgMCAwIDI1LTY5LjggNTMuMSA1My4xIDAgMCAwLTI0LTMxIDUyLjYgNTIuNiAwIDAgMC00Ny0yLjhjLTEuNi44LTMuNCAxLjUtNSAxLjMtMi41LS4yLTIuOC00LjItLjYtNS4yIDgtNCAxNi41LTUuNiAyNS40LTYuNGEyMTcgMjE3IDAgMCAwLTcyLTE0Ni40Yy00LjQtNC04LjctOC4xLTEzLjktMTEuM1ptMTA3LjYgMTk2LjJjMi0xLjIgMS4zLTUuMS0xLjQtNS0yIDAtNC4yLjgtNi4yIDEuNmwtMS40LjRhOTUuMSA5NS4xIDAgMCAwLTI1LjUgMTIuNGMtMi4yIDItMi4yIDQuNC4xIDYuMmE5MiA5MiAwIDAgMCA1LjIgMi44IDM2IDM2IDAgMCAxIDEzIDkuMmMtLjIgMS45LTIgMy40LTMuNCA0LjVsLS4yLjJjLTMuOSAzLTguOCA1LTEzLjYgNy0yLjUgMS00LjkgMi03LjEgMy4xLTEuNy44LTIuNiAyLjItMS42IDMuOSAxIDIgMy4yIDEuMSA1IC41bC42LS4yIDUuNC0yLjNjNS40LTIuMyAxMS00LjUgMTUuNC04IDIuNy0yLjEgNS4xLTUuMSA1LjQtOC43LS41LTMuNC0yLjctNS43LTUuMy03LjhhODMgODMgMCAwIDAtMTEuNi03LjJsLTEuMS0uNmM1LjQtMyAxMC44LTUuNiAxNi42LTcuN2w1LTEuN2E1MiA1MiAwIDAgMCA2LjctMi42WiIgZmlsbD0iI2YyZDNiMSIvPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PHBhdGggZD0iTTU2MS45IDQyMy4zYzEuOC40IDEuOSAxLjkgMiAzLjUgMCA2LjctMSAxMy40LS44IDIwLjEgOC4zLjYgMTYgMiAyNCA0LjUgMy4yLTcuMSA2LTE0LjQgOC44LTIxLjYgMS0xLjggMS41LTQuMSA0LTMuOCAyLjQuMyAyLjYgMyAxLjggNC44bC05IDIyLjZhNjkuOSA2OS45IDAgMCAxIDE4LjEgMTAuOGM1LTQuNiA5LjctOS40IDE0LjctMTMuOCAxLjYtMS42IDMuMy0xIDUuMy0xLjEtLjIgMiAuMyAzLjYtMS40IDUuMS00LjcgNC44LTkuNyA5LjMtMTQuNiAxMy45YTMwIDMwIDAgMCAxIDYuNyAxNi43Yy43IDkuOS00LjggMTguMi0xMiAyNC40YTc4LjYgNzguNiAwIDAgMS00MC41IDE2LjFjLTE2LjYgMS45LTMzLjguOS00OS41LTVBNTYuNCA1Ni40IDAgMCAxIDQ5NSA1MDRjLTUtNi40LTcuOC0xNC43LTUuNy0yMi44IDIuNC05LjkgOS45LTE3LjMgMTguMy0yMi40IDE0LjgtOSAzMi40LTEyLjEgNDkuNS0xMi4xLjItNi42LjUtMTMuMiAxLjEtMTkuNyAwLTIgMS4yLTQuMyAzLjYtMy43Wk0zNzIgNDQxLjRjMi0uMiAyLjYgMi4yIDMuMSAzLjYgMS4yIDUgMS4zIDEwLjIgMi4yIDE1LjNhOTkgOTkgMCAwIDEgMjUuNy43YzEwLjkgMiAyMiA2IDMwLjEgMTMuOSA1IDQuNiA4LjUgMTEuMiA4LjMgMTguMWEyNyAyNyAwIDAgMS0xMCAxOC41IDY1IDY1IDAgMCAxLTMzIDEzLjcgODQgODQgMCAwIDEtNDcuMy02LjNjLTguNS00LjEtMTctMTEuMi0xOS4yLTIwLjgtMS4zLTUuMiAwLTEwIDItMTQuOC0zLjktMy41LTcuNy03LTExLjUtMTAuNy0uOC0xLTIuNC0yLjItMi0zLjYgMC0yLjYgMy41LTMgNS0xLjQgNCAzLjUgNy43IDcuNCAxMS43IDEwLjkgMy40LTMuNiA3LTYuNiAxMS4xLTkuMmwtOC4yLTE4LjRjLTEuMS0yLjItLjktNC40LS43LTYuOCAxLjIuMiAyLjYuMyAzLjguOCAxLjIgMS4yIDEuOCAzIDIuNiA0LjUgMi41IDUuNyA1LjEgMTEuNCA3LjUgMTcuMiA2LTIuNiAxMi00LjMgMTguMy01LjYtLjQtNS40LTEuNy0xMC42LTItMTYgMC0xLjYuNC00LjEgMi41LTMuNloiIGZpbGw9IiMwMDAiLz48cGF0aCBkPSJNNTM5LjUgNDUzLjdhMTAzIDEwMyAwIDAgMSA0NC4yIDIuNmM5LjUgMyAxOS4yIDcuNSAyNiAxNSA0LjMgNSA3IDExLjEgNiAxNy43LTEuMSA3LjItNS44IDEzLTExLjQgMTcuM2E3My41IDczLjUgMCAwIDEtMzEuMSAxMi44IDEwMS42IDEwMS42IDAgMCAxLTQ3LjctMi42Yy05LjQtMy0xOS03LjgtMjUuNS0xNS41LTQuMy01LTYuOS0xMi40LTQuOS0xOSAxLjYtNi42IDYuNy0xMiAxMi0xNmE3NiA3NiAwIDAgMSAzMi40LTEyLjNaTTM3MS41IDQ2N2MxNS42LTMgMzMtMS44IDQ3LjQgNSA2LjQgMyAxMy40IDguMiAxNS44IDE1LjEgMiA1LjcuMyAxMS44LTMuMyAxNi4zYTQzLjUgNDMuNSAwIDAgMS0xOC42IDEyLjMgODAuNSA4MC41IDAgMCAxLTM5LjggMy44Yy05LTEuMy0xOC40LTQuMy0yNi05LjYtNS4xLTQtOS41LTktOS44LTE1LjktLjItNi42IDMuOS0xMiA4LjctMTYuMWE1OS40IDU5LjQgMCAwIDEgMjUuNi0xMVoiIGZpbGw9IiNmZmYiLz48cGF0aCBkPSJNNTkyLjIgNDY5LjJjMi4yLTEuNiA0LjctLjMgNiAxLjcgMS44IDMgMi4xIDYuNiAyLjUgMTAuMS40IDUuMi44IDEwLjctLjMgMTUuOS0uMyAxLjMtMSAyLjYtMiAzLjUtMyAxLjQtNi45LTEuMy03LjYtNC4yLTItNi4yLTItMTMuMi0xLjQtMTkuNy40LTIuMy42LTUuOSAyLjgtNy4zWk00MTMuMyA0NzYuM2E0IDQgMCAwIDEgNiAyLjRjMS44IDUuMSAxLjkgMTEgMiAxNi4zLS4xIDMuMS0uNCA4LTMuOCA5LjUtMi42IDEtNC42LTEuNC01LjQtMy42YTQ1LjEgNDUuMSAwIDAgMS0xLjUtMTdjLjItMi4zLjQtNi4yIDIuNy03LjZaIiBmaWxsPSIjMDAwIi8+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PHBhdGggZD0iTTQ1MiAzOTUuOWMuNyA0LjYtMS41IDkuMy00LjIgMTNhNDMuOCA0My44IDAgMCAxLTEyLjggMTFjLTcuNyA0LjQtMTYgNy44LTI0LjIgMTAuOWE0MjMuNSA0MjMuNSAwIDAgMS03My41IDE5LjVjLTMuNC41LTcgMS41LTEwLjQgMS0yLS44LTItMi43LTEuMS00LjQgMi4zLTEuOCA1LjUtMi44IDguMi00IDM2LTE0LjYgNzEuOS0yOS40IDEwNy44LTQ0LjEgMy4zLTEuMyA2LjYtMy40IDEwLjItM1pNNDc5IDM5NmwxNDggMjIuOGMyLjYuNCA1LjMuNSA3LjggMS40IDIuNCAxLjEgMS43IDUtMSA1LjItOS42IDEtMTkuMSAxLjgtMjguOCAyLTE1LjQgMC0zMC42LjMtNDYtMS4yLTIwLjktMS42LTQyLjItNC42LTYyLjItMTEtNy0yLjUtMTUtNS41LTIwLjMtMTAuNy0xLjgtMi00LTQuMy0zLjItNy4xIDEuMi0yLjIgMy42LTEuNiA1LjctMS40WiIgZmlsbD0iIzAwMCIvPjwvZz48ZyB0cmFuc2Zvcm09InRyYW5zbGF0ZSgtMTYxIC04MykiPjxwYXRoIGQ9Im01MjUgNTYzLjcgMS4yIDIuM2MuNCAyLjctMiAzLjQtMy44IDQuNGExODQgMTg0IDAgMCAxLTg1LjggMTdjLTUtLjYtMTAuMi0uNy0xNS0yLTIuMy0xLTIuNi00LS4zLTUuMiAyLjcgMCA1LjUuOSA4LjIgMSA3LjIgMSAxNC4zLjcgMjEuNS43IDIyLjUtLjggNDUtNi44IDY1LjctMTUuNSAyLjgtMS4yIDUuMi0yLjYgOC4zLTIuN1oiIGZpbGw9IiMwMDAiLz48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48cGF0aCBkPSJNNTY5IDQxNi4zYzEwLjctLjMgMjEuNCAwIDMyLS4yIDE0LS43IDI4LS40IDQyLS42IDMuOS4yIDktLjEgMTIuMiAyLjQgMi40IDEuNiAyLjIgNS41IDIuNCA4LS4xIDQuNC0uMyA5LjUtMi40IDEzLjQtNSAyLTExLjQgMS4yLTE2LjggMS45LjQgMTIuMyAxLjcgMjQuNiAxLjMgMzYuOC0uNyAxNC0zLjcgMjgtMTAuMyA0MC40LTguMSAxMy0yMCAyNC4zLTMzLjYgMzEuNWE3NyA3NyAwIDAgMS0zMy4zIDcuN2MtNi4zLjItMTIuMS41LTE4LjMtLjgtOS40LTItMTguOC00LjQtMjctMTBBODEuNiA4MS42IDAgMCAxIDQ5MiA1MTZhMTkzLjEgMTkzLjEgMCAwIDEtMTMuMy00My45Yy0uNS0yLjMtMi40LTMuNS00LjMtNC40LTYuNy0zLTE1LS42LTE4LjggNS42LS44IDIuNC0xIDUtMS4yIDcuNi0uNiA3LjYtMi4yIDE1LjMtMy45IDIyLjgtMy4xIDEzLjYtOSAyNi4zLTE2LjggMzcuOGE1MC44IDUwLjggMCAwIDEtMTYuMiAxNC44IDc1LjYgNzUuNiAwIDAgMS0zNC40IDEwLjNjLTcuMi0uMi0xNC4yLS40LTIxLjEtMi41LTUuNS0xLjMtMTAuNS00LjgtMTUuMi04YTU3LjcgNTcuNyAwIDAgMS0xNS4zLTE2LjdjLTUuMy04LjMtOS4zLTE3LjMtMTIuMi0yNi43YTk3LjUgOTcuNSAwIDAgMS01LjItMjguN2MtNC42LjctOS40IDIuMi0xNCAyLTQuNC0uOS01LjMtNy42LTUuNS0xMS4xLjEtMi40LS4xLTYuOCAyLjctNy43IDIxLjYtOS44IDQ0LjQtMTcgNjcuNS0yMi40IDE3LTMuNyAzNC44LTguMyA1Mi4zLTYuNyAxMS4yIDEgMjIuOCA0IDMxLjcgMTEgMy4yIDIuNSA1LjUgNyA5LjQgNy43IDcgMS44IDE0LjUtMS4zIDIwLjktNCAzLjYtMTAgMTAtMTcuMyAxOS0yMi44YTg5LjMgODkuMyAwIDAgMSAyMC44LTguM2MxNi43LTQgMzMuMS00LjYgNTAuMi01LjVaIiBmaWxsPSIjMDAwIi8+PHBhdGggZD0iTTMwNy4xIDQ3OC4yYzEuMi0xLjIgMy40IDAgMi40IDEuNi0xLjIgMS4yLTMuNCAwLTIuNC0xLjZaIiBmaWxsPSIjMDAwIi8+PGVsbGlwc2UgY3g9IjYwNSIgY3k9IjQ1Ny41IiByeD0iMTQiIHJ5PSIxMC41IiBmaWxsPSIjZmZmIi8+PGVsbGlwc2UgY3g9IjQxMSIgY3k9IjQ3Ni4xIiByeD0iMTEiIHJ5PSI4LjEiIGZpbGw9IiNmZmYiLz48L2c+PGcgdHJhbnNmb3JtPSJ0cmFuc2xhdGUoLTE2MSAtODMpIj48cGF0aCBkPSJNODE3IDE1Ny4xYzEwLjUgMS4xIDIyIDIuNyAzMS44IDcuMiAzIDEuNCAzLjcgNS4zLjEgNi41LTkuMSAxLjctMTcuOSAyLjgtMjYuNSA2LjZhNzQuMiA3NC4yIDAgMCAwLTE1LjQgOS4yYzkuMy0uMiAxOC40IDEuMiAyNy41IDIuNyAxNS40IDMuMyAzMS41IDggNDUgMTYuMiAyLjUgMS4zIDMuOCA0LjYgNSA3YTE4MSAxODEgMCAwIDEgMTYgNTQuNWMxIDE3IC44IDM1LjYtNiA1MS41YTQxLjIgNDEuMiAwIDAgMS0xNS42IDE5LjRjLTEuNCAxLjItMy4yLS43LTQtMS44YTE0OC43IDE0OC43IDAgMCAwLTQ2LTQxIDE2MS45IDE2MS45IDAgMCAwLTc3LjItMjMuNiAxNDMgMTQzIDAgMCAxIDM1LjggMTggMTY5IDE2OSAwIDAgMSAyNS40IDIzLjdjMS43IDIgMS4zIDMuMi40IDUuNC0yIC4xLTMuMiAwLTQuOC0xLTYuOS00LjQtMTQtOC40LTIxLjYtMTEuNC0xOC03LjctMzguNi0xMi42LTU4LjItOC4zIDguMSAxNiAxNC42IDMyLjcgMTkuOCA1MCA4LjMgMjcuOCAxNCA1NyAxNC43IDg2LjEgMCA3LS40IDE0LjEtMS4zIDIxLS41IDItMSA2LTMuOSA1LjVhNTQgNTQgMCAwIDAtMzMuNSA0LjhjLjMgMjMtMTEgNDYuMi0yNiA2My4xLTEuNyAyLTMuMyAyLjktNS45IDItMi41LTIuMS4yLTUuMy42LTggMS02LjMgMS4yLTEzIDEuNi0xOS40LS4xLTggLjctMTYgLjItMjQtLjMtNyAwLTE0LS41LTIxLS43LTE0LjYtMS4zLTI5LjUtNC00My45LS4yLTEuMi0xLjUtMS42LTIuNC0yLjJBOTEgOTEgMCAwIDEgNjcxIDM5OWExNTYuOSAxNTYuOSAwIDAgMS0yOC43LTM2LjEgMTgxIDE4MSAwIDAgMS0xMC42IDUyLjljLS43IDEuNS0xLjIgNC0yLjkgNS00IC42LTguOC0xLjktMTIuOC0yLjktNC4xLTEuNC05LTItMTIuOC00LS42LTIuOC0uMy02LS4yLTguOSAxLTE5LjQuNC0zOC44LTMtNTgtMS43LTktMy4xLTE4LjMtNS42LTI3LjIuNiAxNi40LS4zIDMzLTIuMiA0OS4yLTEuNSAxMC0zLjggMjAtNi42IDI5LjgtLjcgMi43LTEuNSA1LjUtMi45IDgtLjkgMS41LTEuOSAyLTMuNyAxLjZhNTA1IDUwNSAwIDAgMC0xNjAtOS4yYy0yLjIuNC0zLjEtMS42LTQtMy4yYTEwMy43IDEwMy43IDAgMCAxLTcuNi01OC4zYy0yLjggOC00LjEgMTYuOS01LjIgMjUuMy0xLjUgMTEuMi4yIDIzIDIuNSAzNCAuMyAxLjUuMiAzIDAgNC41LTE4IDMuNC0zOC4xIDguOC01MyAyMC4yLTEuMiAxLTIuOS41LTMuOC0uNmE3My42IDczLjYgMCAwIDEtMjAtMzguOGMtNC44IDguNC02LjUgMTktOS41IDI4LjItLjkgMi4yLTQuMyAyLjgtNS42LjdhMjUgMjUgMCAwIDEtMi4yLTguMyA2OC44IDY4LjggMCAwIDEgMTYtNTAuMmMyLjItMTcuOCA3LjgtMzQgMTYuOS00OS42YTE5My40IDE5My40IDAgMCAwLTQ2LjYgMTAuOCAyMDcuNyAyMDcuNyAwIDAgMC02MC42IDMxLjRjLTEwLjIgNy4yLTE4LjcgMTUuOS0yNi42IDI1LjQtMS41IDEuOC0zLjIgMi01LjEuNy0uOS0zLjMtLjgtNy0uOC0xMC40YTIxMS40IDIxMS40IDAgMCAxIDEyLjgtNzEuNCAxNjUgMTY1IDAgMCAxIDM2LTU4YzctNyAxNS0xMi41IDIzLjYtMTcuMmE3MyA3MyAwIDAgMC0zOC4yLTEuMmMtMS44LjQtMy4xIDEtNC40LS43LTEuMi0yLjIuNC0zLjcgMS45LTVhNjEuOSA2MS45IDAgMCAxIDIyLjQtMTEuNmMxNS00LjUgMzAuNi01IDQ2LTMuOGExNjkgMTY5IDAgMCAxIDcxLjQgMjMuNiA4OSA4OSAwIDAgMSAzNC45IDM2LjFBMjIzLjUgMjIzLjUgMCAwIDEgNTExIDIxMi40YzIzLjUtMy4yIDQ3LjUtMy40IDcxIDBhMjM0LjcgMjM0LjcgMCAwIDEgOTEuMSAzMS42IDEyMy45IDEyMy45IDAgMCAxIDM5LjUtNTEuNGMxMy45LTExIDI5LjUtMjEgNDYuMy0yNi43YTE0NSAxNDUgMCAwIDEgNTgtOC44WiIgZmlsbD0iIzAwMCIvPjxnIGZpbGw9IiNkYmEzYmUiPjxwYXRoIGQ9Ik04MjAgMTYzLjJjNi41LjUgMTIuNyAyIDE5IDMuNWE5NC43IDk0LjcgMCAwIDAtMTguOCA1LjYgNzcgNzcgMCAwIDAtMjEuMyAxNC41Yy00LjQgMS4zLTkuMyAxLTEzLjggMi4yLTIuNiAxLjYtMi4zIDQuOC45IDUuNCAxMS0xIDIxLjMtMy4yIDMyLTEuNSA5LjcuOCAxOS40IDIuNSAyOC44IDUuMmExMjcgMTI3IDAgMCAxIDI1IDkuMWMyLjQgMS40IDQuOCAyLjMgNiA1IDIuNiA0LjcgNC42IDkuOCA2LjYgMTQuOGEyMDAgMjAwIDAgMCAwLTY3LjQtMTkuMmMtMjQuOC0yLjItNTAuOC0xLjItNzQuMiA4LTMuNCAxLjQtNy4zIDIuNy0xMCA1LjItMS4zIDIuOCAxLjMgNS4zIDQgMy44IDE1LjctOCAzMi44LTExIDUwLjItMTIuMiAzMy42LTEuMyA2OC40IDUuNSA5OC4yIDIxLjIgMS4xLjcgMi4yIDEgMi41IDIuMyAzLjUgMTEuMiA2LjcgMjMuMiA3LjMgMzQuOSAxIDkgMCAxNy44LS44IDI2LjgtMS44IDEyLjYtNS41IDI1LTE1LjMgMzMuOWExNTcuMyAxNTcuMyAwIDAgMC00Mi43LTM4LjkgMTc3IDE3NyAwIDAgMC02Ny43LTI1LjYgMTEyLjIgMTEyLjIgMCAwIDAtMzIuNS0uMmMtMiAuNS00LjQgMi42LTIuOCA0LjggMSAxLjkgMi44IDIgNC44IDIuMyA1LjQuOCAxMC43IDIuMyAxNS44IDQuMWExMjQuNSAxMjQuNSAwIDAgMSA0MS45IDI1LjUgMjE0IDIxNCAwIDAgMC0yMy41LTkgOTIuNSA5Mi41IDAgMCAwLTQ2LjQtMi4xYy0yLjQtNC42LTYuMS03LjktOS4xLTEyLjEtMi4zLTMuNS01LjUtNS44LTguMy04LjlhMTkwLjkgMTkwLjkgMCAwIDAtMzAuMS0yNC41IDk0LjggOTQuOCAwIDAgMSAyMC0zMi45YzExLjUtMTMuMiAyNi0yNCA0MS0zM2ExMzguOCAxMzguOCAwIDAgMSA4MC43LTE4Wk0yODAgMTk3LjdjMTAuNC0xLjIgMjAuMi0uMSAzMC41IDFhMTUzLjkgMTUzLjkgMCAwIDEgNzUuMiAzMS42IDY4LjIgNjguMiAwIDAgMSAyMC4yIDI2LjJjLTI0LjcgNC41LTQ1IDIxLTU5IDQxLjNhMTg5IDE4OSAwIDAgMC01Ni44IDEyLjMgMjE1LjYgMjE1LjYgMCAwIDAtNjAuOSAzMy4xIDE1Ni4zIDE1Ni4zIDAgMCAwLTIwIDE5LjJjMC00LjMuMS04LjYuNi0xMi45LjktNy44IDEtMTUgMy0yMi45IDIuMy0yLjUgNS4yLTQuNyA3LjktNi45IDIyLjUtMTcuNiA1MC0yOC45IDc4LjMtMzIuMiA4LjQtLjggMTYuNy0uNyAyNS0uMyAzLjEtLjEgMi44LTIuNCAyLjctNC43LTMuNS0xLjMtNy0xLjUtMTAuNy0xLjYtMTcuNC0uMi0zNSAyLjktNTEuNSA4LjZhMTU3IDE1NyAwIDAgMC01MC4xIDI4YzYtMjYuOSAxNy4zLTUyLjggMzUuMi03NCA5LTExIDIwLjItMjAgMzMuMi0yNS43IDIuMy0xIDQuNS0xLjggMy43LTUtMS44LTEuOC01LTItNy40LTIuOWE3MS43IDcxLjcgMCAwIDAtMzEtMy44YzkuNi01LjIgMjEuMS03LjYgMzEuOS04LjRaIi8+PHBhdGggZD0iTTYyOC44IDIyOS40YzMzIDExLjUgNjQuMiAzMSA4Ni40IDU4LjQgNSA1LjkgOC4zIDEyLjUgMTEuNiAxOS4zIDkgMTguNiAxNS42IDM4LjUgMjAuNiA1OC40IDQuNCAxNy4zIDcuNiAzNC44IDkuMSA1Mi41IDEgMTIgMS43IDI1LS42IDM2LjhhNjIuMyA2Mi4zIDAgMCAwLTMxLjYgNC4yYy0uNi0yLjctMS01LjUtMi04LjEtMS4yLTIuNi01LjItMi01IDEuMS40IDUgMS44IDkuOSAxLjYgMTVhOTEuMyA5MS4zIDAgMCAxLTE5LjUgNTEuMmMuOS01LjMuOS0xMC44IDEuMS0xNi4xLjMtMTcuNC4zLTM0LjgtLjYtNTItMS4yLTEzLjMtMS4yLTI3LjQtNC42LTQwLjMtMi40LTIuNi02LjQtMy43LTkuMi02YTE0NC43IDE0NC43IDAgMCAxLTM4LjMtNDIuN2MtMi0zLjMtNC4xLTYuNy01LjQtMTAuNC0uNi0zLjUtLjYtNy4xLTEuMS0xMC43LTMtMjItOS44LTQzLjQtMjAuMi02My0zLjUtNi40LTguMi0xMS42LTEzLTE3LTEuMi0xLjYtMi41LTEuMy00LjItMS40bC0xLjMgMi41YzEuNCAzLjkgNC40IDYuMSA3IDkuNCA1LjIgNiA4LjQgMTIuOSAxMS43IDIwIDYgMTMuNCAxMC40IDI3LjYgMTMgNDIgNS4zIDI3LjkgMSA1NS44LTcuOCA4Mi41LTYuMi0xLjYtMTIuMi0zLjYtMTguNC01LjRhMjUxLjggMjUxLjggMCAwIDAtNS44LTgxLjRjLTIuMi0xMS4yLTUuOC0yMi05LjgtMzIuNy0xLTIuNC0yLjctMS44LTQuOC0yLS41IDEuNS0xIDIuOS0uOCA0LjUuNiA1IC45IDEwLjEgMS40IDE1LjIgMS42IDE3LjIuMiAzMy44LTEuMiA1MS0xLjUgMTMtNC4zIDI1LjgtOC4xIDM4LjMtMzUuMi03LjItNzEtMTEuNC0xMDYuOS0xMS44YTE0MS4zIDE0MS4zIDAgMCAxLTMtNDIuNyAxNjIuOCAxNjIuOCAwIDAgMSAyMi41LTc0LjQgMTA5IDEwOSAwIDAgMSAxNC4yLTIwLjljLjctMSAyLjEtMi4zIDEuOS0zLjYgMC0yLjUtMy41LTMuMi01LTEuNGExMTEgMTExIDAgMCAwLTE2IDIzIDE2MyAxNjMgMCAwIDAtMjMuNCA3OS4zIDE0NCAxNDQgMCAwIDAgMy41IDQwLjdjLTYuMiAwLTEyLjUuMS0xOC43LjMtOS4yLjktMTguNCAxLTI3LjYgMi41YTk5LjUgOTkuNSAwIDAgMS03LjgtNTMuNWMxLjQtMTIuNiA0LjItMjUuMSA4LjItMzcuMi42LTIgMi4zLTQuOCAxLjItNi44LTEuNC0yLjEtNC40LTEuNC01LjMuOC0zLjQgNi44LTYuNCAxMy44LTkgMjEtNS44IDE2LjgtMTEuMyAzMy4yLTExLjUgNTEuMi0uMiA5LjQgMSAxOC41IDMgMjcuN2ExMzAuMSAxMzAuMSAwIDAgMC00OSAxOC45IDcwLjYgNzAuNiAwIDAgMS0xNy0zNi4xIDEwNiAxMDYgMCAwIDEgNS01MiAxMTAgMTEwIDAgMCAxIDM1LjgtNTAuNCA3NCA3NCAwIDAgMSAzNS45LTE1LjNjMi4zLS4zIDUuNi4yIDcuNC0xLjYuOS0yLjctLjMtMy41LTIuNC00LjlhMjEwLjQgMjEwLjQgMCAwIDEgNDcuNS0yNC45IDI0OSAyNDkgMCAwIDEgMTY2LjMtMVpNMzI2LjQgMzYyYy0uMSAzLjUuNCA3IDAgMTAuNS0xLjcgNC40LTQuMSA4LjYtNiAxMy0yIDQuMy0yLjkgOC45LTQuNSAxMy4zYTY1IDY1IDAgMCAxIDEwLjUtMzYuOFoiLz48L2c+PC9nPjxnIHRyYW5zZm9ybT0idHJhbnNsYXRlKC0xNjEgLTgzKSI+PC9nPjwvZz48L3N2Zz4=",
};
const AVATAR_KEYS = ["sunny", "mint", "berry", "sky", "peach", "lime"];

/* ===================== 全局状态 ===================== */
const APP = {
  me: "u" + Math.random().toString(36).slice(2, 8),
  room: "",
  role: "",              // host | guest
  mqs: [],               // 每个中转站一条连接，同时挂着，哪条通用哪条（同一房间的人总会落在同一个站）
  seenMid: new Set(),    // 同一条消息从多个中转站重复到达时只处理一次
  midSeq: 0,
  topic: "",
  peers: {},             // 房间里的其他成员：peerId -> {pc, ctl, sigOut, jo, paired, ...}
  pfById: {},            // 每个成员的资料 peerId -> {name, avatar}
  jo: 0,                 // 我的加入顺序（房主 1，之后进来的依次变大）
  hostId: "",            // 当前房主 id（房主退出会自动转让给别人）
  needTimers: {},        // 催对方补传文件的重试定时器
  partials: {},          // 传了一半的歌：id -> {parts, received, ts}，断线后从断点续传
  peerStat: {},          // 对方播放状态：peerId -> {st, trk, ts}，用来提示「缓冲中 / 卡住了」
  latById: {},           // 每个成员的 RTT 延迟（毫秒），成员列表里显示
  statAt: 0,             // 上一次上报播放状态的时间（节流用）
  paired: false,         // 至少有一个人直连成功（多人房间里是「派生值」）
  offset: null,          // 对方时钟 - 我的时钟（毫秒）
  bestRtt: Infinity,
  pingTimer: null,
  helloTimer: null,
  applyRemote: false,
  applyTimer: null,
  remoteBase: null,      // {pos, ts, playing} 漂移校正基准
  lib: [],               // 我的列表（长期保存：自己加过、收到过的歌都在这里）
  tracks: [],            // 一起听歌单（每次进房间从空开始，两端同步，删歌只影响本歌单）
  alias: {},             // 对方的歌曲 id -> 我本地的同一首歌 id
  curId: "",
  stateVer: 0,
  lastBy: "",
  plVer: 0,
  plBy: "",
  pendingTarget: null,   // 远程要我切到某首还没传过来的歌
  pendTs: 0,             // pendingTarget 的记录时间（用来防止歌单还没同步时乱下第一首）
  pendApply: null,       // 音频还没就绪时暂存的 {pos, playing}
  lastStateApplyTs: 0,
  unread: 0,             // 未读消息条数（决定红点）
  shuffle: false,        // 随机播放开关
  shuffleSeed: 0,        // 随机种子（两端用同一个种子洗牌，才能同步）
  shuffleVer: 0,
  repeat: 0,             // 0 顺序（播完最后一首停），1 列表循环，2 单曲循环
  mode: "",              // ""=首页 | solo=单机听歌 | duet=一起听歌
  pf: { name: "", avatar: "" },       // 我的资料（localStorage）
  pls: [],               // 自建歌单 [{id,name,ids}]（仅单机模式用，localStorage）
  plCur: "",             // 当前打开的自建歌单 id
  playQ: [],             // 单机连播队列（歌曲 id，按当前界面顺序）
  playQOn: false,        // 这个队列是不是用户手动定过的（清空后不要自动回退成整个曲库）
  chooseFor: "",         // 正在「加到哪个歌单」的那首歌 id
  plQuery: "",           // 歌单/歌曲搜索词（歌单页签下用来搜歌单名或歌单里的歌）
  pickQuery: "",         // 选歌抽屉的搜索词（往歌单里加歌时用）
  pickFilter: "all",     // 选歌抽屉筛选：all|no(未加入)|yes(已加入)
  plsHomeQ: "",          // 首页「我的歌单」搜索词
  plLimit: 120,          // 长歌单分批渲染：当前已渲染到第几首
  sel: null,             // 批量选择：null=未开，Set=已选歌曲 id
  lrcSize: "m",          // 歌词字号：s|m|l（持久化）
  plTab: "duet",         // 歌单筛选：duet|lib|all|pls|pl|fav|recent|unheard
  plFilter: "all",       // 歌单附加筛选：all|cover|nocover|lrc|nolrc|long
  favTag: "",            // 收藏页分组筛选：""=全部，"#none"=未分组，其它=标签名
  shufflePlayed: new Set(),  // 随机播放本轮已经听过的 trackKey（本轮不重复）
  fadeArmed: false,          // 下一次 playing 才做淡入（切歌时置 true，缓冲恢复时不再淡入）
  played: {},            // 听过历史：trackKey → 最近播放时间戳（localStorage）
  stat: { total: 0, plays: {}, days: {} },  // 听歌统计（本机）：总次数 / 每首次数 / 每日次数
  reorder: false,        // 歌单排序模式（拖动 / 上下移动）
  sendQueue: [],         // 传歌排队 [{t, pid}]（一次只传一首，不并发；按播放顺序排）
  sending: false,        // 当前是否正在传某一首
  sendPaused: false,     // 手动暂停传歌（当前这首歌停在中途，继续时接着传）
  sendDrop: "",          // 正在传的歌 id：播放顺序变了，到了块边界就让路（断点续传）
  curSend: null,         // 当前正在传的 {t, pid}，用于歌单里的传输进度条
  xferOpen: false,       // 传歌队列是否展开
  shareCard: "",         // 最近生成的歌单分享卡片（dataURL）
  shareKind: "",         // 分享卡片类型：pl=歌单，lrc=歌词海报
  posterTpl: 0,          // 歌词海报模板：0 经典 | 1 胶片 | 2 极简
  tg: { total: 0, streak: 0, last: "", days: {}, sessions: 0 },  // 一起听累计统计（本机）
  tgSession: 0,          // 本次一起听秒数
  tgRoom: "",            // 已经计过次数/重置计时的房间
  tgSavedAt: 0,          // 上次写入统计的时间
  sleepEnd: 0,           // 睡眠定时：到这个时间戳自动暂停
  sleepMin: 0,           // 当前选的定时分钟数（0 = 关）
  sleepAfterTrack: false,// 定时到点后：false=渐弱暂停，true=播完当前这首再停
  sleepPending: false,   // 已到点、正在等当前这首播完
  norm: 0,               // 音量均衡：0=关，0.6=轻度，1=标准
  speed: 1,              // 倍速播放（两端同步，持久化）
  hadPeer: false,        // 本房间曾经连上过人（用来判断「对方离线」）
  offlineSince: 0,       // 对方掉线的起始时间
  peerDead: false,       // 对方长时间无响应，已降级为单机播放
  peerDeadAt: 0,         // 开始降级的时间
  bgSince: 0,            // 进入后台的时间（回前台时统一补一次界面）
  chatRecent: [],        // 最近两条聊天，显示在主界面聊天入口下方
  chatMsgs: [],          // 本机聊天记录（持久化，最近 80 条）
  notify: { vib: true, snd: true },  // 新消息震动/提示音开关（持久化）
  needSent: new Set(),   // 已经催过对方补传的歌曲 id
  peerTracks: [],        // 预留
  lrcCache: {},          // 对方发来的歌词原文（本地还没这首歌时先存着）
  lrcIdx: -1,            // 当前高亮到第几行歌词
  hintTimer: null,
  lastWakeTs: 0,         // 上次网络恢复检查时间（防抖）
};

const audio = $("#audio");
audio.setAttribute("playsinline", "true");
try { APP.posterTpl = Number(localStorage.getItem("duet_poster_tpl_v1")) || 0; } catch (e) {}

/* 版本号：每次发版都必须改这一行，设置里会显示，也方便确认是否更新成功 */
const APP_VER = "1.59.0";
window.APP_VER = APP_VER;

/* ===== 连接诊断：保留最近 120 条事件，出问题时可以导出给开发者看 ===== */
const DIAG = {
  items: [],
  push(tag, text) {
    const s = String(text || "");
    const last = this.items[this.items.length - 1];
    if (last && last.text === s && Date.now() - last.ts < 1200) return;
    this.items.push({ ts: Date.now(), tag: tag, text: s });
    if (this.items.length > 120) this.items.splice(0, this.items.length - 120);
    /* 面板正开着就实时刷新，关着就只存档 */
    try {
      if (UI.sheetDiag && UI.sheetDiag.classList.contains("on")) this.render();
    } catch (e) {}
  },
  stamp(ts) {
    const d = new Date(ts), p = (n) => String(n).padStart(2, "0");
    return p(d.getHours()) + ":" + p(d.getMinutes()) + ":" + p(d.getSeconds());
  },
  text() {
    const head = "一起听 v" + APP_VER + " · " + new Date().toLocaleString() +
      " · " + (navigator.onLine ? "在线" : "离线") +
      " · 中转 " + (APP.mqs || []).filter((m) => m.alive()).length + "/" + (APP.mqs || []).length +
      " · 房间 " + (APP.room || "-") + " · 成员 " + memberCount();
    return [head].concat(this.items.map((x) => this.stamp(x.ts) + " [" + x.tag + "] " + x.text)).join("\n");
  },
  render() {
    if (UI.diagLog) UI.diagLog.textContent = this.text();
  },
};
window.DIAG = DIAG;

/* ===== 播放健康度（只在本机统计，不上传）=====
   卡顿究竟卡在哪，靠耳朵猜不出来：音频欠载（waiting/stalled）和主线程被长任务挤住
   是两种完全不同的病，修法也完全不同。这里把两者都记下来，
   设置里的「播放诊断」直接能看到，不用再凭现象猜。 */
const AUD_STAT = {
  wait: 0, stall: 0, err: 0, heal: 0,   // 欠载 / 停顿 / 解码失败 / 自愈重载
  afDuck: 0,                             // 真正压低过几次（短提示不算，见 1.48.0）
  lastWait: 0, lastErr: "",
  tickN: 0, tickHit: 0, tickMax: 0, tickLast: 0,  // 主线程：统计打点与实际间隔的偏差
};
window.AUD_STAT = AUD_STAT;
(function bindAudioStat() {
  try {
    const bump = (k, label) => {
      AUD_STAT[k]++;
      AUD_STAT.lastWait = Date.now();
      /* 前 20 次进诊断日志，再多就是刷屏了 */
      if (AUD_STAT[k] <= 20) {
        DIAG.push("音频", label + " @" + Math.round(audio.currentTime || 0) + "s ready=" + (audio.readyState || 0));
      }
    };
    audio.addEventListener("waiting", () => bump("wait", "waiting（数据没跟上）"));
    audio.addEventListener("stalled", () => bump("stall", "stalled（读盘/网络停住）"));
    audio.addEventListener("error", () => {
      AUD_STAT.err++;
      AUD_STAT.lastErr = "code=" + ((audio.error && audio.error.code) || "?");
      DIAG.push("音频", "加载/解码失败 " + AUD_STAT.lastErr);
    });
  } catch (e) {}
})();

const UI = {
  dotConn: $("#dotConn"),
  txtConn: $("#txtConn"),
  codeWrap: $("#codeWrap"),
  roomCode: $("#roomCode"),
  inpCode: $("#inpCode"),
  cardHome: $("#cardHome"),
  cardConn: $("#cardConn"),
  cardPlayer: $("#cardPlayer"),
  sheetList: $("#sheetList"),
  sheetChat: $("#sheetChat"),
  sheetMembers: $("#sheetMembers"),
  memList: $("#memList"),
  memCount: $("#memCount"),
  whoRow: $("#whoRow"),
  emojiFly: $("#emojiFly"),
  sheetScan: $("#sheetScan"),
  sheetProfile: $("#sheetProfile"),
  sheetChoose: $("#sheetChoose"),
  sheetQr: $("#sheetQr"),
  sheetSound: $("#sheetSound"),
  sheetLook: $("#sheetLook"),
  sheetTpl: $("#sheetTpl"),
  tplBody: $("#tplBody"),
  sheetUpdate: $("#sheetUpdate"),
  updUrl: $("#updUrl"),
  lanHubUrl: $("#lanHubUrl"),
  lanHubStatus: $("#lanHubStatus"),
  lanHubStatusText: $("#lanHubStatusText"),
  lanHubDot: $("#lanHubDot"),
  updAuto: $("#updAuto"),
  updDesc: $("#updDesc"),
  updStatus: $("#updStatus"),
  updVer: $("#updVer"),
  updNotes: $("#updNotes"),
  updSheetStatus: $("#updSheetStatus"),
  updProg: $("#updProg"),
  updProgBar: $("#updProgBar"),
  updNow: $("#updNow"),
  updLater: $("#updLater"),
  sheetDiag: $("#sheetDiag"),
  sheetNet: $("#sheetNet"),
  netGrid: $("#netGrid"),
  netTip: $("#netTip"),
  btnNet: $("#btnNet"),
  btnNetPing: $("#btnNetPing"),
  btnNetDiag: $("#btnNetDiag"),
  sheetInfo: $("#sheetInfo"),
  infoBody: $("#infoBody"),
  sheetQueue: $("#sheetQueue"),
  queueList: $("#queueList"),
  queueCount: $("#queueCount"),
  queueNow: $("#queueNow"),
  nextUp: $("#nextUp"),
  netOffTip: $("#netOffTip"),
  queueClear: $("#queueClear"),
  sheetShare: $("#sheetShare"),
  shareImg: $("#shareImg"),
  btnShareCard: $("#btnShareCard"),
  shareSave: $("#shareSave"),
  togetherChip: $("#togetherChip"),
  listenCard: $("#listenCard"),
  sheetLrc: $("#sheetLrc"),
  fadeChips: $("#fadeChips"),
  chatQuick: $("#chatQuick"),
  btnAlignLag: $("#btnAlignLag"),
  diagLog: $("#diagLog"),
  btnDiag: $("#btnDiag"),
  upTip: $("#upTip"),
  btnSettings: $("#btnSettings"),
  btnResume: $("#btnResume"),
  peerStat: $("#peerStat"),
  peerStatText: $("#peerStatText"),
  btnPeerSync: $("#btnPeerSync"),
  peerMark: $("#peerMark"),
  btnSelect: $("#btnSelect"),
  selBar: $("#selBar"),
  selCount: $("#selCount"),
  selAdd: $("#selAdd"),
  selDel: $("#selDel"),
  selCancel: $("#selCancel"),
  btnSortMenu: $("#btnSortMenu"),
  sortMenu: $("#sortMenu"),
  btnLrcSize: $("#btnLrcSize"),
  updDot: $("#updDot"),
  updStatusText: $("#updStatusText"),
  offlineTip: $("#offlineTip"),
  offlineText: $("#offlineText"),
  xferBar: $("#xferBar"),
  xferText: $("#xferText"),
  btnXferPause: $("#btnXferPause"),
  btnXferMore: $("#btnXferMore"),
  xferList: $("#xferList"),
  chatPeek: $("#chatPeek"),
  chatPeekList: $("#chatPeekList"),
  themeChips: $("#themeChips"),
  bgBox: $("#bgBox"),
  bgDesc: $("#bgDesc"),
  btnBg: $("#btnBg"),
  sndOn: $("#sndOn"),
  sndCall: $("#sndCall"),
  sndNotice: $("#sndNotice"),
  homeAvatar: $("#homeAvatar"),
  homeName: $("#homeName"),
  meAvatar: $("#meAvatar"),
  meName: $("#meName"),
  whoPeers: $("#whoPeers"),
  whoCount: $("#whoCount"),
  profPreview: $("#profPreview"),
  profName: $("#profName"),
  avatarGrid: $("#avatarGrid"),
  chooseList: $("#chooseList"),
  listTitle: $("#listTitle"),
  qrBox: $("#qrBox"),
  qrTip: $("#qrTip"),
  plSearch: $("#plSearch"),
  plsSearch: $("#plsSearch"),
  pickSearch: $("#pickSearch"),
  pickChips: $("#pickChips"),
  plFilterCount: $("#plFilterCount"),
  lobbyBox: $("#lobbyBox"),
  lobbyList: $("#lobbyList"),
  lobbyCount: $("#lobbyCount"),
  topRoomCode: $("#topRoomCode"),
  scanList: $("#scanList"),
  scanTotal: $("#scanTotal"),
  scanPick: $("#scanPick"),
  mask: $("#mask"),
  btnOpenList: $("#btnOpenList"),
  btnOpenChat: $("#btnOpenChat"),
  chatDot: $("#chatDot"),
  listCount: $("#listCount"),
  toast: $("#toast"),
  dotPill: $("#dotPill"),
  pillText: $("#pillText"),
  playlist: $("#playlist"),
  txtListText: $("#txtListText"),
  tipFallback: $("#tipFallback"),
  rowRetryConn: $("#rowRetryConn"),
  tagRole: $("#tagRole"),
  songName: $("#songName"),
  seek: $("#seek"),
  tCur: $("#tCur"),
  bufTag: $("#bufTag"),
  tDur: $("#tDur"),
  btnPlay: $("#btnPlay"),
  lagVal: $("#lagVal"),
  clockVal: $("#clockVal"),
  vol: $("#vol"),
  btnSleep: $("#btnSleep"),
  btnSpeed: $("#btnSpeed"),
  speedChips: $("#speedChips"),
  stage: $("#stage"),
  stageCover: $("#stageCover"),
  stagePh: $("#stagePh"),
  stageName: $("#stageName"),
  stageArtist: $("#stageArtist"),
  stageLyr: $("#stageLyr"),
  stagePeer: $("#stagePeer"),
  stageSeek: $("#stageSeek"),
  stageCur: $("#stageCur"),
  stageDur: $("#stageDur"),
  stagePlay: $("#stagePlay"),
  stageSpeedRow: $("#stageSpeedRow"),
  sndWifiOnly: $("#sndWifiOnly"),
  lyrics: $("#lyrics"),
  chatList: $("#chatList"),
  chatInput: $("#chatInput"),
  verLine: $("#verLine"),
};

if (UI.verLine) UI.verLine.textContent = "一起听 v" + APP_VER;

function setConn(text, state) {
  if (window.DIAG) DIAG.push("状态", text);
  UI.txtConn.textContent = text;
  UI.dotConn.className = "dot" + (state ? " " + state : "");
}
function show(el, yes) { el.classList.toggle("hidden", !yes); }

/* 连接成功后切到主界面，连接页收起 */
function enterMain() {
  show(UI.cardConn, false);
  show(UI.cardPlayer, true);
  try { applyModeChrome(); } catch (e) {}   // 顶栏按钮文案按「房间内 / 首页」刷新
  renderQuickBar();
  if (APP.mode === "solo") { setPill("单机听歌", "ok"); return; }
  setPill(APP.paired ? ("已连接 · " + memberCount() + " 人") : "等待其他人加入",
    APP.paired ? "ok" : "warn blink");
}
function setPill(text, state) {
  if (!UI.pillText) return;
  UI.pillText.textContent = text;
  UI.dotPill.className = "dot" + (state ? " " + state : "");
}

/* ===================== 首页：模式切换 ===================== */
function applyModeChrome() {
  document.body.classList.toggle("mode-solo", APP.mode === "solo");
  document.body.classList.toggle("mode-duet", APP.mode === "duet");
  if (UI.listTitle) UI.listTitle.textContent = APP.mode === "solo" ? "我的音乐" : "歌单";
  syncTabs();
  syncListCount();
  renderProfile();
  renderQuickBar();
  renderPlayModeBtn();       // 进/回播放页时按当前 shuffle / repeat 复原按钮文案
  if (APP.mode === "solo") setPill("单机听歌", "ok");
  /* 房间里把左上角按钮写清楚是「退出」，别让人找不到退路 */
  const _bh = $("#btnBackHome");
  if (_bh) {
    const inRoom = APP.mode === "duet" && !!APP.room;
    _bh.textContent = inRoom ? "‹ 退出" : "‹ 首页";
    _bh.title = inRoom ? "退出一起听房间" : "返回首页";
    _bh.classList.toggle("danger", inRoom);
  }
}
function syncTabs() {
  document.querySelectorAll(".chip[data-tab]").forEach((el) => {
    el.classList.toggle("on", el.getAttribute("data-tab") === APP.plTab);
  });
  /* 同一个搜索框两种用途：歌单页签下搜的是歌单，其它页签搜的是歌 */
  if (UI.plSearch) {
    const ph = APP.plTab === "pls" ? "搜歌单名 / 里面的歌…" : "搜歌名 / 歌手 / 歌词…";
    if (UI.plSearch.placeholder !== ph) UI.plSearch.placeholder = ph;
  }
}
function enterSolo() {
  APP.autoRejoin = false;
  /* 从首页回来时如果歌还在放，保留队列，别让「清空过队列」的状态又被填满 */
  const keepQ = !!(APP.curId && audio.src && !audio.paused);
  APP.mode = "solo";
  APP.plTab = "all";
  APP.plCur = "";
  if (!keepQ) {
    APP.playQ = [];
    APP.playQOn = false;
  }
  APP.reorder = false;
  APP.plQuery = "";
  if (UI.plSearch) UI.plSearch.value = "";
  APP.qQuery = "";
  if ($("#qSearch")) $("#qSearch").value = "";
  show(UI.cardHome, false);
  show(UI.cardConn, false);
  show($("#cardPls"), false);
  show(UI.cardPlayer, true);
  applyModeChrome();
  renderPlaylist();
  toast("单机听歌：点歌就听，按当前列表连播", 3200);
  syncBackGuard();
}
function enterDuet() {
  APP.autoRejoin = false;
  /* 单机还在放就直接进房间的话，两边会一起响。进房间先把本机的声音收干净 */
  if (audio.src) {
    APP.wantPlaying = false;
    try { cancelPendingNext(); } catch (e) {}
    cancelFade();
    try { audio.pause(); } catch (e) {}
    try { applyVol(); } catch (e) {}
  }
  APP.mode = "duet";
  APP.plTab = "duet";
  APP.plCur = "";
  APP.playQ = [];
  APP.playQOn = false;
  APP.reorder = false;
  APP.plQuery = "";
  if (UI.plSearch) UI.plSearch.value = "";
  APP.qQuery = "";
  if ($("#qSearch")) $("#qSearch").value = "";
  resetSessionQueue();
  show(UI.cardHome, false);
  show(UI.cardConn, true);
  show($("#cardPls"), false);
  show(UI.cardPlayer, false);
  show($("#rowGoListen"), false);
  show($("#rowCancelJoin"), false);
  applyModeChrome();
  /* 每次进「一起听」都从干净状态开始：别把上一次的「重连中 / 第 N 次重试」
     和按灰了的按钮带过来 */
  resetConnButtons();
  show(UI.rowRetryConn, false);
  setConn("未连接", "");
  enterList();
  syncBackGuard();
}
function leaveDuet() {
  /* 不再弹原生 confirm：安卓 WebView 里原生弹窗一出现，界面就像卡死了一样；
     按钮本身就写着「退出」，点了就是要走，直接退。 */
  dropRoom();
  return true;
}
/* 建房 / 加入按钮只在「本次连接进行中」临时置灰，防止连点；
   不管成功还是失败都必须放开，否则退房之后再建房就永远点不动了 */
function resetConnButtons() {
  const a = $("#btnCreate"), b = $("#btnJoin");
  if (a) a.disabled = false;
  if (b) b.disabled = false;
}
/* 真正清空房间：先跟其他人打个招呼，再拆连接 */
function dropRoom() {
  /* 散场先记一笔历史，这时候 peers / 队列 还在 */
  try { duetSessionEnd(); } catch (e) {}
  afRelease();
  focusUnduck();
  if (APP.room && APP.mqs.length) {
    /* 房主走的时候顺便指定接任的人，剩下的人就不用猜了 */
    const next = APP.role === "host" ? nextHostId() : "";
    try { publish({ k: "bye", from: APP.me, next: next || undefined }); } catch (e) {}
    if (APP.role === "host") {
      try { publishRaw(LOBBY_TOPIC, JSON.stringify(lobbyPayload("bye"))); } catch (e) {}
    }
  }
  Object.keys(APP.peers).forEach((id) => {
    const p = APP.peers[id];
    p.closing = true;
    try { closePeerConn(p, true); } catch (e) {}
  });
  APP.peers = {};
  APP.pfById = {};
  APP.peerStat = {};
  APP.latById = {};
  APP._seenJoin = {};
  APP.sendQueue = [];
  APP.sending = false;
  APP.sendPaused = false;
  APP.curSend = null;
  APP.xferOpen = false;
  APP.tgRoom = "";
  APP.tgSession = 0;
  try { tgSave(); } catch (e) {}
  APP.hadPeer = false;
  APP.offlineSince = 0;
  APP.roomSince = 0;
  APP.chatRecent = [];
  try { renderChatPeek(); renderXferBar(); renderOfflineTick(); } catch (e) {}
  APP.needTimers = {};
  APP.needSent.clear();
  closeMqs();
  try { closeLobbyClient(); } catch (e) {}
  try { stopLobbyAd(); } catch (e) {}
  clearInterval(APP.helloTimer);
  clearInterval(APP.pingTimer);
  APP.helloTimer = null;
  APP.pingTimer = null;
  APP.room = "";
  /* 作废所有还在路上的「进房尝试」：它们的失败回调不许再动当前状态 */
  APP.roomSeq = (APP.roomSeq || 0) + 1;
  APP.autoRejoin = false;
  try { clearTimeout(_autoRejoinTimer); } catch (e) {}
  _autoRejoinTimer = null;
  APP.duetJoinTs = 0;
  APP.role = "";
  APP.hostId = "";
  APP.jo = 0;
  APP.paired = false;
  clearLastRoom();
  show($("#rowGoListen"), false);
  show($("#rowCancelJoin"), false);
  show(UI.rowRetryConn, false);
  /* 建房 / 加入按钮统一复位：以前只在失败时才放开，成功进过一次房之后
     这两个按钮就永远是灰的 —— 退出房间后再想建房、加房，点了完全没反应。 */
  resetConnButtons();
  setConn("未连接", "");
  setPill("未连接", "");
  renderWho();
  keepQueueToLib();          // 散场前把这次一起听的歌留一份到「我的歌曲」
  resetSessionQueue();
  try { renderDuetSaveTip(); } catch (e) {}
  try { showDuetReport(); } catch (e) {}
}

/* 退出房间前：本机有文件（上传的 / 收到的 / 引用的）的歌，留一份到「我的歌曲」 */
function keepQueueToLib() {
  if (!APP.tracks.length || !APP.lib) return 0;
  let n = 0;
  APP.tracks.forEach((t) => {
    if (!t || !t.id) return;
    if (!(t.blob || t.url || t.ref)) return;
    if (APP.lib.some((x) => x.id === t.id || trackKey(x) === trackKey(t))) return;
    APP.lib.push(t);
    try { saveTrack(t); } catch (e) {}
    n++;
  });
  if (n) toast("已把本次一起听的 " + n + " 首存到「我的歌曲」");
  return n;
}
function goHome() {
  /* 单机听歌时回首页不该把歌掐掉：首页右下角有迷你播放条，点它能回去。
     以前这里是无条件 audio.pause()，而且没清 wantPlaying——
     于是「回首页 → 音乐停 → 再点播放」会撞上一个自相矛盾的状态，按钮像失灵。 */
  const wasInRoom = APP.mode === "duet" && !!APP.room;
  if (wasInRoom && !leaveDuet()) return;
  /* 判据不能看 APP.mode —— 回首页本身就会把 mode 清空，第二次再回首页时它已经是 "" 了。
     于是「播放中 → 回首页 → 进我的歌单 → 从歌单页退出」这一路，退出那一下被判成「没在播」，
     音乐被无条件 pause、wantPlaying 被清、队列也被清空 —— 表现就是「从我的歌单页退出，歌就停了」。
     现在只看「真的在放 / 正打算放」；从房间退出来的那种才必须停干净。 */
  const keepPlaying = !wasInRoom && !!audio.src && (!audio.paused || !!APP.wantPlaying);
  APP.mode = "";
  if (!keepPlaying) {
    APP.playQ = [];
    APP.playQOn = false;
    /* 退出房间 / 本来就没在播：停就停干净，别留下「已经暂停了但还说要播」的尾巴 */
    APP.wantPlaying = false;
    try { cancelPendingNext(); } catch (e) {}
    cancelFade();
    try { audio.pause(); } catch (e) {}
    try { afRelease(); } catch (e) {}
    try { applyVol(); } catch (e) {}
  }
  show(UI.cardHome, true);
  show(UI.cardConn, false);
  show($("#cardPls"), false);
  show(UI.cardPlayer, false);
  document.body.classList.remove("mode-solo", "mode-duet");
  renderProfile();
  try { renderMini(); } catch (e) {}
  try { renderBotBar(); } catch (e) {}
  try { mediaSync(); } catch (e) {}
  syncBackGuard();
}

/* ===== 上次房间：刷新 / 被杀后台后自动回去 ===== */
const ROOM_KEY = "duet_last_room_v1";
function saveLastRoom() {
  try {
    if (!APP.room) return;
    localStorage.setItem(ROOM_KEY, JSON.stringify({ room: APP.room, me: APP.me, ts: Date.now() }));
  } catch (e) {}
}
function clearLastRoom() {
  try { localStorage.removeItem(ROOM_KEY); } catch (e) {}
}
let _autoRejoinTimer = null;
function abortAutoRejoin(msg) {
  APP.autoRejoin = false;
  clearTimeout(_autoRejoinTimer);
  _autoRejoinTimer = null;
  if (APP.mode !== "duet") return;
  try { dropRoom(); } catch (e) {}
  APP.mode = "";
  APP.playQ = [];
  APP.playQOn = false;
  show(UI.cardHome, true);
  show(UI.cardConn, false);
  show($("#cardPls"), false);
  show(UI.cardPlayer, false);
  document.body.classList.remove("mode-solo", "mode-duet");
  renderProfile();
  syncBackGuard();
  if (msg) toast(msg, 3600);
}
function tryAutoRejoin() {
  if (APP.mode || APP.room) return;
  /* 只有「页面刷新」才回到上次的房间。
     App 从桌面图标冷启动（navigation 类型是 navigate）一律回首页——
     否则上次的房间早就散了，用户会卡在一个进不去也退不出的等待界面里。 */
  let navType = "";
  try { navType = (performance.getEntriesByType("navigation")[0] || {}).type || ""; } catch (e) {}
  if (navType !== "reload") { clearLastRoom(); return; }
  let s = null;
  try { s = JSON.parse(localStorage.getItem(ROOM_KEY) || "null"); } catch (e) {}
  if (!s || !s.room || !s.me || Date.now() - Number(s.ts || 0) > 2 * 3600 * 1000) {
    clearLastRoom();
    return;
  }
  APP.me = String(s.me);      // 用回上次的身份，对方看到还是你
  toast("正在回到上次的房间 " + s.room + "…", 2600);
  enterDuet();
  APP.autoRejoin = true;
  UI.inpCode.value = s.room;
  joinRoomByCode();
  /* 兜底：10 秒还没进到房间（房间散了 / 连不上），自动退回首页，绝不把人困住 */
  clearTimeout(_autoRejoinTimer);
  _autoRejoinTimer = setTimeout(() => {
    if (!APP.autoRejoin) return;
    if (APP.paired) { APP.autoRejoin = false; return; }
    abortAutoRejoin("上次的房间已经散了，已帮你回到首页");
  }, 10000);
}

/* ===================== 个人资料（头像 + 用户名） ===================== */
function defaultAvatar() {
  const keys = AVATAR_KEYS.filter((k) => AVATARS[k]);
  if (!keys.length) return "";
  let h = 0;
  for (let i = 0; i < APP.me.length; i++) h = (h * 31 + APP.me.charCodeAt(i)) >>> 0;
  return AVATARS[keys[h % keys.length]];
}
function loadProfile() {
  let p = null;
  try { p = JSON.parse(localStorage.getItem("duet_profile_v1") || "null"); } catch (e) {}
  APP.pf = {
    name: (p && String(p.name || "").slice(0, 12)) || "",
    avatar: (p && String(p.avatar || "")) || "",
  };
  if (!APP.pf.avatar) APP.pf.avatar = defaultAvatar();
}
function saveProfileStore() {
  try {
    localStorage.setItem("duet_profile_v1", JSON.stringify({
      name: APP.pf.name || "", avatar: APP.pf.avatar || "",
    }));
  } catch (e) {}
}
function renderProfile() {
  const myAva = APP.pf.avatar || defaultAvatar();
  if (UI.homeAvatar) UI.homeAvatar.src = myAva;
  if (UI.homeName) UI.homeName.textContent = APP.pf.name || "设置资料";
  if (UI.meAvatar) UI.meAvatar.src = myAva;
  if (UI.meName) UI.meName.textContent = APP.pf.name || "我";
  renderWho();
}
/* 顶栏的成员行：我 + 房间里的另一个人（一起听固定 2 人）+ 人数 */
function renderWho() {
  if (!UI.whoPeers) return;
  const ps = Object.keys(APP.peers).map((id) => APP.peers[id]);
  const n = 1 + ps.length;
  if (UI.whoCount) {
    UI.whoCount.textContent = n + "/" + MAX_MEMBERS;
    UI.whoCount.classList.toggle("full", n >= MAX_MEMBERS);
  }
  UI.whoPeers.innerHTML = ps.map((p) => {
    const pf = peerPfOf(p.id);
    const name = esc(pf.name || "对方");
    const ava = esc(pf.avatar || defaultAvatar());   /* 对方可控字段，进属性前必须转义 */
    const host = p.id === APP.hostId ? '<span class="tag" style="padding:1px 5px;font-size:10px">房主</span>' : "";
    return '<div class="whoItem"><span>' + name + "</span>" + host +
      '<img class="avatar" src="' + ava + '" alt="" /></div>';
  }).join("");
  if (sheetOn("members")) renderMembers();
}
function peerPfOf(id) { return (id && APP.pfById[id]) || { name: "", avatar: "" }; }
function nameOf(id) {
  if (id === APP.me) return APP.pf.name || "你";
  return peerPfOf(id).name || "对方";
}
function peerOnline(p) {
  if (!p || p.closing) return false;
  return !!p.paired || (!!p.lastPong && Date.now() - p.lastPong < 12000);
}
function peerLat(id) {
  const v = APP.latById[id];
  return (typeof v === "number" && isFinite(v)) ? Math.max(0, Math.round(v)) : null;
}
/* 房间成员面板：房主/房员、在线状态、延迟；房主可以在这里移交 */
function renderMembers() {
  if (!UI.memList) return;
  const n = memberCount();
  if (UI.memCount) UI.memCount.textContent = n + "/" + MAX_MEMBERS;
  if (UI.memTip) {
    UI.memTip.textContent = n >= MAX_MEMBERS
      ? "一来齐就满了（一起听只支持两个人）"
      : "一起听只支持两个人：你 + 一位朋友。人来齐了别人就进不来了。";
  }
  const amHost = APP.hostId === APP.me;
  const rows = [{
    id: APP.me, me: true, name: APP.pf.name || "我", ava: APP.pf.avatar || defaultAvatar(),
    host: amHost, online: true, lat: null,
  }];
  peerList().forEach((p) => {
    rows.push({
      id: p.id, me: false, name: peerPfOf(p.id).name || "对方",
      ava: peerPfOf(p.id).avatar || defaultAvatar(),
      host: p.id === APP.hostId, online: peerOnline(p), lat: peerLat(p.id),
    });
  });
  UI.memList.innerHTML = rows.map((r) => {
    const tagHost = r.host ? '<span class="memTag owner">房主</span>' : '<span class="memTag">房员</span>';
    const tagMe = r.me ? '<span class="memTag me">我</span>' : "";
    const lat = r.me ? "本机" : (r.lat == null ? "延迟 —" : "延迟 " + r.lat + "ms");
    const btn = (!r.me && amHost)
      ? '<button class="topBtn memBtn" data-xfer="' + esc(r.id) + '">移交房主</button>' : "";
    return '<div class="memItem"><img class="avatar" src="' + esc(r.ava) + '" alt="" />' +
      '<div class="memMain"><div class="memName">' + esc(r.name) + tagMe + tagHost + "</div>" +
      '<div class="memMeta"><span class="memDot' + (r.online ? "" : " warn") + '"></span>' +
      (r.online ? "在线" : "连接中") + ' · <span class="memLat">' + lat + "</span></div></div>" +
      btn + "</div>";
  }).join("");
  renderTogetherCard();
}
function openMembers() { renderMembers(); openSheet("members"); }

/* ===== 一起听计时 / 连续听歌徽章（只在本机累计，跨房间保留） ===== */
const TOG_KEY = "duet_together_v1";
function tgDay(ts) {
  const d = new Date(ts || Date.now());
  return d.getFullYear() + "-" + String(d.getMonth() + 1).padStart(2, "0") + "-" + String(d.getDate()).padStart(2, "0");
}
function tgLoad() {
  let o = null;
  try { o = JSON.parse(localStorage.getItem(TOG_KEY) || "null"); } catch (e) {}
  if (!o || typeof o !== "object") return;
  const num = (v) => (typeof v === "number" && isFinite(v) && v >= 0 ? Math.floor(v) : 0);
  APP.tg.total = num(o.total);
  APP.tg.streak = num(o.streak);
  APP.tg.sessions = num(o.sessions);
  if (typeof o.last === "string") APP.tg.last = o.last;
  if (o.days && typeof o.days === "object") {
    const out = {};
    Object.keys(o.days).forEach((k) => {
      const v = num(o.days[k]);
      if (v > 0) out[k] = v;
    });
    APP.tg.days = out;
  }
}
function tgSave() {
  try {
    const days = APP.tg.days || {};
    const keys = Object.keys(days).sort();
    if (keys.length > 120) keys.slice(0, keys.length - 120).forEach((k) => { delete days[k]; });
    APP.tgSavedAt = Date.now();
    localStorage.setItem(TOG_KEY, JSON.stringify({
      total: APP.tg.total || 0, streak: APP.tg.streak || 0, last: APP.tg.last || "",
      days: days, sessions: APP.tg.sessions || 0,
    }));
  } catch (e) {}
}
function tgEnsureToday() {
  const today = tgDay();
  if (APP.tg.last === today) return;
  const y = new Date();
  y.setDate(y.getDate() - 1);
  APP.tg.streak = APP.tg.last === tgDay(y) ? (APP.tg.streak || 0) + 1 : 1;
  APP.tg.last = today;
}
function tgNewSession() {
  if (!APP.room || APP.mode !== "duet") return;
  if (APP.tgRoom === APP.room) return;
  APP.tgRoom = APP.room;
  APP.tgSession = 0;
  APP.tg.sessions = (APP.tg.sessions || 0) + 1;
  tgSave();
}
function fmtTogether(sec) {
  sec = Math.max(0, Math.floor(sec || 0));
  if (sec < 60) return sec + " 秒";
  const h = Math.floor(sec / 3600), m = Math.floor((sec % 3600) / 60);
  return h ? h + " 小时" + (m ? " " + m + " 分" : "") : m + " 分";
}
function tgBadges() {
  const t = APP.tg || {};
  const st = t.streak || 0;
  return [
    { n: "首听", on: (t.total || 0) >= 60 },
    { n: "1 小时", on: (t.total || 0) >= 3600 },
    { n: "10 小时", on: (t.total || 0) >= 36000 },
    { n: "100 小时", on: (t.total || 0) >= 360000 },
    { n: "连续 3 天", on: st >= 3 },
    { n: "连续 7 天", on: st >= 7 },
    { n: "连续 30 天", on: st >= 30 },
  ];
}
function renderTogetherChip() {
  if (!UI.togetherChip) return;
  const inRoom = !!(APP.room && APP.mode === "duet");
  UI.togetherChip.classList.toggle("hidden", !inRoom);
  if (!inRoom) return;
  UI.togetherChip.textContent = "🕒 一起听 " + fmtTogether(APP.tgSession);
}
function renderTogetherCard() {
  if (!UI.listenCard) return;
  if (APP.mode !== "duet") { UI.listenCard.classList.add("hidden"); return; }
  UI.listenCard.classList.remove("hidden");
  const badges = tgBadges().map((x) =>
    '<span class="badgeChip' + (x.on ? " on" : "") + '">' + x.n + "</span>").join("");
  UI.listenCard.innerHTML =
    '<div class="listenNums">' +
      "<div><b>" + fmtTogether(APP.tgSession) + "</b><span>本次一起听</span></div>" +
      "<div><b>" + fmtTogether(APP.tg.total) + "</b><span>累计时长</span></div>" +
      "<div><b>" + (APP.tg.streak || 0) + " 天</b><span>连续听歌</span></div>" +
      "<div><b>" + (APP.tg.sessions || 0) + " 次</b><span>一起听次数</span></div>" +
    "</div><div class=\"badgeRow\">" + badges + "</div>";
}
function tgTick() {
  if (UI.togetherChip) UI.togetherChip.classList.toggle("hidden", !(APP.room && APP.mode === "duet"));
  const on = !!(APP.room && APP.mode === "duet" && !audio.paused && !audio.ended &&
    document.visibilityState === "visible");
  if (!on) { renderTogetherChip(); return; }
  tgEnsureToday();
  APP.tgSession = (APP.tgSession || 0) + 1;
  APP.tg.total = (APP.tg.total || 0) + 1;
  const k = tgDay();
  APP.tg.days[k] = (APP.tg.days[k] || 0) + 1;
  if (Date.now() - (APP.tgSavedAt || 0) > 15000) tgSave();
  renderTogetherChip();
}
tgLoad();
setInterval(tgTick, 1000);
window.addEventListener("pagehide", () => { try { tgSave(); } catch (e) {} });
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState === "hidden") { try { tgSave(); } catch (e) {} }
});

/* ===================== 一起听历史 + 共同歌单（v1.22.4） ===================== */
const DUET_HIST_KEY = "duet_duet_hist_v1";
function stripExt(n) { return String(n || "").replace(/\.[a-z0-9]{2,5}$/i, ""); }
function duetHistLoad() {
  let a = [];
  try { a = JSON.parse(localStorage.getItem(DUET_HIST_KEY) || "[]"); } catch (e) {}
  APP.duetHist = (Array.isArray(a) ? a : []).filter((x) => x && x.ts && Array.isArray(x.tracks)).slice(0, 30);
}
function duetHistSave() {
  try { localStorage.setItem(DUET_HIST_KEY, JSON.stringify((APP.duetHist || []).slice(0, 30))); } catch (e) {}
}
/* 散场时记一笔：和谁、听了多久、听了哪些歌（只存歌名，不存音频） */
function duetSessionEnd() {
  /* 退出房间可能被多条路径触发，5 秒内同一场只记一次 */
  if (!APP.room) return;
  if (APP._duetHistAt && Date.now() - APP._duetHistAt < 5000) return;
  APP._duetHistAt = Date.now();
  const tracks = (APP.tracks || []).filter((t) => t && t.name);
  if (!tracks.length) return;
  const peers = Object.keys(APP.pfById || {})
    .map((id) => String((APP.pfById[id] || {}).name || "").trim())
    .filter(Boolean).slice(0, 4);
  const dur = Math.max(0, Math.round((Date.now() - (APP.duetJoinTs || Date.now())) / 1000));
  /* 没人来过、又是秒退的房间不算一次 */
  if (!peers.length && dur < 120) return;
  const rec = {
    ts: Date.now(), room: APP.room || "", dur: dur, peers: peers,
    tracks: tracks.slice(0, 200).map((t) => ({
      n: String(t.name || "").slice(0, 80),
      a: String(t.artist || "").slice(0, 60),
    })),
  };
  APP.duetHist.unshift(rec);
  if (APP.duetHist.length > 30) APP.duetHist.length = 30;
  duetHistSave();
  if (rec.tracks.length >= 2) APP.pendingDuet = rec;
  /* v1.23.0：顺手攒一份本次房间的小报告，散场后弹出来 */
  try {
    const reqs = {};
    tracks.forEach((t) => {
      if (!t || !t.req) return;
      const who = t.reqId === APP.me ? "我" : String(t.req).slice(0, 12);
      reqs[who] = (reqs[who] || 0) + 1;
    });
    APP.lastDuetReport = {
      ts: rec.ts, dur: dur, tracks: rec.tracks.length, peers: peers.slice(), reqs: reqs,
      room: rec.room,
    };
  } catch (e) {}
}
/* 把历史里的歌名对回现在的曲库，存成歌单；能对上几首存几首 */
function duetHistToPl(rec) {
  if (!rec || !Array.isArray(rec.tracks)) return null;
  const ids = [];
  rec.tracks.forEach((x) => {
    const nm = stripExt(x.n).toLowerCase();
    const hit = APP.lib.find((t) => stripExt(t.name).toLowerCase() === nm &&
      (!x.a || !t.artist || String(t.artist).toLowerCase() === String(x.a).toLowerCase())) ||
      APP.lib.find((t) => stripExt(t.name).toLowerCase() === nm);
    if (hit && ids.indexOf(hit.id) < 0) ids.push(hit.id);
  });
  if (!ids.length) return null;
  const d = new Date(rec.ts || Date.now());
  const pl = newPlaylist("一起听 · " + (d.getMonth() + 1) + "/" + d.getDate());
  pl.ids = ids;
  pl.intro = "一起听 " + fmtTogether(rec.dur || 0);
  savePls();
  return pl.id;
}
function renderDuetHist() {
  const box = $("#duetHistBody");
  if (!box) return;
  const list = APP.duetHist || [];
  if (!list.length) {
    box.innerHTML = '<div class="plEmpty">还没有一起听的记录<br>一起听一次就会记在这里</div>';
    return;
  }
  box.innerHTML = list.map((r, i) => {
    const d = new Date(r.ts || Date.now());
    const when = (d.getMonth() + 1) + "月" + d.getDate() + "日 " +
      String(d.getHours()).padStart(2, "0") + ":" + String(d.getMinutes()).padStart(2, "0");
    const peers = (r.peers || []).filter(Boolean).slice(0, 4).join("、") || "对方";
    const tr = r.tracks || [];
    const names = tr.slice(0, 5).map((x) => x.n).join(" / ");
    return '<div class="dhItem"><div class="dhTop"><b>' + esc(when) + "</b><span>" + fmtTogether(r.dur || 0) + "</span></div>" +
      '<div class="dhMeta">和 ' + esc(peers) + " · 房间 " + esc(r.room || "-") + " · " + tr.length + " 首</div>" +
      '<div class="dhMeta">' + esc(names) + (tr.length > 5 ? " …" : "") + "</div>" +
      '<div class="dhBtns"><button class="btn" data-dh="save" data-i="' + i + '">存成歌单</button>' +
      '<button class="btn primary" data-dh="play" data-i="' + i + '">重播这次</button></div></div>';
  }).join("");
}
function playDuetHist(i) {
  const rec = APP.duetHist[i];
  if (!rec) return;
  if (APP.mode === "duet") { hint("正在一起听，先退出房间再重播历史歌单", 3500); return; }
  const pid = duetHistToPl(rec);
  if (!pid) { hint("这次听的歌现在不在曲库里，先把文件加回来", 4000); return; }
  closeSheets();
  if (APP.mode !== "solo") enterSolo();
  openPlaylist(pid);
  renderPlaylist();
  const list = plsTracks(pid);
  if (list.length) selectTrack(list[0].id, true);
}
function renderDuetSaveTip() {
  const bar = $("#duetSaveTip");
  if (!bar) return;
  const rec = APP.pendingDuet;
  if (!rec) { bar.classList.add("hidden"); return; }
  const txt = $("#duetSaveTipText");
  if (txt) txt.textContent = "上次一起听有 " + (rec.tracks || []).length + " 首歌，要不要存成共同歌单？";
  bar.classList.remove("hidden");
}
APP.duetHist = APP.duetHist || [];
APP.pendingDuet = null;
duetHistLoad();
(function initDuetHist() {
  const c = $("#closeDuetHist");
  if (c) c.onclick = () => closeSheets();
  const box = $("#duetHistBody");
  if (box) box.onclick = (e) => {
    const b = e.target.closest("[data-dh]");
    if (!b) return;
    const i = Number(b.getAttribute("data-i")) || 0;
    if (b.getAttribute("data-dh") === "play") playDuetHist(i);
    else {
      const pid = duetHistToPl(APP.duetHist[i]);
      toast(pid ? "已存成歌单，在「歌单」里能找到" : "这些歌现在不在曲库里");
    }
  };
  ["btnDuetHist", "btnDuetHist2"].forEach((id) => {
    const b = $("#" + id);
    if (b) b.onclick = () => { renderDuetHist(); openSheet("duetHist"); };
  });
  const yes = $("#duetSaveYes");
  if (yes) yes.onclick = () => {
    const pid = duetHistToPl(APP.pendingDuet);
    APP.pendingDuet = null;
    renderDuetSaveTip();
    toast(pid ? "已存成共同歌单" : "这些歌现在不在曲库里");
  };
  const no = $("#duetSaveNo");
  if (no) no.onclick = () => { APP.pendingDuet = null; renderDuetSaveTip(); };
})();

/* ===================== 歌手 / 专辑聚合交互（v1.23.0） ===================== */
(function initGroupSheet() {
  const c = $("#closeGroup");
  if (c) c.onclick = () => closeSheets();
  const chips = $("#grpChips");
  if (chips) chips.onclick = (e) => {
    const b = e.target.closest("[data-gk]");
    if (!b) return;
    _grpKind = b.getAttribute("data-gk") || "artist";
    _grpOpen = "";
    renderGroups();
  };
  const body = $("#grpBody");
  if (body) body.onclick = (e) => {
    const trow = e.target.closest("[data-gt]");
    if (trow) { playGroupTrack(trow.getAttribute("data-gt")); return; }
    const pb = e.target.closest("[data-gplay]");
    if (pb) {
      const ts = grpMap(_grpKind).get(pb.getAttribute("data-gplay")) || [];
      if (ts[0]) playGroupTrack(ts[0].id);
      return;
    }
    const row = e.target.closest("[data-grp]");
    if (row) {
      const k = row.getAttribute("data-grp");
      _grpOpen = _grpOpen === k ? "" : k;
      renderGroups();
    }
  };
})();

/* ===================== 房间结束小报告（v1.23.0） ===================== */
function showDuetReport() {
  const rep = APP.lastDuetReport;
  if (!rep) return;
  APP.lastDuetReport = null;
  APP.repData = rep;
  APP.repCard = "";
  const box = $("#duetRepBody");
  if (!box) return;
  const reqs = rep.reqs || {};
  const keys = Object.keys(reqs).sort((a, b) => reqs[b] - reqs[a]);
  box.innerHTML =
    '<div class="repHero"><div class="repBig">' + esc(fmtTogether(rep.dur)) + "</div>" +
      '<div class="repSub">一起听了这么久</div></div>' +
    '<div class="repGrid">' +
      '<div class="repCell"><b>' + rep.tracks + "</b><span>首进了歌单</span></div>" +
      '<div class="repCell"><b>' + (rep.peers.length + 1) + "</b><span>个人在场</span></div>" +
    "</div>" +
    (keys.length ? '<div class="repSec"><div class="repSecT">点歌分布</div><div class="repChips">' +
      keys.map((k) => '<span class="repChip">' + esc(k) + " · " + reqs[k] + " 首</span>").join("") +
      "</div></div>" : "") +
    (rep.peers.length ? '<div class="repSec"><div class="repSecT">一起听的人</div><div class="repNames">' +
      rep.peers.map(esc).join("、") + "</div></div>" : "");
  const img = $("#duetRepImg");
  if (img) { img.classList.add("hidden"); img.removeAttribute("src"); }
  openSheet("duetRep");
}
function buildDuetRepCard(rep) {
  const W = 720, H = 1000;
  const cv = document.createElement("canvas");
  cv.width = W; cv.height = H;
  const g = cv.getContext("2d");
  const gr = g.createLinearGradient(0, 0, W, H);
  gr.addColorStop(0, "#202a46"); gr.addColorStop(1, "#0c0d13");
  g.fillStyle = gr; g.fillRect(0, 0, W, H);
  g.fillStyle = "rgba(91,140,255,.22)";
  g.beginPath(); g.arc(360, 40, 320, 0, 7); g.fill();
  g.textAlign = "center"; g.fillStyle = "#fff";
  g.font = "600 34px sans-serif"; g.fillText("一起听 · 小报告", 360, 120);
  g.font = "700 64px sans-serif"; g.fillText(fmtTogether(rep.dur), 360, 300);
  g.fillStyle = "rgba(255,255,255,.55)"; g.font = "26px sans-serif";
  g.fillText("一起听了这么久", 360, 348);
  g.fillStyle = "rgba(255,255,255,.08)"; g.fillRect(90, 420, 540, 190);
  g.fillStyle = "#fff"; g.font = "700 60px sans-serif";
  g.fillText(String(rep.tracks), 240, 515);
  g.fillText(String((rep.peers || []).length + 1), 480, 515);
  g.fillStyle = "rgba(255,255,255,.5)"; g.font = "24px sans-serif";
  g.fillText("首歌", 240, 560);
  g.fillText("个人", 480, 560);
  let y = 690;
  const keys = Object.keys(rep.reqs || {}).sort((a, b) => rep.reqs[b] - rep.reqs[a]).slice(0, 5);
  if (keys.length) {
    g.fillStyle = "rgba(255,255,255,.5)"; g.font = "24px sans-serif"; g.fillText("点歌分布", 360, y); y += 46;
    g.fillStyle = "#fff"; g.font = "600 28px sans-serif";
    keys.forEach((k) => { g.fillText(k + " · " + rep.reqs[k] + " 首", 360, y); y += 40; });
  }
  if ((rep.peers || []).length) {
    g.fillStyle = "rgba(255,255,255,.42)"; g.font = "22px sans-serif";
    g.fillText("一起听的人：" + rep.peers.join("、"), 360, Math.min(y + 30, 930));
  }
  g.fillStyle = "rgba(255,255,255,.25)"; g.font = "20px sans-serif";
  g.fillText("一起听 · 本地统计，不上传", 360, 960);
  return cv.toDataURL("image/png");
}
function saveDuetRepCard() {
  const rep = APP.repData;
  if (!rep) return;
  let url = APP.repCard;
  if (!url) {
    try { url = buildDuetRepCard(rep); APP.repCard = url; } catch (e) { toast("生成图片失败"); return; }
    const img = $("#duetRepImg");
    if (img) { img.src = url; img.classList.remove("hidden"); }
  }
  const d = new Date();
  const name = "一起听-小报告-" + d.getFullYear() + String(d.getMonth() + 1).padStart(2, "0") +
    String(d.getDate()).padStart(2, "0") + ".png";
  try {
    const bin = atob(url.split(",")[1] || "");
    const u8 = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) u8[i] = bin.charCodeAt(i);
    const file = new File([new Blob([u8], { type: "image/png" })], name, { type: "image/png" });
    if (navigator.canShare && navigator.share && navigator.canShare({ files: [file] })) {
      navigator.share({ files: [file], title: "一起听 · 小报告" }).catch(() => {});
      return;
    }
  } catch (e) {}
  try {
    const a = document.createElement("a");
    a.href = url; a.download = name;
    document.body.appendChild(a); a.click(); a.remove();
    toast("已开始保存；看不到的话长按图片保存");
  } catch (e) { toast("长按图片可以保存到相册"); }
}
(function initDuetRep() {
  const c = $("#closeDuetRep"); if (c) c.onclick = () => closeSheets();
  const ok = $("#duetRepOk"); if (ok) ok.onclick = () => closeSheets();
  const sv = $("#duetRepSave"); if (sv) sv.onclick = () => saveDuetRepCard();
})();

/* ===================== 房间弹幕（v1.22.4） ===================== */
const DANMU_KEY = "duet_danmu_v1";
function danmuOn() { try { return localStorage.getItem(DANMU_KEY) === "1"; } catch (e) { return false; } }
function paintDanmuBtn() { const b = $("#chatDanmuBtn"); if (b) b.classList.toggle("on", danmuOn()); }
function floatDanmu(text, mine, name) {
  if (APP.mode !== "duet") return;   /* 只有一起听的时候才飘 */
  const box = $("#danmuFly");
  const s = String(text || "").replace(/\s+/g, " ").trim().slice(0, 60);
  if (!box || !s) return;
  while (box.children.length >= 8) box.removeChild(box.firstChild);
  const d = document.createElement("div");
  d.className = "dm" + (mine ? " me" : "");
  d.textContent = (mine ? "我：" : (name ? name + "：" : "")) + s;
  d.style.top = (4 + Math.random() * 62).toFixed(1) + "%";
  d.style.animationDuration = (6 + Math.random() * 3).toFixed(1) + "s";
  box.appendChild(d);
  setTimeout(() => { try { d.remove(); } catch (e) {} }, 10500);
}
(function initDanmu() {
  paintDanmuBtn();
  const b = $("#chatDanmuBtn");
  if (b) b.onclick = () => {
    const on = !danmuOn();
    try { localStorage.setItem(DANMU_KEY, on ? "1" : "0"); } catch (e) {}
    paintDanmuBtn();
    toast(on ? (APP.mode === "duet" ? "弹幕屏已开，消息会飘在播放页上" : "弹幕屏已开，进房间后消息会飘屏") : "弹幕屏已关", 2800);
  };
})();

/* ===================== 播放页布局 + 动态配色（v1.22.4） ===================== */
const LAYOUT_KEY = "duet_layout_v1";
function layoutOn() { try { return localStorage.getItem(LAYOUT_KEY) || "big"; } catch (e) { return "big"; } }
function applyLayout(v) {
  v = v === "big" || v === "immersive" || v === "std" ? v : "big";
  document.body.classList.toggle("layoutBig", v === "big");
  document.body.classList.toggle("layoutImmersive", v === "immersive");
  try { localStorage.setItem(LAYOUT_KEY, v); } catch (e) {}
  const box = $("#layoutChips");
  if (box) box.querySelectorAll(".chip").forEach((c) => c.classList.toggle("on", c.getAttribute("data-layout") === v));
}
const DYN_KEY = "duet_dyn_color_v1";
let _dynColor = "", _dynUrl = "";
function dynOn() { try { return localStorage.getItem(DYN_KEY) === "1"; } catch (e) { return false; } }
function hexRgb(h) {
  const m = /^#?([0-9a-f]{6})$/i.exec(String(h || "").trim());
  if (!m) return { r: 91, g: 140, b: 255 };
  const n = parseInt(m[1], 16);
  return { r: (n >> 16) & 255, g: (n >> 8) & 255, b: n & 255 };
}
function lightenHex(h, k) {
  const c = hexRgb(h);
  const f = (x) => Math.min(255, Math.round(x + (255 - x) * k)).toString(16).padStart(2, "0");
  return "#" + f(c.r) + f(c.g) + f(c.b);
}
function applyDynColor() {
  if (!dynOn() || !_dynColor) return;
  const c = hexRgb(_dynColor);
  document.body.style.setProperty("--accent", _dynColor);
  document.body.style.setProperty("--accent2", lightenHex(_dynColor, 0.28));
  document.body.style.setProperty("--accentRgb", c.r + "," + c.g + "," + c.b);
}
function applyDynFromCover(url) {
  if (!dynOn() || !url) return;
  if (_dynUrl === url) { applyDynColor(); return; }
  _dynUrl = url;
  const img = new Image();
  img.onload = () => {
    try {
      const cv = document.createElement("canvas");
      cv.width = 24;
      cv.height = 24;
      const g = cv.getContext("2d");
      g.drawImage(img, 0, 0, 24, 24);
      const d = g.getImageData(0, 0, 24, 24).data;
      let r = 0, gg = 0, b = 0, n = 0, best = null, bestS = -1;
      for (let i = 0; i < d.length; i += 4) {
        const R = d[i], G = d[i + 1], B = d[i + 2], A = d[i + 3];
        if (A < 200) continue;
        const mx = Math.max(R, G, B), mn = Math.min(R, G, B);
        const l = (mx + mn) / 2;
        if (l < 40 || l > 235) continue;
        r += R; gg += G; b += B; n++;
        const sat = (mx - mn) * (1 - Math.abs(l - 128) / 128);
        if (sat > bestS) { bestS = sat; best = [R, G, B]; }
      }
      /* 优先挑最鲜艳的一点，封面太素就用平均色 */
      const col = best && bestS > 24 ? best : (n ? [r / n, gg / n, b / n] : null);
      if (!col) return;
      _dynColor = "#" + col.map((x) => Math.max(0, Math.min(255, Math.round(x))).toString(16).padStart(2, "0")).join("");
      applyDynColor();
    } catch (e) {}
  };
  img.src = url;
}
(function initLayoutDyn() {
  applyLayout(layoutOn());
  const box = $("#layoutChips");
  if (box) box.onclick = (e) => {
    const c = e.target.closest("[data-layout]");
    if (!c) return;
    applyLayout(c.getAttribute("data-layout"));
    toast("播放页布局已切换", 2000);
  };
  const sw = $("#dynColorOn");
  if (sw) {
    sw.checked = dynOn();
    sw.onchange = () => {
      try { localStorage.setItem(DYN_KEY, sw.checked ? "1" : "0"); } catch (e) {}
      if (sw.checked) {
        const t = findTrack(APP.curId);
        if (t && t.coverUrl) applyDynFromCover(t.coverUrl);
        else toast("有封面的歌播放时会自动取色", 2600);
      } else {
        document.body.style.removeProperty("--accent");
        document.body.style.removeProperty("--accent2");
        document.body.style.removeProperty("--accentRgb");
        try { lookApply(); } catch (e) {}
      }
    };
  }
})();


/* v1.23.0：在播放页上半部向下拉，直接展开全屏播放页 */
(function initPullStage() {
  const card = document.getElementById("cardPlayer");
  if (!card) return;
  let y0 = 0, x0 = 0, on = false, armed = false, dy = 0;
  card.addEventListener("touchstart", (e) => {
    if (e.touches.length !== 1) return;
    const st = document.getElementById("stage");
    if (st && !st.classList.contains("hidden")) return;
    const tg = e.target;
    if (tg.closest("button,input,textarea,select,.ptabs,.seekWrap,.toolRow,.modeRow,.volRow,#quickBar,#chatPeek,#whoRow")) return;
    const rc = card.getBoundingClientRect();
    const y = e.touches[0].clientY;
    /* 只认卡片最顶部这条 84px 的“把手区”，避开封面上的上下滑调音量 */
    if (y - rc.top > 84) return;
    y0 = y; x0 = e.touches[0].clientX; on = true; armed = false; dy = 0;
  }, { passive: true });
  card.addEventListener("touchmove", (e) => {
    if (!on || e.touches.length !== 1) return;
    dy = e.touches[0].clientY - y0;
    const dx = Math.abs(e.touches[0].clientX - x0);
    if (dy > 10 && dy > dx * 1.4) { armed = true; card.classList.add("pullDown"); }
  }, { passive: true });
  const finish = () => {
    card.classList.remove("pullDown");
    if (on && armed && dy >= 56) { try { openStage(); } catch (e) {} }
    on = false; armed = false; dy = 0;
  };
  card.addEventListener("touchend", finish, { passive: true });
  card.addEventListener("touchcancel", finish, { passive: true });
})();

function transferHost(id) {
  if (APP.hostId !== APP.me || !id || id === APP.me || !APP.peers[id]) return;
  const nm = nameOf(id);
  APP.role = "guest";
  APP.hostId = id;
  UI.tagRole.textContent = "加入者";
  stopLobbyAd();
  renderWho();
  addSys("你把房主移交给了 " + nm);
  publish({ k: "role", from: APP.me, host: id, xfer: true });
  toast("已把房主移交给 " + nm);
  renderMembers();
}
function applyPeerProfile(pf, fromId) {
  if (!pf || !fromId || fromId === APP.me) return false;
  const n = String(pf.name != null ? pf.name : pf.n || "").slice(0, 12);
  let a = String(pf.avatar != null ? pf.avatar : pf.a || "");
  if (a && !/^data:image\//.test(a)) a = "";
  const old = APP.pfById[fromId] || { name: "", avatar: "" };
  if (n === old.name && a === old.avatar) return false;
  APP.pfById[fromId] = { name: n, avatar: a };
  renderWho();
  return true;
}
function myPf() { return { n: APP.pf.name || "", a: APP.pf.avatar || "" }; }
function helloMsg(extra) {
  return Object.assign({
    k: "hello", from: APP.me, role: APP.role, jo: APP.jo,
    host: APP.hostId || "", tracks: [],
  }, extra || {});
}
/* 资料单独发（头像可能是十几 KB 的图片，不能塞进每 1.5 秒一次的 hello） */
function publishProfile(force) {
  if (Date.now() - (APP.pfSentTs || 0) < (force ? 0 : 8000)) return;
  APP.pfSentTs = Date.now();
  publish({ k: "profile", from: APP.me, name: APP.pf.name || "", avatar: APP.pf.avatar || "" });
}

let _pendAvatar = "";
function renderAvatarGrid() {
  if (!UI.avatarGrid) return;
  UI.avatarGrid.innerHTML = AVATAR_KEYS.map((k) => {
    const src = AVATARS[k];
    return src ? '<div class="avatarOpt" data-av="' + k + '"><img src="' + src + '" alt=""></div>' : "";
  }).join("");
}
function markAvatarSel() {
  document.querySelectorAll("#avatarGrid .avatarOpt").forEach((el) => {
    const src = AVATARS[el.getAttribute("data-av")] || "";
    el.classList.toggle("on", !!src && src === _pendAvatar);
  });
}
function openProfileSheet() {
  _pendAvatar = APP.pf.avatar || defaultAvatar();
  if (UI.profPreview) UI.profPreview.src = _pendAvatar;
  if (UI.profName) UI.profName.value = APP.pf.name || "";
  renderAvatarGrid();
  markAvatarSel();
  openSheet("profile");
}
function saveProfileFromSheet() {
  APP.pf.name = (UI.profName.value || "").trim().slice(0, 12);
  APP.pf.avatar = _pendAvatar || defaultAvatar();
  saveProfileStore();
  renderProfile();
  closeSheets();
  toast("资料已保存");
  if (APP.mode === "duet") publishProfile(true);
}

/* ===================== 自建歌单（单机模式） ===================== */
function loadPls() {
  let a = [];
  try { a = JSON.parse(localStorage.getItem("duet_pls_v1") || "[]"); } catch (e) {}
  APP.pls = (Array.isArray(a) ? a : []).filter((x) => x && x.id && x.name).map((x) => ({
    id: String(x.id),
    name: String(x.name).slice(0, 16),
    ids: Array.isArray(x.ids) ? x.ids.filter((v) => typeof v === "string") : [],
    cover: typeof x.cover === "string" ? x.cover : "",     // 歌单封面（压缩后的 dataURL）
    intro: typeof x.intro === "string" ? x.intro.slice(0, 40) : "",
  }));
}
function savePls() {
  try { localStorage.setItem("duet_pls_v1", JSON.stringify(APP.pls)); } catch (e) {}
}
function plsTracks(pid) {
  const p = APP.pls.find((x) => x.id === pid);
  if (!p) return [];
  return p.ids.map((id) => APP.lib.find((t) => t.id === id)).filter(Boolean);
}
/* 每次搜索前建一次 id→歌 的索引：plsTracks 是 O(歌单数×每单歌曲数×曲库长度)，
   歌单一多就是几百万次比较，逐字搜索会卡；建一次表后每首都是 O(1) */
function libIdMap() {
  const m = new Map();
  (APP.lib || []).forEach((t) => { if (t && t.id) m.set(t.id, t); });
  return m;
}
/* 歌单是否命中搜索词：
   返回 null = 不命中；{by:"name"} = 歌单名/简介命中；{by:"song",name} = 歌单里某首歌命中。
   不搜歌词——几百个歌单逐个拼歌词文本太重，歌名/歌手/专辑已经够定位了。 */
function plsHitOf(p, q, byId) {
  const ql = String(q || "").trim().toLowerCase();
  if (!ql) return { by: "" };
  if ((String(p.name || "") + " " + String(p.intro || "")).toLowerCase().indexOf(ql) >= 0) return { by: "name" };
  const ids = (p && p.ids) || [];
  const pyMode = /^[a-z0-9 ]+$/.test(ql);
  const tokens = pyMode ? ql.split(/\s+/).filter(Boolean) : [];
  for (let i = 0; i < ids.length; i++) {
    const t = byId ? byId.get(ids[i]) : findTrack(ids[i]);
    if (!t) continue;
    const base = (String(t.name || "") + " " + String(t.artist || "") + " " + String(t.album || "")).toLowerCase();
    if (base.indexOf(ql) >= 0) return { by: "song", name: String(t.name || "") };
    if (pyMode && tokens.length) {
      const py = pyHay(t);
      if (tokens.every((tk) => py.ini.indexOf(tk) >= 0 || py.full.indexOf(tk) >= 0)) {
        return { by: "song", name: String(t.name || "") };
      }
    }
  }
  return null;
}
/* 选歌抽屉的「全部 / 未加入 / 已加入」高亮 */
function syncPickChips() {
  if (!UI.pickChips) return;
  const f = APP.pickFilter || "all";
  UI.pickChips.querySelectorAll("[data-pk]").forEach((x) => {
    x.classList.toggle("on", x.getAttribute("data-pk") === f);
  });
}
function newPlaylist(name) {
  const p = {
    id: "p" + Math.random().toString(36).slice(2, 8),
    name: String(name || "新歌单").slice(0, 16),
    ids: [],
  };
  APP.pls.push(p);
  savePls();
  return p;
}
function createPlaylistAsk() {
  const name = (prompt("给新歌单起个名字：", "新歌单" + (APP.pls.length + 1)) || "").trim();
  if (!name) return null;
  const p = newPlaylist(name);
  toast("已新建歌单「" + p.name + "」");
  return p;
}
function renamePlaylist(pid) {
  const p = APP.pls.find((x) => x.id === pid);
  if (!p) return;
  const name = (prompt("歌单名：", p.name) || "").trim();
  if (!name) return;
  p.name = name.slice(0, 16);
  const intro = prompt("歌单简介（可留空，最多 40 字）：", p.intro || "");
  if (intro !== null) p.intro = String(intro).trim().slice(0, 40);
  savePls();
  renderPlaylist();
  /* 首页与选歌抽屉也显示歌单名：改完一起刷新，否则那边还是旧名字 */
  try { renderPlsHome(); } catch (e) {}
  try { if (APP.chooseMode) renderChooseList(); } catch (e) {}
  toast("已保存");
}
function deletePlaylist(pid) {
  const p = APP.pls.find((x) => x.id === pid);
  if (!p) return;
  if (!confirm("删除歌单「" + p.name + "」？（只删歌单，歌曲还在全部音乐里）")) return;
  APP.pls = APP.pls.filter((x) => x.id !== pid);
  savePls();
  if (APP.plCur === pid) { APP.plCur = ""; APP.plTab = "pls"; }
  syncTabs();
  renderPlaylist();
  toast("已删除歌单");
}
function openPlaylist(pid) {
  APP.plCur = pid;
  APP.plTab = "pl";
  APP.plQuery = "";
  if (UI.plSearch) UI.plSearch.value = "";
  syncTabs();
  renderPlaylist();
}
function renderChooseList() {
  if (!UI.chooseList) return;
  const room = APP.chooseMode === "room";
  const pick = APP.chooseMode === "pick";
  const title = $("#chooseTitle");
  const newBtn = $("#btnChooseNew");
  if (newBtn) newBtn.textContent = pick ? "完成" : "＋ 新建歌单";
  /* 只有「给某个歌单挑歌」时才显示整夹导入——别的模式没有明确的歌单目标 */
  const folderRow = $("#rowChooseFolder");
  if (folderRow) show(folderRow, pick);

  /* 给某个歌单挑歌：列出全部音乐，点一下加进去、再点一下移出 */
  if (pick) {
    show($("#rowPickSearch"), true);
    show($("#pickChips"), true);
    syncPickChips();
    const p = APP.pls.find((x) => x.id === APP.pickPid);
    const q = String(APP.pickQuery || "").trim().toLowerCase();
    const pf = APP.pickFilter || "all";
    const all = APP.lib.slice();
    if (!all.length) {
      if (title) title.textContent = p ? "把歌加进「" + p.name + "」" : "选择歌曲";
      UI.chooseList.innerHTML = '<div class="plsEmpty">全部音乐还是空的，先去「添加歌曲 / 扫描文件」</div>';
      return;
    }
    let songs = all;
    if (q) songs = songs.filter((t) => matchQuery(t, q));
    if (p && pf !== "all") songs = songs.filter((t) => (pf === "yes") === (p.ids.indexOf(t.id) >= 0));
    if (title) title.textContent = (p ? "加进「" + p.name + "」" : "选择歌曲") +
      ((q || pf !== "all") ? " · " + songs.length + "/" + all.length : "");
    if (!songs.length) {
      UI.chooseList.innerHTML = '<div class="plsEmpty">没有符合条件的歌<br>' +
        (pf === "no" ? "点「全部」看看，可能都已经加进这个歌单了" : "换个歌名 / 歌手试试，拼音首字母也能搜") +
        "</div>";
      return;
    }
    UI.chooseList.innerHTML = songs.map((t) => {
      const has = !!(p && p.ids.indexOf(t.id) >= 0);
      const meta = [];
      if (t.dur) meta.push(fmtTime(t.dur));
      if (has) meta.push("已在歌单");
      if (t.missing) meta.push("文件已释放");
      return '<div class="plsItem" data-sin="' + t.id + '">' +
        '<div class="plIdx">' + (has ? "✓" : "♪") + "</div>" +
        '<div class="plMain"><div class="plName">' + esc(t.name) + "</div>" +
        '<div class="plMeta">' + esc(meta.join(" · ")) + "</div></div>" +
        '<button class="miniBtn' + (has ? " fav on" : "") + '" data-sact="toggle">' +
          (has ? "✓" : "＋") + "</button></div>";
    }).join("");
    return;
  }
  show($("#rowPickSearch"), false);
  show($("#pickChips"), false);

  if (title) title.textContent = room ? "把哪个歌单导入一起听？" : "加到哪个歌单？";
  if (!APP.pls.length) {
    UI.chooseList.innerHTML = '<div class="plsEmpty">还没有自建歌单，点下面「新建歌单」</div>';
    return;
  }
  const tid = APP.chooseFor;
  UI.chooseList.innerHTML = APP.pls.map((p) => {
    if (room) {
      return '<div class="plsItem" data-crid="' + p.id + '">' +
        '<div class="plIdx">🎵</div>' +
        '<div class="plMain"><div class="plName">' + esc(p.name) + "</div>" +
        '<div class="plMeta">' + plsTracks(p.id).length + " 首 · 点右侧导入房间</div></div>" +
        '<button class="miniBtn" data-cact="room">导入</button></div>';
    }
    const has = tid && p.ids.indexOf(tid) >= 0;
    return '<div class="plsItem" data-cpid="' + p.id + '">' +
      '<div class="plIdx">🎵</div>' +
      '<div class="plMain"><div class="plName">' + esc(p.name) + "</div>" +
      '<div class="plMeta">' + p.ids.length + " 首" + (has ? " · 已加入" : "") + "</div></div>" +
      '<button class="miniBtn' + (has ? " fav on" : "") + '" data-cact="toggle">' +
        (has ? "✓" : "＋") + "</button></div>";
  }).join("");
}
/* 一起听：把本机某个自建歌单整单导入房间队列 */
function importPlaylistToRoom(pid) {
  if (APP.mode !== "duet" || !APP.room) { toast("先在「一起听歌」里进到房间，再把歌单导入"); return; }
  const p = APP.pls.find((x) => x.id === pid);
  if (!p) return;
  const list = plsTracks(pid);
  if (!list.length) { toast("「" + p.name + "」还是空的"); return; }
  let added = 0, skip = 0;
  list.forEach((t) => {
    if (findInQueue(t.id)) { skip++; return; }
    const twin = APP.tracks.find((x) => trackKey(x) === trackKey(t));
    if (twin) {
      APP.alias[t.id] = twin.id;
      if (!twin.url && (t.url || t.ref)) {
        twin.blob = t.blob; twin.url = t.url; twin.ref = t.ref; twin.size = t.size;
        twin.mine = t.mine; twin.owner = t.owner || twin.owner; twin.state = "local";
        saveTrack(twin);
      }
      skip++;
      return;
    }
    if (!t.blob && !t.url && !t.ref) { skip++; return; }
    APP.tracks.push(t);
    added++;
  });
  if (!added) { toast("这些歌都已经在房间里，或文件已释放"); return; }
  APP.plVer++;
  APP.plBy = APP.me;
  syncQueueToPeer();
  renderPlaylist();
  syncListCount();
  ensureBuffer();
  closeSheets();
  toast("已把「" + p.name + "」的 " + added + " 首导入房间" + (skip ? "（" + skip + " 首跳过）" : ""));
}
/* ===== 首页「我的歌单」：全局歌单入口，单机 / 一起听共用同一份数据 ===== */
function renderPlsHome() {
  const box = $("#plsHomeList");
  if (!box) return;
  const inRoom = APP.mode === "duet" && !!APP.room;
  const tip = $("#plsHomeTip");
  const searchRow = $("#rowPlsHomeSearch");
  if (searchRow) show(searchRow, APP.pls.length > 0);
  if (!APP.pls.length) {
    box.innerHTML = '<div class="plEmpty">还没有歌单<br>点上面「📁 从文件夹建歌单」整夹导入，或右上角「＋ 新建」手动建</div>';
    if (tip) tip.textContent = "建好之后：单机直接播，进「一起听」还能一键把整单给对方。";
    return;
  }
  const q = String(APP.plsHomeQ || "").trim();
  const byId = q ? libIdMap() : null;
  const rows = [];
  APP.pls.forEach((p) => {
    const hit = q ? plsHitOf(p, q, byId) : { by: "" };
    if (hit) rows.push({ p: p, hit: hit });
  });
  if (q && !rows.length) {
    box.innerHTML = '<div class="plEmpty">没有匹配的歌单<br>可以搜歌单名，也可以搜歌单里某首歌的名字</div>';
    if (tip) tip.textContent = "换个词试试：歌名、歌手、拼音首字母都认。";
    return;
  }
  box.innerHTML = rows.map((r) => {
    const p = r.p;
    const n = plsTracks(p.id).length;
    const hitTxt = r.hit.by === "song" ? ' · 含「' + esc(r.hit.name) + "」" : "";
    return '<div class="plsItem" data-pid="' + p.id + '">' +
      '<div class="plsCover">' + playlistCoverHtml(p) + "</div>" +
      '<div class="plMain" data-hact="open"><div class="plName">' + esc(p.name) + "</div>" +
      (p.intro ? '<div class="plsIntro">' + esc(p.intro) + "</div>" : "") +
      '<div class="plMeta">' + (n ? n + " 首" : "空歌单") + hitTxt + "</div></div>" +
      '<button class="miniBtn" data-hact="room" title="整单导入一起听">🎧</button>' +
      '<button class="miniBtn" data-hact="play" title="单机播放这个歌单">▶</button>' +
      '<button class="miniBtn" data-hact="add" title="给这个歌单加歌">＋</button>' +
      '<button class="miniBtn del" data-hact="del" title="删除歌单">✕</button>' +
      "</div>";
  }).join("");
  const wantCov = [];
  rows.forEach((r) => {
    const p = r.p;
    if (p.cover) return;
    plsTracks(p.id).slice(0, 4).forEach((t) => { if (!t.coverUrl) wantCov.push(t); });
  });
  coverLazy(box, wantCov.slice(0, 12));
  if (tip) {
    tip.textContent = q
      ? "匹配 " + rows.length + " 个歌单（共 " + APP.pls.length + " 个），点歌单进去看全部歌"
      : (inRoom
        ? "你在房间里：点 🎧 把整单导入一起听；长按歌单可以改名。"
        : "点歌单进去可以继续加歌；长按可以改名；行尾 ▶ 单机播放，🎧 整单导入一起听。");
  }
}

function openPlsHome() {
  show($("#cardPls"), true);
  show(UI.cardHome, false);
  show(UI.cardConn, false);
  show(UI.cardPlayer, false);
  renderPlsHome();
  try { syncBackGuard(); } catch (e) {}
}

/* 进单机并直接打开某个歌单（首页点歌单、点 ▶ 都走这里） */
function openPlaylistInSolo(pid) {
  const p = APP.pls.find((x) => x.id === pid);
  if (!p) return;
  if (APP.mode !== "solo") enterSolo();
  show($("#cardPls"), false);
  APP.plCur = pid;
  APP.plTab = "pl";
  APP.plQuery = "";
  APP.plFilter = "all";
  if (UI.plSearch) UI.plSearch.value = "";
  syncTabs();
  renderPlaylist();
  closeSheets();
}

function playPlaylist(pid) {
  const p = APP.pls.find((x) => x.id === pid);
  if (!p) return;
  const list = plsTracks(pid);
  if (!list.length) { toast("「" + p.name + "」还是空的，先加几首歌"); return; }
  openPlaylistInSolo(pid);
  const first = list.find((t) => t.url || t.ref || t.blob) || list[0];
  if (!first.url && !first.ref) {
    hint("这个歌单里的歌文件还没到位：点一下那首歌重新选文件", 5000);
    return;
  }
  selectTrack(first.id, true);
}

/* 给指定歌单挑歌（复用「选择歌单」那个弹层，换成歌曲列表） */
function openPickForPl(pid) {
  const p = APP.pls.find((x) => x.id === pid);
  if (!p) return;
  APP.chooseMode = "pick";
  APP.pickPid = pid;
  APP.chooseFor = "";
  APP.pickQuery = "";
  APP.pickFilter = "all";
  if (UI.pickSearch) UI.pickSearch.value = "";
  syncPickChips();
  renderChooseList();
  openSheet("choose");
}

function openRoomImport() {
  if (APP.mode !== "duet" || !APP.room) { toast("先在「一起听歌」里进到房间，再把歌单导入"); return; }
  if (!APP.pls.length) { toast("还没有自建歌单，先去「我的歌单」建一个"); return; }
  APP.chooseMode = "room";
  APP.chooseFor = "";
  renderChooseList();
  openSheet("choose");
}
function openChoose(id) {
  APP.chooseMode = "song";
  APP.chooseFor = id;
  renderChooseList();
  openSheet("choose");
}
function addToPlaylist(pid, tid) {
  const p = APP.pls.find((x) => x.id === pid);
  if (!p || !tid) return;
  if (p.ids.indexOf(tid) >= 0) { toast("已经在「" + p.name + "」里了"); return; }
  p.ids.push(tid);
  savePls();
  renderChooseList();
  if (APP.plTab === "pl" && APP.plCur === pid) renderPlaylist();
  const t = APP.lib.find((x) => x.id === tid);
  toast("已加入「" + p.name + "」" + (t ? "：" + t.name : ""));
}
function removeFromPlaylist(pid, tid) {
  const p = APP.pls.find((x) => x.id === pid);
  if (!p) return;
  const i = p.ids.indexOf(tid);
  if (i < 0) return;
  p.ids.splice(i, 1);
  savePls();
  renderPlaylist();
  const t = APP.lib.find((x) => x.id === tid);
  toast("已从歌单移出" + (t ? "：「" + t.name + "」" : ""));
}

/* ===================== v1.17.0 歌单导入导出 / 模板推荐 ===================== */
/* 存一个文本文件：优先系统分享（安卓可发给微信/QQ），不行就走浏览器下载 */
function saveTextFile(name, text, mime) {
  const type = mime || "application/json";
  try {
    const blob = new Blob([text], { type: type });
    const file = new File([blob], name, { type: type });
    if (navigator.canShare && navigator.share && navigator.canShare({ files: [file] })) {
      navigator.share({ files: [file], title: name }).catch(() => {});
      return true;
    }
  } catch (e) {}
  try {
    const blob = new Blob([text], { type: type });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = name;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => { try { URL.revokeObjectURL(url); } catch (e) {} }, 5000);
    return true;
  } catch (e) {
    toast("当前环境不能保存文件，可以换用系统分享");
    return false;
  }
}
function readFileText(f) {
  return new Promise((res, rej) => {
    if (f.text) { f.text().then(res).catch(rej); return; }
    const fr = new FileReader();
    fr.onload = () => res(String(fr.result || ""));
    fr.onerror = rej;
    fr.readAsText(f);
  });
}
function plsStamp() {
  const d = new Date();
  return d.getFullYear() + String(d.getMonth() + 1).padStart(2, "0") + String(d.getDate()).padStart(2, "0");
}
function plsExportData() {
  return APP.pls.map((p) => ({
    name: p.name,
    intro: p.intro || "",
    cover: p.cover || "",
    songs: plsTracks(p.id).map((t) => ({ name: t.name, dur: t.dur || 0 })),
  }));
}
function exportPlaylists() {
  if (!APP.pls.length) { toast("还没有自建歌单可以导出"); return; }
  const payload = {
    app: "duet-listen", type: "playlists", version: 1,
    exportedAt: new Date().toISOString(),
    playlists: plsExportData(),
  };
  if (saveTextFile("一起听-歌单-" + plsStamp() + ".json", JSON.stringify(payload, null, 1))) {
    toast("已导出 " + APP.pls.length + " 个歌单");
  }
}
/* 歌名归一化：去掉扩展名、空格并转小写，换设备后按歌名重新认歌 */
function normPlName(s) {
  return String(s || "").replace(/\.(mp3|m4a|flac|wav|ogg|aac|ape)$/i, "").replace(/\s+/g, "").toLowerCase();
}
const plsImportPicker = document.createElement("input");
plsImportPicker.type = "file";
plsImportPicker.accept = ".json,application/json";
plsImportPicker.style.display = "none";
document.body.appendChild(plsImportPicker);
function importPlaylistsAsk() {
  plsImportPicker.value = "";
  plsImportPicker.click();
}
plsImportPicker.onchange = async () => {
  const f = plsImportPicker.files && plsImportPicker.files[0];
  if (!f) return;
  try {
    const obj = JSON.parse(await readFileText(f));
    if (!obj || obj.type !== "playlists" || !Array.isArray(obj.playlists)) throw new Error("bad");
    const byName = Object.create(null);
    APP.lib.forEach((t) => {
      const k = normPlName(t.name);
      if (!k) return;
      if (!byName[k]) byName[k] = [];
      byName[k].push(t);
    });
    const stat = { pls: 0, songs: 0, miss: 0, dur: 0, ambig: 0 };
    obj.playlists.forEach((raw) => {
      if (!raw || typeof raw !== "object") return;
      const name = String(raw.name || "导入歌单").trim().slice(0, 16) || "导入歌单";
      let p = APP.pls.find((x) => x.name === name);
      if (!p) {
        p = { id: "p" + Math.random().toString(36).slice(2, 8), name: name, ids: [] };
        APP.pls.push(p);
        stat.pls++;
      }
      if (raw.intro && !p.intro) p.intro = String(raw.intro).trim().slice(0, 40);
      if (raw.cover && !p.cover && /^data:image\//.test(raw.cover) && raw.cover.length < 200000) p.cover = raw.cover;
      (Array.isArray(raw.songs) ? raw.songs : []).forEach((s) => {
        const nm = typeof s === "string" ? s : (s && s.name);
        const cand = byName[normPlName(nm)] || [];
        let pick = null;
        if (cand.length === 1) {
          pick = cand[0];
        } else if (cand.length > 1) {
          /* 同名多版本（Live / Remix）：按时长 ±3 秒挑最接近的那首 */
          const d = Number(s && s.dur) || 0;
          let best = null, bestDiff = 99;
          cand.forEach((t) => {
            if (!d || !t.dur) return;
            const diff = Math.abs(Number(t.dur) - d);
            if (diff <= 3 && diff < bestDiff) { best = t; bestDiff = diff; }
          });
          pick = best || cand[0];
          if (best) stat.dur++; else stat.ambig++;
        }
        if (!pick) { stat.miss++; return; }
        if (p.ids.indexOf(pick.id) >= 0) return;
        p.ids.push(pick.id);
        stat.songs++;
      });
    });
    savePls();
    APP.plCur = "";
    APP.plTab = "pls";
    syncTabs();
    renderPlaylist();
    toast("导入 " + stat.pls + " 个歌单 · 匹配 " + stat.songs + " 首" +
      (stat.dur ? " · " + stat.dur + " 首按时长对上" : "") +
      (stat.ambig ? " · " + stat.ambig + " 首同名取了第一首" : "") +
      (stat.miss ? " · " + stat.miss + " 首曲库里没有" : ""), 4500);
  } catch (e) {
    toast("导入失败：文件不是一起听导出的歌单备份", 3500);
  }
};

/* 模板：按歌名 / 标签关键词、收藏和时长给曲库打分，凑一批生成新歌单 */
const PLS_TPL = [
  { key: "commute", name: "通勤路上", icon: "🚇", desc: "节奏平稳、3-5 分钟，地铁公交上刚刚好",
    kw: /通勤|路上|city|drive|pop|流行/i, min: 120, max: 330, n: 15 },
  { key: "night", name: "深夜电台", icon: "🌙", desc: "慢一点、安静一点，睡前和夜里听",
    kw: /夜|月|雨|慢|眠|sleep|lofi|piano|钢琴|安静|轻音乐/i, max: 330, n: 15 },
  { key: "study", name: "学习专注", icon: "📚", desc: "纯音乐和轻节奏，写作业不被打扰",
    kw: /纯音乐|钢琴|轻音乐|instrumental|lofi|study|专注|ambient|雨/i, n: 15 },
  { key: "party", name: "聚会暖场", icon: "🎉", desc: "热闹有节奏，一起听不冷场",
    kw: /remix|dj|舞|嗨|party|rock|摇滚|电音|edm|live/i, fav: true, n: 15 },
];
function tplScore(t, def) {
  let s = 0;
  const text = (t.name || "") + " " + (t.tag || "");
  if (def.kw.test(text)) s += 3;
  if (def.fav && t.fav) s += 1.5;
  const d = Number(t.dur) || 0;
  if (d && def.min && d < def.min) s -= 1;
  if (d && def.max && d > def.max) s -= 0.5;
  return s;
}
function tplPick(def) {
  const all = APP.lib.filter((t) => t && t.id);
  const hit = all.map((t) => ({ t: t, s: tplScore(t, def) }))
    .filter((x) => x.s > 0).sort((a, b) => b.s - a.s).map((x) => x.t);
  const out = hit.slice(0, def.n);
  if (out.length < def.n) {
    const used = new Set(out.map((t) => t.id));
    const rest = all.filter((t) => !used.has(t.id));
    rest.sort(() => Math.random() - 0.5);
    for (const t of rest) {
      if (out.length >= def.n) break;
      out.push(t);
    }
  }
  return out;
}
function renderTplSheet() {
  if (!UI.tplBody) return;
  if (!APP.lib.length) {
    UI.tplBody.innerHTML = '<div class="plEmpty">曲库还是空的<br>先回「全部音乐」添加歌曲，再来用模板</div>';
    return;
  }
  UI.tplBody.innerHTML = PLS_TPL.map((d) => {
    const n = tplPick(d).length;
    return '<div class="tplCard" data-tpl="' + d.key + '">' +
      '<div class="tplIcon">' + d.icon + "</div>" +
      '<div class="tplMain"><div class="tplName">' + d.name + "</div>" +
      '<div class="tplDesc">' + d.desc + "</div>" +
      '<div class="tplMeta">可生成 ' + n + " 首</div></div>" +
      '<button class="topBtn" data-tpl="' + d.key + '" style="flex:none">生成</button></div>';
  }).join("") + '<p class="plsTip">模板会按歌曲名、标签、时长和收藏状态从你的曲库里挑歌，生成一个新的自建歌单，不会改动原来的歌单。</p>';
}
function openTplSheet() { openSheet("tpl"); }
function makeFromTemplate(key) {
  const def = PLS_TPL.find((d) => d.key === key);
  if (!def) return;
  const list = tplPick(def);
  if (!list.length) { toast("曲库里还没有歌，先添加歌曲"); return; }
  let name = def.name;
  let i = 2;
  while (APP.pls.some((p) => p.name === name) && i < 99) name = (def.name.slice(0, 12) + " " + i++).slice(0, 16);
  const p = {
    id: "p" + Math.random().toString(36).slice(2, 8),
    name: name,
    ids: list.map((t) => t.id),
    intro: def.desc.slice(0, 40),
  };
  APP.pls.push(p);
  savePls();
  closeSheets();
  APP.plCur = p.id;
  APP.plTab = "pl";
  APP.plQuery = "";
  if (UI.plSearch) UI.plSearch.value = "";
  syncTabs();
  renderPlaylist();
  toast("已生成「" + p.name + "」" + list.length + " 首");
}

/* 单机模式下的连播队列：点歌那一刻看到的列表就是队列 */
function soloRecentTracks() {
  const keys = recentKeys();
  const rank = {};
  keys.forEach((k, i) => { if (!(k in rank)) rank[k] = i; });
  let list = APP.lib.filter((t) => trackKey(t) in rank);
  list.sort((a, b) => {
    const ra = rank[trackKey(a)];
    const rb = rank[trackKey(b)];
    return (ra == null ? 999 : ra) - (rb == null ? 999 : rb);
  });
  return list;
}
function playQueueList() {
  if (APP.mode !== "solo") return APP.tracks;
  let list;
  if (APP.plTab === "pl" && APP.plCur) list = plsTracks(APP.plCur);
  else if (APP.plTab === "fav") list = applyFavTag(APP.lib.filter((t) => t.fav));
  else if (APP.plTab === "recent") list = soloRecentTracks();
  else if (APP.plTab === "unheard") list = APP.lib.filter((t) => !isPlayed(t));
  else list = APP.lib.slice();
  const q = String(APP.plQuery || "").trim().toLowerCase();
  if (q) list = list.filter((t) => matchQuery(t, q));
  return list;
}
function activeTracks() {
  if (APP.mode !== "solo") return APP.tracks;
  const pq = APP.playQ || [];
  /* 以前这里 map(findTrack)，每个 id 都把曲库线性扫一遍：
     两千首的队列就是四百万次比较，滚一下列表、删一首歌都要几十毫秒。
     先建一次 id 索引（O(n)），之后全部 O(1) 查。 */
  let q = [];
  if (pq.length) {
    const idx = new Map();
    const src = (APP.tracks || []).concat(APP.lib || []);
    for (let i = 0; i < src.length; i++) { const t = src[i]; if (t && t.id && !idx.has(t.id)) idx.set(t.id, t); }
    for (let i = 0; i < pq.length; i++) { const t = idx.get(pq[i]); if (t) q.push(t); }
  }
  if (q.length) return q;
  /* 用户点了「清空后面的歌」：队列就是空的，别再退回整个曲库，否则清了像没清 */
  if (APP.playQOn) return [];
  return playQueueList();
}

/* ===================== 界面状态单一真相源（v1.31.0） =====================
   以前「哪个弹层开着」只能去 DOM 上问 classList.contains("on")，三个后果：
   ① 只能问「开没开」，问不出「开的是哪个」，想加「同时只开一个」得遍历二十多个节点；
   ② .on 是在 rAF 里补的，openSheet 完同一帧去问得到 false（openQueue 那次就踩过）；
   ③ openSheet 后同一帧又 closeSheets，rAF 仍会把 .on 补回来 —— 关掉的弹层会自己复活。
   现在 UISTATE.sheet / UISTATE.menu 是唯一真相，DOM 上的 class 全由 applyChrome() 投影。 */
const MENU_IDS = ["toolsMore", "plsMoreMenu", "queueMoreMenu", "sortMenu"];
const UISTATE = { sheet: "", menu: "", el: null };
let _maskHideTimer = null;

function sheetElOf(which) {
  return which === "chat" ? UI.sheetChat
    : which === "members" ? UI.sheetMembers
    : which === "scan" ? UI.sheetScan
    : which === "qr" ? UI.sheetQr
    : which === "profile" ? UI.sheetProfile
    : which === "sound" ? UI.sheetSound
    : which === "look" ? UI.sheetLook
    : which === "update" ? UI.sheetUpdate
    : which === "diag" ? UI.sheetDiag
    : which === "net" ? UI.sheetNet
    : which === "info" ? UI.sheetInfo
    : which === "queue" ? UI.sheetQueue
    : which === "share" ? UI.sheetShare
    : which === "lrc" ? UI.sheetLrc
    : which === "choose" ? UI.sheetChoose
    : which === "tpl" ? UI.sheetTpl
    : which === "perm" ? $("#sheetPerm")
    : which === "smart" ? $("#sheetSmart")
    : which === "report" ? $("#sheetReport")
    : which === "duetHist" ? $("#sheetDuetHist")
    : which === "group" ? $("#sheetGroup")
    : which === "duetRep" ? $("#sheetDuetRep")
    : which === "err" ? $("#sheetErr")
    : which === "check" ? $("#sheetCheck")
    : UI.sheetList;
}
/* 判断「某个弹层是否开着」只走这里，别再读 classList */
function sheetOn(which) { return UISTATE.sheet === which; }
/* 菜单投影：登记进 MENU_IDS 就自动获得「互斥 + 外点收 + 返回收」 */
function applyMenus() {
  for (let i = 0; i < MENU_IDS.length; i++) {
    const el = $("#" + MENU_IDS[i]);
    if (el) el.classList.toggle("hidden", UISTATE.menu !== MENU_IDS[i]);
  }
}
/* 状态的唯一出口：改了状态只调它，别再各处 classList.add/remove */
function applyChrome(anim) {
  const cur = UISTATE.el;
  const els = document.querySelectorAll(".sheet");
  for (let i = 0; i < els.length; i++) if (els[i] !== cur) els[i].classList.remove("on");
  applyMenus();
  if (!cur) {
    UI.mask.classList.remove("on");
    clearTimeout(_maskHideTimer);
    _maskHideTimer = setTimeout(() => {
      if (UISTATE.el) return;              // 这 220ms 里又开了一层，别把遮罩藏了
      UI.mask.classList.add("hidden");
      if (!_inSheetOpen) syncBackGuard();
    }, 220);
    return;
  }
  clearTimeout(_maskHideTimer);
  UI.mask.classList.remove("hidden");
  if (!anim) { UI.mask.classList.add("on"); cur.classList.add("on"); return; }
  requestAnimationFrame(() => {
    if (UISTATE.el !== cur) return;        // 这一帧里已经关了/换了，别让它复活
    UI.mask.classList.add("on");
    cur.classList.add("on");
  });
}
function openSheet(which) {
  _inSheetOpen = true;
  const el = sheetElOf(which);
  if (!el) { _inSheetOpen = false; return; }
  /* 不再先 closeSheets：那会排一个 220ms 后藏遮罩的定时器，把刚打开的遮罩一起藏掉 */
  UISTATE.sheet = which;
  UISTATE.el = el;
  UISTATE.menu = "";
  if (which === "list") renderPlaylist();
  if (which === "diag") DIAG.render();
  if (which === "net") renderNetPanel();
  if (which === "look") renderLook();
  if (which === "tpl") renderTplSheet();
  applyChrome(true);
  requestAnimationFrame(() => {
    if (UISTATE.sheet !== which) return;
    if (which === "queue") { try { renderQueue(); } catch (e) {} }
    try { renderBotBar(); } catch (e) {}
    try { renderMini(); } catch (e) {}
  });
  if (which === "chat") {
    clearUnread();
    try { chatAckSend(); } catch (e) {}
    setTimeout(() => { try { UI.chatInput.focus(); } catch (e) {} }, 260);
  }
  _inSheetOpen = false;
  syncBackGuard();
}
function closeSheets() {
  UISTATE.sheet = "";
  UISTATE.el = null;
  UISTATE.menu = "";          /* 收起抽屉时「更多工具」「队列 ⋯」一起复位 */
  applyChrome(false);
  try { renderBotBar(); } catch (e) {}
  try { renderMini(); } catch (e) {}
}
/* 消息红点：收到对方消息时亮起，打开消息界面后熄灭 */
function markUnread() {
  APP.unread = (APP.unread || 0) + 1;
  show(UI.chatDot, true);
}
function clearUnread() {
  APP.unread = 0;
  show(UI.chatDot, false);
}

/* 主界面聊天入口下方露出最近两条消息，不用每次点开消息面板 */
function renderChatPeek() {
  if (!UI.chatPeek || !UI.chatPeekList) return;
  if (APP.mode !== "duet" || !APP.chatRecent.length) {
    UI.chatPeek.classList.add("hidden");
    return;
  }
  UI.chatPeek.classList.remove("hidden");
  UI.chatPeekList.innerHTML = APP.chatRecent.slice(-2).map((m) =>
    '<div class="cpLine"><b>' + esc(m.name) + "：</b>" + esc(m.text) + "</div>").join("");
}

function syncListCount() {
  const n = APP.mode === "solo" ? APP.lib.length : APP.tracks.length;
  if (UI.listCount) UI.listCount.textContent = n;
}

/* 顶部轻提示，不占版面，任何时候都看得见 */
let _toastTimer = null;
function toast(text, ms) {
  if (!UI.toast) return;
  UI.toast.textContent = text;
  UI.toast.classList.add("on");
  clearTimeout(_toastTimer);
  _toastTimer = setTimeout(() => UI.toast.classList.remove("on"), ms || 2600);
}

/* ===================== 歌单本地保存（浏览器自带数据库） =====================
   刷新/关掉页面后歌单还在，不用每次重新添加。 */
let _dbP = null;
let _dbBroken = false;     // 浏览器不让用本地数据库（比如直接双击打开本地 html 时）
let _dbWarned = false;
function openDB() {
  if (_dbP) return _dbP;
  _dbP = new Promise((res, rej) => {
    if (!window.indexedDB) { _dbBroken = true; rej(new Error("no indexedDB")); return; }
    let req;
    try { req = indexedDB.open("duetlisten", 2); } catch (e) { _dbBroken = true; rej(e); return; }
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains("tracks")) db.createObjectStore("tracks", { keyPath: "id" });
      if (!db.objectStoreNames.contains("meta")) db.createObjectStore("meta", { keyPath: "k" });
      if (!db.objectStoreNames.contains("covers")) db.createObjectStore("covers", { keyPath: "k" });
    };
    req.onsuccess = () => res(req.result);
    req.onblocked = () => { _dbBroken = true; rej(new Error("db blocked")); };
    req.onerror = () => { _dbBroken = true; rej(req.error); };
  }).catch((e) => { _dbBroken = true; throw e; });
  return _dbP;
}
function persistWarn() {
  if (_dbWarned) return;
  _dbWarned = true;
  hint("这个打开方式不能自动保存歌单（浏览器禁用了本地数据库），歌单只在本次打开期间有效", 6000);
}

function dbDo(store, mode, fn) {
  return openDB().then((db) => new Promise((res, rej) => {
    const tx = db.transaction(store, mode);
    try { fn(tx.objectStore(store)); } catch (e) { rej(e); return; }
    tx.oncomplete = () => res();
    tx.onerror = () => rej(tx.error);
    tx.onabort = () => rej(tx.error);
  })).catch((e) => {
    if (_dbBroken) persistWarn();
    throw e;
  });
}

/* 存一首歌（只在文件真的变了时调用，避免反复写大文件） */
let _quotaWarnAt = 0;
function saveTrack(t) {
  if (!t || !t.id) return;
  /* 引用模式（安卓）只存文件位置不存音频；被释放过的歌只存歌名，等用户重新选文件 */
  const ref = t.ref || null;
  const keepBlob = ref ? null : (t.blob || null);
  if (!keepBlob && !ref && !t.missing) return;
  dbDo("tracks", "readwrite", (st) => st.put({
    id: t.id, name: t.name, size: t.size, dur: t.dur, type: t.type,
    blob: keepBlob, ref: ref, missing: !!t.missing,
    mine: !!t.mine, owner: t.owner || "", lrc: t.lrc || null, lrcText: t.lrcText || "", fav: !!t.fav,
    tag: t.tag || "", note: t.note || "",
    artist: t.artist || "", album: t.album || "",
    spd: Number(t.spd) || 0, ts: Date.now(),
  })).catch((e) => {
    /* 存储写满：明确告诉用户这首歌没存住，别让它在重启后无声消失 */
    const quota = e && (e.name === "QuotaExceededError" || /quota|exceed|full/i.test(String(e.message || e)));
    const now = Date.now();
    if (now - _quotaWarnAt < 20000) return;
    _quotaWarnAt = now;
    hint(quota
      ? "手机存储空间不够了：新加的歌没能保存，关掉 App 后会消失。先删掉一些不听的歌再试"
      : "这首歌没能保存到本地，关掉 App 后可能消失", 6000);
  });
}
/* 一条曲目的存盘记录（引用模式只存位置，不存音频本身） */
function trackRec(t) {
  const ref = t.ref || null;
  const keepBlob = ref ? null : (t.blob || null);
  if (!keepBlob && !ref && !t.missing) return null;
  return {
    id: t.id, name: t.name, size: t.size, dur: t.dur, type: t.type,
    blob: keepBlob, ref: ref, missing: !!t.missing,
    mine: !!t.mine, owner: t.owner || "", lrc: t.lrc || null, lrcText: t.lrcText || "",
    fav: !!t.fav, tag: t.tag || "", note: t.note || "",
    artist: t.artist || "", album: t.album || "",
    spd: Number(t.spd) || 0, ts: Date.now(),
  };
}
/* 批量入库：一次事务写完。
   导入一整夹 200 首时，以前是 200 次「开事务 → put → 等提交」，
   每首都要排一次队，手机上能明显感到加歌在拖。 */
function saveTracksBatch(list) {
  const rows = [];
  (list || []).forEach((t) => { const r = trackRec(t); if (r) rows.push(r); });
  if (!rows.length) return Promise.resolve(0);
  return dbDo("tracks", "readwrite", (st) => { rows.forEach((r) => st.put(r)); })
    .then(() => rows.length)
    .catch((e) => {
      const quota = e && (e.name === "QuotaExceededError" || /quota|exceed|full/i.test(String(e.message || e)));
      const now = Date.now();
      if (now - _quotaWarnAt >= 20000) {
        _quotaWarnAt = now;
        hint(quota
          ? "手机存储空间不够了：这批歌没能保存，关掉 App 后会消失。先删掉一些不听的歌再试"
          : "这批歌没能保存到本地，关掉 App 后可能消失", 6000);
      }
      return 0;
    });
}
/* 接收完一首歌排队入库：一次只写一首，避免几首大文件同时压进 IndexedDB */
function flushSaveLater() {
  APP.saveLaterTimer = 0;
  const q = APP.saveLater || [];
  const t = q.shift();
  if (!t) { try { saveOrder(); } catch (e) {} return; }
  try { saveTrack(t); } catch (e) {}
  if (q.length) APP.saveLaterTimer = setTimeout(flushSaveLater, 500);
  else { try { saveOrder(); } catch (e) {} }
}
function dropTrackRec(id) {
  dbDo("tracks", "readwrite", (st) => st.delete(id)).catch(() => {});
}
/* 只存顺序（很便宜，排序/删除时用） */
function saveOrder() {
  /* 顺序里也去一次重：万一哪条路径把同一首塞了两回，别把重复 id 写进数据库 */
  const ids = [], seen = Object.create(null);
  APP.lib.forEach((t) => {
    if (!t || !t.id || seen[t.id]) return;
    seen[t.id] = 1;
    ids.push(t.id);
  });
  dbDo("meta", "readwrite", (st) => st.put({ k: "order", ids: ids })).catch(() => {});
}

function listBase() {
  if (APP.mode === "solo") return APP.lib.length + " 首在我的音乐里";
  return APP.tracks.length + " 首在一起听" + (APP.paired ? " · " + memberCount() + " 人已连接" : " · 等待其他人");
}
/* 临时提示：抽屉里的小字一起变，同时右上角弹一个轻提示，几秒后恢复常态文字 */
function hint(text, ms) {
  UI.txtListText.textContent = text;
  toast(text, Math.min(ms || 3000, 4000));
  clearTimeout(APP.hintTimer);
  APP.hintTimer = setTimeout(() => { UI.txtListText.textContent = listBase(); }, ms || 3000);
}

/* 页面打开时把上次的歌单读回来
   —— 启动时有两处会调用它，以前两处并跑，每首歌会被 push 两遍（"所有歌都被算了两遍"的根因）。
   现在只跑一次（共享同一个 Promise），并且顺手做一次去重修复：历史数据里已经被写重复的，
   这里合并成一条，并把多余的记录从数据库里删掉。 */
let _restoreP = null;
function restorePlaylist() {
  if (!_restoreP) _restoreP = restorePlaylistOnce().catch(() => {});
  return _restoreP;
}
async function restorePlaylistOnce() {
  try {
    const db = await openDB();
    const recs = await new Promise((res, rej) => {
      const tx = db.transaction("tracks", "readonly");
      const rq = tx.objectStore("tracks").getAll();
      rq.onsuccess = () => res(rq.result || []);
      rq.onerror = () => rej(rq.error);
    });
    if (!recs.length) return;

    const order = await new Promise((res) => {
      const tx = db.transaction("meta", "readonly");
      const rq = tx.objectStore("meta").get("order");
      rq.onsuccess = () => res((rq.result && rq.result.ids) || []);
      rq.onerror = () => res([]);
    });

    const byId = {};
    recs.forEach((r) => {
      if (!r || !r.id) return;
      const t = {
        id: r.id, name: r.name || "未命名歌曲", size: r.size || (r.blob ? r.blob.size : 0), dur: r.dur || 0,
        type: r.type || "", blob: r.blob || null, ref: r.ref || null, missing: !!r.missing,
        // 本机添加过的歌记在自己名下（否则重连后不会自动补传）
        mine: !!r.mine, owner: r.mine ? APP.me : (r.owner || ""),
        state: "local", pct: 0, sending: false,
        lrc: Array.isArray(r.lrc) && r.lrc.length ? r.lrc : null,
        lrcText: r.lrcText || "",
        fav: !!r.fav,
        tag: r.tag || "", note: r.note || "",
        artist: r.artist || "", album: r.album || "",
        spd: Number(r.spd) || 0,     // 这首歌自己的倍速（0 = 跟随全局）
      };
      if (t.blob) t.url = URL.createObjectURL(t.blob);
      byId[r.id] = t;
    });

    /* 按保存的顺序摊平，同一个 id 只认一次（order 里也可能被写重复） */
    const lib = [], usedId = Object.create(null), byKey = Object.create(null), dropIds = [];
    APP.alias = APP.alias || {};
    const playable = (t) => !!(t.url || t.blob || t.ref);
    const take = (t) => {
      if (!t || !t.id || usedId[t.id]) return;
      usedId[t.id] = 1;
      const k = trackKey(t);
      const keep = byKey[k];
      if (!keep) { byKey[k] = t; lib.push(t); return; }
      /* 同名同大小：同一个文件被记了两条，合成一条，优先留能播的那条 */
      if (!playable(keep) && playable(t)) {
        const i = lib.indexOf(keep);
        if (i >= 0) lib[i] = t;
        byKey[k] = t;
        dropIds.push(keep.id);
        if (keep.id !== t.id) APP.alias[keep.id] = t.id;
      } else {
        dropIds.push(t.id);
        if (t.id !== keep.id) APP.alias[t.id] = keep.id;
      }
    };
    if (order && order.length) {
      order.forEach((id) => take(byId[id]));
      Object.keys(byId).forEach((id) => take(byId[id]));
    } else {
      recs.forEach((r) => take(byId[r.id]));
    }
    APP.lib = lib;

    /* 内置三首示例歌已经下线：老版本存过的记录在这里清掉，别留一排点不了的行 */
    const legacy = lib.filter((t) => /^bi[123]$/.test(t.id));
    if (legacy.length) {
      const gon = new Set(legacy.map((t) => t.id));
      APP.lib = lib.filter((t) => !gon.has(t.id));
      APP.tracks = APP.tracks.filter((t) => !gon.has(t.id));
      gon.forEach((id) => { try { dbDo("tracks", "readwrite", (st) => st.delete(id)).catch(() => {}); } catch (e) {} });
      saveOrder();
    }

    /* 真去重了就把多余的记录从库里删掉、把顺序重写一遍，下次打开不用再算 */
    if (dropIds.length) {
      dropIds.forEach((id) => {
        if (!id || byId[id] === undefined) { /* 已被合并 */ }
        try { dbDo("tracks", "readwrite", (st) => st.delete(id)).catch(() => {}); } catch (e) {}
      });
      saveOrder();
    }

    /* 老版本存下来的歌词多半是繁体：开机洗一次成简体（洗过落标记，不再重复算） */
    try { t2sMigrateAll(APP.lib); } catch (e) {}

    renderPlaylist();
    UI.txtListText.textContent = listBase();
    restoreProgress();
  } catch (e) {}
}

/* ===================== 房间连接 ===================== */
/* 新的一次一起听：一起听歌单从空开始（「我的列表」原样保留） */
function resetSessionQueue() {
  APP.tracks = [];
  APP.plVer = 0;
  APP.plBy = "";
  APP.stateVer = 0;
  APP.lastBy = "";
  APP.alias = {};
  APP.chatRecent = [];
  APP.sendPaused = false;
  APP.curSend = null;
  renderChatPeek();
  APP.pendingTarget = null;
  APP.pendPlayId = "";
  APP.needSent.clear();
  APP.partials = {};
  Object.keys(APP.needTimers).forEach((k) => clearTimeout(APP.needTimers[k]));
  APP.needTimers = {};
  stopCurrentAudio();
  renderPlaylist();
  syncListCount();
}

/* 现在只有本机一台中转：连不上基本就是这三件事之一，提示直接说清楚，别让人去「换个网络再试」 */
function connFailText() {
  return "连接失败：连不上本机服务器（电脑没开、服务没起，或两台设备不在同一个 Wi-Fi）";
}

async function createRoom() {
  if (APP.room) return;
  /* 每次建房 / 加入都开一个新「序号」。上一次连接尝试如果还在路上，
     它失败时会把 APP.room 清空、按钮复位 —— 那会直接掐死刚建好的房间。
     带上序号后，过期的回调一律不管事。 */
  const joinSeq = (APP.roomSeq = (APP.roomSeq || 0) + 1);
  APP.role = "host";
  APP.hostId = APP.me;
  APP.jo = 1;
  APP.room = randCode();
  APP.duetJoinTs = Date.now();
  resetSessionQueue();
  $("#btnCreate").disabled = true;
  closeLobbyClient();
  stopLobbyAd();
  setConn("正在连接中转服务器…", "warn blink");
  show($("#rowCancelJoin"), true);
  try {
    await joinRoomChannel(APP.room, joinSeq);
  } catch (e) {
    if (joinSeq !== APP.roomSeq) return;    // 已经退出 / 换房间：这次失败与现在无关
    setConn(connFailText(), "err");
    show($("#rowCancelJoin"), false);
    $("#btnCreate").disabled = false;
    APP.room = "";
    return;
  }
  if (joinSeq !== APP.roomSeq) return;
  $("#btnCreate").disabled = false;        // 进门了也要放开：不然退房后这个按钮永远是灰的
  setConn("房间已创建，等待其他人加入…", "warn blink");
  UI.roomCode.textContent = APP.room;
  UI.inpCode.value = APP.room;
  show(UI.codeWrap, true);
  show($("#inviteRow"), true);
  show($("#rowGoListen"), true);
  UI.topRoomCode.textContent = APP.room;
  startLobbyAd();
  enterList();
  saveLastRoom();
  applyModeChrome();
}

async function joinRoomByCode() {
  const code = UI.inpCode.value.trim().toUpperCase();
  if (code.length < 4) {
    setConn("请输入完整的房间号", "err");
    return;
  }
  const joinSeq = (APP.roomSeq = (APP.roomSeq || 0) + 1);
  APP.role = "guest";
  APP.hostId = "";
  APP.jo = 0;
  APP.room = code;
  APP.duetJoinTs = Date.now();
  resetSessionQueue();
  $("#btnJoin").disabled = true;
  closeLobbyClient();
  stopLobbyAd();
  setConn("正在连接中转服务器…", "warn blink");
  show($("#rowCancelJoin"), true);
  try {
    await joinRoomChannel(code, joinSeq);
  } catch (e) {
    if (joinSeq !== APP.roomSeq) return;
    setConn(connFailText(), "err");
    show($("#rowCancelJoin"), false);
    $("#btnJoin").disabled = false;
    APP.room = "";
    return;
  }
  if (joinSeq !== APP.roomSeq) return;
  $("#btnJoin").disabled = false;          // 进来后放开，退房还能再输号加入
  setConn("已进入房间，正在寻找房间里的人…", "warn blink");
  show(UI.codeWrap, false);
  enterList();
  saveLastRoom();
  applyModeChrome();
}

function enterList() {
  /* 还没连上，先留在连接页；连上后再切主界面 */
  UI.tagRole.textContent = APP.role === "host" ? "房主" : "加入者";
  UI.txtListText.textContent = "等待其他人加入…";
  UI.topRoomCode.textContent = APP.room || "------";
  renderWho();
  renderPlaylist();
  tgNewSession();
}

/* ===== 房间（一起听）=====
   只有两个人：你 + 一位朋友。三个人以上时「谁在放、放到哪」这几路状态会互相打架
   （后进来的人一开播就把两边的进度来回拉），所以从协议层直接卡死在 2 人：
   第三个人的 hello 会被房间里所有人拒绝，他自己也会在发现房间已满时主动退出。 */
const MAX_MEMBERS = 2;

function peerList() { return Object.keys(APP.peers).map((id) => APP.peers[id]); }
function memberCount() { return 1 + Object.keys(APP.peers).length; }

/* 我在这间房算不算「坐定了」：已经有直连，或者进来超过 8 秒。 */
function roomSettled() {
  return peerList().some((p) => p.paired) || Date.now() - (APP.roomSince || 0) > 8000;
}
/* 满员冲突时该谁走：true = 我让位（我自己才是第三个人）
   1) 双方都知道自己排第几个：进来得晚的让位；
   2) 还不知道序号：已经有直连的那一方留下，刚进来还没连上的让位。 */
function shouldYieldTo(m) {
  const jo = Number(m && m.jo) || 0;
  if (APP.jo > 0 && jo > 0) return APP.jo > jo;
  if (peerList().some((p) => p.paired)) return false;
  return Date.now() - (APP.roomSince || 0) < 8000;
}
/* 房间满了而我是多出来的那一个：退出并回首页 */
function roomFullLeave() {
  toast("一起听只支持两个人，这间已经满了", 5000);
  clearInterval(APP.helloTimer);
  APP.helloTimer = null;
  dropRoom();
  goHome();
}

/* 认识一个新成员（不建连接，只记人） */
function ensurePeer(id, info) {
  if (!id || id === APP.me) return null;
  let p = APP.peers[id];
  if (!p) {
    p = APP.peers[id] = {
      id: id, jo: 0, arrive: (APP.arriveSeq = (APP.arriveSeq || 0) + 1), role: "", paired: false,
      pc: null, ctl: null,
      sigOut: {}, iceBuf: [], myCands: [],
      lastAnswer: null, lastOfferSdp: "",
      offerTimer: null, retryTimer: null,
      hbTimer: null, lastPong: 0, hbSeq: 0, tryCount: 0,
      retryWait: 0, reconnecting: false, closing: false,
      lastHelloReply: 0, renewSent: 0,
    };
    renderWho();
  }
  if (info) {
    if (typeof info.jo === "number" && info.jo > 0) p.jo = p.jo ? Math.min(p.jo, info.jo) : info.jo;
    if (info.role) p.role = info.role;
  }
  return p;
}

/* 对方主动退出：把人和连接一起清掉 */
function dropPeerRecord(id) {
  const p = APP.peers[id];
  if (!p) return;
  try { closePeerConn(p, true); } catch (e) {}
  delete APP.peers[id];
  delete APP.pfById[id];
  delete APP.latById[id];
  if (APP._seenJoin) delete APP._seenJoin[id];
  if (APP.hostId === id) APP.hostId = "";
  refreshPaired();
  renderWho();
}

/* 至少有一条直连就当作「已连接」 */
function refreshPaired() {
  APP.paired = peerList().some((p) => p.paired);
}

/* 房主退出后：房间里最早进来的那个人接任 */
function nextHostId() {
  const ps = peerList();
  if (!ps.length) return "";
  ps.sort((a, b) => (a.arrive || 999) - (b.arrive || 999));
  return ps[0].id;
}
function becomeHost() {
  APP.role = "host";
  APP.hostId = APP.me;
  UI.tagRole.textContent = "房主";
  startLobbyAd();
  renderWho();
  toast("你成了新房主，房间继续");
  publish({ k: "role", from: APP.me, host: APP.me });
}
function followNewHost(id) {
  APP.role = "guest";
  APP.hostId = id;
  UI.tagRole.textContent = "加入者";
  stopLobbyAd();
  renderWho();
}
function electHost(byId) {
  if (!APP.room) return;
  const nid = byId || nextHostId();
  if (!nid) return;
  if (nid === APP.me) becomeHost();
  else followNewHost(nid);
}

/* 每条连接都用一个全新的 ClientId 后缀。
   以前房间连接固定是 APP.me+"b"+i：退房后万一有旧连接没清干净、
   或者重连迟到一步，新房间那条就会被服务器「同号顶掉」，两边互相踢，
   表现就是一直重连、房间建不起来。加个序号后，旧连接顶不到新连接。 */
let _mqSeq = 0;
function mqTag() { return (++_mqSeq).toString(36); }

async function joinRoomChannel(room, joinSeq) {
  if (joinSeq == null) joinSeq = APP.roomSeq || 0;
  APP.topic = TOPIC_PREFIX + room;
  APP.seenMid = new Set();
  APP.roomSince = Date.now();     // 什么时候进的房：满员时用它判断我是不是刚来的那个

  /* 进房前先拉一次地址簿（v1.54.0）：隧道域名随时可能变，这一步决定异地能不能找到对方。
     最多等 1.5 秒 —— 地址簿打不开就先用现有候选（公共站兜底），不拖慢正常进房。 */
  try {
    await Promise.race([
      tunnelHubDir(false),
      new Promise((r) => setTimeout(r, 1500)),
    ]);
  } catch (e) {}

  closeMqs();

  /* 每个中转站单独挂一条连接：电脑端常常只有其中一个能通，
     两端都会在所有能通的站上收发，所以只要有一个公共站就能互相找到 */
  brokerRanked().forEach((url, i) => {
    const mq = new MqttWS([url], APP.me + "b" + i + "s" + mqTag(), onMqttMessage);
    mq.topic = APP.topic;
    mq.onOnline = () => {
      if (!APP.paired) {
        setPill("中转已连", "ok");
        setConn("中转已连，等待其他人…", "ok");
      } else {
        setPill("已连接 · " + memberCount() + " 人", "ok");
      }
      publish(helloMsg());
      /* 中转断过又连回来：只发 hello 的话，对方要等到下一轮 5 秒例行补发才知道我放到哪了，
         中间断的这几秒进度会明显落后。这里立刻补一份当前进度（rc 标记 → 对方只补进度、
         不会把同一首歌重新下载），断线期间队列有变化也一并补上。
         多条中转会各自触发 onOnline，用时间戳节流成 5 秒最多一次。 */
      if (APP.paired && Date.now() - (APP._reconnSyncTs || 0) > 5000) {
        APP._reconnSyncTs = Date.now();
        try { sendStateNow(null, true); } catch (e) {}
        setTimeout(() => { try { syncQueueToPeer(); } catch (e) {} }, 900);
      }
    };
    mq.onLost = () => {
      if (!mqAnyConnected()) {
        setPill("中转断开，重连中", "warn blink");
        setConn("中转连接断开，正在重连…", "warn blink");
      }
      mq.connect().catch(() => {});
    };
    APP.mqs.push(mq);
    /* 自己的 hub 立刻连；公共站晚 1.2 秒再连。
       错开一点点是为了避免几路同时握手互相抢带宽（TLS 慢的那条容易被判超时弃掉，
       结果一端连了局域网、另一端只剩公共站，两边不在同一个服务器上）。
       但以前这个延后是 5 秒 —— 那是按「局域网 1 秒内必连上」估的，
       异地时自建站根本连不上，这 5 秒就是纯白等：进房间先慢 5 秒才开始找公共站。
       1.2 秒足够错开握手，异地也能在 3 秒内进房。 */
    if (url.indexOf("emqx.io") >= 0) {
      setTimeout(() => {
        if (APP.room === room && joinSeq === APP.roomSeq && !mq.connected) mq.connect().catch(() => {});
      }, 1200);
    } else {
      mq.connect().catch(() => {});
    }
  });

  /* 等到至少一条中转连上；全都不通就无限重试（指数退避）。
     注意：退出房间 / 换房间时 APP.roomSeq 会 +1，这个循环必须当场结束，
     否则它会一直重试，还会在失败回调里把新房间的 APP.room 清掉。 */
  let n = 0;
  let lastKick = Date.now();
  let lastDir = Date.now();
  while (!mqAnyConnected()) {
    if (joinSeq !== APP.roomSeq || !APP.room || APP.room !== room) throw new Error("已取消");
    /* 一直连不上，可能不是网络差，而是隧道重启换了域名（quick tunnel 每次重启都变）。
       每 12 秒强制刷一次地址簿；拿到一个「本地还没在连」的新地址，就按新候选重建一遍。
       重建只允许短时间内试 3 次，避免地址簿和实际服务端不同步时来回打转。 */
    if (Date.now() - lastDir > 12000) {
      lastDir = Date.now();
      const nu = await tunnelHubDir(true).catch(() => "");
      if (nu) {
        const target = withToken(nu);
        const have = APP.mqs.map((m) => String((m.brokers && m.brokers[0]) || ""));
        if (have.indexOf(target) < 0) {
          const now = Date.now();
          if (!APP._hubRebuildAt || now - APP._hubRebuildAt > 60000) { APP._hubRebuildAt = now; APP._hubRebuildN = 0; }
          APP._hubRebuildN = (APP._hubRebuildN || 0) + 1;
          if (APP._hubRebuildN <= 3) {
            setConn("发现新的中转地址，正在切换…", "warn blink");
            try { DIAG.push("中转", "按新地址重建：" + nu.replace(/^wss?:\/\//, "").split("/")[0]); } catch (e) {}
            return joinRoomChannel(room, joinSeq);
          }
        }
      }
    }
    if (Date.now() - lastKick > 8000) {
      lastKick = Date.now();
      n++;
      setConn("中转服务器连不上，正在第 " + n + " 次重试…", "warn blink");
      setPill("中转重试第 " + n + " 次", "warn blink");
      show(UI.rowRetryConn, true);
      APP.mqs.forEach((m) => { if (!m.connected) m.connect().catch(() => {}); });
    }
    await sleep(300);
  }

  publish(helloMsg());
  /* 房间没满、或还有人没连上，就一直报到；别人进来时也能马上发现我。
     5 秒一次足够（进房间那一刻和连上中转时都会立刻报一次），
     以前 2.5 秒一次纯粹是在喂公共站的限速。 */
  clearInterval(APP.helloTimer);
  APP.helloTimer = setInterval(() => {
    if (!APP.room) return;
    if (memberCount() >= MAX_MEMBERS && peerList().every((p) => p.paired)) return;
    publish(helloMsg());
  }, 5000);

  clearInterval(APP.pingTimer);
  APP.pingTimer = setInterval(() => {
    const seq = Math.floor(Math.random() * 1e6);
    pingLogPush(seq);
    publish({ k: "ping", from: APP.me, seq: seq, t1: Date.now() });
  }, 6000);

  show(UI.rowRetryConn, true);
}

function mqAnyConnected() { return APP.mqs.some((m) => m.alive()); }
function mqKick() {
  APP.mqs.forEach((m) => { if (!m.connected) m.connect().catch(() => {}); });
}
/* 换网 / 回前台：把「看着还连着、其实已经假死」的中转直接掐掉重连 */
function mqRevive() {
  APP.mqs.forEach((m) => {
    if (m.connected && !m.alive()) {
      m.connected = false;
      try { m.ws.close(); } catch (e) {}
      m.connect().catch(() => {});
    } else if (!m.connected) {
      m.connect().catch(() => {});
    }
  });
}
/* 换房间时把上一批中转连接全部关掉，避免越连越多 */
function closeMqs() {
  APP.mqs.forEach((m) => { try { m.dispose(); } catch (e) {} });
  APP.mqs = [];
}

/* 心跳/播放状态这类「丢了下一轮还会再发」的消息，用 QoS0，丢了不重传；
   信令和一次性通知用 QoS1，公共中转偶尔丢包也不会把 offer / ice 丢掉。 */
const TELEMETRY_KINDS = { ping: 1, stat: 1 };
/* 这几个必须两条连接都发：信令、进房报到、离场、满员拒绝。
   体积小、次数少（一次连接建立也就十几条），多发一份换「某条连接假死也能通」。 */
const DUAL_KINDS = {
  hello: 1, offer: 1, answer: 1, ice: 1, ack: 1, renew: 1,
  reject: 1, need: 1, req: 1, songUrl: 1, bye: 1, role: 1,
};
/* 这条连接属于哪台服务器：自己的 hub（局域网直连这台电脑）还是一个公共站 */
function mqGroupOf(mq) {
  const u = String((mq && mq.brokers && mq.brokers[0]) || "");
  if (u.indexOf("emqx.io") >= 0) return "public";
  return "hub";
}

function publish(obj, opt) {
  if (!APP.mqs.length) return;
  const msg = Object.assign({}, obj);
  if (!msg.mid) msg.mid = APP.me + "-" + (APP.midSeq++).toString(36);
  const s = JSON.stringify(msg);
  const qos = TELEMETRY_KINDS[msg.k] ? 0 : 1;

  /* 实测（.chk/mq_isolation.js）：broker-cn.emqx.io 和 broker.emqx.io 是同一个集群的两个入口 ——
     往 cn 发的消息，只在 emqx.io 上订阅也能收到。所以「每个站各发一份」根本没换来冗余，
     只是把同一条消息发了两遍：对端收两份再靠 mid 去重，上游带宽和公共站的限速压力都翻倍
     （这正是「用着用着突然断一下」的一个来源）。非信令消息只发一条最健康的连接。 */
  if (!DUAL_KINDS[msg.k]) {
    /* 按「服务器」分组各发一份，而不是只发最快的那条连接。
       原因：两端可能连的不是同一个站 —— 一端连上了本机服务器，另一端退回公共站，
       或者干脆都退回了公共站。如果只发最快的那条，另一端就永远收不到状态，
       表现是「配对成功了，但点播放对方毫无反应」。
       同一组内部只发一份：两个 emqx 地址是同一集群，重复发只是白耗带宽。 */
    const seen = Object.create(null);
    const picked = [];
    APP.mqs.forEach((mq) => {
      const g = mqGroupOf(mq);
      if (seen[g]) return;
      if (!mq.alive() && !mq.connected) return;
      seen[g] = 1;
      picked.push(mq);
    });
    if (!picked.length && APP.mqs[0]) picked.push(APP.mqs[0]);
    picked.forEach((mq) => mq.publish(APP.topic, s, qos));
    return;
  }
  APP.mqs.forEach((mq) => mq.publish(APP.topic, s, qos));
}

function publishRaw(topic, payload) {
  APP.mqs.forEach((mq) => mq.publish(topic, payload));
}

/* ===================== 消息分发 ===================== */
function onMqttMessage(topic, payload) {
  let m = null;
  try { m = JSON.parse(new TextDecoder().decode(payload)); } catch (e) { return; }
  if (!m || m.from === APP.me || !APP.room) return;
  /* 点对点消息只给指定的人，其他人直接忽略（注意 move 操作里的 to 是序号，不能混） */
  if (typeof m.to === "string" && m.to && m.to !== APP.me) return;
  /* 多个中转站会把同一条消息各送一次，只处理第一次 */
  if (m.mid) {
    if (APP.seenMid.has(m.mid)) return;
    APP.seenMid.add(m.mid);
    if (APP.seenMid.size > 400) APP.seenMid.delete(APP.seenMid.values().next().value);
  }

  switch (m.k) {
    case "hello": {
      if (m.pf) applyPeerProfile(m.pf, m.from);
      if (APP.mode === "duet") publishProfile(false);
      /* 有人进来：房主补一份收藏清单，保证两边 ★ 一致 */
      if (APP.role === "host") setTimeout(publishFavList, 600);

      /* 满员了（一起听固定两个人）：坐定的那一位把新来的挡在门外；
         如果才发现我自己才是多出来的第三个，就自己退出去，绝不硬挤 */
      if (!APP.peers[m.from] && memberCount() >= MAX_MEMBERS) {
        if (shouldYieldTo(m)) { roomFullLeave(); break; }
        publish({ k: "reject", from: APP.me, to: m.from, reason: "full" });
        break;
      }
      const p = ensurePeer(m.from, { jo: m.jo, role: m.role });
      if (!p) break;
      /* 保险：真挤成三个人时，多出来的那个人退出 */
      if (memberCount() > MAX_MEMBERS) { roomFullLeave(); break; }
      if (!APP._seenJoin) APP._seenJoin = Object.create(null);
      if (!APP._seenJoin[m.from]) {
        APP._seenJoin[m.from] = 1;
        addSys(nameOf(m.from) + " 加入了房间");
      }
      if (m.host && !APP.hostId) APP.hostId = m.host;
      /* 记下自己排第几个进来：还不知道就排在对方后面，已经知道了就取更早的那个 */
      if (m.jo > 0) APP.jo = APP.jo > 0 ? Math.min(APP.jo, m.jo) : (m.jo + 1);

      // 还没建连接就回一声，让对方也认识我（同一个对端最多 2 秒一次）
      const now = Date.now();
      if (!p.pc && now - (p.lastHelloReply || 0) > 2000) {
        p.lastHelloReply = now;
        publish(helloMsg({ to: p.id }));
      }

      /* 谁发起：id 大的那一端发 offer，永远不会两边同时发（没有 glare） */
      if (APP.me > p.id) {
        if (!p.pc || p.pc.connectionState === "failed" || p.pc.connectionState === "closed") {
          if (!p.retryTimer) {
            createPeer(p, true);
            if (!p.paired) setConn("有新成员，正在建立直连…", "warn blink");
          }
        } else if (m.renew) {
          tryRestartIce(p);
        }
      } else if (m.renew) {
        // 我是被动端，等对方重新发 offer 就好
      }
      renderWho();
      break;
    }
    case "offer": {
      sendAck(m);
      /* 满员时陌生人的 offer 不接：不然绕过 hello 也能硬塞进第三个人 */
      if (!APP.peers[m.from] && memberCount() >= MAX_MEMBERS) {
        if (shouldYieldTo(m)) { roomFullLeave(); break; }
        publish({ k: "reject", from: APP.me, to: m.from, reason: "full" });
        break;
      }
      const p = ensurePeer(m.from);
      if (!p) break;
      const fp = m.sdp && m.sdp.sdp;
      if (!p.pc || p.pc.signalingState === "closed" || p.pc.connectionState === "failed") {
        createPeer(p, false);
        p.lastOfferSdp = fp || "";
        acceptOffer(p, m);
      } else if (p.paired && p.pc.signalingState === "stable") {
        // 对方换网 / restartIce 后会发来新 offer，这里重新协商
        if (fp && fp !== p.lastOfferSdp) {
          p.lastOfferSdp = fp;
          acceptOffer(p, m);
        }
      } else if (!p.paired && p.lastAnswer) {
        // 之前协商的 answer 可能丢了，重发一次
        sigSend(p, "answer", { k: "answer", sdp: p.lastAnswer });
      }
      break;
    }
    case "answer": {
      const p = APP.peers[m.from];
      if (p && p.pc && p.pc.signalingState === "have-local-offer") {
        p.pc.setRemoteDescription(m.sdp)
          .then(() => { flushIce(p); sigStop(p, "offer"); })
          .catch(() => {});
      }
      sendAck(m);
      break;
    }
    case "ack":
      onSigAck(m);
      break;
    case "ice": {
      const p = APP.peers[m.from];
      if (!p || !p.pc) break;
      /* 新格式是一包多条；老版本发的是单条 m.c，两种都认 */
      const arr = Array.isArray(m.cs) ? m.cs : (m.c ? [m.c] : []);
      if (!arr.length) break;
      if (p.pc.remoteDescription && p.pc.remoteDescription.type) {
        arr.forEach((c) => { try { p.pc.addIceCandidate(c).catch(() => {}); } catch (e) {} });
      } else {
        arr.forEach((c) => p.iceBuf.push(c));   /* 对方的 SDP 还没到，先攒着，设好远端描述后补上 */
      }
      break;
    }
    case "renew": {
      const p = APP.peers[m.from];
      if (p && APP.me > p.id) tryRestartIce(p);
      break;
    }
    case "songUrl": {
      /* 对方直连不通，把歌放到了班级网站上：这里直接拿这个地址播，不用再等 P2P */
      const t = findTrack(localId(m.id));
      if (!t || !m.url) break;
      const abs = /^https?:/i.test(m.url) ? m.url : (duetSrvBase() + m.url);
      if (!abs) break;
      t.relayUrl = abs;
      if (m.size) t.size = Number(m.size) || t.size;
      if (!t.blob) {
        if (t.url && t.id !== APP.curId) { try { URL.revokeObjectURL(t.url); } catch (e) {} }
        t.url = abs;
      }
      t.state = "local";
      t.pct = 0;
      t.fail = false;
      t.synthetic = false;
      t.missing = false;
      clearNeedFor(t.id);
      if (window.DIAG) DIAG.push("中转", "「" + t.name + "」从服务器取到");
      renderPlaylist();
      ensureBuffer();
      if (APP.pendPlayId === t.id) { APP.pendPlayId = ""; selectTrack(t.id, true, true); }
      break;
    }
    case "reject": {
      if (m.reason === "full") {
        toast("一起听只支持两个人，这间已经满了", 5000);
        clearInterval(APP.helloTimer);
        APP.helloTimer = null;
        dropRoom();
        goHome();
      }
      break;
    }
    case "bye": {
      const p = APP.peers[m.from];
      const wasHost = (APP.hostId === m.from) || (p && p.role === "host");
      const next = m.next || "";
      addSys(nameOf(m.from) + " 离开了房间");
      APP.hadPeer = false;
      APP.offlineSince = 0;
      dropPeerRecord(m.from);
      if (memberCount() <= 1) {
        setConn("其他人都离开了，还在等新的人加入…", "warn blink");
        setPill("等待其他人加入", "warn blink");
      }
      if (wasHost) electHost(next);
      refreshPaired();
      renderWho();
      break;
    }
    case "role": {
      if (m.host) {
        APP.hostId = m.host;
        APP.role = (m.host === APP.me) ? "host" : "guest";
        UI.tagRole.textContent = APP.role === "host" ? "房主" : "加入者";
        if (APP.role === "host") startLobbyAd(); else stopLobbyAd();
        renderWho();
        addSys(nameOf(m.host) + " 成为房主");
      }
      break;
    }
    /* 房间里的实时表情飘屏 */
    case "emoji":
      if (m.e) floatEmoji(m.e, m.from);
      break;
    case "ping":
      publish({ k: "pong", to: m.from, from: APP.me, seq: m.seq, t1: m.t1, t2: Date.now(), t3: Date.now() });
      break;
    case "pong":
      onPong(m);
      break;
    case "state":
      if (audio) applyPeerState(m);
      break;
    /* 对方每 3 秒报一次播放状态：用来区分「正在缓冲」和「卡住了」 */
    case "stat":
      if (m.from !== APP.me) {
        APP.peerStat[m.from] = {
          st: m.st || "idle", trk: m.trk || "", ts: Date.now(),
          pos: Number(m.pos) || 0, dur: Number(m.dur) || 0,
        };
      }
      break;
    /* 对方切了倍速：跟随对方（本机长按试听不会被这条盖掉） */
    case "speed":
      if (m.from !== APP.me) setSpeed(m.v, true);
      break;
    /* 收藏状态：一起听时房间内共享，按共享歌单里的同一首歌对齐 */
    case "fav": {
      const q = findInQueue(localId(m.id)) || findInQueue(m.id);
      if (!q || !!q.fav === !!m.on) break;
      q.fav = !!m.on;
      saveTrack(q);
      renderPlaylist();
      if (m.on) hint("对方收藏了「" + (q.name || m.name || "这首歌") + "」", 2000);
      break;
    }
    case "fav_list": {
      if (!Array.isArray(m.list)) break;
      let changed = 0;
      m.list.forEach((it) => {
        if (!it || !it.id) return;
        const q = findInQueue(localId(it.id)) || findInQueue(it.id);
        if (q && !q.fav) { q.fav = true; saveTrack(q); changed++; }
      });
      if (changed) {
        renderPlaylist();
        hint("已同步房间里的 " + changed + " 首收藏", 2200);
      }
      break;
    }
    case "pl_op":
      applyPlOp(m);
      break;
    case "pl_sync":
      applyPlSync(m);
      break;
    case "need": {
      // 有人没收到这首歌，我手上有就补传给他
      const t = findTrack(localId(m.id));
      /* 引用模式的歌没有 blob，但能现场从手机里读出来，也要能补传 */
      if (!t || (!t.blob && !t.ref)) break;
      const owner = t.owner || "";
      // 原主人还在线的话让他自己发，别人不用抢
      if (owner && owner !== APP.me && APP.peers[owner]) break;
      if (t.sentTo) delete t.sentTo[m.from];   // 对方明确说没收到，就重新发一次
      const pp = APP.peers[m.from];
      /* 跟这个人没有可用的直连（打洞一直没通 / 他刚回来）：直接走服务器中转，
         别让「need」在两台设备之间来回空转 */
      if (!pp || !pp.pc || pp.pc.connectionState !== "connected") {
        if (t.relayUrl) publish({ k: "songUrl", from: APP.me, id: t.id, url: t.relayUrl, size: t.size || 0, name: t.name });
        else relayUpload(t, "need");
        break;
      }
      queueTrackSend(t, m.from);
      break;
    }
    case "lrc": {
      if (!m.id || !m.text) break;
      /* 对方发来的也可能是繁体（他那边搜到的），落地前统一转简体 */
      const ltxt = t2sText(String(m.text));
      APP.lrcCache[m.id] = ltxt;
      let lt = findTrack(localId(m.id));
      /* 两边这首歌 id 不一样（各自本地导入的同一个文件）：按名字+大小认领 */
      if (!lt && m.name) {
        const k = String(m.name) + "|" + (Number(m.size) || 0);
        lt = APP.tracks.find((x) => trackKey(x) === k) || APP.lib.find((x) => trackKey(x) === k);
      }
      if (lt) {
        const lines = m.plain ? [] : parseLrc(ltxt);
        lt.lrc = lines.length ? lines : null;
        lt.lrcText = lines.length ? "" : ltxt;
        if (lt.id === APP.curId) renderLyrics();
        saveTrack(lt);
        hint("有人给「" + lt.name + "」加了歌词" + (lines.length ? "" : "（纯文本）"));
      }
      break;
    }
    case "mode":
      if (m.ver && m.ver > APP.shuffleVer) {
        APP.shuffleVer = m.ver;
        APP.shuffle = !!m.on;
        APP.shuffleSeed = Number(m.seed) || 1;
        resetShuffleRound();
        if (typeof m.repeat === "number") APP.repeat = clamp(m.repeat, 0, 2);
        saveMode();
        renderShuffleBtn();
        renderRepeatBtn();
        try { renderQueue(); } catch (e) {}
        /* 对方改了播放模式：这边排队要传/要收的歌立刻按新顺序重排 */
        try { onPlayOrderChanged(); } catch (e) {}
        toast(modeText());
      }
      break;
    case "shuffle":
      if (m.ver && m.ver > APP.shuffleVer) {
        APP.shuffleVer = m.ver;
        APP.shuffle = !!m.on;
        APP.shuffleSeed = Number(m.seed) || 1;
        resetShuffleRound();
        renderShuffleBtn();
        try { renderQueue(); } catch (e) {}
        try { onPlayOrderChanged(); } catch (e) {}
        toast(m.on ? "有人开启了随机播放" : "有人切回顺序播放");
      }
      break;
    case "profile":
      if (applyPeerProfile({ name: m.name, avatar: m.avatar }, m.from)) {
        toast("有人更新了头像/名字");
      }
      break;
    case "chat":
      if ((typeof m.text === "string" && m.text) || (typeof m.img === "string" && m.img)) {
        const rec = addChat(
          typeof m.text === "string" ? m.text.slice(0, 200) : "",
          false, m.from, m.quote || null,
          { id: m.id, img: typeof m.img === "string" ? m.img : "", ts: m.ts }
        );
        if (!rec) break;
        /* 停在消息界面时直接算已读并回执；否则亮红点 + 震动/提示音 */
        if (sheetOn("chat") && !document.hidden) {
          chatAckSend();
        } else {
          markUnread();
          chatNotifyPing();
        }
      }
      break;
    case "chatRead":
      chatApplyRead(m.ids);
      break;
    case "chatDel": {
      const rec = chatById(String(m.id || ""));
      if (rec && !rec.mine && !rec.del) chatMarkDel(rec);
      break;
    }
  }
}

/* ===================== 弱网检测与降载（v1.14.0） ===================== */
/* 最近 20 轮 ping 的应答情况：网络面板里用来算丢包率 */
const PINGLOG = [];
function pingLogPush(seq) {
  PINGLOG.push({ seq: seq, ts: Date.now(), ok: false });
  if (PINGLOG.length > 20) PINGLOG.shift();
}
function pingLogAck(seq) {
  for (let i = PINGLOG.length - 1; i >= 0; i--) {
    if (PINGLOG[i].seq === seq) { PINGLOG[i].ok = true; return; }
  }
}
function pingLossRate() {
  const now = Date.now();
  const done = PINGLOG.filter((r) => r.ok || now - r.ts > 6000);
  if (done.length < 3) return null;
  return Math.round(done.filter((r) => !r.ok).length / done.length * 100);
}
const NETQ = { samples: [], slow: false, good: 0 };
function netqEval() {
  const conn = navigator.connection || navigator.mozConnection || navigator.webkitConnection;
  const et = conn && conn.effectiveType ? String(conn.effectiveType) : "";
  const badType = et === "slow-2g" || et === "2g";
  if (badType) { netqSet(true); return; }
  if (!NETQ.samples.length) { if (et === "3g" || et === "4g") netqSet(false); return; }
  const arr = NETQ.samples.slice().sort((a, b) => a - b);
  const med = arr[Math.floor(arr.length / 2)];
  if (med > 350) { NETQ.good = 0; netqSet(true); return; }
  if (med < 200) { NETQ.good++; if (NETQ.good >= 3) netqSet(false); }
  else NETQ.good = 0;
}
function netqSet(slow) {
  if (NETQ.slow === slow) return;
  NETQ.slow = slow;
  NETQ.good = 0;
  NETQ.samples = [];
  const el = $("#netWeak");
  if (el) el.classList.toggle("hidden", !slow);
  document.body.classList.toggle("net-slow", slow);
  if (slow) hint("网络较差：已降低封面和歌词的加载频率", 4000);
  else { try { scheduleCovers(activeTracks()); } catch (e) {} }
}

/* ===================== 时钟对表（NTP 思路） ===================== */
function onPong(m) {
  const t4 = Date.now();
  pingLogAck(m.seq);
  const rtt = (t4 - m.t1) - (m.t3 - m.t2);
  if (rtt < -50) return;
  if (m.from) APP.latById[m.from] = Math.max(0, rtt);
  if (rtt >= 0 && rtt < 10000) {
    NETQ.samples.push(rtt);
    if (NETQ.samples.length > 8) NETQ.samples.shift();
    netqEval();
  }
  if (rtt < APP.bestRtt) {
    APP.bestRtt = rtt;
    APP.offset = ((m.t2 - m.t1) + (m.t3 - t4)) / 2;
  }
  UI.clockVal.textContent = "对表 " + Math.round(APP.offset || 0) + "ms / 延迟 " + Math.round(rtt) + "ms";
}

/* ===================== WebRTC 点对点（每个成员一条独立连接） ===================== */
function createPeer(p, initiator) {
  if (!p) return;
  closePeerConn(p, true);
  p.closing = false;
  p.paired = false;

  /* 连续失败两次以上，或之前已经靠 TURN 才连上过，就用带中转的配置；
     否则先用纯 STUN 快速尝试。 */
  if ((p.tryCount || 0) >= 2) p.needTurn = true;
  const pc = new RTCPeerConnection(p.needTurn ? ICE_TURN : ICE_STUN);
  p.pc = pc;
  p.myCands = [];

  pc.onicecandidate = (e) => {
    if (!e.candidate) return;
    p.myCands.push(e.candidate);
    if (p.myCands.length > 24) p.myCands.shift();
    /* 候选攒 120ms 打成一包再发。一个连接常有十几条候选，以前一条一发、
       还要往两个中转各推一份 + QoS1 重传，几十条小消息很容易撞上公共站限速。 */
    clearTimeout(p.iceFlushT);
    p.iceFlushT = setTimeout(() => {
      if (p.pc !== pc || !p.myCands.length) return;
      publish({ k: "ice", from: APP.me, to: p.id, cs: p.myCands.slice(-12) });
    }, 120);
  };

  pc.onconnectionstatechange = () => {
    if (p.pc !== pc) return;
    const st = pc.connectionState;
    if (st === "connected") {
      p.tryCount = 0;
      p.closing = false;
      if (window.DIAG) DIAG.push("直连", "与 " + p.id.slice(-4) + " 已连通");
      setConn("已直连成功（不经过服务器）", "ok");
      setPill("已连接 · " + memberCount() + " 人", "ok");
      show(UI.tipFallback, false);
      pumpSendQueue();
      ensureBuffer();
    } else if (st === "disconnected") {
      if (window.DIAG) DIAG.push("直连", "与 " + p.id.slice(-4) + " 连接不稳，尝试恢复");
      setPill("直连不稳，正在恢复", "warn blink");
      if (p.paired) {
        // 先温和地重启 ICE，救不回来再整条重建
        if (!tryRestartIce(p)) {
          setTimeout(() => { if (p.pc === pc && pc.connectionState !== "connected") reconnectPeer(p); }, 3000);
        }
      }
    } else if (st === "failed" || st === "closed") {
      if (window.DIAG) DIAG.push("直连", "与 " + p.id.slice(-4) + " 连接断开");
      if (p.closing) return;
      if (p.paired) reconnectPeer(p);
      else retryPair(p);
    }
  };

  pc.oniceconnectionstatechange = () => {
    if (p.pc !== pc) return;
    if (pc.iceConnectionState === "failed") {
      if (p.paired) { if (!tryRestartIce(p)) reconnectPeer(p); }
      else retryPair(p);
    }
  };

  pc.ondatachannel = (e) => {
    const label = e.channel.label || "";
    if (label.startsWith("file:")) {
      receiveTrackChannel(e.channel, label.slice(5), p);
    } else {
      bindCtlChannel(p, e.channel);
    }
  };

  if (initiator) {
    bindCtlChannel(p, pc.createDataChannel("ctl", { ordered: true }));
    pc.createOffer()
      .then((o) => pc.setLocalDescription(o))
      .then(() => {
        if (p.pc === pc && pc.localDescription) {
          sigSend(p, "offer", { k: "offer", sdp: pc.localDescription }, 8);
        }
      })
      .catch(() => {});
  }

  /* 兜底看门狗：22 秒还没连上就换一轮重试，避免一直干等 */
  clearTimeout(p.offerTimer);
  p.offerTimer = setTimeout(() => {
    if (p.pc !== pc || p.paired) return;
    if (pc.connectionState === "connected") return;
    retryPair(p);
  }, 22000);
}

/* 拆掉某一个人的连接（保留成员记录，方便重连） */
function closePeerConn(p, markClosing) {
  if (!p) return;
  if (markClosing) p.closing = true;
  clearTimeout(p.offerTimer);
  p.offerTimer = null;
  clearTimeout(p.retryTimer);
  p.retryTimer = null;
  stopCtlHeartbeat(p);
  sigStopAll(p);

  const dc0 = p.ctl;
  p.ctl = null;
  try { if (dc0) dc0.close(); } catch (e) {}

  const pc0 = p.pc;
  p.pc = null;
  try { if (pc0) pc0.close(); } catch (e) {}

  const was = p.paired;
  p.paired = false;
  p.lastAnswer = null;
  p.lastOfferSdp = "";
  p.iceBuf = [];
  p.myCands = [];
  if (was) refreshPaired();
}

/* 关键信令重发（等对方 ack，收到就停，最多重试 tries 次） */
function sigSend(p, kind, msg, tries) {
  if (!p) return;
  sigStop(p, kind);
  const rid = kind + "-" + Math.random().toString(36).slice(2, 8);
  const full = Object.assign({ from: APP.me, to: p.id, rid: rid }, msg);
  const rec = { rid: rid, msg: full, n: 0, timer: null };
  rec.timer = setInterval(() => {
    if (!APP.room || !APP.peers[p.id]) { sigStop(p, kind); return; }
    rec.n++;
    if (rec.n >= (tries || 6)) { sigStop(p, kind); return; }
    publish(full);
    /* offer 重发时把最近的候选合成一条再喊一遍，防止那包候选丢了 */
    if (kind === "offer" && p.myCands.length) {
      publish({ k: "ice", from: APP.me, to: p.id, cs: p.myCands.slice(-8) });
    }
  }, kind === "offer" ? 3000 : 2500);
  p.sigOut[kind] = rec;
  publish(full);
}

function sigStop(p, kind) {
  const r = p && p.sigOut[kind];
  if (!r) return;
  clearInterval(r.timer);
  delete p.sigOut[kind];
}
function sigStopAll(p) { if (p) Object.keys(p.sigOut).forEach((k) => sigStop(p, k)); }
function onSigAck(m) {
  if (!m.rid) return;
  peerList().forEach((p) => {
    Object.keys(p.sigOut).forEach((k) => {
      if (p.sigOut[k] && p.sigOut[k].rid === m.rid) sigStop(p, k);
    });
  });
}
function sendAck(m) {
  if (!m.rid) return;
  publish({ k: "ack", from: APP.me, to: m.from, rid: m.rid });
}

function flushIce(p) {
  const pc = p && p.pc;
  if (!pc) return;
  const buf = p.iceBuf.splice(0);
  buf.forEach((c) => { try { pc.addIceCandidate(c).catch(() => {}); } catch (e) {} });
}

function acceptOffer(p, m) {
  setConn("正在建立直连…", "warn blink");
  const pc = p && p.pc;
  if (!pc) return;
  pc.setRemoteDescription(m.sdp)
    .then(() => { flushIce(p); return pc.createAnswer(); })
    .then((a) => pc.setLocalDescription(a))
    .then(() => {
      if (p.pc !== pc || !pc.localDescription) return;
      p.lastAnswer = pc.localDescription;
      sigSend(p, "answer", { k: "answer", sdp: pc.localDescription }, 6);
    })
    .catch(() => {});
}

/* 温和恢复：只重启 ICE 重新打洞，不掉歌单、不用重传 */
function tryRestartIce(p) {
  const pc = p && p.pc;
  if (!pc || typeof pc.restartIce !== "function") return false;
  if (pc.signalingState !== "stable") return false;
  try {
    pc.restartIce();
    setPill("正在重新打洞…", "warn blink");
    if (APP.me > p.id) {
      // id 大的这一端负责重新发 offer
      pc.createOffer()
        .then((o) => pc.setLocalDescription(o))
        .then(() => {
          if (p.pc === pc && pc.localDescription) {
            sigSend(p, "offer", { k: "offer", sdp: pc.localDescription }, 6);
          }
        })
        .catch(() => {});
    } else {
      // 让另一头重新协商
      const now = Date.now();
      if (now - (p.renewSent || 0) > 5000) {
        p.renewSent = now;
        publish({ k: "renew", from: APP.me, to: p.id });
      }
    }
    return true;
  } catch (e) { return false; }
}

/* 直连心跳：3 秒一次，10 秒没回音就当断了 */
function startCtlHeartbeat(p) {
  if (!p) return;
  stopCtlHeartbeat(p);
  p.lastPong = Date.now();
  p.hbSeq = 0;
  p.hbTimer = setIntervalNative(() => {
    const dc = p.ctl;
    if (!dc || dc.readyState !== "open") { stopCtlHeartbeat(p); return; }
    p.hbSeq++;
    try { dc.send(JSON.stringify({ t: "hb", s: p.hbSeq })); } catch (e) {}
    // 锁屏 / 切后台时系统会挂起定时器，这时候不判死
    if (!document.hidden && Date.now() - p.lastPong > 10000) {
      stopCtlHeartbeat(p);
      p.paired = false;
      refreshPaired();
      setPill("直连断了，自动重连", "warn blink");
      reconnectPeer(p);
    }
  }, 3000);
}
function stopCtlHeartbeat(p) {
  if (!p) return;
  clearInterval(p.hbTimer);
  p.hbTimer = null;
}

/* 直连失败（手机流量对流量很常见）：无限重试，间隔指数变长，不会一直猛打 */
function retryPair(p) {
  if (!p || !APP.room || p.paired) return;
  p.tryCount = (p.tryCount || 0) + 1;
  if (p.tryCount === 2) {
    /* 两次都连不上，下一轮改用带 TURN 的配置（免费中转很慢，只在兜底时才用） */
    p.needTurn = true;
    hint("直连没通，改用中转服务器再试…");
  }
  const base = Math.min(900 * Math.pow(1.6, Math.min(p.tryCount - 1, 6)), 12000);
  const wait = base + Math.random() * 800;
  p.retryWait = Math.round(wait);
  setConn("直连没通，正在第 " + p.tryCount + " 次重试（" + Math.round(wait / 1000) + " 秒后）…", "warn blink");
  setPill("重试第 " + p.tryCount + " 次", "warn blink");
  if (p.tryCount >= 5) show(UI.tipFallback, true);

  closePeerConn(p, true);
  clearTimeout(p.retryTimer);
  p.retryTimer = setTimeout(() => {
    p.closing = false;
    if (!APP.room || p.paired || p.pc || !APP.peers[p.id]) return;
    mqKick();
    if (APP.me > p.id) createPeer(p, true);
    else publish(helloMsg({ to: p.id }));
  }, wait);
}

function bindCtlChannel(p, dc) {
  p.ctl = dc;
  dc.onmessage = (ev) => {
    p.lastPong = Date.now();
    if (typeof ev.data === "string" && ev.data.indexOf("hb") >= 0) {
      try { dc.send(JSON.stringify({ t: "pong" })); } catch (e) {}
    }
  };
  dc.onopen = () => {
    if (p.ctl !== dc) return;
    p.paired = true;
    p.closing = false;
    p.tryCount = 0;
    clearTimeout(p.offerTimer);
    sigStopAll(p);
    startCtlHeartbeat(p);
    refreshPaired();
    setConn("已直连成功（不经过服务器）", "ok");
    setPill("已连接 · " + memberCount() + " 人", "ok");
    UI.txtListText.textContent = "已连接，可以添加歌曲了";
    show(UI.tipFallback, false);
    show(UI.rowRetryConn, false);
    enterMain();
    publishMode();
    /* 连上的这一刻把「一起听歌单」和资料重报一遍：中间断线时别人加的歌也能补上 */
    publishProfile(true);
    publish(helloMsg());
    syncQueueToPeer();
    sendLrcToPeer(p);
    /* 新进来的人要马上知道当前放到哪首歌，好把这首歌下下来对齐；
       断线重连回来时带上 rc 标记：对方只补进度，不会把同一首歌从头加载 */
    const wasRe = !!p.needNotice;
    sendStateNow(p, wasRe);
    ensureBuffer();
    renderWho();
    /* 断线重连回来了：明确告诉用户已经续上，不用手动重进房间 */
    peerRecoveredNotice(p);
  };
  dc.onclose = () => {
    if (p.ctl !== dc) return;    // 主动关闭，不当作掉线
    p.ctl = null;
    p.paired = false;
    stopCtlHeartbeat(p);
    refreshPaired();
    if (!APP.room || p.closing) return;
    reconnectPeer(p);
  };
}

/* 把「我现在放到哪、是否在播」单独发给某个人 */
function sendStateNow(p, reconn) {
  if (!audio.src) return;
  /* 重连瞬间可能还在缓冲，别把 paused 当成暂停发给对方 */
  const loadingIntent = APP.wantPlaying !== false && !audio.ended && !audio.error && audio.readyState < 3;
  const msg = {
    k: "state", from: APP.me, ver: APP.stateVer, by: APP.lastBy || APP.me,
    to: (p && p.id) || undefined,
    trk: APP.curId, pos: audio.currentTime, playing: !audio.paused || loadingIntent, ts: Date.now(),
    spd: APP.speed,
  };
  /* rc = 断线重连后的补发：对方收到后只补进度，不会把同一首歌重新加载 */
  if (reconn) msg.rc = 1;
  publish(msg);
}

/* 断线自动重连：只重建这一个人，不影响房间里其他成员 */
function peerRecoveredNotice(p) {
  if (!p || !p.needNotice) return false;
  p.needNotice = false;
  toast("连接已恢复，已自动续上播放", 2400);
  DIAG.push("直连", "与 " + String(p.id || "").slice(-4) + " 重连成功");
  return true;
}
function reconnectPeer(p) {
  if (!APP.room || !p) return;
  if (p.reconnecting) return;
  p.reconnecting = true;
  /* 之前是连上的 → 这次属于「断了又连回来」，恢复时给个提示 */
  if (p.paired) p.needNotice = true;
  p.paired = false;
  p.tryCount = 0;
  refreshPaired();
  setConn("连接断了，正在自动重连…", "warn blink");
  setPill("重连中…", "warn blink");

  closePeerConn(p, true);
  publish(helloMsg({ to: p.id }));

  // 谁 id 大谁主动重新发 offer，另一方等 offer
  if (APP.me > p.id) {
    setTimeout(() => {
      p.reconnecting = false;
      p.closing = false;
      if (APP.room && !p.paired && !p.pc && APP.peers[p.id]) createPeer(p, true);
    }, 300);
  } else {
    setTimeout(() => { p.reconnecting = false; }, 1500);
  }
}

/* 网络切换 / 回到前台时立刻检查一次 */
function netWake() {
  /* 网络刚恢复：清空弱网样本，重新评估 */
  NETQ.samples = [];
  NETQ.good = 0;
  netqEval();
  if (!APP.room) return;
  const now = Date.now();
  if (now - APP.lastWakeTs < 1200) return;
  APP.lastWakeTs = now;
  mqRevive();
  peerList().forEach((p) => {
    p.lastPong = now;                        // 先给一次机会，别刚回前台就误判
    /* 立刻敲门：不等 3 秒一轮的心跳，直接让对方回一个 pong；真断了 2 秒后就重连 */
    try {
      if (p.ctl && p.ctl.readyState === "open") {
        p.hbSeq = (p.hbSeq || 0) + 1;
        p.ctl.send(JSON.stringify({ t: "hb", s: p.hbSeq }));
      }
    } catch (e) {}
    if (p.paired) {
      if (p.pc && p.pc.connectionState !== "connected") {
        if (!tryRestartIce(p)) reconnectPeer(p);
      }
      return;
    }
    if (p.pc && p.pc.connectionState !== "failed" && p.pc.connectionState !== "closed") {
      return;                                // 正在建连，别打断
    }
    p.tryCount = 0;
    clearTimeout(p.retryTimer);
    p.retryTimer = null;
    if (APP.me > p.id) createPeer(p, true);
    else publish(helloMsg({ to: p.id }));
  });
}

/* 手动重连：卡住的时候点一下 */
function forceReconnect() {
  if (!APP.room) { toast("先创建房间，或输入房间号加入"); return; }
  APP.lastWakeTs = Date.now();
  mqRevive();
  setConn("正在重新连接…", "warn blink");
  setPill("重连中…", "warn blink");
  show(UI.rowRetryConn, true);
  peerList().forEach((p) => {
    p.reconnecting = false;
    p.tryCount = 0;
    reconnectPeer(p);
  });
  publish(helloMsg());
}

/* 重连/配对成功时，把当前一起听歌单整包重报一次（对方已有的会自动跳过） */
function queueSnap(t) {
  return {
    id: t.id, name: t.name, size: t.size, dur: t.dur, type: t.type,
    owner: t.owner || (t.mine ? APP.me : ""),
    req: t.req || "",
    reqId: t.reqId || "",
  };
}
function syncQueueToPeer() {
  if (!APP.mqs.length || !APP.tracks.length) return;
  publish({
    k: "pl_sync", from: APP.me, ver: APP.plVer, by: APP.plBy || APP.me,
    items: APP.tracks.map(queueSnap),
  });
}

/* ===== 传歌顺序：跟着播放顺序走（1.47.0） =====
   以前传歌是「谁先入队谁先传」：加歌单那一刻按列表原顺序把自己所有歌全推过去。
   随机播放时用户第一首听到的可能是列表第 87 首，它排在几十首后面；轮到他听的时候
   这首还在排队，前面几十首全是他这一轮根本不会听的 —— 随机开了等于没开。
   现在统一按 playPlan（实际会播的顺序）排：
     · 当前歌还没到本机 → 最急，排第 0 位
     · 之后是「下一首、下下首…」，顺序/随机/列表循环都和真切歌一致
     · 不在播放计划里的（用户加进来但这一轮听不到的）按原相对顺序排在最后，仍会传
   模式、当前歌、队列一变就重排；正在传的那首如果被挤出前两位，会在块边界主动让路
   ——接收端有断点续传（partials 留 10 分钟），下次从断点接，不白传。 */
const SEND_KEEP_LIVE = 2;

function sendRankMap() {
  const rank = new Map();
  const cur = findTrack(APP.curId);
  if (cur && !cur.url) rank.set(cur.id, 0);        // 当前这首还没到，最急
  playPlan(0).forEach((t, i) => { if (!rank.has(t.id)) rank.set(t.id, i + 1); });
  return rank;
}

/* 按当前播放顺序重排待传队列；返回是否真的换了序（0/1） */
function resortSendQueue() {
  const q = APP.sendQueue;
  if (!q) return 0;
  const rank = sendRankMap();
  const BIG = 1e9;
  let moved = 0;
  if (q.length > 1) {
    const arr = q.map((j, i) => ({ j: j, i: i, r: rank.has(j.t.id) ? rank.get(j.t.id) : BIG }));
    arr.sort((a, b) => (a.r - b.r) || (a.i - b.i));
    for (let i = 0; i < arr.length; i++) if (q[i] !== arr[i].j) { moved = 1; break; }
    if (moved) {
      for (let i = 0; i < arr.length; i++) q[i] = arr[i].j;
    }
  }
  /* 正在传的那首被挤出前两位：让它到块边界停下，把通道让给真正要听的那首。
     一首只让一次路——队列里剩下的歌都不在播放计划里时（比如顺序播放到最后一首、
     后面全是不听的），不能让它在「开始传 → 又被让路」之间来回打转。 */
  const live = APP.curSend && APP.curSend.t;
  if (live && !APP.sendPaused && !live._yielded) {
    const r = rank.has(live.id) ? rank.get(live.id) : BIG;
    if (r > SEND_KEEP_LIVE) { APP.sendDrop = live.id; live._yielded = 1; }
  }
  if (moved) { try { renderXferBar(); } catch (e) {} }
  return moved;
}

/* 传歌排队：一次只传一首，不并发，保证速度；别人没连上就先跳过，等重连再补 */
function queueTrackSend(t, pid) {
  if (!t || !pid) return;
  if (!t.blob && !t.ref) return;
  const p = APP.peers[pid];
  if (!p) return;
  if (wifiBlocked()) {
    wifiSkipHint("已开启「只在 Wi-Fi 下传歌」，移动网络下先不传「" + t.name + "」");
    return;
  }
  if (!t.sentTo) t.sentTo = {};
  if (t.sentTo[pid]) return;
  if (APP.sendQueue.some((j) => j.t === t && j.pid === pid)) return;
  APP.sendQueue.push({ t: t, pid: pid });
  t.fail = false;
  /* 加歌单时会连续入队几百首：合并成一次重排再开始传。
     每次入队都洗一遍全表（几百首 × 洗牌 O(n log n)）会明显卡，
     而且第一首往往还没等后面的歌进来就开传了 —— 那正是「传的还是原顺序」的来源。 */
  if (!APP._sendResortT) {
    APP._sendResortT = setTimeout(() => {
      APP._sendResortT = 0;
      try { resortSendQueue(); } catch (e) {}
      pumpSendQueue();
      renderXferBar();
    }, 30);
  }
}

function pumpSendQueue() {
  if (APP.sending || APP.sendPaused) return;
  resortSendQueue();                 // 每次取任务前再对一遍顺序，防止漏排
  while (APP.sendQueue.length) {
    const job = APP.sendQueue[0];
    const p = APP.peers[job.pid];
    if (!p) { APP.sendQueue.shift(); continue; }
    if (!job.t.blob && !job.t.ref) { APP.sendQueue.shift(); continue; }
    if (!p.pc || p.pc.connectionState !== "connected") {
      /* 直连没通（异地 / 对称 NAT / 一方在流量）：任务绝不能丢。
         以前这里直接 shift，任务静默消失，对方只能反复"缺歌"，异地等于永远传不过去。
         现在等 8 秒，还没打通就自动改走服务器中转（分片上传 + songUrl 广播）。 */
      if (!job.waitAt) job.waitAt = Date.now();
      if (Date.now() - job.waitAt >= 8000) {
        APP.sendQueue.shift();
        const t0 = job.t;
        if (t0 && !t0.relayUrl) {
          if (window.DIAG) DIAG.push("中转", "「" + t0.name + "」直连 8 秒没通，改走服务器");
          relayUpload(t0, "nop2p");
        }
        continue;
      }
      if (!APP._pumpT) {
        APP._pumpT = setTimeout(() => { APP._pumpT = 0; pumpSendQueue(); }, 1500);
      }
      return;
    }
    /* 引用模式：传歌前现场把音频读出来，读完再发 */
    if (!job.t.blob) {
      APP.sending = true;
      ensureUrl(job.t).then((u) => {
        APP.sending = false;
        if (!u) APP.sendQueue.shift();
        pumpSendQueue();
      });
      return;
    }
    APP.sendQueue.shift();
    job.t.fail = false;
    APP.sending = true;
    APP.curSend = { t: job.t, pid: p.id };
    renderXferBar();
    sendTrackToPeer(job.t, p);
    return;
  }
}

function onTrackSent() {
  APP.sending = false;
  APP.curSend = null;
  renderXferBar();
  // 让接收端把缓冲和入库做完，再传下一首
  setTimeout(() => { if (!APP.sending) pumpSendQueue(); }, 700);
}

/* 等 DataChannel 缓冲降到 low 以下再继续发：事件驱动，比每 12ms 轮询更省 CPU、也更顺 */
function waitDcDrain(dc, low) {
  return new Promise((res) => {
    let done = false;
    const fin = () => {
      if (done) return;
      done = true;
      try { dc.removeEventListener("bufferedamountlow", fin); } catch (e) {}
      res();
    };
    try {
      dc.bufferedAmountLowThreshold = low;
      dc.addEventListener("bufferedamountlow", fin);
    } catch (e) { fin(); return; }
    setTimeout(fin, 2500);                    // 连接异常时别把发送循环卡死
  });
}

/* ===== 音频兜底中转（走班级网站这台服务器） =====
   直连打不通的原因很杂：校园网 AP 隔离、一方在流量、免费 TURN 排队超时。
   这时发送方把歌传到班级网站，接收方直接从服务器流式播放——同一个局域网，稳且快。 */
const RELAY = { up: {}, bad: 0, tried: {}, chain: Promise.resolve(), pending: 0, baseDead: 0 };
const RELAY_CHUNK = 1 * 1024 * 1024;      // 1MB 一片：serveo 那条 SSH 反向隧道对 4MB 单片必回 502（实测三次全挂、服务器一片没落），1MB 才稳
const RELAY_MAX = 250 * 1024 * 1024;      // 和服务器落盘上限对齐，超了不上传直接提示
/* 传歌实测账本：诊断里那格「传歌速度」就靠它，比以前只能凭感觉说「慢」强 */
const XFER = { n: 0, ok: 0, fail: 0, mbps: 0, ms: 0, size: 0, via: "" };
function duetSrvBase() {
  try {
    const list = [APP.updLocal, APP.updBase];
    if (typeof UPD_LOCAL_GUESS !== "undefined") list.push.apply(list, UPD_LOCAL_GUESS);
    for (const v of list) {
      const b = typeof normUpdBase === "function" ? normUpdBase(v) : "";
      if (b) return b;
    }
  } catch (e) {}
  return "";
}
/* 中转地址：优先用「当前信令地址」的 http 源。
   以前取的是 updLocal（只有手动填过本机地址才有，且往往是 192.168.x.x），
   现在异地走隧道时信令就是 https://xxx.trycloudflare.com —— 用它，对方才够得着。
   如果信令是公共站（broker.emqx.io 之类），后面第一次上传会 404，靠 RELAY.baseDead 停手。 */
/* 页面本身是 https 时，浏览器不允许再发 http 请求（混合内容）。
   App 里页面跑在 https://localhost 且开了 allowMixedContent，所以只有 App 能用
   IPv6 明文直连；网页版继续走隧道，行为不变。 */
function canPlainHttp() {
  try {
    if (location.protocol === "capacitor:" || location.protocol === "file:") return true;
    if (location.hostname === "localhost" || location.hostname === "127.0.0.1") return true;
  } catch (e) {}
  return false;
}
/* 地址簿里的 IPv6 直连地址（sslip.io）。它不是「某台服务器」，而是对方自己的电脑 ——
   手机 4G 到校园网走 IPv6/TCP 是端到端直通的，速度就是那条 40Mbps 上行。 */
function isDirectBase(b) {
  return /\.sslip\.io(:\d+)?$/i.test(String(b || ""));
}
/* 打通过一次就先信它；打不通就关 10 分钟，别让每首歌都先白等一轮超时。 */
let _directDeadUntil = 0;

function relayBase(noDirect) {
  const cands = [];
  try {
    if (!noDirect && canPlainHttp() && Date.now() > _directDeadUntil && typeof hubDirect === "function") {
      const d = hubDirect();
      if (d) cands.push(d);
    }
  } catch (e) {}
  try { if (typeof hubUrl === "function") cands.push(hubUrl()); } catch (e) {}
  try { if (typeof lanHubUrl === "function") cands.push(lanHubUrl()); } catch (e) {}
  try { cands.push(duetSrvBase()); } catch (e) {}
  for (let i = 0; i < cands.length; i++) {
    let s = String(cands[i] || "").trim();
    if (!s) continue;
    s = s.replace(/^ws(s?):\/\//i, "http$1://").replace(/\/mqtt\/?$/i, "");
    try {
      const u = new URL(s);
      if (!u.hostname) continue;
      /* 公共 broker 上没有我们的站，别拿它当中转（省一次必然失败的请求） */
      if (/emqx|mosquitto|hivemq|shiftr|cloudamqp|bevywise/i.test(u.hostname)) continue;
      return u.origin;
    } catch (e) {}
  }
  return "";
}
/* 引用模式的歌没有 blob，得现场从手机读一次 */
async function trackBlobOf(t) {
  if (!t) return null;
  if (t.blob) return t.blob;
  if (t.ref && FREF) {
    try {
      const b = await refRead(t.ref.uri, t.size || 0);
      if (b && b.size > 1024) { t.blob = b; if (!t.size) t.size = b.size; return b; }
    } catch (e) {}
  }
  return null;
}
/* 分片上传：4MB 一片、3 片并发。
   为什么分片：Cloudflare 免费套餐对单个请求体卡 100MB，一首无损就顶到线；
   而且异地弱网下整首 POST 一断就得从头来，分片只补丢的那片。
   为什么能并发：服务端 1.56 起每片独立落盘（.part/<id>/<idx>.bin），不依赖顺序；
   串行时单连接吞吐吃不满上行带宽，40MB 的无损要多等一倍。
   断点续传：开传前先问一次「哪些片已经在了」，App 被杀 / 切歌后重启能接着传。 */
const RELAY_PAR = 6;   /* 1MB 片配 6 并发：serveo 单连接约 0.13MB/s（RTT 高、窗口小），
                          靠并发才能把上行吃满；实测 6×1MB 六片全 200、聚合 0.8MB/s，
                          而 3×4MB 是直接 502、一片都落不了盘。 */

/* 同一首歌要生成同一个 id，否则每次重传都是新目录，续传就白做了。
   用「歌名 + 字节数」做个 djb2，服务器只允许 [a-z0-9]，所以前缀加 t。 */
function relayChunkId(t, blob) {
  const s = String((t && t.name) || "") + "|" + String((blob && blob.size) || 0);
  let h = 5381;
  for (let i = 0; i < s.length; i++) h = (((h * 33) ^ s.charCodeAt(i)) >>> 0);
  return ("t" + h.toString(36) + String((blob && blob.size) || 0)).slice(0, 36);
}

/* 问服务器「这首已经收到哪几片了」。已合并完会回 done + url，连重传都省了。
   必须带时间戳：PWA 的 Service Worker 会缓存同 URL 的 GET，第二次问会拿到
   第一次的旧答案（结果是「明明传完了还说没有」，白传一遍）。 */
async function relayQuery(base, id, total) {
  const q = "?id=" + encodeURIComponent(String(id)) + "&total=" + String(total) + "&_=" + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  const h = {};
  if (typeof DUET_TOKEN === "string" && DUET_TOKEN) h["X-Duet-Token"] = DUET_TOKEN;
  /* 查询也不能无限等：直连地址失效时，fetch 默认会吊到十几秒，每首歌都白等一轮 */
  const ac = new AbortController();
  const tm = setTimeout(() => { try { ac.abort(); } catch (e) {} }, 8000);
  let r;
  try {
    r = await fetch(base + "/api/duet/audio/chunk" + q, { headers: h, cache: "no-store", signal: ac.signal });
  } finally { clearTimeout(tm); }
  if (!r.ok) throw new Error("查询已传分片失败 " + r.status);
  return await r.json();
}

async function relayPostChunk(base, blob, name, onPct, idWant) {
  const total = Math.max(1, Math.ceil(blob.size / RELAY_CHUNK));
  const id = idWant || (Date.now().toString(36) + Math.random().toString(36).slice(2, 8));
  const hdr = () => {
    const h = {
      "Content-Type": "application/octet-stream",
      "X-Chunk-Id": id,
      "X-Chunk-Total": String(total),
      "X-Chunk-Size": String(RELAY_CHUNK),
      "X-File-Name": encodeURIComponent(name || "audio"),
    };
    if (typeof DUET_TOKEN === "string" && DUET_TOKEN) h["X-Duet-Token"] = DUET_TOKEN;
    return h;
  };
  const sendOne = (i) => new Promise((res, rej) => {
    const xhr = new XMLHttpRequest();
    xhr.open("POST", base + "/api/duet/audio/chunk");
    const h = hdr();
    Object.keys(h).forEach((k) => { try { xhr.setRequestHeader(k, h[k]); } catch (e) {} });
    try { xhr.setRequestHeader("X-Chunk-Idx", String(i)); } catch (e) {}
    /* 单片 1MB，90 秒还传不完说明这条链路已经废了，交给重试判定。
       走 IPv6 直连时收紧到 15 秒：1MB / 15s = 0.067MB/s，比实测慢 70 倍还不通就是死了，
       早点降级回隧道总比让用户盯着进度条空等两分钟好。 */
    xhr.timeout = isDirectBase(base) ? 15000 : 90000;
    xhr.onload = () => {
      let d = null;
      try { d = JSON.parse(xhr.responseText); } catch (e) {}
      /* 老服务端（1.55 及以前）会回 409 让从第 N 片重来；新服务端不会 */
      if (xhr.status === 409 && d && typeof d.resume === "number") return res({ rewind: d.resume });
      if (d && d.ok) return res(d);
      rej(new Error((d && d.message) || ("服务器返回 " + xhr.status)));
    };
    xhr.onerror = () => rej(new Error("连不上中转服务器"));
    xhr.ontimeout = () => rej(new Error("分片上传超时"));
    try { xhr.send(blob.slice(i * RELAY_CHUNK, Math.min(blob.size, (i + 1) * RELAY_CHUNK))); } catch (e) { rej(e); }
  });

  /* 续传：先看服务器手上有什么 */
  const doneSet = new Set();
  try {
    const before = await relayQuery(base, id, total);
    if (before && before.done && before.url) {
      if (onPct) onPct(100);
      try { if (window.DIAG) DIAG.push("中转", "「" + name + "」服务器上已有完整文件，跳过上传"); } catch (e) {}
      return { url: before.url, size: before.size || blob.size, resumed: true };
    }
    if (before && Array.isArray(before.have)) before.have.forEach((k) => doneSet.add(k));
  } catch (e) { /* 查询失败就当没有，老老实实从头传 */ }

  if (onPct) onPct(Math.round(doneSet.size * 100 / total));
  if (doneSet.size) {
    try { if (window.DIAG) DIAG.push("中转", "「" + name + "」续传，服务器已有 " + doneSet.size + "/" + total + " 片"); } catch (e) {}
  }

  const queue = [];
  for (let i = 0; i < total; i++) if (!doneSet.has(i)) queue.push(i);
  if (!queue.length) throw new Error("没有要传的分片");

  let cursor = 0;
  let fatal = null;
  let urlRes = null;

  const worker = async () => {
    for (;;) {
      if (fatal) return;
      if (cursor >= queue.length) return;
      const i = queue[cursor++];
      let tries = 0;
      let got = null;
      for (;;) {
        try { got = await sendOne(i); break; }
        catch (e) {
          if (++tries >= 3) { fatal = fatal || e; return; }
          await new Promise((r) => setTimeout(r, 700 * tries));
        }
      }
      if (got && typeof got.rewind === "number") {
        /* 老服务端要求按序：把指定的那片塞回队尾，进度不推进 */
        queue.push(got.rewind);
        continue;
      }
      if (got && got.url) urlRes = got;
      doneSet.add(i);
      /* 留 1% 给收尾合并：所有片传完服务器还要拼文件，别提前显示 100% */
      if (onPct) onPct(Math.min(99, Math.round(doneSet.size * 100 / total)));
    }
  };

  const par = Math.max(1, Math.min(RELAY_PAR, queue.length));
  await Promise.all(Array.from({ length: par }, worker));
  if (fatal) throw fatal;

  if (urlRes) { if (onPct) onPct(100); return urlRes; }

  /* 并发下最后一个片可能会拿到 finalizing（别人正在合），问一次结果 */
  for (let k = 0; k < 6; k++) {
    await new Promise((r) => setTimeout(r, 400 + k * 300));
    try {
      const q = await relayQuery(base, id, total);
      if (q && q.done && q.url) { if (onPct) onPct(100); return { url: q.url, size: q.size || blob.size }; }
    } catch (e) {}
  }
  throw new Error("分片没有收尾");
}
/* 把一首歌传到服务器并告诉房间里的人：失败不抛错，只当没这条兜底。
   v1.55.0：异地（公网/隧道）也走这条路 —— 两台手机直连打不通时它是唯一稳的兜底。
   以前这里判断「公网就跳过」，结果异地一断直连就彻底没声音，等于把兜底关掉了。 */
async function relayUpload(t, why) {
  if (!t || !t.id) return "";
  if (t.relayUrl) return t.relayUrl;
  if (RELAY.up[t.id]) return "";
  if (typeof wifiBlocked === "function" && wifiBlocked()) return "";   // 「只在 Wi-Fi 下传歌」也管着中转
  /* 同一首最多试两回：再多就是在拿对方流量和你的出口带宽做无用功 */
  RELAY.tried[t.id] = (RELAY.tried[t.id] || 0) + 1;
  if (RELAY.tried[t.id] > 2) return "";
  let base = relayBase();
  if (!base) return "";
  if (RELAY.baseDead && Date.now() - RELAY.baseDead < 120000) return "";

  RELAY.up[t.id] = true;
  RELAY.pending++;
  const prevState = t.state;
  t.state = "relay";
  t.pct = 0;
  renderPlaylist();
  try {
    /* 一次只传一首：整首之间串行，避免几首歌互相抢出口带宽。
       一首之内是 3 片并发（见 relayPostChunk），单连接吃不满上行带宽。 */
    await RELAY.chain;
    const blob = await trackBlobOf(t);
    if (!blob) throw new Error("本机没有这首歌的音频");
    if (blob.size > RELAY_MAX) {
      hint("「" + t.name + "」有 " + Math.round(blob.size / 1048576) + "MB，超过中转上限，请连同一个 Wi-Fi", 5200);
      throw new Error("文件超过中转上限");
    }
    const onPct = (pct) => {
      /* 上传进度一秒能来十几条，整表重绘会把界面拖住；只改这一行 */
      t.pct = pct;
      paintTrackPct(t);
    };
    const cid = relayChunkId(t, blob);
    const task = relayPostChunk(base, blob, t.name, onPct, cid);
    RELAY.chain = task.catch(() => {});
    let d;
    try {
      d = await task;
    } catch (e1) {
      /* 用的是 IPv6 直连却失败了（学校换了前缀 / 手机切了网络）：
         立刻降级到隧道重传一次，别让用户干等。分片 id 不变，已落盘的片能续传。 */
      if (!isDirectBase(base)) throw e1;
      _directDeadUntil = Date.now() + 10 * 60000;
      try { if (window.DIAG) DIAG.push("中转", "IPv6 直连上传失败，10 分钟内改走隧道：" + ((e1 && e1.message) || e1)); } catch (e2) {}
      const alt = relayBase(true);
      if (!alt || alt === base) throw e1;
      base = alt;
      if (window.DIAG) DIAG.push("中转", "改用隧道重传：" + String(base).replace(/^https?:\/\//, ""));
      d = await relayPostChunk(base, blob, t.name, onPct, cid);
    }
    t.relayUrl = /^https?:/i.test(d.url) ? d.url : base + d.url;
    t.size = Number(d.size) || t.size || blob.size;
    t.state = "local";
    t.pct = 0;
    t.fail = false;
    t.retry = 0;
    publish({ k: "songUrl", from: APP.me, id: t.id, url: t.relayUrl, size: t.size, name: t.name });
    if (window.DIAG) DIAG.push("中转", "「" + t.name + "」已上传，对方可直接取（" + Math.round(t.size / 1048576) + "MB）");
    hint("直连不通，「" + t.name + "」已走服务器中转", 3000);
    return t.relayUrl;
  } catch (e) {
    t.state = prevState === "relay" ? "local" : prevState;
    t.pct = 0;
    RELAY.bad++;
    const msg = String((e && e.message) || e);
    /* 404 / 连不上：说明当前信令站根本没有这台机器（公共 broker），两分钟内别再试 */
    if (/404|连不上|Failed|NetworkError|Load failed/i.test(msg)) RELAY.baseDead = Date.now();
    if (window.DIAG) DIAG.push("中转", "上传失败：" + msg);
    return "";
  } finally {
    RELAY.pending--;
    delete RELAY.up[t.id];
    renderPlaylist();
  }
}

function sendTrackToPeer(t, p) {
  if (!p || !p.pc || p.pc.connectionState !== "connected") {
    APP.sending = false;
    if (p && APP.peers[p.id]) APP.sendQueue.unshift({ t: t, pid: p.id });
    return;
  }

  let dc;
  try {
    dc = p.pc.createDataChannel("file:" + t.id, { ordered: true });
  } catch (e) {
    APP.sending = false;
    pumpSendQueue();
    return;
  }
  t.sending = true;
  t.state = "sending";
  t.pct = 0;
  renderPlaylist();

  const total = t.blob.size;
  let sent = 0;
  let finished = false;
  const t0 = Date.now();

  const finish = (ok, why) => {
    if (finished) return;
    finished = true;
    t.sending = false;
    if (ok || sent >= total) {
      const ms = Math.max(1, Date.now() - t0);
      XFER.n++; XFER.ok++;
      XFER.ms = ms;
      XFER.size = total;
      XFER.mbps = (total / 1048576) * 1000 / ms;
      XFER.via = (typeof REF_FAST === "object" && REF_FAST && REF_FAST.via) || "";
      t.state = "local";
      t.pct = 0;
      t.retry = 0;
      t.fail = false;
      t._yielded = 0;                      // 传完了：下次重新开始算让路机会
      if (!t.sentTo) t.sentTo = {};
      t.sentTo[p.id] = true;
    } else if (why === "yield") {
      /* 主动让路：用户切了随机 / 这首已经不在前两位。
         不算失败、不计重试、不走中转——放回队列让 resort 按新顺序归位，
         接收端 partials 还在，下次从断点接着传，已经发出去的字节不白费。 */
      t.state = "waiting";
      t.pct = 0;
      if (sent > 0) t.resume = true;
      APP.sendQueue.push({ t: t, pid: p.id });
      resortSendQueue();
    } else {
      /* 传了一半断掉：只补这一首（最多 5 回），不重传整个歌单 */
      XFER.n++; XFER.fail++;
      t.state = "waiting";
      t.pct = 0;
      t.fail = true;
      t.retry = (t.retry || 0) + 1;
      const retry = t.retry;
      /* 同一首连着两次传一半就断，基本就是直连废了：改走服务器中转。
         中转也不通（服务器不在、或不在校园网）时，再退回 P2P 慢慢重试。 */
      if (retry >= 2) {
        relayUpload(t, "fail").then((u) => {
          if (u || retry > 5) return;
          setTimeout(() => {
            if (t.sending) return;
            if (!APP.peers[p.id] || !p.pc || p.pc.connectionState !== "connected") return;
            APP.sendQueue.unshift({ t: t, pid: p.id });
            pumpSendQueue();
          }, 2500);
        });
      } else if (retry <= 5) {
        setTimeout(() => {
          if (t.sending) return;
          if (!APP.peers[p.id] || !p.pc || p.pc.connectionState !== "connected") return;
          APP.sendQueue.unshift({ t: t, pid: p.id });
          pumpSendQueue();
        }, 1800);
      }
    }
    renderPlaylist();
    onTrackSent();
  };

  dc.binaryType = "arraybuffer";
  dc.onopen = async () => {
    /* 先问对方收到多少：断线重发时从断点接着传，不整首重来。
       对方 500ms 内没应答就从头传，并让它清掉旧分片，避免数据重复。 */
    let answered = false;
    sent = await new Promise((res) => {
      let done = false;
      const timer = setTimeout(() => { if (done) return; done = true; res(0); }, 500);
      dc.onmessage = (ev) => {
        if (typeof ev.data !== "string") return;
        try {
          const s = JSON.parse(ev.data);
          if (s && typeof s.want === "number") {
            answered = true;
            if (done) return;
            done = true;
            clearTimeout(timer);
            res(Math.max(0, Math.min(s.want, total)));
          }
        } catch (e) {}
      };
      try { dc.send(JSON.stringify({ ask: true })); } catch (e) {
        if (!done) { done = true; clearTimeout(timer); res(0); }
      }
    });
    if (!answered) { try { dc.send(JSON.stringify({ reset: true })); } catch (e) {} }
    if (sent > 0 && sent < total) {
      t.pct = Math.round((sent / total) * 100);
      renderPlaylist();
    }
    /* 分块：单条消息不能超过 SCTP 协商出来的上限（Chrome 一般 256KB），按本机实际值取，
       别写死——写死 240KB 在只给 64KB 的链路上会直接抛错，整首歌传不动。 */
    const MAXMSG = (p.pc && p.pc.sctp && p.pc.sctp.maxMessageSize) || 0;
    const CH = MAXMSG ? Math.min(240 * 1024, Math.max(16 * 1024, MAXMSG - 4096)) : 240 * 1024;
    /* 缓冲水位：以前高水位只有 1MB、回落到 256KB 才补发，发送循环大半时间在等
       bufferedamountlow，通道经常是「半空」的。抬到 3MB / 回落 1MB，管道一直是满的；
       代价只是 2MB 内存，换来的吞吐差一截（尤其 5MB 以上的无损）。 */
    const HI = 3 * 1024 * 1024, LO = 1024 * 1024;
    let lastPct = -1, lastDraw = 0;
    let spAt = Date.now(), spSent = sent;
    /* 停顿保护：对方卡死、或通道「看着开着其实不通」时 bufferedAmount 永远降不下来，
       20 秒一个字节都没推进就判这次失败，交给失败分支去重试。 */
    const STALL_MS = 20000;
    let stallAt = Date.now();
    /* 预取流水线：读盘和发送并行。
       以前是「读 240KB（await）→ send → 再读」，磁盘 I/O 和网络严格串行，
       一次读取几百微秒到几毫秒，一首 10MB 的歌光等读盘就白扔一两成时间。
       现在先排好后面 3 块，发完一块立刻补一块，读下一块的时间被发送吞掉。 */
    const AHEAD = 3;
    let readNext = sent;
    const reads = [];
    const startRead = () => {
      if (readNext >= total) return;
      const from = readNext, to = Math.min(total, from + CH);
      readNext = to;
      reads.push(t.blob.slice(from, to).arrayBuffer().then((buf) => ({ from: from, buf: buf })));
    };
    try {
      while (reads.length < AHEAD) startRead();
      while (sent < total) {
        /* 手动暂停：停在这里等，通道保持开着，继续时从已发位置接上。
           暂停的这段时间不算停滞（不然暂停久一点回来就被判失败）。 */
        let pausedAt = 0;
        while (APP.sendPaused) {
          if (dc.readyState !== "open") { finish(false); return; }
          if (!pausedAt) pausedAt = Date.now();
          await sleep(300);
        }
        if (pausedAt) { stallAt += Date.now() - pausedAt; pausedAt = 0; }
        /* 让路：播放顺序变了，这首不再靠前（resortSendQueue 打的标记）。
           只在块边界停，已经发出去的按断点续传接着用。 */
        if (APP.sendDrop === t.id) { APP.sendDrop = ""; finish(false, "yield"); return; }
        if (Date.now() - stallAt > STALL_MS) { finish(false); return; }
        if (dc.readyState !== "open") { finish(false); return; }
        if (dc.bufferedAmount > HI) {
          await waitDcDrain(dc, LO);
          continue;
        }
        const cur = await reads.shift();
        if (!cur) break;
        startRead();                        // 先补一块，读盘立刻在后台跑起来，与这次 send 重叠
        if (dc.readyState !== "open") { finish(false); return; }
        dc.send(cur.buf);
        sent = cur.from + cur.buf.byteLength;
        stallAt = Date.now();
        const pct = Math.round((sent / total) * 100);
        const now = Date.now();
        if (pct !== lastPct && now - lastDraw > 250) {
          t.pct = pct;
          lastPct = pct;
          lastDraw = now;
          paintTrackPct(t);
          const st = now - spAt;
          if (st > 200) {
            const inst = (sent - spSent) * 1000 / st;
            APP.xferSpeed = APP.xferSpeed ? APP.xferSpeed * 0.7 + inst * 0.3 : inst;
            spAt = now;
            spSent = sent;
          }
        }
        /* 记录整体传输进度（给进度条与剩余时间估算用） */
        APP.xfer = { sent: sent, total: total };
      }
      // 关键：等缓冲真正清空，再发“结束标记”，否则 close() 会丢掉尾部字节
      let guard = 0;
      while (dc.readyState === "open" && dc.bufferedAmount > 0 && guard++ < 400) {
        await sleep(20);
      }
      if (dc.readyState === "open") {
        dc.send(JSON.stringify({ done: true, size: sent }));
      }
      finish(true);
    } catch (e) {
      finish(false);
    }
    setTimeout(() => { try { dc.close(); } catch (e) {} }, 800);
  };
  dc.onerror = () => finish(false);
  dc.onclose = () => finish(false);
}

function receiveTrackChannel(dc, trackId, p) {
  dc.binaryType = "arraybuffer";
  /* 断点续传：断了先把已收的分片留着，对方重发时从断点接着收，不整首重来。
     分片用 Blob 包起来（不复制底层数据到 JS 堆），大文件不会在堆上多占一份。 */
  const key = localId(trackId);
  prunePartials();
  const part = APP.partials[key] || (APP.partials[key] = { parts: [], received: 0, ts: Date.now() });
  if (!Array.isArray(part.parts)) part.parts = [];   // 兼容旧结构
  const chunks = part.parts;
  let received = part.received || 0;
  let finished = false;
  let lastPct = -1, lastDraw = 0;

  /* 同一首歌只允许一条通道在收：对方重传/重连时经常新旧两条通道同时到，
     两条都往同一份数据里写，字节数直接翻倍 —— 这首歌永远「差几个字节」，
     然后一直重发、越收越卡，界面卡成幻灯片。有活着的通道就关掉新来的。 */
  APP.recvOwner = APP.recvOwner || {};
  const prevDc = APP.recvOwner[key];
  if (prevDc && prevDc !== dc) {
    const live = prevDc.readyState === "open" && part.ts && Date.now() - part.ts < 5000;
    if (live) {
      try { dc.close(); } catch (e) {}
      return;
    }
    try { prevDc.close(); } catch (e) {}
  }
  APP.recvOwner[key] = dc;
  const releaseOwner = () => { if (APP.recvOwner[key] === dc) delete APP.recvOwner[key]; };

  const mark = () => {
    const t = findTrack(localId(trackId));
    if (!t) return null;
    const total = t.size || received;
    const pct = total ? Math.round((received / total) * 100) : 0;
    t.state = "recv";
    t.pct = pct;
    if (received > 0) t.resume = true;
    /* 每收一块就整表重绘会让界面发卡，这里只改这一行，并按时间节流 */
    const now = Date.now();
    if (pct === lastPct && now - lastDraw < 300) return t;
    lastPct = pct;
    lastDraw = now;
    paintTrackPct(t);
    return t;
  };
  mark();

  const finish = (declaredSize) => {
    if (finished || !received) return;
    finished = true;
    releaseOwner();

    // 歌单消息可能丢了，这里兜底：没有这首歌就补一条
    let t = findTrack(localId(trackId));
    if (!t) {
      t = {
        id: trackId, name: "传过来的歌曲", size: declaredSize || received, dur: 0,
        type: "", blob: null, url: null, mine: false, owner: (p && p.id) || "",
        state: "waiting", pct: 0, sending: false, synthetic: true,
      };
      APP.tracks.push(t);
    }

    const expect = declaredSize || t.size || 0;
    if (expect && received !== expect) {
      // 字节数对不上 → 文件是残的，别拿去播放
      t.state = "waiting";
      t.pct = 0;
      renderPlaylist();
      UI.txtListText.textContent = "「" + t.name + "」没传完整（" + received + "/" + expect + "），正在让对方重发…";
      clearNeedFor(t.id);
      requestTrackFile(t.id, t.owner || (p && p.id) || "");
      return;
    }

    // 本机已经有一份完整的同一首歌：绝不覆盖（避免把正在播放的地址作废）
    if (t.url && t.blob && expect && t.blob.size === expect) {
      delete APP.partials[key];
      t.state = "local";
      t.pct = 0;
      clearNeedFor(t.id);
      renderPlaylist();
      if (APP.pendPlayId === t.id) { APP.pendPlayId = ""; selectTrack(t.id, true, true); }
      ensureBuffer();
      return;
    }

    // 不带 MIME，让浏览器按文件内容自己嗅探（写死类型会导致 m4a/flac 解不了）
    const blob = new Blob(chunks);
    delete APP.partials[key];
    if (t.url && t.id !== APP.curId) URL.revokeObjectURL(t.url);
    t.blob = blob;
    t.size = blob.size;
    t.type = "";
    t.url = URL.createObjectURL(blob);
    t.state = "local";
    t.pct = 0;
    t.synthetic = false;
    t.resume = false;
    t.fail = false;
    // 对方先发过歌词的话，文件到了就能用
    if (!t.lrc && APP.lrcCache[trackId]) t.lrc = parseLrc(APP.lrcCache[trackId]);
    // 收到的歌也存进「我的列表」，下次不用再传
    if (!APP.lib.some((x) => x.id === t.id)) APP.lib.push(t);
    clearNeedFor(t.id);
    renderPlaylist();
    if (t.id === APP.curId) renderLyrics();

    /* 写库要读一遍整首歌：正在放歌时跟播放抢磁盘，低端机上音乐就一顿一顿。
       让记录排到后面一首一首写，先起播，再慢慢补。 */
    const playingNow = !audio.paused && audio.src;
    APP.saveLater = APP.saveLater || [];
    APP.saveLater.push(t);
    if (!APP.saveLaterTimer) {
      APP.saveLaterTimer = setTimeout(flushSaveLater, playingNow ? 2500 : 300);
    }

    const askDur = () => {
      loadDuration(t.url).then((d) => {
        if (d && Math.abs((t.dur || 0) - d) > 0.5) {
          t.dur = d;
          renderPlaylist();
        } else if (!d) {
          UI.txtListText.textContent = "「" + t.name + "」解析失败，格式可能不被支持";
        }
      });
    };
    /* 正在播别的歌：等 3 秒再探，别在起播/播放中间另开一路解码抢资源 */
    if (playingNow) setTimeout(askDur, 3000);
    else askDur();

    if (APP.pendingTarget) {
      const wantId = localId(APP.pendingTarget.trk);
      if (wantId === t.id) {
        const pend = APP.pendingTarget;
        APP.pendingTarget = null;
        applyPeerState(pend, true); // 强制应用：这条指令之前因为没文件被压后了
        ensureBuffer();
        return;
      }
    }

    // 用户提前点了这首歌：文件一到位就自动开播
    if (APP.pendPlayId === t.id) {
      APP.pendPlayId = "";
      selectTrack(t.id, true, true);
      ensureBuffer();
      return;
    }
    if (APP.curId === t.id && !audio.src) loadTrackAudio(t);
    /* 这首到齐了，接着备下一首。错开 1.2 秒：别让「刚收完一首」的写库/解码
       和「马上开始收下一首」撞在一起，手机上那一下最容易卡成幻灯片 */
    setTimeout(() => { try { ensureBuffer(); } catch (e) {} }, 1200);
  };

  dc.onmessage = (ev) => {
    if (typeof ev.data === "string") {
      try {
        const s = JSON.parse(ev.data);
        /* 对方问「你收到多少了」：报断点，它从这儿接着发 */
        if (s && s.ask) {
          try { dc.send(JSON.stringify({ want: received })); } catch (e) {}
          return;
        }
        /* 对方没等到断点、决定从头传：把已收的作废，避免数据重复 */
        if (s && s.reset) {
          received = 0;
          part.received = 0;
          mark();
          return;
        }
        if (s && s.done) finish(s.size);
      } catch (e) {}
      return;
    }
    const ab = ev.data;
    const n = ab && ab.byteLength;
    if (!n) return;
    /* 收到的比这首歌还大：说明对方又从头发了一遍（重传/两条通道交错），
       已收的这段就此作废、从头接，别让字节数涨过声明大小 ——
       不然这一版永远判「没传完整」，界面一直转圈、还越收越卡。 */
    const expectNow = Number((findTrack(key) || {}).size) || 0;
    if (expectNow && received + n > expectNow) {
      chunks.length = 0;
      received = 0;
      part.received = 0;
    }
    chunks.push(new Blob([ab]));
    received += n;
    part.received = received;
    part.ts = Date.now();
    if (!finished) mark();
  };

  dc.onclose = () => {
    releaseOwner();
    // 没收到结束标记就断了（对方提前关或断网）：至少把已收到的收尾
    if (!finished) finish(null);
  };
}

/* 传了一半又很久没动静的分片留着只会占内存：10 分钟没人续传就丢掉 */
function prunePartials() {
  const now = Date.now();
  Object.keys(APP.partials).forEach((k) => {
    const q = APP.partials[k];
    if (!q || now - (q.ts || 0) > 10 * 60 * 1000) delete APP.partials[k];
  });
  /* 通道已经关掉的不再占着「谁在收这首歌」的位，否则下一次传同一首会误判成重复 */
  Object.keys(APP.recvOwner || {}).forEach((k) => {
    const d = APP.recvOwner[k];
    if (!d || d.readyState === "closed" || d.readyState === "closing") delete APP.recvOwner[k];
  });
}

/* ===================== 歌单：添加 / 排序 ===================== */
function findInQueue(id) { return APP.tracks.find((t) => t.id === id); }
function findTrack(id) { return APP.tracks.find((t) => t.id === id) || APP.lib.find((t) => t.id === id); }
function localId(id) { return APP.alias[id] || id; }

/* 探时长：全程复用同一个 audio 元素，并且一次只探一首。
   以前每次 new Audio()，并发探几首时手机上会同时占着好几个解码器，
   正在播放的那首歌会被挤得一顿一顿（Android 上尤其明显）。 */
let _durAudio = null, _durChain = Promise.resolve();
function loadDuration(url) {
  const job = () => new Promise((res) => {
    let a;
    try { a = _durAudio || (_durAudio = new Audio()); } catch (e) { return res(0); }
    let done = false;
    let timer = 0;
    const finish = (v) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      a.onloadedmetadata = null;
      a.onerror = null;
      try { a.pause(); } catch (e) {}
      /* 一定要断开 src，否则元素会一直攥着这首歌的 blob 不放 */
      try { a.removeAttribute("src"); a.load(); } catch (e) {}
      res(v);
    };
    a.preload = "metadata";
    a.onloadedmetadata = () => finish(a.duration || 0);
    a.onerror = () => finish(0);
    try { a.src = url; } catch (e) { return finish(0); }
    timer = setTimeout(() => finish(a.duration || 0), 4000);
  });
  _durChain = _durChain.then(job, job);
  return _durChain;
}

/* ===== 安卓引用模式：只记手机里文件的位置，不再把音频复制一份进 App ===== */
const FREF = (window.Capacitor && window.Capacitor.Plugins && window.Capacitor.Plugins.FileRef) || null;
const MCTL = (window.Capacitor && window.Capacitor.Plugins && window.Capacitor.Plugins.MediaCtl) || null;
const MSCAN = (window.Capacitor && window.Capacitor.Plugins && window.Capacitor.Plugins.MediaScan) || null;
let _pickBusy = false;
let _scanDurTimer = 0;

/* 文件夹扫描先秒出列表，原生在后台逐个补时长，这里收到一个就更新一条 */
function onScanDur(d) {
  if (!d) return;
  if (d.done) { if (scanItems.length) renderScanList(); return; }
  const uri = d.uri, dur = Number(d.dur) || 0;
  if (!uri || !dur) return;
  let hit = false;
  scanItems.forEach((x) => {
    if (x.uri === uri && !x.dur) { x.dur = dur; hit = true; }
  });
  APP.lib.forEach((t) => {
    if (t.ref && t.ref.uri === uri && !t.dur) { t.dur = dur; saveTrack(t); hit = true; }
  });
  if (hit && !_scanDurTimer) {
    _scanDurTimer = setTimeout(() => {
      _scanDurTimer = 0;
      if (scanItems.length) renderScanList();
    }, 200);
  }
}
if (FREF && FREF.addListener) {
  try {
    const h = FREF.addListener("scanDur", onScanDur);
    if (h && h.catch) h.catch(() => {});
  } catch (e) {}
}

function b64ToBytes(s) {
  const bin = atob(s);
  const u = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) u[i] = bin.charCodeAt(i);
  return u;
}

/* ===== 取文件：优先让内核直接把文件流给 Blob，别再走 bridge 搬 base64 =====
   老路是原生按 256KB 切块、每块 Base64 编码后一条事件甩给 JS，JS 再 atob + 逐字节循环 + 拼 Blob。
   40MB 的 FLAC 要过 160 条事件、53MB base64 字符串、4200 万次循环 —— 一首歌光「准备」就几秒，
   而且这些活全砸在主线程上，正在播的歌跟着卡。
   现在先用 Capacitor 的本地服务地址 fetch：内核流式读文件直接产出 Blob，零 base64、零主线程拷贝。
   拿到的 Blob 会核对字节数，不对（比如拿到的是个 404 页）就静默退回老路，功能不会因此坏掉。 */
const REF_FAST = { n: 0, ok: 0, ms: 0, bytes: 0, via: "" };
function refFastUrls(uri) {
  const out = [];
  const C = window.Capacitor;
  if (C && typeof C.convertFileSrc === "function") {
    try { const u = C.convertFileSrc(uri); if (u) out.push(u); } catch (e) {}
  }
  /* content:// 走 Capacitor 自己的 content 通道；convertFileSrc 对 content:// 会拼错路径，
     所以这里按 authority + path 自己拼一份，两个都试，谁先给出正确字节数就用谁 */
  const m = /^content:\/\/([^/]+)(\/.*)$/.exec(String(uri || ""));
  if (m) out.push("http://localhost/_capacitor_content_/" + m[1] + m[2]);
  return out;
}
async function refReadFast(uri, expect) {
  const urls = refFastUrls(uri);
  if (!urls.length) return null;
  const t0 = Date.now();
  for (const u of urls) {
    let ctl = null;
    try { ctl = new AbortController(); } catch (e) {}
    const timer = ctl ? setTimeout(() => { try { ctl.abort(); } catch (e) {} }, 20000) : 0;
    try {
      const r = await fetch(u, { cache: "no-store", signal: ctl ? ctl.signal : undefined });
      if (r && r.ok) {
        const b = await r.blob();
        const okSize = b && b.size > 1024 && (!expect || Math.abs(b.size - expect) === 0);
        if (okSize) {
          REF_FAST.n++; REF_FAST.ok++;
          REF_FAST.ms = Date.now() - t0;
          REF_FAST.bytes = b.size;
          REF_FAST.via = "内核直读";
          return b;
        }
      }
    } catch (e) {
    } finally {
      if (timer) clearTimeout(timer);
    }
  }
  REF_FAST.n++;
  REF_FAST.via = "bridge 分块";
  return null;
}

/* 引用文件整首读取的账本：卡顿取证靠它判断「是不是我们自己抢了 I/O 和主线程」。
   一次 refRead 会把几十 MB 分块（256KB/块）经 bridge 搬到 JS 再拼成 Blob，
   期间大量 base64 解码与内存分配——正在播的歌要是这时候断粮，元凶就是我们自己。 */
const IO = { busy: 0, n: 0, bytes: 0, lastAt: 0 };
window.IO = IO;

/* 通过原生插件把手机里的文件按块读成 Blob：只在内存里，不写 IDB。
   expect 是歌单里记的字节数，给了就用来核对「读到的确实是这首歌」；没给也不会出错。 */
async function refRead(uri, expect) {
  const fast = await refReadFast(uri, expect || 0);
  if (fast) return fast;
  if (!FREF || !FREF.addListener) return Promise.reject(new Error("这个环境没有原生读文件能力"));
  IO.busy++; IO.n++;
  return new Promise((resolve, reject) => {
    const job = "j" + Date.now() + "_" + Math.random().toString(36).slice(2);
    const parts = [];
    const hs = [];
    let done = false;
    const clean = () => { hs.forEach((h) => { try { h.remove(); } catch (e) {} }); };
    const finish = (blob, err) => {
      if (done) return;
      done = true;
      clean();
      IO.busy = Math.max(0, IO.busy - 1);
      IO.lastAt = Date.now();
      if (blob) { IO.bytes += blob.size || 0; resolve(blob); }
      else reject(err || new Error("读取失败"));
    };
    Promise.all([
      FREF.addListener("refChunk", (d) => {
        if (!d || d.job !== job || !d.data) return;
        parts[Number(d.seq) || 0] = b64ToBytes(d.data);
      }),
      FREF.addListener("refDone", (d) => {
        if (!d || d.job !== job) return;
        if (!d.ok) { finish(null, new Error(d.error || "读取失败")); return; }
        finish(new Blob(parts.filter((x) => x), { type: d.mime || "" }));
      }),
    ]).then((arr) => {
      hs.push(...arr);
      FREF.read({ uri: uri, job: job }).catch((e) => finish(null, e));
    }).catch((e) => finish(null, e));
  });
}

/* 播放/传歌前确保这首歌有可用的 blob + url；引用歌就是在这里现场读出来的 */
async function ensureUrl(t) {
  if (!t) return null;
  if (t.url) return t.url;
  if (t.blob) { t.url = URL.createObjectURL(t.blob); return t.url; }
  if (t.ref && FREF) {
    try {
      const blob = await refRead(t.ref.uri, t.size || 0);
      if (blob && blob.size > 1024) {
        t.blob = blob;
        if (!t.size) t.size = blob.size;
        t.url = URL.createObjectURL(blob);
        t.missing = false;
        return t.url;
      }
    } catch (e) {}
  }
  return null;
}

/* 按文件夹导入：一次选中整个音乐文件夹，安卓上再也不用一首一首挑 */
async function pickRefFolder() {
  if (!FREF || !FREF.pickFolder || _pickBusy) return false;
  _pickBusy = true;
  toast("正在扫描文件夹…");
  try {
    const res = await FREF.pickFolder({});
    const files = (res && res.files) || [];
    if (!files.length) { toast("这个文件夹里没找到歌曲文件"); return false; }
    files.sort((a, b) => String(a.name || "").localeCompare(String(b.name || "")));
    scanItems = files.map((x) => ({ name: x.name, size: x.size, dur: x.dur, mime: x.mime, uri: x.uri, on: true }));
    renderScanList();
    /* 列表先出现，时长由原生在后台补（不卡在逐个读元数据上） */
    if (FREF.durations) {
      try { FREF.durations({ uris: files.map((x) => x.uri) }); } catch (e) {}
    }
    openSheet("scan");
    return true;
  } catch (e) {
    const msg = String((e && e.message) || e);
    if (msg !== "cancelled") hint("扫描文件夹失败：" + msg, 5000);
    return false;
  } finally {
    _pickBusy = false;
  }
}

/* 扫描手机媒体库：只读系统索引，拿到的位置直接走引用导入，不复制音频 */
async function scanPhoneMusic() {
  if (!MSCAN || _pickBusy) return false;
  _pickBusy = true;
  toast("正在读取手机音乐库…");
  try {
    const res = await MSCAN.scan({});
    const files = (res && res.files) || [];
    if (!files.length) {
      hint("手机媒体库里没找到歌曲；如果刚下载的歌还没被系统收录，可先在别的播放器里播一下再回来扫", 6000);
      return false;
    }
    files.sort((a, b) => String(a.name || "").localeCompare(String(b.name || "")));
    scanItems = files.map((x) => ({
      name: String(x.name || x.title || "").replace(/\.[^.]+$/, ""),
      size: Number(x.size) || 0,
      dur: Number(x.dur) || 0,
      mime: x.mime || "",
      artist: x.artist || "",
      uri: x.uri,
      on: true,
    }));
    renderScanList();
    const need = files.filter((x) => !Number(x.dur)).map((x) => x.uri);
    if (need.length && FREF && FREF.durations) {
      try { FREF.durations({ uris: need }); } catch (e) {}
    }
    openSheet("scan");
    hint("读到 " + files.length + " 首歌，勾选后加入歌单；音频仍留在手机里", 5000);
    return true;
  } catch (e) {
    const msg = String((e && e.message) || e);
    if (/权限|permission/i.test(msg)) {
      hint("没有音乐读取权限：请到 系统设置 → 应用 → 一起听 → 权限 里允许「音乐和音频」后重试", 7000);
    } else {
      hint("扫描手机音乐库失败：" + msg, 6000);
    }
    return false;
  } finally {
    _pickBusy = false;
  }
}

async function pickRefs() {
  if (!FREF || _pickBusy) return false;
  _pickBusy = true;
  try {
    const res = await FREF.pick({ multiple: true });
    const files = (res && res.files) || [];
    if (files.length) addRefFiles(files);
    return files.length > 0;
  } catch (e) {
    hint("选歌失败：" + ((e && e.message) || "再试一次"), 5000);
    return false;
  } finally {
    _pickBusy = false;
  }
}

/* 引用导入：App 里只存歌名/大小/时长/位置，音频留在手机原处
   opt.quiet = 不弹自己的提示（调用方自己报结果）
   opt.noQueue = 只进「我的歌曲」，别顺手塞进一起听歌单（歌单整夹导入用） */
function addRefFiles(list, opt) {
  const quiet = !!(opt && opt.quiet);
  const noQueue = !!(opt && opt.noQueue);
  let added = 0, dup = 0, linked = 0, bad = 0;
  const seen = Object.create(null);
  const hits = [];
  const dirty = [];      /* 攒起来最后一次性入库，不再每首开一次事务 */
  (list || []).forEach((f) => {
    const name = f && f.name ? String(f.name) : "";
    const size = Number(f && f.size) || 0;
    if (!name || !size || !f.uri) { bad++; return; }
    const key = name + "|" + size;
    if (seen[key]) { dup++; return; }
    seen[key] = 1;
    /* 之前释放过副本的歌：选到同一个文件就把位置接回去，不新建一条 */
    const old = APP.lib.find((t) => (t.name || "") === name && Math.abs((t.size || 0) - size) < 1024);
    if (old) {
      /* 引用失效体检标记过的歌：重新选到同一个文件就接回，不新建一条 */
      if (old.ref && old.missing) {
        old.ref = { uri: f.uri, mime: f.mime || "" };
        old.missing = false;
        old.size = size;
        if (Number(f.dur)) old.dur = Number(f.dur);
        if (f.mime) old.type = f.mime;
        dirty.push(old);
        linked++;
        hits.push(old);
        return;
      }
      if (old.blob || old.ref) { dup++; hits.push(old); return; }
      old.ref = { uri: f.uri, mime: f.mime || "" };
      old.missing = false;
      old.size = size;
      if (Number(f.dur)) old.dur = Number(f.dur);
      if (f.mime) old.type = f.mime;
      dirty.push(old);
      linked++;
      hits.push(old);
      return;
    }
    const track = {
      id: newId(), name: name, size: size, dur: Number(f.dur) || 0,
      type: f.mime || guessMime(name, ""),
      ref: { uri: f.uri, mime: f.mime || "" },
      mine: true, owner: APP.me, state: "local", pct: 0, sending: false,
    };
    APP.lib.push(track);
    dirty.push(track);
    hits.push(track);
    added++;
  });
  saveOrder();
  /* 先入库再画：入库是异步的，画不依赖它，所以并行即可 */
  if (dirty.length) saveTracksBatch(dirty);
  renderPlaylist();
  const bits = [];
  if (added) bits.push("新加 " + added + " 首");
  if (linked) bits.push("接回 " + linked + " 首");
  if (dup) bits.push("重复跳过 " + dup + " 首");
  if (bad) bits.push("不支持 " + bad + " 首");
  UI.txtListText.textContent = (bits.length ? bits.join("，") : "没选到歌") + "；音频留在手机里，App 不再存副本";
  /* 房间里挑的歌要进一起听歌单，不能只记进我的列表 */
  const queued = noQueue ? 1 : enqueueImported(hits);
  if (!quiet && !queued) hint("已引用 " + (added + linked) + " 首歌，App 里不会再存第二份", 4000);
  return { added, linked, dup, bad, hits };
}

/* App 里还压着多少自己导入的音频副本 */
function copiesInfo() {
  let n = 0, bytes = 0;
  APP.lib.forEach((t) => {
    if (!t.mine || t.id === APP.curId) return;
    if (t.blob || t.url) { n++; bytes += (t.blob && t.blob.size) || t.size || 0; }
  });
  return { n: n, bytes: bytes };
}

/* 接收缓存：对方传来的歌（不在当前一起听歌单里、也不是正在播的那首） */
function recvInfo() {
  let n = 0, bytes = 0;
  APP.lib.forEach((t) => {
    if (t.mine) return;
    if (!t.blob && !t.url) return;
    if (t.id === APP.curId) return;
    if (APP.tracks.some((x) => x.id === t.id)) return;
    n++;
    bytes += (t.blob && t.blob.size) || t.size || 0;
  });
  return { n: n, bytes: bytes };
}

/* 真正执行接收缓存清理（不弹确认），供单个清理和「一键清理」复用 */
async function cleanRecvNow() {
  let n = 0;
  Array.from(APP.lib).forEach((t) => {
    if (t.mine) return;
    if (!t.blob && !t.url) return;
    if (t.id === APP.curId) return;
    if (APP.tracks.some((x) => x.id === t.id)) return;
    if (t.url) { try { URL.revokeObjectURL(t.url); } catch (e) {} }
    const i = APP.lib.indexOf(t);
    if (i >= 0) APP.lib.splice(i, 1);
    coverDel(trackKey(t));
    dropTrackRec(t.id);
    n++;
  });
  saveOrder();
  renderPlaylist();
  syncListCount();
  return n;
}

async function cleanRecvCache() {
  const info = recvInfo();
  if (!info.n) { hint("没有可清理的接收缓存", 4000); return; }
  if (!confirm("清理 " + info.n + " 首对方传来的歌（约 " + fmtSize(info.bytes) +
    "）？只清不在「一起听歌单」里的；下次对方再加进歌单会重新传。")) return;
  const n = await cleanRecvNow();
  renderStore();
  hint("已清理 " + n + " 首接收歌曲", 5000);
}

/* 引用失效体检：原生逐个试着打开，打不开的标成「文件已释放」 */
function refTracks() {
  return APP.lib.filter((t) => t.ref && t.ref.uri);
}

async function checkRefs() {
  if (!FREF || !FREF.check) { hint("引用检查只在安卓 App 里可用", 4000); return; }
  const list = refTracks();
  if (!list.length) { hint("没有引用模式的歌需要检查", 4000); return; }
  hint("正在检查 " + list.length + " 首…", 4000);
  let res = null;
  try {
    res = await FREF.check({ uris: list.map((t) => t.ref.uri) });
  } catch (e) {
    hint("检查失败：" + ((e && e.message) || "再试一次"), 5000);
    return;
  }
  const ok = Object.create(null);
  ((res && res.ok) || []).forEach((u) => { ok[u] = 1; });
  let good = 0, bad = 0;
  list.forEach((t) => {
    const valid = !!ok[t.ref.uri];
    t.missing = !valid;
    if (valid) good++; else bad++;
    saveTrack(t);
  });
  renderPlaylist();
  renderStore();
  if (!bad) hint("检查完成：" + good + " 首引用都能正常读取", 4000);
  else hint("检查完成：" + bad + " 首失效，已标记；重新选一次对应文件就能接回", 6000);
}

/* 释放 App 内的音频副本：歌名留着，之后点歌时重新选一次文件 */
async function freeLocalCopies() {
  if (!FREF) return;
  const own = APP.lib.filter((t) => t.mine && (t.blob || t.url));
  if (!own.length) { hint("App 里已经没有音频副本了", 4000); return; }
  const bytes = own.reduce((s, t) => s + ((t.blob && t.blob.size) || t.size || 0), 0);
  const cur = own.some((t) => t.id === APP.curId);
  if (!confirm("释放 App 里的 " + own.length + " 份音频副本？大约能腾出 " + fmtSize(bytes) +
    "。歌名会保留，之后点歌时重新选一次文件就能听；手机上原来的音乐文件不会被删" +
    (cur ? "（正在播放的那首会留着）" : "") + "。")) return;
  let freed = 0, gone = 0;
  own.forEach((t) => {
    if (t.id === APP.curId) return;
    if (t.url) { try { URL.revokeObjectURL(t.url); } catch (e) {} }
    t.url = null;
    t.blob = null;
    if (!t.ref) t.missing = true;
    saveTrack(t);
    freed++;
  });
  saveOrder();
  renderPlaylist();
  syncListCount();
  const c = copiesInfo();
  hint("已释放 " + (freed + gone) + " 份副本" + (c.n ? "，" + fmtSize(c.bytes) + " 还留着" : ""), 5000);
}

async function addFiles(files) {
  let added = 0, dup = 0, bad = 0, linked = 0;
  const seen = Object.create(null);
  const durJobs = [];
  const dirty = [];
  /* 这批文件最终对应的曲目（新的 + 本来就在「我的歌曲」里的）：
     导完要拿它排进当前歌单，否则房间里「添加」只会塞进我的歌曲，歌单页还是空的 */
  const hits = [];
  for (const f of Array.from(files)) {
    if (!isAudioName(f.name) && !(f.type && /audio/i.test(f.type))) { bad++; continue; }
    /* 同一批里重复选中、或者列表里已经有同名同大小的歌：只算一次，不再重复计入 */
    const key = (f.name || "") + "|" + (f.size || 0);
    if (seen[key]) { dup++; continue; }
    seen[key] = 1;
    const old = APP.lib.find((t) => (t.name || "") === (f.name || "") && Math.abs((t.size || 0) - (f.size || 0)) < 1024);
    if (old) {
      /* 之前释放过副本：这次选到同一个文件，把音频接回去 */
      if (!old.blob && !old.ref) {
        old.blob = f; old.url = URL.createObjectURL(f); old.missing = false;
        dirty.push(old);
        linked++;
      } else { dup++; }
      hits.push(old);
      continue;
    }
    const id = newId();
    const url = URL.createObjectURL(f);
    const track = {
      id, name: f.name, size: f.size, dur: 0,
      type: guessMime(f.name, f.type),
      blob: f, url, mine: true, owner: APP.me, state: "local", pct: 0, sending: false,
    };
    APP.lib.push(track);
    saveTrack(track);
    durJobs.push(track);
    hits.push(track);
    added++;
  }
  /* 每 10 首一次事务：这些是真正的音频副本，一次压太多会把 IndexedDB 锁很久；
     分批之后中间的 await 也让界面能喘气（几百首一起导时不再整段卡住）。 */
  for (let k = 0; k < dirty.length; k += 10) {
    try { await saveTracksBatch(dirty.slice(k, k + 10)); } catch (e) {}
  }
  saveOrder();
  renderPlaylist();
  UI.txtListText.textContent = APP.lib.length + " 首在我的列表里" +
    (linked ? "（接回 " + linked + " 首释放过的歌）" : "") +
    (added ? (APP.mode === "solo" ? "" : "；切到「我的歌曲」点 ＋ 就能加进一起听") : "");
  /* 时长放后台按顺序慢慢读：一次导入几百首也不会卡在读取元数据上 */
  (async () => {
    for (const t of durJobs) {
      const d = await loadDuration(t.url);
      if (d && Math.abs((t.dur || 0) - d) > 0.5) {
        t.dur = d;
        saveTrack(t);
        renderPlaylist();
      }
    }
  })();
  return { added, dup, bad, linked, hits };
}

/* 从「我的列表」加进「一起听歌单」：按点击的先后排到末尾，两端顺序一致 */
function addToQueue(id) {
  const t = APP.lib.find((x) => x.id === id) || findTrack(id);
  if (!t) return;
  if (findInQueue(t.id)) { toast("「" + t.name + "」已经在一起听歌单里了"); return; }
  /* 文件已释放、又没接回位置：先让用户重新选一次，别加进去播不响 */
  if (!t.blob && !t.url && !t.ref) {
    hint("「" + t.name + "」的音频副本已经释放，点歌时会让你重新选一次文件", 5000);
    return;
  }
  /* 同一首文件（名字+大小一样）可能之前以另一个 id 进过歌单：接上别名，不再占第二个位置 */
  const twin = APP.tracks.find((x) => trackKey(x) === trackKey(t));
  if (twin) {
    APP.alias[t.id] = twin.id;
    if (!twin.url && (t.url || t.ref)) {
      twin.blob = t.blob; twin.url = t.url; twin.ref = t.ref; twin.size = t.size;
      twin.mine = t.mine; twin.owner = t.owner || twin.owner; twin.state = "local";
      saveTrack(twin);
    }
    toast("「" + t.name + "」已经在一起听歌单里了");
    return;
  }
  APP.tracks.push(t);
  /* 点歌排队：记下是谁点的，队列里显示「XX 点歌」，对方也看得到 */
  t.req = APP.pf.name || "";
  t.reqId = APP.me;
  renderPlaylist();
  syncListCount();
  toast("已点歌：「" + t.name + "」排在队尾第 " + APP.tracks.length + " 位");
  opAdd(t);
  // 自己上传的歌要传给房间里其他人；对方本来就有这首歌的话，接收端会自动跳过、不重复保存
  if (t.mine && t.blob) peerList().forEach((p) => queueTrackSend(t, p.id));
  ensureBuffer();
}

/* 一键把「我的歌曲」里还没进一起听的歌全部加进去（不逐首弹提示、也不立刻传文件） */
function addAllToQueue() {
  const list = visibleLib();
  const todo = list.filter((t) => !findInQueue(t.id) && (t.blob || t.url || t.ref));
  if (!todo.length) { toast("没有可加入的歌（都已经在歌单里，或文件已释放）"); return; }
  let added = 0;
  todo.forEach((t) => {
    const twin = APP.tracks.find((x) => trackKey(x) === trackKey(t));
    if (twin) {
      APP.alias[t.id] = twin.id;
      if (!twin.url && (t.url || t.ref)) {
        twin.blob = t.blob; twin.url = t.url; twin.ref = t.ref; twin.size = t.size;
        twin.mine = t.mine; twin.owner = t.owner || twin.owner; twin.state = "local";
        saveTrack(twin);
      }
      return;
    }
    APP.tracks.push(t);
    added++;
  });
  if (!added) { toast("这些歌都已经在一起听歌单里了"); return; }
  APP.plVer++;
  APP.plBy = APP.me;
  syncQueueToPeer();               // 整包同步一次，避免几百条 pl_op
  renderPlaylist();
  syncListCount();
  toast("已加入一起听：" + added + " 首");
  ensureBuffer();                  // 音频等对方轮到再按需拉，不一次性全传
}

/* 导入完成后把这次选中的歌排进「当前歌单」
   房间里点「添加」的意思是「加进一起听歌单」，只进「我的歌曲」会让人以为没加上：
   歌单页空着，再选一次同一个文件还会被当成重复跳过。 */
function enqueueImported(hits) {
  const list = (hits || []).filter((t) => t && (t.blob || t.url || t.ref));
  if (!list.length) return 0;

  /* ---------- 房间里：排到队尾，并同步给其他人 ---------- */
  if (APP.mode !== "solo") {
    let n = 0;
    const mine = [];
    list.forEach((t) => {
      if (findInQueue(t.id)) return;
      /* 同一首文件可能之前以另一个 id 进过歌单：接上别名，不再占第二个位置 */
      const twin = APP.tracks.find((x) => trackKey(x) === trackKey(t));
      if (twin) {
        APP.alias[t.id] = twin.id;
        if (!twin.url && (t.url || t.ref)) {
          twin.blob = t.blob; twin.url = t.url; twin.ref = t.ref; twin.size = t.size;
          twin.mine = t.mine; twin.owner = t.owner || twin.owner; twin.state = "local";
          saveTrack(twin);
        }
        return;
      }
      APP.tracks.push(t);
      t.req = APP.pf.name || "";
      t.reqId = APP.me;
      if (t.mine) mine.push(t);
      n++;
    });
    if (!n) { toast("这些歌都已经在一起听歌单里了"); return 0; }
    if (APP.plTab === "lib") APP.plTab = "duet";   // 加完直接把歌单亮出来
    APP.plVer++;
    APP.plBy = APP.me;
    syncQueueToPeer();                             // 整包同步一次，避免逐条 pl_op
    /* 只把「当前 + 往后 PREF_AHEAD 首」推过去，其余等对方按需来要。
       以前这里是 mine 全量入队：一次导入 80 首就立刻传 80 首，
       对方那边看起来就是「一进来就把整个歌单加载完」，可他要听的其实只有前几首。 */
    const front = prefFrontIds();
    mine.forEach((t) => {
      if (!front.has(t.id) && !front.has(localId(t.id))) return;
      peerList().forEach((p) => queueTrackSend(t, p.id));
    });
    renderPlaylist();
    renderQueue();
    syncListCount();
    ensureBuffer();
    toast("已加入一起听 " + n + " 首");
    return n;
  }

  /* ---------- 单机：队列是「全部音乐」时本来就在里面；手动清过队列才需要补到队尾 ---------- */
  if (APP.playQOn) {
    const have = new Set(APP.playQ || []);
    let n = 0;
    list.forEach((t) => { if (!have.has(t.id)) { APP.playQ.push(t.id); have.add(t.id); n++; } });
    if (n) {
      renderPlaylist();
      renderQueue();
      toast("已加到待播 " + n + " 首");
      return n;
    }
  }
  return 0;
}

/* 歌名去掉扩展名：歌词搜索、媒体会话标题都用它 */
function biPretty(name) { return String(name || "").replace(/\.(mp3|m4a|aac|flac|wav|ogg|opus)$/i, ""); }

/* ===== 扫描本地歌曲：选文件夹 → 列出结果 → 勾选后加入（有全选） ===== */
const AUDIO_EXT = /\.(mp3|m4a|aac|flac|wav|ogg|oga|opus|webm|wma|ape|mka|amr|mp4)$/i;
function isAudioName(n) { return AUDIO_EXT.test(String(n || "")); }

/* 浏览器到底能不能解这个文件：先看扩展名（wma/ape/mka 一律不行），再问浏览器自己 */
function trackUnsupported(t) {
  if (!t) return false;
  const ext = (String(t.name || "").match(/\.([a-z0-9]{2,5})$/i) || [])[1];
  const e = ext ? ext.toLowerCase() : "";
  if (/^(wma|ape|mka)$/.test(e)) return true;
  let r = "";
  try { r = audio.canPlayType(t.type || guessMime(t.name)); } catch (err) { r = ""; }
  return r === "";
}
function unsupportedHint(t) {
  const ext = (String((t && t.name) || "").match(/\.([a-z0-9]{2,5})$/i) || [])[1];
  return "「" + ((t && t.name) || "这首歌") + "」是 " + (ext ? "." + ext.toLowerCase() : "未知") +
    " 格式，浏览器解不出来。建议先转成 MP3 再添加";
}

function fmtSize(bytes) {
  const n = Number(bytes) || 0;
  if (n < 1024) return n + " B";
  if (n < 1024 * 1024) return (n / 1024).toFixed(0) + " KB";
  return (n / 1024 / 1024).toFixed(1) + " MB";
}

/* 隐藏的"选文件夹"输入（安卓/电脑支持；iPhone 会退化成多选文件） */
const scanPicker = document.createElement("input");
scanPicker.type = "file";
scanPicker.multiple = true;
scanPicker.setAttribute("webkitdirectory", "");
scanPicker.setAttribute("directory", "");
scanPicker.style.display = "none";
document.body.appendChild(scanPicker);

let scanItems = [];

function renderScanList() {
  const onCount = scanItems.filter((x) => x.on).length;
  $("#scanTotal").textContent = scanItems.length + " 首";
  $("#scanPick").textContent = onCount;
  if (!scanItems.length) {
    UI.scanList.innerHTML = '<div class="plEmpty">没有找到歌曲</div>';
    return;
  }
  UI.scanList.innerHTML = scanItems.map((x, i) => {
    const nm = x.name || (x.f && x.f.name) || "";
    const sz = x.size || (x.f && x.f.size) || 0;
    const dir = String((x.f && x.f.webkitRelativePath) || "").split("/").slice(1, -1).join("/");
    return '<label class="scanItem">' +
      '<input type="checkbox" data-i="' + i + '"' + (x.on ? " checked" : "") + ">" +
      '<div class="scanMain">' +
      '<div class="plName">' + esc(nm) + "</div>" +
      '<div class="plMeta">' + esc((x.artist ? x.artist + " · " : (dir ? dir + " · " : "")) + fmtSize(sz) +
        (Number(x.dur) > 0 ? " · " + fmtTime(Number(x.dur)) : "")) + "</div>" +
      "</div></label>";
  }).join("");
}

UI.scanList.onchange = (e) => {
  const cb = e.target.closest('input[type=checkbox]');
  if (!cb) return;
  const i = Number(cb.getAttribute("data-i"));
  if (scanItems[i]) scanItems[i].on = cb.checked;
  $("#scanPick").textContent = scanItems.filter((x) => x.on).length;
};

scanPicker.onchange = () => {
  rememberPlayState();
  const files = Array.from(scanPicker.files || []);
  scanPicker.value = "";
  const audio = files.filter((f) => isAudioName(f.name) || (f.type && /audio/i.test(f.type)));
  if (!audio.length) { toast("这个文件夹里没找到歌曲文件"); return; }
  audio.sort((a, b) => String(a.webkitRelativePath || a.name).localeCompare(String(b.webkitRelativePath || b.name)));
  scanItems = audio.map((f) => ({ f, on: true }));
  renderScanList();
  openSheet("scan");
};

$("#btnScan").onclick = () => {
  rememberPlayState();
  /* 安卓：用系统文件夹选择器，一次扫进整个音乐文件夹 */
  if (FREF && FREF.pickFolder) { pickRefFolder(); return; }
  scanPicker.click();
};

/* ===== 自建歌单里整夹加歌（v1.27.0） =====
   以前在歌单详情里只能回「全部音乐」一首一首点 ＋。
   现在歌单头部有两个按钮：整夹导入 / 从全部音乐批量挑。
   安卓走原生文件夹选择器（只记位置，不复制音频）；网页和电脑走 webkitdirectory。 */
const plFolderPicker = document.createElement("input");
plFolderPicker.type = "file";
plFolderPicker.multiple = true;
plFolderPicker.setAttribute("webkitdirectory", "");
plFolderPicker.setAttribute("directory", "");
plFolderPicker.style.display = "none";
document.body.appendChild(plFolderPicker);
let _plFolderPid = "";

/* 把一批曲目塞进某个歌单（已经在里面的跳过），返回这次实际加入的条数 */
function addTracksToPlaylist(p, hits) {
  if (!p || !hits || !hits.length) return 0;
  const has = Object.create(null);
  p.ids.forEach((id) => { has[id] = 1; });
  let n = 0;
  hits.forEach((t) => {
    if (!t || !t.id || has[t.id]) return;
    has[t.id] = 1;
    p.ids.push(t.id);
    n++;
  });
  if (n) {
    savePls();
    try { renderPlsHome(); } catch (e) {}
    if (APP.plTab === "pl" && APP.plCur === p.id) renderPlaylist();
    /* 正在这个歌单的挑歌弹层里：整夹导入后要立刻看到新歌 */
    if (APP.chooseMode === "pick" && APP.pickPid === p.id) {
      try { renderChooseList(); } catch (e) {}
    }
  }
  return n;
}

/* 文件夹名 → 歌单名：网页看 webkitRelativePath 的第一段，
   安卓看 content://…/tree/primary%3AMusic%2F周杰伦 的最后一段 */
function folderNameFromFiles(files) {
  const list = files || [];
  for (let i = 0; i < list.length; i++) {
    const rp = String(list[i].webkitRelativePath || "");
    if (rp.indexOf("/") > 0) return rp.split("/")[0].slice(0, 16);
  }
  for (let i = 0; i < list.length; i++) {
    const u = String(list[i].uri || "");
    const at = u.indexOf("/tree/");
    if (at < 0) continue;
    const tree = decodeURIComponent(u.slice(at + 6).split("?")[0].split("#")[0]);
    const seg = tree.split("/").filter(Boolean);
    if (!seg.length) continue;
    const last = seg[seg.length - 1];
    const nm = last.indexOf(":") >= 0 ? last.split(":").pop() : last;
    if (nm) return nm.slice(0, 16);
  }
  return "";
}
/* 同名歌单就并进去，没有才新建——避免同一个文件夹导两次出现两个同名歌单 */
function plsFindOrCreate(name) {
  const nm = String(name || "").trim().slice(0, 16) || "导入的歌";
  const hit = APP.pls.find((x) => x.name === nm);
  if (hit) return { p: hit, made: false };
  return { p: newPlaylist(nm), made: true };
}

/* 首页「我的歌单」：选一个文件夹，用文件夹名直接建出一个歌单 */
async function plNewFromFolder() {
  if (_pickBusy) return;

  if (FREF && FREF.pickFolder) {
    _pickBusy = true;
    toast("正在扫描文件夹…");
    try {
      const res = await FREF.pickFolder({});
      const files = ((res && res.files) || [])
        .filter((x) => x && x.uri)
        .map((x) => ({
          uri: x.uri, name: String(x.name || ""), size: Number(x.size) || 0,
          dur: Number(x.dur) || 0, mime: x.mime || "",
        }));
      if (!files.length) { toast("这个文件夹里没找到歌曲文件"); return; }
      files.sort((a, b) => a.name.localeCompare(b.name, "zh"));
      const fc = plsFindOrCreate(folderNameFromFiles(files));
      const r = addRefFiles(files, { quiet: true, noQueue: true });
      const n = addTracksToPlaylist(fc.p, r.hits);
      renderPlsHome();
      toast(n
        ? "已建歌单「" + fc.p.name + "」，导进 " + n + " 首" + (r.dup ? "（跳过 " + r.dup + " 首重复的）" : "")
        : "「" + fc.p.name + "」里已经有这些歌了", 3800);
    } catch (e) {
      const msg = String((e && e.message) || e);
      if (msg !== "cancelled") hint("导入文件夹失败：" + msg, 5000);
    } finally {
      _pickBusy = false;
    }
    return;
  }

  /* 网页 / 电脑：走隐藏的 webkitdirectory input，书名由 change 里处理 */
  _plFolderPid = "__new__";
  plFolderPicker.value = "";
  plFolderPicker.click();
}

/* 选一个文件夹，把里面的歌全部加进这个歌单 */
async function addFolderToPlaylist(pid) {
  const p = APP.pls.find((x) => x.id === pid);
  if (!p) { toast("先打开一个歌单，再导入文件夹"); return; }
  if (_pickBusy) return;

  /* 安卓：系统文件夹选择器，只记文件位置，音频留在手机里 */
  if (FREF && FREF.pickFolder) {
    _pickBusy = true;
    toast("正在扫描文件夹…");
    try {
      const res = await FREF.pickFolder({});
      const files = ((res && res.files) || [])
        .filter((x) => x && x.uri)
        .map((x) => ({
          uri: x.uri, name: String(x.name || ""), size: Number(x.size) || 0,
          dur: Number(x.dur) || 0, mime: x.mime || "",
        }));
      if (!files.length) { toast("这个文件夹里没找到歌曲文件"); return; }
      files.sort((a, b) => a.name.localeCompare(b.name, "zh"));
      const r = addRefFiles(files, { quiet: true, noQueue: true });
      const n = addTracksToPlaylist(p, r.hits);
      toast(n
        ? "已把 " + n + " 首加进「" + p.name + "」" + (r.dup ? "，跳过 " + r.dup + " 首重复的" : "")
        : "这些歌都已经在「" + p.name + "」里了", 3600);
    } catch (e) {
      const msg = String((e && e.message) || e);
      if (msg !== "cancelled") hint("导入文件夹失败：" + msg, 5000);
    } finally {
      _pickBusy = false;
    }
    return;
  }

  /* 网页 / 电脑 */
  _plFolderPid = pid;
  plFolderPicker.value = "";
  plFolderPicker.click();
}

plFolderPicker.onchange = async () => {
  const pid = _plFolderPid;
  _plFolderPid = "";
  const files = Array.from(plFolderPicker.files || []);
  plFolderPicker.value = "";
  const audio = files.filter((f) => isAudioName(f.name) || (f.type && /audio/i.test(f.type)));
  if (!audio.length) { toast("这个文件夹里没找到歌曲文件"); return; }
  audio.sort((a, b) => String(a.webkitRelativePath || a.name).localeCompare(String(b.webkitRelativePath || b.name), "zh"));
  if (_pickBusy) return;
  /* "__new__" = 首页「从文件夹建歌单」：用文件夹名找同名歌单或新建 */
  let p = null;
  if (pid === "__new__") p = plsFindOrCreate(folderNameFromFiles(audio)).p;
  else p = APP.pls.find((x) => x.id === pid);
  if (!p) return;
  _pickBusy = true;
  rememberPlayState();
  toast("正在把 " + audio.length + " 首加进「" + p.name + "」…");
  try {
    const r = await addFiles(audio);
    const n = addTracksToPlaylist(p, r.hits);
    maybeResume();
    toast(n ? "已把 " + n + " 首加进「" + p.name + "」" : "这些歌都已经在「" + p.name + "」里了", 3600);
    try { enrichTracks(audio); } catch (e) {}
  } catch (e) {
    hint("导入文件夹失败：" + ((e && e.message) || "再试一次"), 5000);
  } finally {
    _pickBusy = false;
  }
};
/* 安卓：直接扫系统媒体库（v1.15.0） */
if (MSCAN) {
  const _bpm = $("#btnPhoneMusic");
  if (_bpm) {
    _bpm.classList.remove("hidden");
    _bpm.onclick = () => { rememberPlayState(); scanPhoneMusic(); };
  }
}
$("#scanAll").onclick = () => { scanItems.forEach((x) => { x.on = true; }); renderScanList(); };
$("#scanNone").onclick = () => { scanItems.forEach((x) => { x.on = false; }); renderScanList(); };
$("#closeScan").onclick = closeSheets;
$("#scanAddBtn").onclick = async () => {
  const picked = scanItems.filter((x) => x.on);
  if (!picked.length) { toast("还没有勾选歌曲"); return; }
  closeSheets();
  /* 安卓引用模式：只记文件位置，不复制音频 */
  if (picked[0].uri) {
    addRefFiles(picked.map((x) => ({ uri: x.uri, name: x.name, size: x.size, dur: x.dur, mime: x.mime })));
    scanItems = [];
    maybeResume();
    return;
  }
  const r = await addFiles(picked.map((x) => x.f));
  scanItems = [];
  maybeResume();
  enrichTracks(picked.map((x) => x.f));
  /* 房间里勾的歌直接进一起听歌单；加上了就别再报「跳过重复」把人绕晕 */
  if (!enqueueImported(r.hits)) {
    toast("已加入 " + r.added + " 首" + (r.dup ? "，跳过 " + r.dup + " 首重复的" : "") +
          (r.bad ? "，忽略 " + r.bad + " 个非音频文件" : ""));
  }
};

/* 按文件夹各建一个歌单：用 webkitRelativePath 的目录部分分组 */
$("#scanFolderPl").onclick = async () => {
  const picked = scanItems.filter((x) => x.on);
  if (!picked.length) { toast("还没有勾选歌曲"); return; }
  if (picked[0].uri) { hint("安卓的文件夹选择不带目录结构，这个功能请在网页版或电脑上用", 4200); return; }
  closeSheets();
  const groups = new Map();
  picked.forEach((x) => {
    const rel = String((x.f && x.f.webkitRelativePath) || "");
    const parts = rel.split("/").filter(Boolean);
    const dir = parts.length > 2 ? parts.slice(1, -1).join("/") : "根目录";
    if (!groups.has(dir)) groups.set(dir, []);
    groups.get(dir).push(x.f);
  });
  const r = await addFiles(picked.map((x) => x.f));
  let made = 0;
  groups.forEach((files, dir) => {
    const ids = files.map((f) => {
      const t = APP.lib.find((x) => (x.name || "") === (f.name || "") &&
        Math.abs((x.size || 0) - (f.size || 0)) < 1024);
      return t ? t.id : "";
    }).filter(Boolean);
    if (!ids.length) return;
    const name = (dir.split("/").pop() || "根目录").slice(0, 16);
    const p = newPlaylist(name);
    p.ids = ids;
    made++;
  });
  savePls();
  scanItems = [];
  maybeResume();
  /* 房间里这批歌已经排进一起听歌单了，就别再把提示盖成「建了几个歌单」 */
  if (enqueueImported(r.hits)) return;
  if (!made) { toast("没有可建的歌单（可能都已在列表里）"); return; }
  if (APP.mode === "solo") setPlTab("pls");
  toast("已按文件夹建好 " + made + " 个歌单" +
    (r.dup ? "（跳过 " + r.dup + " 首重复的）" : "") +
    (APP.mode === "solo" ? "" : "，去「单机听歌 → 我的歌单」查看"), 4000);
};

/* ===== 重复歌曲清理：同名 + 大小差 1KB 以内视为重复，只留一条 ===== */
function dupGroups() {
  const kept = [], dup = [];
  APP.lib.forEach((t) => {
    const same = kept.find((x) => String(x.name || "") === String(t.name || "") &&
      Math.abs((Number(x.size) || 0) - (Number(t.size) || 0)) < 1024);
    if (same) dup.push({ t, keep: same });
    else kept.push(t);
  });
  return { kept, dup };
}
function dedupeLib() {
  const { kept, dup } = dupGroups();
  if (!dup.length) return 0;
  const remap = {};
  dup.forEach(({ t, keep }) => {
    let keepNow = keep;
    /* 留「还能播」的那份；原来那份没文件、这条有，就换成这条 */
    const ok = (x) => !!(x.url || x.blob || x.ref);
    if (!ok(keep) && ok(t)) {
      const i = kept.indexOf(keep);
      if (i >= 0) kept[i] = t;
      remap[keep.id] = t.id;
      keepNow = t;
    } else {
      remap[t.id] = keepNow.id;
    }
    if (t.fav && keepNow !== t) keepNow.fav = true;
  });
  APP.lib = kept;
  Object.keys(remap).forEach((id) => dropTrackRec(id));
  APP.pls.forEach((p) => {
    const ids = [];
    p.ids.forEach((id) => {
      const nid = remap[id] || id;
      if (ids.indexOf(nid) < 0) ids.push(nid);
    });
    p.ids = ids;
  });
  Object.keys(APP.alias || {}).forEach((k) => {
    if (remap[APP.alias[k]]) APP.alias[k] = remap[APP.alias[k]];
  });
  savePls();
  saveOrder();
  kept.forEach((t) => saveTrack(t));
  renderPlaylist();
  return dup.length;
}
$("#btnDedup").onclick = () => {
  const { dup } = dupGroups();
  if (!dup.length) { toast("没有重复的歌曲"); return; }
  if (!confirm("发现 " + dup.length + " 首重复（歌名和大小都一样），只保留一条，其余删掉？歌单里的引用会一起改到保留的那条。")) return;
  const n = dedupeLib();
  renderStore();
  toast(n ? "已清理 " + n + " 首重复歌曲" : "没有重复的歌曲");
};

function opAdd(track) {
  if (!APP.mqs.length) return;
  APP.plVer++;
  APP.plBy = APP.me;
  const msg = {
    k: "pl_op", from: APP.me, ver: APP.plVer, by: APP.plBy, op: "add",
    item: {
      id: track.id, name: track.name, size: track.size, dur: track.dur, type: track.type,
      owner: track.owner || (track.mine ? APP.me : ""),
      req: track.req || "",
      reqId: track.reqId || "",
    },
  };
  publish(msg);
  setTimeout(() => publish(msg), 400);
}

function moveTrack(id, dir) {
  const i = APP.tracks.findIndex((t) => t.id === id);
  const j = i + dir;
  if (i < 0 || j < 0 || j >= APP.tracks.length) return;
  const [t] = APP.tracks.splice(i, 1);
  APP.tracks.splice(j, 0, t);
  renderPlaylist();

  if (!APP.mqs.length) return;
  APP.plVer++;
  APP.plBy = APP.me;
  const msg = { k: "pl_op", from: APP.me, ver: APP.plVer, by: APP.plBy, op: "move", id, to: j };
  publish(msg);
  setTimeout(() => publish(msg), 400);
}

/* 从一起听歌单移除（只影响本次歌单，歌还在「我的列表」里） */
function deleteTrack(id) {
  const i = APP.tracks.findIndex((t) => t.id === id);
  if (i < 0) return;
  const t = APP.tracks[i];
  if (!confirm("把「" + t.name + "」从一起听歌单移除？（两台设备上都会移除，歌仍留在我的列表里）")) return;

  APP.tracks.splice(i, 1);
  if (APP.pendPlayId === id) APP.pendPlayId = "";
  if (APP.curId === id) stopCurrentAudio();
  renderPlaylist();
  syncListCount();

  if (!APP.mqs.length) return;
  APP.plVer++;
  APP.plBy = APP.me;
  const msg = { k: "pl_op", from: APP.me, ver: APP.plVer, by: APP.plBy, op: "del", id };
  publish(msg);
  setTimeout(() => publish(msg), 400);
}

/* 停止当前这首歌（删歌时用） */
function stopCurrentAudio() {
  try { audio.pause(); } catch (e) {}
  audio.removeAttribute("src");
  try { audio.load(); } catch (e) {}
  APP.curId = "";
  APP.remoteBase = null;
  APP.pendApply = null;
  APP.wantPlaying = false;
  APP.lrcIdx = -1;
  UI.songName.textContent = "—";
  UI.tCur.textContent = "0:00";
  UI.tDur.textContent = "0:00";
  UI.seek.value = 0;
  seekPaint();
  UI.btnPlay.textContent = "▶";
  renderLyrics();
}

function applyPlOp(m) {
  if (m.op === "add" && m.item) {
    const item = m.item;
    const lid = localId(item.id);
    const existing = findInQueue(lid) || findInQueue(item.id);
    if (existing) {
      /* 文件通道有时比歌单消息先到，会先用一个临时名字占位；这里补回真名 */
      if (existing.synthetic) {
        existing.synthetic = false;
        existing.name = item.name;
        if (item.size) existing.size = item.size;
        if (item.dur) existing.dur = item.dur;
        if (item.type) existing.type = item.type;
        if (item.req) existing.req = item.req;
        if (item.reqId) existing.reqId = item.reqId;
        renderPlaylist();
        if (APP.curId === existing.id) UI.songName.textContent = existing.name;
      } else if ((item.req || item.reqId) && !existing.req) {
        existing.req = item.req || "";
        existing.reqId = item.reqId || "";
        renderPlaylist();
      }
      return;  // 这首歌已经在歌单里了
    }

    // 我本地列表里本来就有这首歌（同 id，或名字+大小一致）：直接加进来，不用再传一遍
    const myLib = APP.lib.find((t) => t.id === item.id) ||
      APP.lib.find((t) => t.name === item.name && Math.abs((t.size || 0) - (item.size || 0)) < 1024);
    if (myLib) {
      if (myLib.id !== item.id) APP.alias[item.id] = myLib.id;
      if (!myLib.dur && item.dur) myLib.dur = item.dur;
      if (!myLib.type && item.type) myLib.type = item.type;
      if (APP.lrcCache[item.id]) myLib.lrc = parseLrc(APP.lrcCache[item.id]);
      /* 这首歌（同一文件）已经以别的 id 在歌单里：只补信息，不重复占位 */
      const twin = APP.tracks.find((x) => trackKey(x) === trackKey(myLib));
      if (twin) {
        APP.alias[item.id] = twin.id;
        if (!twin.url && myLib.url) {
          twin.blob = myLib.blob; twin.url = myLib.url; twin.size = myLib.size;
          twin.mine = myLib.mine; twin.owner = myLib.owner || twin.owner; twin.state = "local";
        }
        renderPlaylist();
        return;
      }
      APP.tracks.push(myLib);
      myLib.req = item.req || "";
      myLib.reqId = item.reqId || "";
      APP.plVer = Math.max(APP.plVer, m.ver || 0);
      renderPlaylist();
      syncListCount();
      if (!m.silent) hint("对方把「" + item.name + "」加进了一起听");
      return;
    }

    /* 另外两个人加的如果是同一个文件，名字+大小一致：接上别名，不重复占位 */
    const twinQ = APP.tracks.find((x) => trackKey(x) === trackKey({ name: item.name, size: item.size || 0 }));
    if (twinQ) {
      APP.alias[item.id] = twinQ.id;
      APP.plVer = Math.max(APP.plVer, m.ver || 0);
      renderPlaylist();
      return;
    }

    const added = {
      id: item.id, name: item.name, size: item.size || 0, dur: item.dur || 0,
      type: guessMime(item.name, item.type),
      blob: null, url: null, mine: false, owner: item.owner || m.from || "",
      state: "waiting", pct: 0, sending: false, req: item.req || "", reqId: item.reqId || "",
    };
    APP.tracks.push(added);
    /* 自己「我的列表」里本来就有这个文件：直接用本地的，不用再等对方传 */
    adoptLocal(added);
    APP.plVer = Math.max(APP.plVer, m.ver || 0);
    // 对方如果先发过这首歌的歌词，这里补上
    if (APP.lrcCache[item.id]) {
      const nt = findInQueue(item.id);
      if (nt) nt.lrc = parseLrc(APP.lrcCache[item.id]);
    }
    renderPlaylist();
    syncListCount();
    if (!m.silent) hint("「" + item.name + "」被加进了一起听歌单");
    /* 不盲目下载整个歌单：只补当前正在放的 + 下一首 */
    ensureBuffer();
    return;
  }

  if (m.op === "sort" && Array.isArray(m.ids)) {
    const ver = m.ver || 0;
    if (ver < APP.plVer) return;
    if (ver === APP.plVer && (m.by || "") <= APP.plBy) return;
    APP.plVer = ver;
    APP.plBy = m.by || "";
    const map = {};
    APP.tracks.forEach((t) => { map[t.id] = t; });
    const next = [];
    m.ids.forEach((id) => {
      const lid = localId(id);
      if (map[lid]) { next.push(map[lid]); delete map[lid]; }
    });
    APP.tracks.forEach((t) => { if (map[t.id]) next.push(t); });
    APP.tracks = next;
    renderPlaylist();
    syncListCount();
    return;
  }

  if (m.op === "move") {
    const ver = m.ver || 0;
    if (ver < APP.plVer) return;
    if (ver === APP.plVer && (m.by || "") <= APP.plBy) return;
    APP.plVer = ver;
    APP.plBy = m.by || "";
    const id = localId(m.id);
    const i = APP.tracks.findIndex((t) => t.id === id);
    if (i < 0) return;
    const [t] = APP.tracks.splice(i, 1);
    APP.tracks.splice(clamp(m.to, 0, APP.tracks.length), 0, t);
    renderPlaylist();
    syncListCount();
    return;
  }

  if (m.op === "del") {
    const ver = m.ver || 0;
    if (ver < APP.plVer) return;
    if (ver === APP.plVer && (m.by || "") <= APP.plBy) return;
    APP.plVer = ver;
    APP.plBy = m.by || "";
    const id = localId(m.id);
    const i = APP.tracks.findIndex((t) => t.id === id);
    if (i < 0) return;
    const t = APP.tracks[i];
    APP.tracks.splice(i, 1);
    if (APP.curId === id) stopCurrentAudio();
    renderPlaylist();
    syncListCount();
    hint("对方把「" + t.name + "」移出了一起听（歌还在各自的列表里）");
  }
}

/* 整包歌单同步：进房 / 重连后一次补齐，比逐首发几十条消息更快、更不容易丢 */
function applyPlSync(m) {
  if (m.from === APP.me || !Array.isArray(m.items)) return;
  let added = 0;
  m.items.forEach((item) => {
    if (!item || !item.id) return;
    const before = APP.tracks.length;
    applyPlOp({ k: "pl_op", op: "add", item: item, ver: m.ver, by: m.by, from: m.from, silent: true });
    if (APP.tracks.length > before) added++;
  });
  if (added) {
    renderPlaylist();
    syncListCount();
    hint("已同步对方的歌单，新增 " + added + " 首");
    ensureBuffer();
  }
}

/* 预缓冲：手上有「当前这首 + 下一首」就够了，其余等轮到了再下 */
/* 提前给下一首建好播放器并读头信息：切歌时解码器已经就绪，少一段空白等待 */
const WARM = { el: null, url: "" };
function warmTrack(t) {
  if (!t || !t.url || WARM.url === t.url) return;
  /* 播放中不给「下一首」再建一个媒体元素。
     Android WebView 里每个 audio 元素都要占一份媒体资源与音频输出通道，
     正在播的那首会因此偶尔断粮（听感就是「放着放着顿一下」）。
     本地 blob 切歌时现场 load 只要几十毫秒，不值当冒这个风险。
     暂停/切歌后再补预热，状态显示照旧。 */
  let playing = false;
  try { playing = !!audio && !audio.paused && !!audio.src; } catch (e) {}
  if (playing) return;
  WARM.url = t.url;
  if (!WARM.el) {
    try {
      WARM.el = new Audio();
      /* 只读元数据，不整首缓冲：preload=auto 会把下一首整个读进来并让解码器预热，
         和正在播的那首抢 IO/解码器，真机上听起来就是「偶尔一顿、声音发颤」。
         本地 blob 切歌时现读也就几十毫秒，不值当冒这个风险。 */
      WARM.el.preload = "metadata";
      WARM.el.muted = true;
      WARM.el.onloadeddata = () => renderNextUp();
      WARM.el.oncanplay = () => renderNextUp();
    } catch (e) { return; }
    WARM.el.onerror = () => { WARM.url = ""; renderNextUp(); };
  }
  try { WARM.el.src = t.url; WARM.el.load(); } catch (e) {}
}

/* 准备一首歌：引用歌读出 blob，远端歌向对方要文件；已经能播的直接预缓冲。
   同一首同时只跑一个任务，失败会再试，避免「界面说好了，其实没读到」。 */
const PREP = Object.create(null);
function prepareTrack(t) {
  if (!t) return Promise.resolve(false);
  if (t.url) {
    warmTrack(t);
    prefetchHttp(t);
    return Promise.resolve(true);
  }
  const id = t.id || "";
  /* 用户切歌后旧任务立刻作废：别再为重试/请求占用通道和内存 */
  const ep = APP.prepEpoch || 0;
  const hit = PREP[id];
  if (hit && hit.ep === ep) return hit.p;
  const stale = () => ep !== (APP.prepEpoch || 0);
  const run = async () => {
    if (t.ref) {
      for (let i = 0; i < 3; i++) {
        if (stale()) return false;
        if (t.url) return true;
        const u = await ensureUrl(t);
        if (stale()) return false;
        if (u) { warmTrack(t); renderNextUp(); return true; }
        /* 文件可能正被别的任务占用，隔一会儿再读一次 */
        if (i < 2) await new Promise((r) => setTimeout(r, 1500));
      }
      renderNextUp();
      return false;
    }
    if (!stale() && APP.room && APP.mqs.length) requestTrackFile(t.id, t.owner || "");
    return false;
  };
  const rec = { p: null, ep };
  const p = run().catch(() => false).then((ok) => {
    if (PREP[id] === rec) delete PREP[id];
    return ok;
  });
  rec.p = p;
  PREP[id] = rec;
  return p;
}

/* 同源 http 歌提前整首取成 blob：切歌时不再等网络，真的做到「下一首已加载」 */
const PREF = Object.create(null);
function prefetchHttp(t) {
  const u = t && t.url;
  if (!u || u.indexOf("blob:") === 0 || PREF[u]) return;
  if (u.indexOf(location.origin + "/") !== 0) return;   // 跨域可能没有 CORS，别冒险
  PREF[u] = true;
  fetch(u, { cache: "force-cache" }).then((r) => (r && r.ok ? r.blob() : null)).then((b) => {
    if (!b || b.size < 1024) return;
    if (t.url !== u || APP.curId === t.id) return;      // 已经换歌/正在播，别动地址
    t.blob = b;
    t.url = URL.createObjectURL(b);
    warmTrack(t);
    renderNextUp();
  }).catch(() => {});
}

/* ---------- 预取计划：单机最多备 2 首，多人只备 1 首 ---------- */
const PREF_ONE_MAX = 15 * 1024 * 1024;   // 单首超过 15MB 不再多备，避免内存抖动
const PREF_TOTAL_MAX = 60 * 1024 * 1024; // 单机提前备后面几首时的总大小上限（本地读盘，别占太多内存）

/* 一起听：往后最多预缓冲几首（不含当前那首）。用户定的 5 首，
   不是整个歌单 —— 几十首一起要过来会把对方带宽、本机内存、传歌队列全占满，
   结果就是「第一首反而更慢」。后面的歌等索引推进到它时按需再要。 */
const PREF_AHEAD = 5;
/* 5 首的总大小上限：碰上无损大文件别硬塞内存（超了就少备几首，当前那首永远留） */
const PREF_ROOM_MAX = 120 * 1024 * 1024;

/* 一起听要预缓冲的那一批：当前 + 往后 PREF_AHEAD 首，按播放顺序（随机也照随机那套），
   最后按累计大小砍尾巴。这是「要歌」的唯一入口，别再另开一条整单循环。 */
function prefWindow(list, idx) {
  const src = list || activeTracks();
  const out = [];
  const add = (t) => {
    if (!t || !t.id || out.some((x) => x.id === t.id)) return;
    out.push(t);
  };
  if (!src.length) return out;
  const i = Math.max(0, Math.min(Number(idx) || 0, src.length - 1));
  add(src[i]);
  if (!APP.curId) {
    /* 还没开始放：按列表里待播那首往后数，别用 playPlan（它按 curId 算） */
    for (let k = i + 1; k < src.length && out.length < PREF_AHEAD + 1; k++) add(src[k]);
  } else {
    const plan = playPlan(PREF_AHEAD);
    for (let k = 0; k < plan.length && out.length < PREF_AHEAD + 1; k++) add(plan[k]);
  }
  /* 大文件保护：第一家不算（它马上要播），之后累计超上限就截断 */
  let sum = 0;
  const keep = [];
  for (let k = 0; k < out.length; k++) {
    const sz = Number(out[k].size || 0) || 0;
    if (k > 0 && sz && sum + sz > PREF_ROOM_MAX) break;
    sum += sz;
    keep.push(out[k]);
  }
  return keep;
}

/* 「马上要听」的那几首的 id 集合（当前 + 往后 PREF_AHEAD），用于只把这几首推给对方。
   注意：id 和 localId 两种写法都塞进去，调用方不用再判断。 */
function prefFrontIds() {
  const set = new Set();
  const cur = findTrack(APP.curId);
  if (cur) { set.add(cur.id); set.add(localId(cur.id)); }
  const plan = playPlan(PREF_AHEAD);
  for (let i = 0; i < plan.length; i++) {
    const t = plan[i];
    if (!t) continue;
    set.add(t.id);
    set.add(localId(t.id));
  }
  return set;
}

/* 按真实播放顺序往后取 n 首（不含当前）。顺序/随机/循环都走 playPlan，
   随机时就是随机那一套顺序，不再偷偷退回歌单原顺序。 */
function aheadTracks(n) {
  const out = [];
  const plan = playPlan(0);
  for (let i = 0; i < plan.length && out.length < n; i++) out.push(plan[i]);
  return out;
}

/* 单机也按同一个窗口数（往后 PREF_AHEAD 首）备，但受两个上限约束：
   第一首是马上要播的，再大也留着；之后累计超 PREF_TOTAL_MAX 就截断。 */
function soloAhead() {
  const plan = aheadTracks(PREF_AHEAD);
  const out = [];
  let sum = 0;
  for (let i = 0; i < plan.length; i++) {
    const sz = Number(plan[i].size || 0) || 0;
    if (i === 0) { out.push(plan[i]); sum += sz; continue; }
    if (sz > PREF_ONE_MAX) break;
    if (sz && sum + sz > PREF_TOTAL_MAX) break;
    sum += sz;
    out.push(plan[i]);
  }
  return out;
}

/* 第二首放到空闲时段读，别和当前播放/界面抢主线程 */
function idleRun(fn) {
  const run = () => { try { fn(); } catch (e) {} };
  if (typeof requestIdleCallback === "function") requestIdleCallback(run, { timeout: 2500 });
  else setTimeout(run, 600);
}

function ensureBuffer() {
  const list = activeTracks();
  if (!list.length) return;
  /* 单机模式没有房间和 MQ：本地读取不花网络，同样只备往后 PREF_AHEAD 首 */
  if (!APP.room) {
    const plan = soloAhead();
    warmNextTrack();
    /* 播放中只读「下一首」：一次读几十 MB 会和播放抢 I/O，正好听得出卡。
       暂停 / 切歌空窗时 ensureBuffer 会再被调一次，那时再把后面几首补齐。
       补齐是串行的（读完一首再下一首），不并发读盘。 */
    let playing = false;
    try { playing = !!audio && !audio.paused; } catch (e) {}
    const queue = playing ? plan.slice(0, 1) : plan;
    const first = queue[0];
    let i = 0;
    const step = () => {
      if (i >= queue.length) return;
      const t = queue[i++];
      /* 旧计划作废：用户已经切歌 / 下一首换了，就别再按老顺序读 */
      if (i > 1) {
        const nx = peekNext();
        if (!nx || nx.id !== first.id) return;
      }
      prepareTrack(t).then(() => { if (i < queue.length) idleRun(step); }).catch(() => {});
    };
    step();
    renderNextUp();
    return;
  }
  if (!APP.mqs.length) return;
  /* 还没人开始放歌时先不下载，等收到「当前放到哪首」再按需拉 */
  if (!APP.curId && !APP.pendingTarget) return;
  let idx = list.findIndex((t) => t.id === APP.curId);
  /* 刚进房间、还在等当前歌传过来时，按「未来要播的那首」来缓冲 */
  if (APP.pendingTarget) {
    /* 对方长时间无响应已降级为单机：不再干等这首传过来 */
    if (APP.peerDead) { renderNextUp(); return; }
    const pid = localId(APP.pendingTarget.trk);
    const pi = list.findIndex((t) => t.id === pid);
    if (pi >= 0) { idx = pi; }
    else if (!APP.curId && Date.now() - (APP.pendTs || 0) < 8000) {
      /* 歌单还没把这首同步过来：先别乱猜去下第一首，等它进列表再拉 */
      return;
    }
  }
  if (idx < 0) idx = 0;
  /* 缓冲跟着播放顺序走：当前 + 往后 PREF_AHEAD 首（随机时就是随机那套顺序），
     再按累计大小砍尾巴。绝不整单拉 —— 整单拉会把对方带宽和本机内存一次吃干。 */
  const need = prefWindow(list, idx);
  need.forEach((t) => {
    if (!t || t.url) return;
    /* 自己列表里有同一个文件就接过来，然后统一走 prepareTrack */
    if (adoptLocal(t) && t.url) { warmTrack(t); return; }
    prepareTrack(t);
  });
  /* 顺序一变（切随机 / 切回顺序 / 切歌 / 改队列）：把已经发出去、现在不再靠前的
     「要歌」请求收回来，别让对方继续为它排队占带宽 */
  try { refreshAheadOrder(); } catch (e) {}
  warmNextTrack();
  renderNextUp();
}

/* 播放顺序变化后的收尾：撤回不靠前的要歌请求，并让传歌队列按新顺序重排 */
function refreshAheadOrder() {
  const keep = new Set();
  if (APP.curId) keep.add(localId(APP.curId));
  /* 和 prefWindow 保持同一个窗口（当前 + 往后 PREF_AHEAD 首）：
     别把「马上要播的那几首」的请求误撤回，也别留下窗口外的旧请求继续占带宽 */
  playPlan(PREF_AHEAD).forEach((t) => keep.add(localId(t.id)));
  Object.keys(APP.needTimers || {}).forEach((k) => {
    if (!keep.has(k.split("|")[0])) { clearTimeout(APP.needTimers[k]); delete APP.needTimers[k]; }
  });
  try { resortSendQueue(); } catch (e) {}
}

/* 播放顺序一变（切随机 / 切回顺序 / 单曲循环 / 切歌 / 队列增删改序）就调这里：
   缓冲顺序和传歌顺序一起重算，正在传的那首如果不再靠前会在块边界让路。
   以前顺序只在「加歌单那一刻」定死，用户中途切随机完全不影响传输，随机就成了摆设。 */
function onPlayOrderChanged() {
  try { refreshAheadOrder(); } catch (e) {}
  try { ensureBuffer(); } catch (e) {}
}

/* 下一首的封面、歌词、音频缓冲都先备好，切过去直接出声 */
function warmNextTrack() {
  const nx = peekNext();
  if (!nx || nx.id === APP.curId) return;
  queueCover(nx, true);
  autoLyric(nx, true);
  prepareTrack(nx).then(() => renderNextUp());
}

/* 用户自己按了暂停/换了歌：取消「等下一首准备好就自动播」 */
function cancelPendingNext() {
  if (APP.pendWaitTimer) { clearInterval(APP.pendWaitTimer); APP.pendWaitTimer = null; }
  APP.pendWaitId = "";
  APP.pendPlayId = "";
}

/* 下一首还没准备好时：排队等它，好了自动接着播，绝不直接停下假装「播完了」 */
function waitPlayable(id) {
  /* 已经在等同一首了就直接复用：看门狗每 15 秒会重新走一遍 onTrackEnded →
     playWhenReady → waitPlayable，如果每次都把计时清零，25 秒的超时就永远到不了，
     表现是这首歌永远卡在末尾。 */
  if (APP.pendWaitTimer && APP.pendWaitId === id) return;
  if (APP.pendWaitTimer) clearInterval(APP.pendWaitTimer);
  APP.pendWaitId = id;
  const started = Date.now();
  /* 后台读文件慢一倍不止，等太久用户那边就是「歌放完了没声了」；
     25 秒还没好就先放手，交给看门狗 15 秒后再试一轮，别一条道走到黑 */
  const limit = document.hidden ? 25000 : 60000;
  let retried = 0;
  APP.pendWaitTimer = setIntervalNative(() => {
    const t = findTrack(id);
    if (!t || APP.pendPlayId !== id) {
      clearInterval(APP.pendWaitTimer);
      APP.pendWaitTimer = null;
      APP.pendWaitId = "";
      return;
    }
    if (t.url) {
      clearInterval(APP.pendWaitTimer);
      APP.pendWaitTimer = null;
      APP.pendWaitId = "";
      APP.pendPlayId = "";
      selectTrack(id, true, true);   /* 自动接歌：别重排队列 */
      return;
    }
    /* 光盯着没意义：每 5 秒再催一次读文件。
       prepareTrack 内部有 3 次重试，但后台第一次读经常全军覆没，
       过一个周期再叫一次往往就成了（这正是「有时能切有时不能」的来源）。 */
    const now = Date.now();
    if (now - started > retried * 5000 + 4000) {
      retried++;
      try { prepareTrack(t).catch(() => {}); } catch (e) {}
    }
    if (now - started > limit) {
      clearInterval(APP.pendWaitTimer);
      APP.pendWaitTimer = null;
      APP.pendWaitId = "";
      APP.pendPlayId = "";
      /* 放开判重钥匙：这一轮确实没接上，让看门狗过一会儿再试，不然就永远停在末尾了 */
      APP._endDoneN = -1;
      APP._endTryTs = 0;
      BGSTAT.fail = (BGSTAT.fail || 0) + 1;
      bgNote("等文件超时");
      hint("「" + (t.name || "下一首") + "」还是没准备好，检查一下文件是否还在手机里", 6000);
    }
  }, 300);
}

/* 统一的「准备好了就播」：单机引用歌、多人还没传完的歌都走这里 */
function playWhenReady(t, why) {
  if (!t) return false;
  APP.wantPlaying = true;
  if (t.url) {
    selectTrack(t.id, true, true);
    return true;
  }
  const id = t.id;
  APP.pendPlayId = id;
  /* 读文件 / 收文件一有结果就立刻接歌，不再靠 300ms 轮询：
     锁屏或切到后台时 WebView 会把定时器压到几乎不跑，轮询会让下一首一直不开始 */
  prepareTrack(t).then((ok) => {
    if (APP.pendPlayId !== id || !t.url) return;   // 期间用户自己切歌了 / 还没读出来
    APP.pendPlayId = "";
    if (APP.pendWaitTimer) { clearInterval(APP.pendWaitTimer); APP.pendWaitTimer = null; }
    selectTrack(id, true, true);
  }).catch(() => {});
  requestTrackFile(id, t.owner || "");
  if (why) hint(why, 4000);
  waitPlayable(id);
  return false;
}

/* 下一首是谁（显示用，也用于提前缓冲）：顺序 / 随机 / 单曲循环都算上 */
function peekNext() {
  const list = activeTracks();
  if (!list.length) return null;
  if (APP.repeat === 2) return findTrack(APP.curId) || list[0] || null;
  if (APP.shuffle) return shuffleNeighbor(1, list);
  const i = list.findIndex((t) => t.id === APP.curId);
  if (i < 0) return list[0] || null;
  const n = list[i + 1];
  if (n) return n;
  return APP.repeat === 1 ? list[0] || null : null;
}

/* 一首歌现在到底算什么状态：只有真拿到可播地址（url）才算「已就绪」。
   引用歌（本机文件、还没读进内存）是随时能读的正常状态，不是「准备中」——
   以前这里一律显示「准备中」，歌单里几十首引用歌就永远停在准备中，看着像卡死。 */
function trackStateText(t) {
  if (!t) return "";
  if (t.relayUrl) return "走服务器中转";
  if (t.url) return "已就绪";
  if (t.state === "recv") return "接收中 " + (t.pct || 0) + "%";
  if (t.state === "waiting") return "等对方发送";
  if (t.state === "sending") return "发送中 " + (t.pct || 0) + "%";
  if (t.state === "relay") return "上传中转 " + (t.pct || 0) + "%";
  if (t.missing) return "引用失效 · 需重选";
  if (t.ref) return PREP[t.id] ? "读取中…" : "本机文件 · 播放时读取";
  return "还没传到本机";
}
/* 真的在准备（内存里有 PREP 任务）才算忙碌；引用歌只是「还没读」，别当成卡住 */
function trackStateBusy(t) {
  if (!t) return false;
  if (t.url) return false;
  if (t.ref) return !!PREP[t.id] || !!t.missing;
  return true;
}

function renderNextUp() {
  const box = $("#nextUp"), nm = $("#nextUpName"), st = $("#nextUpState");
  if (!box) return;
  const cur = findTrack(APP.curId);
  const nx = cur ? peekNext() : null;
  if (!nx) { box.classList.add("hidden"); return; }
  box.classList.remove("hidden");
  nm.textContent = biPretty(nx.name);
  let s;
  if (APP.repeat === 2) s = "单曲循环";
  else if (nx.url) {
    if (WARM.el && WARM.url === nx.url && WARM.el.readyState >= 2) s = "已缓冲";
    else s = "已就绪";
  }
  else s = trackStateText(nx);
  st.textContent = s;
  st.style.color = APP.repeat === 2 ? "var(--sub)"
    : nx.url ? "var(--ok)"
    : trackStateBusy(nx) ? "var(--warn)" : "var(--sub)";
}

/* ---------- 播放队列：手动上移 / 下移 / 移除后面的歌 ---------- */
function upcomingList() {
  const list = activeTracks();
  if (!list.length) return [];
  if (APP.shuffle) {
    const perm = shuffleOrder(list);
    const cur = list.find((t) => t.id === APP.curId);
    const i = cur ? perm.indexOf(trackKey(cur)) : -1;
    const out = [];
    for (let n = 1; n <= perm.length; n++) {
      const key = perm[(i + n + perm.length) % perm.length];
      if (cur && key === trackKey(cur)) continue;
      const t = list.find((x) => trackKey(x) === key);
      if (t) out.push(t);
    }
    return out;
  }
  const i = list.findIndex((t) => t.id === APP.curId);
  return list.slice(i >= 0 ? i + 1 : 0);
}
function soloQueueIds() {
  if (!APP.playQ || !APP.playQ.length) {
    if (!APP.playQOn) APP.playQ = activeTracks().map((t) => t.id);
  }
  return APP.playQ || [];
}
/* ===== 队列虚拟滚动（v1.30.0） =====
   以前队列超过 1200 首会退回分批，底部冒出「加载更多（还有 N 首）」，点一次只加 60 首，
   想看最后一首得连点十几次。现在和歌单列表一样按可视窗口渲染：
   所有歌都算进总高度（上下用占位层撑开），只有看得见的那些才真正建 DOM。
   行高不写死：拿实际渲染出来的第一行量，抽屉和播放页两处各记一份。 */
const QVIRT_MIN = 300;
const QVIRT = { on: false, h: {} };
/* 抽屉是外层 .sheetBody 滚；播放页歌单页签是自己滚（#ptabSongs .playlist 设了 overflow） */
function qScrollBox(el) {
  if (!el) return null;
  const sheet = el.closest ? el.closest(".sheet") : null;
  if (sheet) return { box: sheet.querySelector(".sheetBody"), self: false };
  try {
    if (/(auto|scroll)/.test(getComputedStyle(el).overflowY)) return { box: el, self: true };
  } catch (e) {}
  return null;
}
function qRowH(el) {
  if (!el) return 0;
  if (QVIRT.h[el.id]) return QVIRT.h[el.id];
  const row = el.querySelector(".plItem");
  if (!row) return 0;
  const cs = getComputedStyle(el);
  const gap = parseFloat(cs.rowGap || cs.gap || "0") || 0;
  const h = row.getBoundingClientRect().height + gap;
  if (h > 30) QVIRT.h[el.id] = h;
  return QVIRT.h[el.id] || 0;
}
/* 随机播放时列表顶上多一条说明，算偏移要把它扣掉 */
function qNoteH() { return APP.shuffle ? 34 : 0; }
function qSlice(list, el) {
  const total = list.length;
  const sc = qScrollBox(el);
  if (!el || !sc || total <= QVIRT_MIN) return { shown: list, virt: null };
  const rh = qRowH(el) || 68;
  const box = sc.box;
  /* 列表顶部相对「滚动内容顶部」已经滚出去多远 */
  const base = sc.self ? 0
    : (el.getBoundingClientRect().top - box.getBoundingClientRect().top + box.scrollTop);
  const rel = Math.max(0, box.scrollTop - base - qNoteH());
  const vh = box.clientHeight || 640;
  const over = 10;
  let start = Math.max(0, Math.floor(rel / rh) - over);
  let end = Math.min(total, Math.ceil((rel + vh) / rh) + over);
  if (end - start < 30) end = Math.min(total, start + 30);
  return { shown: list.slice(start, end), virt: { start: start, end: end, total: total, rh: rh } };
}
function qGapHtml(h) {
  return h > 0 ? '<div class="virtGap" style="height:' + Math.round(h) + 'px"></div>' : "";
}
/* 队列只画「当前真在看」的那一份。
   以前抽屉和播放页歌单页签各写一遍同样的 HTML——实测每份 5~6ms，没看播放页时那份纯属白算；
   而且两份都带 data-qact，是「一次点击触发两次」那类 bug 的温床。 */
function qTargets() {
  const out = [];
  const qOpen = sheetOn("queue");
  if (qOpen && UI.queueList) out.push(UI.queueList);
  const ptab = $("#ptabQueueList");
  if (!qOpen && ptab && APP.ptab === "songs" &&
      !$("#ptabSongs").classList.contains("hidden") &&
      UI.cardPlayer && !UI.cardPlayer.classList.contains("hidden") &&
      ptab.getClientRects().length) out.push(ptab);
  return out;
}
function qRowHtml(t, idx) {
  const meta = [];
  if (t.dur) meta.push(fmtTime(t.dur));
  if (t.tag) meta.push("标签 " + t.tag);
  /* 状态单独放一个 span：读到文件/开始接收时只改这一小段文字，不重绘整张列表 */
  const stateTxt = trackStateText(t);
  /* 随机时序号 = 第几个播；不给排序按钮，免得拖了也没用 */
  const sortBtns = APP.shuffle ? ""
    : '<button class="miniBtn" data-qact="up" title="上移">↑</button>' +
      '<button class="miniBtn" data-qact="down" title="下移">↓</button>';
  return '<div class="plItem" data-id="' + t.id + '">' +
    '<div class="plIdx"' + (APP.shuffle ? ' title="随机后的第几首"' : ' title="按住上下拖动排序"') + '>' + idx + "</div>" + coverSlot(t) +
    '<div class="plMain"><div class="plName">' + esc(t.name) + "</div>" + noteHtml(t) +
    '<div class="plMeta">' + (meta.length ? esc(meta.join(" · ")) + " · " : "") +
      '<span class="qState" data-qst="' + t.id + '">' + esc(stateTxt) + "</span></div></div>" +
    sortBtns +
    '<button class="miniBtn del" data-qact="rm" title="从队列移除">✕</button></div>';
}
/* 第一次画的时候还没有行可以量，用的是默认行高；画完立刻量一次真值，
   差得多就把上下占位改过来，免得滚到后面窗口算偏、出现大片空白 */
function qFixRowH(el, virt) {
  const row = el.querySelector(".plItem");
  if (!row) return;
  const cs = getComputedStyle(el);
  const gap = parseFloat(cs.rowGap || cs.gap || "0") || 0;
  const real = row.getBoundingClientRect().height + gap;
  if (!(real > 30) || Math.abs(real - virt.rh) < 1.5) return;
  QVIRT.h[el.id] = real;
  const gaps = el.querySelectorAll(".virtGap");
  if (gaps.length === 2) {
    gaps[0].style.height = Math.round(virt.start * real) + "px";
    gaps[1].style.height = Math.round((virt.total - virt.end) * real) + "px";
  } else if (gaps.length === 1) {
    gaps[0].style.height = Math.round((virt.start ? virt.start : virt.total - virt.end) * real) + "px";
  }
}
function renderQueue() {
  /* 滚动重算时不重算数据源：activeTracks 是 O(n²)（每首都 findTrack 一遍），
     两千首的队列滚一下就是几百万次比较，手机上会明显掉帧 */
  const q = String(APP.qQuery || "").trim().toLowerCase();
  const pq = APP.playQ || [];
  const key = [APP.curId, pq.length, pq[0] || "", pq[pq.length - 1] || "",
    APP.shuffle ? 1 : 0, q, APP.mode, APP.playQOn ? 1 : 0].join("|");
  let all;
  if (APP._qKey === key && APP._qAll) {
    all = APP._qAll;
  } else {
    all = upcomingList();
    APP._qKey = key;
    APP._qAll = all;
  }
  const list = q
    ? all.filter((t) => (String(t.name || "") + " " + String(t.artist || "")).toLowerCase().indexOf(q) >= 0)
    : all;
  const countTxt = all.length
    ? (q ? list.length + " / " + all.length + " 首待播" : all.length + " 首待播")
    : (q ? "没有匹配的待播歌" : "后面没有歌了");
  if (UI.queueCount) UI.queueCount.textContent = countTxt;
  const pCount = $("#ptabQueueCount");
  if (pCount) pCount.textContent = countTxt;
  const cur = findTrack(APP.curId);
  const nowHtml = cur
    ? '<span class="qNowTag">正在播放</span><span class="qNowName">' + esc(cur.name) + "</span>" +
      '<span class="qNowMeta">' + (cur.dur ? fmtTime(cur.dur) : (audio.paused ? "已暂停" : "播放中")) + "</span>"
    : '<span class="qNowTag">未开始</span><span class="qNowName">点歌单里任意一首开始</span>';
  if (UI.queueNow) UI.queueNow.innerHTML = nowHtml;
  const pNow = $("#ptabQueueNow");
  if (pNow) pNow.innerHTML = nowHtml;
  /* 随机播放也照常列歌，只是顺序换成抽好的那套，并且不让手动上移/下移
     （以前这里整块换成「没法手动调」，结果切随机时列表没重绘，看到的还是原顺序） */
  const shNote = APP.shuffle
    ? '<div class="qNote"><span><b>随机播放中</b>，下面就是打乱后的顺序</span>' +
      '<button class="chip" data-qact="unshuffle" style="height:22px;font-size:11px;padding:0 8px">切回顺序</button></div>'
    : "";
  const targets = qTargets();
  /* 两份都没人看（比如人在首页）：先不画，等打开抽屉 / 切到歌单页签时再画 */
  if (!targets.length) { APP.qStale = true; QVIRT.on = false; return; }
  APP.qStale = false;
  QVIRT.on = false;
  if (!list.length) {
    const empty = shNote + '<div class="plEmpty">' +
      (q ? "没有匹配「" + esc(q) + "」的待播歌曲" : "后面没有歌了") + "</div>";
    targets.forEach((el) => { el.innerHTML = empty; });
    return;
  }
  targets.forEach((el) => {
    const pg = qSlice(list, el);
    if (pg.virt) QVIRT.on = true;
    const vst = pg.virt ? pg.virt.start : 0;
    const html = shNote +
      (pg.virt ? qGapHtml(pg.virt.start * pg.virt.rh) : "") +
      pg.shown.map((t, n) => qRowHtml(t, vst + n + 1)).join("") +
      (pg.virt ? qGapHtml((pg.virt.total - pg.virt.end) * pg.virt.rh) : "");
    el.innerHTML = html;
    scheduleCovers(pg.shown);
    if (pg.virt) qFixRowH(el, pg.virt);
  });
}
/* 拖动排序要把整条队列的 id 重新收集，虚拟滚动下只画了窗口内那些行——
   拖之前先把这一份全量铺开，收齐顺序后再回到窗口渲染 */
function renderQueueFull() {
  const all = upcomingList();
  const targets = qTargets();
  APP._qKey = "";
  targets.forEach((el) => {
    el.innerHTML = all.map((t, n) => qRowHtml(t, n + 1)).join("");
    scheduleCovers(all);
  });
  return all.length;
}

/* 队列滚动：只重算可视窗口（80ms 节流 + rAF 合并），数据源走 renderQueue 的缓存 */
(() => {
  const sheetBody = UI.sheetQueue ? UI.sheetQueue.querySelector(".sheetBody") : null;
  const ptab = $("#ptabQueueList");
  let lock = 0, raf = 0;
  const kick = () => {
    if (!QVIRT.on) return;
    if (Date.now() - lock < 80 || raf) return;
    lock = Date.now();
    raf = requestAnimationFrame(() => { raf = 0; renderQueue(); });
  };
  if (sheetBody) sheetBody.addEventListener("scroll", kick, { passive: true });
  if (ptab) ptab.addEventListener("scroll", kick, { passive: true });
})();
function openQueue() {
  /* 抽屉的 class 是在 openSheet 的 rAF 里加的：这里先开，
     渲染由 openSheet 那边在加完 class 后补一次，否则会被当成「没人看」跳过 */
  openSheet("queue");
}
/* 歌单每行的状态会自己变（读到文件、开始接收、引用失效）：只改文字，不动列表结构和滚动位置 */
function paintQueueStates() {
  document.querySelectorAll(".qState[data-qst]").forEach((el) => {
    const t = findTrack(el.dataset.qst);
    if (!t) return;
    const txt = trackStateText(t);
    if (el.textContent !== txt) el.textContent = txt;
  });
}
/* 播放页「播放 / 歌词 / 歌单」三页签：一页一屏，不再整页上下滑 */
const PTAB_IDS = { play: "ptabPlay", lyric: "ptabLyric", songs: "ptabSongs" };
function setPlayerTab(name) {
  if (!PTAB_IDS[name]) name = "play";
  APP.ptab = name;
  document.querySelectorAll("#playerTabs .ptab").forEach((b) => b.classList.toggle("on", b.dataset.ptab === name));
  Object.keys(PTAB_IDS).forEach((k) => {
    const el = $("#" + PTAB_IDS[k]);
    if (el) el.classList.toggle("hidden", k !== name);
  });
  if (name === "lyric") setTimeout(() => { try { updateLyric(true); } catch (e) {} }, 30);
  if (name === "songs") { try { renderQueue(); } catch (e) {} }
  try { renderBotBar(); } catch (e) {}
  try { renderMini(); } catch (e) {}
}
document.querySelectorAll("#playerTabs .ptab").forEach((b) => {
  b.onclick = () => { haptic("action"); setPlayerTab(b.dataset.ptab); };
});
if ($("#miniLyr")) $("#miniLyr").onclick = () => { haptic("action"); setPlayerTab("lyric"); };
if ($("#ptabOpenList")) $("#ptabOpenList").onclick = () => openSheet("list");
/* 连接页里明确的「退出这个房间」：不再只靠左上角那个小小的「‹ 首页」 */
if ($("#btnCancelJoin")) $("#btnCancelJoin").onclick = () => {
  try { haptic("action"); } catch (e) {}
  dropRoom();
  goHome();
  toast("已退出房间", 1800);
};
if ($("#ptabQueueClear")) $("#ptabQueueClear").onclick = () => { if (armClearButton($("#ptabQueueClear"))) queueClear(true); };

/* ===================== 歌单分享图片卡片 ===================== */
function shareCardList() {
  const list = APP.mode === "duet" ? (APP.tracks || []) : activeTracks();
  return (list || []).filter(Boolean).slice(0, 8);
}
function shareEllipsis(ctx, text, maxW) {
  let s = String(text == null ? "" : text);
  if (ctx.measureText(s).width <= maxW) return s;
  while (s.length > 1 && ctx.measureText(s + "…").width > maxW) s = s.slice(0, -1);
  return s + "…";
}
function shareRoundRect(ctx, x, y, w, h, r) {
  ctx.beginPath();
  ctx.moveTo(x + r, y);
  ctx.arcTo(x + w, y, x + w, y + h, r);
  ctx.arcTo(x + w, y + h, x, y + h, r);
  ctx.arcTo(x, y + h, x, y, r);
  ctx.arcTo(x, y, x + w, y, r);
  ctx.closePath();
}
function shareLoadCover(url) {
  return new Promise((res) => {
    if (!url) return res(null);
    const img = new Image();
    let done = false;
    const fin = (v) => { if (!done) { done = true; res(v); } };
    if (/^https?:/i.test(url)) img.crossOrigin = "anonymous";
    img.onload = () => fin(img);
    img.onerror = () => fin(null);
    try { img.src = url; } catch (e) { fin(null); }
    setTimeout(() => fin(null), 1500);
  });
}
async function buildShareCard() {
  const W = 1080, H = 1440, PAD = 80;
  const duet = APP.mode === "duet";
  const list = shareCardList();
  const cv = document.createElement("canvas");
  cv.width = W; cv.height = H;
  const ctx = cv.getContext("2d");
  let a1 = "#5b8cff", a2 = "#8a6bff";
  try { const a = lookAccent(); if (a) { a1 = a.c; a2 = a.c2; } } catch (e) {}

  const bg = ctx.createLinearGradient(0, 0, W, H);
  bg.addColorStop(0, "#14161f");
  bg.addColorStop(.55, "#1b1e2b");
  bg.addColorStop(1, "#101119");
  ctx.fillStyle = bg;
  ctx.fillRect(0, 0, W, H);
  const glow = ctx.createRadialGradient(W * .2, 0, 0, W * .2, 0, W * .95);
  glow.addColorStop(0, a1 + "59");
  glow.addColorStop(1, "rgba(0,0,0,0)");
  ctx.fillStyle = glow;
  ctx.fillRect(0, 0, W, H);

  shareRoundRect(ctx, 48, 64, W - 96, H - 128, 44);
  ctx.fillStyle = "rgba(255,255,255,.055)";
  ctx.fill();
  ctx.strokeStyle = "rgba(255,255,255,.1)";
  ctx.lineWidth = 2;
  ctx.stroke();

  /* 顶部：标签 + 标题 + 元信息，右侧封面 */
  const coverSize = 230, coverX = W - PAD - coverSize, coverY = 120;
  shareRoundRect(ctx, PAD, 128, 168, 48, 24);
  const pill = ctx.createLinearGradient(PAD, 0, PAD + 168, 0);
  pill.addColorStop(0, a1);
  pill.addColorStop(1, a2);
  ctx.fillStyle = pill;
  ctx.fill();
  ctx.fillStyle = "#fff";
  ctx.font = "600 24px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.textAlign = "center";
  ctx.fillText(duet ? "一起听" : "我的歌单", PAD + 84, 160);
  ctx.textAlign = "left";

  ctx.fillStyle = "#f2f3fa";
  ctx.font = "700 62px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText(shareEllipsis(ctx, duet ? "一起听 · 歌单" : "我的歌单", W - PAD * 2 - coverSize - 28), PAD, 268);

  ctx.fillStyle = "#a7adc4";
  ctx.font = "400 28px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  const meta = [];
  if (duet && APP.room) meta.push("房间 " + APP.room);
  meta.push(memberCount() + " 人");
  meta.push(list.length ? "共 " + (APP.mode === "duet" ? APP.tracks.length : list.length) + " 首" : "空歌单");
  ctx.fillText(meta.join(" · "), PAD, 322);
  const d = new Date();
  ctx.fillStyle = "#7f869e";
  ctx.font = "400 24px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText("生成于 " + d.getFullYear() + "." + String(d.getMonth() + 1).padStart(2, "0") + "." +
    String(d.getDate()).padStart(2, "0"), PAD, 370);

  /* 首曲封面（拿不到就跳过，不影响导出） */
  const img = await shareLoadCover(list[0] && list[0].coverUrl);
  if (img) {
    const s = Math.max(coverSize / img.width, coverSize / img.height);
    const dw = img.width * s, dh = img.height * s;
    ctx.save();
    shareRoundRect(ctx, coverX, coverY, coverSize, coverSize, 28);
    ctx.clip();
    ctx.drawImage(img, coverX + (coverSize - dw) / 2, coverY + (coverSize - dh) / 2, dw, dh);
    ctx.restore();
    ctx.strokeStyle = "rgba(255,255,255,.14)";
    ctx.lineWidth = 2;
    shareRoundRect(ctx, coverX, coverY, coverSize, coverSize, 28);
    ctx.stroke();
  }

  /* 分隔线 + 列表标题 */
  ctx.strokeStyle = "rgba(255,255,255,.1)";
  ctx.lineWidth = 2;
  ctx.beginPath();
  ctx.moveTo(PAD, 438);
  ctx.lineTo(W - PAD, 438);
  ctx.stroke();
  ctx.fillStyle = "#a7adc4";
  ctx.font = "600 26px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText("歌单内容", PAD, 500);

  const rows = list.length ? list : [];
  const rowTop = 548, rowH = 86;
  if (!rows.length) {
    ctx.fillStyle = "#7f869e";
    ctx.font = "400 30px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
    ctx.fillText("还没有添加歌曲", PAD, rowTop + 40);
  }
  rows.forEach((t, i) => {
    const y = rowTop + i * rowH;
    ctx.fillStyle = a1;
    ctx.font = "700 30px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
    ctx.textAlign = "right";
    ctx.fillText(String(i + 1).padStart(2, "0"), PAD + 52, y + 40);
    ctx.textAlign = "left";
    ctx.fillStyle = "#e9eaf2";
    ctx.font = "500 34px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
    ctx.fillText(shareEllipsis(ctx, t.name || "未命名", 640), PAD + 84, y + 40);
    if (t.dur) {
      ctx.fillStyle = "#8b92a8";
      ctx.font = "400 26px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
      ctx.textAlign = "right";
      ctx.fillText(fmtTime(t.dur), W - PAD, y + 40);
      ctx.textAlign = "left";
    }
    if (i < rows.length - 1) {
      ctx.strokeStyle = "rgba(255,255,255,.06)";
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(PAD + 84, y + 64);
      ctx.lineTo(W - PAD, y + 64);
      ctx.stroke();
    }
  });

  /* 底部品牌 */
  ctx.strokeStyle = "rgba(255,255,255,.08)";
  ctx.lineWidth = 2;
  ctx.beginPath();
  ctx.moveTo(PAD, H - 190);
  ctx.lineTo(W - PAD, H - 190);
  ctx.stroke();
  ctx.fillStyle = "#e9eaf2";
  ctx.font = "600 30px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText("一起听", PAD, H - 120);
  ctx.fillStyle = "#7f869e";
  ctx.font = "400 24px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.textAlign = "right";
  ctx.fillText("双人同步播放器 · 边听边聊", W - PAD, H - 120);
  ctx.textAlign = "left";
  return cv.toDataURL("image/png");
}

/* ---------- 歌词海报：封面 + 歌名 + 当前几句歌词 ---------- */
function posterLyricLines(t, maxN) {
  const n = maxN || 5;
  const out = { lines: [], cur: -1 };
  if (!t) return out;
  if (Array.isArray(t.lrc) && t.lrc.length) {
    const now = audio.currentTime - (APP.lrcOff || 0);
    let idx = 0;
    for (let i = 0; i < t.lrc.length; i++) { if (t.lrc[i].t <= now + 0.05) idx = i; }
    const start = Math.max(0, Math.min(idx - 1, t.lrc.length - n));
    const curText = String((t.lrc[idx] && t.lrc[idx].text) || "").trim();
    const arr = [];
    for (let i = start; i < Math.min(t.lrc.length, start + n); i++) {
      const s = String(t.lrc[i].text || "").trim();
      if (s) arr.push(s);
    }
    out.lines = arr.slice(0, n);
    out.cur = curText ? out.lines.indexOf(curText) : -1;
    return out;
  }
  if (t.lrcText) {
    out.lines = String(t.lrcText).split(/\r?\n/).map((s) => s.trim()).filter(Boolean).slice(0, n);
  }
  return out;
}
/* 三种模板：0 经典（模糊封面）｜1 胶片（整幅照片 + 齿孔）｜2 极简（大字歌词） */
function posterTplSafe() {
  const n = Number(APP.posterTpl) || 0;
  return n === 1 || n === 2 ? n : 0;
}
function posterTplLabel(n) {
  return n === 1 ? "胶片" : n === 2 ? "极简" : "经典";
}
async function buildLyricPoster() {
  const tpl = posterTplSafe();
  if (tpl === 1) return posterFilm();
  if (tpl === 2) return posterMinimal();
  return posterClassic();
}
async function posterClassic() {
  const t = findTrack(APP.curId);
  if (!t) return "";
  const W = 1080, H = 1440, PAD = 80;
  const cv = document.createElement("canvas");
  cv.width = W; cv.height = H;
  const ctx = cv.getContext("2d");
  let a1 = "#5b8cff", a2 = "#8a6bff";
  try { const a = lookAccent(); if (a) { a1 = a.c; a2 = a.c2; } } catch (e) {}

  const bg = ctx.createLinearGradient(0, 0, W, H);
  bg.addColorStop(0, "#14161f");
  bg.addColorStop(.55, "#1b1e2b");
  bg.addColorStop(1, "#101119");
  ctx.fillStyle = bg;
  ctx.fillRect(0, 0, W, H);

  /* 封面放大模糊做整张背景 */
  const cover = await shareLoadCover(t.coverUrl);
  if (cover) {
    ctx.save();
    try { ctx.filter = "blur(46px) brightness(.52)"; } catch (e) {}
    const s = Math.max(W / cover.width, H / cover.height);
    const dw = cover.width * s, dh = cover.height * s;
    ctx.drawImage(cover, (W - dw) / 2, (H - dh) / 2, dw, dh);
    ctx.restore();
  }
  const shade = ctx.createLinearGradient(0, 0, 0, H);
  shade.addColorStop(0, "rgba(10,11,17,.55)");
  shade.addColorStop(.45, "rgba(10,11,17,.35)");
  shade.addColorStop(1, "rgba(8,9,14,.88)");
  ctx.fillStyle = shade;
  ctx.fillRect(0, 0, W, H);

  /* 顶部小标签 */
  shareRoundRect(ctx, PAD, 112, 168, 48, 24);
  const pill = ctx.createLinearGradient(PAD, 0, PAD + 168, 0);
  pill.addColorStop(0, a1);
  pill.addColorStop(1, a2);
  ctx.fillStyle = pill;
  ctx.fill();
  ctx.fillStyle = "#fff";
  ctx.font = "600 24px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.textAlign = "center";
  ctx.fillText("歌词海报", PAD + 84, 144);
  ctx.textAlign = "left";

  /* 封面小图 */
  if (cover) {
    const cs = 160, cx = W - PAD - cs, cy = 96;
    const s2 = Math.max(cs / cover.width, cs / cover.height);
    ctx.save();
    shareRoundRect(ctx, cx, cy, cs, cs, 24);
    ctx.clip();
    ctx.drawImage(cover, cx + (cs - cover.width * s2) / 2, cy + (cs - cover.height * s2) / 2,
      cover.width * s2, cover.height * s2);
    ctx.restore();
    ctx.strokeStyle = "rgba(255,255,255,.35)";
    ctx.lineWidth = 2;
    shareRoundRect(ctx, cx, cy, cs, cs, 24);
    ctx.stroke();
  }

  /* 歌名 / 歌手 */
  ctx.fillStyle = "#f7f8fd";
  ctx.font = "700 64px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText(shareEllipsis(ctx, t.name || "未命名", W - PAD * 2 - 190), PAD, 300);
  ctx.fillStyle = "rgba(255,255,255,.68)";
  ctx.font = "400 30px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText(shareEllipsis(ctx, t.coverArtist || t.artist || (APP.mode === "duet" ? "一起听" : "单机听歌"), W - PAD * 2 - 190), PAD, 352);

  /* 歌词区 */
  const lyr = posterLyricLines(t, 6);
  const top = 520, lineH = 92;
  ctx.textAlign = "center";
  if (!lyr.lines.length) {
    ctx.fillStyle = "rgba(255,255,255,.5)";
    ctx.font = "400 36px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
    ctx.fillText("这首歌还没有歌词", W / 2, top + 40);
    ctx.font = "400 26px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
    ctx.fillStyle = "rgba(255,255,255,.32)";
    ctx.fillText("在「歌词」页点「找歌词」或「加歌词」", W / 2, top + 96);
  } else {
    lyr.lines.forEach((line, i) => {
      const on = i === lyr.cur;
      ctx.fillStyle = on ? "#ffffff" : "rgba(255,255,255,.42)";
      ctx.font = (on ? "700 " : "400 ") + (on ? 48 : 40) + "px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
      ctx.fillText(shareEllipsis(ctx, line, W - PAD * 2), W / 2, top + i * lineH);
      if (on) {
        const w = Math.min(ctx.measureText(line).width, W - PAD * 2);
        const grad = ctx.createLinearGradient(W / 2 - w / 2, 0, W / 2 + w / 2, 0);
        grad.addColorStop(0, a1);
        grad.addColorStop(1, a2);
        ctx.fillStyle = grad;
        ctx.fillRect(W / 2 - 36, top + i * lineH + 22, 72, 4);
      }
    });
  }
  ctx.textAlign = "left";

  /* 底部品牌 */
  ctx.strokeStyle = "rgba(255,255,255,.14)";
  ctx.lineWidth = 2;
  ctx.beginPath();
  ctx.moveTo(PAD, H - 190);
  ctx.lineTo(W - PAD, H - 190);
  ctx.stroke();
  ctx.fillStyle = "#f2f3fa";
  ctx.font = "600 32px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText("一起听", PAD, H - 116);
  const d = new Date();
  ctx.fillStyle = "rgba(255,255,255,.5)";
  ctx.font = "400 24px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.textAlign = "right";
  ctx.fillText(d.getFullYear() + "." + String(d.getMonth() + 1).padStart(2, "0") + "." +
    String(d.getDate()).padStart(2, "0") + " · 双人同步播放器", W - PAD, H - 116);
  ctx.textAlign = "left";
  return cv.toDataURL("image/png");
}
/* 模板 1：胶片 —— 整幅封面 + 上下齿孔 + 底部歌词 */
async function posterFilm() {
  const t = findTrack(APP.curId);
  if (!t) return "";
  const W = 1080, H = 1440, PAD = 76;
  const cv = document.createElement("canvas");
  cv.width = W; cv.height = H;
  const ctx = cv.getContext("2d");
  let a1 = "#5b8cff", a2 = "#8a6bff";
  try { const a = lookAccent(); if (a) { a1 = a.c; a2 = a.c2; } } catch (e) {}

  ctx.fillStyle = "#07080c";
  ctx.fillRect(0, 0, W, H);

  /* 顶部：胶片规格 + 日期 */
  ctx.textAlign = "left";
  ctx.fillStyle = "rgba(255,255,255,.55)";
  ctx.font = "600 24px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText("FILM · 35mm", PAD, 92);
  const d = new Date();
  const dstr = d.getFullYear() + "." + String(d.getMonth() + 1).padStart(2, "0") + "." +
    String(d.getDate()).padStart(2, "0");
  ctx.textAlign = "right";
  ctx.fillText(dstr, W - PAD, 92);

  /* 照片区 */
  const mx = 58, my = 146, pw = W - mx * 2, ph = 790;
  const cover = await shareLoadCover(t.coverUrl);
  ctx.save();
  shareRoundRect(ctx, mx, my, pw, ph, 10);
  ctx.clip();
  if (cover) {
    const s = Math.max(pw / cover.width, ph / cover.height);
    ctx.drawImage(cover, mx + (pw - cover.width * s) / 2, my + (ph - cover.height * s) / 2,
      cover.width * s, cover.height * s);
  } else {
    const g = ctx.createLinearGradient(mx, my, mx + pw, my + ph);
    g.addColorStop(0, a1);
    g.addColorStop(1, a2);
    ctx.fillStyle = g;
    ctx.fillRect(mx, my, pw, ph);
  }
  ctx.restore();

  /* 齿孔：上下各一排，用背景色打出来 */
  const hole = 26, gap = 46;
  ctx.fillStyle = "#07080c";
  for (let x = mx + 6; x < mx + pw - hole; x += gap) {
    shareRoundRect(ctx, x, my - 36, hole, 20, 5); ctx.fill();
    shareRoundRect(ctx, x, my + ph + 16, hole, 20, 5); ctx.fill();
  }

  /* 底部歌词 */
  const lyr = posterLyricLines(t, 4);
  const top = my + ph + 118, lineH = 74;
  ctx.textAlign = "center";
  if (!lyr.lines.length) {
    ctx.fillStyle = "rgba(255,255,255,.42)";
    ctx.font = "400 34px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
    ctx.fillText("这首歌还没有歌词", W / 2, top);
  } else {
    lyr.lines.forEach((line, i) => {
      const on = i === lyr.cur;
      ctx.fillStyle = on ? "#ffffff" : "rgba(255,255,255,.38)";
      ctx.font = (on ? "600 " : "400 ") + (on ? 44 : 36) + "px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
      ctx.fillText(shareEllipsis(ctx, line, W - PAD * 2 - 20), W / 2, top + i * lineH);
    });
  }
  ctx.textAlign = "left";

  /* 底部：歌名 + 品牌 */
  const fy = H - 86;
  ctx.strokeStyle = "rgba(255,255,255,.14)";
  ctx.lineWidth = 2;
  ctx.beginPath();
  ctx.moveTo(PAD, fy - 62);
  ctx.lineTo(W - PAD, fy - 62);
  ctx.stroke();
  ctx.fillStyle = "#f2f3fa";
  ctx.font = "600 32px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText(shareEllipsis(ctx, t.name || "未命名", W - PAD * 2 - 200), PAD, fy);
  ctx.textAlign = "right";
  ctx.fillStyle = "rgba(255,255,255,.45)";
  ctx.font = "400 24px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText("一起听 · 胶片", W - PAD, fy);
  ctx.textAlign = "left";
  return cv.toDataURL("image/png");
}

/* 模板 2：极简 —— 大字歌词居中，底部一首歌的落款 */
async function posterMinimal() {
  const t = findTrack(APP.curId);
  if (!t) return "";
  const W = 1080, H = 1440, PAD = 96;
  const cv = document.createElement("canvas");
  cv.width = W; cv.height = H;
  const ctx = cv.getContext("2d");
  let a1 = "#5b8cff", a2 = "#8a6bff";
  try { const a = lookAccent(); if (a) { a1 = a.c; a2 = a.c2; } } catch (e) {}

  ctx.fillStyle = "#0c0e14";
  ctx.fillRect(0, 0, W, H);
  /* 两团柔光，颜色跟着强调色走 */
  const glow = (x, y, r, c) => {
    const g = ctx.createRadialGradient(x, y, 0, x, y, r);
    g.addColorStop(0, c);
    g.addColorStop(1, "rgba(0,0,0,0)");
    ctx.fillStyle = g;
    ctx.fillRect(0, 0, W, H);
  };
  ctx.save();
  try { ctx.globalAlpha = 0.32; } catch (e) {}
  glow(W * 0.18, H * 0.16, 620, a1);
  glow(W * 0.88, H * 0.86, 680, a2);
  ctx.restore();

  /* 引号 */
  ctx.fillStyle = "rgba(255,255,255,.14)";
  ctx.font = "700 200px Georgia,serif";
  ctx.fillText("“", PAD - 6, 330);

  /* 歌词 */
  const lyr = posterLyricLines(t, 5);
  const top = 560, lineH = 118;
  ctx.textAlign = "center";
  if (!lyr.lines.length) {
    ctx.fillStyle = "rgba(255,255,255,.45)";
    ctx.font = "400 40px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
    ctx.fillText("这首歌还没有歌词", W / 2, top);
    ctx.font = "400 28px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
    ctx.fillStyle = "rgba(255,255,255,.28)";
    ctx.fillText("在「歌词」页点「找歌词」或「加歌词」", W / 2, top + 70);
  } else {
    lyr.lines.forEach((line, i) => {
      const on = i === lyr.cur;
      ctx.fillStyle = on ? "#ffffff" : "rgba(255,255,255,.36)";
      ctx.font = (on ? "700 " : "400 ") + (on ? 60 : 48) + "px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
      ctx.fillText(shareEllipsis(ctx, line, W - PAD * 2), W / 2, top + i * lineH);
    });
  }

  /* 落款：一条强调色短线 + 歌名 / 歌手 */
  const by = H - 190;
  const bar = ctx.createLinearGradient(W / 2 - 60, 0, W / 2 + 60, 0);
  bar.addColorStop(0, a1);
  bar.addColorStop(1, a2);
  ctx.fillStyle = bar;
  ctx.fillRect(W / 2 - 60, by, 120, 4);
  ctx.fillStyle = "#f5f6fb";
  ctx.font = "600 34px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText(shareEllipsis(ctx, t.name || "未命名", W - PAD * 2), W / 2, by + 66);
  ctx.fillStyle = "rgba(255,255,255,.42)";
  ctx.font = "400 26px -apple-system,PingFang SC,Microsoft YaHei,sans-serif";
  ctx.fillText(shareEllipsis(ctx, t.artist || t.coverArtist || "一起听", W - PAD * 2), W / 2, by + 112);
  ctx.textAlign = "left";
  return cv.toDataURL("image/png");
}
function syncPosterChips() {
  const box = $("#posterTplChips");
  if (!box) return;
  box.classList.toggle("hidden", APP.shareKind !== "lrc");
  Array.prototype.forEach.call(box.querySelectorAll("[data-pt]"), (b) => {
    b.classList.toggle("on", Number(b.getAttribute("data-pt")) === posterTplSafe());
  });
}
function rebuildLyricPoster() {
  if (APP.shareKind !== "lrc") return;
  APP.shareCard = "";
  buildLyricPoster().then((url) => {
    APP.shareCard = url;
    if (UI.shareImg) UI.shareImg.src = url;
  }).catch(() => toast("生成歌词海报失败，请重试"));
}
function openLyricPoster() {
  const t = findTrack(APP.curId);
  if (!t) { toast("先放一首歌，再生成歌词海报"); return; }
  APP.shareCard = "";
  APP.shareKind = "lrc";
  if (UI.shareImg) UI.shareImg.removeAttribute("src");
  openSheet("share");
  syncPosterChips();
  buildLyricPoster().then((url) => {
    APP.shareCard = url;
    if (UI.shareImg) UI.shareImg.src = url;
  }).catch(() => toast("生成歌词海报失败，请重试"));
}
function openShareCard() {
  const list = shareCardList();
  if (!list.length) { toast("歌单里还没有歌，先加几首再生成卡片"); return; }
  APP.shareCard = "";
  APP.shareKind = "pl";
  if (UI.shareImg) UI.shareImg.removeAttribute("src");
  openSheet("share");
  syncPosterChips();
  buildShareCard().then((url) => {
    APP.shareCard = url;
    if (UI.shareImg) UI.shareImg.src = url;
  }).catch(() => toast("生成分享卡片失败，请重试"));
}
function saveShareCard() {
  const url = APP.shareCard || (UI.shareImg && UI.shareImg.getAttribute("src")) || "";
  if (url.indexOf("data:image") !== 0) { toast("卡片还没生成好，稍等一下"); return; }
  const d = new Date();
  const kind = APP.shareKind === "lrc" ? "歌词海报" : "歌单";
  const name = "一起听-" + kind + "-" + d.getFullYear() + String(d.getMonth() + 1).padStart(2, "0") +
    String(d.getDate()).padStart(2, "0") + ".png";
  try {
    const bin = atob(url.split(",")[1] || "");
    const u8 = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) u8[i] = bin.charCodeAt(i);
    const file = new File([new Blob([u8], { type: "image/png" })], name, { type: "image/png" });
    if (navigator.canShare && navigator.share && navigator.canShare({ files: [file] })) {
      navigator.share({ files: [file], title: "一起听 · " + kind }).catch(() => {});
      return;
    }
  } catch (e) {}
  try {
    const a = document.createElement("a");
    a.href = url;
    a.download = name;
    document.body.appendChild(a);
    a.click();
    a.remove();
    toast("已开始下载；看不到的话长按图片保存");
  } catch (e) {
    toast("当前环境不能直接保存，长按图片存到相册");
  }
}
function queueMove(id, dir) {
  const up = upcomingList();
  const i = up.findIndex((t) => t.id === id);
  if (i < 0) return;
  if (dir < 0 && i === 0) return;   // 第一首待播再往前就压到正在播的歌了
  if (APP.mode === "solo") {
    const ids = soloQueueIds();
    const j = ids.indexOf(id);
    const k = j + dir;
    if (j < 0 || k < 0 || k >= ids.length) return;
    const tmp = ids[j]; ids[j] = ids[k]; ids[k] = tmp;
    renderPlaylist();
  } else {
    moveTrack(id, dir);
  }
  renderQueue();
  /* 手动调了先后：缓冲/传输跟着换序 */
  try { onPlayOrderChanged(); } catch (e) {}
}
function queueRemove(id) {
  if (APP.mode === "solo") {
    const ids = soloQueueIds();
    const j = ids.indexOf(id);
    if (j < 0) return;
    ids.splice(j, 1);
    renderPlaylist();
    renderQueue();
    try { onPlayOrderChanged(); } catch (e) {}
    toast("已从队列移除");
    return;
  }
  const i = APP.tracks.findIndex((t) => t.id === id);
  if (i < 0) return;
  APP.tracks.splice(i, 1);
  renderPlaylist();
  syncListCount();
  if (APP.mqs.length) {
    APP.plVer++;
    APP.plBy = APP.me;
    const msg = { k: "pl_op", from: APP.me, ver: APP.plVer, by: APP.plBy, op: "del", id };
    publish(msg);
    setTimeout(() => publish(msg), 400);
  }
  renderQueue();
  try { onPlayOrderChanged(); } catch (e) {}
  toast("已从队列移除");
}
/* 危险按钮两段式确认：点一次变「确认…」，3 秒内再点才执行；超时自动复位 */
function armClearButton(btn) {
  if (!btn) return true;
  if (btn.dataset.armed === "1") {
    btn.dataset.armed = "";
    btn.classList.remove("armed");
    btn.textContent = btn.dataset.label || "清空";
    return true;
  }
  btn.dataset.label = btn.dataset.label || btn.textContent;
  btn.dataset.armed = "1";
  btn.classList.add("armed");
  btn.textContent = "确认清空";
  clearTimeout(btn._armT);
  btn._armT = setTimeout(() => {
    btn.dataset.armed = "";
    btn.classList.remove("armed");
    btn.textContent = btn.dataset.label || "清空";
  }, 3000);
  return false;
}
function queueClear(force) {
  const list = upcomingList();
  if (APP.shuffle) { hint("随机播放中不能清队列，先切回「顺序」", 2600); return; }
  if (!list.length) { hint("后面没有歌了", 1800); return; }
  /* 不再用原生 confirm：WebView 里弹原生框看着像卡死。改成按钮「点一次变确认、再点一次才清」 */
  if (force !== true) return;
  if (APP.mode === "solo") {
    const gone = new Set(list.map((t) => t.id));
    APP.playQ = soloQueueIds().filter((id) => !gone.has(id));
    APP.playQOn = true;          // 记住「这是我手动清过的队列」，别再退回整个曲库
  } else {
    list.forEach((t) => {
      const i = APP.tracks.findIndex((x) => x.id === t.id);
      if (i >= 0) APP.tracks.splice(i, 1);
      if (APP.mqs.length) {
        APP.plVer++;
        APP.plBy = APP.me;
        const msg = { k: "pl_op", from: APP.me, ver: APP.plVer, by: APP.plBy, op: "del", id: t.id };
        publish(msg);
        setTimeout(() => publish(msg), 400);
      }
    });
    syncListCount();
  }
  renderPlaylist();
  renderQueue();
  toast("已清掉后面 " + list.length + " 首");
}

function clearNeedFor(id) {
  const lid = localId(id);
  Object.keys(APP.needTimers).forEach((k) => {
    if (k.indexOf(lid + "|") === 0) {
      clearTimeout(APP.needTimers[k]);
      delete APP.needTimers[k];
    }
  });
}

/* 缺歌就向歌的主人要；主人不在线就广播问一圈，最多催 4 回 */
function requestTrackFile(id, owner) {
  if (!APP.mqs.length) return;
  if (wifiBlocked()) {
    wifiSkipHint("这首歌要在 Wi-Fi 下才会下载");
    return;
  }
  const lid = localId(id);
  const ownerId = owner || "";
  const key = lid + "|" + ownerId;
  if (APP.needTimers[key]) return;
  let tries = 0;
  const tick = () => {
    delete APP.needTimers[key];
    const t = findTrack(lid);
    if (!t || t.url || !APP.room) return;
    const to = ownerId && APP.peers[ownerId] ? ownerId : undefined;
    publish({ k: "need", from: APP.me, to: to, id: t.id });
    tries++;
    if (tries >= 4) return;
    APP.needTimers[key] = setTimeout(tick, 2500 + tries * 1500);
  };
  APP.needTimers[key] = setTimeout(tick, 900);
}

/* 对方握手时不再整份歌单导入：一起听歌单只由双方手动添加 */

/* ---------- 歌单：搜索 / 收藏 / 最近 / 排序 ---------- */
function recentKeys() {
  try {
    const arr = JSON.parse(localStorage.getItem("duet_recent_v1") || "[]");
    return Array.isArray(arr) ? arr.map((x) => (x && x.k) || "") : [];
  } catch (e) { return []; }
}

function noteRecent(t) {
  if (!t) return;
  const k = trackKey(t);
  let arr = [];
  try {
    const raw = JSON.parse(localStorage.getItem("duet_recent_v1") || "[]");
    if (Array.isArray(raw)) arr = raw.filter((x) => x && x.k && x.k !== k);
  } catch (e) {}
  arr.unshift({ k, ts: Date.now() });
  try { localStorage.setItem("duet_recent_v1", JSON.stringify(arr.slice(0, 30))); } catch (e) {}
}

/* ---------- 听过 / 未听 / 标签 / 备注 ---------- */
const PLAYED_KEY = "duet_played_v1";
function loadPlayedMap() {
  try {
    const o = JSON.parse(localStorage.getItem(PLAYED_KEY) || "{}");
    APP.played = o && typeof o === "object" ? o : {};
  } catch (e) { APP.played = {}; }
}
function savePlayedMap() {
  try { localStorage.setItem(PLAYED_KEY, JSON.stringify(APP.played || {})); } catch (e) {}
}
function isPlayed(t) { return !!(t && APP.played && APP.played[trackKey(t)]); }
function rowById(id) {
  if (!UI.playlist) return null;
  return UI.playlist.querySelector('.plItem[data-id="' + String(id).replace(/"/g, "") + '"]');
}
function notePlayed(t) {
  if (!t) return;
  const k = trackKey(t);
  if (!k) return;
  APP.played[k] = Date.now();
  const keys = Object.keys(APP.played);
  if (keys.length > 400) {
    keys.sort((a, b) => (APP.played[a] || 0) - (APP.played[b] || 0));
    keys.slice(0, keys.length - 400).forEach((x) => { delete APP.played[x]; });
  }
  savePlayedMap();
  const row = rowById(t.id);
  if (row) row.classList.add("played");
}
function togglePlayed(id) {
  const t = findTrack(id) || findInQueue(id) || APP.lib.find((x) => x.id === id);
  if (!t) return;
  const k = trackKey(t);
  if (APP.played[k]) {
    delete APP.played[k];
    savePlayedMap();
    toast("已标成未听");
  } else {
    notePlayed(t);
    toast("已标成已听");
  }
  renderPlaylist();
}
/* ---------- 听歌统计（本机，不上传） ---------- */
const STAT_KEY = "duet_stat_v1";
const STAT_DAY_KEEP = 120;
function statDayKey(d) {
  d = d || new Date();
  return d.getFullYear() + "-" + String(d.getMonth() + 1).padStart(2, "0") + "-" +
    String(d.getDate()).padStart(2, "0");
}
function loadStat() {
  let o = null;
  try { o = JSON.parse(localStorage.getItem(STAT_KEY) || "null"); } catch (e) {}
  APP.stat = {
    total: Math.max(0, Number(o && o.total) || 0),
    plays: o && o.plays && typeof o.plays === "object" ? o.plays : {},
    days: o && o.days && typeof o.days === "object" ? o.days : {},
    /* 按天记的明细（周报 / 年报用）；老数据没有就从本版开始攒 */
    dpd: o && o.dpd && typeof o.dpd === "object" ? o.dpd : {},
  };
}
function saveStat() {
  try { localStorage.setItem(STAT_KEY, JSON.stringify(APP.stat)); } catch (e) {}
}
function statPlay(t) {
  if (!t) return;
  const k = trackKey(t);
  const s = APP.stat;
  s.total = (s.total || 0) + 1;
  s.plays[k] = (s.plays[k] || 0) + 1;
  const dk = statDayKey();
  s.days[dk] = (s.days[dk] || 0) + 1;
  if (!s.dpd[dk]) s.dpd[dk] = {};
  s.dpd[dk][k] = (s.dpd[dk][k] || 0) + 1;
  const keys = Object.keys(s.days).sort();
  if (keys.length > STAT_DAY_KEEP) {
    keys.slice(0, keys.length - STAT_DAY_KEEP).forEach((x) => {
      delete s.days[x];
      if (s.dpd) delete s.dpd[x];
    });
  }
  saveStat();
}
function statDurText(sec) {
  sec = Math.max(0, Math.round(Number(sec) || 0));
  const h = Math.floor(sec / 3600), m = Math.round((sec % 3600) / 60);
  return h ? h + " 小时 " + m + " 分" : m + " 分钟";
}
function statLast7() {
  const days = (APP.stat && APP.stat.days) || {};
  const out = [];
  const now = new Date();
  for (let i = 6; i >= 0; i--) {
    const d = new Date(now.getFullYear(), now.getMonth(), now.getDate() - i);
    out.push({ label: (d.getMonth() + 1) + "/" + d.getDate(), n: Number(days[statDayKey(d)]) || 0 });
  }
  return out;
}
function statTopTracks(n) {
  const plays = (APP.stat && APP.stat.plays) || {};
  const seen = Object.create(null);
  return APP.lib.map((t) => ({ t: t, n: Number(plays[trackKey(t)]) || 0, ts: Number(APP.played[trackKey(t)]) || 0 }))
    .filter((x) => {
      if (x.n <= 0 || seen[trackKey(x.t)]) return false;
      seen[trackKey(x.t)] = true;
      return true;
    })
    .sort((a, b) => b.n - a.n || b.ts - a.ts)
    .slice(0, n || 5);
}
function renderStats(box) {
  const lib = APP.lib || [];
  const totalDur = lib.reduce((a, t) => a + (Number(t.dur) || 0), 0);
  const favN = lib.filter((t) => t.fav).length;
  const day7 = statLast7();
  const weekN = day7.reduce((a, x) => a + x.n, 0);
  const maxD = Math.max(1, day7.reduce((a, x) => Math.max(a, x.n), 0));
  const top = statTopTracks(5);
  const recent = soloRecentTracks().slice(0, 5);
  if (UI.plFilterCount) UI.plFilterCount.textContent = "";

  const card = (num, unit, label) =>
    '<div class="statCard"><div class="statNum">' + esc(num) + (unit ? "<small>" + esc(unit) + "</small>" : "") +
    '</div><div class="statLabel">' + esc(label) + "</div></div>";

  const barHtml = day7.map((x) => {
    const inH = x.n > 0 ? Math.max(8, Math.round((x.n / maxD) * 100)) : 0;
    return '<div class="statBar' + (x.n ? "" : " off") + '">' +
      '<span class="sbNum">' + (x.n || "") + "</span>" +
      '<i style="height:' + inH + '%"></i>' +
      "<em>" + x.label + "</em></div>";
  }).join("");

  const row = (t, i, meta) => '<div class="statRow" data-sid="' + t.id + '">' +
    '<span class="srIdx">' + (i + 1) + "</span>" + coverSlot(t) +
    '<div class="srMain"><div class="srName">' + esc(t.name || "未命名") + "</div>" +
    '<div class="srMeta">' + esc(meta) + "</div></div></div>";

  const topHtml = top.length
    ? top.map((x, i) => row(x.t, i, "播放 " + x.n + " 次")).join("")
    : '<div class="plEmpty">还没有播放记录，去听几首歌吧</div>';
  const recentHtml = recent.length
    ? recent.map((t, i) => row(t, i, t.dur ? "时长 " + fmtTime(t.dur) : "最近听过")).join("")
    : '<div class="plEmpty">还没有最近播放</div>';

  box.innerHTML =
    '<div class="repBar">' +
      '<button class="btn" data-repk="week">本周报告</button>' +
      '<button class="btn" data-repk="month">本月</button>' +
      '<button class="btn" data-repk="year">年度</button>' +
    "</div>" +
    '<div class="statGrid">' +
      card(lib.length, "首", "曲库歌曲") +
      card(APP.stat.total || 0, "次", "累计播放") +
      card(weekN, "次", "近 7 天播放") +
      card(statDurText(totalDur), "", "曲库总时长") +
      card(favN, "首", "收藏歌曲") +
      card(APP.pls.length, "个", "自建歌单") +
    "</div>" +
    '<div class="statSection"><div class="statHead"><b>近 7 天播放</b><span>共 ' + weekN + " 次</span></div>" +
      '<div class="statBars">' + barHtml + "</div></div>" +
    '<div class="statSection"><div class="statHead"><b>常听 Top 5</b><span>按播放次数</span></div>' +
      topHtml + "</div>" +
    '<div class="statSection"><div class="statHead"><b>最近播放</b><span>点歌行可直接播放</span></div>' +
      recentHtml + "</div>" +
    '<div class="statSection"><div class="statHead"><b>一起听</b><span>只记在本机</span></div>' +
      '<div class="statTwo"><span>累计时长</span><b>' + esc(fmtTogether(APP.tg.total || 0)) + "</b></div>" +
      '<div class="statTwo"><span>一起听次数</span><b>' + (APP.tg.sessions || 0) + " 次</b></div>" +
      '<div class="statTwo"><span>连续天数</span><b>' + (APP.tg.streak || 0) + " 天</b></div></div>" +
    '<p class="plsTip">统计只保存在这台设备上，不会上传；清空全部数据时一起重置。</p>';
  coverLazy(box, top.map((x) => x.t).concat(recent));
}

/* ===================== 周报 / 年报 ===================== */
/* 只用本机的 duet_stat_v1：days 记每天次数，dpd 记每天每首的次数（本版开始攒） */
const REP_LABEL = { week: "本周听歌报告", month: "最近 30 天听歌报告", year: "年度听歌报告" };
function repRange(kind) {
  const now = new Date();
  const today = new Date(now.getFullYear(), now.getMonth(), now.getDate());
  if (kind === "year") {
    const y = now.getFullYear();
    return { start: y + "-01-01", end: statDayKey(today), label: y + " 年度听歌报告" };
  }
  const n = kind === "month" ? 30 : 7;
  const list = [];
  for (let i = n - 1; i >= 0; i--) {
    const d = new Date(today.getFullYear(), today.getMonth(), today.getDate() - i);
    list.push({ key: statDayKey(d), label: (d.getMonth() + 1) + "/" + d.getDate() });
  }
  return { start: list[0].key, end: list[list.length - 1].key, label: REP_LABEL[kind] || REP_LABEL.week, list: list };
}
function repBuckets(kind, rg) {
  const days = (APP.stat && APP.stat.days) || {};
  if (kind === "year") {
    const y = String(new Date().getFullYear());
    const out = [];
    for (let m = 1; m <= 12; m++) {
      const pre = y + "-" + String(m).padStart(2, "0");
      let n = 0;
      Object.keys(days).forEach((k) => { if (k.slice(0, 7) === pre) n += Number(days[k]) || 0; });
      out.push({ label: m + "月", n: n });
    }
    return out;
  }
  const list = rg.list || [];
  if (kind === "week") return list.map((d) => ({ label: d.label, n: Number(days[d.key]) || 0 }));
  /* 30 天太密，折成 5 根柱子 */
  const out = [];
  for (let i = 0; i < list.length; i += 6) {
    const seg = list.slice(i, i + 6);
    let n = 0;
    seg.forEach((d) => { n += Number(days[d.key]) || 0; });
    out.push({ label: seg[0].label + "起", n: n });
  }
  return out;
}
function openReport(kind) {
  kind = kind === "month" || kind === "year" ? kind : "week";
  APP.repKind = kind;
  const rg = repRange(kind);
  const st = APP.stat || {};
  const byKey = Object.create(null);
  APP.lib.forEach((t) => { const k = trackKey(t); if (!(k in byKey)) byKey[k] = t; });

  const trackCnt = Object.create(null);
  let plays = 0, activeDays = 0;
  Object.keys(st.days || {}).forEach((k) => {
    if (k < rg.start || k > rg.end) return;
    const n = Number(st.days[k]) || 0;
    if (!n) return;
    plays += n;
    activeDays++;
    const dd = (st.dpd || {})[k];
    if (dd) Object.keys(dd).forEach((tk) => { trackCnt[tk] = (trackCnt[tk] || 0) + (Number(dd[tk]) || 0); });
  });
  let fallbackAll = false;
  if (!Object.keys(trackCnt).length && plays) {
    /* 旧版本只存了累计次数，没有按天明细：退回累计排行，并说明一下 */
    fallbackAll = true;
    Object.keys(st.plays || {}).forEach((tk) => { trackCnt[tk] = Number(st.plays[tk]) || 0; });
  }

  const pairs = Object.keys(trackCnt)
    .map((tk) => ({ t: byKey[tk], n: trackCnt[tk] }))
    .filter((x) => x.t && x.n > 0);
  const top = pairs.slice().sort((a, b) => b.n - a.n).slice(0, 5);
  let sec = 0;
  pairs.forEach((x) => { sec += (Number(x.t.dur) || 0) * x.n; });

  const artists = Object.create(null);
  pairs.forEach((x) => {
    const a = String(x.t.artist || "").trim() || "未知歌手";
    artists[a] = (artists[a] || 0) + x.n;
  });
  const topArtist = Object.keys(artists).sort((a, b) => artists[b] - artists[a]).slice(0, 3);

  const buckets = repBuckets(kind, rg);
  const maxD = Math.max(1, buckets.reduce((a, x) => Math.max(a, x.n), 0));
  const barHtml = buckets.map((x) => {
    const inH = x.n > 0 ? Math.max(8, Math.round((x.n / maxD) * 100)) : 0;
    return '<div class="statBar' + (x.n ? "" : " off") + '">' +
      '<span class="sbNum">' + (x.n || "") + "</span>" +
      '<i style="height:' + inH + '%"></i>' +
      "<em>" + esc(x.label) + "</em></div>";
  }).join("");

  const rowHtml = (x, i) => '<div class="statRow" data-sid="' + esc(x.t.id) + '">' +
    '<span class="srIdx">' + (i + 1) + "</span>" + coverSlot(x.t) +
    '<div class="srMain"><div class="srName">' + esc(x.t.name || "未命名") + "</div>" +
    '<div class="srMeta">' + esc(String(x.t.artist || "未知歌手")) + " · " + x.n + " 次</div></div></div>";

  const hero = plays
    ? (top.length
      ? "这段时间你播放了 " + plays + " 次，最常循环《" + esc(top[0].t.name || "未命名") + "》，一共 " + top[0].n + " 次。"
      : "这段时间你播放了 " + plays + " 次。")
    : "这段时间还没有播放记录，听几首歌再回来看。";

  const body = $("#repBody");
  if (body) {
    body.innerHTML =
      '<div class="statSection"><div class="statHead"><b>' + esc(rg.label) + "</b><span>" +
        esc(rg.start) + " ~ " + esc(rg.end) + "</span></div>" +
        '<p class="plsTip" style="margin:2px 0 0">' + hero + "</p></div>" +
      '<div class="statGrid">' +
        '<div class="statCard"><div class="statNum">' + plays + '<small>次</small></div><div class="statLabel">播放次数</div></div>' +
        '<div class="statCard"><div class="statNum">' + activeDays + '<small>天</small></div><div class="statLabel">活跃天数</div></div>' +
        '<div class="statCard"><div class="statNum">' + pairs.length + '<small>首</small></div><div class="statLabel">听过的歌</div></div>' +
        '<div class="statCard"><div class="statNum">' + esc(statDurText(sec)) + '</div><div class="statLabel">收听时长</div></div>' +
      "</div>" +
      '<div class="statSection"><div class="statHead"><b>' + (kind === "year" ? "每月播放" : "每天播放") + "</b><span>共 " + plays + " 次</span></div>" +
        '<div class="statBars">' + barHtml + "</div></div>" +
      (top.length
        ? '<div class="statSection"><div class="statHead"><b>Top 5 歌曲</b><span>按次数</span></div>' + top.map(rowHtml).join("") + "</div>"
        : "") +
      (topArtist.length
        ? '<div class="statSection"><div class="statHead"><b>常听歌手</b><span>按次数</span></div>' +
          topArtist.map((a) => '<div class="statTwo"><span>' + esc(a) + "</span><b>" + artists[a] + " 次</b></div>").join("") + "</div>"
        : "") +
      (fallbackAll ? '<p class="plsTip">旧版本的播放记录没有按天存明细，歌曲排行用的是累计数据；从本版开始会按天记录，周报会更准。</p>' : "");
    coverLazy(body, top.map((x) => x.t));
  }
  const titleEl = $("#repTitle");
  if (titleEl) titleEl.textContent = rg.label;
  const bar = $("#repBar");
  if (bar) bar.querySelectorAll("[data-repk]").forEach((b) => {
    b.classList.toggle("on", b.getAttribute("data-repk") === kind);
  });
  openSheet("report");
}
(function initReport() {
  const bar = $("#repBar");
  if (bar) bar.onclick = (e) => {
    const b = e.target.closest("[data-repk]");
    if (b) openReport(b.getAttribute("data-repk"));
  };
  const c = $("#closeReport");
  if (c) c.onclick = () => closeSheets();
})();

/* 每首歌一个标签，用来给收藏分组；和备注一起在「歌曲信息」里编辑 */
function favTagList() {
  const m = Object.create(null);
  APP.lib.forEach((t) => { if (t.fav) { const g = t.tag || ""; m[g] = (m[g] || 0) + 1; } });
  return Object.keys(m).sort((a, b) => {
    if (!a) return 1;
    if (!b) return -1;
    return (m[b] - m[a]) || a.localeCompare(b, "zh");
  }).map((g) => ({ tag: g, n: m[g] }));
}
function applyFavTag(list) {
  const f = APP.favTag || "";
  if (!f) return list;
  if (f === "#none") return list.filter((t) => !t.tag);
  return list.filter((t) => (t.tag || "") === f);
}
function favTagBarHtml() {
  const total = APP.lib.filter((t) => t.fav).length;
  const btn = (v, label) => '<button class="chip' + ((APP.favTag || "") === v ? " on" : "") +
    '" data-ftag="' + esc(v) + '">' + esc(label) + "</button>";
  let h = '<div class="favTags">' + btn("", "全部 " + total) + btn("#none", "未分组");
  favTagList().forEach((x) => { if (x.tag) h += btn(x.tag, x.tag + " " + x.n); });
  return h + "</div>";
}
function editTrackTag(id) {
  const t = findTrack(id) || findInQueue(id) || APP.lib.find((x) => x.id === id);
  if (!t) return;
  const v = prompt("给「" + t.name + "」打一个标签（留空 = 不分组，最多 8 个字）：", t.tag || "");
  if (v === null) return;
  t.tag = String(v).trim().slice(0, 8);
  saveTrack(t);
  renderPlaylist();
  toast(t.tag ? "标签：" + t.tag : "已清除标签");
}
function editTrackNote(id) {
  const t = findTrack(id) || findInQueue(id) || APP.lib.find((x) => x.id === id);
  if (!t) return;
  const v = prompt("给「" + t.name + "」写一句备注（留空 = 清除，最多 40 字）：", t.note || "");
  if (v === null) return;
  t.note = String(v).trim().slice(0, 40);
  saveTrack(t);
  renderPlaylist();
  toast(t.note ? "备注已保存" : "已清除备注");
}
function editTrackInfo(id) {
  const t = findTrack(id) || findInQueue(id) || APP.lib.find((x) => x.id === id);
  if (!t) return;
  const a = prompt("「" + t.name + "」的歌手（留空 = 清除）：", t.artist || "");
  if (a === null) return;
  t.artist = String(a).trim().slice(0, 40);
  const b = prompt("专辑名（留空 = 清除）：", t.album || "");
  if (b === null) return;
  t.album = String(b).trim().slice(0, 40);
  saveTrack(t);
  renderPlaylist();
  toast(t.artist || t.album ? "歌曲信息已保存" : "已清除歌曲信息");
}
function noteHtml(t) {
  return t && t.note ? '<div class="plNote">🗒 ' + esc(t.note) + "</div>" : "";
}
/* 歌词全文缓存：歌词很长，每次输入都拼一遍会卡，按「行数 + 纯文本长度」判断是否过期 */
const _lrcHayCache = new WeakMap();
function lyricHay(t) {
  const sig = (Array.isArray(t.lrc) ? t.lrc.length : 0) + "|" + String(t.lrcText || "").length;
  const hit = _lrcHayCache.get(t);
  if (hit && hit.sig === sig) return hit.txt;
  let s = "";
  if (Array.isArray(t.lrc)) {
    for (let i = 0; i < t.lrc.length; i++) {
      const l = t.lrc[i];
      s += (l && l.text ? l.text : "") + (l && l.tr ? " " + l.tr : "") + "\n";
    }
  }
  s += String(t.lrcText || "");
  const txt = s.toLowerCase();
  _lrcHayCache.set(t, { sig: sig, txt: txt });
  return txt;
}
/* ===== 拼音词典（构建时由 pinyin-pro 生成，覆盖 20853 个常用汉字，含多音字） ===== */
/* 拼音词典（约 98 KB）不再内联在主脚本里：首屏少解析 10% 的体积，
   搜索时（或启动 2.5 秒后空闲预热）再按需加载。
   没加载完时拼音匹配暂时不命中，普通包含匹配照常；加载完成会自动重跑当前搜索。 */
let PY_DICT = null;
let _pyDictLoading = null;
function loadPyDict() {
  if (PY_DICT) return Promise.resolve(PY_DICT);
  if (_pyDictLoading) return _pyDictLoading;
  _pyDictLoading = new Promise((resolve) => {
    const el = document.createElement("script");
    el.src = "pinyin-dict.js?v=" + (typeof APP_VER !== "undefined" ? APP_VER : Date.now());
    el.onload = () => {
      PY_DICT = window.__PY_DICT || null;
      _pyMap = null;                                  // 字典到了，反查表重算
      try { if (APP.plQuery || APP.qQuery) renderPlaylist(); } catch (e) {}
      resolve(PY_DICT);
    };
    el.onerror = () => { _pyDictLoading = null; resolve(null); };
    document.head.appendChild(el);
  });
  return _pyDictLoading;
}
setTimeout(() => { try { loadPyDict(); } catch (e) {} }, 2500);
/* ===== 拼音词典结束 ===== */
/* 拼音搜索：把汉字转成首字母串和全拼串，q / qt / qingtian 都能命中 */
let _pyMap = null;
function pyMap() {
  if (_pyMap) return _pyMap;
  _pyMap = new Map();
  for (const syl in PY_DICT) {
    const s = PY_DICT[syl];
    for (let i = 0; i < s.length; i++) {
      const ch = s[i];
      let a = _pyMap.get(ch);
      if (!a) { a = []; _pyMap.set(ch, a); }
      a.push(syl);
    }
  }
  return _pyMap;
}
function pyOf(text) {
  const m = pyMap();
  const s = String(text || "").toLowerCase();
  let ini = "", full = "";
  for (let i = 0; i < s.length; i++) {
    const ch = s[i];
    if ((ch >= "a" && ch <= "z") || (ch >= "0" && ch <= "9")) { ini += ch; full += ch; continue; }
    const a = m.get(ch);
    if (a && a.length) { ini += a[0][0]; full += a[0]; }
    else { ini += " "; full += " "; }
  }
  return { ini: ini, full: full };
}
function pyHay(t) {
  const name = String(t.name || "").replace(/\.[a-z0-9]{2,5}$/i, "");
  const key = name + " " + String(t.artist || "") + " " + String(t.album || "") + " " + String(t.tag || "");
  if (!t._py || t._pyKey !== key) { t._py = pyOf(key); t._pyKey = key; }
  return t._py;
}
function matchQuery(t, q) {
  if (!q) return true;
  const base = (String(t.name || "") + " " + String(t.tag || "") + " " + String(t.note || "") +
    " " + String(t.artist || "") + " " + String(t.album || "") + " " + String(t.coverArtist || ""))
    .toLowerCase();
  if (base.indexOf(q) >= 0) return true;
  /* 纯字母 / 数字的查询再走拼音：全拼、首字母、首字母混合都算命中 */
  if (/^[a-z0-9 ]+$/i.test(q)) {
    const py = pyHay(t);
    const tokens = q.split(/\s+/).filter(Boolean);
    if (tokens.length && tokens.every((tk) => py.ini.indexOf(tk) >= 0 || py.full.indexOf(tk) >= 0)) return true;
  }
  /* 两个字符以上才搜歌词，避免一个字命中一大堆 */
  if (q.length >= 2 && (Array.isArray(t.lrc) || t.lrcText)) return lyricHay(t).indexOf(q) >= 0;
  return false;
}
/* 歌单附加筛选（只影响列表显示，不影响播放队列） */
function applyPlFilter(list) {
  const f = APP.plFilter || "all";
  if (f === "all") return list;
  return (list || []).filter((t) => {
    if (!t) return false;
    if (f === "cover") return !!t.coverUrl;
    if (f === "nocover") return !t.coverUrl;
    if (f === "lrc") return !!(t.lrc && t.lrc.length) || !!t.lrcText;
    if (f === "nolrc") return !(t.lrc && t.lrc.length) && !t.lrcText;
    if (f === "long") return (Number(t.dur) || 0) >= 300;
    return true;
  });
}

function visibleTracks() {
  let list = APP.tracks.slice();
  if (APP.plTab === "fav") {
    list = applyFavTag(list.filter((t) => t.fav));
  } else if (APP.plTab === "recent") {
    const keys = recentKeys();
    const rank = {};
    keys.forEach((k, i) => { if (!(k in rank)) rank[k] = i; });
    list = list.filter((t) => trackKey(t) in rank);
    list.sort((a, b) => {
      const ra = rank[trackKey(a)];
      const rb = rank[trackKey(b)];
      return (ra == null ? 999 : ra) - (rb == null ? 999 : rb);
    });
  } else if (APP.plTab === "unheard") {
    list = list.filter((t) => !isPlayed(t));
  }
  const q = String(APP.plQuery || "").trim().toLowerCase();
  if (q) list = list.filter((t) => matchQuery(t, q));
  return list;
}

function visibleLib() {
  let list = APP.lib.slice();
  const q = String(APP.plQuery || "").trim().toLowerCase();
  if (q) list = list.filter((t) => matchQuery(t, q));
  return list;
}

function plHeadHtml() {
  const p = APP.pls.find((x) => x.id === APP.plCur);
  if (!p) return "";
  /* 一行放下：返回 / 歌单名 + 首数 / 导入文件夹 / 更多。
     重命名、从全部音乐挑、整单导入这类低频动作收进「⋯」，不再占两行。 */
  return '<div class="plsHead">' +
    '<button class="topBtn plsBack" data-pact="backlist" title="返回歌单列表">‹</button>' +
    '<div class="plName">' + esc(p.name) +
      '<span class="plCount">' + p.ids.length + " 首</span></div>" +
    '<button class="topBtn plsIcon" data-pact="pladdfolder" title="选一个文件夹，里面的歌全部加进这个歌单">📁</button>' +
    '<div class="plsMore">' +
      '<button class="topBtn plsIcon" data-pact="plmore" title="更多">⋯</button>' +
      '<div class="plsMoreMenu hidden" id="plsMoreMenu">' +
        '<button data-pact="pladdpick">＋ 从全部音乐挑</button>' +
        (APP.mode === "duet" ? '<button data-pact="toroom">🎧 整单导入一起听</button>' : "") +
        '<button data-pact="rename">✎ 重命名</button>' +
      "</div>" +
    "</div>" +
    "</div>";
}

/* 没有自定义封面时，用歌单里前 4 首歌的封面拼成 2×2 */
function playlistCoverHtml(p) {
  if (p.cover) return '<img src="' + p.cover + '" alt="" />';
  const ts = plsTracks(p.id).slice(0, 4);
  if (!ts.length) return "🎵";
  const cells = ts.map((t) => '<span class="cov4c plCover" data-id="' + t.id + '">' +
    (t.coverUrl ? '<img src="' + t.coverUrl + '" alt="">' : "♪") + "</span>");
  while (cells.length < 4) cells.push('<span class="cov4c">♪</span>');
  return '<div class="cov4">' + cells.join("") + "</div>";
}

/* 自建歌单列表（单机模式的「我的歌单」） */
function renderPlaylistIndex(box) {
  const q = String(APP.plQuery || "").trim();
  const byId = q ? libIdMap() : null;
  const rows = [];
  (APP.pls || []).forEach((p) => {
    const hit = q ? plsHitOf(p, q, byId) : { by: "" };
    if (hit) rows.push({ p: p, hit: hit });
  });
  if (UI.plFilterCount) {
    UI.plFilterCount.textContent = !APP.pls.length ? ""
      : (q ? "匹配 " + rows.length + " 个歌单" : APP.pls.length + " 个歌单");
  }
  const tools = '<div class="plsTools">' +
    '<button class="topBtn" data-pact="grouptab">歌手 / 专辑</button>' +
    '<button class="topBtn" data-pact="plsexport">导出歌单</button>' +
    '<button class="topBtn" data-pact="plsimport">导入歌单</button>' +
    '<button class="topBtn" data-pact="plstpl">模板推荐</button>' +
    "</div>";
  if (!APP.pls.length) {
    box.innerHTML = tools + '<div class="plEmpty">还没有自建歌单<br>点上面「＋ 歌单」建一个</div>';
    return;
  }
  if (!rows.length) {
    box.innerHTML = tools + '<div class="plEmpty">没有匹配的歌单<br>可以搜歌单名，也可以搜歌单里某首歌的名字</div>';
    return;
  }
  box.innerHTML = tools + rows.map((r) => {
    const p = r.p;
    const n = plsTracks(p.id).length;
    const cov = playlistCoverHtml(p);
    const hitTxt = r.hit.by === "song" ? ' · 含「' + esc(r.hit.name) + "」" : "";
    return '<div class="plsItem' + (APP.plCur === p.id ? " cur" : "") + '" data-pid="' + p.id + '">' +
      '<div class="plsCover" data-pact="cover" title="点一下换封面">' + cov + "</div>" +
      '<div class="plMain"><div class="plName">' + esc(p.name) + "</div>" +
      (p.intro ? '<div class="plsIntro">' + esc(p.intro) + "</div>" : "") +
      '<div class="plMeta">' + n + " 首" + hitTxt + "</div></div>" +
      (APP.mode === "duet" ? '<button class="miniBtn" data-pact="toroom" title="整单导入一起听">🎧</button>' : "") +
      '<button class="miniBtn" data-pact="rename" title="改名 / 简介">✎</button>' +
      '<button class="miniBtn del" data-pact="del" title="删除歌单">✕</button></div>';
  }).join("") + '<p class="plsTip">点歌单进入；长按歌单行可以直接改名；点左边的方块可以给它换一张封面。' +
    (q ? "上面的搜索框还能搜歌单里的歌，命中会标出「含《…》」。"
      : (APP.mode === "duet"
        ? "加歌可以进歌单点「📁 导入文件夹」整夹导，或去「我的歌曲」点行尾的 ＋ 一首首加；歌单里的歌在房间里点一下就能加到一起听。"
        : "加歌去「全部音乐」点行尾的 ＋。")) + "</p>";
  /* 四宫格里的歌还没封面时，滚到哪加载到哪（v1.17.0 懒加载） */
  const wantCov = [];
  rows.forEach((r) => {
    const p = r.p;
    if (p.cover) return;
    plsTracks(p.id).slice(0, 4).forEach((t) => { if (!t.coverUrl) wantCov.push(t); });
  });
  coverLazy(box, wantCov.slice(0, 12));
}

function renderPlaylist() {
  renderPlaylistBody();
  applySelMarks();
}

/* ===================== 歌手 / 专辑聚合（v1.23.0） ===================== */
let _grpKind = "artist", _grpOpen = "";
function grpKeyOf(t, kind) {
  const v = kind === "album" ? String(t.album || "").trim() : String(t.artist || "").trim();
  return v || (kind === "album" ? "未知专辑" : "未知歌手");
}
function grpMap(kind) {
  const map = new Map();
  APP.lib.forEach((t) => {
    if (!t || !t.name || t.missing) return;
    const k = grpKeyOf(t, kind);
    if (!map.has(k)) map.set(k, []);
    map.get(k).push(t);
  });
  return map;
}
function renderGroups() {
  const box = $("#grpBody");
  if (!box) return;
  document.querySelectorAll("#grpChips .chip").forEach((c) => {
    c.classList.toggle("on", c.getAttribute("data-gk") === _grpKind);
  });
  const map = grpMap(_grpKind);
  const rows = Array.from(map.entries())
    .sort((a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0], "zh"));
  if (!rows.length) {
    box.innerHTML = '<div class="plEmpty">曲库里还没有歌手 / 专辑信息<br>点歌曲行尾的 ✎ 补一下，或等自动识别</div>';
    return;
  }
  box.innerHTML = rows.map(([k, ts]) => {
    const open = _grpOpen === k;
    const cov = ts.find((t) => t.coverUrl);
    return '<div class="grpRow' + (open ? " open" : "") + '" data-grp="' + esc(k) + '">' +
      '<div class="plCover">' + (cov ? '<img src="' + cov.coverUrl + '" alt="">' : "♪") + "</div>" +
      '<div class="plMain"><div class="plName">' + esc(k) + "</div>" +
        '<div class="plMeta">' + ts.length + " 首" + (open ? " · 点歌直接播放" : "") + "</div></div>" +
      '<span class="grpArrow">' + (open ? "▴" : "▾") + "</span></div>" +
      (open ? '<div class="grpTracks">' + ts.map((t, i) =>
        '<div class="plItem" data-gt="' + t.id + '">' +
          '<div class="plIdx">' + (i + 1) + "</div>" + coverSlot(t) +
          '<div class="plMain"><div class="plName">' + esc(t.name) + "</div>" +
            '<div class="plMeta">' + (t.dur ? fmtTime(t.dur) : "") + "</div></div></div>").join("") +
        '<button class="btn grpPlay" data-gplay="' + esc(k) + '">从第一首开始播</button></div>' : "");
  }).join("");
}
function openGroupSheet(kind) {
  if (kind) _grpKind = kind;
  _grpOpen = "";
  renderGroups();
  openSheet("group");
}
function playGroupTrack(id) {
  const t = findTrack(id);
  if (!t) return;
  if (APP.room) { toast("先退出一起听，再自己听这首", 2600); return; }
  closeSheets();
  if (APP.mode !== "solo") { try { enterSolo(); } catch (e) {} }
  selectTrack(id, true);
}

/* 自建歌单封面：选一张图 → 压到 240×240 → 存成 dataURL 放进 localStorage */
const plCoverPicker = document.createElement("input");
plCoverPicker.type = "file";
plCoverPicker.accept = "image/*";
plCoverPicker.style.display = "none";
document.body.appendChild(plCoverPicker);
let _plCoverFor = "";
function blobToDataUrl(b) {
  return new Promise((res, rej) => {
    const fr = new FileReader();
    fr.onload = () => res(String(fr.result || ""));
    fr.onerror = rej;
    fr.readAsDataURL(b);
  });
}
function pickPlaylistCover(pid) {
  if (!APP.pls.some((x) => x.id === pid)) return;
  _plCoverFor = pid;
  plCoverPicker.value = "";
  plCoverPicker.click();
}
plCoverPicker.onchange = async () => {
  const f = plCoverPicker.files && plCoverPicker.files[0];
  const p = APP.pls.find((x) => x.id === _plCoverFor);
  if (!f || !p) return;
  hint("正在处理封面…", 2000);
  try {
    const blob = await shrinkImage(f, 240, 240);
    if (!blob) throw new Error("bad");
    p.cover = await blobToDataUrl(blob);
    savePls();
    renderPlaylist();
    toast("「" + p.name + "」封面已更新");
  } catch (e) {
    hint("这张图读不出来，换一张试试", 3000);
  }
};

/* ---------- 批量选择 ---------- */
function selOn() { return !!APP.sel; }
function selToggle(id) {
  if (!APP.sel || !id) return;
  if (APP.sel.has(id)) APP.sel.delete(id);
  else APP.sel.add(id);
  applySelMarks();
}
function applySelMarks() {
  if (!UI.playlist) return;
  if (APP.plTab === "pls" && APP.sel) APP.sel = null;   // 歌单列表页没有可选行，自动退出选择模式
  const on = selOn();
  if (UI.playlist) UI.playlist.classList.toggle("seling", on);
  if (UI.selBar) UI.selBar.classList.toggle("hidden", !on);
  const rows = UI.playlist.querySelectorAll(".plItem");
  rows.forEach((row) => {
    const id = row.getAttribute("data-id");
    const picked = on && APP.sel.has(id);
    row.classList.toggle("seled", picked);
    const idx = row.querySelector(".plIdx");
    if (idx && on) idx.textContent = picked ? "✓" : "";
  });
  if (UI.selCount) UI.selCount.textContent = "已选 " + (on ? APP.sel.size : 0) + " 首";
  if (UI.selAdd) {
    const canAdd = selOn() && APP.mode === "duet" && (APP.plTab === "lib" || APP.plTab === "pl");
    UI.selAdd.classList.toggle("hidden", !canAdd);
  }
  if (UI.btnSelect) {
    UI.btnSelect.classList.toggle("hidden", APP.plTab === "pls" || APP.plTab === "stat");
    UI.btnSelect.textContent = on ? "完成" : "选择";
  }
}
function setSel(on) {
  APP.sel = on ? new Set() : null;
  if (on) {
    if (APP.reorder) setReorder(false);
    APP.plQuery = "";
    if (UI.plSearch) UI.plSearch.value = "";
    if (UI.selBar) UI.selBar.classList.remove("hidden");
    if (UI.selAdd) {
      UI.selAdd.classList.toggle("hidden", !(APP.mode === "duet" && (APP.plTab === "lib" || APP.plTab === "pl")));
    }
  }
  renderPlaylist();
}
function selIds() {
  return selOn() ? Array.from(APP.sel) : [];
}
/* 批量删除：按当前界面语义移除（一起听=从共享歌单移除；自建歌单=移出；我的音乐=删记录） */
function selDelete() {
  const ids = selIds();
  if (!ids.length) { hint("先点几首歌选中", 2000); return; }
  const tab = APP.plTab;
  if (APP.mode === "duet" && tab !== "lib" && tab !== "pl") {
    const names = ids.length > 2 ? ids.length + " 首" : ids.map((id) => { const t = findInQueue(id); return t ? "「" + t.name + "」" : ""; }).join("");
    if (!confirm("把 " + names + " 从一起听歌单移除？（两台设备上都会移除，歌仍留在我的列表里）")) return;
    const gone = new Set(ids);
    APP.tracks = APP.tracks.filter((t) => !gone.has(t.id));
    if (gone.has(APP.curId)) stopCurrentAudio();
    if (gone.has(APP.pendPlayId)) APP.pendPlayId = "";
    APP.sel = null;
    renderPlaylist();
    syncListCount();
    opSort();
    toast("已移除 " + ids.length + " 首");
    return;
  }
  if (!confirm("删除选中的 " + ids.length + " 首歌？本机列表里会一起删掉。")) return;
  if (tab === "pl" && APP.plCur) {
    const p = APP.pls.find((x) => x.id === APP.plCur);
    if (p) { const gone = new Set(ids); p.ids = p.ids.filter((id) => !gone.has(id)); savePls(); }
  } else {
    const gone = new Set(ids.map((id) => localId(id)));
    APP.lib = APP.lib.filter((t) => !gone.has(t.id));
    ids.forEach((id) => dropTrackRec(localId(id)));
    saveOrder();
    if (APP.mode === "solo" && gone.has(APP.curId)) stopCurrentAudio();
  }
  APP.sel = null;
  renderPlaylist();
  toast("已删除 " + ids.length + " 首");
}
function selAddToQueue() {
  const ids = selIds();
  if (!ids.length) { hint("先点几首歌选中", 2000); return; }
  let n = 0;
  ids.forEach((id) => {
    if (findInQueue(id)) return;
    const t = findTrack(id) || APP.lib.find((x) => x.id === id);
    if (!t) return;
    addToQueue(t.id);
    n++;
  });
  APP.sel = null;
  renderPlaylist();
  toast(n ? "已加入 " + n + " 首" : "选中的歌都已经在歌单里");
}
/* ---------- 排序 ---------- */
function sortKeyOf(t) {
  return {
    name: String(t.name || ""),
    dur: Number(t.dur) || 0,
    recent: (function () {
      const rank = {};
      recentKeys().forEach((k, i) => { if (!(k in rank)) rank[k] = i; });
      const r = rank[trackKey(t)];
      return r == null ? 9999 : r;
    })(),
  };
}
function applyPlaylistSort(kind) {
  if (UI.sortMenu) UI.sortMenu.classList.add("hidden");
  if (!kind) return;
  /* 第一次排序前先记住「加入顺序」，用来恢复；只留在内存，重开 App 仍是加入顺序 */
  if (!APP.libOrig) APP.libOrig = APP.lib.map((t) => t.id);
  const cmpH = (a, b) => {
    const ka = sortKeyOf(a), kb = sortKeyOf(b);
    if (kind === "dur") return ka.dur - kb.dur || ka.name.localeCompare(kb.name, "zh");
    if (kind === "recent") return ka.recent - kb.recent || ka.name.localeCompare(kb.name, "zh");
    return ka.name.localeCompare(kb.name, "zh");
  };
  if (kind === "none") {
    const rank = {};
    (APP.libOrig || []).forEach((id, i) => { rank[id] = i; });
    const cmpId = (a, b) => (rank[a] == null ? 9999 : rank[a]) - (rank[b] == null ? 9999 : rank[b]);
    const cmpT = (a, b) => cmpId(a.id, b.id);
    if (APP.plTab === "pl" && APP.plCur) {
      const p = APP.pls.find((x) => x.id === APP.plCur);
      if (p) { p.ids.sort(cmpId); savePls(); }
    } else if (APP.mode === "duet" && APP.plTab !== "lib") {
      APP.tracks.sort(cmpT);
      opSort();
    } else {
      APP.lib.sort(cmpT);
    }
    renderPlaylist();
    toast("已恢复加入顺序");
    return;
  }
  if (APP.mode === "duet" && APP.plTab !== "lib") {
    if (!APP.tracks.length) return;
    APP.tracks.sort(cmpH);
    renderPlaylist();
    opSort();
  } else if (APP.plTab === "pl" && APP.plCur) {
    const p = APP.pls.find((x) => x.id === APP.plCur);
    if (!p) return;
    const sorted = plsTracks(p.id).slice().sort(cmpH);
    p.ids = sorted.map((t) => t.id);
    savePls();
    renderPlaylist();
  } else {
    APP.lib.sort(cmpH);
    renderPlaylist();
  }
  toast(kind === "dur" ? "已按时长排序" : kind === "recent" ? "已按最近播放排序" : "已按名称排序");
}

/* ---------- 共同歌单合并视图：把「我这边」和「对方那边」的文件缺口一次看清 ---------- */
function hasLocalFile(t) {
  return !!(t && (t.url || t.blob || t.ref));
}
function mergeGroups() {
  const both = [], mine = [], theirs = [];
  APP.tracks.forEach((t) => {
    if (!hasLocalFile(t)) { theirs.push(t); return; }
    if (t.mine || t.owner === APP.me) mine.push(t);
    else both.push(t);
  });
  return { both, mine, theirs };
}
function mergeSendAll() {
  const { mine } = mergeGroups();
  const list = mine.filter((t) => t.blob);
  const peers = peerList();
  if (!list.length) { toast("没有需要推给对方的歌"); return; }
  if (!peers.length) { toast("还没连上对方，等连上再推"); return; }
  list.forEach((t) => peers.forEach((p) => queueTrackSend(t, p.id)));
  toast("正在把 " + list.length + " 首推给对方");
}
function mergePullAll() {
  const { theirs } = mergeGroups();
  if (!theirs.length) { toast("没有缺的歌，这边都齐了"); return; }
  theirs.forEach((t) => requestTrackFile(t.id, t.owner));
  toast("正在向对方要 " + theirs.length + " 首");
}
function renderMergeView(box) {
  const { both, mine, theirs } = mergeGroups();
  if (UI.plFilterCount) UI.plFilterCount.textContent = APP.tracks.length ? APP.tracks.length + " 首" : "";
  if (!APP.tracks.length) {
    box.innerHTML = '<div class="plEmpty">一起听歌单还是空的<br>先去「我的歌曲」点 ＋ 加歌</div>';
    renderNextUp();
    return;
  }
  const sec = (title, arr, act, actText, tip) => {
    if (!arr.length) return "";
    return '<div class="mergeHead"><b>' + title + '</b><span>' + arr.length + " 首</span>" +
      (act ? '<button class="topBtn" data-act="' + act + '">' + actText + "</button>" : "") + "</div>" +
      arr.map((t) =>
        '<div class="plItem" data-id="' + t.id + '">' +
        '<div class="plIdx">' + (act === "msendall" ? "↑" : act === "mpullall" ? "↓" : "✓") + "</div>" +
        coverSlot(t) +
        '<div class="plMain" data-act="mno"><div class="plName">' + esc(t.name) + "</div>" +
        '<div class="plMeta">' + esc(tip) + "</div></div></div>").join("");
  };
  box.innerHTML =
    sec("双方都有", both, "", "", "两边都有文件，点歌直接播") +
    sec("只有我有", mine, "msendall", "全部推给对方", "对方还缺文件，推过去就能播") +
    sec("只有对方有", theirs, "mpullall", "全部拉下来", "这边缺文件，向对方要一下") +
    '<p class="plsTip">这里按「本机有没有这份文件」分组。两边都补齐后，任何一首都能直接播放。</p>';
  coverLazy(box, APP.tracks);
  renderNextUp();
}

function renderPlaylistBody() {
  syncListCount();
  const box = UI.playlist;
  const q = String(APP.plQuery || "").trim();

  /* ---------- 单机听歌：全部音乐 / 我的歌单 / 收藏 / 最近 ---------- */
  if (APP.mode === "solo") {
    if (APP.plTab === "stat") { renderStats(box); renderNextUp(); return; }
    if (APP.plTab === "pls") { renderPlaylistIndex(box); renderNextUp(); return; }

    let list;
    let emptyText;
    if (APP.plTab === "pl" && APP.plCur) {
      if (!APP.pls.some((x) => x.id === APP.plCur)) { APP.plTab = "pls"; renderPlaylistIndex(box); renderNextUp(); return; }
      list = plsTracks(APP.plCur);
      emptyText = "这个歌单还是空的<br>点上面「📁 导入文件夹」整夹加，或去「全部音乐」点 ＋ 一首首加";
    } else if (APP.plTab === "fav") {
      list = applyFavTag(APP.lib.filter((t) => t.fav));
      emptyText = "还没有收藏的歌";
    } else if (APP.plTab === "recent") {
      list = soloRecentTracks();
      emptyText = "还没有最近播放";
    } else if (APP.plTab === "unheard") {
      list = APP.lib.filter((t) => !isPlayed(t));
      emptyText = "每首歌都听过了";
    } else {
      APP.plTab = "all";
      list = visibleLib();
      emptyText = "我的音乐还是空的<br>点上面「添加歌曲 / 扫描本地歌曲」";
    }
    if (q) list = list.filter((t) => matchQuery(t, q.toLowerCase()));
    list = applyPlFilter(list);
    /* 计数挪到标题行后要保证每个视图都有值：以前这里不写，切到「全部音乐」右边是空的 */
    if (UI.plFilterCount) UI.plFilterCount.textContent = q ? "匹配 " + list.length + " 首" : list.length + " 首";

    const head = (APP.plTab === "pl" && APP.plCur ? plHeadHtml() : "") +
      (APP.plTab === "fav" ? favTagBarHtml() : "");
    if (!list.length) {
      const noMatch = q || (APP.plFilter && APP.plFilter !== "all");
      box.innerHTML = head + '<div class="plEmpty">' +
        (noMatch ? "没有符合条件的歌" : (APP.plTab === "fav" && APP.favTag ? "这个分组里还没有歌" : emptyText)) +
        "</div>";
      renderNextUp();
      return;
    }

    const inPl = APP.plTab === "pl" && APP.plCur;
    const pg = pageSlice(list);
    box.innerHTML = head + virtTopHtml(pg) + pg.shown.map((t, i) => {
      const meta = [];
      if (t.dur) meta.push(fmtTime(t.dur));
      if (t.lrc && t.lrc.length) meta.push("有歌词");
      if (t.state === "sending") meta.push("发送中 " + (t.pct || 0) + "%");
      else if (t.state === "relay") meta.push("上传中转 " + (t.pct || 0) + "%");
      const tagBtn = APP.plTab === "fav"
        ? '<button class="miniBtn" data-act="tag" title="分组标签">🏷</button>' : "";
      const tail = inPl
        ? '<button class="miniBtn del" data-act="plrm" title="移出歌单">✕</button>'
        : '<button class="miniBtn fav ' + (t.fav ? "on" : "off") + '" data-act="fav" title="收藏">' +
            (t.fav ? "★" : "☆") + "</button>" +
          '<button class="miniBtn" data-act="qadd" title="加入自建歌单">＋</button>' + tagBtn;
      return '<div class="plItem' + (t.id === APP.curId ? " cur" : "") + (isPlayed(t) ? " played" : "") +
        '" data-id="' + t.id + '">' +
        idxCell(t, pg, i) +
        coverSlot(t) +
        '<div class="plMain" data-act="play">' +
          '<div class="plName">' + esc(t.name) + "</div>" + noteHtml(t) +
          '<div class="plMeta">' + esc(meta.join(" · ")) + "</div>" +
        "</div>" + tail + "</div>";
    }).join("") + virtBottomHtml(pg) + moreHtml(pg.rest);
    coverLazy(box, pg.shown);
    renderNextUp();
    return;
  }

  /* ---------- 一起听：自建歌单（和单机共用同一份，可整单或逐首导进房间） ---------- */
  if (APP.plTab === "pls") { renderPlaylistIndex(box); renderNextUp(); return; }
  if (APP.plTab === "pl" && APP.plCur) {
    const p = APP.pls.find((x) => x.id === APP.plCur);
    if (!p) { APP.plTab = "pls"; renderPlaylistIndex(box); renderNextUp(); return; }
    let list = plsTracks(APP.plCur);
    const pq = String(APP.plQuery || "").trim().toLowerCase();
    if (pq) list = list.filter((t) => matchQuery(t, pq));
    list = applyPlFilter(list);
    if (UI.plFilterCount) UI.plFilterCount.textContent = list.length + " 首";
    if (!list.length) {
      box.innerHTML = plHeadHtml() +
        '<div class="plEmpty">这个歌单还是空的<br>点上面「📁 导入文件夹」整夹加，或去「全部音乐」点行尾 ＋ 收进来</div>';
      renderNextUp();
      return;
    }
    const pg = pageSlice(list);
    box.innerHTML = plHeadHtml() + virtTopHtml(pg) + pg.shown.map((t, i) => {
      const inQ = !!findInQueue(t.id);
      const meta = [];
      if (t.dur) meta.push(fmtTime(t.dur));
      if (t.lrc && t.lrc.length) meta.push("有歌词");
      if (t.missing) meta.push("文件已释放 · 点一下重选");
      if (inQ) meta.push("已在一起听");
      return '<div class="plItem' + (inQ ? " cur" : "") + (isPlayed(t) ? " played" : "") +
        '" data-id="' + t.id + '">' +
        '<div class="plIdx">' + plIndex(pg, i) + "</div>" +
        coverSlot(t) +
        '<div class="plMain" data-act="qadd">' +
          '<div class="plName">' + esc(t.name) + "</div>" + noteHtml(t) +
          '<div class="plMeta">' + esc(meta.join(" · ")) + "</div>" +
        "</div>" +
        '<button class="miniBtn' + (inQ ? " fav on" : "") + '" data-act="qadd" title="加入一起听">' +
          (inQ ? "✓" : "＋") + "</button></div>";
    }).join("") + virtBottomHtml(pg) + moreHtml(pg.rest);
    coverLazy(box, pg.shown);
    renderNextUp();
    return;
  }

  /* ---------- 一起听：一起听歌单 / 我的歌曲 / 收藏 / 最近 ---------- */
  /* 「我的歌曲」= 长期保存的本地列表，「一起听」= 本次房间的歌单 */
  if (APP.plTab === "lib") {
    /* 以前这里只算了计数不真过滤：搜索框在「我的歌曲」里等于没用 */
    let list = visibleLib();
    if (q) list = list.filter((t) => matchQuery(t, q.toLowerCase()));
    list = applyPlFilter(list);
    if (UI.plFilterCount) UI.plFilterCount.textContent = q ? "匹配 " + list.length + " 首" : list.length + " 首";
    if (!APP.lib.length) {
      box.innerHTML = '<div class="plEmpty">我的列表还是空的，点上面「添加歌曲 / 扫描本地歌曲」</div>';
      renderNextUp();
      return;
    }
    if (!list.length) {
      box.innerHTML = '<div class="plEmpty">没有符合条件的歌</div>';
      renderNextUp();
      return;
    }
    const pg = pageSlice(list);
    const addable = list.filter((t) => !findInQueue(t.id) && (t.blob || t.url || t.ref)).length;
    box.innerHTML = addAllHtml(addable) + roomImportHtml() + virtTopHtml(pg) + pg.shown.map((t, i) => {
      const inQ = !!findInQueue(t.id);
      const meta = [];
      if (t.dur) meta.push(fmtTime(t.dur));
      if (t.lrc && t.lrc.length) meta.push("有歌词");
      if (t.state === "sending") meta.push("发送中 " + (t.pct || 0) + "%");
      else if (t.state === "relay") meta.push("上传中转 " + (t.pct || 0) + "%");
      if (t.missing) meta.push("文件已释放 · 点一下重选");
      if (!t.mine) meta.push("对方给的");
      if (inQ) meta.push("已在一起听");
      return '<div class="plItem' + (inQ ? " cur" : "") + (isPlayed(t) ? " played" : "") + '" data-id="' + t.id + '">' +
        '<div class="plIdx">' + plIndex(pg, i) + "</div>" +
        coverSlot(t) +
        '<div class="plMain" data-act="qadd">' +
          '<div class="plName">' + esc(t.name) + "</div>" + noteHtml(t) +
          '<div class="plMeta">' + esc(meta.join(" · ")) + "</div>" +
        "</div>" +
        '<button class="miniBtn' + (inQ ? " fav on" : "") + '" data-act="qadd" title="加入一起听">' +
          (inQ ? "✓" : "＋") + "</button>" +
        "</div>";
    }).join("") + virtBottomHtml(pg) + moreHtml(pg.rest);
    coverLazy(box, pg.shown);
    renderNextUp();
    return;
  }

  let list = visibleTracks();
  if (q) list = list.filter((t) => matchQuery(t, q.toLowerCase()));
  list = applyPlFilter(list);
  if (APP.plTab === "merge") { renderMergeView(box); return; }
  if (UI.plFilterCount) {
    UI.plFilterCount.textContent = q ? "匹配 " + list.length + " 首"
      : ((APP.plTab === "duet" && !q) ? "" : "显示 " + list.length + " 首");
  }
  if (!APP.tracks.length) {
    box.innerHTML = '<div class="plEmpty">一起听歌单还是空的<br>切到「我的歌曲」或「歌单」点 ＋ 加进来</div>';
    renderNextUp();
    return;
  }
  if (!list.length) {
    box.innerHTML = '<div class="plEmpty">没有符合条件的歌</div>';
    renderNextUp();
    return;
  }
  const pg = pageSlice(list);
  const favHead = APP.plTab === "fav" ? favTagBarHtml() : "";
  box.innerHTML = favHead + virtTopHtml(pg) + pg.shown.map((t, i) => {
    const meta = [];
    if (t.dur) meta.push(fmtTime(t.dur));
    if (t.lrc && t.lrc.length) meta.push("有歌词");
    if (t.state === "sending") meta.push("发送中 " + (t.pct || 0) + "%");
    else if (t.state === "recv") meta.push("接收中 " + (t.pct || 0) + "%");
    else if (t.ref) meta.push("在本机，播放时读取");
    else if (t.missing) meta.push("文件已释放");
    else if (!t.url) meta.push("等待对方传输");
    if (t.reqId || t.req) meta.push((t.reqId === APP.me ? "我" : (t.req || "好友")) + " 点歌");
    if (APP.reorder) meta.push("按住 ☰ 上下拖动");

    const head = '<div class="plItem' + (t.id === APP.curId ? " cur" : "") + (APP.reorder ? " reorder" : "") +
      (isPlayed(t) ? " played" : "") + '" data-id="' + t.id + '">' +
      '<div class="plIdx' + (APP.reorder ? " grip" : "") + '">' + (APP.reorder ? "☰" : plIndex(pg, i)) + "</div>";
    const main = '<div class="plMain" data-act="play">' +
      '<div class="plName">' + esc(t.name) + "</div>" + noteHtml(t) +
      '<div class="plMeta">' + esc(meta.join(" · ")) + "</div>" +
      "</div>";
    const tagBtn = APP.plTab === "fav"
      ? '<button class="miniBtn" data-act="tag" title="分组标签">🏷</button>' : "";
    const tail = APP.reorder
      ? '<button class="miniBtn" data-act="up">↑</button><button class="miniBtn" data-act="down">↓</button>'
      : '<button class="miniBtn fav ' + (t.fav ? "on" : "off") + '" data-act="fav" title="收藏">' +
        (t.fav ? "★" : "☆") + "</button>" +
        '<button class="miniBtn del" data-act="del" title="从歌单删除">✕</button>' + tagBtn;
    return head + coverSlot(t) + main + tail + "</div>";
  }).join("") + virtBottomHtml(pg) + moreHtml(pg.rest);
  coverLazy(box, pg.shown);
  renderNextUp();
}

/* 传歌过程中只改这一行的进度文字；整表重绘在长歌单上会明显掉帧 */
function paintTrackPct(t) {
  if (!t || !UI.playlist) return false;
  const row = UI.playlist.querySelector('.plItem[data-id="' + String(t.id).replace(/"/g, "") + '"]');
  if (!row) return false;
  const meta = row.querySelector(".plMeta");
  if (!meta) return false;
  const label = t.state === "sending" ? "发送中 " : t.state === "recv" ? "接收中 " : "";
  if (!label) return false;
  const want = label + (t.pct || 0) + "%";
  const parts = meta.textContent ? meta.textContent.split(" · ") : [];
  for (let i = 0; i < parts.length; i++) {
    if (parts[i].indexOf("发送中 ") === 0 || parts[i].indexOf("接收中 ") === 0) {
      if (parts[i] === want) return true;
      parts[i] = want;
      meta.textContent = parts.join(" · ");
      return true;
    }
  }
  /* 还没有进度这一项（刚开始传），就地补上，避免整表重绘 */
  parts.push(want);
  meta.textContent = parts.join(" · ");
  return true;
}

/* 长歌单：超过阈值时按滚动位置只渲染可视窗口（虚拟滚动）；短列表仍分批 */
const VIRT_MIN = 200;
const VIRT = { rowH: 74, on: false, mKey: "" };
function virtBody() {
  return UI.sheetList ? UI.sheetList.querySelector(".sheetBody") : null;
}
function virtOffset() {
  const body = virtBody();
  if (!body || !UI.playlist) return 0;
  return Math.max(0, UI.playlist.getBoundingClientRect().top - body.getBoundingClientRect().top + body.scrollTop);
}
function virtMeasure(total) {
  if (!UI.playlist) return;
  /* 行高只和「当前页 + 歌曲数量」有关：同一屏滚动时不再重复读取布局，
     避免每次 scroll 都触发强制回流（长歌单滚动更跟手） */
  const key = (APP.plTab || "") + "|" + (APP.plCur || "") + "|" + (APP.favTag || "") + "|" + (total || 0);
  if (key === VIRT.mKey) return;
  const row = UI.playlist.querySelector(".plItem");
  if (!row) return;
  const h = row.offsetHeight + 8;
  if (h > 40 && Math.abs(h - VIRT.rowH) > 3) VIRT.rowH = h;
  VIRT.mKey = key;
}
function pageSlice(list) {
  VIRT.on = false;
  /* 排序模式要能看到全部歌曲才能拖动，不做分批 */
  if (APP.reorder) return { shown: list, rest: 0, virt: null };
  const total = list.length;
  if (total <= VIRT_MIN) {
    /* 直接全画出来，不再分 120 首一批让人一路点「显示更多」。
       封面有 IntersectionObserver 兜着，不会因为行多了就一次性发一堆请求。 */
    return { shown: list, rest: 0, virt: null };
  }
  VIRT.on = true;
  virtMeasure(total);
  const body = virtBody();
  /* rel = 歌单顶部已经滚出可视区的高度 */
  const rel = Math.max(0, (body ? body.scrollTop : 0) - virtOffset());
  const vh = (body && body.clientHeight) || 640;
  const over = 8;
  let start = Math.max(0, Math.floor(rel / VIRT.rowH) - over);
  let end = Math.min(total, Math.ceil((rel + vh) / VIRT.rowH) + over);
  if (end - start < 40) end = Math.min(total, start + 40);
  return { shown: list.slice(start, end), rest: 0, virt: { start: start, end: end, total: total } };
}
function virtTopHtml(pg) {
  if (!pg.virt || !pg.virt.start) return "";
  return '<div class="virtGap" style="height:' + Math.round(pg.virt.start * VIRT.rowH) + 'px"></div>';
}
function virtBottomHtml(pg) {
  if (!pg.virt) return "";
  const rest = pg.virt.total - pg.virt.end;
  if (rest <= 0) return "";
  return '<div class="virtGap" style="height:' + Math.round(rest * VIRT.rowH) + 'px"></div>';
}
/* 虚拟滚动时行内序号要接着全局位置，不能从 1 重新开始 */
function plIndex(pg, i) {
  return (pg && pg.virt ? pg.virt.start : 0) + i + 1;
}
/* 正在播放的那首：序号位置换成跳动的小音量条 */
function idxCell(t, pg, i) {
  if (t && APP.curId && t.id === APP.curId) {
    return '<div class="plIdx eq" title="正在播放"><i></i><i></i><i></i></div>';
  }
  return '<div class="plIdx">' + plIndex(pg, i) + "</div>";
}
function moreHtml(rest) {
  return rest > 0
    ? '<button class="plMore" data-act="more">显示更多（还有 ' + rest + ' 首）</button>'
    : "";
}
/* 「我的歌曲」里还没进一起听的歌，给一个一键全加 */
function addAllHtml(n) {
  return n > 0
    ? '<button class="plMore addAll" data-act="addall">一键全部加入一起听（' + n + ' 首）</button>'
    : "";
}
/* 一起听：「我的歌曲」页顶部给一个按自建歌单整单导入的入口 */
function roomImportHtml() {
  return APP.pls.length
    ? '<button class="plMore addAll" data-act="roomimport">按歌单导入房间（' + APP.pls.length + ' 个歌单）</button>'
    : "";
}

function toggleFav(id) {
  const t = findTrack(id);
  if (!t) return;
  t.fav = !t.fav;
  saveTrack(t);
  renderPlaylist();
  toast(t.fav ? "已收藏「" + t.name + "」" : "已取消收藏");
  /* 一起听：同一首歌的收藏状态同步给房间里的人 */
  if (APP.mode === "duet" && APP.room) {
    const q = findInQueue(t.id) || findInQueue(localId(t.id));
    if (q) publish({ k: "fav", id: q.id, on: !!t.fav, name: t.name, size: t.size || 0 });
  }
}
/* 房主把当前一起听歌单里的收藏整包发一份，方便中途进来的人看到一致的收藏 */
function publishFavList() {
  if (!APP.room || APP.mode !== "duet") return;
  const list = APP.tracks.filter((t) => t.fav).slice(0, 300)
    .map((t) => ({ id: t.id, name: t.name, size: t.size || 0 }));
  if (list.length) publish({ k: "fav_list", list: list });
}

function setPlTab(tab) {
  APP.plTab = tab;
  if (tab !== "pl") APP.plCur = "";
  if (tab !== "fav") APP.favTag = "";
  APP.plLimit = 120;      // 切页回到首屏行数，避免上一页滚到底后新页面一次性画太多
  try { closeToolsMore(); } catch (e) {}   // 选完工具就把面板收起来
  syncTabs();
  renderPlaylist();
}

function setReorder(on) {
  APP.reorder = on;
  const b = $("#btnReorder");
  if (b) b.textContent = on ? "完成" : "排序";
  if (on) {
    APP.plQuery = "";
    if (UI.plSearch) UI.plSearch.value = "";
    setPlTab(APP.mode === "solo" ? "all" : "duet");
    toast("拖动 ☰ 调整顺序，也可以用 ↑ ↓", 3000);
  } else {
    renderPlaylist();
  }
}

/* 排序模式：按住左边的 ☰ 上下拖动 */
let _rdrag = null;
UI.playlist.addEventListener("pointerdown", (e) => {
  if (!APP.reorder) return;
  if (!e.target.closest(".plIdx")) return;
  const item = e.target.closest(".plItem");
  if (!item) return;
  _rdrag = { item, moved: false };
  item.classList.add("dragging");
  try { item.setPointerCapture(e.pointerId); } catch (err) {}
});
UI.playlist.addEventListener("pointermove", (e) => {
  if (!_rdrag) return;
  const y = e.clientY;
  const others = Array.from(UI.playlist.querySelectorAll(".plItem")).filter((x) => x !== _rdrag.item);
  let before = null;
  for (const el of others) {
    const r = el.getBoundingClientRect();
    if (y < r.top + r.height / 2) { before = el; break; }
  }
  if (before) {
    if (_rdrag.item.nextElementSibling !== before) UI.playlist.insertBefore(_rdrag.item, before);
  } else if (UI.playlist.lastElementChild !== _rdrag.item) {
    UI.playlist.appendChild(_rdrag.item);
  }
  _rdrag.moved = true;
});
function endDrag() {
  if (!_rdrag) return;
  _rdrag.item.classList.remove("dragging");
  const moved = _rdrag.moved;
  _rdrag = null;
  if (!moved) return;
  const map = {};
  APP.tracks.forEach((t) => { map[t.id] = t; });
  const ids = Array.from(UI.playlist.querySelectorAll(".plItem")).map((el) => el.getAttribute("data-id"));
  const next = ids.map((id) => map[id]).filter(Boolean);
  if (next.length !== APP.tracks.length) { renderPlaylist(); return; }
  APP.tracks = next;
  saveOrder();
  renderPlaylist();
  opSort();
}
UI.playlist.addEventListener("pointerup", endDrag);
UI.playlist.addEventListener("pointercancel", endDrag);

/* 整份歌单顺序同步（一次发全量，比一条条 move 更稳） */
function opSort() {
  if (!APP.mqs.length) return;
  APP.plVer++;
  APP.plBy = APP.me;
  const msg = {
    k: "pl_op", from: APP.me, ver: APP.plVer, by: APP.plBy, op: "sort",
    ids: APP.tracks.map((t) => t.id),
  };
  publish(msg);
  setTimeout(() => publish(msg), 400);
}


/* ===================== 长按歌单行 → 重命名（v1.52.0） =====================
   歌单一多，改名要先点进歌单再找 ✎（首页那排甚至没有 ✎）。
   现在按住任意歌单行 0.55 秒直接弹改名框；松手后那一下 click 会被吃掉，
   不会顺手把歌单打开。按在按钮（删除 / 播放 / ＋）或封面上不算，那是它们自己的操作。 */
let _lp = null;          // { pid, row, x, y, timer }
let _lpEat = false;      // 刚长按过：吃掉紧随其后的那次 click

function lpStop() {
  if (_lp && _lp.timer) { clearTimeout(_lp.timer); }
  if (_lp && _lp.row) _lp.row.classList.remove("lp-hi");
  _lp = null;
}
function lpFire() {
  if (!_lp) return;
  const job = _lp;
  _lp = null;
  _lpEat = true;                       // 这次手势的手抬起来不要再触发点击
  try { haptic("longPress"); } catch (e) {}
  if (job.row) {
    job.row.classList.add("lp-hi");
    setTimeout(() => { if (job.row) job.row.classList.remove("lp-hi"); }, 420);
  }
  renamePlaylist(job.pid);
}
function lpBind(box) {
  if (!box || box._lpBound) return;
  box._lpBound = true;
  box.addEventListener("pointerdown", (e) => {
    if (e.button && e.button !== 0) return;                        // 只认左键 / 手指
    const row = e.target.closest(".plsItem");
    if (!row) return;
    const pid = row.getAttribute("data-pid") || row.getAttribute("data-cpid");
    if (!pid) return;
    if (e.target.closest("button") || e.target.closest(".plsCover")) return;
    lpStop();
    _lp = {
      pid: pid, row: row, x: e.clientX, y: e.clientY,
      timer: setTimeout(lpFire, 550),
    };
  });
  /* 安卓长按会弹「复制 / 全选」系统菜单，正好盖住改名框 */
  box.addEventListener("contextmenu", (e) => {
    if (e.target.closest(".plsItem")) e.preventDefault();
  });
}
lpBind(UI.playlist);
lpBind($("#plsHomeList"));
document.addEventListener("pointermove", (e) => {
  if (!_lp) return;
  if (Math.abs(e.clientX - _lp.x) > 10 || Math.abs(e.clientY - _lp.y) > 10) lpStop();  // 在滚动，不是长按
}, { passive: true });
document.addEventListener("pointerup", lpStop, { passive: true });
document.addEventListener("pointercancel", lpStop, { passive: true });
/* 每一次新的按下都是新手势：先把「吃掉 click」的标志复位，免得误吃下一次点击 */
document.addEventListener("pointerdown", () => { _lpEat = false; }, true);
document.addEventListener("click", (e) => {
  if (!_lpEat) return;
  _lpEat = false;
  e.stopPropagation();
  e.preventDefault();
}, true);
/* ===================== 歌词（.lrc） ===================== */
/* 解析成 [{t: 秒, text: 歌词}]，同一句有多个时间标签也能处理 */
function parseLrc(text) {
  const out = [];
  String(text || "").split(/\r?\n/).forEach((raw) => {
    let body = raw.replace(/\[[^\]]*\]/g, "").trim();
    if (!body) return;
    /* 增强 LRC：<mm:ss.xx> 是逐字时间轴，用来做逐字高亮；
       普通 LRC 没有这些标签，words 为 null，退回整行渐变填充 */
    const words = parseLrcWords(body);
    if (words) body = body.replace(/<[^>]*>/g, "").trim();
    if (!body) return;
    const re = /\[(\d{1,2}):(\d{1,2})(?:[.:](\d{1,3}))?\]/g;
    let mm;
    while ((mm = re.exec(raw))) {
      let t = Number(mm[1]) * 60 + Number(mm[2]);
      if (mm[3]) t += Number("0." + mm[3].slice(0, 2).padEnd(2, "0"));
      out.push({ t, text: body, words: words || undefined, raw: raw.replace(/\[[^\]]*\]/g, "").trim() });
    }
  });
  out.sort((a, b) => a.t - b.t);
  /* 双语 LRC：同一个时间戳连着两行，通常是「原文 + 译文」，把后一行并成 tr 显示 */
  const merged = [];
  for (let i = 0; i < out.length; i++) {
    const l = out[i];
    const prev = merged[merged.length - 1];
    if (prev && !prev.tr && Math.abs(prev.t - l.t) < 0.02 && prev.text !== l.text) {
      prev.tr = l.text;
      continue;
    }
    merged.push(l);
  }
  return merged.slice(0, 2000);
}

/* 解析一行里的 <mm:ss.xx> 逐字时间戳；没有两个以上就当作普通歌词 */
function parseLrcWords(s) {
  const re = /<(\d{1,2}):(\d{1,2})(?:[.:](\d{1,3}))?>/g;
  const words = [];
  let last = 0, cur = null, mm, any = false;
  const secOf = (a, b, c) => {
    let t = Number(a) * 60 + Number(b);
    if (c) t += Number("0." + String(c).slice(0, 2).padEnd(2, "0"));
    return t;
  };
  while ((mm = re.exec(s))) {
    any = true;
    if (cur != null) {
      const w = s.slice(last, mm.index);
      if (w) words.push({ t: cur, text: w });
    }
    cur = secOf(mm[1], mm[2], mm[3]);
    last = re.lastIndex;
  }
  if (!any) return null;
  if (cur != null) {
    const tail = s.slice(last);
    if (tail) words.push({ t: cur, text: tail });
  }
  return words.length > 1 ? words : null;
}

/* 把已解析的歌词还原成 .lrc 文本，用来补给后来进房间的人 */
function lrcStamp(sec) {
  const m = Math.floor(sec / 60);
  const s = sec - m * 60;
  return String(m).padStart(2, "0") + ":" + s.toFixed(2).padStart(5, "0");
}
function lrcTextOf(t) {
  if (!t || !Array.isArray(t.lrc) || !t.lrc.length) return "";
  return t.lrc.map((l) => {
    const head = "[" + lrcStamp(l.t) + "]" + (l.raw != null ? l.raw : (l.text || ""));
    return l.tr ? head + "\n[" + lrcStamp(l.t) + "]" + l.tr : head;
  }).join("\n");
}
/* 刚连上时把歌单里已有的歌词单独发给对方（新加歌词时也会实时同步） */
function sendLrcToPeer(p) {
  if (!p || !p.paired) return;
  APP.tracks.forEach((t) => {
    const text = lrcTextOf(t);
    const plain = text ? "" : String(t.lrcText || "");
    if (!text && !plain) return;
    publish({
      k: "lrc", from: APP.me, to: p.id, id: t.id, plain: !text,
      name: t.name, size: t.size || 0, text: text || plain,
    });
  });
}

/* 歌词偏移：正数让歌词延后，负数让歌词提前（只影响本机显示，不改变音频） */
const LRC_OFF_KEY = "duet_lrcOff_v1";
const LRC_SIZE_KEY = "duet_lrcsize_v1";
APP.lrcOff = 0;
try { APP.lrcOff = clamp(Number(JSON.parse(localStorage.getItem(LRC_OFF_KEY) || "0")) || 0, -5, 5); } catch (e) {}
try { const v = localStorage.getItem(LRC_SIZE_KEY); if (v === "s" || v === "m" || v === "l") APP.lrcSize = v; } catch (e) {}
function applyLrcSize() {
  if (UI.lyrics) {
    UI.lyrics.classList.remove("lyrS", "lyrL");
    if (APP.lrcSize === "s") UI.lyrics.classList.add("lyrS");
    else if (APP.lrcSize === "l") UI.lyrics.classList.add("lyrL");
  }
  if (UI.btnLrcSize) UI.btnLrcSize.textContent = "字号 " + ({ s: "小", m: "中", l: "大" }[APP.lrcSize] || "中");
}
function cycleLrcSize() {
  APP.lrcSize = APP.lrcSize === "s" ? "m" : APP.lrcSize === "m" ? "l" : "s";
  try { localStorage.setItem(LRC_SIZE_KEY, APP.lrcSize); } catch (e) {}
  applyLrcSize();
  updateLyric(true);
}

function renderLrcOff() {
  const el = $("#lrcOff");
  const v = Number(APP.lrcOff) || 0;
  if (el) el.textContent = "歌词偏移 " + (v > 0 ? "+" : "") + v.toFixed(1) + " 秒";
  const cal = $("#lrcCalVal");
  if (cal) cal.textContent = (v > 0 ? "+" : "") + v.toFixed(1) + " 秒";
  const slider = $("#lrcCalSlider");
  if (slider && Math.abs(Number(slider.value) - v) > 0.001) slider.value = String(v);
}

function setLrcOff(v) {
  APP.lrcOff = clamp(Math.round((Number(v) || 0) * 10) / 10, -5, 5);
  try { localStorage.setItem(LRC_OFF_KEY, JSON.stringify(APP.lrcOff)); } catch (e) {}
  renderLrcOff();
  updateLyric(true);
  renderLrcCal();
}

/* 可视化校准：拖滑块实时改偏移；「以当前句校准」把当前播放位置对到正在唱的那句 */
function calcLrcOff(cur, lineT) {
  return clamp(Math.round((Number(cur) - Number(lineT)) * 10) / 10, -5, 5);
}
function toggleLrcCal(force) {
  const el = $("#lrcCal");
  if (!el) return;
  const on = force === undefined ? el.classList.contains("hidden") : !!force;
  el.classList.toggle("hidden", !on);
  const adv = $("#lrcAdv");            // 微调按钮跟着一起展开，收起后不占一屏
  if (adv) adv.classList.toggle("hidden", !on);
  const b = $("#btnLrcCal");
  if (b) b.classList.toggle("on", on);
  if (on) renderLrcCal();
}
function renderLrcCal() {
  const el = $("#lrcCal");
  if (!el || el.classList.contains("hidden")) return;
  const t = findTrack(APP.curId);
  const lines = t && Array.isArray(t.lrc) ? t.lrc : [];
  const line = APP.lrcIdx >= 0 && lines[APP.lrcIdx] ? lines[APP.lrcIdx] : null;
  const l = $("#lrcCalLine");
  if (l) l.textContent = line ? line.text : "（还没走到歌词行）";
  const n = $("#lrcCalTime");
  if (n) n.textContent = audio.src && isFinite(audio.currentTime)
    ? "当前位置 " + fmtTime(Math.max(0, audio.currentTime - (APP.lrcOff || 0))) : "未播放";
  const v = Number(APP.lrcOff) || 0;
  const vv = $("#lrcCalVal");
  if (vv) vv.textContent = (v > 0 ? "+" : "") + v.toFixed(1) + " 秒";
  const s = $("#lrcCalSlider");
  if (s && Math.abs(Number(s.value) - v) > 0.001) s.value = String(v);
}
function alignLrcToCurrentLine() {
  const t = findTrack(APP.curId);
  if (!t || !Array.isArray(t.lrc) || !t.lrc.length) { hint("这首歌还没有滚动歌词"); return; }
  if (!audio.src || !isFinite(audio.currentTime)) { hint("先播放这首歌，再校准"); return; }
  if (APP.lrcIdx < 0) { hint("等歌词唱到第一句，再点「以当前句校准」"); return; }
  const off = calcLrcOff(audio.currentTime, t.lrc[APP.lrcIdx].t);
  setLrcOff(off);
  hint("已校准：偏移 " + (off > 0 ? "+" : "") + off.toFixed(1) + " 秒（只影响本机显示）", 4000);
}
function seekLrcLineStart() {
  const t = findTrack(APP.curId);
  if (!t || !Array.isArray(t.lrc) || APP.lrcIdx < 0) { hint("先让它唱到一句歌词"); return; }
  if (!audio.src || !isFinite(audio.duration) || audio.duration <= 0) return;
  APP.localIntentTs = Date.now();
  audio.currentTime = Math.max(0, Math.min(audio.duration, t.lrc[APP.lrcIdx].t + (APP.lrcOff || 0)));
  updateLyric(true);
  onLocalAction();
}

function renderLyrics() {
  const t = findTrack(APP.curId);
  const lines = t && Array.isArray(t.lrc) && t.lrc.length ? t.lrc : null;
  const plain = t && !lines && t.lrcText ? String(t.lrcText) : "";
  APP.lrcIdx = -1;
  /* 面板要重建，逐字染色的缓存跟着失效，否则新节点会带着旧的 class 状态 */
  _lyrWordIdx = -1;
  _lyrWordLast = -2;
  if (!lines && !plain) {
    UI.lyrics.innerHTML = "";
    show(UI.lyrics, false);
    const tools = $("#lrcTools");
    if (tools) show(tools, false);
    return;
  }
  if (lines) {
    UI.lyrics.innerHTML = lines.map((l, i) => {
      const tr = l.tr ? '<span class="lyrTr">' + esc(l.tr) + "</span>" : "";
      if (l.words && l.words.length > 1) {
        return '<div class="lyrLine wl" data-i="' + i + '" title="点一下跳到这句">' +
          l.words.map((w) => '<span class="lyrWord" data-t="' + w.t + '">' + esc(w.text) + "</span>").join("") +
          tr + "</div>";
      }
      return '<div class="lyrLine" data-i="' + i + '" title="点一下跳到这句"><span class="lyrFill">' + esc(l.text) + "</span>" + tr + "</div>";
    }).join("");
    show(UI.lyrics, true);
    const tools = $("#lrcTools");
    if (tools) show(tools, true);
    renderLrcOff();
    updateLyric(true);
    return;
  }
  /* 只有纯文本歌词：能看，但没有时间轴，不自动滚动 */
  UI.lyrics.innerHTML = plain.split(/\r?\n/).map((l) => l.trim()).filter(Boolean)
    .map((l) => '<div class="lyrLine">' + esc(l) + "</div>").join("");
  show(UI.lyrics, true);
  const tools = $("#lrcTools");
  if (tools) show(tools, false);
}

/* 播放页迷你歌词：当前句 + 下一句，点一下进歌词页 */
function renderMiniLyr(t, idx) {
  const box = $("#miniLyr");
  if (!box) return;
  if (!t || !Array.isArray(t.lrc) || !t.lrc.length || idx < 0 || !t.lrc[idx]) {
    box.classList.add("hidden");
    return;
  }
  box.classList.remove("hidden");
  const a = $("#miniLyrNow"), b = $("#miniLyrNext");
  if (a) a.textContent = t.lrc[idx].text || "";
  if (b) b.textContent = (t.lrc[idx + 1] && t.lrc[idx + 1].text) || "";
}

/* 歌词行集合缓存：updateLyric 每 250ms 被调一次，以前每拍都 querySelectorAll(".lyrLine")。
   歌词面板只在换歌 / 重新匹配歌词时才重建，用「首节点 + 行数」当版本号即可发现重建。 */
let _lyrRows = null, _lyrRowsN = 0, _lyrRowsFirst = null;
let _lyrWordIdx = -1, _lyrWordLast = -2;
function lyrRows() {
  const n = UI.lyrics.children.length;
  const fc = UI.lyrics.firstElementChild;
  if (!_lyrRows || _lyrRowsN !== n || _lyrRowsFirst !== fc) {
    _lyrRowsN = n;
    _lyrRowsFirst = fc;
    _lyrRows = UI.lyrics.querySelectorAll(".lyrLine");
  }
  return _lyrRows;
}

function updateLyric(force) {
  const t = findTrack(APP.curId);
  if (!t || !Array.isArray(t.lrc) || !t.lrc.length) {
    if (UI.stageLyr) UI.stageLyr.textContent = "";
    renderMiniLyr(t, -1);
    return;
  }
  if (!audio.src) return;
  const cur = audio.currentTime - (APP.lrcOff || 0);
  let idx = -1;
  for (let i = 0; i < t.lrc.length; i++) {
    if (t.lrc[i].t <= cur + 0.05) idx = i;
    else break;
  }
  renderMiniLyr(t, idx);
  if (UI.stageLyr) UI.stageLyr.textContent = idx >= 0 ? t.lrc[idx].text : "";
  if (!UI.lyrics.children.length) return;
  const rows = lyrRows();
  if (idx !== APP.lrcIdx || force) {
    APP.lrcIdx = idx;
    rows.forEach((el, i) => {
      const on = i === idx;
      el.classList.toggle("active", on);
      if (!on) {
        el.style.setProperty("--p", "0%");
        el.querySelectorAll(".lyrWord").forEach((w) => w.classList.remove("done", "now"));
      }
    });
    if (idx >= 0 && rows[idx] && UI.lyrics.clientHeight > 0) {
      /* 只滚歌词框自己的 scrollTop。用 scrollIntoView 会把外层整页一起滚动，
         用户滑上去看封面/设置时，下一句歌词一来页面就被拽回歌词区 */
      const box = UI.lyrics;
      const br = box.getBoundingClientRect();
      const rr = rows[idx].getBoundingClientRect();
      const target = box.scrollTop + (rr.top - br.top) - (br.height - rr.height) / 2;
      const max = Math.max(0, box.scrollHeight - box.clientHeight);
      try { box.scrollTo({ top: Math.max(0, Math.min(max, target)), behavior: "smooth" }); }
      catch (e) { box.scrollTop = Math.max(0, Math.min(max, target)); }
    }
  }
  /* 按「这一行到下个时间戳」的进度，逐字把字染亮 */
  if (idx >= 0 && rows[idx]) {
    const start = t.lrc[idx].t;
    const next = idx + 1 < t.lrc.length ? t.lrc[idx + 1].t : start + 4;
    const span = Math.max(0.5, next - start);
    const pct = Math.max(0, Math.min(100, ((cur - start) / span) * 100));
    const fill = rows[idx].querySelector(".lyrFill");
    if (fill) fill.style.setProperty("--p", pct.toFixed(1) + "%");
    /* 逐字歌词：已唱过的字变亮，当前字用强调色。
       以前每拍把这一行所有字都 toggle 一遍（10 个字就是 20 次 class 读写，每秒 80 次），
       可实际上只有跨字的那一刻才需要改 —— 记住上次的结果，没跨字就整段跳过。 */
    const ws = rows[idx].querySelectorAll(".lyrWord");
    if (ws.length) {
      let lastOn = -1;
      for (let i = 0; i < ws.length; i++) {
        if (Number(ws[i].getAttribute("data-t")) <= cur + 0.02) lastOn = i;
      }
      if (_lyrWordIdx !== idx || _lyrWordLast !== lastOn) {
        _lyrWordIdx = idx;
        _lyrWordLast = lastOn;
        ws.forEach((el, i) => {
          el.classList.toggle("done", i < lastOn);
          el.classList.toggle("now", i === lastOn);
        });
      }
    }
    const cbar = $("#lrcCalBarFill");
    if (cbar) cbar.style.width = pct.toFixed(1) + "%";
  }
  renderLrcCal();
}

/* 把匹配/手动的歌词装到指定歌曲上，并同步给对方 */
function applyLrcHit(t, text, synced, silent) {
  if (!t || !text) return false;
  /* 台港曲库搜出来的多是繁体：写进歌单前统一转简体，落库/同步/海报就都是简体
     （本身就是简体的过一遍原样返回，代价可忽略） */
  let payload = t2sText(String(text));
  if (synced) {
    const lines = parseLrc(payload);
    if (!lines.length) return false;
    t.lrc = lines;
    t.lrcText = "";
    payload = lrcTextOf(t);
  } else {
    t.lrc = null;
    t.lrcText = payload.trim();
  }
  saveTrack(t);
  if (t.id === APP.curId) renderLyrics();
  renderPlaylist();
  publish({ k: "lrc", from: APP.me, id: t.id, plain: !synced, name: t.name, size: t.size || 0, text: payload });
  if (!silent) hint(synced ? "歌词已加上，对方也会看到" : "歌词已加上（纯文本，不滚动），对方也会看到");
  return true;
}

function applyLrcText(text) {
  const t = findTrack(APP.curId);
  if (!t) { hint("先在歌单里点一首歌，再给它加歌词"); return; }
  if (!applyLrcHit(t, text, true, true)) { hint("没解析出歌词，看看是不是标准 [mm:ss] 格式的 .lrc"); return; }
  hint("歌词已加上（" + t.lrc.length + " 行），对方也会看到");
}

/* ---------- 在线歌词自动匹配（LRCLIB 公开接口：多候选 + 智能挑选 + 纯文本兜底） ---------- */
const LRC_MIN_SCORE = 0.7;
const LRC_VER_WORD = /^(live|现场版?|演唱会版?|伴奏|纯音乐|翻唱|cover|remix|dj版?|demo|试听版?|片段|完整版?|无损|高音质|hq|hd|acoustic|清唱|合唱版?|对唱版?|混音|重制版?|新版|女声版|男声版|粤语版?|国语版?|英文版?|日语版?|台版|港版|剧场版?|演奏版?|慢摇|抖音版?)$/i;

function isVerWord(s) {
  return LRC_VER_WORD.test(String(s || "").trim().replace(/[\s·._\-()（）]/g, ""));
}

/* 只按分隔符切「歌手-歌名」，不把英文名里的连字符（G-Eazy）切坏 */
function lrcSplitParts(s) {
  const txt = String(s || "");
  let parts = txt.split(/\s+[-–—－]\s*|\s*[-–—－]\s+/).filter(Boolean);
  if (parts.length !== 2 && parts.length !== 3 && /[\u4e00-\u9fa5]/.test(txt)) {
    parts = txt.split(/\s*[-–—－]\s*/).filter(Boolean);
  }
  parts = parts.map((x) => x.trim()).filter(Boolean);
  return parts.length === 2 || parts.length === 3 ? parts : null;
}

/* 从文件名生成多个「歌名+歌手」候选：01.、艺人-歌名、歌名-艺人、【歌手】、括号版本词、feat.、繁简体
   artistHint：歌曲自带的歌手（媒体库扫描 / 文件标签 / 手填）。有它的时候，「歌名+这个歌手」
   会被排到最前面——文件名里没有歌手时，只按歌名搜就会撞到同名不同人的版本。 */
function lyricCandidates(name, artistHint) {
  const raw = String(name || "").replace(/\.(mp3|m4a|aac|flac|wav|ogg|oga|opus|wma|ape|mka|amr|mp4)$/i, "").trim();
  const brs = [];
  const base = raw
    .replace(/【([^】]{1,24})】/g, (m, s) => { brs.push(s); return " "; })
    .replace(/\[([^\]]{1,24})\]/g, (m, s) => { brs.push(s); return " "; })
    .replace(/[（(]([^)）]{1,24})[)）]/g, (m, s) => { brs.push(s); return " "; })
    .replace(/^\s*\d{1,3}\s*[.、,，_\-–—\s]+/, "")
    .replace(/[_]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  const noFeat = base.replace(/\s*(?:feat\.?|ft\.?|with)\s+.*$/i, "").trim();
  const out = [];
  const seen = Object.create(null);
  const push = (title, artist) => {
    const tt = String(title || "").trim(), aa = String(artist || "").trim();
    if (!tt || tt.length > 80) return;
    [false, true].forEach((simp) => {
      const t2 = simp ? toSimp(tt) : tt;
      const a2 = simp ? toSimp(aa) : aa;
      const key = (t2 + "|" + a2).toLowerCase();
      if (key in seen) return;
      seen[key] = 1;
      out.push({ title: t2, artist: a2 });
    });
  };
  const artists = brs.filter((s) => s && s.length <= 20 && !isVerWord(s));
  const hint = String(artistHint || "").trim();
  const hintOk = !!hint && hint.length <= 24 && !isVerWord(hint) && /[\u4e00-\u9fa5A-Za-z0-9]/.test(hint);

  /* 先按「可信度」攒段对，再排一次序。以前是边算边 push，顺序被「谁更长」决定，
     所以「歌名 - 歌手」这种反过来写的文件名，正确的那一对经常排在后面被搜完名额挤掉。 */
  const pairs = [];
  const addPair = (title, artist, w) => {
    const tt = String(title || "").trim(), aa = String(artist || "").trim();
    if (!tt || tt.length > 80) return;
    for (let i = 0; i < pairs.length; i++) {
      if (pairs[i].title.toLowerCase() === tt.toLowerCase() &&
        pairs[i].artist.toLowerCase() === aa.toLowerCase()) {
        if (w > pairs[i].w) pairs[i].w = w;
        return;
      }
    }
    pairs.push({ title: tt, artist: aa, w: w });
  };

  const parts = lrcSplitParts(base);
  /* 用歌手线索认领段位：跟自带歌手最像的那一段就是歌手。
     认领到了方向就确定了，不再靠长度猜——「歌名 - 歌手」就是靠这一步不再搜空。 */
  let who = -1;
  if (hintOk && parts && parts.length) {
    let bv = 0;
    parts.forEach((s, i) => {
      const v = lrcArtistSim(s, hint);
      if (v > bv) { bv = v; who = i; }
    });
    if (bv < 0.5) who = -1;
  }
  if (parts && parts.length === 2) {
    const other = who >= 0 ? 1 - who : (parts[0].length >= parts[1].length ? 0 : 1);
    if (who >= 0) {
      addPair(parts[other], parts[who], 10);      /* 认领成功：方向确定 */
    } else {
      addPair(parts[other], parts[1 - other], 8); /* 猜的：长的先当歌名 */
      addPair(parts[1 - other], parts[other], 7); /* 反过来也一定要试 */
    }
    /* 自带歌手比文件名里那段更可信：切出来的歌名 + 自带歌手，最优先 */
    if (hintOk) addPair(parts[other], hint, 12);
  } else if (parts) {
    /* 三段（「歌手 - 专辑 - 歌名」居多）：中段当专辑，两头各配一次 */
    addPair(parts[1], parts[0], 7);
    addPair(parts[2], parts[1], 6);
    addPair(parts[0], parts[1], 5);
    addPair(parts[2], parts[0], 5);
    addPair(parts[1], parts[2], 4);
    if (hintOk) addPair(parts[2], hint, 9);
  }
  /* 有些曲库不用破折号，直接拿空格隔（「周杰伦 十年」）。有歌手线索时把那段剥掉，
     剩下的当歌名——只有跟自带歌手对得上才动手，免得把「Love Story」这种歌名切坏 */
  if (!parts && hintOk) {
    const toks = base.split(/\s+/).filter(Boolean);
    let cut = null;
    for (let len = Math.min(3, toks.length - 1); len >= 1 && !cut; len--) {
      for (let i = 0; i + len <= toks.length; i++) {
        const seg = toks.slice(i, i + len).join(" ");
        if (lrcArtistSim(seg, hint) >= 0.7) {
          const rest = toks.slice(0, i).concat(toks.slice(i + len)).join(" ").trim();
          if (rest && rest.length >= 1) cut = rest;
          break;
        }
      }
    }
    if (cut) addPair(cut, hint, 13);
  }
  /* 【歌手】歌名 / 歌名【歌手】 */
  if (artists.length) {
    addPair(base, artists[0], 6);
    addPair((parts && parts[parts.length - 1]) || base, artists[0], 7);
  }
  /* 只有歌名、没有歌手 */
  if (hintOk) addPair(noFeat || base, hint, 8);
  addPair(noFeat || base, "", 4);
  /* 整串当歌名：只有「歌名本来就带破折号」才用得上，放最后 */
  if (base !== (noFeat || base)) addPair(base, hintOk ? hint : "", 3);
  else addPair(base, "", 2);

  pairs.sort((x, y) => y.w - x.w);
  pairs.forEach((p) => push(p.title, p.artist));
  return out.slice(0, 14);
}

function fetchJsonRes(url, ms) {
  return new Promise((res) => {
    let done = false;
    const finish = (v) => { if (!done) { done = true; res(v); } };
    const ctl = typeof AbortController === "function" ? new AbortController() : null;
    const timer = setTimeout(() => {
      try { if (ctl) ctl.abort(); } catch (e) {}
      finish({ ok: false, status: 0, data: null });
    }, ms || 8000);
    try {
      const opt = { headers: { Accept: "application/json" } };
      if (ctl) opt.signal = ctl.signal;
      fetch(url, opt)
        .then((r) => {
          const status = r ? r.status : 0;
          if (!r || !r.ok) { clearTimeout(timer); finish({ ok: false, status: status, data: null }); return null; }
          return r.json().then((j) => { clearTimeout(timer); finish({ ok: true, status: status, data: j }); });
        })
        .catch(() => { clearTimeout(timer); finish({ ok: false, status: 0, data: null }); });
    } catch (e) { clearTimeout(timer); finish({ ok: false, status: 0, data: null }); }
  });
}

function lrcSim(a, b) {
  const x = normTxt(a), y = normTxt(b);
  if (!x || !y) return 0;
  if (x === y) return 1;
  if (x.indexOf(y) >= 0 || y.indexOf(x) >= 0) return 0.9;
  return simRatio(x, y);
}

/* 拼音比对：只认「完全相同」或「一方包含另一方」，不做部分相似——
   拼音的字符级重合没有意义（wangxinling 和 guangliang 会撞一堆字母） */
function lrcPySim(a, b) {
  try {
    if (typeof PY_DICT === "undefined" || !PY_DICT || typeof pyOf !== "function") return 0;
    const x = pyOf(a).full.replace(/\s+/g, ""), y = pyOf(b).full.replace(/\s+/g, "");
    if (!x || !y) return 0;
    if (x === y) return 1;
    if (x.length >= 4 && y.length >= 4 && (x.indexOf(y) >= 0 || y.indexOf(x) >= 0)) return 0.85;
    return 0;
  } catch (e) { return 0; }
}

/* 歌手相似度：先按字面，字面对不上再看拼音（光良 / Guang Liang） */
function lrcArtistSim(a, b) {
  const s = lrcSim(a, b);
  if (s >= 0.55) return s;
  return Math.max(s, lrcPySim(a, b));
}

/* 歌手是否对得上：1 相符 / 0 说不清（两边缺一边）/ -1 明显是别人
   同名不同人的版本（原唱/翻唱/群星/伴奏）就是靠这一条挡掉的 */
function lrcArtistCheck(item, artist) {
  const a = String(artist || "").trim();
  const ia = String((item && item.artistName) || "").trim();
  if (!a || !ia) return 0;
  const s = lrcArtistSim(ia, a);
  if (s >= 0.55) return 1;
  if (s < 0.3) return -1;
  return 0;
}

/* 歌名像不像（0~1，低于 0.62 直接不算）+ 歌手 + 时长接近程度，综合打分 */
function lrcScoreOf(item, cand, dur) {
  let ts = lrcSim(item.trackName, cand.title);
  let as = cand.artist ? lrcArtistSim(item.artistName, cand.artist) : 0.5;
  /* 文件名顺序猜错时（歌名-歌手 / 歌手-歌名 都试过），把歌名和歌手交换再算一次，
     否则明明搜到的是同一首歌，也会因为角色对调被判 0 分 */
  let flipped = false;
  if (cand.artist) {
    const ts2 = lrcSim(item.trackName, cand.artist);
    const as2 = lrcArtistSim(item.artistName, cand.title);
    if (ts2 * 0.65 + as2 * 0.35 > ts * 0.65 + as * 0.35) { ts = ts2; as = as2; flipped = true; }
  }
  if (ts < 0.62) return 0;
  /* 候选里有歌手、结果里也有歌手，但明显不是同一个人 → 直接 0
     （「歌词配到别人版本」的主因：同名不同歌手、群星翻唱、纯伴奏）
     注意用「对齐后」的 as：角色对调过时，cand.artist 其实是歌名，再拿它比歌手必然判错 */
  if (cand.artist && (flipped ? as < 0.3 : lrcArtistCheck(item, cand.artist) < 0)) return 0;
  let ds = 0.5;
  const d0 = Number(dur) || 0, d1 = Number(item.duration) || 0;
  if (d0 > 0 && d1 > 0) {
    const diff = Math.abs(d1 - d0);
    ds = diff <= 2 ? 1 : diff <= 8 ? 0.75 : diff <= 20 ? 0.4 : 0;
  }
  /* 有歌手：歌名 45% + 歌手 35% + 时长 20%；没歌手：歌手这 35% 分不给，靠歌名和时长 */
  let s = cand.artist
    ? (ts * 0.45 + as * 0.35 + ds * 0.2)
    : (ts * 0.55 + ds * 0.25 + 0.1);
  if (item.syncedLyrics) s += 0.06;
  if (item.instrumental) s -= 0.4;
  if (!item.syncedLyrics && !item.plainLyrics) s = 0;
  /* 歌手过滤：设了「只看这位歌手」时，同名不同人的版本降权 */
  const af = String(APP.lrcArtist || "").trim();
  if (af && item.artistName) {
    const am = lrcSim(item.artistName, af);
    if (am >= 0.6) s += 0.1;
    else if (am < 0.25) s -= 0.15;
  }
  return Math.min(1, s);
}

/* 礼貌限速：两次请求至少间隔 450ms，遇到 429 等 3 秒重试一次 */
let _lrcAt = 0;
async function lrcSearchOnce(url) {
  for (let i = 0; i < 2; i++) {
    const wait = Math.max(0, 450 - (Date.now() - _lrcAt));
    if (wait) await new Promise((r) => setTimeout(r, wait));
    _lrcAt = Date.now();
    const res = await fetchJsonRes(url, 8000);
    if (res.status === 429) { await new Promise((r) => setTimeout(r, 3000)); continue; }
    if (!res.ok) return [];
    return Array.isArray(res.data) ? res.data : [];
  }
  return [];
}

/* ---------- 多源歌词搜索：LRCLIB（同步）+ lyrics.ovh / Lyrist（纯文本兜底） ---------- */
const LRC_SRC = { lrclib: "LRCLIB", ovh: "lyrics.ovh", lyrist: "Lyrist", kugou: "酷狗", netease: "网易云", lib: "共享库" };

/* ---------- 取外链的两条通道：原生插件优先，班级站代理兜底 ---------- */
/* 酷狗、网易云都不给 CORS 头，WebView 里直连必被浏览器拦。按能力降级：
   APK 里有 LyricHttp 原生插件就直接取（单机、熄屏都行）；
   没有就请班级站代取（网页版、旧版 APK 走这条）；
   两条都没有就返回 null —— 调用方跳过那个源，不影响 LRCLIB 这些能直连的。 */
const LRC_HTTP = { hubDown: 0, ok: 0, fail: 0, via: "" };
function lrcHubBase() {
  try {
    const m = String(lanHubUrl() || "").match(/^(wss?):\/\/([^/?#]+)/);
    if (!m) return "";
    return (m[1] === "wss" ? "https://" : "http://") + m[2];
  } catch (e) { return ""; }
}
function lrcNativeHttp() {
  try {
    const C = window.Capacitor;
    const P = C && C.Plugins && C.Plugins.LyricHttp;
    return P && typeof P.get === "function" ? P : null;
  } catch (e) { return null; }
}
async function lrcHttpGet(url, referer) {
  const P = lrcNativeHttp();
  if (P) {
    try {
      const r = await P.get({ url: url, referer: referer || "" });
      if (r && r.status >= 200 && r.status < 300 && typeof r.body === "string" && r.body) {
        LRC_HTTP.ok++; LRC_HTTP.via = "原生";
        return r.body;
      }
    } catch (e) {}
  }
  const base = lrcHubBase();
  if (base && Date.now() - LRC_HTTP.hubDown > 60000) {
    try {
      const u = base + "/api/lyrics/proxy?u=" + encodeURIComponent(url) +
        (referer ? "&r=" + encodeURIComponent(referer) : "");
      const res = await fetchJsonRes(withToken(u), 9000);
      if (res && res.ok && res.data && typeof res.data.t === "string") {
        LRC_HTTP.ok++; LRC_HTTP.via = "中转";
        return res.data.t;
      }
    } catch (e) {}
    /* 失败一次冷却一分钟，否则每首歌都要白等 9 秒超时 */
    LRC_HTTP.hubDown = Date.now();
    LRC_HTTP.fail++;
  }
  return null;
}

function b64ToText(b64) {
  try {
    const bin = atob(String(b64 || "").replace(/\s+/g, ""));
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    return new TextDecoder("utf-8").decode(bytes);
  } catch (e) { return ""; }
}

/* 酷狗：中文歌覆盖最全、带逐行时间轴。搜索给候选，再按 id+accesskey 换 LRC。
   它的搜索框只认「歌名-歌手」这种破折号写法，空格拼一起会返回 0 条（实测），
   所以按「歌名-歌手 → 歌名」两轮试，哪轮有候选就用哪轮。 */
async function lrcSrcKugou(title, artist) {
  const out = [];
  const ti = String(title || "").trim(), ar = String(artist || "").trim();
  const kws = [];
  if (ti && ar) kws.push(ti + "-" + ar, ti);
  else if (ti) kws.push(ti);
  if (!kws.length) return out;
  let cands = [];
  for (const kw of kws) {
    const raw = await lrcHttpGet(
      "https://krcs.kugou.com/search?ver=1&man=yes&client=mobi&keyword=" +
      encodeURIComponent(kw) + "&duration=&hash=", "https://www.kugou.com/");
    if (!raw) continue;
    let j = null;
    try { j = JSON.parse(raw); } catch (e) { continue; }
    const list = (j && (j.candidates || j.ugccandidates)) || [];
    if (list.length) { cands = list; break; }
  }
  for (const c of cands.slice(0, 3)) {
    if (!c || !c.id || !c.accesskey) continue;
    const draw = await lrcHttpGet(
      "https://lyrics.kugou.com/download?ver=1&client=pc&id=" + encodeURIComponent(c.id) +
      "&accesskey=" + encodeURIComponent(c.accesskey) + "&fmt=lrc&charset=utf8",
      "https://www.kugou.com/");
    if (!draw) continue;
    let dj = null;
    try { dj = JSON.parse(draw); } catch (e) { continue; }
    const text = b64ToText(dj && dj.content).trim();
    if (!text) continue;
    const synced = /\[\d{1,2}:\d{1,2}/.test(text.slice(0, 400));
    out.push(lrcNormItem("kugou", c.song || title, c.singer || artist,
      Number(c.duration) || 0, synced ? text : "", synced ? "" : text));
  }
  return out;
}

/* 网易云：曲库最全，但接口非官方、字段随时可能变 —— 抓不到就当这个源没有。
   它的搜索吃空格写法，但也留一轮纯歌名兜底。 */
async function lrcSrcNetease(title, artist) {
  const out = [];
  const ti = String(title || "").trim(), ar = String(artist || "").trim();
  const qs = [];
  if (ti && ar) qs.push(ti + " " + ar, ti);
  else if (ti) qs.push(ti);
  if (!qs.length) return out;
  let songs = [];
  for (const q of qs) {
    const raw = await lrcHttpGet(
      "https://music.163.com/api/search/get/web?s=" + encodeURIComponent(q) + "&type=1&limit=10",
      "https://music.163.com/");
    if (!raw) continue;
    let j = null;
    try { j = JSON.parse(raw); } catch (e) { continue; }
    const list = (j && j.result && j.result.songs) || [];
    if (list.length) { songs = list; break; }
  }
  for (const s of songs.slice(0, 4)) {
    if (!s || !s.id) continue;
    const draw = await lrcHttpGet(
      "https://music.163.com/api/song/lyric?id=" + encodeURIComponent(s.id) + "&lv=1&kv=1&tv=-1",
      "https://music.163.com/");
    if (!draw) continue;
    let dj = null;
    try { dj = JSON.parse(draw); } catch (e) { continue; }
    const text = String((dj && dj.lrc && dj.lrc.lyric) || "").trim();
    if (!text || text.length < 8) continue;
    const names = (s.artists || s.ar || []).map((x) => x && x.name).filter(Boolean).join("/");
    const synced = /\[\d{1,2}:\d{1,2}/.test(text.slice(0, 400));
    out.push(lrcNormItem("netease", s.name || title, names || artist,
      Math.round((Number(s.duration) || 0) / 1000), synced ? text : "", synced ? "" : text));
  }
  return out;
}

/* ---------- 共享歌词库：存在班级站上，两个人共用 ---------- */
/* 谁搜到的歌词都写一份进去，另一台设备直接命中：不用再求外网、也不怕第三方接口关停。 */
const LRC_LIB = { n: 0, hit: 0, miss: 0, put: 0, down: 0 };
function lrcLibKey(t) {
  if (!t) return "";
  const nm = normTxt(t.name);
  if (!nm) return "";
  return (nm + "|" + normTxt(t.artist || "")).slice(0, 160);
}
async function lrcLibGet(t) {
  const k = lrcLibKey(t);
  const base = lrcHubBase();
  if (!k || !base || Date.now() - LRC_LIB.down < 30000) return null;
  try {
    const res = await fetchJsonRes(withToken(base + "/api/duet/lrc?k=" + encodeURIComponent(k)), 6000);
    if (!res || !res.ok || !res.data) { LRC_LIB.down = Date.now(); return null; }
    LRC_LIB.n = Number(res.data.n) || LRC_LIB.n;
    if (!res.data.hit || !res.data.text) { LRC_LIB.miss++; return null; }
    LRC_LIB.hit++;
    return { text: String(res.data.text), synced: !!res.data.synced, from: String(res.data.from || "库") };
  } catch (e) { LRC_LIB.down = Date.now(); return null; }
}
function lrcLibPut(t, text, synced, from) {
  const k = lrcLibKey(t);
  const base = lrcHubBase();
  if (!k || !base || !text) return;
  const body = JSON.stringify({
    k: k, text: String(text).slice(0, 400000), synced: !!synced,
    name: String(t.name || "").slice(0, 120), artist: String(t.artist || "").slice(0, 120),
    dur: Number(t.dur) || 0, from: String(from || ""),
  });
  try {
    fetch(withToken(base + "/api/duet/lrc"), {
      method: "POST",
      headers: Object.assign({ "Content-Type": "application/json" },
        (typeof DUET_TOKEN === "string" && DUET_TOKEN) ? { "X-Duet-Token": DUET_TOKEN } : {}),
      body: body,
    }).then((r) => r.json()).then((d) => {
      if (d && d.ok) { LRC_LIB.put++; LRC_LIB.n = Number(d.n) || LRC_LIB.n; }
    }).catch(() => {});
  } catch (e) {}
}

function lrcNormItem(source, title, artist, dur, syncedText, plainText) {
  return {
    trackName: title || "", artistName: artist || "", duration: Number(dur) || 0,
    syncedLyrics: syncedText || "", plainLyrics: plainText || "", source,
  };
}

/* 把搜索框里的一整串拆成「歌名 + 歌手」。坑在顺序：曲库里既有「歌手 - 歌名」也有
   「歌名 - 歌手」，靠长度猜谁是谁必然有一半猜反，猜反的那一半会整页搜空。
   所以这里不猜死——有歌手线索（歌曲自带歌手 / 歌手框）就按「哪段更像这个歌手」定方向，
   没有线索就把两种顺序都返回，让上层两个都搜一遍。 */
function lrcQueryPairs(q, hint) {
  const s = String(q || "").trim();
  const h = String(hint || "").trim();
  const m = s.match(/^(.{1,40}?)\s+[-–—－]\s+(.+)$/) || s.match(/^(.{1,40}?)[-–—－](.+)$/);
  if (!m) return [{ title: s, artist: h }];
  const a = m[1].trim(), b = m[2].trim();
  if (!a || !b) return [{ title: s, artist: h }];
  if (h) {
    const va = lrcArtistSim(a, h), vb = lrcArtistSim(b, h);
    /* 有一段明显更像歌手：它就是歌手，另一段是歌名；两种都留着，像的那条排前面 */
    const p1 = vb > va ? { title: a, artist: b } : { title: b, artist: a };
    const p2 = vb > va ? { title: b, artist: a } : { title: a, artist: b };
    return [p1, p2];
  }
  /* 没有歌手线索：两种顺序都搜（歌名通常更长，长的排前面只为了快点命中） */
  return a.length >= b.length
    ? [{ title: a, artist: b }, { title: b, artist: a }]
    : [{ title: b, artist: a }, { title: a, artist: b }];
}

async function lrcSrcLrclib(title, artist) {
  const out = [];
  const seen = Object.create(null);
  const add = (arr) => {
    (arr || []).forEach((x) => {
      if (!x || !x.trackName) return;
      const key = String(x.id || x.trackName + "|" + x.artistName + "|" + x.duration);
      if (seen[key]) return;
      seen[key] = 1;
      out.push(lrcNormItem("lrclib", x.trackName, x.artistName, x.duration, x.syncedLyrics, x.plainLyrics));
      if (x.instrumental) out[out.length - 1].instrumental = true;
    });
  };
  const u1 = "https://lrclib.net/api/search?track_name=" + encodeURIComponent(title) +
    (artist ? "&artist_name=" + encodeURIComponent(artist) : "");
  add(await lrcSearchOnce(u1));
  /* 两个字段是「各自模糊匹配」，歌名歌手写反了照样能返回一堆不相干的。
     所以不能只看「有没有结果」，要看「有没有像这首歌的」；不像就补全文搜索。
     以前这一步只在 0 条时才走，反序时返回一堆无关结果 → 直接卡死，一条也搜不到。 */
  const like = () => out.some((x) => lrcSim(x.trackName, title) >= 0.62);
  if (!like()) {
    const q = (title + " " + artist).trim();
    add(await lrcSearchOnce("https://lrclib.net/api/search?q=" + encodeURIComponent(q)));
  }
  if (!like()) add(await lrcSearchOnce("https://lrclib.net/api/search?q=" + encodeURIComponent(title)));
  return out;
}

/* lyrics.ovh：先搜出「歌名 + 歌手」，再取歌词（纯文本） */
async function lrcSrcOvh(title, artist) {
  const out = [];
  const picks = [];
  if (artist) picks.push({ title, artist });
  const sug = await fetchJsonRes("https://api.lyrics.ovh/suggest/" + encodeURIComponent(title), 7000);
  if (sug.ok && sug.data && Array.isArray(sug.data.data)) {
    sug.data.data.slice(0, 3).forEach((x) => {
      const ti = x && x.title ? String(x.title) : "";
      const ar = x && x.artist && x.artist.name ? String(x.artist.name) : "";
      if (ti && ar) picks.push({ title: ti, artist: ar });
    });
  }
  const seen = Object.create(null);
  for (const p of picks.slice(0, 3)) {
    const key = (p.title + "|" + p.artist).toLowerCase();
    if (seen[key]) continue;
    seen[key] = 1;
    if (artist && lrcArtistSim(p.artist, artist) < 0.42) continue;
    const r = await fetchJsonRes("https://api.lyrics.ovh/v1/" +
      encodeURIComponent(p.artist) + "/" + encodeURIComponent(p.title), 8000);
    if (!r.ok || !r.data || !r.data.lyrics) continue;
    out.push(lrcNormItem("ovh", p.title, p.artist, 0, "", r.data.lyrics));
    if (out.length >= 2) break;
    await new Promise((res) => setTimeout(res, 200));
  }
  return out;
}

/* Lyrist（纯文本，歌手可选） */
async function lrcSrcLyrist(title, artist) {
  const out = [];
  const url = "https://lyrist.vercel.app/api/" + encodeURIComponent(title) +
    (artist ? "/" + encodeURIComponent(artist) : "");
  const r = await fetchJsonRes(url, 7000);
  if (!r.ok || !r.data || !r.data.lyrics) return out;
  out.push(lrcNormItem("lyrist", r.data.title || title, r.data.artist || artist || "", 0, "", r.data.lyrics));
  return out;
}

/* 三源并发搜索，按歌词内容去重 */
async function lrcSearchAllSources(title, artist) {
  /* 五个源同时问。酷狗、网易云在浏览器里直连不了，走 lrcHttpGet 的通道；
     通道不可用时它们立刻返回空数组，不会拖慢 LRCLIB 这些能直连的。 */
  const lists = await Promise.all([
    lrcSrcLrclib(title, artist).catch(() => []),
    lrcSrcOvh(title, artist).catch(() => []),
    lrcSrcLyrist(title, artist).catch(() => []),
    lrcSrcKugou(title, artist).catch(() => []),
    lrcSrcNetease(title, artist).catch(() => []),
  ]);
  const seen = Object.create(null);
  const out = [];
  lists.forEach((arr) => (arr || []).forEach((x) => {
    const text = String(x.syncedLyrics || x.plainLyrics || "").trim();
    if (!text) return;
    const key = (normTxt(x.trackName) + "|" + normTxt(x.artistName) + "|" +
      normTxt(text).slice(0, 60)).toLowerCase();
    if (seen[key]) return;
    seen[key] = 1;
    out.push(x);
  }));
  return out;
}

/* 为一首歌找最合适的歌词：候选逐个搜，按歌名 / 歌手 / 时长综合挑，最后关键词兜底。
   歌手优先用歌曲自带的（媒体库扫描 / 文件标签 / 手填），文件名里没写歌手也能对上人；
   歌手对不上的版本一律不收，实在一个都收不到才退一步按「歌名 + 时长」硬凑。 */
async function matchLyricForTrack(t) {
  if (!t) return null;
  /* 0) 先查共享库：这首歌以前搜到过就直接用。滚动歌词直接返回，
     只有纯文本的先记着当兜底——能搜到滚动的就用滚动的。 */
  let libPlain = null;
  try {
    const lib = await lrcLibGet(t);
    if (lib && lib.text) {
      if (lib.synced) {
        return {
          text: lib.text, synced: true, score: 1, loose: false, from: "lib",
          item: {
            trackName: t.name || "", artistName: t.artist || "", source: "lib",
            syncedLyrics: lib.text, plainLyrics: "",
          },
        };
      }
      libPlain = lib;
    }
  } catch (e) {}
  const hint = String(t.artist || "").trim();
  const cands = lyricCandidates(t.name, hint);
  if (!cands.length) return null;
  /* 拼音词典是懒加载的：这里顺手催一下，后面的歌（批量补歌词）就能用上拼音比对 */
  try { if (!PY_DICT && typeof loadPyDict === "function") loadPyDict(); } catch (e) {}
  const dur = Number(t.dur) || (t.id === APP.curId ? Number(audio.duration) || 0 : 0) || 0;
  let best = null, bs = 0;      /* 歌手对得上（或判断不了）的最佳 */
  let loose = null, ls = 0;     /* 歌手对不上、但歌名和时长特别硬的最佳 */
  const take = (item, cand) => {
    if (!item || !item.trackName) return;
    const s = lrcScoreOf(item, cand, dur);
    if (!s) return;
    if (hint) {
      const v = lrcArtistCheck(item, hint);
      if (v < 0) {
        /* 歌手明确对不上：不进正选，只留个兜底候选 */
        if (s > ls) { ls = s; loose = item; }
        return;
      }
      if (v > 0) { const s2 = Math.min(1, s + 0.06); if (s2 > bs) { bs = s2; best = item; } return; }
    }
    if (s > bs) { bs = s; best = item; }
  };
  const consider = (arr, cand) => {
    (arr || []).forEach((item) => take(item, cand));
  };
  /* 1) LRCLIB：按候选逐个搜。繁简两种写法在 normTxt 下 key 相同，合并成一条，
     否则「繁 + 简」两份候选会把搜索名额吃掉一半，真正该搜的排在后面被挤掉 */
  let tried = 0;
  const doneKey = Object.create(null);
  for (const c of cands) {
    const ck = normTxt(c.title) + "|" + normTxt(c.artist);
    if (doneKey[ck]) continue;
    doneKey[ck] = 1;
    if (tried >= 9) break;
    tried++;
    const arr = await lrcSrcLrclib(c.title, c.artist);
    consider(arr, c);
    if (bs >= 0.9) break;
    /* 繁体查询没命中就换简体再搜一次（同一条候选，不额外占名额） */
    const st = toSimp(c.title), sa = toSimp(c.artist);
    if ((st !== c.title || sa !== c.artist) && !arr.some((x) => lrcSim(x.trackName, c.title) >= 0.62)) {
      consider(await lrcSrcLrclib(st, sa), { title: st, artist: sa });
      if (bs >= 0.9) break;
    }
  }
  /* 2) LRCLIB 没找到高分版本时，再问 lyrics.ovh / Lyrist 两个纯文本源（试前 2 个带歌手的候选） */
  if (!best || bs < 0.9) {
    const pcs = [];
    for (const c of cands) {
      if (!c.artist) continue;
      pcs.push(c);
      if (pcs.length >= 2) break;
    }
    if (!pcs.length && cands[0]) pcs.push(cands[0]);
    for (const pc of pcs) {
      const lists = await Promise.all([
        lrcSrcOvh(pc.title, pc.artist).catch(() => []),
        lrcSrcLyrist(pc.title, pc.artist).catch(() => []),
      ]);
      lists.forEach((arr) => consider(arr, pc));
      if (bs >= 0.9) break;
    }
  }
  /* 3) 关键词兜底：用候选里的纯歌名搜，比拿整串文件名更准（歌名-歌手也能命中） */
  if (!best || bs < LRC_MIN_SCORE) {
    const kws = [];
    cands.forEach((c) => {
      const k = String(c.title || "").trim();
      if (k && kws.indexOf(k) < 0) kws.push(k);
    });
    for (const kw of kws.slice(0, 3)) {
      const arr = await lrcSearchOnce("https://lrclib.net/api/search?q=" + encodeURIComponent(kw));
      const norm = (arr || []).map((x) =>
        lrcNormItem("lrclib", x.trackName, x.artistName, x.duration, x.syncedLyrics, x.plainLyrics));
      cands.forEach((c) => consider(norm, c));
      if (bs >= 0.9) break;
    }
  }
  let pick = null, score = 0, isLoose = false;
  if (best && bs >= LRC_MIN_SCORE) { pick = best; score = bs; }
  else if (loose && ls >= 0.8) { pick = loose; score = ls; isLoose = true; }
  if (!pick) return null;
  const text = String(pick.syncedLyrics || pick.plainLyrics || "").trim();
  if (!text) return null;
  return { text, synced: !!pick.syncedLyrics, item: pick, score, loose: isLoose };
}

/* ---------- 歌词搜索抽屉：多源结果 + 歌手过滤 ---------- */
const LRC_ARTIST_KEY = "duet_lrcArtist_v1";
let _lrcHits = [];
let _lrcSearchSeq = 0;
try { APP.lrcArtist = String(localStorage.getItem(LRC_ARTIST_KEY) || ""); } catch (e) { APP.lrcArtist = ""; }

function setLrcSearchStatus(text, state) {
  const s = $("#lrcSearchText");
  if (s) s.textContent = text;
  const d = $("#lrcSearchDot");
  if (d) d.className = "dot" + (state ? " " + state : "");
}

function renderLrcResults(items, msg, state) {
  _lrcHits = items || [];
  const box = $("#lrcResults");
  if (box) {
    box.innerHTML = _lrcHits.map((it, i) => {
      const x = it.x || {};
      const syn = !!x.syncedLyrics;
      const dur = Number(x.duration) || 0;
      return '<div class="lrcItem" data-i="' + i + '">' +
        '<div class="liMain"><div class="liName">' + esc(x.trackName || "（无标题）") + "</div>" +
        '<div class="liSub">' + esc(x.artistName || "未知歌手") + (dur ? " · " + fmtTime(dur) : "") +
        " · 匹配 " + Math.round((it.score || 0) * 100) + "%</div></div>" +
        '<div class="liTags"><span class="liTag ' + (syn ? "syn" : "") + '">' + (syn ? "同步" : "纯文本") + "</span>" +
        '<span class="liTag src">' + esc(LRC_SRC[x.source] || "在线") + "</span></div></div>";
    }).join("");
  }
  setLrcSearchStatus(msg || "", state || "");
}

function openLrcSheet() {
  const t = findTrack(APP.curId);
  const q = $("#lrcQ");
  if (q) q.value = t ? biPretty(t.name) : "";
  const a = $("#lrcArtist");
  /* 默认填当前这首歌自己的歌手（媒体库/标签/手填），搜索就能带上歌手；
     这首歌没有歌手信息时才用上次手动填的过滤词 */
  if (a) a.value = (t && String(t.artist || "").trim()) || APP.lrcArtist || "";
  const nm = $("#lrcCurName");
  if (nm) nm.textContent = t ? "当前歌曲：" + biPretty(t.name) : "先点一首歌，再搜歌词";
  const tag = $("#lrcCurTag");
  if (tag) tag.textContent = t ? ((Array.isArray(t.lrc) && t.lrc.length) || t.lrcText ? "已有歌词" : "无歌词") : "";
  /* 把当前歌词放进粘贴框，方便直接改错字/调时间轴 */
  const paste = $("#lrcPaste");
  if (paste) paste.value = t ? (lrcTextOf(t) || String(t.lrcText || "")) : "";
  renderLrcResults([], t ? "点「搜索」查三个源，或直接「自动选最佳」" : "先回到播放页点一首歌", "");
  openSheet("lrc");
  if (t) runLrcSearch();
}

async function runLrcSearch() {
  const t = findTrack(APP.curId);
  const qEl = $("#lrcQ"), aEl = $("#lrcArtist");
  const rawQ = String((qEl && qEl.value) || "").trim() || (t ? biPretty(t.name) : "");
  if (!rawQ) { setLrcSearchStatus("先输入歌名再搜索", "warn"); return; }
  const filter = String((aEl && aEl.value) || "").trim();
  APP.lrcArtist = filter;
  /* 注意：这里不写 localStorage —— 填进来的可能是「这首歌的歌手」，
     存成全局偏好会把下一首（歌手不同）搜空。只有用户自己敲字才持久化。 */
  /* 歌手线索：歌手框 > 歌曲自带歌手。用它认领「哪段是歌手」，反着写的文件名才不会搜空 */
  const hint = filter || (t ? String(t.artist || "").trim() : "");
  const pairs = lrcQueryPairs(rawQ, hint);
  const title = pairs[0].title || rawQ;
  const seq = ++_lrcSearchSeq;
  renderLrcResults([], "正在多源搜索「" + title + "」…", "warn");
  const wrap = $("#lrcSearchProg"), bar = $("#lrcSearchProgBar");
  if (wrap) wrap.classList.remove("hidden");
  if (bar) bar.style.width = "35%";
  /* 两种顺序都搜一遍再合并去重：文件名叫「歌手-歌名」还是「歌名-歌手」都能命中 */
  let list = [];
  try {
    const res = await Promise.all(pairs.map((p) => lrcSearchAllSources(p.title, p.artist).catch(() => [])));
    const seen = Object.create(null);
    res.forEach((arr) => (arr || []).forEach((x) => {
      const text = String(x.syncedLyrics || x.plainLyrics || "").trim();
      if (!text) return;
      const k = (normTxt(x.trackName) + "|" + normTxt(x.artistName) + "|" + normTxt(text).slice(0, 60)).toLowerCase();
      if (seen[k]) return;
      seen[k] = 1;
      list.push(x);
    }));
  } catch (e) {}
  if (seq !== _lrcSearchSeq) return;
  if (bar) bar.style.width = "100%";
  setTimeout(() => { if (wrap && seq === _lrcSearchSeq) wrap.classList.add("hidden"); }, 500);
  const dur = t ? (Number(t.dur) || 0) : 0;
  const scored = [];
  (list || []).forEach((x) => {
    /* 每条结果按每一种顺序各打一次分，取最高——顺序猜错也只是低分，不会整页消失 */
    let s = 0;
    pairs.forEach((p) => {
      let v = lrcScoreOf(x, { title: p.title, artist: p.artist }, dur);
      if (!v) v = lrcSim(x.trackName, p.title) * 0.8;
      if (!v) return;
      if (x.syncedLyrics) v = Math.min(1, v + 0.05);
      if (v > s) s = v;
    });
    if (!s) return;
    /* 歌手对不上只降权，不再直接丢掉：以前这里是硬 return，
       歌手框里填的是「歌名」时（顺序反了）会把整页结果全过滤成空白 */
    if (filter && x.artistName && lrcArtistSim(x.artistName, filter) < 0.42) s *= 0.55;
    scored.push({ x, score: s });
  });
  scored.sort((a, b) => b.score - a.score ||
    (b.x.syncedLyrics ? 1 : 0) - (a.x.syncedLyrics ? 1 : 0));
  const top = scored.slice(0, 24);
  if (!top.length) {
    renderLrcResults([], "没搜到匹配的歌词；换个歌名，或清空歌手过滤再试", "err");
    return;
  }
  const nSyn = top.filter((z) => z.x.syncedLyrics).length;
  renderLrcResults(top, "找到 " + top.length + " 条（同步 " + nSyn + " 条），点一条即可套用", "ok");
}

function applyLrcResult(i) {
  const hit = _lrcHits[i];
  const t = findTrack(APP.curId);
  if (!hit || !t) return;
  const text = String((hit.x && (hit.x.syncedLyrics || hit.x.plainLyrics)) || "").trim();
  const synced = !!(hit.x && hit.x.syncedLyrics);
  if (!text || !applyLrcHit(t, text, synced, false)) {
    setLrcSearchStatus("这条歌词是空的，换一条试试", "err");
    return;
  }
  document.querySelectorAll("#lrcResults .lrcItem").forEach((el) => {
    el.classList.toggle("cur", Number(el.getAttribute("data-i")) === i);
  });
  const tag = $("#lrcCurTag");
  if (tag) tag.textContent = "已有歌词";
  setLrcSearchStatus("已套用「" + ((hit.x && hit.x.trackName) || t.name) + "」的" +
    (synced ? "滚动" : "纯文本") + "歌词", "ok");
}

async function runLrcBest() {
  const t = findTrack(APP.curId);
  if (!t) { setLrcSearchStatus("先点一首歌，再找歌词", "warn"); return; }
  setLrcSearchStatus("正在三个源里找最合适的歌词…", "warn");
  const wrap = $("#lrcSearchProg"), bar = $("#lrcSearchProgBar");
  if (wrap) wrap.classList.remove("hidden");
  if (bar) bar.style.width = "60%";
  let hit = null;
  try { hit = await matchLyricForTrack(t); } catch (e) {}
  if (bar) bar.style.width = "100%";
  setTimeout(() => { if (wrap) wrap.classList.add("hidden"); }, 500);
  if (!hit) { setLrcSearchStatus("没找到合适的歌词；换歌名或选手动 .lrc", "err"); return; }
  if (applyLrcHit(t, hit.text, hit.synced, false)) {
    setLrcSearchStatus("已用「" + (hit.item.trackName || t.name) + "」的" +
      (hit.synced ? "滚动" : "纯文本") + "歌词（对方也会看到）" +
      (hit.loose ? "｜歌手没对上，是按歌名 + 时长挑的，核对一下" : ""), hit.loose ? "warn" : "ok");
    renderLrcResults(_lrcHits, "已套用最佳结果，也可以继续从下面挑别的", "ok");
    closeSheets();
  }
}

/* ---------- 整单批量：找歌词 / 补全歌词+封面 ---------- */
const LRC_JOB = { busy: false, stop: false };
const FILL_JOB = { busy: false, stop: false };

function lrcMissingList(list) {
  return (list || []).filter((t) => t && t.url &&
    !(Array.isArray(t.lrc) && t.lrc.length) && !t.lrcText);
}

function refreshFillInfo() {
  const el = $("#fillDesc");
  if (!el) return;
  const list = activeTracks().filter((t) => t && t.url);
  if (!list.length) { el.textContent = "当前列表还没有歌"; return; }
  const nl = lrcMissingList(list).length;
  const nc = list.filter((t) => !t.coverUrl).length;
  el.textContent = nl || nc
    ? "按当前列表：缺歌词 " + nl + " 首，缺封面 " + nc + " 首"
    : "歌词和封面都齐了";
}

/* 当前列表里所有缺歌词的歌依次找；再点按钮可中途停止 */
async function runLyricBatch() {
  if (LRC_JOB.busy) { LRC_JOB.stop = true; hint("正在停止整单找歌词…", 3000); return; }
  const todo = lrcMissingList(activeTracks());
  if (!todo.length) { hint("当前列表里的歌都已经有歌词了"); return; }
  LRC_JOB.busy = true;
  LRC_JOB.stop = false;
  const btn = $("#btnLrcAll");
  const oldText = btn ? btn.textContent : "整单找歌词";
  const bar = $("#lrcAllProg"), fill = $("#lrcAllProgBar");
  if (bar) bar.classList.remove("hidden");
  if (fill) fill.style.width = "0%";
  let ok = 0, synced = 0;
  try {
    for (let i = 0; i < todo.length; i++) {
      if (LRC_JOB.stop) break;
      const t = todo[i];
      if (btn) btn.textContent = "停止（" + (i + 1) + "/" + todo.length + "）";
      if (fill) fill.style.width = ((i / todo.length) * 100).toFixed(1) + "%";
      hint("正在找歌词 " + (i + 1) + "/" + todo.length + "：" + biPretty(t.name), 9000);
      const hit = await matchLyricForTrack(t);
      if (hit && applyLrcHit(t, hit.text, hit.synced, true)) { ok++; if (hit.synced) synced++; }
      await new Promise((r) => setTimeout(r, 300));
    }
  } finally {
    LRC_JOB.busy = false;
    if (btn) btn.textContent = oldText;
    if (fill) fill.style.width = "100%";
    setTimeout(() => { if (bar && !LRC_JOB.busy) bar.classList.add("hidden"); }, 1500);
  }
  hint("整单歌词：缺 " + todo.length + " 首，成功 " + ok + " 首（滚动 " + synced +
    "，纯文本 " + (ok - synced) + "）" + (LRC_JOB.stop ? "，已手动停止" : ""), 8000);
  refreshFillInfo();
}

function findLyricsAll() { return runLyricBatch(); }

/* 整单补全：先补歌词，再补封面；设置页和播放页都能触发 */
async function completeAllTracks() {
  if (FILL_JOB.busy) { FILL_JOB.stop = true; hint("正在停止补全…", 3000); return; }
  const list = activeTracks().filter((t) => t && t.url);
  const needLrc = lrcMissingList(list);
  const needCov = list.filter((t) => !t.coverUrl);
  if (!needLrc.length && !needCov.length) { hint("当前列表的歌词和封面都齐了"); return; }
  FILL_JOB.busy = true;
  FILL_JOB.stop = false;
  const wrap = $("#fillProg"), fill = $("#fillProgBar");
  const desc = $("#fillDesc");
  const btn1 = $("#btnFillAll"), btn2 = $("#btnFillAll2");
  if (wrap) wrap.classList.remove("hidden");
  if (fill) fill.style.width = "0%";
  if (btn1) btn1.textContent = "停止";
  if (btn2) btn2.textContent = "点击停止补全";
  const total = needLrc.length + needCov.length;
  let done = 0, okL = 0, okC = 0;
  const tick = (text) => {
    done++;
    if (fill) fill.style.width = ((done / total) * 100).toFixed(1) + "%";
    if (desc) desc.textContent = text;
  };
  try {
    for (let i = 0; i < needLrc.length; i++) {
      if (FILL_JOB.stop) break;
      const t = needLrc[i];
      const hit = await matchLyricForTrack(t);
      if (hit && applyLrcHit(t, hit.text, hit.synced, true)) okL++;
      tick("补歌词 " + (i + 1) + "/" + needLrc.length + "：" + biPretty(t.name));
      await new Promise((r) => setTimeout(r, 250));
    }
    for (let i = 0; i < needCov.length; i++) {
      if (FILL_JOB.stop) break;
      const t = needCov[i];
      try {
        await resolveCover(t);
        if (t.coverUrl) okC++;
      } catch (e) {}
      tick("补封面 " + (i + 1) + "/" + needCov.length + "：" + biPretty(t.name));
      await new Promise((r) => setTimeout(r, 280));
    }
  } finally {
    FILL_JOB.busy = false;
    if (btn1) btn1.textContent = "补全";
    if (btn2) btn2.textContent = "整单补全歌词+封面";
    if (fill) fill.style.width = "100%";
    setTimeout(() => { if (wrap && !FILL_JOB.busy) wrap.classList.add("hidden"); }, 1800);
    refreshFillInfo();
  }
  hint("整单补全：歌词 " + okL + "/" + needLrc.length + "，封面 " + okC + "/" + needCov.length +
    (FILL_JOB.stop ? "（已停止）" : ""), 8000);
}

/* ===================== 歌词繁转简（T2S） ===================== */
/* 自动搜来的歌词很多出自台港曲库，整篇繁体，照着看累，也不好跟简体歌名对。
   在「歌词写进歌单」那一刻转一次，落库 / 同步给对方 / 歌词海报就都是简体，之后不再重复算。

   词表来源：zhconv（与 OpenCC 同源）。只留两类，控体积：
     1) 单字映射 3426 条（陳→陈、愛→爱；另加「著→着」，词表里单字没收）
     2) 词组纠偏 2283 条：字级会转错的那些
        （走著→走着，但 著名 不能变 着名；乾隆 不能变 干隆；瞭望 不能变 了望）
   纯离线，不联网也能用；本来就是简体的歌词过一遍原样返回。 */

var T2S_PAIR =
  "丟丢丣卯並并乗乘乹干乾干亁干亂乱亙亘亝斋亞亚亱夜亷廉亾亡佇伫佈布佔占併并來来侖仑侶侣侷局俁俣係系俔伣俠侠俥伡俬私俻备倀伥倆俩倈俫倉仓個个倐倏們们倖幸倣仿倫伦倲㑈倸睬偉伟偑㐽側侧偵侦偽伪傌㐷傑杰傖伧傘伞備备傚效傢家傭佣傯偬" +
  "傳传傴伛債债傷伤傾倾僂偻僅仅僉佥僊仙働动僑侨僕仆僞伪僥侥僨偾僱雇價价儀仪儁俊儂侬億亿儈侩儉俭儌侥儎傤儐傧儔俦儕侪儘尽償偿優优儲储儷俪儸㑩儺傩儻傥儼俨兇凶兌兑兎兔兒儿兗兖兠兜內内兩两冄冉冊册冐冒冑胄冪幂冺泯凈净凍冻凜凛凢凡" +
  "凱凯凴凭別别刦劫刧劫刪删刼劫剄刭則则剉锉剋克剎刹剏创剗刬剙创剛刚剝剥剮剐剳札剴剀創创剷铲剹戮劃划劄札劇剧劉刘劊刽劌刿劍剑劏㓥劑剂劒剑劚㔉効效勁劲勅敕勌倦動动務务勛勋勝胜勞劳勢势勦剿勩勚勱劢勳勋勵励勸劝勻匀匟炕匭匦匯汇匱匮" +
  "匲奁匳奁區区協协卹恤卻却卽即厀膝厙厍厠厕厤历厭厌厰厂厲厉厴厣參参叄叁叢丛吒咤吚咿吳吴吶呐呂吕呌叫呪咒咊和咼呙員员哶咩唄呗唕唣唘启唚吣唸念啎忤問问啑喋啓启啗啖啞哑啟启啢唡啣衔喎㖞喚唤喪丧喫吃喬乔單单喲哟嗁啼嗆呛嗇啬嗊唝嗎吗" +
  "嗚呜嗩唢嗶哔嘆叹嘍喽嘑呼嘓啯嘔呕嘖啧嘗尝嘜唛嘠嘎嘩哗嘮唠嘯啸嘰叽嘵哓嘷嗥嘸呒嘽啴噁恶噉啖噓嘘噚㖊噝咝噠哒噥哝噦哕噯嗳噲哙噴喷噸吨噹当嚀咛嚇吓嚌哜嚐尝嚕噜嚙啮嚥咽嚦呖嚨咙嚮向嚲亸嚳喾嚴严嚶嘤囀啭囁嗫囂嚣囅冁囈呓囉啰囌苏囑嘱" +
  "囓啮囙因囪囱圅函圇囵國国圍围園园圓圆圖图團团坿附垜垛垻坝埡垭埰采執执堅坚堊垩堖垴堝埚堯尧報报場场塊块塋茔塏垲塒埘塗涂塚冢塟葬塢坞塤埙塲场塵尘塹堑墊垫墖塔墜坠墮堕墰坛墳坟墶垯墻墙墾垦壇坛壋垱壎埙壓压壘垒壙圹壚垆壜坛壞坏壟垄" +
  "壠垅壢坜壩坝壪塆壯壮壺壶壻婿壼壸壽寿夘卯夠够夢梦夥伙夾夹奐奂奧奥奩奁奪夺奬奖奮奋奼姹妝妆妬妒妳你妷侄姉姊姍姗姙妊姦奸姪侄姸妍娛娱婁娄婣姻婦妇婬淫婭娅媍妇媧娲媯妫媰㛀媼媪媽妈媿愧嫋袅嫗妪嫰嫩嫵妩嫺娴嫻娴嫿婳嬀妫嬃媭嬈娆嬋婵" +
  "嬌娇嬙嫱嬝袅嬡嫒嬤嬷嬪嫔嬭奶嬰婴嬸婶嬾懒孃娘孋㛤孌娈孫孙學学孼孽孿孪宂冗宮宫寀采寃冤寑寝寢寝實实寧宁審审寫写寬宽寳宝寵宠寶宝尅克將将專专尋寻對对導导尒尔尙尚尟鲜尠鲜尷尴屆届屍尸屓屃屛屏屜屉屢屡層层屨屦屬属屭屃岅坂岡冈峝峒" +
  "峯峰峴岘島岛峽峡崍崃崑昆崗岗崙仑崢峥崬岽嵐岚嵗岁嵾㟥嶁嵝嶃崭嶄崭嶇岖嶔嵚嶗崂嶠峤嶢峣嶧峄嶨峃嶮崄嶸嵘嶺岭嶼屿嶽岳巋岿巒峦巔巅巖岩巰巯巵卮巹卺帀匝帋纸帥帅師师帬裙帳帐帶带幀帧幃帏幇帮幑徽幓㡎幗帼幘帻幙幕幚帮幟帜幣币幫帮幬帱" +
  "幹干幾几庫库庻庶庽寓廁厕廂厢廄厩廈厦廎庼廐厩廕荫廚厨廝厮廟庙廠厂廡庑廢废廣广廩廪廬庐廳厅廵巡廹迫廻回弒弑弔吊弳弪張张強强彆别彈弹彌弥彎弯彔录彙汇彞彝彠彟彥彦彫雕彲彨彿佛徃往後后徑径從从徠徕徧遍復复徵征徹彻怱匆怳恍恆恒恠怪" +
  "恡吝恥耻悅悦悞悮悤匆悵怅悶闷悽凄惏婪惡恶惥恿惱恼惲恽惷蠢惻恻愛爱愜惬愨悫愴怆愷恺愽博愾忾慄栗態态慍愠慘惨慙惭慚惭慟恸慣惯慤悫慪怄慫怂慮虑慳悭慴慑慶庆慺㥪慼戚慽戚慾欲憂忧憇憩憊惫憍㤭憐怜憑凭憒愦憖慭憚惮憤愤憫悯憮怃憲宪憶忆" +
  "懇恳應应懌怿懍懔懞蒙懟怼懣懑懤㤽懧㤖懨恹懲惩懶懒懷怀懸悬懺忏懼惧懾慑戀恋戇戆戔戋戞戛戧戗戩戬戰战戱戯戲戏戶户戹厄扞捍抝拗拋抛拚拼挩捝挱挲挵弄挾挟捄救捨舍捫扪捱挨捲卷掃扫掄抡掆㧏掗挜掙挣掛挂採采掽碰揀拣揑捏揚扬換换揫揪揮挥" +
  "揯搄揷插揹背搆构搇揿搉榷損损搖摇搗捣搤扼搥捶搨拓搯掏搵揾搶抢搾榨摃扛摑掴摜掼摟搂摯挚摳抠摶抟摺折摻掺撈捞撏挦撐撑撓挠撝㧑撟挢撡操撣掸撥拨撦扯撫抚撲扑撳揿撻挞撾挝撿捡擁拥擄掳擇择擊击擋挡擓㧟擔担擕携據据擠挤擣捣擥㧛擧举擬拟" +
  "擯摈擰拧擱搁擲掷擴扩擷撷擺摆擻擞擼撸擽㧰擾扰攄摅攆撵攏拢攔拦攖撄攙搀攛撺攜携攝摄攢攒攣挛攤摊攩挡攪搅攬揽攷考敂叩敍叙敎教敓敚敗败敘叙敵敌數数敺驱斂敛斃毙斆敩斕斓斬斩斷断於于旂旗旣既旤祸旹时旾春昇升昬昏時时晉晋晝昼暈晕暉晖" +
  "暘旸暢畅暫暂暱昵曄晔曆历曇昙曉晓曏向曖暧曠旷曡叠曨昽曬晒書书會会朞期朢望朧胧朮术朶朵東东杴锨枱台枴拐柵栅柺拐査查栁柳栞刊栢柏栰筏桒桑桮杯桺柳桿杆梔栀梘枧條条梟枭梲棁棄弃棊棋棖枨棗枣棟栋棡㭎棧栈棲栖棶梾椏桠椗碇椲㭏椶棕椷缄" +
  "椾笺楊杨楓枫楥楦楨桢業业極极榘矩榦干榪杩榮荣榲榅榿桤構构槍枪槓杠槕桌槤梿槧椠槨椁槮椮槳桨槶椢槼椝樁桩樂乐樅枞樑梁樓楼標标樞枢樢㭤樣样樧榝樫㭴樳桪樸朴樹树樺桦樿椫橈桡橋桥橜橛機机橢椭橫横檁檩檉柽檔档檜桧檟槚檢检檣樯檮梼檯台" +
  "檳槟檸柠檻槛櫃柜櫈凳櫓橹櫚榈櫛栉櫝椟櫞橼櫟栎櫥橱櫧槠櫨栌櫪枥櫫橥櫬榇櫱蘖櫳栊櫸榉櫻樱欄栏欅榉權权欏椤欒栾欖榄欝郁欞棂欵款欽钦歎叹歐欧歛敛歟欤歡欢歲岁歴历歷历歸归歿殁殀夭殘残殞殒殤殇殨㱮殫殚殭僵殮殓殯殡殰㱩殲歼殺杀殻壳殼壳" +
  "毀毁毆殴毧绒毬球毿毵氂牦氈毡氊毡氌氇氣气氫氢氬氩氳氲氷冰氾泛汎泛汙污汚污決决沒没沖冲況况泝溯洩泄洶汹浹浃涇泾涖莅涗涚涼凉淒凄淚泪淛浙淥渌淨净淩凌淪沦淵渊淶涞淺浅渖沈渙涣減减渢沨渦涡測测渾浑湊凑湞浈湧涌湯汤湼涅溈沩準准溝沟" +
  "溫温溮浉溳涢溼湿滄沧滅灭滌涤滎荥滙汇滛淫滬沪滯滞滲渗滷卤滸浒滻浐滾滚滿满漁渔漊溇漚沤漢汉漣涟漬渍漲涨漵溆漸渐漿浆潁颍潄漱潑泼潔洁潙沩潚㴋潛潜潤润潯浔潰溃潷滗潿涠澀涩澁涩澆浇澇涝澐沄澗涧澠渑澤泽澦滪澩泶澮浍澱淀澾㳠濁浊濃浓" +
  "濄㳡濇涩濕湿濘泞濚溁濛蒙濜浕濟济濤涛濧㳔濫滥濰潍濱滨濶阔濺溅濼泺濾滤瀂澛瀅滢瀆渎瀇㲿瀉泻瀋沈瀏浏瀕濒瀘泸瀝沥瀟潇瀠潆瀦潴瀧泷瀨濑瀰弥瀲潋瀾澜灃沣灄滠灋法灑洒灕漓灘滩灝灏灠漤灡㳕灣湾灤滦灧滟灩滟災灾為为烏乌烖灾烴烃無无煉炼" +
  "煑煮煒炜煗暖煙烟煢茕煥焕煩烦煬炀煱㶽熅煴熈熙熒荧熗炝熱热熲颎熾炽燁烨燄焰燈灯燉炖燒烧燙烫燜焖營营燦灿燬毁燭烛燴烩燶㶶燻熏燼烬燾焘爍烁爐炉爗烨爛烂爭争爲为爺爷爾尔牀床牆墙牋笺牎窗牐闸牓榜牕窗牘牍牠它牴抵牽牵犖荦犛牦犢犊犧牺" +
  "狀状狥徇狹狭狽狈猂悍猙狰猨猿猶犹猻狲獁犸獃呆獄狱獅狮獎奖獘毙獧狷獨独獪狯獫猃獮狝獰狞獱㺍獲获獵猎獷犷獸兽獺獭獻献獼猕玀猡玅妙現现琖盏琱雕琺珐琿珲瑇玳瑋玮瑒玚瑣琐瑤瑶瑩莹瑪玛瑯琅瑲玱璉琏璡琎璢瑠璣玑璦瑷璫珰璯㻅環环璵玙璸瑸" +
  "璽玺璿璇瓊琼瓏珑瓔璎瓚瓒甌瓯甎砖甕瓮甖罂甞尝產产産产甦苏甯宁畂亩畆亩畝亩畢毕畧略畫画畮亩異异畱留畵画當当疇畴疊叠疎疏疘肛疿痱痐蛔痙痉痠酸痲痳痺痹痾疴瘂痖瘉愈瘋疯瘍疡瘓痪瘖喑瘞瘗瘡疮瘧疟瘮瘆瘲疭瘺瘘瘻瘘療疗癄憔癅瘤癆痨癇痫" +
  "癈废癉瘅癒愈癘疠癟瘪癡痴癢痒癤疖癥症癧疬癩癞癬癣癭瘿癮瘾癰痈癱瘫癲癫發发皁皂皐皋皚皑皜皓皰疱皷鼓皸皲皺皱盃杯盇盍盌碗盜盗盞盏盡尽監监盤盘盧卢盪荡眎视眞真眡视眥眦眾众睏困睜睁睞睐睠眷睪睾瞇眯瞖翳瞘眍瞜䁖瞞瞒瞭了瞶瞆瞼睑矁瞅" +
  "矇蒙矓眬矙瞰矚瞩矯矫矽硅砲炮硃朱硜硁硤硖硨砗硯砚碕埼碩硕碪砧碭砀碸砜確确碼码碽䂵磑硙磚砖磟碌磠硵磣碜磧碛磯矶磽硗磾䃅礄硚礆硷礎础礙碍礦矿礪砺礫砾礬矾礱砻祕秘祘算祿禄禍祸禎祯禕祎禡祃禦御禪禅禮礼禰祢禱祷禿秃秈籼秊年秌秋秖只" +
  "稅税稈秆稉粳稏䅉稜棱稟禀稬糯稭秸種种稱称稾稿穀谷穇䅟穌稣積积穎颖穠秾穡穑穢秽穤糯穨颓穩稳穫获穭穞穽阱窓窗窩窝窪洼窮穷窯窑窰窑窵窎窶窭窺窥窻窗竄窜竅窍竇窦竈灶竊窃竝并竢俟竪竖競竞筆笔筍笋筞策筧笕筩筒筯箸筴䇲箇个箋笺箏筝箒帚" +
  "箠棰節节範范築筑篋箧篔筼篛箬篠筿篤笃篩筛篳筚簀箦簍篓簑蓑簒篡簞箪簡简簣篑簫箫簮簪簷檐簹筜簽签簾帘籃篮籌筹籐藤籔䉤籙箓籛篯籜箨籟籁籠笼籤签籩笾籪簖籬篱籮箩籲吁粃秕粧妆粵粤糉粽糝糁糞粪糧粮糰团糲粝糴籴糶粜糹纟糾纠紀纪紂纣約约" +
  "紅红紆纡紇纥紈纨紉纫紋纹納纳紐纽紓纾純纯紕纰紖纼紗纱紘纮紙纸級级紛纷紜纭紝纴紡纺紥扎紬䌷紮扎細细紱绂紲绁紳绅紵纻紹绍紺绀紼绋紿绐絀绌終终絃弦組组絅䌹絆绊絎绗絏绁結结絕绝絛绦絝绔絞绞絡络絢绚給给絨绒絰绖統统絲丝絳绛絶绝絹绢" +
  "綁绑綃绡綆绠綈绨綉绣綌绤綏绥綐䌼綑捆經经綜综綞缍綠绿綢绸綣绻綫线綬绶維维綯绹綰绾綱纲網网綳绷綴缀綵彩綸纶綹绺綺绮綻绽綽绰綾绫綿绵緄绲緇缁緊紧緋绯緐繁緑绿緒绪緓绬緔绱緗缃緘缄緙缂線线緜绵緝缉緞缎締缔緡缗緣缘緥褓緦缌編编緩缓" +
  "緬缅緯纬緱缑緲缈練练緶缏緹缇緻致緼缊縈萦縉缙縊缢縋缒縐绉縑缣縕缊縗缞縛缚縝缜縞缟縟缛縣县縧绦縫缝縭缡縮缩縱纵縲缧縳䌸縴纤縵缦縶絷縷缕縹缥總总績绩繃绷繅缫繆缪繒缯織织繕缮繖伞繙翻繚缭繞绕繡绣繢缋繦襁繩绳繪绘繫系繭茧繮缰繯缳" +
  "繰缲繳缴繸䍁繹绎繼继繽缤繾缱繿䍀纇颣纈缬纊纩續续纍累纏缠纓缨纔才纖纤纘缵纜缆缐线缽钵罃䓨罇樽罈坛罋瓮罌罂罎坛罰罚罵骂罷罢罸罚羅罗羆罴羈羁羋芈羗羌羢绒羣群羥羟羨羡義义羶膻翄翅習习翫玩翬翚翶翱翹翘翽翙耡锄耬耧耮耢聖圣聞闻聯联" +
  "聰聪聲声聳耸聵聩聶聂職职聹聍聽听聾聋肅肃肎肯肐胳肧胚胷胸脃脆脅胁脇胁脈脉脗吻脛胫脣唇脩修脫脱脹胀腁胼腎肾腖胨腡脶腦脑腫肿腳脚腸肠膃腽膓肠膕腘膚肤膞䏝膠胶膩腻膽胆膾脍膿脓臈腊臉脸臋臀臍脐臏膑臕膘臘腊臙胭臚胪臝裸臟脏臠脔臢臜" +
  "臥卧臨临臯皋臺台與与興兴舉举舊旧舖铺舘馆舩船艙舱艢樯艤舣艦舰艪橹艫舻艱艰艷艳芲花芻刍茘荔茲兹荊荆荳豆莊庄莖茎莢荚莧苋菫堇華华菴庵菸烟萇苌萊莱萬万萲萱萴荝萵莴葉叶葒荭葠参葤荮葦苇葯药葷荤蒐搜蒓莼蒔莳蒕蒀蒞莅蒼苍蓀荪蓆席蓋盖" +
  "蓡参蓮莲蓯苁蓴莼蓽荜蔔卜蔕蒂蔘参蔞蒌蔣蒋蔥葱蔦茑蔭荫蕁荨蕆蒇蕎荞蕒荬蕓芸蕕莸蕘荛蕚萼蕢蒉蕩荡蕪芜蕭萧蕷蓣蕿萱薀蕰薈荟薊蓟薌芗薑姜薔蔷薘荙薟莶薦荐薩萨薳䓕薴苧薵䓓薹苔薺荠藍蓝藎荩藝艺藥药藪薮藭䓖藴蕴藶苈藹蔼藺蔺藼萱蘀萚蘄蕲" +
  "蘆芦蘇苏蘊蕴蘋苹蘐萱蘓苏蘚藓蘞蔹蘢茏蘤花蘭兰蘺蓠蘿萝虆蔂處处虛虚虜虏號号虧亏虯虬蚘蛔蛕蛔蛺蛱蛻蜕蜆蚬蜋螂蜖蛔蜨蝶蝕蚀蝟猬蝦虾蝨虱蝯猿蝱虻蝸蜗螄蛳螎融螞蚂螡蚊螢萤螮䗖螻蝼螿螀蟁蚊蟄蛰蟇蟆蟈蝈蟎螨蟣虮蟬蝉蟯蛲蟲虫蟶蛏蟻蚁蠁蚃" +
  "蠅蝇蠆虿蠍蝎蠏蟹蠐蛴蠑蝾蠒茧蠔蚝蠟蜡蠣蛎蠨蟏蠭蜂蠱蛊蠶蚕蠻蛮衂衄衆众衇脉衊蔑術术衕同衚胡衛卫衝冲衞卫衺邪袞衮袟帙袵衽裊袅裌袷裏里補补裝装裠裙裡里製制複复褌裈褘袆褭袅褲裤褳裢褸褛褻亵襃褒襇裥襉裥襍杂襏袯襖袄襝裣襠裆襤褴襪袜" +
  "襬摆襯衬襲袭襴襕覇霸覈核覊羁見见覎觃規规覓觅覔觅視视覘觇覡觋覥觍覦觎覩睹親亲覬觊覯觏覲觐覷觑覺觉覽览覿觌觀观觝抵觴觞觶觯觸触訁讠訂订訃讣計计訊讯訌讧討讨訐讦訒讱訓训訕讪訖讫託托記记訛讹訝讶訟讼訢䜣訣诀訥讷訩讻訪访設设許许" +
  "訴诉訶诃診诊註注証证詁诂詆诋詎讵詐诈詒诒詔诏評评詖诐詗诇詘诎詛诅詞词詠咏詡诩詢询詣诣試试詩诗詫诧詬诟詭诡詮诠詰诘話话該该詳详詵诜詶酬詼诙詿诖誄诔誅诛誆诓誇夸誌志認认誑诳誒诶誕诞誖悖誘诱誚诮語语誠诚誡诫誣诬誤误誥诰誦诵誨诲" +
  "說说説说誰谁課课誶谇誹诽誼谊誾訚調调諂谄諄谆談谈諉诿請请諍诤諏诹諑诼諒谅論论諗谂諛谀諜谍諝谞諞谝諡谥諢诨諤谔諦谛諧谐諫谏諭谕諮咨諱讳諳谙諶谌諷讽諸诸諺谚諼谖諾诺謀谋謁谒謂谓謄誊謅诌謊谎謌歌謎谜謐谧謔谑謖谡謗谤謙谦謚谥講讲" +
  "謝谢謠谣謡谣謨谟謫谪謬谬謭谫謳讴謹谨謾谩譁哗證证譌讹譎谲譏讥譔撰譖谮識识譙谯譚谭譜谱譟噪譫谵譭毁譯译議议譴谴護护譸诪譼䛓譽誉譾谫讀读讁谪讅谉變变讋詟讌䜩讎雠讐雠讒谗讓让讕谰讖谶讚赞讜谠讞谳讬托谘咨豈岂豎竖豐丰豓艳豔艳豬猪" +
  "豶豮貍狸貓猫貙䝙貛獾貝贝貞贞貟贠負负財财貢贡貧贫貨货販贩貪贪貫贯責责貯贮貰贳貲赀貳贰貴贵貶贬買买貸贷貺贶費费貼贴貽贻貿贸賀贺賁贲賂赂賃赁賄贿賅赅資资賈贾賉恤賊贼賑赈賒赊賓宾賕赇賙赒賚赉賛赞賜赐賞赏賠赔賡赓賢贤賣卖賤贱賦赋" +
  "賧赕質质賫赍賬账賭赌賰䞐賴赖賵赗賷赍賺赚賻赙購购賽赛賾赜贄贽贅赘贇赟贈赠贊赞贋赝贍赡贏赢贐赆贓赃贔赑贖赎贗赝贛赣贜赃赬赪趂趁趕赶趙赵趨趋趲趱跡迹跥跺踁胫踐践踫碰踰逾踴踊蹌跄蹏蹄蹕跸蹟迹蹠跖蹣蹒蹤踪蹧糟蹵蹴蹺跷躂跶躉趸躊踌" +
  "躋跻躍跃躎䟢躑踯躒跞躓踬躕蹰躚跹躡蹑躥蹿躦躜躪躏躭耽躳躬躶裸軀躯車车軋轧軌轨軍军軑轪軒轩軔轫軛轭軟软軤轷軫轸軲轱軸轴軹轵軺轺軻轲軼轶軾轼較较輅辂輇辁輈辀載载輊轾輒辄輓挽輔辅輕轻輙辄輛辆輜辎輝辉輞辋輟辍輥辊輦辇輩辈輪轮輬辌" +
  "輭软輯辑輳辏輸输輻辐輼辒輾辗輿舆轀辒轂毂轄辖轅辕轆辘轉转轍辙轎轿轔辚轟轰轡辔轢轹轤轳辠罪辢辣辤辞辦办辭辞辮辫辯辩農农辳农迴回迻移逈迥逕迳這这連连逥回逩奔逬迸週周進进遉侦遊游運运過过達达違违遙遥遜逊遞递遠远遡溯適适遯遁遲迟" +
  "遶绕遷迁選选遺遗遼辽邁迈還还邇迩邊边邏逻邐逦郟郏郵邮鄆郓鄉乡鄒邹鄔邬鄖郧鄧邓鄭郑鄰邻鄲郸鄴邺鄶郐鄺邝酇酂酈郦酖鸩酧酬醃腌醆盏醕醇醖酝醜丑醞酝醟蒏醣糖醫医醬酱醯酰醱酦醻酬醼宴釀酿釁衅釃酾釅酽釋释釐厘釒钅釓钆釔钇釕钌釗钊釘钉" +
  "釙钋針针釣钓釤钐釦扣釧钏釩钒釬焊釵钗釷钍釹钕釺钎釾䥺鈀钯鈁钫鈃钘鈄钭鈅钥鈈钚鈉钠鈍钝鈎钩鈐钤鈑钣鈒钑鈔钞鈕钮鈞钧鈡钟鈣钙鈥钬鈦钛鈧钪鈮铌鈰铈鈳钶鈴铃鈷钴鈸钹鈹铍鈺钰鈽钚鈾铀鈿钿鉀钾鉄铁鉅巨鉆钻鉈铊鉉铉鉋铇鉍铋鉑铂鉕钷鉗钳" +
  "鉚铆鉛铅鉞钺鉢钵鉤钩鉦钲鉨鿭鉬钼鉭钽鉲锎鉳锫鉶铏鉸铰鉺铒鉻铬鉿铪銀银銃铳銅铜銍铚銑铣銓铨銖铢銘铭銚铫銛铦銜衔銠铑銣铷銥铱銦铟銨铵銩铥銪铕銫铯銬铐銱铞銲焊銳锐銷销銹锈銻锑銼锉鋁铝鋂镅鋃锒鋅锌鋇钡鋌铤鋏铗鋒锋鋙铻鋝锊鋟锓鋣铘" +
  "鋤锄鋥锃鋦锔鋨锇鋩铓鋪铺鋭锐鋮铖鋯锆鋰锂鋱铽鋶锍鋸锯鋼钢錁锞錄录錆锖錇锫錈锩錏铔錐锥錒锕錕锟錘锤錙锱錚铮錛锛錟锬錠锭錡锜錢钱錦锦錨锚錩锠錫锡錮锢錯错録录錳锰錶表錸铼錼镎鍀锝鍁锨鍃锪鍅钫鍆钔鍇锴鍈锳鍊炼鍋锅鍍镀鍔锷鍘铡鍚钖" +
  "鍛锻鍠锽鍤锸鍥锲鍩锘鍫锹鍬锹鍰锾鍳鉴鍵键鍶锶鍺锗鍼针鍾钟鎂镁鎄锿鎇镅鎊镑鎌镰鎔镕鎖锁鎗枪鎘镉鎚锤鎛镈鎝锝鎡镃鎢钨鎣蓥鎦镏鎧铠鎩铩鎪锼鎬镐鎭镇鎮镇鎰镒鎲镋鎳镍鎵镓鎶鿔鎸镌鎻锁鎿镎鏃镞鏇旋鏈链鏌镆鏍镙鏐镠鏑镝鏗铿鏘锵鏜镗鏝镘" +
  "鏞镛鏟铲鏡镜鏢镖鏤镂鏨錾鏰镚鏵铧鏷镤鏹镪鏺䥽鏽锈鐃铙鐋铴鐐镣鐒铹鐓镦鐔镡鐘钟鐙镫鐝镢鐠镨鐥䦅鐦锎鐧锏鐨镄鐫镌鐮镰鐯䦃鐲镯鐳镭鐵铁鐶镮鐸铎鐺铛鐿镱鑀锿鑄铸鑈鿭鑊镬鑌镔鑑鉴鑒鉴鑔镲鑕锧鑚钻鑛矿鑞镴鑠铄鑣镳鑤刨鑥镥鑭镧鑰钥鑱镵" +
  "鑲镶鑵罐鑷镊鑹镩鑼锣鑽钻鑾銮鑿凿钁镢钂镋钜巨锺钟镟旋長长門门閂闩閃闪閆闫閈闬閉闭開开閌闶閎闳閏闰閑闲閒闲間间閔闵閘闸閙闹閡阂閣阁閤合閥阀閧哄閨闺閩闽閫阃閬阆閭闾閱阅閲阅閶阊閹阉閻阎閼阏閽阍閾阈閿阌闃阒闆板闇暗闈闱闊阔闋阕" +
  "闌阑闍阇闐阗闒阘闓闿闔阖闕阙闖闯闚窥關关闞阚闠阓闡阐闢辟闤阛闥闼阨厄阬坑陗峭陘陉陜陕陝陕陞升陣阵陰阴陳陈陸陆陻堙陽阳陿狭隂阴隄堤隉陧隊队階阶隕陨隖坞際际隣邻隨随險险隯陦隱隐隴陇隷隶隸隶隻只雋隽雖虽雙双雛雏雜杂雞鸡離离難难" +
  "雲云電电霑沾霢霡霧雾霽霁靂雳靄霭靆叇靈灵靉叆靚靓靜静靝靔靦腼靨靥靭韧靱韧鞀鼗鞏巩鞝绱鞦秋鞵鞋鞽鞒韁缰韃鞑韆千韈袜韉鞯韋韦韌韧韍韨韓韩韙韪韜韬韝鞲韞韫韤袜韮韭韻韵響响頁页頂顶頃顷項项順顺頇顸須须頊顼頌颂頎颀頏颃預预頑顽頒颁" +
  "頓顿頗颇領领頜颌頟额頡颉頤颐頦颏頭头頮颒頰颊頲颋頴颕頷颔頸颈頹颓頻频頼赖頽颓顆颗顇悴顋腮題题額额顎颚顏颜顒颙顓颛顔颜願愿顙颡顛颠類类顢颟顥颢顦憔顧顾顫颤顬颥顯显顰颦顱颅顳颞顴颧風风颭飐颮飑颯飒颱台颳刮颶飓颸飔颺飏颻飖颼飕" +
  "飀飗飃飘飄飘飆飙飈飚飛飞飜翻飠饣飢饥飣饤飤饲飥饦飩饨飪饪飫饫飭饬飯饭飱飧飲饮飴饴飼饲飽饱飾饰飿饳餁饪餃饺餄饸餅饼餈糍餉饷養养餌饵餎饹餏饻餑饽餒馁餓饿餕馂餖饾餘余餚肴餛馄餜馃餞饯餡馅館馆餬糊餱糇餳饧餵喂餶馉餷馇餹糖餺馎餻糕" +
  "餼饩餽馈餾馏餿馊饁馌饃馍饅馒饈馐饉馑饊馓饋馈饌馔饍膳饑饥饒饶饗飨饜餍饝馍饞馋饢馕馀余馬马馭驭馮冯馱驮馳驰馴驯馹驲駁驳駈驱駐驻駑驽駒驹駔驵駕驾駘骀駙驸駛驶駝驼駟驷駡骂駢骈駭骇駰骃駱骆駸骎駿骏騁骋騂骍騅骓騌骔騍骒騎骑騏骐騐验" +
  "騖骛騙骗騣鬃騤骙騧䯄騫骞騭骘騮骝騰腾騶驺騷骚騸骟騾骡驀蓦驁骜驂骖驃骠驄骢驅驱驊骅驌骕驍骁驏骣驕骄驗验驘骡驚惊驛驿驟骤驢驴驤骧驥骥驦骦驪骊驫骉骯肮骽腿骾鲠髈膀髏髅髒脏體体髕髌髖髋髥髯髮发鬀剃鬆松鬉鬃鬍胡鬚须鬢鬓鬥斗鬦斗鬧闹" +
  "鬨哄鬩阋鬪斗鬮阄鬰郁鬱郁鬹鬶魎魉魘魇魚鱼魛鱽魢鱾魨鲀魯鲁魴鲂魷鱿魺鲄鮁鲅鮃鲆鮊鲌鮋鲉鮍鲏鮎鲇鮐鲐鮑鲍鮒鲋鮓鲊鮚鲒鮜鲘鮝鲞鮞鲕鮣䲟鮦鲖鮪鲔鮫鲛鮭鲑鮮鲜鮳鲓鮶鲪鮺鲝鯀鲧鯁鲠鯇鲩鯉鲤鯊鲨鯒鲬鯔鲻鯕鲯鯖鲭鯗鲞鯛鲷鯝鲴鯡鲱鯢鲵鯤鲲" +
  "鯧鲳鯨鲸鯪鲮鯫鲰鯰鲶鯴鲺鯷鳀鯽鲫鯿鳊鰁鳈鰂鲗鰃鳂鰆䲠鰈鲽鰉鳇鰌䲡鰍鳅鰏鲾鰐鳄鰒鳆鰓鳃鰛鳁鰜鳒鰟鳑鰠鳋鰣鲥鰥鳏鰧䲢鰨鳎鰩鳐鰭鳍鰮鳁鰱鲢鰲鳌鰳鳓鰵鳘鰷鲦鰹鲣鰺鲹鰻鳗鰼鳛鰾鳔鱂鳉鱅鳙鱈鳕鱉鳖鱒鳟鱔鳝鱖鳜鱗鳞鱘鲟鱝鲼鱟鲎鱠鲙鱣鳣" +
  "鱤鳡鱧鳢鱨鲿鱭鲚鱯鳠鱷鳄鱸鲈鱺鲡鳥鸟鳧凫鳩鸠鳬凫鳲鸤鳳凤鳴鸣鳶鸢鳾䴓鴆鸩鴇鸨鴈雁鴉鸦鴒鸰鴕鸵鴛鸳鴝鸲鴞鸮鴟鸱鴣鸪鴦鸯鴨鸭鴯鸸鴰鸹鴴鸻鴷䴕鴻鸿鴿鸽鵁䴔鵂鸺鵃鸼鵐鹀鵑鹃鵒鹆鵓鹁鵜鹈鵝鹅鵞鹅鵠鹄鵡鹉鵪鹌鵬鹏鵮鹐鵯鹎鵰雕鵲鹊鵶鸦" +
  "鵷鹓鵾鹍鶄䴖鶇鸫鶉鹑鶊鹒鶓鹋鶖鹙鶘鹕鶚鹗鶡鹖鶥鹛鶩鹜鶪䴗鶬鸧鶯莺鶲鹟鶴鹤鶹鹠鶺鹡鶻鹘鶼鹣鶿鹚鷀鹚鷁鹢鷂鹞鷄鸡鷈䴘鷉䴘鷊鹝鷓鹧鷖鹥鷗鸥鷙鸷鷚鹨鷥鸶鷦鹪鷫鹔鷯鹩鷰燕鷲鹫鷳鹇鷴鹇鷸鹬鷹鹰鷺鹭鷽鸴鸂㶉鸇鹯鸊䴙鸌鹱鸎莺鸏鹲鸕鸬鸘鹴" +
  "鸚鹦鸛鹳鸝鹂鸞鸾鹵卤鹹咸鹺鹾鹻碱鹼碱鹽盐麗丽麥麦麩麸麪面麫面麯曲麴曲麵面麹曲麺面麼么麽么黃黄黌黉點点黨党黲黪黴霉黶黡黷黩黽黾黿鼋鼂鼌鼃蛙鼇鳌鼈鳖鼉鼍鼕冬鼴鼹齊齐齋斋齎赍齏齑齒齿齔龀齕龁齗龂齙龅齜龇齟龃齠龆齡龄齣出齦龈齧啮" +
  "齪龊齬龉齲龋齶腭齷龌龍龙龎厐龐庞龑䶮龔龚龕龛龜龟鿁䜤鿐䲤鿓鿒著着";
/* 格式「原>简」，| 分隔；同首字的按长度降序，保证最长匹配优先 */
var T2S_WORD =
  "塞爾維亞與蒙特內哥羅>塞尔维亚和黑山|波士尼亞與赫塞哥維納>波斯尼亚和黑塞哥维那|聖克里斯多福及尼維斯>圣基茨和尼维斯|南斯拉夫聯邦共和國>南斯拉夫联盟共和国|寮人民民主共和國>老挝人民民主共和国|玻利維亞多民族國>多民" +
  "族玻利维亚国|聖文森及格瑞那丁>圣文森特和格林纳丁斯|阿拉伯聯合大公國>阿拉伯联合酋长国|健力士世界紀錄>吉尼斯世界纪录|千里達及托巴哥>特立尼达和多巴哥|安地卡及巴布達>安提瓜和巴布达|東南亞國家協會>东南亚国家联盟|" +
  "聖多美普林西比>圣多美和普林西比|伊斯蘭瑪巴德>伊斯兰堡|功能變數名稱>域名|布拉提斯拉瓦>布拉迪斯拉发|撒拉威阿拉伯>阿拉伯撒哈拉|斯堪地那維亞>斯堪的纳维亚|沙烏地阿拉伯>沙特阿拉伯|流動作業系統>移动操作系统|流動" +
  "應用程式>移动应用程序|獅子山共和國>塞拉利昂共和国|獨立國家國協>独立国家联合体|聖吉斯納域斯>圣基茨和尼维斯|芮氏地震規模>里氏地震规模|蕭士塔高維奇>肖斯塔科维奇|蕭士達高維契>肖斯塔科维奇|行動作業系統>移动操作" +
  "系统|行動應用程式>移动应用程序|金氏世界紀錄>吉尼斯世界纪录|阿爾蓋達組織>基地组织|阿迪斯阿貝巴>亚的斯亚贝巴|亞里斯多德>亚里士多德|什勒斯維希>石勒苏益格|克羅埃西亞>克罗地亚|全球資訊網>万维网|列支敦斯登>列" +
  "支敦士登|加泰隆尼亞>加泰罗尼亚|史丹福大學>斯坦福大学|吉力馬札羅>乞力马扎罗|哥斯大黎加>哥斯达黎加|喬治亞字母>格鲁吉亚字母|單鏡反光機>单反相机|太空飛行員>宇航员|尼日共和國>尼日尔共和国|布吉納法索>布基纳法" +
  "索|帕拉林匹克>残疾人奥林匹克|帕邁拉環礁>巴尔米拉环礁|幾內亞比索>几内亚比绍|強斯頓環礁>约翰斯顿岛|快閃記憶體>闪存|數位照相機>数码照相机|斯洛維尼亞>斯洛文尼亚|普利托利亞>比勒陀利亚|智慧機器人>智能机器人|" +
  "智慧財產權>知识产权|桌上型電腦>台式电脑|沙地阿拉伯>沙特阿拉伯|玻里尼西亞>波利尼西亚|程式設計師>程序员|約翰尼斯堡>约翰内斯堡|索羅門群島>所罗门群岛|茅利塔尼亞>毛里塔尼亚|蒙特內哥羅>黑山|貝南共和國>贝宁共" +
  "和国|馬利共和國>马里共和国|16進位>16进制|A型肝炎>甲型肝炎|B型肝炎>乙型肝炎|C型肝炎>丙型肝炎|IP位址>IP地址|亞塞拜然>阿塞拜疆|亞歷山卓>亚历山大|人工智慧>人工智能|代表著作>代表著作|代表著名>" +
  "代表著名|代表著書>代表著书|代表著稱>代表著称|代表著者>代表著者|代表著述>代表著述|代表著錄>代表著录|伊斯坦堡>伊斯坦布尔|伊莉莎白>伊丽莎白|伏地挺身>俯卧撑|作業系統>操作系统|保障著作>保障著作|保障著名>" +
  "保障著名|保障著書>保障著书|保障著称>保障著称|保障著稱>保障著称|保障著者>保障著者|保障著述>保障著述|保障著錄>保障著录|優先順序>优先级|共和联邦>英联邦|前波莫瑞>前波美拉尼亚|加薩走廊>加沙地带|努力著作>" +
  "努力著作|努力著名>努力著名|努力著書>努力著书|努力著称>努力著称|努力著稱>努力著称|努力著者>努力著者|努力著述>努力著述|努力著錄>努力著录|動畫影集>系列动画片|區域網路>局域网络|卡佩雅蒂>卡普里亚蒂|厄利垂" +
  "亚>厄立特里亚|厄利垂亞>厄立特里亚|史特勞斯>斯特劳斯|史瓦帝尼>斯威士兰|史瓦濟蘭>斯威士兰|吉里巴斯>基里巴斯|單眼相機>单反相机|坦尚尼亞>坦桑尼亚|塞拉耶佛>萨拉热窝|塞普勒斯>塞浦路斯|士多啤梨>草莓|外掛程" +
  "式>插件|外部連結>外部链接|多明尼加>多米尼加|大英國協>英联邦|太陽電腦>太阳微系统|奈及利亞>尼日利亚|威斯伐倫>威斯特法伦|威騰電子>西部数据|字型大小>字号|孟德爾遜>门德尔松|孟德爾頌>门德尔松|宏都拉斯>洪" +
  "都拉斯|寮保護國>老挝保护国|尖峰時段>高峰时段|尖峰時間>高峰时间|巴塞隆拿>巴塞罗那|巴塞隆納>巴塞罗那|布蘭登堡>勃兰登堡|庇里牛斯>比利牛斯|庫德斯坦>库尔德斯坦|德勒斯登>德累斯顿|恰如其份>恰如其分|應用程式" +
  ">应用程序|戈巴契夫>戈尔巴乔夫|投機份子>投机分子|提比里西>第比利斯|搜尋引擎>搜索引擎|摩斯比港>莫尔斯比港|數位技術>数字技术|數位相機>数码相机|數位訊號>数字信号|數位電視>数字电视|數位音樂>数字音乐|數碼" +
  "訊號>数字信号|數碼電視>数字电视|昂山素姬>昂山素季|昇陽電腦>太阳微系统|普立茲獎>普利策奖|智慧手機>智能手机|本本份份>本本分分|李奧納多>列奥那多|杜塞道夫>杜塞尔多夫|東加王國>汤加王国|柏林圍牆>柏林墙|格" +
  "林美獎>格莱美奖|格瑞那丁>格林纳丁斯|格瑞那達>格林纳达|梅赫西迪>梅赛德斯|模里西斯>毛里求斯|樸茨茅夫>朴茨茅斯|正體中文>繁体中文|毛里裘斯>毛里求斯|波士尼亞>波斯尼亚|流動支付>移动支付|流動網絡>移动网络|" +
  "流動裝置>移动设备|流動電話>移动电话|獨立國協>独联体|瓜地馬拉>危地马拉|瓦倫西亞>巴伦西亚|知識份子>知识分子|祖雲達斯>尤文图斯|程式控制>程控|積極份子>积极分子|空中巴士>空中客车|空氣品質>空气质量|空氣質" +
  "素>空气质量|突尼西亞>突尼斯|紐幾內亞>新几内亚|索忍尼辛>索尔仁尼琴|索贊尼辛>索尔仁尼琴|索馬利亞>索马里|索馬利蘭>索马里兰|維根斯坦>维特根斯坦|網域名稱>域名|網站連結>网站链接|網際網絡>互联网|網際網路>" +
  "互联网|網頁連結>网页链接|翁山蘇姬>昂山素季|聖地牙哥>圣地亚哥|聖文森國>圣文森特和格林纳丁斯|聖露西亞>圣卢西亚|聖馬利諾>圣马力诺|芮氏規模>里氏震级|若且唯若>当且仅当|荷尼阿拉>霍尼亚拉|莫三比克>莫桑比克|" +
  "莫士比港>莫尔斯比港|華倫西亞>巴伦西亚|著書立說>著书立说|葛萊美獎>格莱美奖|蓋達組織>基地组织|蘇辛尼津>索尔仁尼琴|虛擬實境>虚拟现实|行動支付>移动支付|行動網路>移动网络|行動裝置>移动设备|行動電話>移动电" +
  "话|行政總裁>首席执行官|衣索匹亞>埃塞俄比亚|衣索比亞>埃塞俄比亚|象徵著名>象征著名|象牙海岸>科特迪瓦|貝爾格勒>贝尔格莱德|資訊時代>信息时代|資訊理論>信息论|賴比瑞亞>利比里亚|賽普勒斯>塞浦路斯|赫魯雪夫>" +
  "赫鲁晓夫|配合著名>配合著名|鐵達尼號>泰坦尼克号|阿布達比>阿布扎比|雅穆索戈>亚穆苏克罗|雷伊泰灣>莱特湾|電腦程式>计算机程序|電視劇集>电视剧|電視影集>电视系列剧|霍爾斯坦>荷尔斯泰因|馬勒當拿>马拉多纳|馬拉" +
  "度納>马拉多纳|馬斯垂克>马斯特里赫特|馬爾地夫>马尔代夫|麻薩諸塞>马萨诸塞|黎克特制>里氏|一份子>一分子|三極體>三极管|三藩市>旧金山|三蘭港>达累斯萨拉姆|上落客>上下客|下著作>下著作|下著名>下著名|下著录" +
  ">下著录|下著有>下著有|下著称>下著称|下著稱>下著称|下著者>下著者|下著述>下著述|下著錄>下著录|不著名>不著名|不著書>不著书|不著稱>不著称|不著述>不著述|不著錄>不著录|主機板>主板|乘著作>乘著作|乘著" +
  "名>乘著名|乘著書>乘著书|乘著称>乘著称|乘著稱>乘著称|乘著者>乘著者|乘著述>乘著述|乘著錄>乘著录|乙太網>以太网|二極體>二极管|二進位>二进制|亚细安>东盟|亞斯文>阿斯旺|亮著作>亮著作|亮著名>亮著名|亮" +
  "著書>亮著书|亮著称>亮著称|亮著稱>亮著称|亮著者>亮著者|亮著述>亮著述|亮著錄>亮著录|仗著作>仗著作|仗著名>仗著名|仗著書>仗著书|仗著稱>仗著称|仗著者>仗著者|仗著述>仗著述|仗著錄>仗著录|伊利諾>伊利诺" +
  "伊|伊波拉>埃博拉|伯明罕>伯明翰|伴著作>伴著作|伴著名>伴著名|伴著書>伴著书|伴著稱>伴著称|伴著者>伴著者|伴著述>伴著述|伴著錄>伴著录|伺服器>服务器|位元組>字节|低著作>低著作|低著名>低著名|低著書>低" +
  "著书|低著称>低著称|低著稱>低著称|低著者>低著者|低著述>低著述|低著錄>低著录|住著作>住著作|住著名>住著名|住著書>住著书|住著称>住著称|住著稱>住著称|住著者>住著者|住著述>住著述|住著錄>住著录|來著作" +
  ">来著作|來著名>来著名|來著書>来著书|來著稱>来著称|來著者>来著者|來著述>来著述|來著錄>来著录|侏儸紀>侏罗纪|信著作>信著作|信著名>信著名|信著書>信著书|信著称>信著称|信著稱>信著称|信著者>信著者|信" +
  "著述>信著述|信著錄>信著录|候著作>候著作|候著名>候著名|候著書>候著书|候著稱>候著称|候著者>候著者|候著述>候著述|候著錄>候著录|借著作>借著作|借著名>借著名|借著書>借著书|借著稱>借著称|借著者>借著者" +
  "|借著述>借著述|借著錄>借著录|做著作>做著作|做著名>做著名|做著書>做著书|做著稱>做著称|做著者>做著者|做著述>做著述|做著錄>做著录|側著作>侧著作|側著名>侧著名|側著書>侧著书|側著稱>侧著称|側著者>侧" +
  "著者|側著述>侧著述|側著錄>侧著录|偷著作>偷著作|偷著名>偷著名|偷著書>偷著书|偷著稱>偷著称|偷著者>偷著者|偷著述>偷著述|偷著錄>偷著录|傅利葉>傅里叶|備著作>备著作|備著名>备著名|備著書>备著书|備著稱" +
  ">备著称|備著者>备著者|備著述>备著述|備著錄>备著录|傳著作>传著作|傳著名>传著名|傳著書>传著书|傳著稱>传著称|傳著者>传著者|傳著述>传著述|傳著錄>传著录|光碟機>光驱|光著作>光著作|光著名>光著名|光著" +
  "書>光著书|光著称>光著称|光著稱>光著称|光著者>光著者|光著述>光著述|光著錄>光著录|克卜勒>开普勒|八進位>八进制|六進位>六进制|冒著作>冒著作|冒著名>冒著名|冒著書>冒著书|冒著稱>冒著称|冒著者>冒著者|" +
  "冒著述>冒著述|冒著錄>冒著录|凱薩琳>凯瑟琳|制著作>制著作|制著名>制著名|制著書>制著书|制著稱>制著称|制著者>制著者|制著述>制著述|制著錄>制著录|刻著作>刻著作|刻著名>刻著名|刻著書>刻著书|刻著称>刻著" +
  "称|刻著稱>刻著称|刻著者>刻著者|刻著述>刻著述|刻著錄>刻著录|動著作>动著作|動著名>动著名|動著書>动著书|動著稱>动著称|動著者>动著者|動著述>动著述|動著錄>动著录|匯流排>总线|區域網>局域网|十進位>十" +
  "进制|千里達>特立尼达|卑詩省>不列颠哥伦比亚省|占著作>占著作|占著名>占著名|占著者>占著者|卡斯楚>卡斯特罗|印著作>印著作|印著名>印著名|印著書>印著书|印著稱>印著称|印著者>印著者|印著述>印著述|印著錄>" +
  "印著录|印表機>打印机|厄瓜多>厄瓜多尔|原始碼>源代码|原子筆>圆珠笔|受著作>受著作|受著名>受著名|受著書>受著书|受著稱>受著称|受著者>受著者|受著述>受著述|受著錄>受著录|叫著作>叫著作|叫著名>叫著名|叫" +
  "著書>叫著书|叫著稱>叫著称|叫著者>叫著者|叫著述>叫著述|叫著錄>叫著录|可攜式>便携式|史達林>斯大林|吉布地>吉布提|吐瓦魯>图瓦卢|向著作>向著作|向著名>向著名|向著書>向著书|向著稱>向著称|向著者>向著者" +
  "|向著述>向著述|向著錄>向著录|含著作>含著作|含著名>含著名|含著書>含著书|含著稱>含著称|含著者>含著者|含著述>含著述|含著錄>含著录|吹著作>吹著作|吹著名>吹著名|吹著書>吹著书|吹著稱>吹著称|吹著者>吹" +
  "著者|吹著述>吹著述|吹著錄>吹著录|味著作>味著作|味著名>味著名|味著書>味著书|味著称>味著称|味著稱>味著称|味著者>味著者|味著述>味著述|味著錄>味著录|哥德式>哥特式|哭著作>哭著作|哭著名>哭著名|哭著書" +
  ">哭著书|哭著稱>哭著称|哭著者>哭著者|哭著述>哭著述|哭著錄>哭著录|唱著作>唱著作|唱著名>唱著名|唱著書>唱著书|唱著稱>唱著称|唱著者>唱著者|唱著述>唱著述|唱著錄>唱著录|喀拉蚩>卡拉奇|喝著作>喝著作|喝" +
  "著名>喝著名|喝著書>喝著书|喝著稱>喝著称|喝著者>喝著者|喝著述>喝著述|喝著錄>喝著录|嘉芙蓮>凯瑟琳|嚷著作>嚷著作|嚷著名>嚷著名|嚷著書>嚷著书|嚷著稱>嚷著称|嚷著者>嚷著者|嚷著述>嚷著述|嚷著錄>嚷著录" +
  "|回著名>回著名|因著作>因著作|因著名>因著名|因著录>因著录|因著書>因著书|因著稱>因著称|因著者>因著者|因著述>因著述|因著錄>因著录|困著作>困著作|困著名>困著名|困著書>困著书|困著稱>困著称|困著者>困" +
  "著者|困著述>困著述|困著錄>困著录|圍著作>围著作|圍著名>围著名|圍著書>围著书|圍著稱>围著称|圍著者>围著者|圍著述>围著述|圍著錄>围著录|土魯斯>图卢兹|坎培拉>堪培拉|坐著作>坐著作|坐著名>坐著名|坐著書" +
  ">坐著书|坐著稱>坐著称|坐著者>坐著者|坐著述>坐著述|坐著錄>坐著录|塑膠袋>塑料袋|塞席爾>塞舌尔|塞維亞>塞维利亚|壓著作>压著作|壓著名>压著名|壓著書>压著书|壓著稱>压著称|壓著者>压著者|壓著述>压著述|" +
  "壓著錄>压著录|夢著作>梦著作|夢著名>梦著名|夢著書>梦著书|夢著稱>梦著称|夢著者>梦著者|夢著述>梦著述|夢著錄>梦著录|大姊姊>大姐姐|太空梭>航天飞机|太空衣>宇航服|夾著作>夹著作|夾著名>夹著名|夾著書>夹" +
  "著书|夾著稱>夹著称|夾著者>夹著者|夾著述>夹著述|夾著錄>夹著录|奈洛比>内罗毕|奧勒岡>俄勒冈|威爾斯>威尔士|存著作>存著作|存著名>存著名|學著作>学著作|學著名>学著名|學著書>学著书|學著稱>学著称|學著者" +
  ">学著者|學著述>学著述|學著錄>学著录|守著作>守著作|守著名>守著名|守著書>守著书|守著称>守著称|守著稱>守著称|守著者>守著者|守著述>守著述|守著錄>守著录|安哈特>安哈尔特|安地卡>安提瓜|定著作>定著作|" +
  "定著名>定著名|定著書>定著书|定著称>定著称|定著稱>定著称|定著者>定著者|定著述>定著述|定著錄>定著录|密执安>密歇根|密西根>密歇根|富比士>福布斯|寫著作>写著作|寫著名>写著名|寫著書>写著书|寫著稱>写著" +
  "称|寫著者>写著者|寫著述>写著述|寫著錄>写著录|尋著作>寻著作|尋著名>寻著名|尋著書>寻著书|尋著稱>寻著称|尋著者>寻著者|尋著述>寻著述|尋著錄>寻著录|對著作>对著作|對著名>对著名|對著書>对著书|對著稱>" +
  "对著称|對著者>对著者|對著述>对著述|對著錄>对著录|尚比亞>赞比亚|尾班車>末班车|展著作>展著作|展著名>展著名|展著書>展著书|展著稱>展著称|展著者>展著者|展著述>展著述|展著錄>展著录|工具機>机床|巴斯拉" +
  ">巴士拉|巴貝多>巴巴多斯|布隆泉>布隆方丹|希拉莉>希拉里|希拉蕊>希拉里|希特拉>希特勒|席哈克>希拉克|帶著作>带著作|帶著名>带著名|帶著書>带著书|帶著稱>带著称|帶著者>带著者|帶著述>带著述|帶著錄>带著录" +
  "|幫著作>帮著作|幫著名>帮著名|幫著書>帮著书|幫著稱>帮著称|幫著者>帮著者|幫著述>帮著述|幫著錄>帮著录|幹著名>幹著名|幹著稱>幹著称|庫德人>库尔德人|庫德族>库尔德族|形上學>形而上学|待著作>待著作|待著" +
  "名>待著名|待著書>待著书|待著稱>待著称|待著者>待著者|待著述>待著述|待著錄>待著录|得著作>得著作|得著名>得著名|得著書>得著书|得著稱>得著称|得著者>得著者|得著述>得著述|得著錄>得著录|循著作>循著作|" +
  "循著名>循著名|循著書>循著书|循著稱>循著称|循著者>循著者|循著述>循著述|循著錄>循著录|德希達>德里达|心著作>心著作|心著名>心著名|心著書>心著书|心著称>心著称|心著稱>心著称|心著者>心著者|心著述>心著" +
  "述|心著錄>心著录|忍著作>忍著作|忍著名>忍著名|忍著書>忍著书|忍著稱>忍著称|忍著者>忍著者|忍著述>忍著述|忍著錄>忍著录|忙著作>忙著作|忙著名>忙著名|忙著書>忙著书|忙著稱>忙著称|忙著者>忙著者|忙著述>" +
  "忙著述|忙著錄>忙著录|急著作>急著作|急著名>急著名|急著書>急著书|急著稱>急著称|急著者>急著者|急著述>急著述|急著錄>急著录|悠著作>悠著作|悠著名>悠著名|悠著書>悠著书|悠著稱>悠著称|悠著者>悠著者|悠著" +
  "述>悠著述|悠著錄>悠著录|想著作>想著作|想著名>想著名|想著書>想著书|想著称>想著称|想著稱>想著称|想著者>想著者|想著述>想著述|想著錄>想著录|愛著作>爱著作|愛著名>爱著名|愛著書>爱著书|愛著稱>爱著称|" +
  "愛著者>爱著者|愛著述>爱著述|愛著錄>爱著录|慣著作>惯著作|慣著名>惯著名|慣著書>惯著书|慣著稱>惯著称|慣著者>惯著者|慣著述>惯著述|慣著錄>惯著录|憑著作>凭著作|憑著名>凭著名|憑著者>凭著者|應著作>应著" +
  "作|應著名>应著名|應著書>应著书|應著稱>应著称|應著者>应著者|應著述>应著述|應著錄>应著录|懷著作>怀著作|懷著名>怀著名|懷著書>怀著书|懷著稱>怀著称|懷著者>怀著者|懷著述>怀著述|懷著錄>怀著录|戀著作>" +
  "恋著作|戀著名>恋著名|戀著書>恋著书|戀著稱>恋著称|戀著者>恋著者|戀著述>恋著述|戀著錄>恋著录|戰著作>战著作|戰著名>战著名|戰著書>战著书|戰著稱>战著称|戰著者>战著者|戰著述>战著述|戰著錄>战著录|戴卓" +
  "爾>撒切尔|戴著作>戴著作|戴著名>戴著名|戴著書>戴著书|戴著稱>戴著称|戴著者>戴著者|戴著述>戴著述|戴著錄>戴著录|打著作>打著作|打著名>打著名|打著書>打著书|打著稱>打著称|打著者>打著者|打著述>打著述|" +
  "打著錄>打著录|托巴哥>多巴哥|扛著作>扛著作|扛著名>扛著名|扛著書>扛著书|扛著稱>扛著称|扛著者>扛著者|扛著述>扛著述|扛著錄>扛著录|抓著作>抓著作|抓著名>抓著名|抓著稱>抓著称|抓著者>抓著者|抓著述>抓著" +
  "述|抓著錄>抓著录|披著作>披著作|披著名>披著名|披著書>披著书|披著稱>披著称|披著者>披著者|披著述>披著述|披著錄>披著录|披頭四>披头士|抬著作>抬著作|抬著名>抬著名|抬著稱>抬著称|抬著者>抬著者|抬著述>" +
  "抬著述|抬著錄>抬著录|抱著作>抱著作|抱著名>抱著名|抱著稱>抱著称|抱著者>抱著者|抱著述>抱著述|抱著錄>抱著录|拉著作>拉著作|拉著名>拉著名|拉著書>拉著书|拉著稱>拉著称|拉著者>拉著者|拉著述>拉著述|拉著" +
  "錄>拉著录|拎著作>拎著作|拎著名>拎著名|拎著稱>拎著称|拎著者>拎著者|拎著述>拎著述|拎著錄>拎著录|拖著作>拖著作|拖著名>拖著名|拖著稱>拖著称|拖著者>拖著者|拖著述>拖著述|拖著錄>拖著录|拼著作>拼著作|" +
  "拼著名>拼著名|拼著稱>拼著称|拼著者>拼著者|拼著述>拼著述|拼著錄>拼著录|拿著作>拿著作|拿著名>拿著名|拿著稱>拿著称|拿著者>拿著者|拿著述>拿著述|拿著錄>拿著录|持著作>持著作|持著名>持著名|持著稱>持著" +
  "称|持著者>持著者|持著述>持著述|持著錄>持著录|挑著作>挑著作|挑著名>挑著名|挑著稱>挑著称|挑著者>挑著者|挑著述>挑著述|挑著錄>挑著录|挨著作>挨著作|挨著名>挨著名|挨著稱>挨著称|挨著者>挨著者|挨著述>" +
  "挨著述|挨著錄>挨著录|捆著作>捆著作|捆著名>捆著名|捆著稱>捆著称|捆著者>捆著者|捆著述>捆著述|捆著錄>捆著录|掃瞄器>扫描仪|掌上壓>俯卧撑|掖著作>掖著作|掖著名>掖著名|掖著稱>掖著称|掖著者>掖著者|掖著" +
  "述>掖著述|掖著錄>掖著录|掙著作>挣著作|掙著名>挣著名|掙著書>挣著书|掙著稱>挣著称|掙著者>挣著者|掙著述>挣著述|掙著錄>挣著录|接著作>接著作|接著名>接著名|接著稱>接著称|接著者>接著者|接著述>接著述|" +
  "接著錄>接著录|控制項>控件|揉著作>揉著作|揉著名>揉著名|揉著書>揉著书|揉著稱>揉著称|揉著者>揉著者|揉著述>揉著述|揉著錄>揉著录|提著作>提著作|提著名>提著名|提著稱>提著称|提著者>提著者|提著述>提著述" +
  "|提著錄>提著录|揮著作>挥著作|揮著名>挥著名|揮著稱>挥著称|揮著者>挥著者|揮著述>挥著述|揮著錄>挥著录|摟著作>搂著作|摟著名>搂著名|摟著稱>搂著称|摟著者>搂著者|摟著述>搂著述|摟著錄>搂著录|撼著作>撼" +
  "著作|撼著名>撼著名|撼著書>撼著书|撼著稱>撼著称|撼著者>撼著者|撼著述>撼著述|撼著錄>撼著录|擋著作>挡著作|擋著名>挡著名|擋著稱>挡著称|擋著者>挡著者|擋著述>挡著述|擋著錄>挡著录|據著作>据著作|據著名" +
  ">据著名|據著書>据著书|據著稱>据著称|據著者>据著者|據著述>据著述|據著錄>据著录|擺著作>摆著作|擺著名>摆著名|擺著稱>摆著称|擺著者>摆著者|擺著述>摆著述|擺著錄>摆著录|攜帶型>便携式|放著作>放著作|放" +
  "著名>放著名|放著称>放著称|放著稱>放著称|敞著作>敞著作|敞著名>敞著名|敞著稱>敞著称|敞著者>敞著者|敞著述>敞著述|敞著錄>敞著录|數位化>数字化|數據機>调制解调器|數著作>数著作|數著名>数著名|數著稱>数" +
  "著称|數著者>数著者|數著述>数著述|數著錄>数著录|斥著作>斥著作|斥著名>斥著名|斥著書>斥著书|斥著稱>斥著称|斥著者>斥著者|斥著述>斥著述|斥著錄>斥著录|昂著作>昂著作|昂著名>昂著名|昂著書>昂著书|昂著稱" +
  ">昂著称|昂著者>昂著者|昂著述>昂著述|昂著錄>昂著录|明白帳>明白账|映著作>映著作|映著名>映著名|映著書>映著书|映著稱>映著称|映著者>映著者|映著述>映著述|映著錄>映著录|晃著作>晃著作|晃著名>晃著名|晃" +
  "著稱>晃著称|晃著者>晃著者|晃著述>晃著述|晃著錄>晃著录|普利茲>普利策|智慧卡>智能卡|智慧型>智能|智財權>知识产权|暗著作>暗著作|暗著名>暗著名|暗著書>暗著书|暗著稱>暗著称|暗著者>暗著者|暗著述>暗著述" +
  "|暗著錄>暗著录|有著作>有著作|有著名>有著名|有著書>有著书|有著稱>有著称|有著者>有著者|有著述>有著述|有著錄>有著录|望著作>望著作|望著名>望著名|望著稱>望著称|望著者>望著者|望著述>望著述|望著錄>望" +
  "著录|朝著作>朝著作|朝著名>朝著名|朝著稱>朝著称|朝著者>朝著者|朝著述>朝著述|朝著錄>朝著录|本著作>本著作|本著名>本著名|本著書>本著书|本著稱>本著称|本著者>本著者|本著述>本著述|本著錄>本著录|枕著作" +
  ">枕著作|枕著名>枕著名|枕著稱>枕著称|枕著者>枕著者|枕著述>枕著述|枕著錄>枕著录|查維茲>查韦斯|柯林頓>克林顿|柴契爾>撒切尔|梳著作>梳著作|梳著名>梳著名|梳著稱>梳著称|梳著者>梳著者|梳著述>梳著述|梳" +
  "著錄>梳著录|森巴舞>桑巴舞|樂著作>乐著作|樂著名>乐著名|樂著書>乐著书|樂著稱>乐著称|樂著者>乐著者|樂著述>乐著述|樂著錄>乐著录|機械人>机器人|歐巴馬>奥巴马|殺著作>杀著作|殺著名>杀著名|殺著書>杀著书" +
  "|殺著稱>杀著称|殺著者>杀著者|殺著述>杀著述|殺著錄>杀著录|求著作>求著作|求著名>求著名|求著書>求著书|求著稱>求著称|求著者>求著者|求著述>求著述|求著錄>求著录|沉著作>沉著作|沉著名>沉著名|沉著書>沉" +
  "著书|沉著稱>沉著称|沉著者>沉著者|沉著述>沉著述|沉著錄>沉著录|沿著作>沿著作|沿著名>沿著名|沿著書>沿著书|沿著稱>沿著称|沿著者>沿著者|沿著述>沿著述|沿著錄>沿著录|波札那>博茨瓦纳|波里活>宝莱坞|活著" +
  "作>活著作|活著名>活著名|活著書>活著书|活著稱>活著称|活著者>活著者|活著述>活著述|活著錄>活著录|派屈克>帕特里克|流水帳>流水账|流著作>流著作|流著名>流著名|流著書>流著书|流著稱>流著称|流著者>流著者" +
  "|流著述>流著述|流著錄>流著录|浮著作>浮著作|浮著名>浮著名|浮著書>浮著书|浮著稱>浮著称|浮著者>浮著者|浮著述>浮著述|浮著錄>浮著录|海洛英>海洛因|涼著作>凉著作|涼著名>凉著名|涼著書>凉著书|涼著稱>凉" +
  "著称|涼著者>凉著者|涼著述>凉著述|涼著錄>凉著录|渴著作>渴著作|渴著名>渴著名|渴著書>渴著书|渴著稱>渴著称|渴著者>渴著者|渴著述>渴著述|渴著錄>渴著录|溢著作>溢著作|溢著名>溢著名|溢著書>溢著书|溢著稱" +
  ">溢著称|溢著者>溢著者|溢著述>溢著述|溢著錄>溢著录|溫納圖>瓦努阿图|溫荷克>温得和克|滿著作>满著作|滿著名>满著名|滿著者>满著者|演化論>进化论|演算法>算法|演著作>演著作|演著名>演著名|演著書>演著书|" +
  "演著稱>演著称|演著者>演著者|演著述>演著述|演著錄>演著录|漢諾瓦>汉诺威|漫著作>漫著作|漫著名>漫著名|漫著書>漫著书|漫著稱>漫著称|漫著者>漫著者|漫著述>漫著述|漫著錄>漫著录|潤著作>润著作|潤著名>润著" +
  "名|潤著書>润著书|潤著稱>润著称|潤著者>润著者|潤著述>润著述|潤著錄>润著录|為著作>为著作|為著名>为著名|為著稱>为著称|為著者>为著者|為著述>为著述|為著錄>为著录|烏龍麵>乌冬面|照著作>照著作|照著名>" +
  "照著名|照著書>照著书|照著稱>照著称|照著者>照著者|照著述>照著述|照著錄>照著录|燒著作>烧著作|燒著名>烧著名|燒著稱>烧著称|燒著者>烧著者|燒著述>烧著述|燒著錄>烧著录|爭著作>争著作|爭著名>争著名|爭著" +
  "書>争著书|爭著稱>争著称|爭著者>争著者|爭著述>争著述|爭著錄>争著录|牽著作>牵著作|牽著名>牵著名|牽著書>牵著书|牽著稱>牵著称|牽著者>牵著者|牽著述>牵著述|牽著錄>牵著录|狂牛症>疯牛病|猜著作>猜著作|" +
  "猜著名>猜著名|猜著稱>猜著称|猜著者>猜著者|猜著述>猜著述|猜著錄>猜著录|獲著作>获著作|獲著名>获著名|獲著書>获著书|獲著稱>获著称|獲著者>获著者|獲著述>获著述|獲著錄>获著录|班傑明>本杰明|班固著>班固" +
  "著|甘比亞>冈比亚|甘迺迪>肯尼迪|甜著作>甜著作|甜著名>甜著名|甜著書>甜著书|甜著稱>甜著称|甜著者>甜著者|甜著述>甜著述|甜著錄>甜著录|用著作>用著作|用著名>用著名|用著書>用著书|用著稱>用著称|用著者>" +
  "用著者|用著述>用著述|用著錄>用著录|留尼旺>留尼汪|留著作>留著作|留著名>留著名|留著稱>留著称|留著者>留著者|留著述>留著述|留著錄>留著录|畢卡索>毕加索|畫著作>画著作|畫著名>画著名|畫著稱>画著称|畫著" +
  "者>画著者|當著作>当著作|當著名>当著名|當著書>当著书|當著稱>当著称|當著者>当著者|當著述>当著述|當著錄>当著录|畿內亞>几内亚|疑著作>疑著作|疑著名>疑著名|疑著書>疑著书|疑著稱>疑著称|疑著者>疑著者|" +
  "疑著述>疑著述|疑著錄>疑著录|瘋牛症>疯牛病|發著作>发著作|發著名>发著名|發著稱>发著称|發著者>发著者|白朗寧>勃朗宁|百慕達>百慕大|皺著作>皱著作|皺著名>皱著名|皺著書>皱著书|皺著稱>皱著称|皺著者>皱著" +
  "者|皺著述>皱著述|皺著錄>皱著录|盛著作>盛著作|盛著名>盛著名|盛著書>盛著书|盛著稱>盛著称|盛著者>盛著者|盛著述>盛著述|盛著錄>盛著录|盧安達>卢旺达|盯著作>盯著作|盯著名>盯著名|盯著稱>盯著称|盯著者>" +
  "盯著者|盯著述>盯著述|盯著錄>盯著录|看著作>看著作|看著名>看著名|看著稱>看著称|看著者>看著者|看著述>看著述|看著錄>看著录|真人騷>真人秀|睡著作>睡著作|睡著名>睡著名|睡著書>睡著书|睡著稱>睡著称|睡著" +
  "者>睡著者|睡著述>睡著述|睡著錄>睡著录|瞞著作>瞒著作|瞞著名>瞒著名|瞞著書>瞒著书|瞞著稱>瞒著称|瞞著者>瞒著者|瞞著述>瞒著述|瞞著錄>瞒著录|瞧著作>瞧著作|瞧著名>瞧著名|瞧著稱>瞧著称|瞧著者>瞧著者|" +
  "瞧著述>瞧著述|瞧著錄>瞧著录|瞪著作>瞪著作|瞪著名>瞪著名|瞪著書>瞪著书|瞪著稱>瞪著称|瞪著者>瞪著者|瞪著述>瞪著述|瞪著錄>瞪著录|福著作>福著作|福著名>福著名|福著書>福著书|福著稱>福著称|福著者>福著" +
  "者|福著述>福著述|福著錄>福著录|福馬林>福尔马林|空著作>空著作|空著名>空著名|空著書>空著书|空著稱>空著称|空著者>空著者|空著述>空著述|空著錄>空著录|穿梭機>航天飞机|穿著作>穿著作|穿著名>穿著名|穿著" +
  "書>穿著书|穿著稱>穿著称|穿著者>穿著者|穿著述>穿著述|穿著錄>穿著录|立著作>立著作|立著名>立著名|立著有>立著有|立著称>立著称|立著稱>立著称|立著者>立著者|站著作>站著作|站著名>站著名|站著書>站著书|" +
  "站著稱>站著称|站著者>站著者|站著述>站著述|站著錄>站著录|笑著作>笑著作|笑著名>笑著名|笑著書>笑著书|笑著稱>笑著称|笑著者>笑著者|笑著述>笑著述|笑著錄>笑著录|笨豬跳>蹦极跳|管著作>管著作|管著名>管著" +
  "名|管著書>管著书|管著稱>管著称|管著者>管著者|管著述>管著述|管著錄>管著录|糊塗帳>糊涂账|紐澤西>新泽西|紐西蘭>新西兰|紮著作>扎著作|紮著名>扎著名|紮著書>扎著书|紮著稱>扎著称|紮著者>扎著者|紮著述>" +
  "扎著述|紮著錄>扎著录|綁著作>绑著作|綁著名>绑著名|綁著書>绑著书|綁著稱>绑著称|綁著者>绑著者|綁著述>绑著述|綁著錄>绑著录|經常帳>经常账|經濟帳>经济账|維德角>佛得角|繞著作>绕著作|繞著名>绕著名|繞著" +
  "書>绕著书|繞著稱>绕著称|繞著者>绕著者|繞著述>绕著述|繞著錄>绕著录|繪著名>绘著名|繪著称>绘著称|繪著稱>绘著称|纏著作>缠著作|纏著名>缠著名|纏著書>缠著书|纏著稱>缠著称|纏著者>缠著者|纏著述>缠著述|" +
  "纏著錄>缠著录|绑紧跳>蹦极跳|罩著作>罩著作|罩著名>罩著名|罩著書>罩著书|罩著稱>罩著称|罩著者>罩著者|罩著述>罩著述|罩著錄>罩著录|罵著作>骂著作|罵著名>骂著名|罵著書>骂著书|罵著稱>骂著称|罵著者>骂著" +
  "者|罵著述>骂著述|罵著錄>骂著录|羅亞爾>卢瓦尔|羅浮宮>卢浮宫|美著作>美著作|美著名>美著名|美著書>美著书|美著称>美著称|美著稱>美著称|美著者>美著者|美著述>美著述|美著錄>美著录|義大利>意大利|耀著作>" +
  "耀著作|耀著名>耀著名|耀著書>耀著书|耀著稱>耀著称|耀著者>耀著者|耀著述>耀著述|耀著錄>耀著录|考著作>考著作|考著名>考著名|考著書>考著书|考著稱>考著称|考著者>考著者|考著述>考著述|考著錄>考著录|耶加" +
  "達>雅加达|聖佐治>圣乔治|聽著作>听著作|聽著名>听著名|聽著書>听著书|聽著稱>听著称|聽著者>听著者|聽著述>听著述|聽著錄>听著录|背著作>背著作|背著名>背著名|背著書>背著书|背著稱>背著称|背著者>背著者|" +
  "背著述>背著述|背著錄>背著录|胺基酸>氨基酸|膠著作>胶著作|膠著名>胶著名|膠著書>胶著书|膠著稱>胶著称|膠著者>胶著者|膠著述>胶著述|膠著錄>胶著录|臨著作>临著作|臨著名>临著名|臨著書>临著书|臨著稱>临著" +
  "称|臨著者>临著者|臨著述>临著述|臨著錄>临著录|與著作>与著作|與著名>与著名|與著書>与著书|與著稱>与著称|與著者>与著者|與著述>与著述|與著錄>与著录|舒麥加>舒马赫|艾菲爾>埃菲尔|芮氏0>里氏0|芮氏1>" +
  "里氏1|芮氏2>里氏2|芮氏3>里氏3|芮氏4>里氏4|芮氏5>里氏5|芮氏6>里氏6|芮氏7>里氏7|芮氏8>里氏8|芮氏9>里氏9|苦著作>苦著作|苦著名>苦著名|苦著書>苦著书|苦著稱>苦著称|苦著者>苦著者|苦著" +
  "述>苦著述|苦著錄>苦著录|荷姆茲>霍尔木兹|荷里活>好莱坞|華勒沙>瓦文萨|華里沙>瓦文萨|萬那杜>瓦努阿图|落著作>落著作|落著名>落著名|落著書>落著书|落著稱>落著称|落著者>落著者|落著述>落著述|落著錄>落著" +
  "录|葉里溫>埃里温|著作人>著作人|著作權>著作权|著甚麼>着什么|蒙特婁>蒙特利尔|蒙著作>蒙著作|蒙著名>蒙著名|蒙著書>蒙著书|蒙著稱>蒙著称|蒙著者>蒙著者|蒙著述>蒙著述|蒙著錄>蒙著录|蒲朗克>普朗克|蒲美蓬" +
  ">普密蓬|蒲隆地>布隆迪|蓋亞那>圭亚那|蓋著作>盖著作|蓋著名>盖著名|蓋著稱>盖著称|薛丁格>薛定谔|藏著作>藏著作|藏著名>藏著名|藏著書>藏著书|藏著稱>藏著称|藏著者>藏著者|藏著述>藏著述|藏著錄>藏著录|蘇" +
  "利南>苏里南|蘭卡威>浮罗交怡|蘸著作>蘸著作|蘸著名>蘸著名|蘸著書>蘸著书|蘸著稱>蘸著称|蘸著者>蘸著者|蘸著述>蘸著述|蘸著錄>蘸著录|螢光棒>荧光棒|行人路>人行道|行著作>行著作|行著名>行著名|行著書>行著" +
  "书|行著稱>行著称|行著者>行著者|行著述>行著述|行著錄>行著录|衣著作>衣著作|衣著名>衣著名|衣著書>衣著书|衣著称>衣著称|衣著稱>衣著称|衣著者>衣著者|衣著述>衣著述|衣著錄>衣著录|裝著作>装著作|裝著名>" +
  "装著名|裝著書>装著书|裝著稱>装著称|裝著者>装著者|裝著述>装著述|裝著錄>装著录|裹著作>裹著作|裹著名>裹著名|裹著書>裹著书|裹著稱>裹著称|裹著者>裹著者|裹著述>裹著述|裹著錄>裹著录|複製人>克隆人|西元" +
  "1>公元1|西元2>公元2|西元3>公元3|西元4>公元4|西元5>公元5|西元6>公元6|西元7>公元7|西元8>公元8|西元9>公元9|西元前>公元前|西洋棋>国际象棋|西維爾>塞维利亚|西臺人>赫梯人|西臺國>赫梯" +
  "国|西臺帝>赫梯帝|西臺文>赫梯文|西臺族>赫梯族|西臺王>赫梯王|西臺語>赫梯语|見著作>见著作|見著名>见著名|見著書>见著书|見著稱>见著称|見著者>见著者|見著述>见著述|見著錄>见著录|視著作>视著作|視著名>" +
  "视著名|視著稱>视著称|視著者>视著者|解像度>分辨率|解析度>分辨率|記憶體>内存|記著作>记著作|記著名>记著名|記著書>记著书|記著稱>记著称|記著者>记著者|記著述>记著述|記著錄>记著录|試著作>试著作|試著名" +
  ">试著名|試著書>试著书|試著稱>试著称|試著者>试著者|試著述>试著述|試著錄>试著录|語著作>语著作|語著名>语著名|語著書>语著书|語著稱>语著称|語著者>语著者|語著述>语著述|語著錄>语著录|說著作>说著作|說" +
  "著稱>说著称|說著者>说著者|說著述>说著述|諾曼第>诺曼底|護著作>护著作|護著名>护著名|護著書>护著书|護著稱>护著称|護著者>护著者|護著述>护著述|護著錄>护著录|變著作>变著作|變著名>变著名|變著書>变著书" +
  "|變著稱>变著称|變著者>变著者|變著述>变著述|變著錄>变著录|豎著作>竖著作|豎著名>竖著名|豎著書>竖著书|豎著稱>竖著称|豎著者>竖著者|豎著述>竖著述|豎著錄>竖著录|貝里斯>伯利兹|資料庫>数据库|賈伯斯>乔" +
  "布斯|賓拉登>本拉登|賴索托>莱索托|走著作>走著作|走著名>走著名|走著書>走著书|走著稱>走著称|走著者>走著者|走著述>走著述|走著錄>走著录|超連結>超链接|趕著作>赶著作|趕著名>赶著名|趕著書>赶著书|趕著稱" +
  ">赶著称|趕著者>赶著者|趕著述>赶著述|趕著錄>赶著录|趴著作>趴著作|趴著名>趴著名|趴著書>趴著书|趴著稱>趴著称|趴著者>趴著者|趴著述>趴著述|趴著錄>趴著录|跑著作>跑著作|跑著名>跑著名|跑著書>跑著书|跑" +
  "著稱>跑著称|跑著者>跑著者|跑著述>跑著述|跑著錄>跑著录|跟著作>跟著作|跟著名>跟著名|跟著書>跟著书|跟著稱>跟著称|跟著者>跟著者|跟著述>跟著述|跟著錄>跟著录|跪著作>跪著作|跪著名>跪著名|跪著書>跪著书" +
  "|跪著稱>跪著称|跪著者>跪著者|跪著述>跪著述|跪著錄>跪著录|跳著作>跳著作|跳著名>跳著名|跳著書>跳著书|跳著稱>跳著称|跳著者>跳著者|跳著述>跳著述|跳著錄>跳著录|踏著作>踏著作|踏著名>踏著名|踏著書>踏" +
  "著书|踏著稱>踏著称|踏著者>踏著者|踏著述>踏著述|踏著錄>踏著录|踩著作>踩著作|踩著名>踩著名|踩著書>踩著书|踩著稱>踩著称|踩著者>踩著者|踩著述>踩著述|踩著錄>踩著录|躍著作>跃著作|躍著名>跃著名|躍著書" +
  ">跃著书|躍著稱>跃著称|躍著者>跃著者|躍著述>跃著述|躍著錄>跃著录|身著作>身著作|身著名>身著名|身著書>身著书|身著稱>身著称|身著者>身著者|身著述>身著述|身著錄>身著录|躺著作>躺著作|躺著名>躺著名|躺" +
  "著書>躺著书|躺著稱>躺著称|躺著者>躺著者|躺著述>躺著述|躺著錄>躺著录|車諾比>切尔诺贝利|軟碟機>软驱|載著作>载著作|載著名>载著名|載著書>载著书|載著稱>载著称|載著者>载著者|載著述>载著述|載著錄>载著" +
  "录|轉著作>转著作|轉著名>转著名|轉著書>转著书|轉著稱>转著称|轉著者>转著者|轉著述>转著述|轉著錄>转著录|辛巴威>津巴布韦|辦著作>办著作|辦著名>办著名|辦著書>办著书|辦著稱>办著称|辦著者>办著者|辦著述" +
  ">办著述|辦著錄>办著录|追著作>追著作|追著名>追著名|追著書>追著书|追著稱>追著称|追著者>追著者|追著述>追著述|追著錄>追著录|逆著作>逆著作|逆著名>逆著名|逆著書>逆著书|逆著稱>逆著称|逆著者>逆著者|逆" +
  "著述>逆著述|逆著錄>逆著录|連著作>连著作|連著名>连著名|連著書>连著书|連著稱>连著称|連著者>连著者|連著述>连著述|連著錄>连著录|逼著作>逼著作|逼著名>逼著名|逼著書>逼著书|逼著稱>逼著称|逼著者>逼著者" +
  "|逼著述>逼著述|逼著錄>逼著录|遇著作>遇著作|遇著名>遇著名|遇著書>遇著书|遇著称>遇著称|遇著稱>遇著称|遇著者>遇著者|遇著述>遇著述|遇著錄>遇著录|運算元>算子|過著作>过著作|過著名>过著名|過著稱>过著" +
  "称|過著者>过著者|過著述>过著述|過著錄>过著录|達文西>达芬奇|達著作>达著作|達著名>达著名|達著書>达著书|達著稱>达著称|達著者>达著者|達著述>达著述|達著錄>达著录|邱吉爾>丘吉尔|都卜勒>多普勒|配著作>" +
  "配著作|配著名>配著名|配著書>配著书|配著稱>配著称|配著者>配著者|配著述>配著述|配著錄>配著录|醜著作>丑著作|醜著名>丑著名|醜著書>丑著书|醜著稱>丑著称|醜著者>丑著者|醜著述>丑著述|醜著錄>丑著录|釀著" +
  "作>酿著作|釀著名>酿著名|釀著書>酿著书|釀著稱>酿著称|釀著者>酿著者|釀著述>酿著述|釀著錄>酿著录|金夏沙>金沙萨|鋪著作>铺著作|鋪著名>铺著名|鋪著書>铺著书|鋪著稱>铺著称|鋪著者>铺著者|鋪著述>铺著述|" +
  "鋪著錄>铺著录|錄影帶>录像带|閉著作>闭著作|閉著名>闭著名|閉著書>闭著书|閉著稱>闭著称|閉著者>闭著者|閉著述>闭著述|閉著錄>闭著录|開著作>开著作|開著名>开著名|開著書>开著书|開著稱>开著称|開著者>开著" +
  "者|開著述>开著述|開著錄>开著录|閑著作>闲著作|閑著名>闲著名|閑著書>闲著书|閑著稱>闲著称|閑著者>闲著者|閑著述>闲著述|閑著錄>闲著录|關著作>关著作|關著名>关著名|關著書>关著书|關著稱>关著称|關著者>" +
  "关著者|關著述>关著述|關著錄>关著录|附著作>附著作|附著名>附著名|附著書>附著书|附著稱>附著称|附著者>附著者|附著述>附著述|附著錄>附著录|陋著作>陋著作|陋著名>陋著名|陋著書>陋著书|陋著稱>陋著称|陋著" +
  "者>陋著者|陋著述>陋著述|陋著錄>陋著录|陪著作>陪著作|陪著名>陪著名|陪著書>陪著书|陪著稱>陪著称|陪著者>陪著者|陪著述>陪著述|陪著錄>陪著录|隔著作>隔著作|隔著名>隔著名|隔著書>隔著书|隔著稱>隔著称|" +
  "隔著者>隔著者|隔著述>隔著述|隔著錄>隔著录|隨著作>随著作|隨著名>随著名|隨著書>随著书|隨著稱>随著称|隨著者>随著者|隨著述>随著述|隨著錄>随著录|雅爾達>雅尔塔|雅著作>雅著作|雅著名>雅著名|雅著書>雅著" +
  "书|雅著称>雅著称|雅著稱>雅著称|雅著者>雅著者|雅著述>雅著述|雅著錄>雅著录|雜著作>杂著作|雜著名>杂著名|雜著書>杂著书|雜著稱>杂著称|雜著者>杂著者|雜著述>杂著述|雜著錄>杂著录|雷諾瓦>雷诺阿|電單車>" +
  "摩托车|電晶體>晶体管|非同步>异步|靠著作>靠著作|靠著名>靠著名|靠著稱>靠著称|靠著者>靠著者|靠著述>靠著述|靠著錄>靠著录|音效卡>声卡|響著作>响著作|響著名>响著名|響著書>响著书|響著稱>响著称|響著者>" +
  "响著者|響著述>响著述|響著錄>响著录|頂著作>顶著作|頂著名>顶著名|頂著書>顶著书|頂著稱>顶著称|頂著者>顶著者|頂著述>顶著述|頂著錄>顶著录|順著作>顺著作|順著名>顺著名|順著書>顺著书|順著稱>顺著称|順著" +
  "者>顺著者|順著述>顺著述|順著錄>顺著录|領著作>领著作|領著名>领著名|領著書>领著书|領著稱>领著称|領著者>领著者|領著述>领著述|領著錄>领著录|顯示卡>显卡|飄著作>飘著作|飄著名>飘著名|飄著書>飘著书|飄" +
  "著稱>飘著称|飄著者>飘著者|飄著述>飘著述|飄著錄>飘著录|馬拉威>马拉维|馬爾他>马耳他|駕著作>驾著作|駕著名>驾著名|駕著書>驾著书|駕著稱>驾著称|駕著者>驾著者|駕著述>驾著述|駕著錄>驾著录|騎著作>骑著作" +
  "|騎著名>骑著名|騎著書>骑著书|騎著稱>骑著称|騎著者>骑著者|騎著述>骑著述|騎著錄>骑著录|騙著作>骗著作|騙著名>骗著名|騙著書>骗著书|騙著稱>骗著称|騙著者>骗著者|騙著述>骗著述|騙著錄>骗著录|高畫質>高" +
  "清|高著作>高著作|高著名>高著名|高著書>高著书|高著称>高著称|高著稱>高著称|高著者>高著者|高著述>高著述|高著錄>高著录|鬥著作>斗著作|鬥著名>斗著名|鬥著書>斗著书|鬥著稱>斗著称|鬥著者>斗著者|鬥著述>" +
  "斗著述|鬥著錄>斗著录|黏著作>黏著作|黏著名>黏著名|黏著書>黏著书|黏著稱>黏著称|黏著者>黏著者|黏著述>黏著述|黏著錄>黏著录|黛安娜>戴安娜|點著作>点著作|點著名>点著名|點著稱>点著称|點著者>点著者|點著" +
  "述>点著述|點著錄>点著录|點陣圖>位图|A肝>甲肝|B肝>乙肝|C肝>丙肝|乙份>一份|乙個>一个|乙隻>一只|乾嘉>乾嘉|乾坤>乾坤|乾姊>干姐|乾陵>乾陵|乾隆>乾隆|交帳>交账|介面>界面|付帳>付账|仲介>中介" +
  "|份內>分内|份外>分外|份量>分量|保鑣>保镖|倒帳>倒账|假帳>假账|入帳>入账|公升>升|公厘>毫米|公尺>米|公帳>公账|公釐>毫米|列印>打印|到帳>到账|加彭>加蓬|卓著>卓著|南韓>韩国|卯足>铆足|原著>" +
  "原著|台帳>台账|合著>合著|名份>名分|名著>名著|呆帳>呆账|咖哩>咖喱|唯讀>只读|土著>土著|坎城>戛纳|堂姊>堂姐|報帳>报账|大姊>大姐|天份>天分|姊夫>姐夫|姊姊>姐姐|姊弟>姐弟|學姊>学姐|宿霧>宿务" +
  "|寮國>老挝|寮語>老挝语|專著>专著|對帳>对账|峇里>巴厘|巨著>巨著|巨集>宏|布殊>布什|帕運>残奥|帛琉>帕劳|帳上>账上|帳冊>账册|帳務>账务|帳單>账单|帳外>账外|帳戶>账户|帳房>账房|帳本>账本|帳" +
  "款>账款|帳目>账目|帳簿>账簿|帳號>账号|帳面>账面|幫浦>泵|建帳>建账|御姊>御姐|徵狀>症状|忌廉>奶油|愛滋>艾滋|慰藉>慰藉|成份>成分|披索>比索|拙著>拙著|掃瞄>扫描|撞球>台球|擡著>抬着|收帳>收" +
  "账|放帳>放账|新著>新著|昭著>昭著|显著>显著|晶元>芯片|晶片>芯片|本份>本分|本帳>本账|杜拜>迪拜|東協>东盟|查帳>查账|梵谷>梵高|槍枝>枪支|機率>几率|欄位>字段|欠帳>欠账|死帳>死账|氧份>氧分|" +
  "水份>水分|水氣>水汽|汕埠>圣佩德罗苏拉|汶萊>文莱|沈著>沉着|沖帳>冲账|海浬>海里|混帳>混账|清帳>清账|滑鼠>鼠标|澈底>彻底|煞車>刹车|爛帳>烂账|片語>词组|狄托>铁托|狗隻>犬只|狼藉>狼藉|獨著>独" +
  "著|甚麼>什么|甚麽>什么|疊代>迭代|瞭望>瞭望|矽塵>矽尘|矽尘>矽尘|矽肺>矽肺|矽鋼>矽钢|矽钢>矽钢|硬碟>硬盘|硬體>硬件|碧咸>贝克汉姆|磁碟>磁盘|磁軌>磁道|私帳>私账|私隱>隐私|積架>捷豹|筆帳>笔" +
  "账|算帳>算账|管帳>管账|簽帳>签账|糖份>糖分|組份>组分|結他>吉他|結帳>结账|網路>网络|緣份>缘分|編著>编著|總帳>总账|羅蘋>罗宾|義裔>意裔|職份>职分|舊帳>旧账|舊著>旧著|英吋>英寸|英呎>英尺|" +
  "萌島>马恩岛|落車>下车|葉門>也门|著作>著作|著名>著名|著妳>着妳|著文>著文|著書>著书|著有>著有|著槁>着藁|著緑>着緑|著者>著者|著述>著述|著錄>著录|著録>着録|葛摩>科摩罗|藉著>借着|藍芽>蓝牙|" +
  "蘊藉>蕴藉|蘿拉>劳拉|螢屏>荧屏|表姊>表姐|要帳>要账|規畫>规划|計畫>计划|記帳>记账|認帳>认账|論著>论著|譯著>译著|買帳>买账|賒帳>赊账|賓士>奔驰|賴帳>赖账|身分>身份|軟體>软件|轉帳>转账|轉殖" +
  ">克隆|迦納>加纳|迴圈>循环|逕入>径入|逕到>径到|逕取>径取|逕啟>径启|逕寄>径寄|逕庭>径庭|逕往>径往|逕流>径流|逕自>径自|逕行>径行|逕迎>径迎|進帳>进账|過份>过分|道瓊>道琼斯|遺著>遗著|還帳>" +
  "还账|部份>部分|銷帳>销账|鏈結>链接|開帳>开账|關帳>关账|雜訊>噪声|雷射>激光|非份>非分|韌體>固件|韓戰>朝鲜战争|頻寬>带宽|顯著>显著|飛彈>导弹|鹽份>盐分";


var _t2sMap = null, _t2sIdx = null;
function t2sInit() {
  _t2sMap = new Map();
  for (var i = 0; i < T2S_PAIR.length; i += 2) {
    _t2sMap.set(T2S_PAIR.charAt(i), T2S_PAIR.charAt(i + 1));
  }
  _t2sIdx = Object.create(null);
  T2S_WORD.split("|").forEach(function (rec) {
    var p = rec.indexOf(">");
    if (p < 1) return;
    var a = rec.slice(0, p), b = rec.slice(p + 1);
    if (!a) return;
    var c = a.charAt(0);
    (_t2sIdx[c] || (_t2sIdx[c] = [])).push([a, b]);
  });
  for (var k in _t2sIdx) {
    _t2sIdx[k].sort(function (x, y) { return y[0].length - x[0].length; });
  }
}

/* 字符串里的繁体转简体；本身就是简体就原样返回 */
function t2sText(s) {
  if (s == null) return s;
  var str = String(s);
  if (!str) return str;
  if (!_t2sMap) t2sInit();
  var out = "", i = 0, n = str.length, hit, arr, j, a;
  while (i < n) {
    hit = null;
    arr = _t2sIdx[str.charAt(i)];
    if (arr) {
      for (j = 0; j < arr.length; j++) {
        a = arr[j][0];
        if (a.length <= n - i && str.startsWith(a, i)) { hit = arr[j]; break; }
      }
    }
    if (hit) { out += hit[1]; i += hit[0].length; continue; }
    var ch = str.charAt(i), m = _t2sMap.get(ch);
    out += m === undefined ? ch : m;
    i++;
  }
  return out;
}

/* 已解析的歌词数组：正文、译文、原文、逐字轴统统过一遍 */
function t2sLines(lines) {
  if (!Array.isArray(lines) || !lines.length) return lines;
  return lines.map(function (l) {
    if (!l) return l;
    var o = { t: l.t, text: t2sText(l.text) };
    if (l.tr) o.tr = t2sText(l.tr);
    if (l.raw != null) o.raw = t2sText(l.raw);
    if (Array.isArray(l.words)) {
      o.words = l.words.map(function (w) { return { t: w.t, text: t2sText(w.text) }; });
    }
    return o;
  });
}

/* 老版本存下来的歌词都是繁体：开机洗一遍，只跑一次（洗过就落标记） */
var T2S_MIG_KEY = "duet_t2s_v1";
APP.t2sN = 0;
APP.t2sTotal = 0;
function t2sMigrateAll(list) {
  var done = false;
  try { done = localStorage.getItem(T2S_MIG_KEY) === "1"; } catch (e) {}
  if (done) return 0;
  var changed = [];
  (list || []).forEach(function (t) {
    if (!t) return;
    var diff = false;
    if (Array.isArray(t.lrc) && t.lrc.length) {
      var nl = t2sLines(t.lrc);
      for (var i = 0; i < nl.length; i++) {
        if (nl[i].text !== t.lrc[i].text || nl[i].tr !== t.lrc[i].tr || nl[i].raw !== t.lrc[i].raw) { diff = true; break; }
      }
      if (diff) t.lrc = nl;
    }
    var pt = t.lrcText ? t2sText(t.lrcText) : "";
    if (pt && pt !== t.lrcText) { t.lrcText = pt; diff = true; }
    if (diff) changed.push(t);
  });
  if (changed.length) {
    try {
      if (typeof saveTracksBatch === "function") saveTracksBatch(changed);
      else changed.forEach(function (t) { try { saveTrack(t); } catch (e) {} });
    } catch (e) {}
  }
  APP.t2sN = changed.length;
  APP.t2sTotal += changed.length;
  try { localStorage.setItem(T2S_MIG_KEY, "1"); } catch (e) {}
  return changed.length;
}
/* ===================== 曲库体检 ===================== */
const CHECK_JOB = { busy: false };
function checkDupGroups(list) {
  const map = new Map();
  (list || []).forEach((t) => {
    const k = String(t.name || "").trim().toLowerCase();
    if (!k) return;
    if (!map.has(k)) map.set(k, []);
    map.get(k).push(t);
  });
  const out = [];
  map.forEach((arr) => { if (arr.length > 1) out.push(arr); });
  return out;
}
function checkDeadList(list) {
  return (list || []).filter((t) => t && (t.missing || (!t.url && !t.ref && !t.blob)));
}
function checkReport() {
  const list = APP.lib.slice();
  return {
    list: list,
    dead: checkDeadList(list),
    dups: checkDupGroups(list),
    nolrc: list.filter((t) => !(Array.isArray(t.lrc) && t.lrc.length) && !t.lrcText),
    nocover: list.filter((t) => !t.coverUrl),
  };
}
function renderCheck() {
  const box = $("#chkStats"), listBox = $("#chkList");
  if (!box || !listBox) return;
  const r = checkReport();
  const chip = (n, label) => '<span class="chip' + (n ? " on" : "") + '">' + label + " " + n + "</span>";
  box.innerHTML = chip(r.list.length, "曲库") + chip(r.dead.length, "失效") +
    chip(r.dups.length, "重复组") + chip(r.nolrc.length, "缺歌词") + chip(r.nocover.length, "缺封面");
  const rows = [];
  const deadIds = new Set(r.dead.map((t) => t.id));
  r.dead.slice(0, 20).forEach((t) => rows.push('<div class="storRow"><span>失效 · ' +
    esc(t.name) + '</span><b style="color:var(--err)">打不开</b></div>'));
  r.dups.slice(0, 15).forEach((g) => rows.push('<div class="storRow"><span>重复 · ' +
    esc(g[0].name) + "</span><b>" + g.length + " 份</b></div>"));
  r.nolrc.slice(0, 20).forEach((t) => {
    if (!deadIds.has(t.id)) rows.push('<div class="storRow"><span>缺歌词 · ' + esc(t.name) + "</span><b>—</b></div>");
  });
  r.nocover.slice(0, 20).forEach((t) => {
    if (!deadIds.has(t.id)) rows.push('<div class="storRow"><span>缺封面 · ' + esc(t.name) + "</span><b>—</b></div>");
  });
  listBox.innerHTML = rows.length ? rows.join("")
    : '<div class="plEmpty">曲库很干净，没有发现问题</div>';
}
function openCheck() { openSheet("check"); renderCheck(); }
function checkDedup() {
  const r = checkReport();
  if (!r.dups.length) { hint("没有重复歌曲", 3000); return; }
  let extra = 0;
  r.dups.forEach((g) => { extra += g.length - 1; });
  if (!confirm("发现 " + r.dups.length + " 组同名歌曲，共 " + extra + " 条多余记录。每组保留第一条，删掉其余的？")) return;
  const drop = new Set();
  r.dups.forEach((g) => g.slice(1).forEach((t) => drop.add(t.id)));
  APP.lib = APP.lib.filter((t) => !drop.has(t.id));
  drop.forEach((id) => dropTrackRec(localId(id)));
  saveOrder();
  renderPlaylist();
  renderCheck();
  toast("已移除 " + drop.size + " 条重复记录");
}
function checkDead() {
  const r = checkReport();
  const ids = r.dead.filter((t) => !t.ref).map((t) => t.id);
  if (!ids.length) { hint("没有可清理的失效记录", 3000); return; }
  if (!confirm("清理 " + ids.length + " 条打不开、又没有文件位置的记录？有文件位置的会保留，方便重新选文件。")) return;
  const gone = new Set(ids);
  APP.lib = APP.lib.filter((t) => !gone.has(t.id));
  ids.forEach((id) => dropTrackRec(localId(id)));
  saveOrder();
  renderPlaylist();
  renderCheck();
  toast("已清理 " + ids.length + " 条");
}
async function checkFill() {
  if (CHECK_JOB.busy) { hint("正在体检补全中…", 2500); return; }
  const r = checkReport();
  const needL = r.nolrc.filter((t) => t.url);
  const needC = r.nocover.filter((t) => t.url);
  if (!needL.length && !needC.length) { hint("歌词和封面都齐了", 3000); return; }
  CHECK_JOB.busy = true;
  const btn = $("#chkFill"), bar = $("#chkProg"), fill = $("#chkProgBar");
  const oldText = btn ? btn.textContent : "";
  if (bar) bar.classList.remove("hidden");
  const total = needL.length + needC.length;
  let done = 0, okL = 0, okC = 0;
  const tick = (txt) => {
    done++;
    if (fill) fill.style.width = ((done / total) * 100).toFixed(1) + "%";
    if (btn) btn.textContent = "补全中 " + done + "/" + total;
    if (txt) hint(txt, 6000);
  };
  try {
    for (let i = 0; i < needL.length; i++) {
      const t = needL[i];
      const hit = await matchLyricForTrack(t);
      if (hit && applyLrcHit(t, hit.text, hit.synced, true)) okL++;
      tick("补歌词 " + (i + 1) + "/" + needL.length + "：" + biPretty(t.name));
      await new Promise((res) => setTimeout(res, 260));
    }
    for (let i = 0; i < needC.length; i++) {
      const t = needC[i];
      try { await resolveCover(t); if (t.coverUrl) okC++; } catch (e) {}
      tick("补封面 " + (i + 1) + "/" + needC.length + "：" + biPretty(t.name));
      await new Promise((res) => setTimeout(res, 280));
    }
  } finally {
    CHECK_JOB.busy = false;
    if (btn) btn.textContent = oldText || "补全歌词 + 封面";
    if (fill) fill.style.width = "100%";
    setTimeout(() => { if (bar && !CHECK_JOB.busy) bar.classList.add("hidden"); }, 1600);
    renderCheck();
  }
  toast("体检补全完成：歌词 " + okL + "/" + needL.length + "，封面 " + okC + "/" + needC.length);
}

/* 自动找歌词：开播就查，下一首提前查；同一首 10 分钟内只试一次，避免反复打接口 */
const _lrcBusy = new Set();
async function autoLyric(t, quiet) {
  /* 歌词接口只是几百字节的文本，弱网也照样自动查，不再因为 NETQ.slow 直接放弃 */
  if (!t || !t.name) return;
  if ((Array.isArray(t.lrc) && t.lrc.length) || t.lrcText) return;
  if (_lrcBusy.has(t.id)) return;
  if (Date.now() - (t._lrcTry || 0) < 10 * 60 * 1000) return;
  t._lrcTry = Date.now();
  _lrcBusy.add(t.id);
  try {
    const hit = await matchLyricForTrack(t);
    if (hit) {
      applyLrcHit(t, hit.text, hit.synced, true);
      if (!quiet) {
        hint(hit.synced
          ? "已自动匹配歌词：" + (hit.item.trackName || t.name)
          : "找到纯文本歌词：" + (hit.item.trackName || t.name) + "（不滚动）", 5000);
      }
    }
  } catch (e) {
    /* 网络异常不算「试过了」，下次开播还能再自动查 */
    t._lrcTry = 0;
  } finally { _lrcBusy.delete(t.id); }
}

/* ===================== 边听边聊 ===================== */
APP.chatReply = null;   // 正在引用回复的那条消息 {name,text}

const CHAT_KEY = "duet_chat_v1";        // 聊天记录（本机）
const CHAT_NOTIFY_KEY = "duet.chat_notify";
const CHAT_MAX = 80;                    // 最多保留 80 条
const CHAT_IMG_KEEP = 8;                // 持久化时最多保留 8 张图片
const CHAT_RECALL_MS = 2 * 60 * 1000;   // 2 分钟内可撤回
try {
  const n = JSON.parse(localStorage.getItem(CHAT_NOTIFY_KEY) || "null");
  if (n && typeof n === "object") {
    if (typeof n.vib === "boolean") APP.notify.vib = n.vib;
    if (typeof n.snd === "boolean") APP.notify.snd = n.snd;
  }
} catch (e) {}

function chatNewId() { return "c" + Date.now().toString(36) + Math.random().toString(36).slice(2, 6); }
function chatById(id) {
  for (let i = APP.chatMsgs.length - 1; i >= 0; i--) {
    if (APP.chatMsgs[i].id === id) return APP.chatMsgs[i];
  }
  return null;
}
let _chatQuotaWarned = false;
function chatSave() {
  try {
    const arr = APP.chatMsgs.slice(-CHAT_MAX).map((m) => Object.assign({}, m));
    /* 图片最占空间：只留最近 8 张，更早的标记为已清理 */
    let imgs = 0;
    for (let i = arr.length - 1; i >= 0; i--) {
      if (!arr[i].img) continue;
      imgs++;
      if (imgs > CHAT_IMG_KEEP) { arr[i].img = ""; arr[i].imgGone = true; }
    }
    localStorage.setItem(CHAT_KEY, JSON.stringify(arr));
  } catch (e) {
    /* 空间不足：先丢掉图片再试一次，并明确告诉用户图片被清理了 */
    try {
      const hadImg = APP.chatMsgs.some((m) => m.img);
      const arr = APP.chatMsgs.slice(-CHAT_MAX).map((m) =>
        Object.assign({}, m, { img: "", imgGone: !!(m.img || m.imgGone) }));
      localStorage.setItem(CHAT_KEY, JSON.stringify(arr));
      if (hadImg && !_chatQuotaWarned) {
        _chatQuotaWarned = true;
        toast("本地空间快满了，聊天里较早的图片已自动清理", 4000);
      }
    } catch (e2) {
      try { localStorage.removeItem(CHAT_KEY); } catch (e3) {}
      if (!_chatQuotaWarned) {
        _chatQuotaWarned = true;
        toast("本地空间不足，聊天记录这次没能保存", 4000);
      }
    }
  }
}
function chatLoad() {
  try {
    const arr = JSON.parse(localStorage.getItem(CHAT_KEY) || "[]");
    return Array.isArray(arr)
      ? arr.filter((m) => m && m.id && (m.text || m.img || m.imgGone || m.del)) : [];
  } catch (e) { return []; }
}
function chatAvatar(rec) {
  if (rec.mine) return APP.pf.avatar || AVATARS[rec.av] || defaultAvatar();
  return AVATARS[rec.av] || defaultAvatar();
}

/* 一条消息 → DOM；撤回后显示为灰色占位 */
function chatLineEl(rec) {
  const mine = !!rec.mine;
  const line = document.createElement("div");
  line.className = "chatLine " + (mine ? "me" : "peer");
  line.setAttribute("data-id", rec.id);
  const ava = document.createElement("img");
  ava.className = "chatAva";
  ava.src = chatAvatar(rec);
  ava.alt = "";
  const el = document.createElement("div");
  el.className = "chatMsg " + (mine ? "me" : "peer");
  el.setAttribute("data-id", rec.id);
  el.setAttribute("data-nm", mine ? (APP.pf.name || "我") : (rec.nm || "对方"));
  if (rec.del) {
    el.classList.add("chatTomb");
    el.textContent = mine ? "你撤回了一条消息" : ((rec.nm || "对方") + "撤回了一条消息");
    line.appendChild(el);
    return line;
  }
  el.setAttribute("data-tx", rec.img ? "[图片]" : String(rec.text || "").slice(0, 60));
  if (rec.quote && rec.quote.text) {
    const q = document.createElement("div");
    q.className = "chatQuote";
    q.textContent = (rec.quote.name || "") + "：" + rec.quote.text;
    el.appendChild(q);
  }
  if (rec.img) {
    const im = document.createElement("img");
    im.className = "chatImg";
    im.src = rec.img;
    im.alt = "图片";
    el.appendChild(im);
  } else if (rec.imgGone) {
    const gone = document.createElement("div");
    gone.className = "chatGone";
    gone.textContent = "[图片已清理]";
    el.appendChild(gone);
  }
  if (rec.text) {
    const body = document.createElement("div");
    body.textContent = rec.text;
    el.appendChild(body);
  }
  if (mine) {
    const ack = document.createElement("span");
    ack.className = "chatAck";
    ack.textContent = rec.read ? "已读" : "送达";
    line.appendChild(ack);
    line.appendChild(el);
    line.appendChild(ava);
  } else {
    line.appendChild(ava);
    line.appendChild(el);
  }
  return line;
}

function addChat(text, mine, fromId, quote, opt) {
  if (!UI.chatList) return null;
  const o = opt || {};
  const body = String(text == null ? "" : text).slice(0, 200);
  const img = (typeof o.img === "string" && o.img.indexOf("data:image/") === 0 && o.img.length < 400000)
    ? o.img : "";
  if (!body && !img) return null;
  const rec = {
    id: String(o.id || chatNewId()),
    mine: !!mine,
    text: body,
    img: img,
    ts: Number(o.ts) || Date.now(),
    quote: (quote && quote.text)
      ? { name: String(quote.name || "").slice(0, 20), text: String(quote.text).slice(0, 60) } : null,
    read: !!o.read,
    del: false,
    nm: mine ? "" : String(o.nm || (fromId ? nameOf(fromId) : "对方")).slice(0, 20),
    av: "",
  };
  if (!mine) {
    /* 内置头像只存 key，避免把整段 SVG 写进 localStorage */
    const pava = fromId ? peerPfOf(fromId).avatar : "";
    const k = Object.keys(AVATARS).find((x) => AVATARS[x] === pava);
    if (k) rec.av = k;
  }
  const old = chatById(rec.id);
  if (old) return old;
  const empty = UI.chatList.querySelector(".chatEmpty");
  if (empty) empty.remove();
  UI.chatList.appendChild(chatLineEl(rec));
  while (UI.chatList.children.length > 40) UI.chatList.removeChild(UI.chatList.firstChild);
  UI.chatList.scrollTop = UI.chatList.scrollHeight;
  APP.chatMsgs.push(rec);
  while (APP.chatMsgs.length > CHAT_MAX) APP.chatMsgs.shift();
  chatSave();
  /* 最近两条同步露在主界面，红点之外还能直接看到内容 */
  APP.chatRecent.push({
    name: mine ? (APP.pf.name || "我") : rec.nm,
    text: (rec.text || (rec.img ? "[图片]" : "[图片已清理]")).slice(0, 80),
  });
  while (APP.chatRecent.length > 2) APP.chatRecent.shift();
  renderChatPeek();
  /* 弹幕屏：开了就把这条消息飘到播放页上 */
  if (rec.text && danmuOn()) floatDanmu(rec.text, mine, mine ? "" : rec.nm);
  return rec;
}

/* 刷新后把本机聊天记录放回消息面板 */
function restoreChat() {
  const arr = chatLoad();
  if (!arr.length || !UI.chatList) return;
  APP.chatMsgs = arr.slice(-CHAT_MAX);
  const empty = UI.chatList.querySelector(".chatEmpty");
  if (empty) empty.remove();
  APP.chatMsgs.forEach((rec) => UI.chatList.appendChild(chatLineEl(rec)));
  while (UI.chatList.children.length > 40) UI.chatList.removeChild(UI.chatList.firstChild);
  UI.chatList.scrollTop = UI.chatList.scrollHeight;
  APP.chatRecent = APP.chatMsgs.slice(-2).map((r) => ({
    name: r.mine ? "我" : (r.nm || "对方"),
    text: r.del ? "撤回了一条消息" : (r.img ? "[图片]" : (r.text || "[图片已清理]").slice(0, 80)),
  }));
  renderChatPeek();
}

/* 关键控制消息（撤回/已读）：多站冗余发出，用同一个 mid 去重 */
function chatPublishCtl(msg) {
  const m = Object.assign({}, msg);
  if (!m.mid) m.mid = APP.me + "-" + (APP.midSeq++).toString(36);
  if (!m.from) m.from = APP.me;
  publish(m);
  setTimeout(() => publish(m), 450);
  setTimeout(() => publish(m), 1100);
}

/* 我看完了对方的哪些消息 → 回执（对方那边变「已读」） */
function chatAckSend() {
  const ids = [];
  APP.chatMsgs.forEach((m) => {
    if (!m.mine && !m.read && !m.del) { m.read = true; ids.push(m.id); }
  });
  if (!ids.length) return;
  chatSave();
  if (APP.room) chatPublishCtl({ k: "chatRead", ids: ids.slice(-30) });
}
function chatApplyRead(ids) {
  let changed = false;
  (Array.isArray(ids) ? ids : []).forEach((id) => {
    const rec = chatById(String(id));
    if (!rec || !rec.mine || rec.read) return;
    rec.read = true;
    changed = true;
    const el = UI.chatList.querySelector('.chatMsg[data-id="' + String(id) + '"]');
    const ack = el && el.parentNode ? el.parentNode.querySelector(".chatAck") : null;
    if (ack) ack.textContent = "已读";
  });
  if (changed) chatSave();
}
function chatMarkDel(rec) {
  rec.del = true;
  rec.text = "";
  rec.img = "";
  rec.imgGone = false;
  rec.quote = null;
  chatSave();
  const old = UI.chatList.querySelector('.chatMsg[data-id="' + rec.id + '"]');
  if (old && old.parentNode) old.parentNode.replaceWith(chatLineEl(rec));
}
function recallChat(id) {
  const rec = chatById(id);
  if (!rec || !rec.mine || rec.del) return;
  if (Date.now() - rec.ts > CHAT_RECALL_MS) { toast("超过 2 分钟，不能撤回了"); return; }
  chatMarkDel(rec);
  chatPublishCtl({ k: "chatDel", id: rec.id });
  toast("已撤回", 1600);
}

/* 长按自己的消息 → 浮出「撤回」按钮（2 分钟内） */
let _recallPop = null;
function hideRecallPop() {
  if (_recallPop) { try { _recallPop.remove(); } catch (e) {} _recallPop = null; }
}
function showRecallPop(el) {
  hideRecallPop();
  const rec = chatById(el.getAttribute("data-id"));
  if (!rec || !rec.mine || rec.del) return;
  if (Date.now() - rec.ts > CHAT_RECALL_MS) { toast("超过 2 分钟，不能撤回了"); return; }
  haptic("longPress");
  APP._recallHold = Date.now();
  const pop = document.createElement("div");
  pop.className = "recallPop";
  const b = document.createElement("button");
  b.type = "button";
  b.textContent = "撤回这条消息";
  b.onclick = (ev) => { ev.stopPropagation(); const id = rec.id; hideRecallPop(); recallChat(id); };
  pop.appendChild(b);
  document.body.appendChild(pop);
  const r = el.getBoundingClientRect();
  const w = 120;
  pop.style.left = Math.max(8, Math.min(window.innerWidth - w - 8, r.left + r.width / 2 - w / 2)) + "px";
  pop.style.top = Math.max(8, r.top - 46) + "px";
  _recallPop = pop;
}

/* 新消息提醒：震动 + 提示音，各自可关 */
function chatNotifySave() {
  try { localStorage.setItem(CHAT_NOTIFY_KEY, JSON.stringify(APP.notify)); } catch (e) {}
}
function chatApplyNotifyUI() {
  const v = $("#chatVibBtn");
  const s = $("#chatSndBtn");
  if (v) v.classList.toggle("on", !!APP.notify.vib);
  if (s) s.classList.toggle("on", !!APP.notify.snd);
}
let _chatActx = null;
function chatBeep() {
  try {
    const AC = window.AudioContext || window.webkitAudioContext;
    if (!AC) return;
    _chatActx = _chatActx || new AC();
    if (_chatActx.state === "suspended") { try { _chatActx.resume(); } catch (e) {} }
    const t = _chatActx.currentTime;
    const o = _chatActx.createOscillator();
    const g = _chatActx.createGain();
    o.type = "sine";
    o.frequency.setValueAtTime(880, t);
    o.frequency.setValueAtTime(1180, t + 0.1);
    g.gain.setValueAtTime(0.0001, t);
    g.gain.exponentialRampToValueAtTime(0.16, t + 0.02);
    g.gain.exponentialRampToValueAtTime(0.0001, t + 0.26);
    o.connect(g);
    g.connect(_chatActx.destination);
    o.start(t);
    o.stop(t + 0.28);
  } catch (e) {}
}
function chatNotifyPing() {
  if (APP.notify.vib) { try { if (navigator.vibrate) navigator.vibrate([90, 60, 90]); } catch (e) {} }
  if (APP.notify.snd) chatBeep();
}

/* 发图片：先压到 480px，再大就压到 320px，尽量让消息能过中转 */
async function sendChatImage(file) {
  if (!file || !/^image\//.test(file.type || "")) { toast("请选择图片文件"); return; }
  try {
    let blob = await shrinkImage(file, 480, 480);
    if (!blob) throw new Error("shrink");
    let data = await blobToDataUrl(blob);
    if (data.length > 140000) {
      const small = await shrinkImage(blob, 320, 320);
      if (small) data = await blobToDataUrl(small);
    }
    if (data.length > 400000) { toast("图片太大，换一张试试"); return; }
    const id = chatNewId();
    const ts = Date.now();
    addChat("", true, "", null, { id: id, img: data, ts: ts });
    publish({ k: "chat", from: APP.me, id: id, img: data, ts: ts });
  } catch (e) {
    toast("图片处理失败，换一张试试");
  }
}

/* 系统消息时间线：进房 / 退房 / 切歌 / 暂停 / 房主变更，只写聊天流，不进未读红点 */
function addSys(text) {
  if (!UI.chatList || !text) return;
  const empty = UI.chatList.querySelector(".chatEmpty");
  if (empty) empty.remove();
  const el = document.createElement("div");
  el.className = "chatSys";
  el.textContent = text;
  UI.chatList.appendChild(el);
  while (UI.chatList.children.length > 24) UI.chatList.removeChild(UI.chatList.firstChild);
  if (sheetOn("chat")) UI.chatList.scrollTop = UI.chatList.scrollHeight;
}

/* 表情飘屏：整屏从下往上飘，本机先飘，再广播给房间里其他人 */
function floatEmoji(e, fromId) {
  if (!UI.emojiFly || !e) return;
  const i = document.createElement("i");
  i.textContent = String(e).slice(0, 8);
  i.style.left = (6 + Math.random() * 82).toFixed(1) + "%";
  i.style.fontSize = (30 + Math.random() * 22).toFixed(0) + "px";
  i.style.setProperty("--r", (Math.random() * 50 - 25).toFixed(0) + "deg");
  const ms = 2600 + Math.random() * 900;
  i.style.animationDuration = ms + "ms";
  UI.emojiFly.classList.add("on");
  UI.emojiFly.appendChild(i);
  setTimeout(() => {
    try { i.remove(); } catch (err) {}
    if (UI.emojiFly && !UI.emojiFly.children.length) UI.emojiFly.classList.remove("on");
  }, ms + 120);
  if (fromId && fromId !== APP.me) {
    const nm = nameOf(fromId);
    if (nm && nm !== "对方") {
      const last = APP._lastFlyTs || 0;
      if (Date.now() - last > 1200) {
        APP._lastFlyTs = Date.now();
        toast(nm + " 发来 " + e, 1200);
      }
    }
  }
}
function sendFloatEmoji(e) {
  if (!e) return;
  floatEmoji(e);
  publish({ k: "emoji", from: APP.me, e: String(e).slice(0, 8) });
}


/* 引用回复：点聊天里任意一条，把它挂到输入框上面的引用条 */
function setChatReply(q) {
  APP.chatReply = q || null;
  const bar = $("#chatReplyBar");
  const txt = $("#chatReplyText");
  if (!bar || !txt) return;
  bar.classList.toggle("hidden", !q);
  txt.textContent = q ? "回复 " + (q.name || "对方") + "：" + String(q.text || "").slice(0, 24) : "";
  if (q) { try { UI.chatInput.focus(); } catch (e) {} }
}
function clearChatReply() { setChatReply(null); }

function sendChat() {
  const text = (UI.chatInput.value || "").trim();
  if (!text) return;
  UI.chatInput.value = "";
  const q = APP.chatReply;
  const id = chatNewId();
  const ts = Date.now();
  addChat(text, true, "", q, { id: id, ts: ts });
  const msg = { k: "chat", from: APP.me, id: id, text: text.slice(0, 200), ts: ts };
  if (q) msg.quote = { name: String(q.name || "").slice(0, 20), text: String(q.text || "").slice(0, 60) };
  publish(msg);
  clearChatReply();
}

/* ===================== 专辑封面：自动联网匹配 + 本地缓存 + 手动更换 ===================== */
const COVER_Q = [];
const _coverQueued = Object.create(null);
let _coverBusy = 0;

/* 繁简归一：直接用 14a 里的完整词表（4056 个单字 + 词组纠偏），比手写常用字全得多。
   只用于「像不像」的比较，不改任何已存的原文字。 */
function toSimp(s) {
  return t2sText(String(s || ""));
}

function normTxt(s) {
  return toSimp(String(s || "").toLowerCase().replace(/[\s\-_—–·,，。.、'’"“”()（）\[\]【】]/g, ""));
}

/* 字符重合度：兜底处理繁简表没覆盖到的字（如「告白氣球 / 告白气球」） */
function simRatio(a, b) {
  if (!a || !b) return 0;
  const rest = Array.from(b);
  let hit = 0;
  Array.from(a).forEach((ch) => {
    const i = rest.indexOf(ch);
    if (i >= 0) { rest.splice(i, 1); hit++; }
  });
  return (2 * hit) / (a.length + b.length);
}

let _coverLast = 0;
let _coverCool = 0;   /* 被限流时进入冷却，避免一直重试 */

async function timedFetch(url, ms) {
  const ctl = new AbortController();
  const to = setTimeout(() => { try { ctl.abort(); } catch (e) {} }, ms || 8000);
  try {
    return await fetch(url, { mode: "cors", signal: ctl.signal });
  } finally {
    clearTimeout(to);
  }
}

/* 封面打分：用「候选歌名 + 候选歌手」判断，歌名对得准就算高，歌手对上再加分 */
function coverScore(x, title, artist) {
  const tn = normTxt(x.trackName || "");
  const ct = normTxt(title || "");
  if (!tn || !ct) return 0;
  let ts = 0;
  if (tn === ct) ts = 1;
  else if (tn.indexOf(ct) >= 0 || (ct.indexOf(tn) >= 0 && tn.length >= 2)) ts = 0.9;
  else if (tn.length >= 2 && ct.length >= 2 && simRatio(tn, ct) >= 0.72) ts = 0.84;
  if (!ts) return 0;
  const an = normTxt(x.artistName || ""), ca = normTxt(artist || "");
  let as = 0;
  if (ca && an) {
    if (an === ca || an.indexOf(ca) >= 0 || ca.indexOf(an) >= 0) as = 1;
    else if (simRatio(an, ca) >= 0.6) as = 0.7;
  }
  return Math.min(1, ts * 0.8 + as * 0.2);
}

/* 把文件名拆成「歌名 歌手」的搜索词：带歌手的组合优先，纯歌名兜底，两种顺序都试 */
function coverQueries(t) {
  const name = typeof t === "string" ? t : ((t && t.name) || "");
  const cands = lyricCandidates(name);
  const out = [];
  const seen = Object.create(null);
  const add = (title, artist) => {
    const tt = String(title || "").trim();
    if (!tt) return;
    const q = (tt + " " + String(artist || "").trim()).trim();
    const k = q.toLowerCase();
    if (seen[k]) return;
    seen[k] = 1;
    out.push({ q, title: tt, artist: String(artist || "").trim() });
  };
  cands.forEach((c) => { if (c.artist) add(c.title, c.artist); });
  cands.forEach((c) => add(c.title, ""));
  return out.slice(0, 3);
}

async function searchCover(t) {
  if (Date.now() < _coverCool) throw new Error("HTTP 429");
  const queries = coverQueries(t);
  if (!queries.length) return null;
  let best = null, bs = 0, reqs = 0;
  /* 台区/港区的中文曲库最全，美区兜底；找到很匹配的就提前收工 */
  for (const q of queries) {
    for (const country of ["tw", "us"]) {
      if (reqs >= 5) break;
      const wait = Math.max(0, 320 - (Date.now() - _coverLast));
      if (wait) await new Promise((r) => setTimeout(r, wait));
      _coverLast = Date.now();
      reqs++;
      const url = "https://itunes.apple.com/search?term=" + encodeURIComponent(q.q) +
        "&entity=song&limit=6&country=" + country + "&lang=zh_cn";
      const r = await timedFetch(url, 8000);
      if (r.status === 403 || r.status === 429) {
        _coverCool = Date.now() + 90000;
        throw new Error("HTTP " + r.status);
      }
      if (!r.ok) throw new Error("HTTP " + r.status);
      const j = await r.json();
      ((j && j.results) || []).forEach((x) => {
        if (!x || !x.artworkUrl100) return;
        const score = coverScore(x, q.title, q.artist);
        if (score > bs) { bs = score; best = x; }
      });
      if (bs >= 0.9) break;
    }
    if (bs >= 0.9) break;
  }
  if (!best || bs < 0.72) return null;
  return {
    artwork: String(best.artworkUrl100).replace(/\/\d+x\d+bb\.(jpg|png)$/i, "/300x300bb.jpg"),
    artist: best.artistName || "",
  };
}

/* 压成 300×300 小图再存，省空间；大图裁成正方形 */
async function shrinkImage(blob, w, h) {
  let bmp;
  try { bmp = await createImageBitmap(blob); }
  catch (e) {
    bmp = await new Promise((res, rej) => {
      const img = new Image();
      const u = URL.createObjectURL(blob);
      img.onload = () => { res(img); setTimeout(() => { try { URL.revokeObjectURL(u); } catch (e) {} }, 0); };
      img.onerror = (ev) => { try { URL.revokeObjectURL(u); } catch (e) {} rej(ev); };
      img.src = u;
    });
  }
  const cv = document.createElement("canvas");
  cv.width = w; cv.height = h;
  const ctx = cv.getContext("2d");
  const scale = Math.max(w / bmp.width, h / bmp.height);
  const dw = bmp.width * scale, dh = bmp.height * scale;
  ctx.drawImage(bmp, (w - dw) / 2, (h - dh) / 2, dw, dh);
  if (bmp.close) try { bmp.close(); } catch (e) {}
  return await new Promise((res) => cv.toBlob((b) => res(b), "image/jpeg", 0.82));
}

async function fetchCoverBlob(url) {
  const r = await timedFetch(url, 8000);
  if (!r.ok) throw new Error("img " + r.status);
  const b = await r.blob();
  if (!b || b.size < 512) throw new Error("small");
  const out = await shrinkImage(b, 300, 300);
  if (!out || out.size < 512) throw new Error("shrink");
  return out;
}

function coverGet(k) {
  return openDB().then((db) => new Promise((res) => {
    const tx = db.transaction("covers", "readonly");
    const rq = tx.objectStore("covers").get(k);
    rq.onsuccess = () => res(rq.result || null);
    rq.onerror = () => res(null);
  })).catch(() => null);
}

function coverPut(k, blob, src, artist) {
  return dbDo("covers", "readwrite", (st) =>
    st.put({ k: k, blob: blob, src: src || "auto", artist: artist || "", at: Date.now() })).catch(() => {});
}

function coverDel(k) {
  dbDo("covers", "readwrite", (st) => st.delete(k)).catch(() => {});
}
/* 1.17.3 起换用 covmiss2 前缀：旧的「找不到封面」记录是按老逻辑写的，不能继续挡住新匹配 */
const COVER_MISS_DAYS = 7;
function coverMissGet(k) {
  return openDB().then((db) => new Promise((res) => {
    const tx = db.transaction("meta", "readonly");
    const rq = tx.objectStore("meta").get("covmiss2:" + k);
    rq.onsuccess = () => {
      const rec = rq.result;
      res(!!(rec && rec.at && Date.now() - rec.at < COVER_MISS_DAYS * 86400000));
    };
    rq.onerror = () => res(false);
  })).catch(() => false);
}
function coverMissPut(k) {
  return dbDo("meta", "readwrite", (st) => st.put({ k: "covmiss2:" + k, at: Date.now() })).catch(() => {});
}
function coverMissDel(k) {
  dbDo("meta", "readwrite", (st) => st.delete("covmiss2:" + k)).catch(() => {});
}
/* 封面缓存统计：张数 + 总体积 */
function coversInfo() {
  return openDB().then((db) => new Promise((res) => {
    const tx = db.transaction("covers", "readonly");
    const rq = tx.objectStore("covers").openCursor();
    let n = 0, bytes = 0;
    rq.onsuccess = () => {
      const cur = rq.result;
      if (!cur) { res({ n: n, bytes: bytes }); return; }
      const v = cur.value || {};
      n++;
      if (v.blob && v.blob.size) bytes += v.blob.size;
      cur.continue();
    };
    rq.onerror = () => res({ n: n, bytes: bytes });
  })).catch(() => ({ n: 0, bytes: 0 }));
}
function cleanCovers() {
  return dbDo("covers", "readwrite", (st) => st.clear()).catch(() => {});
}

function coverSlot(t) {
  return '<span class="plCover" data-id="' + t.id + '">' +
    (t.coverUrl ? '<img src="' + t.coverUrl + '" alt="">' : "♪") + "</span>";
}

function updateRowCover(t) {
  if (!t || !t.coverUrl) return;
  document.querySelectorAll(".plCover").forEach((s) => {
    if (s.dataset.id !== t.id) return;
    if (!s.firstElementChild || s.firstElementChild.tagName !== "IMG") {
      s.innerHTML = '<img src="' + t.coverUrl + '" alt="">';
    }
  });
}

function applyCoverUI(t) {
  if (!t) return;
  updateRowCover(t);
  if (t.id !== APP.curId) return;
  if (UI.stage && !UI.stage.classList.contains("hidden")) renderStage();
  const card = $("#cardPlayer"), bg = $("#coverBg"), img = $("#coverImg"), ph = $("#coverPh"), ar = $("#songArtist");
  if (t.coverUrl) {
    if (img) {
      /* 切歌时旧封面先淡出，新封面加载完成再淡入，避免硬切闪一下 */
      if (img.getAttribute("src") !== t.coverUrl) {
        img.classList.add("fadeIn");
        img.onload = () => { img.classList.remove("fadeIn"); img.onload = null; };
        img.src = t.coverUrl;
      }
      img.classList.remove("hidden");
      if (img.complete) img.classList.remove("fadeIn");
    }
    if (ph) ph.classList.add("hidden");
    if (bg) bg.style.backgroundImage = 'url("' + t.coverUrl + '")';
    if (card) card.classList.add("hasCover");
    /* 动态配色：从新封面重新取色 */
    applyDynFromCover(t.coverUrl);
  } else {
    if (img) { img.removeAttribute("src"); img.classList.add("hidden"); }
    if (ph) ph.classList.remove("hidden");
    if (bg) bg.style.backgroundImage = "";
    if (card) card.classList.remove("hasCover");
  }
  if (ar) {
    if (t.coverArtist) { ar.textContent = t.coverArtist; ar.classList.remove("hidden"); }
    else { ar.textContent = ""; ar.classList.add("hidden"); }
  }
  /* 浏览器里同步到系统媒体面板；App 里由原生服务负责 */
  syncMediaSession();
  if (MCTL) setTimeout(mediaSync, 80);
}

/* ===================== 系统媒体面板（v1.14.0） ===================== */
function mediaArtwork(t) {
  return t && t.coverUrl
    ? [{ src: t.coverUrl, sizes: "512x512", type: "image/jpeg" }]
    : [{ src: "icon-512.png", sizes: "512x512", type: "image/png" }];
}
function syncMediaSession() {
  if (MCTL || !("mediaSession" in navigator)) return;
  const t = findTrack(APP.curId);
  const ms = navigator.mediaSession;
  if (t) {
    try {
      ms.metadata = new MediaMetadata({
        title: biPretty(t.name) || "一起听",
        artist: t.coverArtist || "双人同步播放器",
        album: "一起听",
        artwork: mediaArtwork(t),
      });
    } catch (e) {}
  }
  try { ms.playbackState = audio.paused ? "paused" : "playing"; } catch (e) {}
  syncMediaPosition();
}
/* 锁屏/通知栏的进度条：duration + position + 播放速率 */
let _posTs = 0;
function syncMediaPosition() {
  if (MCTL || !("mediaSession" in navigator)) return;
  const ms = navigator.mediaSession;
  if (!ms.setPositionState) return;
  const d = Number(audio.duration) || 0;
  const p = Number(audio.currentTime) || 0;
  if (!d || !isFinite(d) || p < 0 || p > d) return;
  try {
    ms.setPositionState({ duration: d, playbackRate: audio.playbackRate || 1, position: p });
  } catch (e) {}
}

/* ===================== 全屏播放页 ===================== */
let _stageColorUrl = "";
function openStage() {
  const t = findTrack(APP.curId);
  if (!UI.stage) return;
  if (!t ) { hint("先选一首歌再打开全屏播放页", 3000); return; }
  UI.stage.classList.remove("hidden");
  renderStage();
  applyStageColor(t.coverUrl || "");
  syncBackGuard();
}
function closeStage() {
  if (UI.stage) UI.stage.classList.add("hidden");
  syncBackGuard();
}
/* 全屏播放页每 250ms 被 tick 调一次。这里原本无条件重写 8 处文本/属性，
   切歌之后这些值其实一秒要写 4 遍同样的内容 —— 每次写入都会让样式与布局重算。
   下面按「切歌才换」与「值变了才写」两类分开缓存。 */
const _stC = { tid: "", cover: null, seek: -1, cur: "", dur: "", play: "", peer: "", lyr: "" };
function renderStage() {
  if (!UI.stage || UI.stage.classList.contains("hidden")) return;
  const t = findTrack(APP.curId);
  if (!t) return;
  if (_stC.tid !== t.id) {
    _stC.tid = t.id;
    _stC.lyr = "";
    _stC.cover = null;
    if (UI.stageName) UI.stageName.textContent = biPretty(t.name) || "—";
    if (UI.stageArtist) UI.stageArtist.textContent = t.coverArtist || "";
  }
  if (UI.stageCover && _stC.cover !== (t.coverUrl || "")) {
    _stC.cover = t.coverUrl || "";
    if (t.coverUrl) {
      if (UI.stageCover.getAttribute("src") !== t.coverUrl) UI.stageCover.src = t.coverUrl;
      UI.stageCover.classList.remove("hidden");
      if (UI.stagePh) UI.stagePh.classList.add("hidden");
    } else {
      UI.stageCover.removeAttribute("src");
      UI.stageCover.classList.add("hidden");
      if (UI.stagePh) UI.stagePh.classList.remove("hidden");
    }
  }
  if (t.coverUrl && t.coverUrl !== _stageColorUrl) applyStageColor(t.coverUrl);
  const d = audio.duration || 0;
  if (UI.stageSeek && document.activeElement !== UI.stageSeek) {
    const sv = d > 0 ? Math.round((audio.currentTime / d) * 1000) : 0;
    if (_stC.seek !== sv) { _stC.seek = sv; UI.stageSeek.value = sv; }
  }
  const curTxt = fmtTime(audio.currentTime || 0);
  if (UI.stageCur && _stC.cur !== curTxt) { _stC.cur = curTxt; UI.stageCur.textContent = curTxt; }
  const durTxt = fmtTime(d);
  if (UI.stageDur && _stC.dur !== durTxt) { _stC.dur = durTxt; UI.stageDur.textContent = durTxt; }
  /* 播放图标统一由 paintPlaySvgs()（renderStageExtra 里）写，这里不再重复覆盖 */
  if (UI.stagePeer) {
    const peerTxt = (UI.peerStat && !UI.peerStat.classList.contains("hidden") && UI.peerStatText)
      ? UI.peerStatText.textContent : "";
    if (_stC.peer !== peerTxt) { _stC.peer = peerTxt; UI.stagePeer.textContent = peerTxt; }
  }
  if (UI.stageLyr) {
    let lyrTxt = "";
    if (!Array.isArray(t.lrc) || !t.lrc.length) {
      lyrTxt = t.lrcText ? "（纯文本歌词，可在主界面查看）" : "";
    } else {
      const cur = audio.currentTime - (APP.lrcOff || 0);
      let idx = -1;
      for (let i = 0; i < t.lrc.length; i++) {
        if (t.lrc[i].t <= cur + 0.05) idx = i; else break;
      }
      lyrTxt = idx >= 0 ? t.lrc[idx].text : "";
    }
    if (_stC.lyr !== lyrTxt) { _stC.lyr = lyrTxt; UI.stageLyr.textContent = lyrTxt; }
  }
  renderSpeed();
  try { renderStageExtra(); } catch (e) {}
}
/* 从封面取一个主色，给全屏页做渐变背景；取不到就回退到默认深色 */
function applyStageColor(url) {
  const st = UI.stage;
  if (!st) return;
  _stageColorUrl = url || "";
  if (!url) {
    st.style.removeProperty("--stageA");
    st.style.removeProperty("--stageB");
    st.style.removeProperty("--stageImg");
    return;
  }
  st.style.setProperty("--stageImg", 'url("' + url + '")');
  const img = new Image();
  img.crossOrigin = "anonymous";
  img.onload = () => {
    try {
      const cv = document.createElement("canvas");
      cv.width = 24; cv.height = 24;
      const ctx = cv.getContext("2d");
      ctx.drawImage(img, 0, 0, 24, 24);
      const data = ctx.getImageData(0, 0, 24, 24).data;
      let r = 0, g = 0, b = 0, n = 0;
      let best = { r: 0, g: 0, b: 0, s: 0 };
      for (let i = 0; i < data.length; i += 4) {
        if (data[i + 3] < 128) continue;
        const rr = data[i], gg = data[i + 1], bb = data[i + 2];
        r += rr; g += gg; b += bb; n++;
        const mx = Math.max(rr, gg, bb), mn = Math.min(rr, gg, bb);
        const s = mx ? (mx - mn) / mx : 0;
        if (s > best.s) best = { r: rr, g: gg, b: bb, s: s };
      }
      if (!n) return;
      const avg = { r: r / n, g: g / n, b: b / n };
      const pick = best.s > 0.25 ? best : avg;
      const mix = (c, k) => Math.round(Math.min(255, Math.max(0, c * k)));
      st.style.setProperty("--stageA", "rgb(" + mix(pick.r, 0.9) + "," + mix(pick.g, 0.9) + "," + mix(pick.b, 0.9) + ")");
      st.style.setProperty("--stageB", "rgb(" + mix(avg.r, 0.3) + "," + mix(avg.g, 0.3) + "," + mix(avg.b, 0.3) + ")");
    } catch (e) {
      st.style.removeProperty("--stageA");
      st.style.removeProperty("--stageB");
    }
  };
  img.onerror = () => {
    st.style.removeProperty("--stageA");
    st.style.removeProperty("--stageB");
  };
  img.src = url;
}

/* ============ 手势：双击切歌 / 上下滑音量 / 左右滑进度 / 长按 2× 试听 ============ */
function bindPlayerGestures(el, isStage) {
  if (!el) return;
  let sx = 0, sy = 0, t0 = 0, moved = false, holdTimer = null, holding = false;
  let volStart = 100, lastTap = 0, tapTimer = null;
  let axis = "", seekFrom = 0, seekTo = 0, seekDur = 0;
  const tip = isStage ? $("#seekTip") : null;
  const tipMain = isStage ? $("#seekTipMain") : null;
  const tipSub = isStage ? $("#seekTipSub") : null;
  const hideTip = () => { if (tip) tip.classList.remove("on"); };
  const skip = (t) => {
    if (!t || !t.closest) return false;
    if (t.closest("input,textarea,select")) return true;
    if (isStage && t.closest(".stageHead,.stageCtrl,.stageSpeedRow")) return true;
    return false;
  };
  el.addEventListener("touchstart", (e) => {
    if (e.touches.length !== 1 || skip(e.target)) return;
    const tc = e.touches[0];
    sx = tc.clientX; sy = tc.clientY;
    t0 = Date.now(); moved = false; holding = false; axis = "";
    seekFrom = Number(audio.currentTime) || 0;
    seekDur = Number(audio.duration) || 0;
    volStart = Number((UI.vol && UI.vol.value) || 100);
    hideTip();
    clearTimeout(holdTimer);
    const holdZone = isStage ? e.target.closest(".stageCoverBox") : e.target.closest("#coverBox");
    if (holdZone) {
      holdTimer = setTimeout(() => {
        if (moved) return;
        holding = true;
        holdSpeed2x(true);
        hint("2× 试听中，松手恢复", 1800);
      }, 500);
    }
  }, { passive: true });
  el.addEventListener("touchmove", (e) => {
    if (holding || !e.touches.length) return;
    const tc = e.touches[0];
    const dx = tc.clientX - sx, dy = tc.clientY - sy;
    if (!moved && (Math.abs(dx) > 12 || Math.abs(dy) > 12)) {
      moved = true;
      clearTimeout(holdTimer);
    }
    if (!moved) return;
    /* 先锁定方向：横向=调进度（仅全屏页），纵向=调音量，避免两种手势互相打架 */
    if (!axis) {
      if (Math.abs(dx) > Math.abs(dy) * 1.2) axis = "seek";
      else if (Math.abs(dy) > Math.abs(dx) * 1.2) axis = "vol";
    }
    if (axis === "seek") {
      if (!isStage || !seekDur) return;
      const delta = Math.max(-seekDur, Math.min(seekDur, dx * 0.5));  // 每滑 1px ≈ 0.5 秒
      seekTo = Math.max(0, Math.min(seekDur - 0.3, seekFrom + delta));
      if (tipMain) tipMain.textContent = fmtTime(seekTo);
      if (tipSub) tipSub.textContent = (delta >= 0 ? "+" : "−") + fmtTime(Math.abs(delta)) + " / " + fmtTime(seekDur);
      if (tip) tip.classList.add("on");
      try { e.preventDefault(); } catch (err) {}
      return;
    }
    if (axis === "vol") {
      const h = Math.max(240, window.innerHeight || 600);   // 按屏幕高度算，小区域滑动也不会太灵敏
      const next = Math.round(Math.max(0, Math.min(100, volStart - dy / h * 100)));
      if (UI.vol && Number(UI.vol.value) !== next) {
        UI.vol.value = next;
        applyVol();
      }
      try { e.preventDefault(); } catch (err) {}
    }
  }, { passive: false });
  el.addEventListener("touchend", (e) => {
    clearTimeout(holdTimer);
    const dt = Date.now() - t0;
    APP._tapGuard = Date.now();
    if (holding) { holding = false; holdSpeed2x(false); return; }
    if (moved) {
      hideTip();
      if (axis === "seek" && isStage) {
        const ex = e.changedTouches && e.changedTouches[0] ? e.changedTouches[0].clientX : sx;
        const dx = ex - sx;
        /* 快速甩动（短距离内大位移）仍然切歌，慢慢拖才是调进度 */
        if (Math.abs(dx) > 150 && dt < 220) {
          stepTrack(dx < 0 ? 1 : -1);
          hint(dx < 0 ? "下一首" : "上一首", 900);
          return;
        }
        try { audio.currentTime = Math.max(0, Math.min(seekTo, (audio.duration || seekTo) - 0.05)); } catch (err) {}
        UI.tCur.textContent = fmtTime(audio.currentTime);
        if (UI.stageCur) UI.stageCur.textContent = fmtTime(audio.currentTime);
        updateLyric(true);
        onLocalAction();
        return;
      }
      if (UI.vol) hint("音量 " + Math.round(Number(UI.vol.value) || 0) + "%", 1200);
      return;
    }
    if (dt > 280) return;
    const tc = e.changedTouches && e.changedTouches[0];
    const x = tc ? tc.clientX : sx;
    const rect = el.getBoundingClientRect();
    const now = Date.now();
    if (now - lastTap < 300) {
      lastTap = 0;
      clearTimeout(tapTimer);
      const rel = (x - rect.left) / Math.max(1, rect.width);
      if (rel < 0.35) stepTrack(-1);
      else if (rel > 0.65) stepTrack(1);
      else { UI.btnPlay.click(); hint("双击中间：播放 / 暂停", 900); }
      return;
    }
    lastTap = now;
    /* 主界面上轻点封面/歌名：延时打开全屏页（等一下看是不是双击） */
    if (!isStage) {
      clearTimeout(tapTimer);
      tapTimer = setTimeout(() => openStage(), 290);
    }
  }, { passive: true });
}

function blobDataUrl(blob) {
  return new Promise((res) => {
    try {
      const fr = new FileReader();
      fr.onload = () => res(String(fr.result || ""));
      fr.onerror = () => res("");
      fr.readAsDataURL(blob);
    } catch (e) { res(""); }
  });
}

function setCover(t, blob, src, artist) {
  if (!t || !blob) return;
  if (t.coverUrl) { try { URL.revokeObjectURL(t.coverUrl); } catch (e) {} }
  t.cover = blob;
  t.coverSrc = src || "auto";
  if (artist) t.coverArtist = artist;
  t.coverUrl = URL.createObjectURL(blob);
  /* 当前这首才转 base64 交给锁屏通知，避免给整个歌单都转一遍 */
  if (t.id === APP.curId && MCTL) {
    t.coverArt = "";
    blobDataUrl(blob).then((u) => {
      if (u && t.id === APP.curId) {
        t.coverArt = u;
        mediaSync();
      }
    });
  }
  applyCoverUI(t);
}

async function resolveCover(t) {
  if (!t || t.coverUrl || t._coverBusy) return;
  const k = trackKey(t);
  t._coverBusy = true;
  try {
    const rec = await coverGet(k);
    if (rec && rec.blob) {
      setCover(t, rec.blob, rec.src || "auto", rec.artist || "");
      return;
    }
    if (t._coverMiss) return;
    if (await coverMissGet(k)) { t._coverMiss = true; return; }
    const item = await searchCover(t);
    if (!item) { t._coverMiss = true; coverMissPut(k); return; }
    const blob = await fetchCoverBlob(item.artwork);
    await coverPut(k, blob, "auto", item.artist);
    setCover(t, blob, "auto", item.artist);
  } catch (e) {
    /* 被限流时先别判死刑，下次打开还能再试 */
    if (!/HTTP (403|429)/.test(String(e && e.message || e))) {
      t._coverMiss = true;
      coverMissPut(trackKey(t));
    }
  } finally {
    t._coverBusy = false;
  }
}

function pumpCoverQ() {
  while (_coverBusy < 2 && COVER_Q.length) {
    const t = COVER_Q.shift();
    const k = trackKey(t);
    _coverBusy++;
    resolveCover(t).finally(() => {
      _coverBusy--;
      _coverQueued[k] = false;
      pumpCoverQ();
    });
  }
}

function queueCover(t, front) {
  if (!t || !t.id) return;
  if (Date.now() < _coverCool) return;
  const k = trackKey(t);
  if (t.coverUrl || t._coverMiss || t._coverBusy || _coverQueued[k]) return;
  _coverQueued[k] = true;
  if (front) COVER_Q.unshift(t); else COVER_Q.push(t);
  pumpCoverQ();
}

/* 歌单里一次最多自动找 10 首，避免一次打开歌单就发几百个请求 */
function scheduleCovers(list) {
  if (NETQ.slow) return;      /* 弱网时先不抢封面请求 */
  let n = 0;
  for (const t of list || []) {
    if (n >= 10) break;
    if (t.coverUrl || t._coverMiss || t._coverBusy) continue;
    queueCover(t);
    n++;
  }
}

/* v1.17.0 封面懒加载：只给滚进视口的行取封面，长歌单不再一次性发请求 */
let _covIO = null;
function coverLazy(box, list) {
  if (!box || !list || !list.length) return;
  if (!("IntersectionObserver" in window) || NETQ.slow) {
    scheduleCovers(list);
    return;
  }
  const byId = Object.create(null);
  list.forEach((t) => { if (t && t.id && !byId[t.id]) byId[t.id] = t; });
  const targets = [];
  box.querySelectorAll("[data-id]").forEach((el) => {
    const t = byId[el.getAttribute("data-id")];
    if (!t || t.coverUrl || t._coverMiss || t._coverBusy) return;
    targets.push(el);
  });
  if (!targets.length) return;
  try { if (_covIO) _covIO.disconnect(); } catch (e) {}
  const io = new IntersectionObserver((ents) => {
    for (const en of ents) {
      if (!en.isIntersecting) continue;
      const t = byId[en.target.getAttribute("data-id") || ""];
      try { io.unobserve(en.target); } catch (e) {}
      if (t && !t.coverUrl && !t._coverMiss && !t._coverBusy && COVER_Q.length < 12) queueCover(t);
    }
  }, { rootMargin: "200px 0px" });
  _covIO = io;
  targets.forEach((el) => io.observe(el));
}

/* 启动时把本地缓存的封面先装回内存，歌单一打开就能看到 */
async function preloadCovers() {
  if (document.hidden) return;   /* 后台不预取封面：省流量、省电 */
  try {
    const db = await openDB();
    const recs = await new Promise((res) => {
      const tx = db.transaction("covers", "readonly");
      const rq = tx.objectStore("covers").getAll();
      rq.onsuccess = () => res(rq.result || []);
      rq.onerror = () => res([]);
    });
    const map = Object.create(null);
    recs.forEach((r) => { if (r && r.k && r.blob) map[r.k] = r; });
    APP.lib.forEach((t) => {
      const r = map[trackKey(t)];
      if (r && !t.coverUrl) {
        t.cover = r.blob;
        t.coverSrc = r.src || "auto";
        t.coverArtist = r.artist || "";
        t.coverUrl = URL.createObjectURL(r.blob);
      }
    });
    if (APP.curId) applyCoverUI(findTrack(APP.curId));
    renderPlaylist();
  } catch (e) {}
}

/* ===================== 音频加载 ===================== */
function loadTrackAudio(t, silent, startPlay) {
  if (!t || !t.url) return;
  t._retried = false;
  _resumeTries = 0;
  APP.curId = t.id;
  /* 听过历史 + 随机本轮记录 */
  notePlayed(t);
  statPlay(t);
  if (APP.shuffle) { APP.shufflePlayed.add(trackKey(t)); renderShuffleBtn(); }
  try { if (!APP.duck) audio.volume = 0; } catch (e) {}  // 新歌从 0 开始，第一次 playing 时淡入
  APP.fadeArmed = true;
  audio.src = t.url;
  audio.load();
  /* 换源记账：播完时的判重靠「本次播放序号 + 源地址」，不再依赖 audio.ended */
  APP.playN = (APP.playN || 0) + 1;
  APP.endSrc = audio.src;
  /* 换源这一刻会伴随一次 pause（旧源被丢弃），别把这次 pause 当成「被外部暂停」自愈回去 */
  APP._loadTs = Date.now();
  /* 每首歌可以有自己的倍速；这首歌没单独设过就沿用当前倍速 */
  if (Number(t.spd) > 0) APP.speed = normSpeed(Number(t.spd));
  applySpeedToAudio();
  /* 点歌/自动连播：先把声音接上，再做封面、歌词、歌单这些界面工作，
     避免界面渲染把出声拖后几百毫秒，听感上就像「断开了一下」 */
  if (startPlay) { APP.wantPlaying = true; playSafe(); }
  renderSpeed();
  APP.remoteBase = null;
  APP.pendApply = null;
  /* 只在「单机 / 房间里」才切到播放页。首页（APP.mode 为空）边听边逛时，
     自动接下一首也会走到这里，以前会突然把播放页弹出来盖住首页——迷你播放条才是首页该有的样子。 */
  if (!silent && APP.mode) enterMain();
  UI.songName.textContent = t.name;
  /* 切歌过渡：封面和歌名轻微上浮淡入，避免硬切 */
  if (UI.cardPlayer) {
    UI.cardPlayer.classList.remove("trackSwap");
    void UI.cardPlayer.offsetWidth;
    UI.cardPlayer.classList.add("trackSwap");
    setTimeout(() => { if (UI.cardPlayer) UI.cardPlayer.classList.remove("trackSwap"); }, 520);
  }
  applyCoverUI(t);
  queueCover(t, true);
  UI.seek.value = 0;
  seekPaint();
  UI.tCur.textContent = "0:00";
  UI.tDur.textContent = fmtTime(t.dur || 0);
  UI.btnPlay.textContent = startPlay ? "❚❚" : "▶";
  /* 界面渲染挪到下一个任务：切歌瞬间先把解码和出声让出来。
     大曲库时 renderPlaylist 一次要建上百个节点，同步跑会让起播顿一下。 */
  setTimeout(() => {
    if (APP.curId !== t.id) return;   // 期间又切歌了，别再画旧的
    try { noteRecent(t); renderPlaylist(); renderLyrics(); mediaSync(); } catch (e) {}
    try { ensureBuffer(); } catch (e) {}   // 提前把「下一首」拉下来
    if (t.url) autoLyric(t);               // 歌词自动匹配（当前这首开播就查）
  }, 0);
}

/* ---------- 播放进度记忆：下次打开接着上次的位置 ---------- */
function saveProgress() {
  const t = findTrack(APP.curId);
  if (!t || !t.name) return;
  try {
    localStorage.setItem("duet_pos_v1", JSON.stringify({
      key: trackKey(t), name: t.name,
      pos: audio.ended ? 0 : Math.max(0, audio.currentTime || 0),
      ts: Date.now(),
    }));
  } catch (e) {}
}

function readResume() {
  try {
    const rec = JSON.parse(localStorage.getItem("duet_pos_v1") || "null");
    return rec && rec.key ? rec : null;
  } catch (e) { return null; }
}

async function restoreProgress() {
  /* 只在「我的音乐」里找上次那首：一起听歌单每次都是空的 */
  if (!APP.lib.length) return;
  const rec = readResume();
  if (!rec) return;
  /* 引用模式的歌启动时还没有 url，要先把手机里的文件读出来 */
  const t = APP.lib.find((x) => (x.url || x.ref) && trackKey(x) === rec.key);
  if (!t) return;
  const pos = Number(rec.pos) || 0;
  if (pos < 3) return;
  if (!t.url) {
    if (!t.ref || !FREF) return;
    try { if (!(await ensureUrl(t))) return; } catch (e) { return; }
  }
  loadTrackAudio(t, true);
  try { audio.pause(); } catch (e) {}
  APP.pendApply = { pos, playing: false };
  UI.txtListText.textContent = "上次听到「" + t.name + "」" + fmtTime(pos) + "，点播放继续";
  renderResumeCard(t, pos);
}

/* 首页「接着上次听」入口：显示上次的歌和位置，点一下直接续播 */
function renderResumeCard(t, pos) {
  const b = $("#btnResume");
  if (!b) return;
  if (!t) { b.classList.add("hidden"); return; }
  if ($("#resumeName")) $("#resumeName").textContent = "接着听「" + biPretty(t.name) + "」";
  if ($("#resumeInfo")) $("#resumeInfo").textContent = "上次听到 " + fmtTime(pos || 0);
  b.classList.remove("hidden");
}

async function resumeLast() {
  const rec = readResume();
  if (!rec) { renderResumeCard(null); return; }
  const t = APP.lib.find((x) => (x.url || x.ref) && trackKey(x) === rec.key);
  if (!t) { hint("上次那首歌已经不在「我的音乐」里了", 4000); renderResumeCard(null); return; }
  const pos = Number(rec.pos) || 0;
  enterSolo();
  renderResumeCard(null);
  if (!t.url) {
    hint("正在读取「" + t.name + "」…", 2500);
    try { if (!(await ensureUrl(t))) { hint("这个文件打不开了，重新选一次文件再试", 5000); return; } } catch (e) { return; }
  }
  loadTrackAudio(t);
  /* metadata 一就绪就跳到上次的位置并接着播 */
  APP.pendApply = { pos, playing: true };
  APP.wantPlaying = true;
}

setInterval(saveProgress, 5000);
audio.addEventListener("pause", saveProgress);
audio.addEventListener("ended", saveProgress);
window.addEventListener("pagehide", saveProgress);
document.addEventListener("visibilitychange", () => { if (document.hidden) saveProgress(); });

/* 播放失败时把原因显示出来，而不是静默 */
function playSafe() {
  /* 刚换源就 play：这时解码器常常还没吐出数据，播放一开始就断粮，
     听感就是「切歌后先响一下、顿一下、再正常」。等 canplaythrough 或 1.2 秒再放，
     本地 blob 通常几十毫秒就绪，几乎不影响切歌速度。 */
  if (APP._pcWait) return;      /* 已在等这一首，别用第二次调用把它绕过去 */
  if (Date.now() - (APP._loadTs || 0) < 3000 && audio.readyState < 4) {
    APP._pcWait = 1;
    let fired = false;
    const go = () => {
      if (fired) return;
      fired = true;
      APP._pcWait = 0;
      if (APP.wantPlaying === false || !audio.paused) return;
      playSafeNow();
    };
    try { audio.addEventListener("canplaythrough", go, { once: true }); } catch (e) {}
    setTimeout(go, 1200);
    armPlayWatchdog();
    return;
  }
  playSafeNow();
}
function playSafeNow() {
  if (APP.wantPlaying === false) return;
  const p = audio.play();
  armPlayWatchdog();
  if (!p || !p.catch) return;
  p.catch((e) => {
    const name = (e && e.name) || "UnknownError";
    if (name === "AbortError") {
      /* 只是被 pause()/重新加载打断了，不是真的坏。
         只有「本机现在还该播」才重试；对方刚按了暂停就绝不能自己又响起来。 */
      if (APP.wantPlaying !== false && audio.paused && APP.curId && (APP._playRetry || 0) < 2) {
        APP._playRetry = (APP._playRetry || 0) + 1;
        setTimeout(() => {
          if (APP.wantPlaying !== false && audio.paused && APP.curId) playSafe();
        }, 500);
      }
      return;
    }
    if (name === "NotAllowedError") {
      hint("浏览器拦住了自动播放，请再点一下播放键");
    } else if (name === "NotSupportedError") {
      const t = findTrack(APP.curId);
      const ext = (String((t && t.name) || "").match(/\.([a-z0-9]{2,5})$/i) || [])[1];
      hint(t
        ? "「" + t.name + "」解不了（" + (ext ? "." + ext.toLowerCase() : "未知格式") +
          "）：可能是格式不支持，或文件没传完整。建议转成 MP3，或让对方重新发一次"
        : "这首歌的格式浏览器解不了，建议先转成 MP3 再添加", 8000);
    } else {
      hint("播放失败：" + name);
    }
  });
}

/* 点播放却没真的响：真机上偶发的那种「play() 不报错也不出声」（WebView 音频管线休眠、
   音频焦点被别的 App 抢走）。这时 paused 甚至已经变成 false，状态一广播，对方也跟着
   停在原地看着——表现就是「点开始播放，两台都没反应」。

   v1.36.0 修：以前一律 1.2 秒后看进度，没走就重挂源。问题是**切歌那一刻 readyState
   还是 0**（新源刚开始加载/解码），1.2 秒内进度当然是 0 —— 于是把正常缓冲当成卡死，
   重挂一个新 blob 地址 → 缓冲从头开始 → 1.2 秒后又重挂…… 两次机会用完就 hint
   「这台设备放不出声」，永久不出声。转后台时解码更慢，这条路径几乎必中，
   表现就是「后台放着放着不切歌 / 切了没声，回前台才恢复」。
   现在把「还在取数据」和「有数据却不前进」分开：前者继续等（后台最多等约 15 秒），
   只有后者才重挂。 */
var _playWdTimer = 0, _resumeTries = 0;
var _playWdWaited = 0;
function armPlayWatchdog() {
  clearTimeout(_playWdTimer);
  const ct0 = Number(audio.currentTime) || 0;
  _playWdWaited = 0;
  const hidden = document.hidden;
  const step = hidden ? 4000 : 1600;          // 后台解码/读盘都慢，给它更多时间
  /* 起播宽限：真机上冷启动解码器、蓝牙耳机协商采样率、首次从存储读盘，经常要 2 秒以上。
     以前 1.2 秒没走动就重载，等于把「正常起播慢」当成卡死，重载一次就是一次可听见的停顿——
     这也是「偶尔卡一下」的来源之一。 */
  const grace = hidden ? 4000 : 2200;
  const tick = () => {
    if (APP.wantPlaying === false || !audio.src || audio.ended) return;
    /* 元素处于「暂停」状态时，这里一律不动：
       被系统/别的 App 停掉该由「被动暂停自愈」处理（它有 12 秒熔断，接一次就停手）；
       看门狗如果也去喊 play()，等于绕过熔断，又变成「停一下自己又响」。
       以前没有这道闸，暂停超过 1~2 秒就被重载——这是「偶尔卡一下」的来源之一。 */
    if (audio.paused) return;
    if (!audio.paused && (Number(audio.currentTime) || 0) - ct0 > 0.15) return;  // 真在放
    const hasData = audio.readyState >= 3;
    const noSource = audio.networkState === 3;   // NETWORK_NO_SOURCE：源真的没了
    /* NETWORK_LOADING：数据还在路上。这绝不能当成卡死——本地大文件读盘、蓝牙切换后
       重新取数据都会短暂进入这个状态，重载只会把缓冲清零、从头再来一遍。 */
    const loading = audio.networkState === 2;
    if (!noSource) {
      if (loading && _playWdWaited < 25000) {
        _playWdWaited += step;
        _playWdTimer = setTimeout(tick, step);
        return;
      }
      if (!hasData && !loading && _playWdWaited < 20000) {
        _playWdWaited += step;
        _playWdTimer = setTimeout(tick, step);
        return;
      }
    }
    resumeByReload();
  };
  _playWdTimer = setTimeout(tick, grace);
}
function resumeByReload() {
  const t = findTrack(APP.curId);
  if (!t) return false;
  /* 连地址都没有就没法重挂：这种情况不该消耗重试次数，否则真正需要救的时候已经用完了 */
  if (!t.url && !t.blob) return false;
  if (_resumeTries >= 3) {
    hint("这首歌在后台一直没出声：回到 App 或点一下播放键即可恢复", 6000);
    return false;
  }
  _resumeTries++;
  /* 自愈重载本身会让声音断一下，记下来：诊断里看到次数多，说明是设备音频管线的问题 */
  try { AUD_STAT.heal++; DIAG.push("音频", "自愈重载 ×" + AUD_STAT.heal); } catch (e) {}
  const pos = Number(audio.currentTime) || 0;
  /* 旧地址不立刻 revoke：时长探测和锁屏可能还捏着它，马上收走会让那边读到空。
     但一直不收就是泄漏（卡一次多一个），所以 30 秒后再释放。 */
  const _oldUrl = t.url;
  try { if (t.blob) t.url = URL.createObjectURL(t.blob); } catch (e) {}
  if (_oldUrl && _oldUrl !== t.url && _oldUrl.indexOf("blob:") === 0) {
    setTimeout(() => { try { URL.revokeObjectURL(_oldUrl); } catch (e) {} }, 30000);
  }
  if (!t.url) return false;
  APP.fadeArmed = true;
  audio.src = t.url;
  audio.load();
  APP.endSrc = audio.src;
  APP._loadTs = Date.now();
  audio.addEventListener("loadedmetadata", () => {
    try { if (pos > 0.2 && isFinite(audio.duration)) audio.currentTime = Math.min(pos, audio.duration - 0.2); } catch (e) {}
  }, { once: true });
  APP.wantPlaying = true;
  applyVol();
  playSafe();
  /* 救回来以后补一次状态广播，让对方也跟上（上一条可能报的是「暂停」） */
  setTimeout(() => { try { onLocalAction(); } catch (e) {} }, 220);
  return true;
}

/* 有些电脑上 audio 会卡在「显示正在播放，但 readyState 一直是 0、duration 读不到」，
   表现就是进度条完全不动、也没有声音。这里定时自检，命中就重建 blob 地址自愈。 */
/* 卡住自愈：以前只看 readyState===0，某些机型上 duration 一时读不到就误判成卡死，
   于是重载 blob —— 听感上就是「播着播着顿一下」。现在改成看进度有没有真的不动。 */
let _stuckTicks = 0, _stuckPos = -1;
function audioLoadingStuck() {
  if (!audio.src || audio.paused || audio.ended) { _stuckPos = -1; return false; }
  const p = Number(audio.currentTime) || 0;
  /* 正在取数据（NETWORK_LOADING）时进度不动是正常的，不能算卡死 */
  const frozen = Math.abs(p - _stuckPos) < 0.05 && audio.readyState < 3 && audio.networkState !== 2;
  _stuckPos = p;
  return frozen;
}
function reloadStuckAudio() {
  const t = findTrack(APP.curId);
  if (!t || !t.blob) return false;
  if ((t._heals || 0) >= 2) return false;   // 每首歌最多自愈两次，避免死循环
  t._heals = (t._heals || 0) + 1;
  const pos = audio.currentTime || 0;
  try { if (t.url) URL.revokeObjectURL(t.url); } catch (e) {}
  t.url = URL.createObjectURL(new Blob([t.blob]));
  APP.pendApply = pos > 0 ? { pos: pos, playing: true } : null;
  audio.src = t.url;
  audio.load();
  APP.endSrc = audio.src;      // 自愈换了源，播完还要能接下一首
  playSafe();
  hint("音频加载卡住了，已自动重新加载「" + t.name + "」");
  return true;
}
setInterval(() => {
  if (!audioLoadingStuck()) { _stuckTicks = 0; return; }
  if (++_stuckTicks < 4) return;            // 连续 8 秒都卡着才算真的卡住（以前 6 秒，真机容易误判）
  _stuckTicks = 0;
  if (!reloadStuckAudio()) {
    hint("音频一直加载不出来：请检查电脑有没有可用的扬声器/音频输出设备，或刷新页面重试", 6000);
  }
}, 2000);

/* 另一种卡法：数据够（readyState>=3）、界面也显示在播，但 currentTime 就是不走 ——
   解码器卡死、音频输出被别的 App 抢走、或 WebView 把 blob 悄悄废弃了。
   上面那个只看 readyState<3 的检测抓不到这种。连续 9 秒一秒都没前进才介入，
   先重试一次 play()（多数情况是 play 的 Promise 被静默吞了），还不动再重建地址。 */
let _stallAt = 0, _stallPos = -1, _stallN = 0;
function watchPlayStall(el, now) {
  const a = el || audio;
  if (!a || !a.src || a.paused || a.ended || a.seeking) { _stallAt = 0; _stallPos = -1; _stallN = 0; return; }
  if (a.readyState < 3) { _stallAt = 0; return; }          // 还在正常缓冲，不算停滞
  if (!now) now = Date.now();
  const p = Number(a.currentTime) || 0;
  if (_stallPos < 0 || Math.abs(p - _stallPos) > 0.05) { _stallAt = now; _stallPos = p; return; }
  if (now - _stallAt < 12000) return;       // 真机上解码器偶尔会停几秒，9 秒太敏感
  _stallAt = now;
  _stallN++;
  try { DIAG.push("播放", "进度停滞 12 秒（第 " + _stallN + " 次），开始自愈"); } catch (e) {}
  if (_stallN === 1) {
    /* 先别动源：多数情况是 play() 的 Promise 被 WebView 静默吞了，重发一次就好 */
    try { const pr = a.play(); if (pr && pr.catch) pr.catch(() => {}); } catch (e) {}
    return;
  }
  if (!reloadStuckAudio()) _stallN = 0;
}
setInterval(() => { try { watchPlayStall(); } catch (e) {} }, 3000);

audio.onerror = () => {
  if (!APP.curId) return; // 主动停歌时 clear src 也会触发，这里忽略
  const t = findTrack(APP.curId);
  // 本地有文件但播不了时，重建一次 Blob 地址再试（地址被作废/异常的情况能自愈）
  if (t && t.blob && !t._retried) {
    t._retried = true;
    try {
      if (t.url) URL.revokeObjectURL(t.url);
      const mime = t.type || guessMime(t.name);
      t.url = URL.createObjectURL(new Blob([t.blob], { type: mime }));
      audio.src = t.url;
      audio.load();
      playSafe();
      UI.txtListText.textContent = "已自动重新加载「" + t.name + "」…";
      return;
    } catch (e) {}
  }
  const e = audio.error;
  const code = e ? e.code : 0;
  hint("「" + (t ? t.name : "这首歌") + "」打不开（错误码 " +
    (code || "?") + "）：格式可能不被支持，或文件不完整", 6000);
  /* 解码失败/格式不支持：单机模式自动跳下一首，别卡在原地；连续坏 3 首就停 */
  if ((code === 3 || code === 4) && APP.mode === "solo") {
    if ((APP.badStreak = (APP.badStreak || 0) + 1) <= 3) {
      setTimeout(() => {
        if (APP.curId !== (t && t.id)) return;   /* 用户已经自己切走了 */
        if (!skipBrokenTrack()) APP.badStreak = 0;
      }, 400);
    } else {
      APP.badStreak = 0;
      hint("连续几首都播不了，先停在这里；检查一下文件是否完整", 7000);
    }
  }
};

/* 播不了就按当前模式换下一首（顺序/随机/循环都算上），换不了就说明原因 */
function skipBrokenTrack() {
  const nx = peekNext();
  if (!nx || nx.id === APP.curId) return false;
  if (!nx.url) {
    playWhenReady(nx, "下一首「" + nx.name + "」正在准备，好了会自动接上");
    return false;
  }
  hint("这首播不了，已跳到「" + nx.name + "」", 5000);
  selectTrack(nx.id, true, true);
  return true;
}

/* 正常出声就把「连续失败」计数清零 */
audio.addEventListener("playing", () => { APP.badStreak = 0; });

audio.onloadedmetadata = () => {
  UI.tDur.textContent = fmtTime(audio.duration);
  const t = findTrack(APP.curId);
  if (t && !t.dur) t.dur = audio.duration || 0;
  if (APP.pendApply) {
    const p = APP.pendApply;
    APP.pendApply = null;
    try { audio.currentTime = Math.min(p.pos, audio.duration || p.pos); } catch (e) {}
    if (p.playing) playSafe();
    else audio.pause();
  }
};

/* 选择/切换歌曲（用户主动） */
/* keepQueue：自动接下一首 / 上一首下一首按钮时用。
   以前每次 selectTrack 都拿「当前界面上的列表」重算播放队列，
   于是听着听着切到收藏/最近/未听，队列就被换成那个列表（可能只有一首，或者把
   刚播完的歌挤出去），歌一播完就找不到下一首，直接停在那里 —— 单机不自动切歌的根源。 */
async function selectTrack(id, startPlay, keepQueue) {
  // 本机用户主动选歌：记下意图，2 秒内压过对方补发的旧状态
  APP.localIntentTs = Date.now();
  APP._playRetry = 0;
  _resumeTries = 0;
  /* 手动换歌：取消「播完这首就停」的等待 */
  if (APP.sleepPending) { APP.sleepPending = false; renderSleepChip(); }
  /* 已经切到别的歌了：取消「等下一首准备好」的排队，避免过一会儿又自己跳回来 */
  cancelPendingNext();
  const t = findTrack(id);
  if (!t) return;
  /* 换了歌：之前为别的歌排队/重试的预取全部作废，优先保证这一首 */
  if (id !== APP.curId) APP.prepEpoch = (APP.prepEpoch || 0) + 1;
  if (trackUnsupported(t)) {
    hint(unsupportedHint(t), 8000);
    return;
  }
  /* 引用模式的歌：第一次播放现场从手机里读出来，会多等 1-2 秒 */
  if (!t.url && t.ref) {
    hint("正在读取「" + t.name + "」…", 2500);
    await ensureUrl(t);
  }
  if (!t.url) {
    if (adoptLocal(t)) {
      if (!t.url) await ensureUrl(t);
      if (!t.url) { hint("这首歌没能从手机里读出来，重新选一次文件再试", 5000); return; }
      /* 自己列表里就有同一个文件：直接播，不用等对方传 */
      if (startPlay) APP.wantPlaying = true;
      loadTrackAudio(t, false, startPlay);
      ensureBuffer();
      setTimeout(onLocalAction, 40);
      return;
    }
    if (t.missing) {
      hint("「" + t.name + "」的音频副本已经释放，重新选一次这个文件就能听", 6000);
      pickRefs();
      return;
    }
    if (t.state === "recv" || t.state === "waiting") {
      APP.pendPlayId = id;   // 加载好之后自动开始播
      requestTrackFile(t.id, t.owner || "");
      hint("「" + t.name + "」还在加载，进度到 100% 会自己开始播放");
    } else {
      hint("这首歌还没传到你设备上，先别急（可以让对方用微信把歌发给你，再用「添加歌曲」加进来）");
    }
    return;
  }
  /* 单机：用户点歌那一刻看到的列表就是连播队列；自动接歌保持原队列不动 */
  if (APP.mode === "solo" && !keepQueue) { APP.playQ = playQueueList().map((x) => x.id); APP.playQOn = true; }
  if (startPlay) APP.wantPlaying = true;
  loadTrackAudio(t, false, startPlay);
  ensureBuffer();
  setTimeout(onLocalAction, 40);
}

/* ---------- 随机播放：两端用同一个种子洗牌，保证选中同一首 ---------- */
function trackKey(t) {
  return (t.name || "") + "|" + (t.size || 0);
}
/* 本地「我的列表」里已经有同一个文件时直接借用，不用再等对方传一遍 */
function adoptLocal(t) {
  if (!t || t.url) return !!t;
  /* 本机列表里同名同大小的歌：有音频就直接用，只有引用位置就接过来按需读 */
  const mine = APP.lib.find((x) => (x.url || x.ref) && trackKey(x) === trackKey(t));
  if (!mine) return false;
  if (mine.url) { t.blob = mine.blob; t.url = mine.url; }
  else { t.ref = mine.ref; t.missing = false; }
  t.size = mine.size || t.size;
  t.dur = t.dur || mine.dur || 0;
  t.type = t.type || mine.type;
  t.state = "local";
  t.pct = 0;
  t.sending = false;
  if (!t.owner) t.owner = APP.me;
  return true;
}

function shuffleOrder(list) {
  const src = list || APP.tracks;
  const keys = src.map(trackKey);
  let s = (APP.shuffleSeed || 1) >>> 0;
  const rnd = () => {
    s = (s + 0x6D2B79F5) >>> 0;
    let x = s;
    x = Math.imul(x ^ (x >>> 15), x | 1);
    x ^= x + Math.imul(x ^ (x >>> 7), x | 61);
    return ((x ^ (x >>> 14)) >>> 0) / 4294967296;
  };
  for (let i = keys.length - 1; i > 0; i--) {
    const j = Math.floor(rnd() * (i + 1));
    const tmp = keys[i];
    keys[i] = keys[j];
    keys[j] = tmp;
  }
  return keys;
}

function shuffleNeighbor(dir, list) {
  const src = list || APP.tracks;
  const perm = shuffleOrder(src);
  if (!perm.length) return null;
  const cur = src.find((t) => t.id === APP.curId);
  let i = cur ? perm.indexOf(trackKey(cur)) : -1;
  if (i < 0) i = dir > 0 ? -1 : 0;
  /* 随机本轮不重复：向后只挑还没听过的那首；整轮听完就自动重开一轮 */
  if (dir > 0 && APP.shufflePlayed && APP.shufflePlayed.size) {
    for (let n = 1; n <= perm.length; n++) {
      const key = perm[(i + n) % perm.length];
      if (APP.shufflePlayed.has(key)) continue;
      const t = src.find((x) => trackKey(x) === key);
      if (t) return t;
    }
    APP.shufflePlayed.clear();
    if (cur) APP.shufflePlayed.add(trackKey(cur));
    hint("随机这一轮听完了，重新开始一轮", 2600);
    for (let n = 1; n <= perm.length; n++) {
      const key = perm[(i + n) % perm.length];
      if (cur && key === trackKey(cur)) continue;
      const t = src.find((x) => trackKey(x) === key);
      if (t) return t;
    }
    return null;
  }
  for (let n = 0; n < perm.length; n++) {
    i = (i + dir + perm.length) % perm.length;
    const key = perm[i];
    const t = src.find((x) => trackKey(x) === key);
    if (t) return t;
  }
  return null;
}

/* ===== 实际会播的顺序：预取与传歌的唯一依据（1.47.0） =====
   以前传歌排的是「歌单第 1、2、3 首」，随机播放时用户第一首听的可能是第 87 首，
   它排在几十首后面 —— 随机开了也没用，照样等。缓冲同理，只备「当前+下一首」，
   而下一首在随机列表里可能是任意位置，等于没提前。
   这里把「接下来到底放什么」算成一条确定的序列，顺序 / 随机 / 单曲循环 / 列表循环全算上，
   而且和真切歌（shuffleNeighbor 跳过本轮听过的）保持完全一致，不另立一套规则。
   limit>0 只算前 limit 首（预取用）；limit=0 算全部（传歌排位用）。 */
function playPlan(limit) {
  const list = activeTracks();
  const out = [];
  if (!list.length) return out;
  if (APP.repeat === 2) return out;          // 单曲循环：下一首还是这一首，没别的要备
  const want = Number(limit) > 0 ? Number(limit) : 0;
  const seen = new Set(APP.curId ? [APP.curId] : []);
  const push = (t) => {
    if (!t || !t.id || seen.has(t.id)) return false;
    seen.add(t.id);
    out.push(t);
    return want > 0 && out.length >= want;
  };
  if (APP.shuffle) {
    const perm = shuffleOrder(list);
    const cur = list.find((t) => t.id === APP.curId);
    const start = cur ? perm.indexOf(trackKey(cur)) : -1;
    const byKey = new Map();
    list.forEach((t) => { const k = trackKey(t); if (!byKey.has(k)) byKey.set(k, t); });
    const played = APP.shufflePlayed || new Set();
    /* 第一圈跳过本轮听过的 —— 和 shuffleNeighbor 真切的顺序一致 */
    for (let n = 1; n <= perm.length; n++) {
      const k = perm[(start + n) % perm.length];
      if (played.has(k)) continue;
      if (push(byKey.get(k))) return out;
    }
    /* 一圈听完 shuffleNeighbor 会重开一轮，这里照样再排一遍（只算，不动状态） */
    for (let n = 1; n <= perm.length; n++) {
      if (push(byKey.get(perm[(start + n) % perm.length]))) return out;
    }
    return out;
  }
  const i = list.findIndex((t) => t.id === APP.curId);
  const from = i >= 0 ? i + 1 : 0;
  for (let k = from; k < list.length; k++) if (push(list[k])) return out;
  if (APP.repeat === 1) {                    // 列表循环：后面没了就从头接
    for (let k = 0; k < from && k < list.length; k++) if (push(list[k])) return out;
  }
  return out;
}

function shuffleRoundText() {
  const total = activeTracks().length;
  const n = Math.min(APP.shufflePlayed ? APP.shufflePlayed.size : 0, total);
  return "随机播放 · 本轮 " + n + "/" + total;
}
/* 随机开启/种子变化时重置本轮，当前这首算已经听过 */
function resetShuffleRound() {
  APP.shufflePlayed = new Set();
  const cur = findTrack(APP.curId);
  if (APP.shuffle && cur) APP.shufflePlayed.add(trackKey(cur));
}

function renderShuffleBtn() {
  const b = $("#btnShuffle");
  if (b) {
    b.classList.toggle("on", APP.shuffle);
    /* 固定写「随机」，用高亮表示开关，避免和「循环：顺序」看起来像两个重复按钮 */
    b.textContent = "随机";
    b.title = APP.shuffle ? shuffleRoundText() : "随机播放开关：点一下开启（和对方同步）";
  }
  renderPlayModeBtn();
  renderModeHint();
}

function renderRepeatBtn() {
  const b = $("#btnRepeat");
  if (!b) return;
  b.textContent = APP.repeat === 2 ? "单曲" : APP.repeat === 1 ? "列表" : "顺序";
  b.classList.toggle("on", APP.repeat > 0);
  b.title = APP.repeat === 0 ? "顺序播放：播完最后一首停止"
    : APP.repeat === 1 ? "列表循环：最后一首播完回到第一首"
    : "单曲循环：一直重复当前这首";
  renderPlayModeBtn();
  renderModeHint();
}

/* 一个按钮走完四种模式：顺序 → 列表 → 单曲 → 随机。底层仍用 shuffle / repeat 两个状态，同步逻辑不变 */
const PLAY_MODE_ORDER = ["seq", "list", "one", "shuffle"];
function currentPlayMode() {
  if (APP.shuffle) return "shuffle";
  return APP.repeat === 2 ? "one" : APP.repeat === 1 ? "list" : "seq";
}
function renderPlayModeBtn() {
  const b = $("#btnPlayMode");
  if (!b) return;
  const m = currentPlayMode();
  b.textContent = m === "shuffle" ? "随机" : m === "one" ? "单曲" : m === "list" ? "列表" : "顺序";
  b.classList.toggle("on", m !== "seq");
  b.title = m === "shuffle" ? (shuffleRoundText() || "随机播放")
    : m === "one" ? "单曲循环：一直重复当前这首"
    : m === "list" ? "列表循环：最后一首播完回到第一首"
    : "顺序播放：播完最后一首停止";
}
function setPlayMode(m) {
  const sh = m === "shuffle";
  APP.shuffle = sh;
  APP.shuffleSeed = sh ? (Math.floor(Math.random() * 2147483000) + 1) : 0;
  APP.repeat = m === "one" ? 2 : m === "seq" ? 0 : 1;   // 随机按列表循环走，播到底继续
  resetShuffleRound();
  APP.shuffleVer++;
  renderShuffleBtn();
  renderRepeatBtn();
  renderPlayModeBtn();
  saveMode();
  try { renderQueue(); } catch (e) {}   // 歌单页当场换成随机后的顺序，不用退出重进
  publishMode();
  toast(modeText());
}
function cyclePlayMode() {
  const i = PLAY_MODE_ORDER.indexOf(currentPlayMode());
  setPlayMode(PLAY_MODE_ORDER[(i + 1) % PLAY_MODE_ORDER.length]);
}

function modeText() {
  if (APP.shuffle) return "已切到随机播放（两边同步）";
  if (APP.repeat === 2) return "已切到单曲循环（两边同步）";
  if (APP.repeat === 1) return "已切到列表循环（两边同步）";
  return "已切到顺序播放（两边同步）";
}

function renderModeHint() {
  const h = $("#modeHint");
  if (!h) return;
  h.textContent = APP.shuffle ? shuffleRoundText()
    : APP.repeat === 2 ? "单曲循环"
    : APP.repeat === 1 ? "列表循环"
    : "顺序播放";
}

function saveMode() {
  try {
    localStorage.setItem("duet_mode_v1", JSON.stringify({
      shuffle: APP.shuffle, seed: APP.shuffleSeed, repeat: APP.repeat,
    }));
  } catch (e) {}
}

function loadMode() {
  try {
    const m = JSON.parse(localStorage.getItem("duet_mode_v1") || "null");
    if (!m) return;
    APP.shuffle = !!m.shuffle;
    APP.shuffleSeed = Number(m.seed) || 0;
    APP.repeat = clamp(Number(m.repeat) || 0, 0, 2);
  } catch (e) {}
}

function publishMode() {
  publish({ k: "mode", from: APP.me, ver: APP.shuffleVer, on: APP.shuffle, seed: APP.shuffleSeed, repeat: APP.repeat });
}

function toggleShuffle() {
  APP.shuffle = !APP.shuffle;
  APP.shuffleSeed = APP.shuffle ? (Math.floor(Math.random() * 2147483000) + 1) : 0;
  resetShuffleRound();
  APP.shuffleVer++;
  renderShuffleBtn();
  saveMode();
  try { renderQueue(); } catch (e) {}
  /* 切到随机 = 传歌顺序整个换一套：排队的任务和正在传的那首都按新顺序重排 */
  try { onPlayOrderChanged(); } catch (e) {}
  publishMode();
  toast(modeText());
}

function toggleRepeat() {
  APP.repeat = (APP.repeat + 1) % 3;
  APP.shuffleVer++;
  renderRepeatBtn();
  saveMode();
  try { onPlayOrderChanged(); } catch (e) {}
  publishMode();
  toast(modeText());
}

function stepTrack(dir) {
  const list = activeTracks();
  if (!list.length) return;
  haptic("switch");

  let t;
  if (APP.shuffle) {
    t = shuffleNeighbor(dir, list);
    if (!t) { hint("随机列表里没有能播的歌"); return; }
  } else {
    let i = list.findIndex((x) => x.id === APP.curId);
    if (i < 0) i = 0;
    let j = i + dir;
    if (j < 0) j = 0;
    if (j >= list.length) j = list.length - 1;
    t = list[j];
  }
  if (!t) return;
  /* 手动跳歌：抢占传输/读取顺序，旧预取任务作废 */
  APP.prepEpoch = (APP.prepEpoch || 0) + 1;
  /* 还没地址（引用歌没读出来 / 对方的歌没传完）：当场开始准备，好了自动播，
     不再只弹一句「还没加载好」然后什么都不做 */
  if (!t.url) {
    playWhenReady(t, APP.mode === "solo"
      ? "正在准备「" + t.name + "」，好了会自动播放"
      : "「" + t.name + "」还没传完，好了会自动播放");
    return;
  }
  selectTrack(t.id, true, true);   /* 上/下一首：沿用当前队列，别按界面重排 */
}

/* ===================== 一首播完：接下一首（1.42.0 重写） =====================
   以前只有两条路能接上：`ended` 事件、1 秒定时器。熄屏/切后台时，
   WebView 的定时器会被系统节流（隐藏久了甚至一分钟才跑一次），而 `ended`
   在部分机型上会被媒体管线吞掉。两条都慢半拍，用户看到的就是
   「歌放完了停住，回前台才动」。

   现在四路触发，哪一路先到都能接上：
     1) ended 事件
     2) timeupdate 到末尾 0.15 秒（播放中每 250ms 必到，最可靠）
     3) 页面定时器（前台正常跑）
     4) 原生前台服务每秒回调一次 window.__duetBgTick()（evaluateJavascript，
        绕开 WebView 的后台定时器节流；安卓 WebView 里这是标准做法）

   判重从「15 秒时间窗 + 源地址」改成「本次播放序号 playN」：换了歌序号就变，
   钥匙自动失效；没换成也不会被永久锁死。
   另外三种「接不上」的死法一并兜住：
     · 后台被挂起时 audio.duration 读不到 → 退回歌单里记的时长；
     · 当前歌不在队列里 → 从队列里找，绝不退回第一首把同一首重播一遍；
     · 下一首恰好还是同一首 → 当作队列结束，不原地打转。 */
function endKeyNow() {
  return (APP.playN || 0) + "|" + (audio.src || "");
}
/* 播完之后到底接没接上，用户看不见、日志里也没有。
   这里记最近一次「播完 → 下一首出声」的明细，诊断面板直接显示。 */
const BGSTAT = {
  n: 0, ok: 0, fail: 0, lastMs: 0, lastFrom: "", lastTo: "",
  lastEnd: 0, lastWhy: "", lastVia: "", native: 0, tick: 0,
};
window.BGSTAT = BGSTAT;
function bgNote(why) {
  BGSTAT.lastWhy = String(why || "");
}

/* 这首歌「实际有多长」：后台被系统挂起时 duration 会是 NaN/Infinity，
   这时退回歌单里记的时长，否则永远判不出「已经播完」 */
function trackDurNow() {
  const d = Number(audio.duration);
  if (isFinite(d) && d >= 1.5) return d;
  const t = findTrack(APP.curId);
  const td = Number(t && t.dur);
  return (isFinite(td) && td >= 1.5) ? td : 0;
}

/* 队列里当前歌的下一首。找不到当前歌时也按队列顺序给一个，
   绝不回退到 list[0] —— 那正是「播完又从头播同一首」的来源。 */
function nextInQueue(list) {
  if (!list || !list.length) return null;
  const cur = findTrack(APP.curId);
  let i = list.findIndex((t) => t.id === APP.curId);
  if (i < 0 && cur) i = list.findIndex((t) => trackKey(t) === trackKey(cur));
  if (i < 0) {
    for (let k = 0; k < list.length; k++) {
      if (!cur || list[k].id !== cur.id) return list[k];
    }
    return null;
  }
  const j = i + 1;
  if (j >= list.length) return APP.repeat === 1 ? (list[0] || null) : null;
  const nx = list[j];
  if (nx && cur && nx.id === cur.id && list.length > 1) return null;
  return nx || null;
}

/* 自动接歌后 1~4 秒内逐次确认真的出声了。
   后台里 play() 偶尔「不报错也不出声」，这里只补 play、不重挂源，
   免得缓冲被清零、又从头再来一遍。 */
function kickAfterSwitch() {
  const id = APP.curId;
  [1000, 2400, 4200].forEach((ms, k) => {
    setTimeout(() => {
      if (APP.curId !== id || APP.wantPlaying === false) return;
      if (!audio.paused && (Number(audio.currentTime) || 0) > 0.05) return;
      if (audio.ended) return;
      if (audio.readyState < 2) {
        if (k === 0) { bgNote("新歌还在缓冲"); return; }
        try { resumeByReload(); } catch (e) {}
        return;
      }
      try { playSafeNow(); } catch (e) {}
    }, ms);
  });
}

/* 下一首的文件先读进内存（只读文件、不解码，不抢当前这首的解码器）。
   歌尾那一刻就只剩换 src，后台不会因为「读盘还没回来」而卡住。 */
let _prewarmN = -1;
function prewarmNext() {
  if (APP.mode !== "solo") return;
  if (_prewarmN === APP.playN) return;
  _prewarmN = APP.playN;
  const nx = peekNext();
  if (!nx || nx.id === APP.curId || nx.url) return;
  if (Number(nx.size) > 12 * 1024 * 1024) return;   /* 大文件歌尾现场读，别在播放中抢 I/O */
  if (!nx.ref || PREP[nx.id]) return;     /* 房间里的歌等对方传，别在这里抢通道 */
  try { prepareTrack(nx).catch(() => {}); } catch (e) {}
}

/* 自动接歌的唯一入口（幂等：同一首歌的同一轮播放只处理一次） */
function advanceFromEnd(via, force) {
  const src = audio.src || "";
  if (!src) return false;
  /* 旧源迟到的 ended：当前元素已经换成新歌了，别再跳一首 */
  if (APP.endSrc && src !== APP.endSrc) return false;
  const n = APP.playN || 0;
  if (!force && APP._endDoneN === n && Date.now() - (APP._endTryTs || 0) < 8000) return false;
  APP._endDoneN = n;
  APP._endTryTs = Date.now();

  BGSTAT.n++;
  BGSTAT.lastFrom = APP.curId || "";
  BGSTAT.lastTo = "";
  BGSTAT.lastEnd = Date.now();
  BGSTAT.lastWhy = "";
  BGSTAT.lastVia = String(via || "");
  if (BGSTAT.n <= 10) { try { DIAG.push("播放", "播完接歌（" + via + "）"); } catch (e) {} }

  /* 睡眠定时选了「播完当前这首」：到点后不再自动接下一首 */
  if (APP.sleepPending) {
    APP.sleepPending = false;
    APP.wantPlaying = false;
    APP.remoteBase = null;
    UI.btnPlay.textContent = "▶";
    applyVol();
    renderSleepChip();
    setTimeout(onLocalAction, 60);
    hint("睡眠定时到了，已自动暂停", 4000);
    return true;
  }
  /* 对方刚改过状态时先别抢着推进（只在房间里），但也绝不能直接停在末尾 */
  const wait = APP.room ? 1500 - (Date.now() - APP.lastStateApplyTs) : 0;
  if (!force && wait > 0 && (APP._endTries || 0) < 6) {
    APP._endTries = (APP._endTries || 0) + 1;
    if (APP._endTimer) clearTimeout(APP._endTimer);
    APP._endDoneN = -1;               /* 这是重试，允许再进一次 */
    APP._endTimer = setTimeout(() => {
      APP._endTimer = null;
      advanceFromEnd("retry", true);
    }, wait + 40);
    return true;
  }
  APP._endTries = 0;

  if (APP.repeat === 2) {
    /* 单曲循环：原地重播（各自重播，再把状态广播过去对齐） */
    try { audio.currentTime = 0; } catch (e) {}
    APP.remoteBase = { pos: 0, ts: Date.now(), playing: true };
    APP._endDoneN = -1;               /* 单曲循环不动 playN，钥匙手动放开 */
    APP.wantPlaying = true;
    playSafe();
    onLocalAction();
    return true;
  }

  const list = activeTracks();
  const next = APP.shuffle ? (shuffleNeighbor(1, list) || nextInQueue(list)) : nextInQueue(list);
  if (next) {
    /* 下一首还没准备好时不能停播，更不能把「暂停」广播给对方 */
    playWhenReady(next, "下一首「" + next.name + "」正在准备，好了会自动接着播");
    kickAfterSwitch();
    ensureBuffer();
    return true;
  }
  /* 队列到底：干净地停下（通知栏也变成暂停态，不留一个假的「正在播放」） */
  APP.wantPlaying = false;
  UI.btnPlay.textContent = "▶";
  APP.remoteBase = null;
  bgNote("队列已播完");
  onLocalAction();
  ensureBuffer();
  return true;
}
audio.onended = () => advanceFromEnd("ended");

/* 末尾 0.15 秒就接下一首：timeupdate 是媒体管线推的，
   不受后台定时器节流影响，是 `ended` 被吞掉时最可靠的兜底。 */
audio.addEventListener("timeupdate", () => {
  const d = trackDurNow();
  if (!d) return;
  const ct = Number(audio.currentTime) || 0;
  if (ct >= d - 0.15) advanceFromEnd("timeupdate");
});

/* 重新从头开始播（用户再点播放 / 单曲循环 / 自愈重载）时放开判重钥匙 */
audio.addEventListener("playing", () => {
  if ((Number(audio.currentTime) || 0) < 1.2) APP._endDoneN = -1;
  /* 上一首播完之后，这一首真的出声了：记下「播完 → 出声」用了多久 */
  if (BGSTAT.lastEnd) {
    const ms = Date.now() - BGSTAT.lastEnd;
    if (ms >= 0 && ms < 180000) {
      BGSTAT.ok++;
      BGSTAT.lastMs = ms;
      BGSTAT.lastTo = APP.curId || "";
    }
    BGSTAT.lastEnd = 0;
  }
});

/* 统一的「该接了吗」检查：页面定时器和原生每秒回调都走这里。
   注意：这里不能因为 APP.wantPlaying 是 false 就不检查末尾 ——
   后台上只要 audio.ended 成立，就说明这一首真的播完了，必须接下一首。 */
function bgTick(via) {
  BGSTAT.tick++;
  if (via === "native") BGSTAT.native++;
  if (!audio.src) return;
  const d = trackDurNow();
  if (!d) return;
  const ct = Number(audio.currentTime) || 0;
  if (audio.ended || ct >= d - 0.3) { advanceFromEnd((audio.ended ? "ended/" : "tail/") + via); return; }
  /* 本来在放却停住了：pause 事件的自愈已经处理过（12 秒熔断），
     这里只兜「连 pause 事件都没派发」的情况，走同一把熔断钥匙。 */
  if (APP.wantPlaying === true && audio.paused && ct > 0.3 && !AFS.inCall) {
    const now = Date.now();
    const guarded = AFS.lastResumeAt && now - AFS.lastResumeAt < 12000;
    if (!guarded && now - (APP._loadTs || 0) > 2000) {
      AFS.lastResumeAt = now;
      AUD_STAT.afResume = (AUD_STAT.afResume || 0) + 1;
      if (AUD_STAT.afResume <= 5) { try { DIAG.push("音频", "后台兜底：暂停事件没来，自己接着播"); } catch (e) {} }
      try { playSafe(); } catch (e) {}
    }
  }
  /* 提前把下一首的文件读成内存地址，歌尾就不必再等读盘。
     只在最后 30 秒做（1.41.0 的教训：播放中大规模读盘会和播放抢 I/O，
     所以既不整首预读、也不在歌开头就读），超过 12MB 的大文件也放弃，交给歌尾现场读。 */
  if (!audio.paused && ct > 8 && ct >= d - 30) prewarmNext();
}
window.__duetBgTick = function () { try { bgTick("native"); } catch (e) {} };

setIntervalNative(() => bgTick("timer"), 1000);

/* ===================== 倍速播放（两端同步） ===================== */
const SPEED_KEY = "duet_speed_v1";
APP.speed = 1;
APP.tempSpeed = null;       // 长按 2× 试听时的临时倍速（不持久、不广播）
APP.speedBeforeHold = 1;
try {
  const sv = Number(JSON.parse(localStorage.getItem(SPEED_KEY) || "1"));
  if (isFinite(sv) && sv >= 0.25 && sv <= 3) APP.speed = sv;
} catch (e) {}

function normSpeed(v) {
  const n = Number(v);
  if (!isFinite(n)) return 1;
  /* 自定义倍速范围：0.25×–3×，按 0.05 取整 */
  return Math.min(3, Math.max(0.25, Math.round(n * 20) / 20));
}
function speedText(v) {
  const n = normSpeed(v);
  return (n === Math.round(n) ? n.toFixed(1) : String(n)) + "×";
}
function effectiveSpeed() {
  return normSpeed(APP.tempSpeed != null ? APP.tempSpeed : APP.speed);
}
function applySpeedToAudio() {
  try {
    /* 用户倍速 × 漂移修正。这里不经过 normSpeed：它按 0.05 取整，
       3% 的微调会被放大成 5%，那就听得出来了。 */
    const base = effectiveSpeed();
    const target = Math.min(3.5, Math.max(0.2, base * (APP.drift || 1)));
    if (audio.defaultPlaybackRate !== target) audio.defaultPlaybackRate = target;
    if (audio.playbackRate !== target) audio.playbackRate = target;
    /* 变速不变调：3% 的微调本来听不出，变调反而会露出来 */
    try {
      if ("preservesPitch" in audio) audio.preservesPitch = true;
      else if ("webkitPreservesPitch" in audio) audio.webkitPreservesPitch = true;
    } catch (e2) {}
  } catch (e) {}
}
/* 倍速显示：被 tick 每 250ms 调一次，每次 4 次 querySelector + 若干次写值。
   倍速不变时这些写入全是白做，加个结果缓存直接返回。 */
let _spdKey = "";
function renderSpeed() {
  const txt = speedText(effectiveSpeed()) + (APP.tempSpeed != null ? " 试听" : "");
  const _k = txt + "|" + APP.speed;
  if (_spdKey === _k) return;
  _spdKey = _k;
  if (UI.btnSpeed) UI.btnSpeed.textContent = txt;
  [UI.speedChips, UI.stageSpeedRow].forEach((box) => {
    if (!box) return;
    box.querySelectorAll("[data-speed]").forEach((b) => {
      b.classList.toggle("on", Math.abs(Number(b.getAttribute("data-speed")) - APP.speed) < 0.001);
    });
  });
  /* 自定义倍速滑块：拖动过程中不要被重绘打断 */
  [["#spdRange", "#spdVal"], ["#stageSpdRange", "#stageSpdVal"]].forEach(([ri, li]) => {
    const r = $(ri), l = $(li);
    if (r && document.activeElement !== r) r.value = String(APP.speed);
    if (l) l.textContent = speedText(APP.speed);
  });
}
function setSpeed(v, silent) {
  APP.speed = normSpeed(v);
  APP.tempSpeed = null;
  try { localStorage.setItem(SPEED_KEY, JSON.stringify(APP.speed)); } catch (e) {}
  /* 同时记在这首歌名下：下次再放到这首还是这个速度 */
  const cur = findTrack(APP.curId);
  if (cur) { cur.spd = APP.speed; saveTrack(cur); }
  applySpeedToAudio();
  renderSpeed();
  if (!silent) publish({ k: "speed", from: APP.me, v: APP.speed, ts: Date.now() });
}
/* 长按试听：临时切到 2×，松手恢复原来的倍速 */
function holdSpeed2x(on) {
  if (on) {
    if (APP.tempSpeed != null) return;
    APP.speedBeforeHold = APP.speed;
    APP.tempSpeed = 2;
  } else {
    if (APP.tempSpeed == null) return;
    APP.tempSpeed = null;
    APP.speed = APP.speedBeforeHold != null ? APP.speedBeforeHold : APP.speed;
  }
  applySpeedToAudio();
  renderSpeed();
}

/* ===================== 卡顿取证（1.41.0 改为「回看卡前状态」） =====================
   1.40.0 的归因有个方法论错误：它在 timeupdate 迟到**之后**才采样，这时媒体元素
   早就因为卡住而重新进入 LOADING（networkState=2），于是无论真因是什么，
   都会被写成「数据还没读到」。用户看到的「音频数据没跟上」很可能就是这么来的。

   现在改成滚动记录每一拍的正常状态（pre），卡顿时回看**最后一次正常 timeupdate**
   时的缓冲余量：
     · 卡前还有 3 秒以上缓冲 → 数据是够的，卡在解码/音频输出线程（系统级，网页层改不了）
     · 卡前缓冲已经见底 → 真的是数据断粮
   两者是完全不同的责任方，只有分清了才知道该修什么。 */
const JANK = {
  list: [], n: 0, total: 0, max: 0, lastAt: 0,
  tuLast: 0, ltMax: 0, ltN: 0, pre: null,
};
window.JANK = JANK;
const JANK_GAP = 620;        // 间隔超过这个值才算一次可感知停顿
function jankBuf() {
  try {
    const b = audio.buffered;
    if (b && b.length) return Math.round((b.end(b.length - 1) - (audio.currentTime || 0)) * 10) / 10;
  } catch (e) {}
  return -1;
}
/* 每一拍都记一份轻量状态：卡顿发生时它就是「卡前」的现场 */
function jankSample() {
  return {
    rs: audio.readyState || 0,
    ns: audio.networkState || 0,
    buf: jankBuf(),
    ct: Math.round(audio.currentTime || 0),
    at: Date.now(),
  };
}
/* 我们自己在不在搬数据（引用文件整首读、封面抓取）。这是唯一「自己制造断粮」的嫌疑。 */
function jankOurs() {
  const io = window.IO;
  if (!io) return 0;
  const now = Date.now();
  if (io.busy > 0) return 1;
  return (io.lastAt && now - io.lastAt < 3000) ? 1 : 0;
}
function jankSnap(lost) {
  const t = APP.curId ? findTrack(APP.curId) : null;
  const now = jankSample();
  return {
    ms: lost,
    at: now.ct,
    rs: now.rs,
    ns: now.ns,
    buf: now.buf,                  // 卡顿「期间」的缓冲（多为 -1 或 0，参考价值低）
    pre: JANK.pre || null,         // 卡顿「之前」的缓冲：真正的判据
    io: jankOurs(),
    hid: document.hidden ? 1 : 0,
    /* 距上次换源 / seek / 自愈 多少秒：<5 秒说明是切歌或起播带来的，不算「放着放着卡」 */
    load: Math.round((Date.now() - (APP._loadTs || 0)) / 1000),
    seek: APP.lastSeekTs ? Math.round((Date.now() - APP.lastSeekTs) / 1000) : -1,
    heal: AUD_STAT.heal || 0,
    web: (typeof NORM === "object" && NORM.ctx) ? 1 : 0,
    duck: APP.duck ? 1 : 0,
    rate: Math.round((audio.playbackRate || 1) * 100) / 100,
    lt: Math.max(JANK.ltMax, MON.max),
    main: (MON.bigAt && Date.now() - MON.bigAt < 2500) ? MON.bigGap : 0,
    kind: t ? (t.blob ? "本地副本" : (t.ref ? "引用文件" : "链接")) : "—",
  };
}
/* 归因：把「这一下卡在哪」翻成人话，诊断格直接显示 */
function jankWhy(o) {
  if (!o) return "";
  const pre = o.pre || {};
  if (o.main > 120) return "界面主线程被占住 " + o.main + "ms：我们的渲染或别的任务在抢 CPU";
  if (o.io) return "卡之前我们自己正在读文件：I/O 和内存分配把播放挤住了（可以改）";
  /* 走 Web Audio（均衡/夜间）时，音频要多过一层实时图：Android WebView 上这一层
     最容易在熄屏/省电时断供，而且用户自己能关掉验证。所以排在数据判断前面。 */
  if (o.web) return "开着均衡/夜间：音频多过一层实时处理，卡在那一层（关掉试一次）";
  if (pre.buf >= 3) {
    return o.hid
      ? "卡前还有 " + pre.buf + " 秒缓冲、当时在后台：系统压低了 WebView 的媒体线程"
      : "卡前还有 " + pre.buf + " 秒缓冲却没出声：数据是够的，卡在解码/音频输出（系统级）";
  }
  if (pre.buf >= 0 && pre.buf < 0.6) return "卡前缓冲已见底（" + pre.buf + "s）：读盘或解码没跟上";
  if (o.rs < 3) return "解码器还没吐出数据：起播或切换音轨较慢";
  if (o.ns === 2) return "卡的时候正在取数据（网络/存储慢）";
  if (o.rate !== 1) return "非原速播放（" + o.rate + "×）：额外跑了时间拉伸";
  if (o.load >= 0 && o.load < 6) return "刚换歌 " + o.load + " 秒，起播阶段本来就慢";
  if (o.hid) return "当时在后台：系统给 WebView 降了优先级";
  return "系统音频输出被打断（蓝牙/来电/省电）：这段代码管不到";
}
/* 暂停 / 换源 / seek 之后第一拍一定间隔很大，那不是卡顿，重置基准 */
["pause", "seeking", "loadstart", "emptied"].forEach((n) => {
  audio.addEventListener(n, () => { JANK.tuLast = 0; JANK.pre = null; });
});
audio.addEventListener("timeupdate", () => {
  const now = performance.now();
  const gap = JANK.tuLast ? now - JANK.tuLast : 0;
  JANK.tuLast = now;
  if (audio.paused || audio.ended || !audio.src || APP.wantPlaying === false) {
    JANK.pre = null;
    return;
  }
  if (!gap || gap < JANK_GAP) { JANK.pre = jankSample(); return; }
  /* 正常一拍 250ms，多出来的才是卡住的时间 */
  const lost = Math.round(gap - 250);
  if (lost < 350) { JANK.pre = jankSample(); return; }
  JANK.n++;
  JANK.total += lost;
  if (lost > JANK.max) JANK.max = lost;
  JANK.lastAt = Date.now();
  const o = jankSnap(lost);
  JANK.list.push(o);
  if (JANK.list.length > 12) JANK.list.shift();
  DIAG.push("卡顿", lost + "ms @" + o.at + "s · " + jankWhy(o) +
    "（卡前缓冲=" + (o.pre ? o.pre.buf : -1) + "s ready=" + o.rs + " 网络=" + o.ns +
    " 换源=" + o.load + "s前 自己读文件=" + (o.io ? "是" : "否") + "）");
  JANK.pre = jankSample();
});

/* ===== 主线程有没有被占住 =====
   longtask 这条 API 在部分 WebView（以及 headless Chrome）里根本不派发——实测阻塞主线程
   900ms，观察器一条都收不到，拿它当判据会得出「主线程没问题」的错误结论。
   改成直接量 requestAnimationFrame 的间隔：界面每帧 16.7ms，间隔突然变成几百毫秒，
   就是主线程被什么东西占住了。只在播放时跑，暂停即停。 */
const MON = { last: 0, max: 0, bigAt: 0, bigGap: 0, on: false, raf: 0 };
window.MON = MON;
function monTick() {
  if (!MON.on) { MON.raf = 0; return; }
  MON.raf = requestAnimationFrame(monTick);
  const now = performance.now();
  if (!MON.last) { MON.last = now; return; }
  const gap = Math.round(now - MON.last);
  MON.last = now;
  if (gap > MON.max) MON.max = gap;
  if (gap > 120) { MON.bigAt = Date.now(); MON.bigGap = gap; JANK.ltN++; }
}
function monStart() {
  if (MON.on) return;
  MON.on = true;
  MON.last = 0;
  if (!MON.raf) MON.raf = requestAnimationFrame(monTick);
}
function monStop() { MON.on = false; MON.last = 0; }
audio.addEventListener("playing", monStart);
audio.addEventListener("pause", monStop);
audio.addEventListener("ended", monStop);
document.addEventListener("visibilitychange", () => {
  MON.last = 0;                                   // 切回来第一帧间隔必然很大，不算
  if (!document.hidden && audio.src && !audio.paused) monStart();
  else monStop();
});

/* 主线程长任务：有就说明「卡」和界面有关，没有就基本能排除我们自己的代码 */
try {
  if (window.PerformanceObserver) {
    new PerformanceObserver((l) => {
      l.getEntries().forEach((e) => {
        if (e.duration < 50) return;
        JANK.ltN++;
        if (e.duration > JANK.ltMax) JANK.ltMax = Math.round(e.duration);
        if (JANK.ltN <= 10) DIAG.push("卡顿", "主线程被占 " + Math.round(e.duration) + "ms（第 " + JANK.ltN + " 次）");
      });
    }).observe({ entryTypes: ["longtask"] });
  }
} catch (e) {}
/* ===================== 播放状态同步（双方对等） ===================== */
function onLocalAction() {
  if (!APP.mqs.length) return;
  APP.stateVer++;
  APP.lastBy = APP.me;

  /* 切歌/缓冲的那一瞬间 audio.paused 还是 true，但本机其实要继续播。
     如果这时广播 playing:false，对方会跟着暂停，两边就卡在切歌处。
     只要还有播放意图、没播完、也没报错，就按「正在播」上报。 */
  /* 刚点过播放（2.5 秒内）就先按「在播」上报：真机上偶尔 play() 静默失败，
     这里若直接报暂停，对方收到会一起停 —— 就成了「两台都没声」。*/
  const justPressed = APP.wantPlaying !== false && Date.now() - (APP.localIntentTs || 0) < 2500;
  const loadingIntent = justPressed || (APP.wantPlaying !== false && !!audio.src &&
    !audio.ended && !audio.error && audio.readyState < 3);
  const playingNow = !audio.paused || loadingIntent;

  const send = () => publish({
    k: "state", from: APP.me, ver: APP.stateVer, by: APP.me,
    trk: APP.curId, pos: audio.currentTime, playing: playingNow, ts: Date.now(),
    spd: APP.speed,
  });
  send();
  setTimeout(send, 250);
  setTimeout(send, 800);

  APP.remoteBase = { pos: audio.currentTime, ts: Date.now(), playing: playingNow };
}

function applyPeerState(m, force) {
  if (typeof m.ver !== "number") return;

  /* 双方权限完全对等：没有“本机刚点过就优先”的特权，谁后发谁生效。
     靠 ver（Lamport 时钟）判断新旧，后发的那条一定能盖住前一条。 */

  const off = APP.offset || 0;
  const tsLocal = m.ts - off;
  const spd = normSpeed(m.spd || 1);
  const elapsed = m.playing ? Math.max(0, (Date.now() - tsLocal) / 1000) * spd : 0;
  let target = (m.pos || 0) + elapsed;
  if (!isFinite(target) || target < 0) target = 0;

  const prevVer = APP.stateVer;
  const prevBy = APP.lastBy;
  /* 断线重连后的补发（rc）：不走版本号去重，只用来把两边进度补齐 */
  const reconn = !!m.rc;

  if (!force && !reconn) {
    if (m.ver < APP.stateVer) return;
    if (m.ver === APP.stateVer) {
      const by = m.by || "";
      /* 还在等这首歌传过来：说明上一条同版本的状态没能应用成功，
         不能按“重复补发”丢掉，要继续往下走去重试 */
      if (!APP.pendingTarget) {
        if (by < APP.lastBy) return;
        if (by === APP.lastBy) {
          /* 对方每 5 秒补发一次同一个状态：只更新基准用于显示差距，
             绝不拉拽本地进度。中间怎么播是各自的事，只在开播/停播时对齐。
             例外：本地和对方脱节（播放/暂停不一致，或正在播但进度差超过 2 秒），
             说明是断线重连/被系统挂起后没跟上，这时继续走正式同步把状态拉回来。 */
          APP.remoteBase = { pos: target, ts: Date.now(), playing: m.playing };
          const mismatch = !!m.playing !== !audio.paused &&
            Date.now() - (APP.localIntentTs || 0) > 2000;
          const farBehind = !audio.paused && !!m.playing &&
            Math.abs(audio.currentTime - target) > 2;
          if (!mismatch && !farBehind) return;
        }
      }
    }
  }
  /* 是不是一条新的指令（用来决定要不要弹提示，重试时不再重复弹） */
  const fresh = !!force || reconn || m.ver > prevVer || (m.by || "") !== (prevBy || "");

  /* ver 是各自设备累加的，不能直接拿来比大小，否则谁的数字大谁就永远压死对方。
     这里按 Lamport 时钟处理：收到对方的版本就「只升不降」，自己再动作时在更高的基数上加一。 */
  APP.stateVer = Math.max(APP.stateVer || 0, m.ver);
  APP.lastBy = m.by || "";
  APP.lastStateApplyTs = Date.now();
  APP.applyRemote = true;

  const wantId = m.trk ? localId(m.trk) : APP.curId;
  const t = wantId ? findTrack(wantId) : null;
  let keepBase = true;

  // 让对方那边看到「对方在干什么」
  const prevId = APP.curId;
  const prevPlaying = !audio.paused;
  if (fresh && !reconn) {
    if (m.trk && wantId !== prevId) {
      hint("房间切到「" + (t ? t.name : "另一首歌") + "」");
      addSys(nameOf(m.from) + " 切到「" + (t ? t.name : "另一首歌") + "」");
    } else if (!!m.playing !== prevPlaying) {
      hint(m.playing ? "有人开始播放" : "有人暂停了");
      addSys(nameOf(m.from) + (m.playing ? " 开始播放" : " 暂停了"));
    }
  }

  try {
    /* 还是同一首歌（包括重连回来）：绝不重新 load，只在下面按偏差 seek 补进度 */
    if (wantId && wantId !== APP.curId) {
      if (t && !t.url) adoptLocal(t);
      if (!t || !t.url) {
        APP.pendingTarget = m; // 等这首歌传过来再切
        APP.pendTs = Date.now();
        keepBase = false;
        APP.remoteBase = null;
        if (t) requestTrackFile(t.id, t.owner || "");
        /* 歌单还没同步到这首时先别猜，等它进列表后由 ensureBuffer 接手 */
        ensureBuffer();
        return;
      }
      loadTrackAudio(t);
    } else if (wantId && !audio.src && t && t.url) {
      loadTrackAudio(t);
    }

    if (audio.readyState < 1) {
      APP.pendApply = { pos: target, playing: m.playing };
      APP.remoteBase = { pos: target, ts: Date.now(), playing: m.playing };
      APP.wantPlaying = !!m.playing;
      return;
    }

    if (audio.duration) target = Math.min(target, audio.duration);
    /* 新指令（切歌 / 开播 / 停播）要求立刻对齐；
       5 秒一轮的心跳补发只在偏差超过 2 秒时才跳位——几十毫秒到 1 秒多的误差
       交给 500ms 一拍的「漂移平滑纠正」用 ±4%~±10% 的速率差慢慢追，不硬拽，
       免得每 5 秒就被 seek 一下听出断点。 */
    const driftLimit = fresh ? 0.35 : 2.0;
    if (Math.abs(audio.currentTime - target) > driftLimit) audio.currentTime = target;
    APP.wantPlaying = !!m.playing;
    if (m.playing) {
      playSafe();
    } else {
      audio.pause();
    }
    audio.playbackRate = effectiveSpeed();
  } finally {
    if (keepBase) APP.remoteBase = { pos: target, ts: Date.now(), playing: m.playing };
    clearTimeout(APP.applyTimer);
    APP.applyTimer = setTimeout(() => { APP.applyRemote = false; }, 300);
  }
}

/* ===== 播放漂移的平滑纠正 =====
   两端各按本机时钟播，几百毫秒的错位在同一个房间里听起来就是「回声」，
   歌词、进度条也跟着偏。原则：只微调速率，绝不跳位。
   - 只有一方当跟随者（id 大的那个），另一方是基准 —— 两边都追会互相拉扯着抖。
   - 偏差先做 EMA 平滑：单次读数是隔着公共中转算出来的，本身就有几百毫秒的抖。
   - 250ms 以上开始追，追进 100ms 就松手；小偏差 ±4% 慢慢追，超过 350ms 用 ±10% 快点追
     （不变调，只改速度；600ms 的错位大约 6 秒追平，比顶着回声听一首歌强）。
   - 2 秒以上不微调：那不是漂移，是断线/被系统挂起，交给状态同步去跳位。 */
const DRIFT_START = 0.25, DRIFT_STOP = 0.10, DRIFT_MAX = 1.8;
const DRIFT_GAIN_LO = 0.04, DRIFT_GAIN_HI = 0.10, DRIFT_GAIN_AT = 0.35;
APP.drift = 1;        // 当前速率修正系数（1 = 不干预）
APP.driftEma = 0;     // 平滑后的偏差（秒）
APP.driftOn = false;  // 是否正在追
APP.lastSeekTs = 0;   // 最近一次跳位的时间：跳完先别急着微调

function driftReset() {
  APP.drift = 1;
  APP.driftOn = false;
  APP.driftEma = 0;
}
/* 两人房里固定让一方跟随，避免双方同时修正、互相追着抖 */
function driftFollower() {
  const ids = Object.keys(APP.peers || {});
  if (ids.length !== 1) return false;
  return String(APP.me || "") > String(ids[0]);
}
/* 传入当前偏差（秒），返回应该用的速率系数 */
function driftStep(diff) {
  if (!isFinite(diff) || !driftFollower() ||
      APP.tempSpeed != null || APP.pendPlayId ||
      audio.paused || audio.readyState < 3 ||
      Date.now() - (APP.lastStateApplyTs || 0) < 1500 ||
      Date.now() - (APP.lastSeekTs || 0) < 1200) {
    driftReset();
    return 1;
  }
  APP.driftEma = APP.driftEma * 0.55 + diff * 0.45;
  const d = APP.driftEma;
  /* 已经对齐，或者差得离谱（等状态同步跳位）：都恢复原速 */
  if (Math.abs(d) <= DRIFT_STOP || Math.abs(d) >= DRIFT_MAX) {
    APP.driftOn = false;
    APP.drift = 1;
    return 1;
  }
  /* 迟滞：没在追的时候要超过 250ms 才动手，动起手来就追到 100ms 以内为止 */
  if (!APP.driftOn && Math.abs(d) < DRIFT_START) { APP.drift = 1; return 1; }
  APP.driftOn = true;
  const gain = Math.abs(d) >= DRIFT_GAIN_AT ? DRIFT_GAIN_HI : DRIFT_GAIN_LO;
  APP.drift = d > 0 ? 1 + gain : 1 - gain;
  return APP.drift;
}
/* 任何跳位/换歌都清掉修正，别把上一首的偏差带到下一首 */
audio.addEventListener("seeking", () => { APP.lastSeekTs = Date.now(); driftReset(); });
audio.addEventListener("loadstart", () => { driftReset(); });

/* 500ms 一拍：先算偏差，决定要不要微调速率，最后统一落一次 playbackRate */
setInterval(() => {
  if (!audio.src) { driftReset(); applySpeedToAudio(); UI.lagVal.textContent = "—"; return; }
  const b = APP.remoteBase;
  const live = !audio.paused && b && b.playing;
  const diff = live ? (b.pos + (Date.now() - b.ts) / 1000 * effectiveSpeed()) - audio.currentTime : NaN;
  if (live && isFinite(diff)) driftStep(diff);
  else driftReset();
  applySpeedToAudio();   // 用户倍速 + 漂移修正，一次落地
  if (audio.paused) { UI.lagVal.textContent = "暂停"; return; }
  if (!live) { UI.lagVal.textContent = "本地"; return; }
  const arrow = APP.drift > 1 ? " ↑" : APP.drift < 1 ? " ↓" : "";
  UI.lagVal.textContent = (diff * 1000).toFixed(0) + "ms" + arrow;
}, 500);

/* 每 3 秒把自己的播放状态报给对方：用来区分「正在缓冲」和「真的卡住了」 */
setInterval(() => { pingStat(); }, 3000);
setInterval(renderPeerStat, 1000);
setInterval(() => { renderOfflineTick(); renderXferBar(); tickSleep(); renderSleepChip(); }, 1000);
/* 成员面板开着时每秒刷新在线状态和延迟 */
setInterval(() => {
  if (sheetOn("members")) renderMembers();
}, 1000);
/* 歌单/播放页「歌单」页签看得见时，每秒刷新每首歌的状态文字
   （正在读文件、开始接收、引用失效都要当场反映出来，别让用户以为一直卡在准备中） */
setInterval(() => {
  const qOpen = sheetOn("queue");
  const tabEl = $("#ptabSongs");
  const tabOn = tabEl && !tabEl.classList.contains("hidden");
  if (qOpen || tabOn) paintQueueStates();
}, 1000);

function peerSt() {
  if (!audio.src) return "idle";
  if (audio.paused) return "paused";
  if (audio.readyState < 3) return "buffering";
  return "playing";
}

function pingStat() {
  if (!APP.mqs.length || !APP.paired) return;
  if (Date.now() - (APP.statAt || 0) < 1200) return;
  APP.statAt = Date.now();
  try {
    publish({
      k: "stat", from: APP.me, st: peerSt(), trk: APP.curId, ts: Date.now(),
      pos: audio.currentTime || 0, dur: audio.duration || 0,
    });
  } catch (e) {}
}

/* 进度条上标出对方听到的位置（绿点），没对方/不同歌时隐藏 */
function updatePeerMark(frac) {
  const el = UI.peerMark;
  if (!el) return;
  if (frac == null || !isFinite(frac) || frac < 0 || frac > 1) { el.classList.add("hidden"); return; }
  el.classList.remove("hidden");
  el.style.left = (frac * 100).toFixed(2) + "%";
}

/* 把对方的播放状态显示出来：正常时不打扰，只提示缓冲/卡住/不同步 */
function renderPeerStat() {
  const box = UI.peerStat, txt = UI.peerStatText;
  if (!box || !txt) return;
  let frac = null;
  const ids = Object.keys(APP.peers).filter((id) => APP.peers[id] && !APP.peers[id].closing);
  if (!ids.length) { box.classList.add("hidden"); updatePeerMark(null); return; }
  const now = Date.now();
  const stuck = ids.find((id) => {
    const s = APP.peerStat[id];
    return s && now - s.ts > 12000;
  });
  const buffering = ids.find((id) => {
    const s = APP.peerStat[id];
    return s && s.st === "buffering";
  });
  const other = ids.find((id) => {
    const s = APP.peerStat[id];
    return s && s.trk && APP.curId && localId(s.trk) !== APP.curId;
  });
  const paused = ids.find((id) => {
    const s = APP.peerStat[id];
    return s && s.st === "paused" && !audio.paused;
  });
  let msg = "";
  if (stuck) {
    const s = APP.peerStat[stuck];
    msg = "对方 " + Math.max(1, Math.round((now - s.ts) / 1000)) + " 秒没响应，可能卡住了";
  } else if (buffering) {
    msg = "对方正在缓冲…";
  } else if (other) {
    msg = "对方还在准备另一首，正在同步";
  } else if (paused) {
    msg = "对方停下了，可能在缓冲";
  }
  if (!msg) {
    /* 没有异常时，显示对方正在听的进度（和主流播放器的「好友在听」一样） */
    const who = ids.find((id) => {
      const s = APP.peerStat[id];
      return s && s.trk && s.dur > 0 && APP.curId && localId(s.trk) === APP.curId &&
        (s.st === "playing" || s.st === "paused");
    });
    if (who) {
      const s = APP.peerStat[who];
      let pos = Number(s.pos) || 0;
      if (s.st === "playing") pos += Math.max(0, (now - s.ts) / 1000) * effectiveSpeed();
      pos = Math.max(0, Math.min(pos, s.dur));
      msg = (s.st === "playing" ? "对方正在听 " : "对方停在 ") +
        fmtTime(pos) + " / " + fmtTime(s.dur);
      if (s.dur > 0) frac = pos / s.dur;
    }
    /* 对方还没放歌：说清楚是「在选歌」还是「还没开始」，别让人以为同步坏了 */
    if (!msg) {
      const idle = ids.find((id) => {
        const s = APP.peerStat[id];
        return s && (s.st === "idle" || !s.trk);
      });
      if (idle) msg = audio.paused ? "对方在选歌…" : "对方还没开始播放";
    }
  }
  /* 和对方差得多时，给一个显眼的「同步」按钮 */
  const rb = APP.remoteBase;
  let lag = null;
  if (rb && rb.playing && audio.src && !audio.paused && isFinite(audio.duration) && audio.duration > 0) {
    lag = (rb.pos + (Date.now() - rb.ts) / 1000 * effectiveSpeed()) - audio.currentTime;
  }
  if (UI.btnPeerSync) UI.btnPeerSync.classList.toggle("hidden", !(lag != null && Math.abs(lag) > 0.8));
  box.classList.toggle("info", !msg || msg.indexOf("对方正在听") === 0 || msg.indexOf("对方停在") === 0);
  updatePeerMark(frac);
  if (!msg) { box.classList.add("hidden"); return; }
  box.classList.remove("hidden");
  txt.textContent = msg;
}

/* 对方掉线：给一个明确的倒计时，别让人以为只是自己卡了 */
function renderOfflineTick() {
  if (!UI.offlineTip || !UI.offlineText) return;
  let online = false;
  try { online = Object.keys(APP.peers).some((id) => APP.peers[id] && APP.peers[id].paired); } catch (e) {}
  if (online) {
    APP.hadPeer = true;
    APP.offlineSince = 0;
    /* 之前长时间没响应已经降级过：对方回来了就解除降级，恢复正常同步 */
    if (APP.peerDead) {
      APP.peerDead = false;
      APP.peerDeadAt = 0;
      hint("对方已重新连上，已恢复同步", 2600);
      DIAG.push("同步", "对方恢复在线，解除单机降级");
    }
    UI.offlineTip.classList.add("hidden");
    return;
  }
  if (!APP.room || !APP.hadPeer) { UI.offlineTip.classList.add("hidden"); return; }
  if (!APP.offlineSince) APP.offlineSince = Date.now();
  const sec = Math.max(1, Math.floor((Date.now() - APP.offlineSince) / 1000));
  let reconn = false;
  try {
    reconn = peerList().some((p) => p && (p.reconnecting ||
      (p.pc && p.pc.connectionState && p.pc.connectionState !== "connected")));
  } catch (e) {}
  /* 等太久就别干等了：降级为单机继续播，对方回来再自动续上 */
  if (sec >= 30 && !APP.peerDead) {
    APP.peerDead = true;
    APP.peerDeadAt = Date.now();
    hint("对方已离线超过 30 秒，已转为单机继续播放；对方回来后会自动续上", 4200);
    DIAG.push("同步", "对方离线 " + sec + " 秒，降级为单机播放");
    ensureBuffer();
  }
  UI.offlineTip.classList.remove("hidden");
  const span = sec < 60 ? sec + " 秒" : Math.floor(sec / 60) + " 分钟";
  UI.offlineText.textContent = APP.peerDead
    ? "对方离线 " + span + " · 已转为单机继续播放"
    : reconn
      ? "正在自动重连…（已 " + sec + " 秒），连上后会自己续上"
      : sec < 60
        ? "对方暂时离线 " + sec + " 秒，网络恢复后会自动续上"
        : "对方离线 " + Math.floor(sec / 60) + " 分钟，可能已退出房间；重新进房可恢复";
}

/* 正在接收 / 带断点的歌：队列可视化用 */
function xferRecvItems() {
  const out = [];
  (APP.tracks || []).forEach((t) => {
    if (!t) return;
    const part = APP.partials[localId(t.id)];
    const recv = (part && part.received) || 0;
    if (t.state !== "recv" && !recv) return;
    const total = t.size || recv || 0;
    const pct = total ? Math.round(Math.min(recv || 0, total) / total * 100) : (t.pct || 0);
    out.push({ t: t, pct: t.state === "recv" ? Math.max(t.pct || 0, pct) : pct, resume: recv > 0 });
  });
  return out;
}
function xferSendItems() {
  const out = [];
  const cur = APP.curSend && APP.curSend.t;
  if (APP.sending && cur) {
    out.push({ t: cur, pct: cur.pct || 0, pid: APP.curSend.pid, state: APP.sendPaused ? "已暂停" : "发送中" });
  }
  (APP.sendQueue || []).forEach((j) => {
    if (!j || !j.t || j.t === cur) return;
    out.push({ t: j.t, pct: 0, pid: j.pid, state: j.t.fail ? "失败" : "等待", fail: !!j.t.fail });
  });
  return out;
}
function xferRowHtml(x) {
  const name = esc((x.t && x.t.name) || "歌曲");
  const pct = Math.max(0, Math.min(100, Math.round(x.pct || 0)));
  const showPct = x.state === "发送中" || x.state === "已暂停" || x.state === "接收中" || x.state === "续传中";
  const retry = x.fail
    ? '<button class="miniBtn" data-retry="' + esc(x.t.id) + '" data-pid="' + esc(x.pid || "") + '">重试</button>'
    : "";
  return '<div class="xferItem"><div class="xiTop"><b>' + name + "</b><span>" + x.state +
    (showPct ? " " + pct + "%" : "") + "</span>" + retry +
    '</div><div class="xiBar"><i style="width:' + (showPct ? pct : 0) + '%"></i></div></div>';
}
function renderXferList() {
  if (!UI.xferList) return;
  const opened = !!(APP.xferOpen && UI.xferBar && !UI.xferBar.classList.contains("hidden"));
  UI.xferList.classList.toggle("hidden", !opened);
  if (!opened) return;
  const rows = xferSendItems().concat(xferRecvItems().map((x) => ({
    t: x.t, pct: x.pct, pid: x.t.owner || "", state: x.resume ? "续传中" : "接收中", recv: true,
  })));
  const shown = rows.slice(0, 10);
  const sp = Number(APP.xferSpeed) || 0;
  UI.xferList.innerHTML = shown.map(xferRowHtml).join("") +
    (rows.length > shown.length ? '<div class="xiTop"><b>还有 ' + (rows.length - shown.length) + " 首</b></div>" : "") +
    (sp > 1024 ? '<div class="xiTop"><b>速度约 ' + Math.round(sp / 1024) + " KB/s</b></div>" : "");
}

/* 传歌进度条：显示当前第几首、百分比、还剩几首，可暂停/继续 */
function renderXferBar() {
  if (!UI.xferBar) return;
  const recv = xferRecvItems();
  const active = !!(APP.room && (APP.sending || APP.sendQueue.length || recv.length));
  UI.xferBar.classList.toggle("hidden", !active);
  if (!active) {
    APP.xfer = null; APP.xferSpeed = 0; APP.xferOpen = false;
    if (UI.xferList) UI.xferList.classList.add("hidden");
    return;
  }
  let text = "";
  if (APP.sending && APP.curSend && APP.curSend.t) {
    const t = APP.curSend.t;
    text = (APP.sendPaused ? "已暂停 · " : "正在传 · ") + t.name + " " + (t.pct || 0) + "%";
    if (APP.sendQueue.length) {
      /* 把「接着传哪首」写出来：随机播放时它应该是随机那套里的下一首，
         用户一眼能看出顺序到底按没按播放来 */
      const nxt = APP.sendQueue[0] && APP.sendQueue[0].t;
      text += " · 后面还有 " + APP.sendQueue.length + " 首" +
        (nxt ? "（接着：" + biPretty(nxt.name).slice(0, 12) + "）" : "");
    }
  } else if (APP.sendPaused && APP.sendQueue.length) {
    text = "已暂停 · 排队中 " + APP.sendQueue.length + " 首";
  } else if (APP.sendQueue.length) {
    text = "排队中 " + APP.sendQueue.length + " 首";
  } else {
    text = "正在接收 " + recv.length + " 首";
  }
  /* 整体进度 + 剩余时间估算（按最近传输速度算） */
  if (APP.sending && APP.curSend && APP.curSend.t && APP.xfer && APP.xfer.total > 0) {
    let rest = 0;
    APP.sendQueue.forEach((j) => {
      if (!j || !j.t || !j.t.blob) return;
      if (!j.t.sentTo || !j.t.sentTo[j.pid]) rest += j.t.blob.size;
    });
    const totalAll = APP.xfer.total + rest;
    const sentAll = Math.max(0, Math.min(APP.xfer.sent, totalAll));
    const pctAll = Math.round((sentAll / totalAll) * 100);
    text += " · 共 " + pctAll + "%";
    const sp = Number(APP.xferSpeed) || 0;
    if (!APP.sendPaused && sp > 1024) {
      const left = (totalAll - sentAll) / sp;
      if (left >= 1) text += " · 约 " + fmtTime(left) + " 后传完";
    }
  }
  if (UI.xferText) UI.xferText.textContent = text;
  if (UI.btnXferPause) UI.btnXferPause.textContent = APP.sendPaused ? "继续" : "暂停";
  if (UI.btnXferMore) UI.btnXferMore.textContent = APP.xferOpen ? "收起" : "队列";
  renderXferList();
}

/* 睡眠定时：常用时长 + 自定义分钟；到点前 8 秒渐弱，或等当前这首播完 */
const SLEEPFADE = { timer: null };
function hhmm(ts) {
  const d = new Date(ts);
  return String(d.getHours()).padStart(2, "0") + ":" + String(d.getMinutes()).padStart(2, "0");
}
function cancelSleepFade(restore) {
  if (!SLEEPFADE.timer) return;
  clearInterval(SLEEPFADE.timer);
  SLEEPFADE.timer = null;
  if (restore) applyVol();
}
function sleepFadeStart() {
  if (SLEEPFADE.timer) return;
  SLEEPFADE.timer = setInterval(() => {
    if (!APP.sleepEnd) { cancelSleepFade(true); return; }
    const left = APP.sleepEnd - Date.now();
    if (left <= 0) { cancelSleepFade(false); return; }
    if (audio.paused) { cancelSleepFade(true); return; }
    const base = APP.duck ? Math.max(0.06, volBase() * (APP.duckMul || 0.55)) : volBase();
    try { audio.volume = base * Math.max(0.02, Math.min(1, left / 8000)); } catch (e) {}
  }, 200);
}
function doSleepStop() {
  APP.sleepPending = false;
  cancelSleepFade(false);
  renderSleepChip();
  if (!audio.paused) {
    APP.wantPlaying = false;
    try { audio.pause(); } catch (e) {}
    applyVol();
    setTimeout(onLocalAction, 60);
    hint("睡眠定时到了，已自动暂停", 4000);
  }
}
function renderSleepChip() {
  if (!UI.btnSleep) return;
  const box = $("#sleepChips");
  if (box) {
    box.querySelectorAll("[data-sleep]").forEach((b) => {
      b.classList.toggle("on", Number(b.getAttribute("data-sleep")) === (APP.sleepMin || 0));
    });
    box.querySelectorAll("[data-sleepmode]").forEach((b) => {
      b.classList.toggle("on", (b.getAttribute("data-sleepmode") === "1") === !!APP.sleepAfterTrack);
    });
  }
  const eta = $("#sleepEta");
  if (eta) {
    eta.textContent = APP.sleepPending
      ? "睡点已到，当前这首播完自动暂停"
      : APP.sleepEnd
        ? "预计 " + hhmm(APP.sleepEnd) + " 暂停 · " + (APP.sleepAfterTrack ? "播完当前这首" : "最后 8 秒渐弱")
        : "未设定时";
  }
  UI.btnSleep.classList.toggle("on", !!(APP.sleepEnd || APP.sleepPending));
  if (!APP.sleepEnd) { UI.btnSleep.textContent = APP.sleepPending ? "待停" : "定时"; return; }
  const left = Math.ceil((APP.sleepEnd - Date.now()) / 60000);
  UI.btnSleep.textContent = left > 0 ? "定时 " + left + " 分" : "即将停";
}
function tickSleep() {
  if (!APP.sleepEnd) return;
  const left = APP.sleepEnd - Date.now();
  if (left > 0) {
    if (left <= 8000 && !APP.sleepAfterTrack && !audio.paused) sleepFadeStart();
    else if (left > 8000) cancelSleepFade(true);
    return;
  }
  APP.sleepEnd = 0;
  APP.sleepMin = 0;
  cancelSleepFade(true);
  if (APP.sleepAfterTrack && !audio.paused) {
    APP.sleepPending = true;
    renderSleepChip();
    hint("到点了：当前这首播完自动暂停", 4200);
    return;
  }
  doSleepStop();
}

["waiting", "playing", "pause", "canplay"].forEach((ev) => {
  audio.addEventListener(ev, () => { pingStat(); });
});
/* 只有「真的开始放一首新歌」才淡入；缓冲恢复、seek 之后的 playing 不再重新走一遍斜坡。
   以前每次 playing 都调 fadeTo，网络一抖就来一次音量起伏，听感就是声音发颤。 */
audio.addEventListener("playing", () => {
  if (APP.duck) { APP.fadeArmed = false; applyVol(); return; }
  if (APP.fadeArmed) { APP.fadeArmed = false; fadeTo(volBase()); return; }
  /* 音量被别处压过（暂停淡出没走完、系统抢焦点）就补回来 */
  if (Math.abs((audio.volume || 0) - volBase()) > 0.02) applyVol();
});

/* ===== 缓冲提示：真的在等数据才显示，300ms 内恢复不闪烁 ===== */
const BUF = { on: false, timer: null };
function bufShow() {
  if (BUF.on || !UI.bufTag) return;
  BUF.on = true;
  UI.bufTag.classList.remove("hidden");
}
function bufHide() {
  if (BUF.timer) { clearTimeout(BUF.timer); BUF.timer = null; }
  if (!BUF.on) return;
  BUF.on = false;
  if (UI.bufTag) UI.bufTag.classList.add("hidden");
}
function bufWait() {
  if (APP.wantPlaying === false || audio.ended || !audio.src) return;
  if (BUF.timer) return;
  BUF.timer = setTimeout(() => {
    BUF.timer = null;
    if (!audio.paused && audio.readyState < 3) bufShow();
  }, 350);
}
["waiting", "stalled"].forEach((ev) => audio.addEventListener(ev, bufWait));
["playing", "canplay", "pause", "ended", "error", "emptied"].forEach((ev) => audio.addEventListener(ev, bufHide));

/* 每 5 秒补发一次当前状态：只为让对方那边的「差距」数字保持新鲜，不再强制对齐进度 */
setIntervalNative(() => {
  if (!APP.paired || !audio.src || audio.paused) return;
  if (APP.lastBy !== APP.me) return;
  publish({
    k: "state", from: APP.me, ver: APP.stateVer, by: APP.lastBy,
    trk: APP.curId, pos: audio.currentTime, playing: true, ts: Date.now(),
    spd: APP.speed,
  });
}, 5000);

/* 进度条已播段填充：把当前值换算成百分比写进 --sp，交给 CSS 画渐变。
   自定义属性写入同样会触发样式重算，值没变就跳过（进度条每拍最多变 1 步）。 */
const _spCache = { a: "", b: "" };
function seekPaint() {
  try {
    if (UI.seek) {
      const a = (Number(UI.seek.value) / 10) + "%";
      if (_spCache.a !== a) { _spCache.a = a; UI.seek.style.setProperty("--sp", a); }
    }
    if (UI.stageSeek) {
      const b = (Number(UI.stageSeek.value) / 10) + "%";
      if (_spCache.b !== b) { _spCache.b = b; UI.stageSeek.style.setProperty("--sp", b); }
    }
  } catch (e) {}
}

/* 进度条 / 时间显示
   注意这里的每一次写入都会让浏览器重算样式与布局 —— 即使写进去的值和原来一模一样
   （textContent 是替换文本节点，不是就地改）。以前这一拍里无条件写 6 处 + 下面
   renderStage / renderBotBar 里再写十几处，实测 12 秒能触发 70 多次完整布局。
   低端机上每拍多花几毫秒，累积起来就是播放时的顿挫，所以统一改成「值变了才写」。 */
const _tickCache = { t: "", d: "", p: "", v: -1, body: null, sp: "" };
setIntervalNative(() => {
  if (!audio.src) return;
  /* 主线程健康度：这一拍实际间隔比名义的 250ms 慢了多少。
     界面写 DOM 太频繁、或者别的地方有长任务，都会体现成这里变大 —— 用户听到的就是卡。
     只在播放时统计，暂停/切歌不算。 */
  if (!audio.paused) {
    const _now = performance.now();
    if (AUD_STAT.tickLast) {
      const gap = _now - AUD_STAT.tickLast - 250;
      if (gap > AUD_STAT.tickMax) AUD_STAT.tickMax = Math.round(gap);
      AUD_STAT.tickN++;
      if (gap > 120) AUD_STAT.tickHit++;
    }
    AUD_STAT.tickLast = _now;
  } else {
    AUD_STAT.tickLast = 0;
  }
  /* 锁屏进度条约每秒更新一次：放在后台判断之前，页面在后台时也保持锁屏进度准确 */
  if (Date.now() - _posTs > 990) { _posTs = Date.now(); syncMediaPosition(); }
  if (document.hidden) return;       /* 后台不刷新界面：省电，回前台也不会掉帧 */
  const previewing = APP.seekPreview != null;
  if (!previewing) {
    const t = fmtTime(audio.currentTime);
    if (_tickCache.t !== t) { _tickCache.t = t; UI.tCur.textContent = t; }
  }
  const dur = fmtTime(audio.duration);
  if (_tickCache.d !== dur) { _tickCache.d = dur; UI.tDur.textContent = dur; }
  const paused = audio.paused;
  if (_tickCache.p !== (paused ? "p" : "r")) {
    _tickCache.p = paused ? "p" : "r";
    document.body.classList.toggle("isPlaying", !paused);
  }
  paintPlaySvgs();
  if (!previewing && document.activeElement !== UI.seek) {
    const dd = audio.duration || 0;
    const v = dd > 0 ? Math.round((audio.currentTime / dd) * 1000) : 0;
    if (_tickCache.v !== v) { _tickCache.v = v; UI.seek.value = v; }
  }
  updateLyric(false);
  renderStage();
  try { renderBotBar(); } catch (e) {}
  seekPaint();
}, 250);

/* ===================== 交互绑定 ===================== */
/* 首页：模式选择 / 返回 / 个人资料 */
$("#btnSolo").onclick = enterSolo;
$("#btnDuet").onclick = enterDuet;
$("#btnPlaylists").onclick = openPlsHome;
$("#btnBackFromPls").onclick = goHome;
$("#btnPlsFromFolder").onclick = () => { plNewFromFolder(); };
/* ===== 浮层小菜单统一收口（v1.29.0） =====
   四个小菜单（抽屉⋯ / 歌单⋯ / 队列⋯ / 排序）以前各写各的开合：返回键要挨个判断、
   点空白也要挨个判断，漏一个就出现「返回退了一层它还浮在上面」。
   现在开合只走 openMenu/closeMenus/toggleMenu；新加菜单登记进 MENU_IDS 就自动获得
   「点空白收起」「返回键收起」「开一个自动关别的」三件事。 */
/* 开合只改 UISTATE.menu，DOM 由 applyMenus() 投影（定义见上方 UIState 区块） */
function menuOpen(id) { return UISTATE.menu === id; }
function closeMenus() {
  if (!UISTATE.menu) return false;
  UISTATE.menu = "";
  applyMenus();
  return true;
}
function toggleMenu(id) {
  const was = UISTATE.menu === id;
  UISTATE.menu = was ? "" : id;
  applyMenus();
  return !was;
}
/* 抽屉右上「⋯」：展开低频工具（智能歌单 / 电台 / 批量重绑 / 拖动排序 / 筛选） */
function closeToolsMore() { if (UISTATE.menu === "toolsMore") { UISTATE.menu = ""; applyMenus(); } }
if ($("#btnMoreTools")) $("#btnMoreTools").onclick = () => {
  toggleMenu("toolsMore");
  try { haptic("action"); } catch (e) {}
};
/* 工具面板：点完「统计 / 智能歌单 / 电台 / 重绑 / 排序」顺手收起，别让面板一直占着；
   下面那排筛选胶囊属于「连续调」，点了不收起 */
if ($("#quickRow")) $("#quickRow").addEventListener("click", (e) => {
  if (!e.target.closest(".chip")) return;
  setTimeout(() => { try { closeToolsMore(); } catch (err) {} }, 0);
});
/* 这两个小面板以前只能靠再点一次按钮才收起来：点歌、点空白都留在原地，
   一直把列表往下顶（队列那个还盖着「正在播放」那一行）。这里统一补上外点收起。 */
document.addEventListener("click", (e) => {
  /* 点在菜单里、或点它自己的触发按钮上，都不收；其余位置一律收起 */
  if (e.target.closest("#btnMoreTools, #btnQueueMore, #btnSortMenu, [data-pact='plmore']")) return;
  const inside = MENU_IDS.some((id) => { const el = $("#" + id); return el && el.contains(e.target); });
  if (!inside) closeMenus();
}, true);
$("#btnChooseFromFolder").onclick = () => {
  if (APP.chooseMode !== "pick" || !APP.pickPid) return;
  addFolderToPlaylist(APP.pickPid);     // 不关弹层：整夹导完立刻能看到新加的歌
};
$("#btnNewPlHome").onclick = () => {
  const p = createPlaylistAsk();
  if (!p) return;
  renderPlsHome();
  openPickForPl(p.id);           // 建完直接挑歌，省一步
};
$("#plsHomeList").addEventListener("click", (e) => {
  const row = e.target.closest(".plsItem");
  if (!row) return;
  const pid = row.getAttribute("data-pid");
  const actEl = e.target.closest("[data-hact]");
  const act = actEl ? actEl.getAttribute("data-hact") : "open";
  if (!pid) return;
  if (act === "del") { deletePlaylist(pid); renderPlsHome(); return; }
  if (act === "room") { importPlaylistToRoom(pid); return; }
  if (act === "play") { playPlaylist(pid); return; }
  if (act === "add") { openPickForPl(pid); return; }
  openPlaylistInSolo(pid);
});
$("#btnBackHome").onclick = goHome;
$("#btnBackFromConn").onclick = goHome;
$("#btnProfile").onclick = openProfileSheet;
UI.meAvatar.onclick = openProfileSheet;
UI.meName.onclick = openProfileSheet;
$("#closeProfile").onclick = closeSheets;
$("#btnSaveProfile").onclick = saveProfileFromSheet;
$("#btnPickAvatar").onclick = () => avaPicker.click();
$("#btnNewPl").onclick = () => { if (createPlaylistAsk()) { APP.plTab = "pls"; syncTabs(); renderPlaylist(); } };
$("#closeChoose").onclick = closeSheets;
$("#btnChooseNew").onclick = () => {
  if (APP.chooseMode === "pick") { closeSheets(); renderPlsHome(); return; }
  const p = createPlaylistAsk();
  if (!p) return;
  if (APP.chooseFor) addToPlaylist(p.id, APP.chooseFor);
  closeSheets();
};
UI.chooseList.addEventListener("click", (e) => {
  const row = e.target.closest(".plsItem");
  if (!row) return;
  if (APP.chooseMode === "pick") {
    const sid = row.getAttribute("data-sin");
    const p = APP.pls.find((x) => x.id === APP.pickPid);
    if (sid && p) {
      if (p.ids.indexOf(sid) >= 0) removeFromPlaylist(p.id, sid);
      else addToPlaylist(p.id, sid);
      renderChooseList();
      renderPlsHome();
    }
    return;
  }
  const rid = row.getAttribute("data-crid");
  if (rid) { importPlaylistToRoom(rid); return; }
  const pid = row.getAttribute("data-cpid");
  if (pid) addToPlaylist(pid, APP.chooseFor);
});
UI.avatarGrid.addEventListener("click", (e) => {
  const opt = e.target.closest(".avatarOpt");
  if (!opt) return;
  const src = AVATARS[opt.getAttribute("data-av")];
  if (!src) return;
  _pendAvatar = src;
  if (UI.profPreview) UI.profPreview.src = src;
  markAvatarSel();
});

$("#btnCreate").onclick = createRoom;
$("#btnJoin").onclick = joinRoomByCode;
UI.inpCode.addEventListener("keydown", (e) => { if (e.key === "Enter") joinRoomByCode(); });

const picker = document.createElement("input");
picker.type = "file";
picker.accept = "audio/*,video/*,.mp3,.m4a,.aac,.flac,.wav,.ogg,.opus";
picker.multiple = true;
picker.style.display = "none";
document.body.appendChild(picker);

/* 从相册选头像：裁成正方形、压到 128px 的 JPEG，便于随信令发给对方 */
const avaPicker = document.createElement("input");
avaPicker.type = "file";
avaPicker.accept = "image/*";
avaPicker.style.display = "none";
document.body.appendChild(avaPicker);
avaPicker.onchange = () => {
  const f = avaPicker.files && avaPicker.files[0];
  avaPicker.value = "";
  if (!f) return;
  const url = URL.createObjectURL(f);
  const img = new Image();
  img.onload = () => {
    try {
      const S = 128;
      const c = document.createElement("canvas");
      c.width = S;
      c.height = S;
      const ctx = c.getContext("2d");
      const side = Math.min(img.width, img.height);
      ctx.drawImage(img, (img.width - side) / 2, (img.height - side) / 2, side, side, 0, 0, S, S);
      _pendAvatar = c.toDataURL("image/jpeg", 0.82);
      if (UI.profPreview) UI.profPreview.src = _pendAvatar;
      markAvatarSel();
    } catch (e) {
      toast("这张图读不出来，换一张试试");
    }
    URL.revokeObjectURL(url);
  };
  img.onerror = () => { URL.revokeObjectURL(url); toast("这张图读不出来，换一张试试"); };
  img.src = url;
};

/* 选文件时（尤其是手机上）系统会把正在放的音乐暂停，
   这里记下“打开选择框之前正在播放”，选完自动接着放并对齐到对方进度。 */
let wantResume = false;
function rememberPlayState() {
  wantResume = !!audio.src && !audio.paused;
}
function maybeResume() {
  if (!wantResume) return;
  wantResume = false;
  if (!audio.src) return;
  // 选文件期间别人还在往前走，所以直接跳到“对方现在应该在的位置”
  if (APP.paired && APP.remoteBase && APP.remoteBase.playing) {
    const target = APP.remoteBase.pos + (Date.now() - APP.remoteBase.ts) / 1000;
    const dur = audio.duration;
    if (isFinite(target) && target > 0 && (!isFinite(dur) || target < dur - 0.3)) {
      try { audio.currentTime = target; } catch (e) {}
    }
  }
  if (audio.paused) { APP.wantPlaying = true; playSafe(); }
}
window.addEventListener("focus", () => setTimeout(maybeResume, 400));
document.addEventListener("visibilitychange", () => {
  if (!document.hidden) setTimeout(maybeResume, 400);
});

/* ---------- 网络变化 / 回到前台：立刻检查并救连接 ---------- */
/* 手机完全没网时，明确告诉用户现在是离线模式（歌单和已保存的歌仍然能播） */
function syncOfflineBanner() {
  if (!UI.netOffTip) return;
  UI.netOffTip.classList.toggle("hidden", navigator.onLine !== false);
}
window.addEventListener("online", () => { syncOfflineBanner(); toast("网络已恢复，正在检查连接…"); netWake(); });
window.addEventListener("offline", () => { syncOfflineBanner(); setPill("手机没网了", "err"); setConn("网络已断开，恢复后会自动重连", "err"); });
syncOfflineBanner();
window.addEventListener("focus", () => { netWake(); if (audioLoadingStuck()) reloadStuckAudio(); });
document.addEventListener("visibilitychange", () => {
  if (document.hidden) { APP.bgSince = Date.now(); return; }
  netWake();
  // 页面在后台待过一阵后，音频可能被挂起成「假播放」，回到前台立刻救一次
  if (audioLoadingStuck()) reloadStuckAudio();
  /* 后台被系统停掉但本机还想播（切歌时音频焦点被抢、播放器被挂起）：
     回前台补一次，别让用户回来看到停在 0:00 还得手点。 */
  if (audio.paused && APP.wantPlaying !== false && audio.src && !audio.ended) {
    try { playSafe(); } catch (e) {}
  }
  /* 后台期间界面和锁屏信息都停着更新：回前台补一次，避免进度条/歌词/封面停在旧状态 */
  APP.bgSince = 0;
  _posTs = 0;
  syncMediaSession();
  updateLyric(true);
  renderStage();
});
if (navigator.connection && navigator.connection.addEventListener) {
  navigator.connection.addEventListener("change", () => netWake());
}
$("#btnRetryConn").onclick = forceReconnect;
$("#btnReconnectTop").onclick = forceReconnect;

const pickSongs = () => {
  rememberPlayState();
  /* 安卓：走系统文件选择器，只记文件位置，不再复制一份进 App */
  if (FREF) { pickRefs().then((ok) => { if (ok) maybeResume(); }); return; }
  picker.click();
};
$("#btnAddSongs").onclick = pickSongs;
$("#btnAddSongsMain").onclick = pickSongs;

/* 播放列表 / 消息 两个独立抽屉 */
UI.btnOpenList.onclick = () => openSheet("list");
UI.btnOpenChat.onclick = () => openSheet("chat");
if (UI.chatPeek) UI.chatPeek.onclick = () => openSheet("chat");
$("#closeList").onclick = closeSheets;
$("#closeChat").onclick = closeSheets;
$("#closeMembers").onclick = closeSheets;
if (UI.whoRow) UI.whoRow.onclick = () => openMembers();
if (UI.togetherChip) UI.togetherChip.onclick = (e) => { e.stopPropagation(); openMembers(); };
if (UI.memList) {
  UI.memList.addEventListener("click", (e) => {
    const b = e.target.closest("[data-xfer]");
    if (b) transferHost(b.getAttribute("data-xfer"));
  });
}
UI.mask.onclick = closeSheets;
picker.onchange = () => {
  const files = picker.files ? Array.from(picker.files) : [];
  /* 选完就排进当前歌单：房间里是「加进一起听」，单机手动队列是「补到队尾」 */
  if (files.length) addFiles(files).then((r) => enqueueImported(r.hits));
  picker.value = "";
  maybeResume();
};

/* ---------- 邀请：复制链接 / 二维码 / 点链接自动进房 ---------- */
function linkUsable() {
  return /^https?:/.test(location.protocol) &&
    !/^(localhost|127\.0\.0\.1|0\.0\.0\.0)$/i.test(location.hostname);
}

function currentRoomCode() {
  return APP.room || (UI.inpCode.value || "").trim().toUpperCase();
}

function inviteUrl() {
  const code = currentRoomCode();
  if (!code) return "";
  return location.origin + location.pathname + "?r=" + encodeURIComponent(code);
}

async function copyText(text) {
  try {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch (e) {}
  try {
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    const ok = document.execCommand("copy");
    document.body.removeChild(ta);
    return ok;
  } catch (e) { return false; }
}

async function copyInvite() {
  const code = currentRoomCode();
  if (!code) { toast("先创建房间，或先输入对方的房间号"); return; }
  const usable = linkUsable();
  const ok = await copyText(usable ? inviteUrl() : code);
  if (!ok) { toast("复制失败，房间号是 " + code, 4000); return; }
  toast(usable
    ? "邀请链接已复制，发给对方点开就能进房"
    : "房间号已复制（App 内没有有效网址，让对方在网页版输入房间号）", 4000);
}

function renderQr() {
  const box = UI.qrBox;
  const tip = UI.qrTip;
  if (!box || !tip) return;
  box.innerHTML = "";
  const code = currentRoomCode();
  if (!code) { tip.textContent = "先创建房间"; return; }
  if (!linkUsable()) {
    tip.textContent = "App 内没有有效网址，二维码用不了。请在网页版创建房间后再分享链接/二维码。";
    return;
  }
  if (typeof qrcode !== "function") {
    tip.textContent = "二维码组件没加载成功，请用下面的链接发给对方";
    return;
  }
  try {
    const q = qrcode(0, "M");
    q.addData(inviteUrl());
    q.make();
    box.innerHTML = q.createSvgTag({ cellSize: 6, margin: 4 });
    tip.textContent = "房间号 " + code + " · 对方扫码或点链接即可进房";
  } catch (e) {
    tip.textContent = "二维码生成失败，请复制下面的链接发对方";
  }
}

$("#btnCopyInvite").onclick = copyInvite;
$("#btnCopyInvite2").onclick = copyInvite;
$("#btnQr").onclick = () => { renderQr(); openSheet("qr"); };
$("#closeQr").onclick = closeSheets;
$("#btnRoomCode").onclick = copyInvite;
$("#btnGoListen").onclick = () => {
  show($("#rowGoListen"), false);
  enterMain();
};

/* 从邀请链接打开时，自动填房间号并加入 */
(function joinFromLink() {
  let code = "";
  try {
    if (typeof URLSearchParams === "function") {
      code = (new URLSearchParams(location.search).get("r") || "").trim().toUpperCase();
    }
  } catch (e) {}
  if (!/^[A-Z0-9]{4,6}$/.test(code)) return;
  UI.inpCode.value = code;
  setTimeout(() => { if (!APP.room) joinRoomByCode(); }, 500);
})();

/* ---------- 房间大厅：看在线房间，点一下直接进 ---------- */
const LOBBY_TOPIC = TOPIC_PREFIX + "lobby";
const LOBBY_TTL = 16000;

const LOBBY = { rooms: {}, pruneTimer: null, adTimer: null, mqs: [] };

function onLobbyMsg(topic, payload) {
  let m = null;
  try { m = JSON.parse(new TextDecoder().decode(payload)); } catch (e) { return; }
  if (!m || m.k !== "lobby" || !m.code) return;
  if (m.from === APP.me) return;
  if (m.t === "bye") { delete LOBBY.rooms[m.code]; renderLobby(); return; }
  LOBBY.rooms[m.code] = {
    code: String(m.code).toUpperCase(),
    song: String(m.song || ""),
    n: Number(m.n) || 1,
    ts: Date.now(),
  };
  renderLobby();
}

/* 只显示 15 秒内还在"报到"的房间；已经满员（2 人）的不显示 */
function liveRooms() {
  const now = Date.now();
  return Object.keys(LOBBY.rooms)
    .map((k) => LOBBY.rooms[k])
    .filter((r) => r && now - r.ts < LOBBY_TTL && r.n < MAX_MEMBERS)
    .sort((a, b) => b.ts - a.ts);
}

function renderLobby() {
  if (!UI.lobbyList) return;
  const rooms = liveRooms();
  if (UI.lobbyCount) {
    UI.lobbyCount.textContent = rooms.length ? rooms.length + " 个在线"
      : (lobbyAnyConnected() ? "暂时没有" : "正在搜索…");
  }
  if (!rooms.length) {
    UI.lobbyList.innerHTML = '<div class="plEmpty">暂时没人在线，让朋友先点「创建房间」</div>';
    return;
  }
  UI.lobbyList.innerHTML = rooms.map((r) => {
    const song = r.song ? "正在听《" + r.song + "》" : "还没开始放歌";
    const ppl = (Number(r.n) || 1) + "/" + MAX_MEMBERS + " 人";
    return '<div class="lobbyItem">' +
      '<div class="plMain">' +
      '<div class="plName">房间 ' + esc(r.code) + "</div>" +
      '<div class="plMeta">' + esc(song) + " · " + ppl + "</div>" +
      "</div>" +
      '<button class="btn primary" data-join="' + esc(r.code) + '" style="flex:0 0 76px;padding:10px;font-size:14px">加入</button>' +
      "</div>";
  }).join("");
}

function lobbyAnyConnected() { return LOBBY.mqs.some((m) => m.connected); }

async function openLobby() {
  show(UI.lobbyBox, true);
  $("#btnLobby").disabled = true;
  renderLobby();
  clearInterval(LOBBY.pruneTimer);
  LOBBY.pruneTimer = setInterval(renderLobby, 2000);
  if (lobbyAnyConnected()) return;
  if (UI.lobbyCount) UI.lobbyCount.textContent = "正在搜索…";

  /* 每个中转站各挂一条，只要有任意一条通就能看到房间列表 */
  if (!LOBBY.mqs.length) {
    brokerList().forEach((url, i) => {
      const mq = new MqttWS([url], APP.me + "L" + i + "s" + mqTag(), onLobbyMsg);
      mq.topic = LOBBY_TOPIC;
      mq.onLost = () => mq.connect().catch(() => {});
      LOBBY.mqs.push(mq);
      mq.connect().catch(() => {});
    });
  }
  const t0 = Date.now();
  /* 本机服务器在的话 1 秒内就通了；等 12 秒是留给「退回公共站」的那条路 */
  while (!lobbyAnyConnected() && Date.now() - t0 < 12000) await sleep(300);
  if (!lobbyAnyConnected()) {
    if (UI.lobbyCount) UI.lobbyCount.textContent = "连不上本机服务器";
    toast("连不上本机服务器，房间列表暂时打不开（电脑没开或不在同一个 Wi-Fi）", 4000);
  }
  renderLobby();
}

function closeLobbyClient() {
  clearInterval(LOBBY.pruneTimer);
  LOBBY.pruneTimer = null;
  /* 必须 dispose：只关 ws 的话 onclose 还会把这条连接排进重连队列，
     关了「在线房间」之后后台仍在一直连（和大厅新连接同 ClientId 还会互相顶号） */
  LOBBY.mqs.forEach((mq) => { try { mq.dispose(); } catch (e) {} });
  LOBBY.mqs = [];
  LOBBY.rooms = {};
  if (UI.lobbyBox) show(UI.lobbyBox, false);
  const b = $("#btnLobby");
  if (b) b.disabled = false;
}

function joinFromLobby(code) {
  if (!code) return;
  UI.inpCode.value = code;
  closeLobbyClient();
  joinRoomByCode();
}

/* 房主每 6 秒在大厅"报到"一次；App 一关就自动从列表消失 */
function lobbyPayload(kind) {
  const t = findTrack(APP.curId);
  return {
    k: "lobby", t: kind || "room", code: APP.room, from: APP.me,
    song: t ? t.name : "", n: memberCount(),
  };
}

function startLobbyAd() {
  stopLobbyAd();
  const beat = () => {
    if (!APP.room || !APP.mqs.length) return;
    try { publishRaw(LOBBY_TOPIC, JSON.stringify(lobbyPayload("room"))); } catch (e) {}
  };
  beat();
  LOBBY.adTimer = setInterval(beat, 6000);
}

function stopLobbyAd() {
  clearInterval(LOBBY.adTimer);
  LOBBY.adTimer = null;
}

window.addEventListener("pagehide", () => {
  if (APP.room && APP.mqs.length) {
    // 打个招呼：房主走了的话，会自动把房主交给房间里最早进来的人
    const next = APP.role === "host" ? nextHostId() : "";
    try { publish({ k: "bye", from: APP.me, next: next || undefined }); } catch (e) {}
    if (APP.role === "host") {
      try { publishRaw(LOBBY_TOPIC, JSON.stringify(lobbyPayload("bye"))); } catch (e) {}
    }
  }
  stopLobbyAd();
});

$("#btnLobby").onclick = openLobby;
$("#btnLobbyRefresh").onclick = () => { LOBBY.rooms = {}; renderLobby(); };
$("#btnLobbyClose").onclick = closeLobbyClient;
UI.lobbyList.onclick = (e) => {
  const b = e.target.closest("[data-join]");
  if (b) joinFromLobby(b.getAttribute("data-join"));
};

UI.playlist.addEventListener("click", (e) => {
  /* 长按刚打开过歌曲信息，这次抬手不算点击 */
  if (APP._lpFired) { APP._lpFired = false; return; }
  /* 统计页的周报 / 年报入口 */
  const repBtn = e.target.closest("[data-repk]");
  if (repBtn) { openReport(repBtn.getAttribute("data-repk")); return; }
  /* 统计页的歌行：点一下直接播放 */
  const statRow = e.target.closest("[data-sid]");
  if (statRow) { selectTrack(statRow.getAttribute("data-sid"), true); return; }
  /* 自建歌单列表 / 歌单头部的操作按钮 */
  const pItem = e.target.closest(".plsItem");
  if (pItem) {
    const pid = pItem.getAttribute("data-pid") || pItem.getAttribute("data-cpid");
    const pactEl = e.target.closest("[data-pact]");
    const pact = pactEl ? pactEl.getAttribute("data-pact") : "";
    if (pact === "rename") renamePlaylist(pid);
    else if (pact === "del") deletePlaylist(pid);
    else if (pact === "cover") pickPlaylistCover(pid);
    else if (pact === "toroom") importPlaylistToRoom(pid);
    else if (pid) openPlaylist(pid);
    return;
  }
  const headEl = e.target.closest("[data-pact]");
  if (headEl && !e.target.closest(".plItem")) {
    const pact = headEl.getAttribute("data-pact");
    /* 「⋯」小菜单：点开/收起，执行完任意一项就顺手关掉 */
    if (pact === "plmore") { toggleMenu("plsMoreMenu"); return; }
    closeMenus();
    if (pact === "backlist") {
      APP.plCur = "";
      APP.plTab = "pls";
      syncTabs();
      renderPlaylist();
      return;
    }
    if (pact === "toroom") { importPlaylistToRoom(APP.plCur); return; }
    if (pact === "rename") { renamePlaylist(APP.plCur); return; }
    if (pact === "pladdfolder") { addFolderToPlaylist(APP.plCur); return; }
    if (pact === "pladdpick") { openPickForPl(APP.plCur); return; }
    if (pact === "plsexport") { exportPlaylists(); return; }
    if (pact === "plsimport") { importPlaylistsAsk(); return; }
    if (pact === "plstpl") { openTplSheet(); return; }
    if (pact === "grouptab") { openGroupSheet(); return; }
  }

  const moreEl = e.target.closest('[data-act="more"]');
  if (moreEl) { APP.plLimit = (APP.plLimit || 120) + 120; renderPlaylist(); return; }

  /* 收藏页的标签筛选条在行外 */
  const ftEl = e.target.closest("[data-ftag]");
  if (ftEl) {
    APP.favTag = ftEl.getAttribute("data-ftag") || "";
    renderPlaylist();
    return;
  }

  /* 批量选择模式：点整行就是勾选/取消，不播放 */
  if (selOn()) {
    const selItem = e.target.closest(".plItem");
    if (selItem) { selToggle(selItem.getAttribute("data-id")); return; }
    return;
  }

  if (e.target.closest('[data-act="addall"]')) { addAllToQueue(); return; }
  if (e.target.closest('[data-act="roomimport"]')) { openRoomImport(); return; }

  /* 共用视图的分组按钮在行外，要在「必须点在行内」之前拦下来 */
  const mergeBtn = e.target.closest('[data-act="msendall"],[data-act="mpullall"]');
  if (mergeBtn) {
    if (mergeBtn.getAttribute("data-act") === "msendall") mergeSendAll();
    else mergePullAll();
    return;
  }

  const item = e.target.closest(".plItem");
  if (!item) return;
  const id = item.getAttribute("data-id");
  const actEl = e.target.closest("[data-act]");
  const act = actEl ? actEl.getAttribute("data-act") : "play";

  if (APP.mode === "solo") {
    if (act === "fav") toggleFav(id);
    else if (act === "tag") editTrackTag(id);
    else if (act === "qadd") openChoose(id);
    else if (act === "plrm") removeFromPlaylist(APP.plCur, id);
    else selectTrack(id, true);
    return;
  }

  if (act === "msendall") { mergeSendAll(); return; }
  if (act === "mpullall") { mergePullAll(); return; }
  if (act === "mno") return;
  if (act === "up") moveTrack(id, -1);
  else if (act === "down") moveTrack(id, 1);
  else if (act === "del") deleteTrack(id);
  else if (act === "fav") toggleFav(id);
  else if (act === "tag") editTrackTag(id);
  else if (act === "qadd") addToQueue(id);
  else if (APP.plTab === "lib" || APP.plTab === "pl") addToQueue(id);   // 「我的歌曲」/自建歌单里点行 = 加入一起听
  else if (APP.reorder) return;   // 排序模式下点行不播放
  else selectTrack(id, true);
});

UI.btnPlay.onclick = () => {
  // 本机用户主动按播放/暂停：记下意图
  haptic("action");
  APP.localIntentTs = Date.now();
  APP._playRetry = 0;
  _resumeTries = 0;
  if (!audio.src) {
    const pool = APP.mode === "solo" ? activeTracks() : APP.tracks;
    const first = pool.find((t) => t.url);
    if (first) { selectTrack(first.id, true); return; }
    hint(APP.mode === "solo"
      ? (APP.lib.length ? "这个列表里还没有能播的歌" : "先添加一首歌再播放")
      : (APP.tracks.length ? "歌单里的歌还没传到这台设备上，等一下再点" : "先添加一首歌再播放"));
    return;
  }
  if (audio.paused) {
    APP.wantPlaying = true;
    /* 上一次暂停可能还留着一段淡出定时器，它会把这会儿刚起来的声音压回 0 并再暂停一次 */
    cancelFade();
    applyVol();
    UI.btnPlay.textContent = "❚❚";   /* 先给反馈，别等 250ms 的界面刷新 */
    playSafe();
    setTimeout(onLocalAction, 60);
  } else {
    APP.wantPlaying = false;
    cancelPendingNext();
    UI.btnPlay.textContent = "▶";    /* 按下就变图标，消除「迟钝」感 */
    const done = () => {
      try { audio.pause(); } catch (e) {}
      afRelease();
      applyVol();
    };
    /* 只留 80ms 的极短淡出防爆音，不再等 0.3 秒才真正暂停 */
    if (!APP.duck && Number(audio.volume) > 0.05) fadeTo(0, 80, done);
    else done();
    setTimeout(onLocalAction, 100);
  }
};

$("#btnPrev").onclick = () => stepTrack(-1);
$("#btnNext").onclick = () => stepTrack(1);
$("#btnShuffle").onclick = toggleShuffle;
$("#btnRepeat").onclick = toggleRepeat;
$("#btnPlayMode").onclick = cyclePlayMode;
$("#btnReorder").onclick = () => setReorder(!APP.reorder);
/* 队列编辑：点「下一首」预览直接切到歌单页 */
const _nextUpEl = $("#nextUp");
if (_nextUpEl) { _nextUpEl.style.cursor = "pointer"; _nextUpEl.title = "查看播放队列"; _nextUpEl.onclick = () => setPlayerTab("songs"); }
if ($("#closeQueue")) $("#closeQueue").onclick = closeSheets;
if ($("#closeShare")) $("#closeShare").onclick = closeSheets;
if (UI.btnShareCard) UI.btnShareCard.onclick = () => openShareCard();
if (UI.shareSave) UI.shareSave.onclick = () => saveShareCard();
if ($("#posterTplChips")) {
  $("#posterTplChips").onclick = (e) => {
    const b = e.target.closest("[data-pt]");
    if (!b) return;
    const n = Number(b.getAttribute("data-pt")) || 0;
    if (n === posterTplSafe()) return;
    APP.posterTpl = n;
    try { localStorage.setItem("duet_poster_tpl_v1", String(n)); } catch (err) {}
    syncPosterChips();
    rebuildLyricPoster();
  };
}
if ($("#btnLyricPoster")) $("#btnLyricPoster").onclick = () => openLyricPoster();
if ($("#stagePoster")) $("#stagePoster").onclick = () => openLyricPoster();
/* 曲库体检 */
if ($("#closeCheck")) $("#closeCheck").onclick = closeSheets;
if ($("#btnCure")) $("#btnCure").onclick = () => openCheck();
if ($("#chkFill")) $("#chkFill").onclick = () => checkFill();
if ($("#chkDup")) $("#chkDup").onclick = () => checkDedup();
if ($("#chkDead")) $("#chkDead").onclick = () => checkDead();
function closeQueueMore() { const m = $("#queueMoreMenu"); if (m) m.classList.add("hidden"); }
if ($("#btnQueueMore")) $("#btnQueueMore").onclick = (e) => {
  e.stopPropagation();
  toggleMenu("queueMoreMenu");
};
if (UI.queueClear) UI.queueClear.onclick = () => {
  /* 第一次点只是「上膛」，第二次才真清空；清完把菜单收起来 */
  if (armClearButton(UI.queueClear)) { queueClear(true); closeQueueMore(); }
};
/* 拖动排序刚结束时，抬手还会补一个 click（不然会被当成「点歌」） */
let _qDragTs = 0;
function onQueueAct(e) {
  const b = e.target.closest("[data-qact]");
  if (!b) {
    /* 没有点小按钮 = 点的是整行：直接播这首。
       以前这里什么都不做 —— 播放页「歌单」页签点歌完全没反应，
       只有右上角三条杠那个抽屉里的歌单能点。 */
    if (Date.now() - _qDragTs < 500) return;
    const row = e.target.closest(".plItem");
    if (!row) return;
    const id = row.getAttribute("data-id");
    if (!id || !findTrack(id)) return;
    try { haptic("action"); } catch (err) {}
    selectTrack(id, true);
    return;
  }
  const act = b.getAttribute("data-qact");
  if (act === "unshuffle") {
    if (APP.shuffle) toggleShuffle();
    renderQueue();
    return;
  }
  const row = e.target.closest(".plItem");
  if (!row) return;
  const id = row.getAttribute("data-id");
  if (act === "up") queueMove(id, -1);
  else if (act === "down") queueMove(id, 1);
  else if (act === "rm") queueRemove(id);
}
if (UI.queueList) UI.queueList.addEventListener("click", onQueueAct);
const _ptabQueueList = $("#ptabQueueList");
if (_ptabQueueList) _ptabQueueList.addEventListener("click", onQueueAct);

/* 队列搜索：只影响显示，不改变真实队列 */
const _qSearch = $("#qSearch");
if (_qSearch) {
  _qSearch.oninput = () => {
    APP.qQuery = _qSearch.value || "";
    renderQueue();
  };
}

/* 队列拖动排序：按住左侧序号上下拖，非随机、非搜索状态下可用 */
let _qdrag = null;
if (_ptabQueueList) {
  const qEditable = () => !APP.shuffle && !String(APP.qQuery || "").trim();
  _ptabQueueList.addEventListener("pointerdown", (e) => {
    if (!qEditable()) return;
    const handle = e.target.closest(".plIdx");
    if (!handle) return;
    let item = handle.closest(".plItem");
    if (!item) return;
    /* 虚拟滚动时只画了窗口里那几十行：直接拖会让松手后收集到的 id 只剩这些，
       队列顺序就被改残了。先把整条铺开，再按老逻辑拖。 */
    if (QVIRT.on) {
      const id0 = item.getAttribute("data-id");
      const keep = _ptabQueueList.scrollTop;
      renderQueueFull();
      _ptabQueueList.scrollTop = keep;
      item = _ptabQueueList.querySelector('.plItem[data-id="' + id0 + '"]') || item;
      if (!item) return;
    }
    _qdrag = { item, moved: false, id: item.getAttribute("data-id") };
    item.classList.add("dragging");
    try { item.setPointerCapture(e.pointerId); } catch (err) {}
  });
  _ptabQueueList.addEventListener("pointermove", (e) => {
    if (!_qdrag) return;
    const y = e.clientY;
    const others = Array.from(_ptabQueueList.querySelectorAll(".plItem")).filter((x) => x !== _qdrag.item);
    let before = null;
    for (const el of others) {
      const r = el.getBoundingClientRect();
      if (y < r.top + r.height / 2) { before = el; break; }
    }
    if (before) {
      if (_qdrag.item.nextElementSibling !== before) _ptabQueueList.insertBefore(_qdrag.item, before);
    } else if (_ptabQueueList.lastElementChild !== _qdrag.item) {
      _ptabQueueList.appendChild(_qdrag.item);
    }
    _qdrag.moved = true;
  });
  const endQDrag = () => {
    if (!_qdrag) return;
    _qdrag.item.classList.remove("dragging");
    const moved = _qdrag.moved, id = _qdrag.id;
    _qdrag = null;
    if (!moved) return;
    _qDragTs = Date.now();          // 让紧接着的 click 别当成点歌
    const ids = Array.from(_ptabQueueList.querySelectorAll(".plItem")).map((el) => el.getAttribute("data-id"));
    const from = upcomingList().findIndex((t) => t.id === id);
    const to = ids.indexOf(id);
    if (from < 0 || to < 0 || from === to) { renderQueue(); return; }
    const dir = to > from ? 1 : -1;
    for (let n = 0; n < Math.abs(to - from); n++) queueMove(id, dir);
    renderQueue();
    haptic("action");
  };
  _ptabQueueList.addEventListener("pointerup", endQDrag);
  _ptabQueueList.addEventListener("pointercancel", endQDrag);
}
/* 批量选择 / 排序菜单 */
if (UI.btnSelect) UI.btnSelect.onclick = () => setSel(!selOn());
if (UI.selCancel) UI.selCancel.onclick = () => setSel(false);
if (UI.selDel) UI.selDel.onclick = selDelete;
if (UI.selAdd) UI.selAdd.onclick = selAddToQueue;
if (UI.btnSortMenu) UI.btnSortMenu.onclick = (e) => { e.stopPropagation(); toggleMenu("sortMenu"); };
if (UI.sortMenu) {
  UI.sortMenu.querySelectorAll("button[data-sort]").forEach((b) => {
    b.onclick = (e) => { e.stopPropagation(); applyPlaylistSort(b.getAttribute("data-sort")); };
  });
}
document.addEventListener("click", (e) => {
  if (!UI.sortMenu || UI.sortMenu.classList.contains("hidden")) return;
  if (UI.sortMenu.contains(e.target) || (UI.btnSortMenu && UI.btnSortMenu.contains(e.target))) return;
  UI.sortMenu.classList.add("hidden");
});
/* 桌面网页快捷键：空格播放/暂停，← → 切歌，↑ ↓ 音量 */
document.addEventListener("keydown", (e) => {
  if (!APP.mode) return;
  const tag = (e.target.tagName || "").toLowerCase();
  if (tag === "input" || tag === "textarea" || tag === "select" || e.target.isContentEditable) return;
  if (e.ctrlKey || e.metaKey || e.altKey) return;
  if (e.code === "Space") { e.preventDefault(); UI.btnPlay.click(); }
  else if (e.key === "ArrowRight") { e.preventDefault(); stepTrack(1); }
  else if (e.key === "ArrowLeft") { e.preventDefault(); stepTrack(-1); }
  else if (e.key === "ArrowUp" || e.key === "ArrowDown") {
    e.preventDefault();
    const el = $("#vol");
    if (!el) return;
    const next = Math.max(0, Math.min(100, Number(el.value) + (e.key === "ArrowUp" ? 5 : -5)));
    el.value = next;
    el.dispatchEvent(new Event("input"));
    hint("音量 " + next + "%", 1200);
  }
});
/* 点歌词跳到那句 */
if (UI.lyrics) UI.lyrics.onclick = (e) => {
  const row = e.target.closest(".lyrLine");
  if (!row) return;
  const i = Number(row.getAttribute("data-i"));
  const t = findTrack(APP.curId);
  if (!t || !Array.isArray(t.lrc) || !t.lrc[i]) return;
  if (!audio.src || !isFinite(audio.duration) || audio.duration <= 0) return;
  APP.localIntentTs = Date.now();
  audio.currentTime = Math.max(0, Math.min(audio.duration, t.lrc[i].t + (APP.lrcOff || 0)));
  updateLyric(true);
  onLocalAction();
};
if (UI.btnLrcSize) UI.btnLrcSize.onclick = cycleLrcSize;
applyLrcSize();
/* 搜索：250ms 防抖，避免每敲一个字都把上百行重画一遍 */
if (UI.plSearch) {
  let _plQTimer = null;
  UI.plSearch.oninput = () => {
    clearTimeout(_plQTimer);
    _plQTimer = setTimeout(() => {
      APP.plQuery = UI.plSearch.value || "";
      APP.plLimit = 120;
      renderPlaylist();
      renderSh();
      if (String(APP.plQuery).trim()) shAdd(APP.plQuery);
    }, 250);
  };
}
/* 首页「我的歌单」搜索：搜歌单名，也能搜歌单里某首歌（200ms 防抖） */
if (UI.plsSearch) {
  let _plsT = null;
  UI.plsSearch.oninput = () => {
    clearTimeout(_plsT);
    _plsT = setTimeout(() => {
      APP.plsHomeQ = UI.plsSearch.value || "";
      renderPlsHome();
    }, 200);
  };
}
/* 选歌抽屉（往歌单里加歌）搜索 + 「全部 / 未加入 / 已加入」筛选 */
if (UI.pickSearch) {
  let _pkT = null;
  UI.pickSearch.oninput = () => {
    clearTimeout(_pkT);
    _pkT = setTimeout(() => {
      APP.pickQuery = UI.pickSearch.value || "";
      renderChooseList();
    }, 200);
  };
}
if (UI.pickChips) {
  UI.pickChips.onclick = (e) => {
    const b = e.target.closest("[data-pk]");
    if (!b) return;
    APP.pickFilter = b.getAttribute("data-pk") || "all";
    syncPickChips();
    renderChooseList();
  };
}
/* 歌单滚到接近底部时自动接着渲染下一批；超长歌单改为按窗口重算 */
(() => {
  const body = UI.sheetList ? UI.sheetList.querySelector(".sheetBody") : null;
  if (!body) return;
  let _moreLock = 0;
  let _vLock = 0;
  let _vRaf = 0;
  body.addEventListener("scroll", () => {
    /* 虚拟滚动：只重算可视窗口，80ms 节流 + rAF 合并 */
    if (VIRT.on) {
      const now = Date.now();
      if (now - _vLock >= 80 && !_vRaf) {
        _vLock = now;
        _vRaf = requestAnimationFrame(() => { _vRaf = 0; renderPlaylistBody(); });
      }
      return;
    }
    if (!UI.playlist || !UI.playlist.querySelector('[data-act="more"]')) return;
    if (body.scrollTop + body.clientHeight < body.scrollHeight - 140) return;
    const now = Date.now();
    if (now - _moreLock < 400) return;
    _moreLock = now;
    APP.plLimit = (APP.plLimit || 120) + 120;
    renderPlaylist();
  }, { passive: true });
})();
document.querySelectorAll(".chip[data-tab]").forEach((el) => {
  el.onclick = () => {
    if (APP.reorder) setReorder(false);
    setPlTab(el.getAttribute("data-tab"));
  };
});
/* 附加筛选：有封面 / 缺封面 / 有歌词 / 缺歌词 / 超 5 分钟（v1.19.0） */
if ($("#plFilterChips")) {
  $("#plFilterChips").onclick = (e) => {
    const b = e.target.closest("[data-pf]");
    if (!b) return;
    APP.plFilter = b.getAttribute("data-pf") || "all";
    $("#plFilterChips").querySelectorAll("[data-pf]").forEach((x) => {
      x.classList.toggle("on", x === b);
    });
    APP.plLimit = 120;
    renderPlaylist();
  };
}
$("#btnLrcAuto").onclick = openLrcSheet;
$("#btnLrcAll").onclick = findLyricsAll;
if ($("#btnFillAll2")) $("#btnFillAll2").onclick = completeAllTracks;
if ($("#btnFillAll")) $("#btnFillAll").onclick = completeAllTracks;
if ($("#closeLrc")) $("#closeLrc").onclick = closeSheets;
if ($("#btnLrcSearch")) $("#btnLrcSearch").onclick = runLrcSearch;
if ($("#btnLrcBest")) $("#btnLrcBest").onclick = runLrcBest;
["lrcQ", "lrcArtist"].forEach((id) => {
  const el = $("#" + id);
  if (!el) return;
  el.addEventListener("keydown", (e) => {
    if (e.key === "Enter") { e.preventDefault(); runLrcSearch(); }
  });
});
/* 只有用户自己在歌手框里打字才记成全局偏好；程序填进去的（当前歌曲的歌手）不记 */
if ($("#lrcArtist")) $("#lrcArtist").addEventListener("input", (e) => {
  APP.lrcArtist = String(e.target.value || "").trim();
  try { localStorage.setItem("duet_lrcArtist_v1", APP.lrcArtist); } catch (err) {}
});
if ($("#lrcResults")) {
  $("#lrcResults").onclick = (e) => {
    const row = e.target.closest(".lrcItem");
    if (!row) return;
    applyLrcResult(Number(row.getAttribute("data-i")));
  };
}
/* 点封面打开全屏播放页；换封面挪到全屏页右上角 */
$("#coverBox").onclick = () => {
  if (Date.now() - (APP._tapGuard || 0) < 400) return;   // 手势刚结束，别误触发
  openStage();
};
$("#stageClose").onclick = closeStage;
$("#stageChangeCover").onclick = () => {
  const t = findTrack(APP.curId);
  if (!t) { hint("先选一首歌再换封面", 3000); return; }
  $("#coverPicker").value = "";
  $("#coverPicker").click();
};
$("#stagePrev").onclick = () => stepTrack(-1);
$("#stageNext").onclick = () => stepTrack(1);
$("#stagePlay").onclick = () => $("#btnPlay").click();
if (UI.stageSeek) {
  UI.stageSeek.oninput = () => {
    APP.localIntentTs = Date.now();
    if (!audio.src || !audio.duration) return;
    audio.currentTime = (Number(UI.stageSeek.value) / 1000) * audio.duration;
    if (UI.stageCur) UI.stageCur.textContent = fmtTime(audio.currentTime);
    updateLyric(true);
    seekPaint();
  };
  UI.stageSeek.onchange = () => { if (audio.src) onLocalAction(); };
}
/* 倍速：主界面弹出一排选项，全屏页常驻一排 */
if (UI.btnSpeed) UI.btnSpeed.onclick = () => {
  if (UI.speedChips) UI.speedChips.classList.toggle("hidden");
};
[UI.speedChips, UI.stageSpeedRow].forEach((box) => {
  if (!box) return;
  box.onclick = (e) => {
    const b = e.target.closest("[data-speed]");
    if (!b) return;
    const v = Number(b.getAttribute("data-speed"));
    if (Math.abs(v - APP.speed) < 0.001) { if (UI.speedChips) UI.speedChips.classList.add("hidden"); return; }
    setSpeed(v);
    if (UI.speedChips) UI.speedChips.classList.add("hidden");
    hint("倍速 " + speedText(APP.speed) + "，对方同步", 1800);
  };
});
/* 自定义倍速：0.25×–3×，松手才生效并同步给对方 */
[["#spdRange", "#spdVal"], ["#stageSpdRange", "#stageSpdVal"]].forEach(([ri, li]) => {
  const r = $(ri);
  if (!r) return;
  const lab = $(li);
  r.oninput = () => { if (lab) lab.textContent = speedText(Number(r.value)); };
  r.onchange = () => {
    setSpeed(Number(r.value));
    hint("倍速 " + speedText(APP.speed) + "，对方同步", 1800);
  };
});
/* 手势：主界面封面/歌名区域 + 全屏页 */
bindPlayerGestures(document.querySelector(".heroRow"), false);
bindPlayerGestures(UI.stage, true);
renderSpeed();
applySpeedToAudio();
$("#coverPicker").onchange = async (e) => {
  const f = e.target.files && e.target.files[0];
  if (!f) return;
  const t = findTrack(APP.curId);
  if (!t) return;
  hint("正在处理封面…", 3000);
  try {
    const blob = await shrinkImage(f, 300, 300);
    if (!blob) throw new Error("bad image");
    await coverPut(trackKey(t), blob, "manual", t.coverArtist || "");
    t._coverMiss = false;
    coverMissDel(trackKey(t));
    setCover(t, blob, "manual", t.coverArtist || "");
    toast("封面已更新");
  } catch (err) {
    hint("这张图读不出来，换一张试试", 4000);
  }
};
if ($("#btnLrcMinus")) $("#btnLrcMinus").onclick = () => setLrcOff(APP.lrcOff - 0.1);
if ($("#btnLrcPlus")) $("#btnLrcPlus").onclick = () => setLrcOff(APP.lrcOff + 0.1);
if ($("#btnLrcReset")) $("#btnLrcReset").onclick = () => setLrcOff(0);
renderLrcOff();
loadMode();
loadPlayedMap();
loadStat();
renderShuffleBtn();
renderRepeatBtn();

/* 拖动进度条时只预览时间，松手才真正跳转：避免边拖边 seek 造成卡顿和歌词乱跳 */
UI.seek.oninput = () => {
  if (!audio.src || !audio.duration) return;
  APP.localIntentTs = Date.now();
  APP.seekPreview = (Number(UI.seek.value) / 1000) * audio.duration;
  UI.tCur.textContent = fmtTime(APP.seekPreview);
  UI.tCur.classList.add("preview");
  seekPaint();
};
UI.seek.onchange = () => {
  if (!audio.src || !audio.duration) { APP.seekPreview = null; UI.tCur.classList.remove("preview"); return; }
  const target = APP.seekPreview != null ? APP.seekPreview : (Number(UI.seek.value) / 1000) * audio.duration;
  APP.seekPreview = null;
  UI.tCur.classList.remove("preview");
  try { audio.currentTime = Math.max(0, Math.min(target, audio.duration - 0.05)); } catch (e) {}
  UI.tCur.textContent = fmtTime(audio.currentTime);
  updateLyric(true);
  onLocalAction();
};

UI.vol.oninput = () => { applyVol(); };

/* 歌词文件选择 */
const lrcPicker = document.createElement("input");
lrcPicker.type = "file";
lrcPicker.accept = "";  /* 不限制类型：iPhone 的「文件」App 会把 .lrc 当成未知格式，限了反而选不到 */
lrcPicker.style.display = "none";
document.body.appendChild(lrcPicker);

$("#btnLrc").onclick = () => {
  if (!APP.curId) { hint("先在歌单里点一首歌，再给它加歌词"); return; }
  rememberPlayState();
  lrcPicker.click();
};
/* 歌词文件和可视化校准 */
if ($("#btnLrcFile")) $("#btnLrcFile").onclick = () => {
  if (!APP.curId) { hint("先在歌单里点一首歌，再给它加歌词"); return; }
  rememberPlayState();
  lrcPicker.click();
};
if ($("#btnLrcCal")) $("#btnLrcCal").onclick = () => toggleLrcCal();
if ($("#lrcCalSlider")) {
  $("#lrcCalSlider").oninput = (e) => setLrcOff(Number(e.target.value));
}
if ($("#lrcCalAlign")) $("#lrcCalAlign").onclick = alignLrcToCurrentLine;
if ($("#lrcCalPrev")) $("#lrcCalPrev").onclick = seekLrcLineStart;
if ($("#lrcCalZero")) $("#lrcCalZero").onclick = () => setLrcOff(0);
lrcPicker.onchange = () => {
  const f = lrcPicker.files && lrcPicker.files[0];
  lrcPicker.value = "";
  if (f) {
    const fr = new FileReader();
    fr.onload = () => { applyLrcText(String(fr.result || "")); maybeResume(); };
    fr.readAsText(f, "utf-8");
  } else {
    maybeResume();
  }
};

/* 手动粘贴 / 微调歌词（v1.19.0） */
if ($("#btnLrcPaste")) $("#btnLrcPaste").onclick = () => {
  const t = findTrack(APP.curId);
  if (!t) { hint("先在歌单里点一首歌，再给它加歌词"); return; }
  const txt = String(($("#lrcPaste") || {}).value || "").trim();
  if (!txt) { hint("先粘贴歌词内容"); return; }
  let ok = applyLrcHit(t, txt, true, true);
  if (!ok) ok = applyLrcHit(t, txt, false, true);
  if (!ok) { hint("没解析出歌词，检查一下 [mm:ss.xx] 时间轴格式"); return; }
  if ($("#lrcPaste")) $("#lrcPaste").value = "";
  hint(t.lrc ? "歌词已套用（" + t.lrc.length + " 行），对方也会看到" : "纯文本歌词已套用，对方也会看到");
};
if ($("#btnLrcClear")) $("#btnLrcClear").onclick = () => {
  const t = findTrack(APP.curId);
  if (!t) return;
  if (!(t.lrc && t.lrc.length) && !t.lrcText) { hint("这首歌还没有歌词"); return; }
  t.lrc = null;
  t.lrcText = "";
  try { delete APP.lrcCache[t.id]; } catch (e) {}
  saveTrack(t);
  renderLyrics();
  renderPlaylist();
  hint("已清除本机这首歌的歌词，可重新搜索或粘贴");
};

/* 批量导入 .lrc：按文件名自动配给同名歌曲（v1.19.0） */
const lrcBatchPicker = document.createElement("input");
lrcBatchPicker.type = "file";
lrcBatchPicker.multiple = true;
lrcBatchPicker.accept = "";
lrcBatchPicker.style.display = "none";
document.body.appendChild(lrcBatchPicker);
function normLrcName(s) {
  return String(s || "").toLowerCase()
    .replace(/\.[a-z0-9]{1,5}$/, "")
    .replace(/[\s\-_·.,，。、()（）\[\]【】]/g, "");
}
function findTrackByLrcName(fileName) {
  const target = normLrcName(fileName);
  if (!target) return null;
  const all = (APP.tracks || []).concat(APP.lib || []);
  let best = null;
  for (const t of all) {
    if (!t || !t.name) continue;
    const n = normLrcName(t.name);
    if (!n) continue;
    if (n === target) return t;
    if (!best && (n.indexOf(target) >= 0 || target.indexOf(n) >= 0)) best = t;
  }
  return best;
}
if ($("#btnLrcBatch")) $("#btnLrcBatch").onclick = () => {
  if (!APP.tracks.length && !APP.lib.length) { hint("还没有歌曲，先导入歌曲再加歌词"); return; }
  lrcBatchPicker.click();
};
lrcBatchPicker.onchange = async () => {
  const files = Array.from(lrcBatchPicker.files || []);
  lrcBatchPicker.value = "";
  if (!files.length) return;
  let ok = 0, miss = 0;
  for (const f of files) {
    const t = findTrackByLrcName(f.name);
    if (!t) { miss++; continue; }
    const text = await new Promise((res) => {
      const fr = new FileReader();
      fr.onload = () => res(String(fr.result || ""));
      fr.onerror = () => res("");
      fr.readAsText(f, "utf-8");
    });
    if (!text) { miss++; continue; }
    let done = applyLrcHit(t, text, true, true);
    if (!done) done = applyLrcHit(t, text, false, true);
    if (done) ok++; else miss++;
  }
  renderLyrics();
  renderPlaylist();
  hint("批量导入完成：配上 " + ok + " 首" + (miss ? "，" + miss + " 个没找到同名歌曲" : ""), 5000);
};


/* 边听边聊 */
$("#chatSend").onclick = sendChat;
UI.chatInput.addEventListener("keydown", (e) => {
  if (e.key === "Enter") { e.preventDefault(); sendChat(); }
});

/* 刷新后恢复上次的歌单、自建歌单和个人资料 */
const _bootT0 = Date.now();
function hideBootSkel() {
  const el = $("#bootSkel");
  if (!el || el.classList.contains("done")) return;
  el.classList.add("done");
  setTimeout(() => { if (el.parentNode) el.parentNode.removeChild(el); }, 320);
}
loadProfile();
loadPls();
renderAvatarGrid();
applyModeChrome();
/* 聊天记录不阻塞首屏：空闲时再恢复 */
(window.requestIdleCallback || ((fn) => setTimeout(fn, 200)))(restoreChat);
/* 歌单恢复完再收起骨架；至少展示 420ms，避免闪一下 */
restorePlaylist().then(() => {
  const left = Math.max(0, 420 - (Date.now() - _bootT0));
  setTimeout(() => {
    hideBootSkel();
    /* 首屏先让播放器出来，封面等浏览器空闲再预取，别和启动抢带宽 */
    if (window.requestIdleCallback) requestIdleCallback(() => preloadCovers(), { timeout: 1500 });
    else setTimeout(preloadCovers, 1200);
    /* 启动增量检查：空闲时补歌手 / 专辑，标出找不到文件的歌 */
    setTimeout(() => bootScan(), 1800);
  }, left);
});
/* 兜底：数据库异常时也不能一直卡在骨架 */
setTimeout(hideBootSkel, 6000);

/* PWA 快捷菜单（长按桌面图标）：?go=solo|recent|check */
function applyGoParam() {
  let go = "";
  try { go = (new URLSearchParams(location.search).get("go") || "").trim().toLowerCase(); } catch (e) {}
  if (!go) return;
  if (go === "solo") {
    enterSolo();
  } else if (go === "recent") {
    enterSolo();
    setPlTab("recent");
    openSheet("list");
  } else if (go === "check") {
    setTimeout(() => openCheck(), 300);
  }
}
restorePlaylist().then(() => {
  setTimeout(applyGoParam, 60);
});
/* 上次的房间 1.5 秒后自动回去（用户主动离开过就不会） */
setTimeout(tryAutoRejoin, 1500);

/* ===================== 锁屏 / 通知栏控制（浏览器用 Web MediaSession；App 里有原生控制，避免重复） ===================== */
if ("mediaSession" in navigator && !MCTL) {
  const ms = navigator.mediaSession;
  const setAct = (name, fn) => { try { ms.setActionHandler(name, fn); } catch (e) {} };

  const syncLockInfo = () => { syncMediaSession(); };

  audio.addEventListener("play", syncLockInfo);
  audio.addEventListener("pause", syncLockInfo);
  audio.addEventListener("loadedmetadata", syncLockInfo);

  setAct("play", () => { playSafe(); setTimeout(onLocalAction, 60); });
  /* 锁屏/线控上的暂停：要连 wantPlaying 一起复位，否则会被「被动暂停自愈」立刻接回来 */
  setAct("pause", () => { APP.wantPlaying = false; audio.pause(); setTimeout(onLocalAction, 60); });
  setAct("previoustrack", () => stepTrack(-1));
  setAct("nexttrack", () => stepTrack(1));
  /* 锁屏上的快退/快进 10 秒 */
  setAct("seekbackward", (d) => {
    const off = d && typeof d.seekOffset === "number" ? d.seekOffset : 10;
    audio.currentTime = Math.max(0, (audio.currentTime || 0) - off);
    syncMediaPosition();
    setTimeout(onLocalAction, 60);
  });
  setAct("seekforward", (d) => {
    const off = d && typeof d.seekOffset === "number" ? d.seekOffset : 10;
    const max = isFinite(audio.duration) ? audio.duration : audio.currentTime + off;
    audio.currentTime = Math.min(max, (audio.currentTime || 0) + off);
    syncMediaPosition();
    setTimeout(onLocalAction, 60);
  });
  setAct("seekto", (d) => {
    if (d && typeof d.seekTime === "number") {
      audio.currentTime = d.seekTime;
      syncMediaPosition();
      setTimeout(onLocalAction, 60);
    }
  });
  /* 耳机上的「停止」：暂停并回到开头（很多耳机的长按/双击都会发这个） */
  setAct("stop", () => {
    try { audio.pause(); } catch (e) {}
    try { audio.currentTime = 0; } catch (e) {}
    APP.wantPlaying = false;
    syncMediaSession();
    setTimeout(onLocalAction, 60);
  });
}

/* ============ 声音与通话：安卓音频焦点（只在 APK 里出现） ============ */
const SND_KEY = "duet.sound";
const SND = (() => {
  let v = {};
  try { v = JSON.parse(localStorage.getItem(SND_KEY) || "{}") || {}; } catch (e) { v = {}; }
  return Object.assign({ on: true, call: "resume", notice: "duck", wifiOnly: false }, v);
})();
const AF = (window.Capacitor && window.Capacitor.Plugins && window.Capacitor.Plugins.AudioFocus) || null;

function sndSave() { try { localStorage.setItem(SND_KEY, JSON.stringify(SND)); } catch (e) {} }
function volBase() { return Number((UI.vol && UI.vol.value) || 0) / 100; }
function applyVol() {
  try {
    /* 压低倍数放在 APP.duckMul：WebView 自己还会把输出乘到 0.2，我们这边再压到 0.3
       叠加起来就几乎没声了，所以改成 0.55，压得轻、也听得见 */
    const v = APP.duck ? Math.max(0.06, volBase() * (APP.duckMul || 0.55)) : volBase();
    /* 值没变就别写：audio.volume 每写一次都会让媒体管线重算一次音量，
       频繁写会产生听感上的音量抖动 */
    if (Math.abs((audio.volume || 0) - v) > 0.005) audio.volume = v;
  } catch (e) {}
}

/* 音量渐变：切歌淡入、暂停淡出，避免突然出声 */
const FADE = { timer: null };
const FADE_KEY = "duet_fade_v1";
APP.fadeMs = 300;
try {
  const v = Number(localStorage.getItem(FADE_KEY));
  if (isFinite(v) && v >= 0 && v <= 3000) APP.fadeMs = v;
} catch (e) {}
function applyFadeCfg() {
  if (!UI.fadeChips) return;
  UI.fadeChips.querySelectorAll(".chip").forEach((c) => c.classList.toggle("on", Number(c.dataset.v) === APP.fadeMs));
}
function setFadeMs(ms) {
  APP.fadeMs = Math.max(0, Number(ms) || 0);
  try { localStorage.setItem(FADE_KEY, APP.fadeMs); } catch (e) {}
  applyFadeCfg();
  toast(APP.fadeMs ? "音量渐变 " + (APP.fadeMs / 1000).toFixed(1) + " 秒" : "已关闭音量渐变", 1600);
}
/* 取消正在跑的淡入淡出。不这样做的话：暂停时启动的 80ms 淡出会在
   用户又点播放之后继续把音量压到 0 并执行 pause —— 表现就是「点了没反应」。 */
function cancelFade() {
  try { if (FADE.timer) { clearInterval(FADE.timer); FADE.timer = null; } } catch (e) {}
}
function fadeTo(target, ms, cb) {
  cancelFade();
  const to = Math.max(0, Math.min(1, Number(target) || 0));
  const from = Number(audio.volume) || 0;
  const dur = Math.max(0, Number(ms == null ? APP.fadeMs : ms));
  if (dur <= 0) {
    try { audio.volume = to; } catch (e) {}
    if (cb) cb();
    return;
  }
  const t0 = Date.now();
  const step = () => {
    const k = Math.min(1, (Date.now() - t0) / dur);
    try { audio.volume = from + (to - from) * k; } catch (e) {}
    if (k >= 1) {
      if (FADE.timer) clearInterval(FADE.timer);
      FADE.timer = null;
      if (cb) cb();
    }
  };
  FADE.timer = setIntervalNative(step, 30);
  step();
}
if (UI.fadeChips) {
  UI.fadeChips.querySelectorAll(".chip").forEach((c) => { c.onclick = () => setFadeMs(c.dataset.v); });
}
applyFadeCfg();

/* ===== 音量均衡（默认关闭；开启后声音经过 WebAudio 处理） ===== */
const NORM_KEY = "duet_norm_v1";
const NORM = {
  ctx: null, src: null, gain: null, comp: null, an: null, buf: null, eq: [],
  map: {}, timer: null, measuring: "", dead: false,
};
try {
  const v = JSON.parse(localStorage.getItem(NORM_KEY) || "0");
  if (v === 0 || v === 0.6 || v === 1) APP.norm = v;
} catch (e) {}
try {
  const m = JSON.parse(localStorage.getItem(NORM_KEY + "_map") || "{}");
  if (m && typeof m === "object") NORM.map = m;
} catch (e) {}
function normSaveMap() {
  try {
    const ks = Object.keys(NORM.map);
    if (ks.length > 400) ks.slice(0, ks.length - 400).forEach((k) => delete NORM.map[k]);
    localStorage.setItem(NORM_KEY + "_map", JSON.stringify(NORM.map));
  } catch (e) {}
}
function normBuild() {
  if (NORM.ctx) return true;
  if (NORM.dead) return false;
  try {
    const AC = window.AudioContext || window.webkitAudioContext;
    if (!AC) { NORM.dead = true; return false; }
    const ctx = new AC();
    const src = ctx.createMediaElementSource(audio);
    const an = ctx.createAnalyser();
    an.fftSize = 1024;
    const gain = ctx.createGain();
    gain.gain.value = 1;
    const comp = ctx.createDynamicsCompressor();
    comp.threshold.value = -10;
    comp.knee.value = 10;
    comp.ratio.value = 6;
    comp.attack.value = 0.004;
    comp.release.value = 0.22;
    /* 5 段均衡器：默认 0 dB，插在音量增益和压缩器之间 */
    const eqs = [];
    for (let i = 0; i < 5; i++) {
      const f = ctx.createBiquadFilter();
      f.type = "peaking";
      f.frequency.value = [60, 230, 910, 3600, 14000][i];
      f.Q.value = 1;
      f.gain.value = 0;
      eqs.push(f);
    }
    src.connect(an);
    an.connect(gain);
    let prev = gain;
    eqs.forEach((f) => { prev.connect(f); prev = f; });
    prev.connect(comp);
    comp.connect(ctx.destination);
    NORM.ctx = ctx; NORM.src = src; NORM.an = an; NORM.gain = gain; NORM.comp = comp;
    NORM.eq = eqs;
    NORM.buf = new Uint8Array(an.fftSize);
    return true;
  } catch (e) {
    NORM.dead = true;
    return false;
  }
}
function normTrackId() {
  const t = APP.curId ? findTrack(APP.curId) : null;
  return t ? trackKey(t) : "";
}
function normSetGain(g) {
  if (!NORM.gain || !NORM.ctx) return;
  try {
    const v = Math.max(0.25, Math.min(2.2, Number(g) || 1));
    NORM.gain.gain.setTargetAtTime(v, NORM.ctx.currentTime, 0.25);
  } catch (e) {}
}
function normRms() {
  if (!NORM.an || !NORM.buf) return 0;
  NORM.an.getByteTimeDomainData(NORM.buf);
  let s = 0;
  for (let i = 0; i < NORM.buf.length; i++) { const x = (NORM.buf[i] - 128) / 128; s += x * x; }
  return Math.sqrt(s / NORM.buf.length);
}
function normApplyForTrack() {
  if (!APP.norm) { normSetGain(1); return; }
  const id = normTrackId();
  if (!id) return;
  const hit = NORM.map[id];
  if (hit && isFinite(hit)) { normSetGain(hit); return; }
  normSetGain(1);
  normMeasure(id);
}
function normMeasure(id) {
  if (!APP.norm || !NORM.ctx || NORM.dead || NORM.measuring === id) return;
  NORM.measuring = id;
  const t0 = Date.now();
  let sum = 0, n = 0;
  const tick = () => {
    NORM.timer = null;
    if (!APP.norm || !NORM.ctx || NORM.dead || audio.paused || normTrackId() !== id) {
      NORM.measuring = "";
      return;
    }
    const r = normRms();
    if (r > 0.004) { sum += r; n++; }
    const spent = Date.now() - t0;
    if (spent < 2200 || n < 8) {
      if (spent < 6000) { NORM.timer = setTimeout(tick, 120); return; }
    }
    NORM.measuring = "";
    if (!n) return;
    const avg = sum / n;
    const std = APP.norm >= 1;
    let g = 0.18 / Math.max(0.01, avg);
    g = Math.max(std ? 0.55 : 0.75, Math.min(std ? 1.9 : 1.35, g));
    NORM.map[id] = Math.round(g * 100) / 100;
    normSetGain(g);
    normSaveMap();
  };
  NORM.timer = setTimeout(tick, 400);
}
function setNorm(v) {
  if (NORM.timer) { clearTimeout(NORM.timer); NORM.timer = null; }
  NORM.measuring = "";
  APP.norm = v === 1 || v === 0.6 ? v : 0;
  const box = $("#normChips");
  const paint = () => {
    if (box) box.querySelectorAll("[data-norm]").forEach((b) => b.classList.toggle("on", Number(b.getAttribute("data-norm")) === APP.norm));
  };
  try { localStorage.setItem(NORM_KEY, JSON.stringify(APP.norm)); } catch (e) {}
  if (!APP.norm) {
    normSetGain(1);
    paint();
    toast("音量均衡已关闭", 1600);
    return;
  }
  if (!normBuild()) {
    APP.norm = 0;
    try { localStorage.setItem(NORM_KEY, "0"); } catch (e) {}
    paint();
    toast("这台设备不支持音量均衡，已自动关闭", 3200);
    return;
  }
  try { NORM.ctx.resume(); } catch (e) {}
  paint();
  normApplyForTrack();
  toast(APP.norm >= 1 ? "音量均衡：标准（响度差更小）" : "音量均衡：轻度", 2000);
}
(function initNorm() {
  const box = $("#normChips");
  if (box) {
    box.querySelectorAll("[data-norm]").forEach((b) => {
      b.classList.toggle("on", Number(b.getAttribute("data-norm")) === APP.norm);
      b.onclick = () => setNorm(Number(b.getAttribute("data-norm")));
    });
  }
  /* 上次开着就恢复：等界面就绪再建音频图，避免启动阶段抢资源 */
  if (APP.norm) setTimeout(() => { if (APP.norm) setNorm(APP.norm); }, 1200);
})();
audio.addEventListener("playing", () => {
  if (!APP.norm) return;
  if (NORM.ctx && NORM.ctx.state === "suspended") { try { NORM.ctx.resume(); } catch (e) {} }
  normApplyForTrack();
});

/* ===== 均衡器（5 段）+ 夜间模式 ===== */
const EQ_KEY = "duet_eq_v1";
const NIGHT_KEY = "duet_night_v1";
const EQ_PRESETS = {
  pop: [3, 1, -1, 2, 3],
  rock: [4, 2, -2, 3, 4],
  bass: [6, 3, 0, 1, 2],
  vocal: [-2, 0, 4, 3, 1],
};
const EQ = { mode: "off", bands: [0, 0, 0, 0, 0] };
try {
  const v = JSON.parse(localStorage.getItem(EQ_KEY) || "0");
  if (v && typeof v === "object") {
    if (typeof v.mode === "string") EQ.mode = v.mode;
    if (Array.isArray(v.bands) && v.bands.length === 5) {
      EQ.bands = v.bands.map((x) => Math.max(-12, Math.min(12, Number(x) || 0)));
    }
  }
} catch (e) {}
try { APP.night = localStorage.getItem(NIGHT_KEY) === "1"; } catch (e) {}
function eqSave() { try { localStorage.setItem(EQ_KEY, JSON.stringify(EQ)); } catch (e) {} }
function eqPaint() {
  const box = $("#eqPresets");
  if (box) box.querySelectorAll("[data-eq]").forEach((b) => b.classList.toggle("on", b.getAttribute("data-eq") === EQ.mode));
  for (let i = 0; i < 5; i++) {
    const el = $("#eq" + i);
    if (el && document.activeElement !== el) el.value = String(EQ.bands[i]);
  }
}
function eqApply() {
  if (!NORM.eq || !NORM.eq.length || !NORM.ctx) return;
  const t = NORM.ctx.currentTime;
  NORM.eq.forEach((n, i) => {
    const v = EQ.mode === "off" ? 0 : (EQ.bands[i] || 0);
    try { n.gain.setTargetAtTime(v, t, 0.06); } catch (e) { n.gain.value = v; }
  });
}
function eqEnsure() {
  if (!normBuild()) { toast("这台设备不支持均衡器", 3000); return false; }
  try { if (NORM.ctx.state === "suspended") NORM.ctx.resume(); } catch (e) {}
  return true;
}
function applyNight() {
  if (NORM.comp) {
    const c = NORM.comp;
    /* 夜间模式关掉时要真的回到直通。以前这里只是把参数调回 threshold=-10 / ratio=6，
       等于压缩器一直在工作：动态被吃掉一截、声音发闷，还白白多跑一层 DSP。
       ratio=1 时压缩器输出等于输入，才算真正关掉。 */
    c.threshold.value = APP.night ? -28 : 0;
    c.knee.value = APP.night ? 6 : 0;
    c.ratio.value = APP.night ? 12 : 1;
    c.release.value = APP.night ? 0.38 : 0.22;
  }
  const sw = $("#nightOn");
  if (sw) sw.checked = !!APP.night;
}
function setNight(on) {
  APP.night = !!on;
  try { localStorage.setItem(NIGHT_KEY, APP.night ? "1" : "0"); } catch (e) {}
  if (!eqEnsure()) return;
  applyNight();
  toast(APP.night ? "夜间模式已开启" : "夜间模式已关闭", 1800);
}
function setEqMode(mode) {
  if (!mode || mode === "off") {
    EQ.mode = "off";
    EQ.bands = [0, 0, 0, 0, 0];
  } else if (EQ_PRESETS[mode]) {
    EQ.mode = mode;
    EQ.bands = EQ_PRESETS[mode].slice();
  } else {
    EQ.mode = "custom";
  }
  if (!eqEnsure()) return;
  eqSave(); eqPaint(); eqApply();
  toast(EQ.mode === "off" ? "均衡器已关闭" : "均衡器：" + (EQ.mode === "custom" ? "自定义" : {
    pop: "流行", rock: "摇滚", bass: "低音增强", vocal: "人声",
  }[EQ.mode]), 1600);
}
function setEqBand(i, v) {
  EQ.bands[i] = Math.max(-12, Math.min(12, Number(v) || 0));
  EQ.mode = EQ.bands.every((x) => !x) ? "off" : "custom";
  if (!eqEnsure()) return;
  eqSave(); eqPaint(); eqApply();
}
(function initEq() {
  const box = $("#eqPresets");
  if (box) box.querySelectorAll("[data-eq]").forEach((b) => { b.onclick = () => setEqMode(b.getAttribute("data-eq")); });
  for (let i = 0; i < 5; i++) {
    const el = $("#eq" + i);
    if (el) el.oninput = () => setEqBand(i, el.value);
  }
  const sw = $("#nightOn");
  if (sw) sw.onchange = () => setNight(sw.checked);
  eqPaint();
  applyNight();
  /* 上次开着就等第一次出声再建音频图，避免启动阶段抢资源 */
  if (EQ.mode !== "off" || APP.night) {
    audio.addEventListener("playing", function firstBuild() {
      audio.removeEventListener("playing", firstBuild);
      if (eqEnsure()) { applyNight(); eqApply(); }
    });
  }
})();

/* ===== 无缝衔接：快结束时先淡出，下一首接上再淡入（单曲循环不淡出） ===== */
let _fadeOutArmed = false;
audio.addEventListener("timeupdate", () => {
  const ms = Number(APP.fadeMs) || 0;
  if (ms < 200 || audio.paused || APP.repeat === 2) return;
  const d = audio.duration;
  if (!d || !isFinite(d)) return;
  const left = d - (audio.currentTime || 0);
  if (left <= 0.02) return;
  if (left * 1000 > ms + 260) { _fadeOutArmed = false; return; }
  if (_fadeOutArmed) return;
  const nx = typeof peekNext === "function" ? peekNext() : null;
  if (!nx || nx.id === APP.curId) return;
  _fadeOutArmed = true;
  fadeTo(0, left * 1000);
});
audio.addEventListener("playing", () => { _fadeOutArmed = false; });
audio.addEventListener("seeked", () => { _fadeOutArmed = false; });
audio.addEventListener("emptied", () => { _fadeOutArmed = false; });

/* ===== 淡入兜底：切歌时音量从 0 起，等 playing 事件拉起来 =====
   Android WebView 在后台偶发不派发 playing（尤其从锁屏/通知栏切歌、或音频管线被系统
   抢走再还给 App 的时候）。音量就永远停在 0：界面显示在播、进度也在走，就是一点声没有，
   回前台也不恢复，得手动暂停再播放。媒体事件 timeupdate 在后台照样触发，用它补一次。 */
audio.addEventListener("timeupdate", () => {
  if (!APP.fadeArmed || audio.paused || APP.duck) return;
  APP.fadeArmed = false;
  try { fadeTo(volBase()); } catch (e) { try { applyVol(); } catch (e2) {} }
});

/* ===== 快播完前 20 秒：确认下一首真的读出来了 =====
   转后台之后最常见的一种「不切歌」是：这一首放完了才开始读下一首的文件。
   后台读盘 + 解码都被系统降速，几 MB 的歌要好几秒，用户那边就是两首之间干等，
   或者干脆停住不回前台不动。这里提前 20 秒补一次准备（失败每 10 秒重试一次，
   正好两轮），切歌时地址已经在手上了。 */
audio.addEventListener("timeupdate", () => {
  if (audio.paused) return;
  const d = Number(audio.duration) || 0;
  if (!d || !isFinite(d)) return;
  const left = d - (Number(audio.currentTime) || 0);
  if (left > 20 || left < 0.5) return;
  const nx = typeof peekNext === "function" ? peekNext() : null;
  if (!nx || nx.id === APP.curId || nx.url) return;
  if (APP._aheadPrep === nx.id && Date.now() - (APP._aheadPrepTs || 0) < 10000) return;
  APP._aheadPrep = nx.id;
  APP._aheadPrepTs = Date.now();
  try { prepareTrack(nx).catch(() => {}); } catch (e) {}
});

/* ===== 悬浮迷你播放器 + 桌面歌词（应用内悬浮） ===== */
const MINI_POS_KEY = "duet_mini_pos_v1";
const FLRC_KEY = "duet_floatlrc_v1";
const FLRC_POS_KEY = "duet_floatlrc_pos_v1";
const FLRC = { on: false };
try { FLRC.on = localStorage.getItem(FLRC_KEY) === "1"; } catch (e) {}

function makeDraggable(el, key) {
  if (!el) return;
  try {
    const p = JSON.parse(localStorage.getItem(key) || "0");
    if (p && isFinite(p.l) && isFinite(p.t)) {
      el.style.left = p.l + "px";
      el.style.top = p.t + "px";
      el.style.right = "auto";
      el.style.bottom = "auto";
      el.style.transform = "none";
    }
  } catch (e) {}
  let dragging = false, sx = 0, sy = 0, bl = 0, bt = 0;
  el.addEventListener("pointerdown", (e) => {
    if (e.target.closest("button")) return;
    dragging = true;
    sx = e.clientX; sy = e.clientY;
    const r = el.getBoundingClientRect();
    bl = r.left; bt = r.top;
    el.style.cursor = "grabbing";
  });
  el.addEventListener("pointermove", (e) => {
    if (!dragging) return;
    const l = Math.max(4, Math.min((window.innerWidth || 400) - el.offsetWidth - 4, bl + e.clientX - sx));
    const t = Math.max(4, Math.min((window.innerHeight || 800) - el.offsetHeight - 4, bt + e.clientY - sy));
    el.style.left = l + "px";
    el.style.top = t + "px";
    el.style.right = "auto";
    el.style.bottom = "auto";
    el.style.transform = "none";
  });
  const end = () => {
    if (!dragging) return;
    dragging = false;
    el.style.cursor = "";
    const r = el.getBoundingClientRect();
    try { localStorage.setItem(key, JSON.stringify({ l: Math.round(r.left), t: Math.round(r.top) })); } catch (e) {}
  };
  el.addEventListener("pointerup", end);
  el.addEventListener("pointercancel", end);
}

const MINI = { off: false };
function renderMini() {
  const el = $("#miniPly");
  if (!el) return;
  const t = APP.curId ? findTrack(APP.curId) : null;
  const stageOpen = UI.stage && !UI.stage.classList.contains("hidden");
  const _pp = document.getElementById("ptabPlay");
  /* 只有「播放卡片真的在前面，而且停在前面的就是播放页签」时才让位；
     否则回到首页时 ptabPlay 自身没 hidden，迷你条会被误判成多余而藏起来——
     结果是首页能听见歌、却找不到任何播放控件。 */
  const playerOn = !!(UI.cardPlayer && !UI.cardPlayer.classList.contains("hidden"));
  const onPlayTab = playerOn && !!(_pp && !_pp.classList.contains("hidden"));
  const sheetOpen = !!document.querySelector(".sheet.on");
  if (MINI.off || !t || !audio.src || stageOpen || onPlayTab || sheetOpen) { el.classList.add("hidden"); return; }
  el.classList.remove("hidden");
  const nm = $("#miniName"), ar = $("#miniArtist"), img = $("#miniCover"), bp = $("#miniPlay");
  if (nm) nm.textContent = biPretty(t.name) || "—";
  if (ar) ar.textContent = t.artist || t.coverArtist || (APP.mode === "duet" ? "一起听" : "单机听歌");
  if (img) {
    if (t.coverUrl) { if (img.getAttribute("src") !== t.coverUrl) img.src = t.coverUrl; img.style.display = ""; }
    else { img.removeAttribute("src"); img.style.display = "none"; }
  }
  if (bp) bp.textContent = audio.paused ? "▶" : "❚❚";
}
function floatLrcIndex(t) {
  if (!Array.isArray(t.lrc) || !t.lrc.length) return -1;
  const ct = (Number(audio.currentTime) || 0) + (Number(APP.lrcOff) || 0);
  let idx = -1;
  for (let i = 0; i < t.lrc.length; i++) {
    if ((Number(t.lrc[i].t) || 0) <= ct) idx = i; else break;
  }
  return idx;
}
function floatLrcTick() {
  if (!FLRC.on) return;
  const el = $("#floatLrcText");
  if (!el) return;
  if (!APP.curId) { el.textContent = "还没有在放歌"; return; }
  const t = findTrack(APP.curId);
  if (!t) { el.textContent = "—"; return; }
  let txt = biPretty(t.name) || "—";
  const i = floatLrcIndex(t);
  if (i >= 0 && t.lrc[i] && t.lrc[i].text) txt = t.lrc[i].text;
  if (el.textContent !== txt) el.textContent = txt;
}
function floatLrcToggle(on) {
  FLRC.on = on === undefined ? !FLRC.on : !!on;
  try { localStorage.setItem(FLRC_KEY, FLRC.on ? "1" : "0"); } catch (e) {}
  const el = $("#floatLrc");
  if (el) el.classList.toggle("hidden", !FLRC.on);
  if (FLRC.on) { floatLrcTick(); toast("悬浮歌词已开启：可拖动，点 ✕ 关闭", 2600); }
  else toast("悬浮歌词已关闭", 1500);
}
(function initMiniFloat() {
  const el = $("#miniPly");
  makeDraggable(el, MINI_POS_KEY);
  makeDraggable($("#floatLrc"), FLRC_POS_KEY);
  if (el) {
    el.addEventListener("click", (e) => {
      if (e.target.closest("button")) return;
      openStage();
    });
    const bp = $("#miniPlay"), bn = $("#miniNext"), bc = $("#miniClose");
    if (bp) bp.onclick = (e) => { e.stopPropagation(); UI.btnPlay.click(); renderMini(); };
    if (bn) bn.onclick = (e) => { e.stopPropagation(); stepTrack(1); };
    if (bc) bc.onclick = (e) => { e.stopPropagation(); MINI.off = true; renderMini(); };
  }
  const fx = $("#floatLrcClose");
  if (fx) fx.onclick = () => floatLrcToggle(false);
  const sf = $("#stageFloatLrc");
  if (sf) sf.onclick = () => floatLrcToggle();
  if (FLRC.on) {
    const fe = $("#floatLrc");
    if (fe) fe.classList.remove("hidden");
  }
  audio.addEventListener("play", () => { MINI.off = false; });
  setInterval(renderMini, 900);
  setIntervalNative(floatLrcTick, 400);
})();

/* ===================== 桌面歌词（跨应用悬浮窗，v1.22.4） ===================== */
const OVL = (window.Capacitor && window.Capacitor.Plugins && window.Capacitor.Plugins.OverlayLyric) || null;
const OVL_KEY = "duet_ovl_lrc_v1";
function ovlOn() { try { return localStorage.getItem(OVL_KEY) === "1"; } catch (e) { return false; } }
let _ovlKey = "";
function ovlLine() {
  const t = findTrack(APP.curId);
  if (!t) return { text: "♪ 一起听", tr: "", playing: false };
  let txt = biPretty(t.name) || "♪ 一起听", tr = "";
  const i = floatLrcIndex(t);
  if (i >= 0 && t.lrc && t.lrc[i]) {
    txt = t.lrc[i].text || txt;
    tr = t.lrc[i].tr || "";
  }
  return { text: txt, tr: tr, playing: !audio.paused };
}
function ovlPush(force) {
  if (!OVL || !ovlOn()) return;
  const l = ovlLine();
  const key = l.text + "|" + l.tr + "|" + (l.playing ? 1 : 0);
  if (!force && key === _ovlKey) return;
  _ovlKey = key;
  try {
    const r = OVL.update({ text: l.text, tr: l.tr, playing: l.playing });
    if (r && r.catch) r.catch(() => {});
  } catch (e) {}
}
async function ovlEnable(on) {
  const sw = $("#ovlLrcOn");
  if (!OVL) {
    if (sw) sw.checked = false;
    toast("桌面歌词只在安卓 App 里可用", 3200);
    return;
  }
  if (!on) {
    try { localStorage.setItem(OVL_KEY, "0"); } catch (e) {}
    try { OVL.hide(); } catch (e) {}
    _ovlKey = "";
    return;
  }
  let granted = false;
  try { const r = await OVL.hasPermission(); granted = !!(r && r.granted); } catch (e) {}
  if (!granted) {
    try { OVL.requestPermission(); } catch (e) {}
    if (sw) sw.checked = false;
    toast("先在系统设置里允许「显示在其他应用上层」，再回来打开", 5200);
    return;
  }
  try { localStorage.setItem(OVL_KEY, "1"); } catch (e) {}
  const l = ovlLine();
  try {
    const r = await OVL.show({ text: l.text, tr: l.tr, playing: l.playing });
    if (r && r.granted === false) {
      if (sw) sw.checked = false;
      toast("还没有悬浮窗权限", 3500);
    } else {
      _ovlKey = l.text + "|" + l.tr + "|" + (l.playing ? 1 : 0);
      toast("桌面歌词已开：可上下拖动，关掉开关就消失", 3800);
    }
  } catch (e) {}
}
(function initOvl() {
  const sw = $("#ovlLrcOn");
  if (sw) {
    sw.checked = ovlOn() && !!OVL;
    sw.onchange = () => ovlEnable(sw.checked);
  }
  if (OVL && ovlOn()) setTimeout(() => ovlEnable(true), 1500);
  setIntervalNative(() => ovlPush(false), 700);
})();


/* ===== 权限中心 + 首次启动引导 ===== */
const WELCOME_KEY = "duet_welcome_v1";
function notifyState() {
  try {
    if (!("Notification" in window)) return "unsupported";
    return Notification.permission;
  } catch (e) { return "unsupported"; }
}
async function requestNotify() {
  try {
    if (!("Notification" in window)) { toast("这个系统不支持网页通知，锁屏控制仍可用", 3500); return false; }
    const r = await Notification.requestPermission();
    if (r === "granted") {
      toast("通知已开启", 2000);
      try { new Notification("一起听", { body: "通知已开启，锁屏也能控制播放" }); } catch (e) {}
      return true;
    }
    toast(r === "denied" ? "通知被拒绝了，可以到系统设置里改" : "还没有选择", 3500);
    return false;
  } catch (e) {
    toast("申请通知失败，可以到系统设置里手动开", 3500);
    return false;
  }
}
function permItems() {
  const n = notifyState();
  return [
    {
      name: "通知与锁屏控制",
      desc: "锁屏和通知栏显示歌名、播放按钮。不给也能播，只是控制弱一点。",
      state: n === "granted" ? "已允许" : (n === "denied" ? "已拒绝" : (n === "unsupported" ? "系统不支持" : "未设置")),
      cls: n === "granted" ? "ok" : (n === "denied" ? "no" : ""),
      btn: n === "granted" ? "测试" : "去开启",
      act: requestNotify,
    },
    {
      name: "音乐文件访问",
      desc: "只在选歌 / 选文件夹时临时读取，不会扫描相册或整个存储。",
      state: "按需授权",
      cls: "ok",
      btn: "去选歌",
      act: () => { closeSheets(); setTimeout(() => { const b = $("#btnScan"); if (b) b.click(); }, 260); },
    },
    {
      name: "后台运行 / 电池优化",
      desc: "安卓把一起听设为「不限制电池」后，锁屏继续播、一起听更少掉线。需要到系统设置里改。",
      state: "需手动设置",
      cls: "",
      btn: "查看路径",
      act: () => hint("设置 → 应用 → 一起听 → 电池 → 选「不限制 / 允许后台活动」", 7000),
    },
    {
      name: "悬浮窗（跨应用桌面歌词）",
      desc: "把当前歌词盖在其他应用上。需要在系统里允许「显示在其他应用上层」。",
      state: !OVL ? "当前环境不支持" : (ovlOn() ? "已开启" : "未开启"),
      cls: !OVL ? "no" : (ovlOn() ? "ok" : ""),
      btn: !OVL ? "" : (ovlOn() ? "关闭" : "去开启"),
      act: !OVL ? null : () => { ovlEnable(!ovlOn()); },
    },
  ];
}
function renderPerm() {
  const box = $("#permList");
  if (!box) return;
  const items = permItems();
  box.innerHTML = items.map((p, i) =>
    '<div class="permRow"><div class="permMain"><div class="permName">' + p.name + "</div>" +
    '<div class="permDesc">' + p.desc + "</div></div>" +
    '<span class="permState ' + p.cls + '">' + p.state + "</span>" +
    (p.btn ? '<button class="topBtn" data-p="' + i + '" style="flex:none">' + p.btn + "</button>" : "") +
    "</div>").join("");
  box.querySelectorAll("[data-p]").forEach((b) => {
    b.onclick = async () => {
      const it = items[Number(b.getAttribute("data-p"))];
      if (it && typeof it.act === "function") {
        const r = it.act();
        if (r && typeof r.then === "function") await r;
      }
      renderPerm();
    };
  });
}
const FR = {
  i: 0,
  steps: [
    { t: "欢迎来到一起听", b: "一个人安静听，也可以拉上同桌一起听（一间房两个人）。歌单、收藏、聊天、统计全部只存在这台设备上，不会上传。" },
    { t: "歌曲怎么来", b: "点「添加歌曲」选本机音乐，点「扫描文件」整文件夹导入。App 只记文件位置，不复制音频，不会偷偷占你空间。" },
    { t: "要不要开通知", b: "开了之后锁屏和通知栏能直接切歌、暂停。不想开也可以，随时在设置 → 权限中心里改。", perm: true },
  ],
};
function frShow() {
  const el = $("#firstRun");
  if (!el) return;
  FR.i = 0;
  frPaint();
  el.classList.remove("hidden");
}
function frPaint() {
  const s = FR.steps[FR.i] || FR.steps[0];
  const st = $("#frStep"), ti = $("#frTitle"), bo = $("#frBody"), pm = $("#frPerm"), nx = $("#frNext");
  if (st) st.textContent = (FR.i + 1) + " / " + FR.steps.length;
  if (ti) ti.textContent = s.t;
  if (bo) bo.textContent = s.b;
  if (nx) nx.textContent = FR.i >= FR.steps.length - 1 ? "开始使用" : "下一步";
  if (pm) {
    if (s.perm) {
      const n = notifyState();
      pm.innerHTML = n === "granted"
        ? '<span class="permState ok">通知已允许</span>'
        : '<button class="btn primary" id="frNotify">开启通知</button><span class="permState">可以跳过</span>';
      const b = $("#frNotify");
      if (b) b.onclick = async () => { await requestNotify(); frPaint(); };
    } else pm.innerHTML = "";
  }
}
function frDone() {
  const el = $("#firstRun");
  if (el) el.classList.add("hidden");
  try { localStorage.setItem(WELCOME_KEY, "1"); } catch (e) {}
}
(function initPerm() {
  const close = $("#closePerm");
  if (close) close.onclick = closeSheets;
  const bp = $("#btnPerm");
  if (bp) bp.onclick = () => { renderPerm(); openSheet("perm"); };
  const br = $("#btnPermRefresh");
  if (br) br.onclick = () => { renderPerm(); toast("已刷新", 1200); };
  const bg = $("#btnPermGuide");
  if (bg) bg.onclick = () => { closeSheets(); frShow(); };
  const nx = $("#frNext"), sk = $("#frSkip");
  if (nx) nx.onclick = () => {
    if (FR.i >= FR.steps.length - 1) { frDone(); return; }
    FR.i++;
    frPaint();
  };
  if (sk) sk.onclick = frDone;
  let seen = "1";
  try { seen = localStorage.getItem(WELCOME_KEY) || ""; } catch (e) {}
  if (!seen) setTimeout(frShow, 700);
})();

/* ===== 锁屏 / 通知栏按键补全 ===== */
(function initMediaSession() {
  if (!("mediaSession" in navigator)) return;
  const ms = navigator.mediaSession;
  const set = (a, f) => { try { ms.setActionHandler(a, f); } catch (e) {} };
  set("play", () => { if (audio.paused) UI.btnPlay.click(); });
  set("pause", () => { if (!audio.paused) UI.btnPlay.click(); });
  set("previoustrack", () => stepTrack(-1));
  set("nexttrack", () => stepTrack(1));
  set("seekbackward", (d) => {
    const step = (d && d.seekOffset) || 10;
    try { audio.currentTime = Math.max(0, audio.currentTime - step); } catch (e) {}
  });
  set("seekforward", (d) => {
    const step = (d && d.seekOffset) || 10;
    try { audio.currentTime = Math.min(audio.duration || 0, audio.currentTime + step); } catch (e) {}
  });
  set("seekto", (d) => {
    if (!d || !isFinite(d.seekTime)) return;
    try { audio.currentTime = Math.max(0, Math.min(audio.duration || 0, d.seekTime)); } catch (e) {}
  });
  /* 线控/耳机上的「停止」：要连 wantPlaying 一起复位，否则会被「被动暂停自愈」立刻接回来 */
  set("stop", () => { APP.wantPlaying = false; try { audio.pause(); } catch (e) {} });
})();

/* ===== 搜索历史 ===== */
const SH_KEY = "duet_search_hist_v1";
let SH = [];
try { SH = JSON.parse(localStorage.getItem(SH_KEY) || "[]") || []; } catch (e) { SH = []; }
if (!Array.isArray(SH)) SH = [];
function shSave() { try { localStorage.setItem(SH_KEY, JSON.stringify(SH)); } catch (e) {} }
function shAdd(q) {
  q = String(q || "").trim();
  if (!q || q.length > 24) return;
  SH = [q].concat(SH.filter((x) => x !== q)).slice(0, 8);
  shSave();
  renderSh();
}
function renderSh() {
  const box = $("#searchHistory");
  if (!box) return;
  const cur = UI.plSearch ? String(UI.plSearch.value || "").trim() : "";
  if (cur || !SH.length) { box.classList.add("hidden"); return; }
  box.classList.remove("hidden");
  box.innerHTML = SH.map((x, i) => '<button class="chip" data-sh="' + i + '">' + esc(x) + "</button>").join("") +
    '<button class="chip" data-shc="1" style="color:var(--err)">清空</button>';
  box.querySelectorAll("[data-sh]").forEach((b) => {
    b.onclick = () => {
      const q = SH[Number(b.getAttribute("data-sh"))] || "";
      if (UI.plSearch) { UI.plSearch.value = q; UI.plSearch.dispatchEvent(new Event("input")); }
    };
  });
  const c = box.querySelector("[data-shc]");
  if (c) c.onclick = () => { SH = []; shSave(); renderSh(); };
}

/* ===== 智能歌单 / 电台 ===== */
function smartRules() {
  const all = APP.lib.slice();
  const played = (t) => isPlayed(t);
  return [
    {
      name: "睡前 30 分钟",
      desc: "短一点的歌 + 有歌词，适合躺着听",
      pick: () => all.filter((t) => (Number(t.dur) || 0) <= 360 && ((t.lrc && t.lrc.length) || t.lrcText) && played(t)).slice(0, 10),
    },
    {
      name: "通勤快听",
      desc: "4 分钟以内的歌，一节课的时间刚好",
      pick: () => all.filter((t) => (Number(t.dur) || 0) > 0 && (Number(t.dur) || 0) <= 240).slice(0, 12),
    },
    {
      name: "收藏精选",
      desc: "收藏里随机挑 20 首",
      pick: () => all.filter((t) => t.fav).sort(() => Math.random() - 0.5).slice(0, 20),
    },
    {
      name: "还没听过的",
      desc: "曲库里一次都没播过的歌",
      pick: () => all.filter((t) => !played(t)).slice(0, 15),
    },
  ];
}
function openSmart() {
  const box = $("#sheetSmartBody");
  if (!box) return;
  const rules = smartRules();
  box.innerHTML = rules.map((r, i) => {
    const n = r.pick().length;
    return '<div class="permRow"><div class="permMain"><div class="permName">' + r.name + "</div>" +
      '<div class="permDesc">' + r.desc + " · 可加入 " + n + " 首</div></div>" +
      '<button class="topBtn" data-sm="' + i + '" style="flex:none"' + (n ? "" : " disabled") + ">生成</button></div>";
  }).join("");
  box.querySelectorAll("[data-sm]").forEach((b) => {
    b.onclick = () => {
      const r = rules[Number(b.getAttribute("data-sm"))];
      const list = r ? r.pick() : [];
      if (!list.length) { toast("这个规则现在没有合适的歌"); return; }
      const p = newPlaylist(r.name);
      p.ids = list.map((t) => t.id);
      p.intro = r.desc;
      savePls();
      closeSheets();
      APP.plTab = "pl";
      APP.plCur = p.id;
      syncTabs();
      renderPlaylist();
      toast("已生成歌单「" + p.name + "」，共 " + list.length + " 首");
    };
  });
  openSheet("smart");
}
function startRadio() {
  let pool = APP.lib.filter((t) => t.fav);
  if (pool.length < 5) pool = APP.lib.slice();
  pool = pool.filter((t) => t.name);
  if (!pool.length) { toast("曲库里还没有歌"); return; }
  for (let i = pool.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    const tmp = pool[i]; pool[i] = pool[j]; pool[j] = tmp;
  }
  const list = pool.slice(0, 50);
  const p = newPlaylist("📻 电台");
  p.ids = list.map((t) => t.id);
  p.intro = "随机连播，本轮不重复";
  savePls();
  APP.plTab = "pl";
  APP.plCur = p.id;
  syncTabs();
  renderPlaylist();
  selectTrack(list[0].id, true);
  toast("电台开始：随机 " + list.length + " 首，本轮不重复");
}

/* ===== 导入时读取内嵌信息（ID3v2 / FLAC） ===== */
function ssize(u8, p) { return ((u8[p] & 0x7f) << 21) | ((u8[p + 1] & 0x7f) << 14) | ((u8[p + 2] & 0x7f) << 7) | (u8[p + 3] & 0x7f); }
function decodeTagText(u8, enc) {
  const dec = (name) => { try { return new TextDecoder(name).decode(u8).replace(/\u0000+$/g, "").trim(); } catch (e) { return ""; } };
  if (enc === 1) {
    if (u8[0] === 0xff && u8[1] === 0xfe) return dec("utf-16le");
    if (u8[0] === 0xfe && u8[1] === 0xff) return dec("utf-16be");
    return dec("utf-16le");
  }
  if (enc === 2) return dec("utf-16be");
  if (enc === 3) return dec("utf-8");
  return dec("gbk") || dec("latin1");
}
function parseId3(buf) {
  if (buf.length < 20 || buf[0] !== 0x49 || buf[1] !== 0x44 || buf[2] !== 0x33) return null;
  const major = buf[3];
  const size = ssize(buf, 6);
  const end = Math.min(buf.length, 10 + size);
  let p = 10;
  if (buf[5] & 0x40) { const ex = ssize(buf, p); p += ex; }
  const out = {};
  while (p + 10 <= end) {
    const id = String.fromCharCode(buf[p], buf[p + 1], buf[p + 2], buf[p + 3]);
    if (!/^[A-Z0-9]{4}$/.test(id)) break;
    const fsz = major === 4 ? ssize(buf, p + 4) : (((buf[p + 4] << 24) | (buf[p + 5] << 16) | (buf[p + 6] << 8) | buf[p + 7]) >>> 0);
    if (!fsz || p + 10 + fsz > buf.length) break;
    const body = buf.subarray(p + 10, p + 10 + fsz);
    if (id === "TIT2" || id === "TPE1" || id === "TALB") {
      const key = id === "TIT2" ? "title" : (id === "TPE1" ? "artist" : "album");
      out[key] = decodeTagText(body.subarray(1), body[0]);
    } else if (id === "APIC" && !out.cover) {
      let i = 1;
      while (i < body.length && body[i] !== 0) i++;
      const mime = decodeTagText(body.subarray(1, i), 3) || "image/jpeg";
      i += 2;
      while (i < body.length && body[i] !== 0) i++;
      i++;
      if (body.length - i > 200) out.cover = new Blob([body.subarray(i)], { type: mime.indexOf("/") > 0 ? mime : "image/jpeg" });
    }
    p += 10 + fsz;
  }
  return out;
}
function parseFlac(buf) {
  if (buf.length < 8 || buf[0] !== 0x66 || buf[1] !== 0x4c || buf[2] !== 0x61 || buf[3] !== 0x43) return null;
  let p = 4;
  const out = {};
  while (p + 4 <= buf.length) {
    const h = buf[p];
    const last = h & 0x80;
    const type = h & 0x7f;
    const len = (buf[p + 1] << 16) | (buf[p + 2] << 8) | buf[p + 3];
    const body = buf.subarray(p + 4, Math.min(buf.length, p + 4 + len));
    try {
      const v = new DataView(body.buffer, body.byteOffset, body.byteLength);
      if (type === 4) {
        let q = 4;
        const vl = v.getUint32(q, true); q += 4 + vl;
        const cnt = v.getUint32(q, true); q += 4;
        for (let i = 0; i < cnt && q + 4 <= body.length; i++) {
          const l = v.getUint32(q, true); q += 4;
          if (q + l > body.length) break;
          const s = new TextDecoder("utf-8").decode(body.subarray(q, q + l)); q += l;
          const eq = s.indexOf("=");
          if (eq < 0) continue;
          const k = s.slice(0, eq).toUpperCase();
          const val = s.slice(eq + 1);
          if (k === "TITLE") out.title = val;
          else if (k === "ARTIST") out.artist = val;
          else if (k === "ALBUM") out.album = val;
        }
      } else if (type === 6 && !out.cover) {
        let q = 4;
        const ml = v.getUint32(q, false); q += 4;
        const mime = new TextDecoder("latin1").decode(body.subarray(q, q + ml)); q += ml;
        const dl = v.getUint32(q, false); q += 4 + dl;
        q += 16;
        const plen = v.getUint32(q, false); q += 4;
        if (plen > 200 && q + plen <= body.length) {
          out.cover = new Blob([body.subarray(q, q + plen)], { type: mime || "image/jpeg" });
        }
      }
    } catch (e) {}
    if (last) break;
    p += 4 + len;
  }
  return out;
}
async function readTrackTags(file) {
  try {
    if (!file || !file.size) return {};
    const head = new Uint8Array(await file.slice(0, Math.min(file.size, 1536 * 1024)).arrayBuffer());
    return parseId3(head) || parseFlac(head) || {};
  } catch (e) { return {}; }
}
function blobToDataUrl(b) {
  return new Promise((r) => {
    try {
      const fr = new FileReader();
      fr.onload = () => r(String(fr.result || ""));
      fr.onerror = () => r("");
      fr.readAsDataURL(b);
    } catch (e) { r(""); }
  });
}
async function enrichTracks(files) {
  let n = 0;
  for (let i = 0; i < files.length; i++) {
    const f = files[i];
    if (i >= 80) break;
    const tags = await readTrackTags(f);
    if (!tags || (!tags.title && !tags.artist && !tags.album && !tags.cover)) continue;
    const t = APP.lib.find((x) => (x.name || "") === f.name && Math.abs((Number(x.size) || 0) - (Number(f.size) || 0)) < 2048);
    if (!t) continue;
    let hit = false;
    if (tags.artist && !t.artist) { t.artist = tags.artist.slice(0, 40); hit = true; }
    if (tags.album && !t.album) { t.album = tags.album.slice(0, 40); hit = true; }
    if (tags.title && !t.tag && tags.title !== t.name.replace(/\.[a-z0-9]+$/i, "")) { t.tag = tags.title.slice(0, 40); hit = true; }
    if (tags.cover && !t.coverUrl) {
      const d = await blobToDataUrl(tags.cover);
      if (d) { t.coverUrl = d; hit = true; }
    }
    if (hit) { n++; saveTrack(t); }
  }
  if (n) { renderPlaylist(); hint("已从文件里读出 " + n + " 首的歌手 / 专辑 / 封面", 4000); }
  return n;
}

/* 启动时的增量检查：只补还缺信息的那几首，每次最多 40 首，不拖慢启动 */
let _bootScanRan = false;
async function bootScan() {
  if (_bootScanRan) return;
  _bootScanRan = true;
  try {
    const lack = APP.lib.filter((t) => t.blob && !t.missing && (!t.artist || !t.album));
    let n = 0;
    for (let i = 0; i < lack.length && i < 40; i++) {
      const t = lack[i];
      const tags = await readTrackTags(t.blob);
      if (!tags) continue;
      let hit = false;
      if (tags.artist && !t.artist) { t.artist = tags.artist.slice(0, 40); hit = true; }
      if (tags.album && !t.album) { t.album = tags.album.slice(0, 40); hit = true; }
      if (tags.title && !t.tag) { t.tag = tags.title.slice(0, 40); hit = true; }
      if (hit) { n++; saveTrack(t); }
    }
    let miss = 0;
    APP.lib.forEach((t) => {
      if (!t.blob && !t.ref && !t.missing) { t.missing = true; miss++; }
    });
    if (n) { renderPlaylist(); hint("启动检查：补全了 " + n + " 首的歌手 / 专辑信息", 3500); }
    else if (miss) hint("启动检查：有 " + miss + " 首歌找不到文件，点「批量重绑」可以接回来", 4500);
  } catch (e) {}
}

/* ===== 快捷入口绑定 ===== */
(function initQuick() {
  const sp = $("#btnSmartPl");
  if (sp) sp.onclick = openSmart;
  const rd = $("#btnRadio");
  if (rd) rd.onclick = startRadio;
  const rb = $("#btnRebindAll");
  if (rb) {
    rb.onclick = () => {
      const miss = APP.lib.filter((t) => t.missing).length;
      hint("选文件时会自动接回同名同大小的歌，现在有 " + miss + " 首需要重绑", 4500);
      if (typeof FREF !== "undefined" && FREF && FREF.pickFolder) pickRefs();
      else scanPicker.click();
    };
  }
  const cs = $("#closeSmart");
  if (cs) cs.onclick = closeSheets;
  renderSh();
})();

/* ===== 定时开始播放（App 在运行时生效） ===== */
const AUTO_KEY = "duet_autoplay_v1";
let AUTO = { on: false, time: "07:00", last: "" };
try { AUTO = Object.assign(AUTO, JSON.parse(localStorage.getItem(AUTO_KEY) || "{}") || {}); } catch (e) {}
function autoSave() { try { localStorage.setItem(AUTO_KEY, JSON.stringify(AUTO)); } catch (e) {} }
function paintAuto() {
  const on = $("#autoPlayOn"), tm = $("#autoPlayTime");
  if (on) on.checked = !!AUTO.on;
  if (tm) tm.value = AUTO.time || "07:00";
}
function autoTick() {
  if (!AUTO.on) return;
  const now = new Date();
  const hh = String(now.getHours()).padStart(2, "0"), mm = String(now.getMinutes()).padStart(2, "0");
  const day = now.getFullYear() + "-" + String(now.getMonth() + 1).padStart(2, "0") + "-" + String(now.getDate()).padStart(2, "0");
  if (hh + ":" + mm !== AUTO.time || AUTO.last === day) return;
  if (!audio.paused) return;
  const favs = APP.lib.filter((t) => t.fav);
  const list = favs.length ? favs : APP.lib;
  if (!list.length) return;
  AUTO.last = day;
  autoSave();
  APP.plTab = "fav";
  syncTabs();
  renderPlaylist();
  selectTrack(list[0].id, true);
  toast("定时播放：开始播" + (favs.length ? "收藏" : "全部音乐"), 3500);
}
(function initAuto() {
  paintAuto();
  const on = $("#autoPlayOn"), tm = $("#autoPlayTime");
  if (on) on.onchange = () => { AUTO.on = on.checked; autoSave(); toast(AUTO.on ? "定时开始已开启" : "定时开始已关闭", 1800); };
  if (tm) tm.onchange = () => { AUTO.time = tm.value || "07:00"; autoSave(); toast("定时开始：" + AUTO.time, 1800); };
  setInterval(autoTick, 20000);
})();
if (UI.chatQuick) {
  UI.chatQuick.querySelectorAll(".chip").forEach((c) => {
    if (c.id === "chatImgBtn") return;   // 发图片单独绑定
    c.onclick = () => {
      if (c.dataset.f) { sendFloatEmoji(c.dataset.f); return; }
      UI.chatInput.value = c.dataset.t || "";
      sendChat();
    };
  });
}
/* v1.12.0：发图片 / 提醒开关 / 长按撤回 */
(function bindChatV12() {
  const imgBtn = $("#chatImgBtn");
  const imgInput = $("#chatImg");
  if (imgBtn && imgInput) {
    imgBtn.onclick = () => { imgInput.value = ""; imgInput.click(); };
    imgInput.onchange = () => {
      const f = imgInput.files && imgInput.files[0];
      imgInput.value = "";
      if (f) sendChatImage(f);
    };
  }
  const vib = $("#chatVibBtn");
  const snd = $("#chatSndBtn");
  chatApplyNotifyUI();
  if (vib) vib.onclick = () => {
    APP.notify.vib = !APP.notify.vib;
    chatNotifySave();
    chatApplyNotifyUI();
    toast(APP.notify.vib ? "新消息震动已开" : "新消息震动已关", 1600);
  };
  if (snd) snd.onclick = () => {
    APP.notify.snd = !APP.notify.snd;
    chatNotifySave();
    chatApplyNotifyUI();
    if (APP.notify.snd) chatBeep();
    toast(APP.notify.snd ? "新消息提示音已开" : "新消息提示音已关", 1600);
  };
  if (UI.chatList) {
    let holdTimer = null;
    let holdEl = null;
    let moved = false;
    /* 点空白 / 滚动聊天列表时收起「撤回」按钮；长按后的那一下 click 不算 */
    document.addEventListener("click", (e) => {
      if (!_recallPop) return;
      if (_recallPop.contains(e.target)) return;
      if (Date.now() - (APP._recallHold || 0) < 600) return;
      hideRecallPop();
    });
    UI.chatList.addEventListener("scroll", hideRecallPop);
    const startHold = (ev) => {
      const el = ev.target.closest(".chatMsg.me");
      if (!el) return;
      const rec = chatById(el.getAttribute("data-id"));
      if (!rec || rec.del) return;
      if (Date.now() - rec.ts > CHAT_RECALL_MS) return;
      holdEl = el;
      moved = false;
      clearTimeout(holdTimer);
      holdTimer = setTimeout(() => { holdTimer = null; if (!moved && holdEl) showRecallPop(holdEl); }, 550);
    };
    const cancelHold = () => { if (holdTimer) { clearTimeout(holdTimer); holdTimer = null; } };
    UI.chatList.addEventListener("touchstart", (e) => {
      if (e.touches && e.touches.length === 1) startHold(e);
    }, { passive: true });
    UI.chatList.addEventListener("touchmove", () => { moved = true; cancelHold(); }, { passive: true });
    UI.chatList.addEventListener("touchend", cancelHold);
    UI.chatList.addEventListener("mousedown", startHold);
    UI.chatList.addEventListener("mousemove", () => { moved = true; cancelHold(); });
    UI.chatList.addEventListener("mouseup", cancelHold);
    UI.chatList.addEventListener("mouseleave", cancelHold);
    UI.chatList.addEventListener("contextmenu", (e) => {
      const el = e.target.closest(".chatMsg.me");
      if (!el) return;
      const rec = chatById(el.getAttribute("data-id"));
      if (rec && !rec.del && Date.now() - rec.ts <= CHAT_RECALL_MS) {
        e.preventDefault();
        showRecallPop(el);
      }
    });
  }
})();
/* 表情面板：默认点一下追加到输入框；打开「飘屏」后点一下直接飘给房间里所有人 */
(function bindChatExtras() {
  const EMOJI = ["😀", "😄", "😁", "😆", "🥰", "😍", "😘", "😂", "🤣", "😅", "😭", "😢",
    "😡", "🤔", "😴", "🥳", "👍", "👌", "✌️", "🙏", "💪", "🎵", "🎶", "❤️", "💔", "🌙",
    "☀️", "🔥", "✨", "🍻"];
  const panel = $("#emojiPanel");
  const btn = $("#chatEmojiBtn");
  if (panel) {
    panel.innerHTML = '<button type="button" class="emojiMode" data-mode="1">🎈 点表情飘屏：关</button>' +
      EMOJI.map((e) => '<button type="button" data-e="' + e + '">' + e + "</button>").join("");
    panel.onclick = (ev) => {
      const mo = ev.target.closest("[data-mode]");
      if (mo) {
        APP.emojiFly = !APP.emojiFly;
        mo.classList.toggle("on", !!APP.emojiFly);
        mo.textContent = "🎈 点表情飘屏：" + (APP.emojiFly ? "开" : "关");
        toast(APP.emojiFly ? "飘屏已开：点表情直接飘给房间里所有人" : "飘屏已关：点表情插入输入框");
        return;
      }
      const b = ev.target.closest("[data-e]");
      if (!b) return;
      const e = b.getAttribute("data-e");
      if (APP.emojiFly) { sendFloatEmoji(e); return; }
      UI.chatInput.value = (UI.chatInput.value || "") + e;
      try { UI.chatInput.focus(); } catch (err) {}
    };
  }
  if (btn && panel) btn.onclick = () => panel.classList.toggle("hidden");
  const bar = $("#chatReplyBar");
  if (bar) $("#chatReplyCancel").onclick = () => clearChatReply();
  if (UI.chatList) {
    UI.chatList.addEventListener("click", (e) => {
      /* 刚长按弹过撤回按钮，别顺手触发引用回复 */
      if (Date.now() - (APP._recallHold || 0) < 500) return;
      const el = e.target.closest(".chatMsg");
      if (!el || el.classList.contains("chatTomb")) return;
      setChatReply({ name: el.getAttribute("data-nm") || "", text: el.getAttribute("data-tx") || "" });
    });
  }
})();

/* 移动网络检测（浏览器只在部分安卓上给 type，拿不到就当作没限制） */
function onCellular() {
  try {
    const c = navigator.connection || navigator.mozConnection || navigator.webkitConnection;
    const t = c && String(c.type || "");
    return !!(t && t !== "wifi" && t !== "ethernet" && t !== "none" && t !== "unknown");
  } catch (e) { return false; }
}
function wifiBlocked() { return !!(SND.wifiOnly && onCellular()); }
function wifiSkipHint(text) {
  const now = Date.now();
  if (now - (APP.wifiHintTs || 0) < 15000) return;
  APP.wifiHintTs = now;
  hint(text, 4000);
}
/* 网络类型变化：从流量切回 Wi-Fi 时，自动补传/继续排队 */
(function watchNetChange() {
  try {
    const c = navigator.connection || navigator.mozConnection || navigator.webkitConnection;
    if (!c || !c.addEventListener) return;
    c.addEventListener("change", () => {
      if (wifiBlocked()) return;
      try { ensureBuffer(); } catch (e) {}
      try { pumpSendQueue(); } catch (e) {}
    });
  } catch (e) {}
})();
/* ============ 音频焦点：别的声音进来时谁说了算 ============
   踩过的坑（v1.37.0 之前）：
   · 压低音量压到 30% 之后，只有在收到「焦点回来了(f=1)」才恢复。可 WebView 自己也在
     抢焦点，系统那条 GAIN 经常发给 Chromium 而不是我们——于是音量永远停在 30%，
     用户的感受就是「来了个通知音，之后声音一直很小」。
   · 别的 App 出声时 WebView 自己会把 <audio> 停掉（不经过我们的监听），
     表现为「莫名其妙就暂停了」，焦点回来也不会自己接上。
   所以这里改成：压低一律限时（最多 4 秒必有兜底恢复），被动暂停一律自己接回去。 */
const AFS = {
  ev: 0, last: 0, lastTs: 0,        // 收到的焦点事件数 / 最近一次
  inCall: false,                     // 通话中不自动续播
  duckTimer: 0, duckAt: 0,           // 压低的兜底计时
  duckSince: 0,                      // 这一轮压低的起点
  duckWait: 0,                       // 短提示的观察窗口（还没压）
  resetTimer: 0,                     // 「重挂输出」计时
  resumeAt: 0, resumeN: 0, resumeWin: 0,  // 被动暂停后的自动续播（节流）
  lastResumeAt: 0,                   // 上次决定接回的时刻（12 秒内不再接，防抖动）
  kicks: 0,                          // 抢回焦点 / 重挂输出的次数
  stealAt: 0, stealN: 0, stealWin: 0, // 抢回节流（1.5 秒一次、30 秒最多 8 次，和原生同规格）
  log: [],                           // 焦点时间线（最近 10 条，诊断用）
};
const DUCK_MUL = 0.55;               // 压低时的倍数（以前 0.3，再叠加 WebView 的 0.2 就几乎听不见了）
APP.duckMul = DUCK_MUL;
const DUCK_MAX_MS = 4000;            // 压低最多持续这么久
/* 短提示观察窗口（1.48.0）：别的 App 放一声通知音/按键音也会发「可压低」，
   以前一律立刻乘 0.55，再叠加 WebView 自己的 0.2 —— 用户听到的就是「叮一下，歌突然变小」。
   现在先等 1.2 秒：短提示在窗口内就结束了，全程一个音量都没改过；超过窗口还在响
   （语音消息、视频）才真的让路。 */
const DUCK_HOLD_MS = 1200;

/* 焦点时间线：哪一类事件、什么时候、我们做了什么。诊断面板直接显示最近几条，
   以后「到底是系统的 GAIN 没送到、还是我们压了没恢复」不用再猜。 */
function afLog(kind, f, note) {
  AFS.log.push({ t: Date.now(), kind: kind, f: Number(f) || 0, note: note || "" });
  if (AFS.log.length > 10) AFS.log.shift();
}

function afRequest() {
  if (!AF || !SND.on) return;
  try {
    const r = AF.request({ hold: SND.notice === "hold" });
    if (r && r.catch) r.catch(() => {});
  } catch (e) {}
}
function afRelease() {
  if (!AF) return;
  try { const r = AF.release(); if (r && r.catch) r.catch(() => {}); } catch (e) {}
}
/* 只切换独占开关：用户改设置立刻生效，不用等下次播放 */
function afSetHold() {
  if (!AF || !AF.setHold) return;
  try { AF.setHold({ hold: SND.on && SND.notice === "hold" }); } catch (e) {}
}
function afReassert() {
  if (!AF || !SND.on) return;
  /* 节流：对方连着响（短视频、连续消息）时不能每秒抢一次，
     否则两边来回打断，听感就是「一下响一下小」。
     600ms 一次、30 秒最多 12 次：足够跟上「对方每 0.7 秒要一次」的节奏，又不会打成乒乓球。 */
  const now = Date.now();
  if (now - AFS.stealAt < 600) return;
  if (now - AFS.stealWin > 30000) { AFS.stealWin = now; AFS.stealN = 0; }
  if (AFS.stealN >= 12) return;
  AFS.stealN++;
  AFS.stealAt = now;
  AFS.kicks++;                     /* 诊断里的「抢回 N 次」从这里来（armOutputReset 已停用） */
  try { const r = AF.reassert(); if (r && r.catch) r.catch(() => {}); } catch (e) {}
  afLog("抢回", -3, "第 " + AFS.kicks + " 次");
  /* 抢回到底有没有生效，以前完全看不见：WebView 也在抢焦点，系统的 GAIN 经常只发一边。
     800ms 后还没收到 GAIN 就记一笔，下次「一概不打断还是变小」能直接从时间线看出来。 */
  const ts = Date.now();
  setTimeout(() => {
    if (AFS.lastTs > ts && AFS.last === 1) afLog("抢回成功", 1, "GAIN 已回");
    else if (AFS.last !== 1) afLog("抢回未生效", AFS.last, "对方仍持有焦点");
  }, 800);
}

function focusUnduck() {
  if (AFS.duckTimer) { clearInterval(AFS.duckTimer); AFS.duckTimer = 0; }
  if (AFS.duckWait) { clearTimeout(AFS.duckWait); AFS.duckWait = 0; }
  if (APP.duck) {
    APP.duck = false;
    applyVol();
    afLog("恢复", 1, "压了 " + Math.max(0, Date.now() - AFS.duckSince) + "ms");
  }
  AFS.duckSince = 0;
}
/* 真的压低：只在「对方已经响了一会儿」之后才调（见 DUCK_HOLD_MS） */
function focusDuck() {
  if (AFS.duckWait) { clearTimeout(AFS.duckWait); AFS.duckWait = 0; }
  APP.duck = true;
  applyVol();
  AUD_STAT.afDuck = (AUD_STAT.afDuck || 0) + 1;
  AFS.duckAt = Date.now();
  AFS.duckSince = Date.now();
  if (AFS.duckTimer) clearInterval(AFS.duckTimer);
  /* 兜底必须用原生定时器：页面 setTimeout 熄屏后被系统节流，
     以前出现过「压下去之后一直不恢复」，就是这条兜底没跑。 */
  AFS.duckTimer = setIntervalNative(() => {
    if (!APP.duck) { clearInterval(AFS.duckTimer); AFS.duckTimer = 0; return; }
    if (Date.now() - AFS.duckSince >= DUCK_MAX_MS) {
      clearInterval(AFS.duckTimer);
      AFS.duckTimer = 0;
      focusUnduck();
    }
  }, 500);
  afLog("压低", -3, "已持续超过 " + DUCK_HOLD_MS + "ms");
}
/* 短提示先不压：等一个观察窗口，对方结束了就一辈子不压 */
function focusDuckSoon() {
  if (APP.duck || AFS.duckWait) return;
  AFS.duckSince = Date.now();
  AFS.duckWait = setTimeout(() => {
    AFS.duckWait = 0;
    if (!APP.wantPlaying || audio.paused) return;   // 期间已经停了，没必要再压
    focusDuck();
  }, DUCK_HOLD_MS);
  afLog("短提示", -3, "先不压，观察 " + DUCK_HOLD_MS + "ms");
}

/* 「重挂输出」（1.39.0 停用）
   v1.37.0 曾用它逼 WebView 重新申请焦点、复位它自己压上去的 0.2 倍音量。
   代价是每次都要 pause→60ms→play，听感就是「歌突然停一下又响」；而别的 App 每出一次声
   就触发一次，几个通知叠在一起就变成「播-停-播-停」的抖动——用户直接听不下去。
   复位 WebView 内部音量倍数的收益，远不值这个中断。真正被压到听不见时，用户按一下暂停再
   播放即可，那是用户自己控制、无感的操作。函数保留成空壳，旧调用点不至于报错。 */
function armOutputReset(ms) {
  if (APP._armResetWarned) return;
  APP._armResetWarned = true;
  try { DIAG.push("音频", "跳过重挂输出（会产生可听见的停顿，1.39.0 起不再这么做）"); } catch (e) {}
}

/* 被系统夺走焦点：allowResume 决定焦点还回来时要不要自己续播 */
function focusPause(allowResume, isCall) {
  APP.focusWasPlaying = !audio.paused || !!APP.wantPlaying;
  APP.focusResume = !!allowResume;
  if (!APP.focusWasPlaying) return;
  /* 暂停/失去焦点：把「观察窗口」和已压低的音量一起撤掉。
     不撤的话 1.2 秒后还会补一次压低，续播时就一直是小声的。 */
  if (AFS.duckWait) { clearTimeout(AFS.duckWait); AFS.duckWait = 0; }
  if (APP.duck) focusUnduck();
  APP.wantPlaying = false;
  try { audio.pause(); } catch (e) {}
  hint(isCall ? "来电了，已暂停；挂掉后自动接着播" : "别的应用占了声音，已暂停", 4000);
  /* 暂停要同步给对方，否则对方一直在唱，看着像设置没生效 */
  setTimeout(onLocalAction, 60);
}
function focusResumeBack() {
  if (!APP.focusWasPlaying) return;
  APP.focusWasPlaying = false;
  if (APP.focusResume) {
    APP.wantPlaying = true;
    playSafe();
    hint("声音回来了，继续播放", 3000);
    /* 续播同样要广播，双方才能对齐 */
    setTimeout(onLocalAction, 80);
  }
}
function onAudioFocus(a) {
  if (!SND.on) return;
  const f = Number(a && a.focus);
  const isCall = !!(a && a.call);
  AFS.ev++;
  AFS.last = f;
  AFS.lastTs = Date.now();
  if (isCall && f !== 1) AFS.inCall = true;
  if (f === 1) AFS.inCall = false;
  AUD_STAT.afEv = AFS.ev;
  AUD_STAT.afLast = f;
  const pol = isCall ? SND.call : SND.notice;
  const FNAME = { 1: "GAIN", "-1": "LOSS", "-2": "LOSS_TRANSIENT", "-3": "CAN_DUCK" };
  if (AFS.log.length === 0 || AFS.log[AFS.log.length - 1].f !== f) {
    afLog("收到", f, (FNAME[f] || f) + (isCall ? " · 通话" : "") + " · " + pol);
  }
  if (f === 1) {                                                      // 焦点回来了
    focusUnduck();
    focusResumeBack();
    return;
  }
  if (f === -3) {                                                     // 短时、可压低
    /* 独占：只让原生把焦点抢回来，绝不碰 audio（碰一下就是一次可听见的停顿） */
    if (pol === "hold") { afReassert(); return; }
    if (pol === "ignore") return;                                      // 不处理：什么都不做
    /* 压低：先等 1.2 秒。别家放一声通知音/按键音也走这条路，
       以前立刻压 → 用户听到「叮一下歌就变小」；短提示在窗口内就结束了，一个音量都不用改。 */
    if (!isCall && pol === "duck") { focusDuckSoon(); return; }
    focusPause(pol === "resume" || pol === "pause", isCall);
    return;
  }
  if (f === -2 || f === -1) {                                         // 彻底/临时被夺走
    if (pol === "hold") { afReassert(); return; }
    if (pol === "ignore") return;
    if (pol === "duck") { focusDuck(); return; }
    focusPause(pol === "resume" || pol === "pause", isCall);
  }
}

/* ===== 被动暂停后自己接回去 =====
   WebView 因为焦点被抢/系统回收音频管线，会直接把 <audio> 停掉，这条路不经过我们的监听。
   只要「本来就该在播」（wantPlaying 还是 true）却又变成暂停，就说明不是用户按的，
   260ms 后接回去。但两次接回之间至少隔 12 秒、每 60 秒最多 3 次：
   外部要是持续压制，接得越勤就越像「播-停-播-停」，宁可停在暂停态让用户点一下。 */
AUD_STAT.afPause = 0;
AUD_STAT.afResume = 0;
AUD_STAT.afGiveUp = 0;          // 因为「刚接过又被打断」而放手的次数
AUD_STAT.afEv = 0;
AUD_STAT.afLast = 0;
audio.addEventListener("pause", () => {
  if (APP.wantPlaying !== true || audio.ended || !audio.src) return;
  if (AFS.inCall) return;                                   // 通话中不自己开
  if (Date.now() - (APP._loadTs || 0) < 1200) return;        // 刚换源，pause 是换源带来的
  const now = Date.now();
  /* 抖动熔断（1.39.0）：刚接回又被暂停，说明外面有人在反复抢/系统在持续压制，
     这时候再接就是「播-停-播-停」。12 秒内只接一次，宁可停在暂停态让用户点一下。 */
  if (AFS.lastResumeAt && now - AFS.lastResumeAt < 12000) {
    AUD_STAT.afGiveUp = (AUD_STAT.afGiveUp || 0) + 1;
    if (AUD_STAT.afGiveUp <= 3) DIAG.push("音频", "又被暂停，12 秒内已接回过，先不接（避免抖动）");
    return;
  }
  if (now - AFS.resumeWin > 60000) { AFS.resumeWin = now; AFS.resumeN = 0; }
  if (AFS.resumeN >= 3) return;
  AFS.resumeN++;
  AFS.lastResumeAt = now;
  AUD_STAT.afPause++;
  if (AUD_STAT.afPause <= 10) DIAG.push("音频", "被外部暂停（第 " + AUD_STAT.afPause + " 次），准备接回");
  setTimeout(() => {
    if (APP.wantPlaying !== true || !audio.paused || audio.ended || !audio.src) return;
    AUD_STAT.afResume++;
    DIAG.push("音频", "自动接回播放（累计 " + AUD_STAT.afResume + " 次）");
    try { playSafe(); } catch (e) {}
    if (SND.notice === "hold") afReassert();
  }, 260);
});
/* 稳定播放 20 秒后，把「互抢」的计数清零：正常听歌不该被这个上限卡住 */
audio.addEventListener("playing", () => {
  setTimeout(() => {
    if (!audio.paused) { AFS.resumeN = 0; AFS.resumeWin = 0; }
  }, 20000);
});
function renderSound() {
  if (!UI.sheetSound) return;
  /* 房间内打开设置时给一行提示：说明只盖一层抽屉，连接和播放都不受影响 */
  const dt = $("#sndDuetTip");
  if (dt) dt.classList.toggle("hidden", !(APP.mode === "duet" && !!APP.room));
  const mark = (box, v) => {
    if (!box) return;
    box.querySelectorAll(".chip").forEach((c) => c.classList.toggle("on", c.dataset.v === v));
    box.style.opacity = SND.on ? 1 : 0.4;
    box.style.pointerEvents = SND.on ? "auto" : "none";
  };
  if (UI.sndOn) UI.sndOn.checked = !!SND.on;
  if (UI.sndWifiOnly) UI.sndWifiOnly.checked = !!SND.wifiOnly;
  mark(UI.sndCall, SND.call);
  mark(UI.sndNotice, SND.notice);
  renderStore();
}

/* 「手机存储」只在安卓 App 里出现：显示 App 还压着多少音频副本 */
function renderDupInfo() {
  const el = $("#dupDesc");
  if (!el) return;
  const n = dupGroups().dup.length;
  el.textContent = n ? "有 " + n + " 首重复（同名同大小），可合并成一条" : "没有重复歌曲";
}
function renderStore() {
  renderDupInfo();
  refreshFillInfo();
  storageOverview();
  const recvBox = $("#recvBox");
  const r = recvInfo();
  if (recvBox) {
    recvBox.classList.toggle("hidden", !r.n);
    const rd = $("#recvDesc");
    if (rd) rd.textContent = r.n ? "有 " + r.n + " 首（约 " + fmtSize(r.bytes) + "），可清理" : "—";
  }
  const box = $("#storeBox");
  if (!box || !FREF) return;
  box.classList.remove("hidden");
  const c = copiesInfo();
  const d = $("#storeDesc");
  if (d) {
    d.textContent = c.n
      ? "还存着 " + c.n + " 首（约 " + fmtSize(c.bytes) + "），点「释放」腾空间"
      : "没有副本：歌曲只在手机原处占一份";
  }
  const b = $("#btnFree");
  if (b) b.style.display = c.n ? "" : "none";
  const refs = refTracks();
  const miss = refs.filter((t) => t.missing).length;
  const cd = $("#checkDesc");
  if (cd) cd.textContent = refs.length
    ? "共 " + refs.length + " 首引用" + (miss ? "，" + miss + " 首失效，重新选文件可接回" : "，都能正常读取")
    : "没有引用模式的歌";
  const cb = $("#btnCheck");
  if (cb) cb.style.display = refs.length ? "" : "none";
  coversInfo().then((ci) => {
    const cd2 = $("#coverDesc");
    if (cd2) cd2.textContent = ci.n ? "缓存了 " + ci.n + " 张（约 " + fmtSize(ci.bytes) + "）" : "没有封面缓存";
    const ccb = $("#btnCleanCovers");
    if (ccb) ccb.style.display = ci.n ? "" : "none";
  });
}

/* v1.14.0 存储用量总览：localStorage / IndexedDB / 副本 / 封面 / 接收缓存 */
function storageOverview() {
  let lsBytes = 0, lsKeys = 0;
  try {
    for (let i = 0; i < localStorage.length; i++) {
      const k = localStorage.key(i) || "";
      const v = localStorage.getItem(k) || "";
      lsBytes += (k.length + v.length) * 2;
      lsKeys++;
    }
  } catch (e) {}
  const lsEl = $("#stoLS");
  if (lsEl) lsEl.textContent = lsKeys ? fmtSize(lsBytes) + " · " + lsKeys + " 项" : "没有数据";

  const c = copiesInfo();
  const r = recvInfo();
  const localSum = c.bytes + r.bytes;
  const aEl = $("#stoAudio"), rEl = $("#stoRecv"), idbEl = $("#stoIDB");
  if (aEl) aEl.textContent = c.n ? fmtSize(c.bytes) + " · " + c.n + " 首" : "无";
  if (rEl) rEl.textContent = r.n ? fmtSize(r.bytes) + " · " + r.n + " 首" : "无";

  coversInfo().then((ci) => {
    const cEl = $("#stoCover");
    if (cEl) cEl.textContent = ci.n ? fmtSize(ci.bytes) + " · " + ci.n + " 张" : "无";
    const sum = localSum + ci.bytes;
    const paint = (usage, quota) => {
      if (idbEl) idbEl.textContent = fmtSize(usage) + (quota ? " / " + fmtSize(quota) : "");
      const bar = $("#stoBar");
      if (bar) bar.style.width = quota > 0 ? Math.min(100, Math.max(1, (usage / quota) * 100)).toFixed(1) + "%" : "0%";
      const hintEl = $("#stoHint");
      if (hintEl) hintEl.textContent = quota
        ? "浏览器给这个应用的空间约 " + fmtSize(quota) + "，当前用掉 " + ((usage / quota) * 100).toFixed(1) + "%。"
        : "当前已用约 " + fmtSize(usage) + "。";
    };
    if (navigator.storage && navigator.storage.estimate) {
      navigator.storage.estimate().then((est) => {
        paint(Number(est && est.usage) || sum, Number(est && est.quota) || 0);
      }).catch(() => paint(sum, 0));
    } else {
      paint(sum, 0);
    }
  });
}

async function cleanAllCache() {
  const ci = await coversInfo();
  const r = recvInfo();
  if (!ci.n && !r.n) { hint("没有可清理的缓存", 3000); return; }
  if (!confirm("清理封面缓存" + (ci.n ? "（" + ci.n + " 张）" : "") +
    (r.n ? "和接收缓存（" + r.n + " 首）" : "") + "？不会删除你的歌曲文件。")) return;
  await cleanCovers();
  const n = r.n ? await cleanRecvNow() : 0;
  renderStore();
  hint("已清理封面" + (ci.n ? " " + ci.n + " 张" : "") + (n ? "、接收缓存 " + n + " 首" : ""), 4000);
}
if ($("#btnCleanAll")) $("#btnCleanAll").onclick = cleanAllCache;

/* ===================== v1.17.0 数据备份 / 恢复 / 清空 ===================== */
const BK_PREFIX = "duet_";
/* 是否正处在「一起听」房间里。「恢复备份 / 清空数据」都要整页重新加载，
   在房间里做等于把连接和队列一起丢掉，而且不可逆 —— 直接拦下来，让用户先退房。 */
function inDuetRoom() { return APP.mode === "duet" && !!APP.room; }
function backupCollect() {
  const data = Object.create(null);
  let bytes = 0;
  try {
    for (let i = 0; i < localStorage.length; i++) {
      const k = localStorage.key(i) || "";
      if (k.indexOf(BK_PREFIX) !== 0) continue;
      const v = localStorage.getItem(k) || "";
      data[k] = v;
      bytes += (k.length + v.length) * 2;
    }
  } catch (e) {}
  return { data: data, bytes: bytes, n: Object.keys(data).length };
}
function exportBackup() {
  const c = backupCollect();
  if (!c.n) { toast("还没有可以备份的数据"); return; }
  const payload = {
    app: "duet-listen", type: "backup", schema: 1, version: 1,
    appVer: APP_VER, time: Date.now(), data: c.data,
  };
  const text = JSON.stringify(payload);
  let bytes = text.length * 2;
  try { bytes = new Blob([text]).size; } catch (e) {}
  const mb = bytes / 1048576;
  if (mb > 4 && !confirm("备份约 " + mb.toFixed(1) + " MB，主要是聊天图片。\n恢复时会慢一些，建议先清理聊天图片。仍然继续？")) return;
  if (saveTextFile("一起听-备份-" + plsStamp() + ".json", text)) {
    toast("已备份 " + c.n + " 项（约 " + fmtSize(c.bytes) + "）");
  }
}
const bkRestorePicker = document.createElement("input");
bkRestorePicker.type = "file";
bkRestorePicker.accept = ".json,application/json";
bkRestorePicker.style.display = "none";
document.body.appendChild(bkRestorePicker);
function restoreBackupAsk() {
  if (inDuetRoom()) {
    toast("正在一起听：恢复备份要重新加载页面，会把房间断掉。先退出一起听再来。", 4200);
    return;
  }
  bkRestorePicker.value = "";
  bkRestorePicker.click();
}
bkRestorePicker.onchange = async () => {
  const f = bkRestorePicker.files && bkRestorePicker.files[0];
  if (!f) return;
  try {
    const obj = JSON.parse(await readFileText(f));
    if (!obj || obj.type !== "backup" || !obj.data || typeof obj.data !== "object") throw new Error("bad");
    const keys = Object.keys(obj.data).filter((k) => k.indexOf(BK_PREFIX) === 0 && typeof obj.data[k] === "string");
    if (!keys.length) throw new Error("empty");
    if (!confirm("恢复备份会覆盖当前的设置、歌单和聊天记录（共 " + keys.length + " 项），继续？")) return;
    let ok = 0;
    keys.forEach((k) => {
      try { localStorage.setItem(k, obj.data[k]); ok++; } catch (e) {}
    });
    toast("已恢复 " + ok + " 项，正在重新加载…", 2500);
    setTimeout(() => { try { location.reload(); } catch (e) {} }, 800);
  } catch (e) {
    toast("恢复失败：文件不是一起听导出的备份", 3500);
  }
};
function wipeAllData() {
  if (inDuetRoom()) {
    toast("正在一起听：清空数据会重新加载页面、把房间断掉。先退出一起听再来。", 4200);
    return;
  }
  if (!confirm("清空全部数据？\n曲库、歌单、聊天、设置、封面和接收缓存都会被删除，回到刚安装的状态。\n手机里原来的音乐文件不会被删。")) return;
  if (!confirm("再确认一次：清空后无法恢复，建议先「备份到文件」。")) return;
  APP.wantPlaying = false;
  try { audio.pause(); } catch (e) {}
  try {
    const ks = [];
    for (let i = 0; i < localStorage.length; i++) {
      const k = localStorage.key(i) || "";
      if (k.indexOf(BK_PREFIX) === 0) ks.push(k);
    }
    ks.forEach((k) => { try { localStorage.removeItem(k); } catch (e) {} });
  } catch (e) {}
  hint("正在清空数据…", 4000);
  let done = false;
  const finish = () => {
    if (done) return;
    done = true;
    try { location.reload(); } catch (e) {}
  };
  try {
    if (_dbP) _dbP.then((db) => { try { db.close(); } catch (e) {} }).catch(() => {});
    const rq = indexedDB.deleteDatabase("duetlisten");
    rq.onsuccess = finish;
    rq.onerror = finish;
    rq.onblocked = () => setTimeout(finish, 300);
    setTimeout(finish, 1500);
  } catch (e) { finish(); }
}
if ($("#btnBackup")) $("#btnBackup").onclick = exportBackup;
if ($("#btnRestore")) $("#btnRestore").onclick = restoreBackupAsk;
if ($("#btnWipe")) $("#btnWipe").onclick = wipeAllData;

if ($("#btnFree")) $("#btnFree").onclick = () => { freeLocalCopies().then(renderStore); };
if ($("#btnCleanCovers")) $("#btnCleanCovers").onclick = () => {
  cleanCovers().then(() => { toast("封面缓存已清理，下次打开会重新获取", 1800); renderStore(); });
};
if ($("#btnCheck")) $("#btnCheck").onclick = checkRefs;
if ($("#btnCleanRecv")) $("#btnCleanRecv").onclick = cleanRecvCache;
if (UI.btnResume) UI.btnResume.onclick = () => { resumeLast(); };
/* ===== 歌曲信息（长按歌单行 / 右键） ===== */
function trackBlobSize(t) {
  if (!t) return 0;
  if (t.blob && t.blob.size) return t.blob.size;
  if (t.file && t.file.size) return t.file.size;
  return 0;
}
function openTrackInfo(id) {
  const t = findTrack(id) || findInQueue(id) || APP.lib.find((x) => x.id === id);
  if (!t || !UI.infoBody) return;
  const kind = t.blob ? (t.blob.type || "本地副本") : t.file ? "引用原文件" : t.peerId ? "对方传入" : "未知";
  const size = trackBlobSize(t);
  const rows = [
    ["歌名", t.name || "—"],
    ["歌手", t.artist || "—"],
    ["专辑", t.album || "—"],
    ["封面信息", t.coverArtist || "—"],
    ["时长", fmtTime(Number(t.dur) || 0)],
    ["文件大小", size ? fmtSize(size) : "—"],
    ["来源", kind],
    ["归属", t.peerId ? "对方" : "本机"],
    ["歌词", Array.isArray(t.lrc) && t.lrc.length ? t.lrc.length + " 行" : "没有"],
    ["收藏", t.fav ? "是" : "否"],
    ["标签", t.tag || "—"],
    ["备注", t.note || "—"],
    ["最近听过", APP.played[trackKey(t)] ? new Date(APP.played[trackKey(t)]).toLocaleString() : "还没听过"],
    ["本机状态", t.missing || !(t.url || t.ref || t.blob) ? "需要重新选文件或等对方传" : "可播放"],
  ];
  APP.infoId = t.id;
  UI.infoBody.innerHTML =
    '<div class="infoHead"><div class="infoCover">' + (t.coverArt ? '<img src="' + t.coverArt + '" alt="">' : "♪") + "</div>" +
    '<div style="min-width:0"><div class="songName">' + esc(t.name || "—") + "</div>" +
    '<div class="songArtist">' + esc(t.artist || t.coverArtist || "") + "</div></div></div>" +
    '<div class="infoRows">' + rows.map((r) =>
      '<div class="infoRow"><span>' + r[0] + "</span><b>" + esc(String(r[1])) + "</b></div>").join("") + "</div>" +
    '<div class="infoActs">' +
      '<button class="topBtn" data-iact="played">' + (isPlayed(t) ? "标成未听" : "标成已听") + "</button>" +
      '<button class="topBtn" data-iact="meta">✎ 歌手 / 专辑</button>' +
      '<button class="topBtn" data-iact="tag">🏷 标签</button>' +
      '<button class="topBtn" data-iact="note">🗒 备注</button>' +
    "</div>";
  openSheet("info");
}
if (UI.infoBody) UI.infoBody.addEventListener("click", (e) => {
  const b = e.target.closest("[data-iact]");
  if (!b || !APP.infoId) return;
  const act = b.getAttribute("data-iact");
  if (act === "played") togglePlayed(APP.infoId);
  else if (act === "meta") editTrackInfo(APP.infoId);
  else if (act === "tag") editTrackTag(APP.infoId);
  else if (act === "note") editTrackNote(APP.infoId);
  openTrackInfo(APP.infoId);
});
if (UI.playlist) {
  let lpTimer = null;
  const cancelLp = () => { if (lpTimer) { clearTimeout(lpTimer); lpTimer = null; } };
  UI.playlist.addEventListener("touchstart", (e) => {
    if (selOn() || APP.reorder) return;
    const row = e.target.closest(".plItem");
    if (!row) return;
    const id = row.getAttribute("data-id");
    lpTimer = setTimeout(() => {
      lpTimer = null;
      APP._lpFired = true;
      openTrackInfo(id);
    }, 520);
  }, { passive: true });
  UI.playlist.addEventListener("touchmove", cancelLp, { passive: true });
  UI.playlist.addEventListener("touchend", cancelLp);
  UI.playlist.addEventListener("touchcancel", cancelLp);
  UI.playlist.addEventListener("contextmenu", (e) => {
    const row = e.target.closest(".plItem");
    if (!row) return;
    e.preventDefault();
    openTrackInfo(row.getAttribute("data-id"));
  });
}
if ($("#closeInfo")) $("#closeInfo").onclick = closeSheets;
/* ===== 一键对齐对方进度 ===== */
function alignToPeer() {
  const b = APP.remoteBase;
  if (!b || !b.playing) { toast("现在没有对方的播放进度可对齐", 2000); return; }
  if (!audio.src || !isFinite(audio.duration) || audio.duration <= 0) { toast("还没有在播放的歌", 2000); return; }
  const target = b.pos + (Date.now() - b.ts) / 1000 * effectiveSpeed();
  APP.localIntentTs = Date.now();
  audio.currentTime = Math.max(0, Math.min(audio.duration, target));
  if (audio.paused) audio.play().catch(() => {});
  UI.lagVal.textContent = "0ms";
  toast("已对齐到对方的位置", 1600);
}
if (UI.btnAlignLag) UI.btnAlignLag.onclick = alignToPeer;
if (UI.btnPeerSync) UI.btnPeerSync.onclick = alignToPeer;
/* ===== v1.13.0 外观自定义（字号 / 强调色 / 密度 / 触感 / 快捷入口 / 定时主题 / 封面） ===== */
const LOOK_KEY = "duet_ui_v1";
const LOOK_DEFAULT = {
  font: "m", accent: "default", accentCustom: "#5b8cff", density: "std",
  haptic: { on: true, longPress: true, switchSong: true, action: true },
  quick: ["add"],
  autoTheme: { on: false, from: "19:00", to: "07:00" },
  cover: "round",
};
const LOOK = (function () {
  const d = JSON.parse(JSON.stringify(LOOK_DEFAULT));
  let o = {};
  try { o = JSON.parse(localStorage.getItem(LOOK_KEY) || "{}") || {}; } catch (e) {}
  Object.keys(d).forEach((k) => {
    if (o[k] === undefined || o[k] === null) return;
    if (k === "haptic" || k === "autoTheme") {
      if (typeof o[k] === "object") Object.keys(d[k]).forEach((kk) => {
        if (o[k][kk] !== undefined && o[k][kk] !== null) d[k][kk] = o[k][kk];
      });
    } else if (k === "quick") {
      if (Array.isArray(o[k])) d.quick = o[k].slice();
    } else d[k] = o[k];
  });
  return d;
})();
const ACCENTS = {
  blue: { c: "#5b8cff", c2: "#8a6bff" },
  purple: { c: "#a06bff", c2: "#c86bff" },
  pink: { c: "#ff6b9d", c2: "#ff8a6b" },
  green: { c: "#2fbf71", c2: "#5b8cff" },
  orange: { c: "#ff9a3c", c2: "#ff6b6b" },
};
const QUICK_DEFS = {
  add: { label: "＋ 添加", run() { const b = $("#btnAddSongsMain"); if (b) b.click(); } },
  lrc: { label: "加歌词", run() { const b = $("#btnLrc"); if (b) b.click(); } },
  find: { label: "找歌词", run() { const b = $("#btnLrcAuto"); if (b) b.click(); } },
  fill: { label: "整单补全", run() { const b = $("#btnFillAll2"); if (b) b.click(); } },
  list: { label: "☰ 歌单", run() { const b = $("#btnOpenList"); if (b) b.click(); } },
  chat: { label: "消息", run() { const b = $("#btnOpenChat"); if (b) b.click(); } },
  card: { label: "分享卡片", run() { openShareCard(); } },
};
function hexRgb(h) {
  const s = String(h || "").replace("#", "");
  const v = s.length === 3 ? s.split("").map((x) => x + x).join("") : s;
  const n = parseInt(v, 16) || 0;
  return { r: (n >> 16) & 255, g: (n >> 8) & 255, b: n & 255 };
}
function lightenHex(hex, amt) {
  const c = hexRgb(hex);
  const f = (x) => Math.round(x + (255 - x) * amt);
  return "#" + [f(c.r), f(c.g), f(c.b)].map((x) => x.toString(16).padStart(2, "0")).join("");
}
function lookAccent() {
  if (LOOK.accent === "custom") {
    const c = LOOK.accentCustom || "#5b8cff";
    const rgb = hexRgb(c);
    return { c, c2: lightenHex(c, .25), rgb: rgb.r + "," + rgb.g + "," + rgb.b };
  }
  const a = ACCENTS[LOOK.accent];
  if (!a) return null;
  const rgb = hexRgb(a.c);
  return { c: a.c, c2: a.c2, rgb: rgb.r + "," + rgb.g + "," + rgb.b };
}
function lookSave() { try { localStorage.setItem(LOOK_KEY, JSON.stringify(LOOK)); } catch (e) {} }
function lookAutoDark() {
  if (!LOOK.autoTheme.on) return null;
  const sm = (v) => { const p = String(v || "").split(":"); return (Number(p[0]) || 0) * 60 + (Number(p[1]) || 0); };
  const now = new Date();
  const cur = now.getHours() * 60 + now.getMinutes();
  const f = sm(LOOK.autoTheme.from), t = sm(LOOK.autoTheme.to);
  return f <= t ? (cur >= f && cur < t) : (cur >= f || cur < t);
}
function haptic(kind) {
  const h = LOOK.haptic || {};
  if (!h.on) return;
  if (kind === "longPress" && !h.longPress) return;
  if (kind === "switch" && !h.switchSong) return;
  if (kind === "action" && !h.action) return;
  try { if (navigator.vibrate) navigator.vibrate(kind === "longPress" ? 18 : 12); } catch (e) {}
}
function quickIdsForMode() {
  const seen = new Set();
  return (LOOK.quick || []).filter((id) => {
    if (!QUICK_DEFS[id] || seen.has(id)) return false;   // 老存档里可能残留已下线的 id
    if (id === "chat" && APP.mode !== "duet") return false;
    seen.add(id);
    return true;
  });
}
function renderQuickBar() {
  const bar = $("#quickBar");
  if (!bar) return;
  let ids = [];
  try { ids = quickIdsForMode(); } catch (e) { return; }
  bar.innerHTML = "";
  ids.forEach((id) => {
    const d = QUICK_DEFS[id];
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "chip";
    btn.setAttribute("data-q", id);
    btn.textContent = d.label;
    btn.onclick = () => { haptic("action"); d.run(); };
    bar.appendChild(btn);
  });
  bar.classList.toggle("hidden", !ids.length);
}
function lookChipSet(box, v) {
  if (!box) return;
  box.querySelectorAll(".chip").forEach((c) => c.classList.toggle("on", c.dataset.v === v));
}
function renderQuickEdit() {
  const box = $("#quickEdit");
  if (!box) return;
  const order = (LOOK.quick || []).filter((id) => QUICK_DEFS[id]);
  Object.keys(QUICK_DEFS).forEach((id) => { if (order.indexOf(id) < 0) order.push(id); });
  box.innerHTML = "";
  order.forEach((id) => {
    const on = (LOOK.quick || []).indexOf(id) >= 0;
    const row = document.createElement("div");
    row.className = "lookItem" + (on ? "" : " off");
    row.setAttribute("data-id", id);
    const cb = document.createElement("input");
    cb.type = "checkbox";
    cb.checked = on;
    cb.style.cssText = "flex:none;width:18px;height:18px;accent-color:var(--accent)";
    const nm = document.createElement("span");
    nm.className = "lookName";
    nm.textContent = QUICK_DEFS[id].label;
    const up = document.createElement("button");
    up.type = "button"; up.className = "miniBtn"; up.textContent = "↑";
    const dn = document.createElement("button");
    dn.type = "button"; dn.className = "miniBtn"; dn.textContent = "↓";
    const idx = (LOOK.quick || []).indexOf(id);
    up.disabled = !on || idx <= 0;
    dn.disabled = !on || idx < 0 || idx >= LOOK.quick.length - 1;
    row.appendChild(cb); row.appendChild(nm); row.appendChild(up); row.appendChild(dn);
    box.appendChild(row);
  });
}
function renderLook() {
  if (!document.getElementById("sheetLook")) return;
  lookChipSet($("#fontChips"), LOOK.font);
  lookChipSet($("#accentChips"), LOOK.accent);
  lookChipSet($("#densityChips"), LOOK.density);
  lookChipSet($("#coverChips"), LOOK.cover);
  const ac = $("#accentColor");
  if (ac) ac.value = LOOK.accentCustom || "#5b8cff";
  const on = $("#autoThemeOn");
  if (on) on.checked = !!LOOK.autoTheme.on;
  const f = $("#themeFrom"), t = $("#themeTo");
  if (f) f.value = LOOK.autoTheme.from || "19:00";
  if (t) t.value = LOOK.autoTheme.to || "07:00";
  const st = $("#autoThemeState");
  if (st) {
    if (!LOOK.autoTheme.on) st.textContent = "未开启：使用上面手动选择的主题";
    else st.textContent = "已开启：" + LOOK.autoTheme.from + "–" + LOOK.autoTheme.to + " 为深色，其余时间浅色；现在是" + (lookAutoDark() ? "深色" : "浅色");
  }
  const hc = $("#hapChips");
  if (hc) hc.querySelectorAll(".chip").forEach((c) => {
    c.classList.toggle("on", !!LOOK.haptic[c.dataset.v]);
    c.style.opacity = LOOK.haptic.on ? 1 : .4;
    c.style.pointerEvents = LOOK.haptic.on ? "auto" : "none";
  });
  const ho = $("#hapOn");
  if (ho) ho.checked = !!LOOK.haptic.on;
  renderQuickEdit();
}
function lookApply() {
  const b = document.body;
  b.classList.toggle("fs-small", LOOK.font === "s");
  b.classList.toggle("fs-large", LOOK.font === "l");
  b.classList.toggle("fs-xlarge", LOOK.font === "xl");
  b.classList.toggle("dn-compact", LOOK.density === "compact");
  b.classList.toggle("dn-loose", LOOK.density === "loose");
  b.classList.remove("cv-square", "cv-round", "cv-circle", "cv-vinyl");
  b.classList.add("cv-" + (["square", "circle", "vinyl"].indexOf(LOOK.cover) >= 0 ? LOOK.cover : "round"));
  const a = lookAccent();
  if (!a) {
    b.style.removeProperty("--accent");
    b.style.removeProperty("--accent2");
    b.style.removeProperty("--accentRgb");
  } else {
    b.style.setProperty("--accent", a.c);
    b.style.setProperty("--accent2", a.c2);
    b.style.setProperty("--accentRgb", a.rgb);
  }
  THEME.apply();
  /* 开了动态配色就用封面取到的色覆盖上面的强调色 */
  try { applyDynColor(); } catch (e) {}
  renderQuickBar();
  renderLook();
}
function bindLookChips(sel, key) {
  const box = $(sel);
  if (!box) return;
  box.querySelectorAll(".chip").forEach((c) => {
    c.onclick = () => {
      LOOK[key] = c.dataset.v;
      haptic("action");
      lookSave();
      lookApply();
    };
  });
}
bindLookChips("#fontChips", "font");
bindLookChips("#accentChips", "accent");
bindLookChips("#densityChips", "density");
bindLookChips("#coverChips", "cover");
if ($("#accentColor")) $("#accentColor").oninput = () => {
  LOOK.accentCustom = $("#accentColor").value || "#5b8cff";
  LOOK.accent = "custom";
  lookSave();
  lookApply();
};
if ($("#autoThemeOn")) $("#autoThemeOn").onchange = (e) => {
  LOOK.autoTheme.on = !!e.target.checked;
  haptic("action");
  lookSave();
  THEME.apply();
  renderLook();
};
if ($("#themeFrom")) $("#themeFrom").onchange = (e) => {
  LOOK.autoTheme.from = e.target.value || "19:00";
  lookSave();
  THEME.apply();
  renderLook();
};
if ($("#themeTo")) $("#themeTo").onchange = (e) => {
  LOOK.autoTheme.to = e.target.value || "07:00";
  lookSave();
  THEME.apply();
  renderLook();
};
if ($("#hapOn")) $("#hapOn").onchange = (e) => {
  LOOK.haptic.on = !!e.target.checked;
  lookSave();
  renderLook();
  if (LOOK.haptic.on) haptic("action");
};
if ($("#hapChips")) $("#hapChips").querySelectorAll(".chip").forEach((c) => {
  c.onclick = () => {
    if (!LOOK.haptic.on) return;
    const k = c.dataset.v;
    LOOK.haptic[k] = !LOOK.haptic[k];
    if (LOOK.haptic[k]) haptic("action");
    lookSave();
    renderLook();
  };
});
if ($("#quickEdit")) $("#quickEdit").addEventListener("click", (e) => {
  const row = e.target.closest(".lookItem");
  const btn = e.target.closest("button");
  if (!row || !btn) return;
  const id = row.getAttribute("data-id");
  const arr = LOOK.quick;
  const i = arr.indexOf(id);
  if (i < 0) return;
  if (btn.textContent === "↑" && i > 0) { arr[i] = arr[i - 1]; arr[i - 1] = id; }
  else if (btn.textContent === "↓" && i < arr.length - 1) { arr[i] = arr[i + 1]; arr[i + 1] = id; }
  else return;
  haptic("action");
  lookSave();
  renderQuickBar();
  renderQuickEdit();
});
if ($("#quickEdit")) $("#quickEdit").addEventListener("change", (e) => {
  const cb = e.target.closest('input[type="checkbox"]');
  const row = cb && cb.closest(".lookItem");
  if (!row) return;
  const id = row.getAttribute("data-id");
  const i = LOOK.quick.indexOf(id);
  if (cb.checked && i < 0) LOOK.quick.push(id);
  else if (!cb.checked && i >= 0) LOOK.quick.splice(i, 1);
  else return;
  haptic("action");
  lookSave();
  renderQuickBar();
  renderQuickEdit();
});
if ($("#btnLook")) $("#btnLook").onclick = () => openSheet("look");
if ($("#closeLook")) $("#closeLook").onclick = closeSheets;
setInterval(() => {
  if (!LOOK.autoTheme.on) return;
  THEME.apply();
  renderLook();
}, 60000);
document.addEventListener("visibilitychange", () => {
  if (!document.hidden && LOOK.autoTheme.on) { THEME.apply(); renderLook(); }
});

/* ===== 外观主题 ===== */
const THEME = {
  key: "duet.theme",
  get() { try { return localStorage.getItem(this.key) || "dark"; } catch (e) { return "dark"; } },
  isLight(v) {
    const m = v || this.get();
    if (m === "dark") return false;
    if (m === "light") return true;
    if (m === "oled") return false;
    return !!(window.matchMedia && matchMedia("(prefers-color-scheme: light)").matches);
  },
  apply(v) {
    let mode = v || this.get();
    if (LOOK.autoTheme.on) mode = lookAutoDark() ? "dark" : "light";
    const light = this.isLight(mode);
    const oled = mode === "oled";
    document.body.classList.toggle("light", light);
    document.body.classList.toggle("oled", oled);
    const meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.setAttribute("content", oled ? "#000000" : light ? "#f3f5fa" : "#12131a");
    const shown = LOOK.autoTheme.on ? (lookAutoDark() ? "dark" : "light") : this.get();
    if (UI.themeChips) {
      UI.themeChips.querySelectorAll(".chip").forEach((c) => c.classList.toggle("on", c.dataset.v === shown));
    }
  },
  set(v) { try { localStorage.setItem(this.key, v); } catch (e) {} this.apply(v); },
};
THEME.apply();
lookApply();
if (UI.themeChips) {
  UI.themeChips.querySelectorAll(".chip").forEach((c) => { c.onclick = () => THEME.set(c.dataset.v); });
}
if (window.matchMedia) {
  const mq = matchMedia("(prefers-color-scheme: light)");
  const onSys = () => { if (THEME.get() === "auto") THEME.apply("auto"); };
  if (mq.addEventListener) mq.addEventListener("change", onSys);
  else if (mq.addListener) mq.addListener(onSys);
}

const BG = (window.Capacitor && window.Capacitor.Plugins && window.Capacitor.Plugins.Bg) || null;
/* 打开设置面板。房间内（一起听）也走这里：只是盖一层抽屉，
   连接、队列和播放都不动 —— 以前只有首页有入口，进房间想调设置只能先退房。 */
function openSoundSheet() {
  THEME.apply();
  renderSound();
  if (BG) refreshBg();
  openSheet("sound");
}
if (UI.btnSettings) UI.btnSettings.onclick = openSoundSheet;
if ($("#btnSetTop")) $("#btnSetTop").onclick = openSoundSheet;
if ($("#stageSet")) $("#stageSet").onclick = () => {
  const row = document.getElementById("stageMoreRow");
  if (row) row.classList.remove("on");
  openSoundSheet();
};
  if (!AF) {
    const native = $("#sndNative");
    if (native) native.classList.add("hidden");
    if ($("#setDesc")) $("#setDesc").textContent = "手机存储、接收缓存";
  } else {
    if ($("#setDesc")) $("#setDesc").textContent = "声音与通话、后台保活、存储与缓存";
    try {
      const h = AF.addListener ? AF.addListener("audioFocus", onAudioFocus) : null;
      if (h && h.catch) h.catch(() => {});
    } catch (e) {}
    /* 耳机/蓝牙耳机断开：立刻暂停，不自动续播 */
    try {
      const h2 = AF.addListener ? AF.addListener("audioBecomingNoisy", () => {
        if (audio.paused) return;
        APP.wantPlaying = false;
        try { audio.pause(); } catch (e) {}
        afRelease();
        hint("耳机已断开，已暂停", 4000);
        setTimeout(onLocalAction, 60);
      }) : null;
      if (h2 && h2.catch) h2.catch(() => {});
    } catch (e) {}
    audio.addEventListener("play", afRequest);
  }
/* 「后台运行」也只在安卓 App 里出现：引导加入用电优化白名单，减少被系统清后台 */
const refreshBg = async () => {
  if (!BG || !UI.bgBox) return;
  UI.bgBox.classList.remove("hidden");
  try {
    const r = await BG.status();
    const ign = !!(r && r.ignoring);
    if (UI.bgDesc) UI.bgDesc.textContent = ign
      ? "已加入用电优化白名单，后台更稳"
      : "还没加入白名单，长时间挂机可能被系统清掉";
    if (UI.btnBg) UI.btnBg.textContent = ign ? "已开启" : "去设置";
  } catch (e) {}
};
if (BG && UI.btnBg) UI.btnBg.onclick = async () => {
  try { await BG.request(); } catch (e) {}
  setTimeout(refreshBg, 900);
};
if (BG) refreshBg();
if ($("#closeSound")) $("#closeSound").onclick = closeSheets;
if ($("#closeTpl")) $("#closeTpl").onclick = closeSheets;
if (UI.tplBody) UI.tplBody.addEventListener("click", (e) => {
  const el = e.target.closest("[data-tpl]");
  if (el) makeFromTemplate(el.getAttribute("data-tpl"));
});
/* 睡眠定时：常用时长 + 自定义分钟 */
function setSleepMinutes(n) {
  n = Math.max(0, Math.min(600, Math.round(Number(n) || 0)));
  if (n && n < 1) n = 1;
  APP.sleepMin = n;
  APP.sleepEnd = n ? Date.now() + n * 60000 : 0;
  APP.sleepPending = false;
  cancelSleepFade(true);
  renderSleepChip();
  const box = $("#sleepChips");
  if (box) box.classList.add("hidden");
  toast(n
    ? n + " 分钟后" + (APP.sleepAfterTrack ? "（播完当前这首）" : "") + "暂停 · 约 " + hhmm(APP.sleepEnd)
    : "已取消睡眠定时");
}
if (UI.btnSleep) UI.btnSleep.onclick = () => {
  const box = $("#sleepChips");
  if (!box) return;
  box.classList.toggle("hidden");
  if (!box.classList.contains("hidden")) renderSleepChip();
};
if ($("#sleepChips")) {
  $("#sleepChips").addEventListener("click", (e) => {
    const b = e.target.closest("[data-sleep]");
    if (b) { setSleepMinutes(Number(b.getAttribute("data-sleep"))); return; }
    const md = e.target.closest("[data-sleepmode]");
    if (md) {
      APP.sleepAfterTrack = md.getAttribute("data-sleepmode") === "1";
      APP.sleepPending = false;
      renderSleepChip();
      toast(APP.sleepAfterTrack ? "到点后播完当前这首再暂停" : "到点后渐弱 8 秒再暂停", 2200);
      return;
    }
    if (e.target.closest("#sleepApply")) {
      const inp = $("#sleepCustom");
      const n = Math.round(Number(inp && inp.value));
      if (!n || n < 1 || n > 600) { toast("请输入 1–600 之间的分钟数"); return; }
      setSleepMinutes(n);
      return;
    }
    if (e.target.closest("#sleepOff")) setSleepMinutes(0);
  });
}
renderSleepChip();
/* 传歌暂停 / 继续 */
if (UI.btnXferPause) UI.btnXferPause.onclick = () => {
  APP.sendPaused = !APP.sendPaused;
  if (!APP.sendPaused) pumpSendQueue();
  else toast("传歌已暂停，点「继续」接着传");
  renderXferBar();
  renderPlaylist();
};
/* 传歌队列：展开/收起，失败项可手动重试 */
if (UI.btnXferMore) UI.btnXferMore.onclick = () => {
  APP.xferOpen = !APP.xferOpen;
  renderXferBar();
};
if (UI.xferList) UI.xferList.onclick = (e) => {
  const b = e.target.closest("[data-retry]");
  if (!b) return;
  const id = b.getAttribute("data-retry") || "";
  const pid = b.getAttribute("data-pid") || "";
  const t = findTrack(localId(id));
  if (!t) return;
  t.retry = 0;
  t.fail = false;
  queueTrackSend(t, pid);
  toast("已重新加入传输队列");
};
/* ===== 连接诊断面板 ===== */
function renderAudioDiag() {
  const g = $("#audioGrid");
  if (!g) return;
  const t = APP.curId ? findTrack(APP.curId) : null;
  let fmt = "—", srcKind = "—";
  if (t) {
    const ext = (String(t.name || "").match(/\.([a-z0-9]{2,5})$/i) || [])[1];
    fmt = t.type || (ext ? "." + ext : "未知");
    srcKind = t.blob ? "本地副本" : (t.url ? "文件 / 链接" : (t.ref ? "引用文件" : "无"));
  }
  let buf = "—";
  try {
    const b = audio.buffered;
    if (b && b.length) buf = Math.max(0, b.end(b.length - 1) - (audio.currentTime || 0)).toFixed(1) + " 秒";
  } catch (e) {}
  const rate = NORM.ctx ? NORM.ctx.sampleRate + " Hz" : "未启用音频处理";
  /* 播放健康度：本次会话累计。三种情况分开说，避免把「文件读不过来」当成「手机太慢」 */
  const S = (typeof AUD_STAT === "object" && AUD_STAT) ? AUD_STAT : { wait: 0, stall: 0, err: 0, heal: 0, tickHit: 0, tickMax: 0, tickN: 0 };
  const under = (S.wait || 0) + (S.stall || 0);
  const underHint = under
    ? "音频数据没跟上：多见于超大无损文件、存储卡慢、或正在后台写文件"
    : "本次会话没有出现欠载";
  const tickHint = S.tickHit
    ? "有 " + S.tickHit + "/" + S.tickN + " 拍被拖慢，界面在抢 CPU"
    : "界面刷新节奏正常";
  const pathHint = NORM.ctx
    ? "曾开过均衡器/音量均衡/夜间，音频仍走系统处理：想彻底回到直连请重开一次 App"
    : "音频直接交给系统解码输出（最省 CPU）";
  const can = (ty) => { try { return audio.canPlayType(ty) ? "支持" : "不支持"; } catch (e) { return "未知"; } };
  const eqName = EQ.mode === "off" ? "关闭" : (EQ.mode === "custom" ? "自定义" : {
    pop: "流行", rock: "摇滚", bass: "低音增强", vocal: "人声",
  }[EQ.mode] || EQ.mode);
  g.innerHTML =
    netCell("播放状态", audio.paused ? "暂停" : "播放中", audio.paused ? "" : "ok") +
    netCell("当前音源", srcKind, "") +
    netCell("格式", esc(String(fmt)), "") +
    netCell("缓冲", buf, "") +
    netCell("采样率", rate, "") +
    netCell("音量", Math.round((audio.volume || 0) * 100) + "%", "") +
    netCell("均衡器", eqName, EQ.mode === "off" ? "" : "ok") +
    netCell("夜间模式", APP.night ? "开" : "关", APP.night ? "ok" : "") +
    netCell("MP3 / FLAC", can("audio/mpeg") + " / " + can("audio/flac"), "") +
    netCell("M4A / OGG", can("audio/mp4") + " / " + can("audio/ogg"), "") +
    netCell("当前进度", Math.round(audio.currentTime || 0) + " / " +
      (isFinite(audio.duration) ? Math.round(audio.duration) : "—") + " 秒", "") +
    netCell("卡顿", under + " 次", under ? "warn" : "ok", underHint) +
    netCell("卡顿明细", (function () {
      const J = window.JANK;
      if (!J || !J.n) return "这次还没卡过";
      return J.n + " 次，累计 " + (J.total / 1000).toFixed(1) + " 秒，最长 " + (J.max / 1000).toFixed(1) + " 秒";
    })(), (window.JANK && JANK.n) ? "warn" : "ok", (function () {
      const J = window.JANK;
      if (!J || !J.n) return "听歌时真卡了一下就会记一条，带当时的解码/缓冲/主线程状态";
      const last = J.list[J.list.length - 1];
      const why = jankWhy(last);
      /* 归因里已经说了缓冲余量就不再重复；没说时补上，方便判断责任方 */
      const preBuf = (last.pre && last.pre.buf >= 0 && why.indexOf("缓冲") < 0)
        ? "（卡前缓冲 " + last.pre.buf + "s）" : "";
      return "上次 " + Math.round((Date.now() - J.lastAt) / 1000) + " 秒前停了 " +
        (last.ms / 1000).toFixed(1) + " 秒 · " + why + preBuf;
    })()) +
    netCell("倍速", speedText(effectiveSpeed()), Math.abs(effectiveSpeed() - 1) > 0.01 ? "warn" : "ok",
      Math.abs(effectiveSpeed() - 1) > 0.01 ? "非原速要多跑一层时间拉伸，低端机更吃力；听不出差别的话调回 1.0×" : "原速播放") +
    netCell("主线程", "最慢一拍 +" + (S.tickMax || 0) + "ms", (S.tickMax || 0) > 120 ? "warn" : "ok",
      tickHint + ((window.MON && MON.max > 120) ? "；界面最长卡住 " + MON.max + "ms" : "；界面没有超过 120ms 的卡住")) +
    netCell("音频通路", NORM.ctx ? "系统音频处理" : "直连", NORM.ctx ? "warn" : "ok", pathHint) +
    netCell("自愈重载", (S.heal || 0) + " 次", (S.heal || 0) ? "warn" : "ok", "点播放没出声时的自动重挂次数") +
    netCell("自动切歌", (function () {
      const B = (typeof BGSTAT === "object" && BGSTAT) ? BGSTAT : null;
      if (!B || !B.n) return "还没播完过一首";
      if (B.lastEnd) return "第 " + B.n + " 次，正在接下一首…";
      return B.n + " 次（成功 " + B.ok + " 次" + (B.fail ? "，失败 " + B.fail + " 次" : "") +
        "），上次 " + (Math.round(B.lastMs / 100) / 10) + " 秒";
    })(), (typeof BGSTAT === "object" && BGSTAT && BGSTAT.lastEnd) ? "warn" : "ok",
      (function () {
        const B = (typeof BGSTAT === "object" && BGSTAT) ? BGSTAT : null;
        if (!B || !B.n) return "播完一首歌会自动接下一首，这里记「播完 → 出声」用了多久";
        if (B.lastEnd) return "已经播完，正在等下一首出声" + (B.lastWhy ? "（" + esc(B.lastWhy) + "）" : "");
        let v = String(B.lastVia || "");
        if (v.indexOf("ended") === 0) v = "ended 事件";
        else if (v.indexOf("tail") === 0) v = "末尾预判";
        else if (v.indexOf("native") >= 0) v = "原生心跳";
        else if (v.indexOf("timer") >= 0) v = "页面节拍";
        else v = v || "首次";
        return "上次：" + (B.lastFrom || "?") + " → " + (B.lastTo || "?") +
          "（" + v + "）" + (B.lastMs > 3000 ? "；超过 3 秒说明下一首准备慢了" : "；接得很快") +
          " · 后台心跳 " + (B.native || 0) + " 次";
      })()) +
    netCell("传歌速度", (function () {
      const X = (typeof XFER === "object" && XFER) ? XFER : null;
      if (!X || !X.n) return "还没传过整首";
      if (!X.mbps) return "上次没传完（失败 " + X.fail + " 次）";
      return X.mbps.toFixed(1) + " MB/s";
    })(), (function () {
      const X = (typeof XFER === "object" && XFER) ? XFER : null;
      if (!X || !X.mbps) return "ok";
      return X.mbps < 1 ? "warn" : "ok";
    })(),
      (function () {
        const X = (typeof XFER === "object" && XFER) ? XFER : null;
        const R = (typeof REF_FAST === "object" && REF_FAST) ? REF_FAST : null;
        if (!X || !X.n) return "从点到传完一首的实测速度，低于 1MB/s 会标黄（正常 Wi-Fi 应有 3~8MB/s）";
        const sz = (Math.round(X.size / 1048576 * 10) / 10) + "MB";
        const sec = Math.round(X.ms / 100) / 10;
        const via = R && R.ok ? "取文件走" + (R.via || "内核直读") + "（" + R.ms + "ms）" : "取文件走老路（bridge 分块）";
        return "上次 " + sz + " 用了 " + sec + " 秒，成功 " + X.ok + " 次 / 失败 " + X.fail + " 次；" + via;
      })()) +
    netCell("传歌顺序", (function () {
      const q = APP.sendQueue || [];
      const aheadN = (typeof PREF_AHEAD === "number") ? PREF_AHEAD : 5;
      const plan = (typeof playPlan === "function") ? playPlan(aheadN) : [];
      const names = plan.slice(0, aheadN).map((t) => biPretty(t.name).slice(0, 12));
      if (!q.length && !names.length) return "没有待传";
      const md = APP.shuffle ? "随机" : APP.repeat === 2 ? "单曲" : APP.repeat === 1 ? "列表" : "顺序";
      return md + " → " + (names.length ? names.join(" › ") : "没有下一首") +
        (q.length ? " · 队列 " + q.length + " 首" : "");
    })(), "ok",
      (function () {
        const q = APP.sendQueue || [];
        const live = APP.curSend && APP.curSend.t;
        if (live) {
          return "正在传「" + esc(biPretty(live.name)) + "」" +
            (APP.sendDrop === live.id ? "（已不在前面，到块边界就让路）" : "") +
            (q.length ? "，后面排 " + q.length + " 首" : "");
        }
        if (q.length) return "排队 " + q.length + " 首，按「马上要听的」顺序传，切随机/切歌会立刻重排";
        return "待传队列空：要么都传完了，要么对方还没要歌（只预缓冲往后 " + ((typeof PREF_AHEAD === "number") ? PREF_AHEAD : 5) + " 首，不整单拉）";
      })()) +
    netCell("歌词简繁", (function () {
      const n = APP.t2sN || 0;
      return n ? "刚洗了 " + n + " 首繁体" : "自动转简体";
    })(), "ok",
      "搜到的、对方发来的、本地导入的歌词，写进歌单前统一转简体；旧歌词开机洗一次") +
    netCell("解码失败", (S.err || 0) + " 次" + (S.lastErr ? "（" + esc(S.lastErr) + "）" : ""), (S.err || 0) ? "warn" : "ok", "文件不完整或格式不支持") +
    netCell("音频焦点", (function () {
      if (!AF) return "网页版不管焦点";
      const pol = !SND.on ? "不接管" : ({
        hold: "一概不打断", duck: "压低音量", pause: "暂停并续播", resume: "暂停并续播", ignore: "不处理",
      }[SND.notice] || SND.notice);
      const evs = (typeof AFS === "object" && AFS) ? AFS.ev : 0;
      return pol + " · 收到 " + evs + " 次";
    })(), (function () {
      const evs = (typeof AFS === "object" && AFS) ? AFS.ev : 0;
      const au = (typeof AUD_STAT === "object" && AUD_STAT) ? AUD_STAT : null;
      const pa = (au && au.afPause) || 0;
      return (pa && !evs) ? "warn" : "ok";
    })(),
      (function () {
        const au = (typeof AUD_STAT === "object" && AUD_STAT) ? AUD_STAT : null;
        const pa = (au && au.afPause) || 0;
        const re = (au && au.afResume) || 0;
        const ev = (AFS && AFS.ev) || 0;
        if (!AF) return "在网页/浏览器里系统会自己压别的 App，装 App 才能接管";
        const gv = (au && au.afGiveUp) || 0;
        /* 时间线：哪一类事件、我们做了什么。以后「短提示到底压没压」直接看这里 */
        const lg = (AFS && AFS.log) ? AFS.log.slice(-3) : [];
        const tl = lg.length
          ? "；最近：" + lg.map((x) => x.kind + "(" + (x.f === 1 ? "GAIN" : x.f) + ")" + (x.note ? " " + x.note : "")).join(" → ")
          : "";
        if (pa && !ev) return "被别的 App 停过 " + pa + " 次，但没收到焦点事件：说明 WebView 自己在管焦点";
        if (pa) return "被外部暂停 " + pa + " 次，自动接回 " + re + " 次" + (gv ? "，为避免抖动放手 " + gv + " 次" : "") + tl;
        if (!ev) return "还没遇到过别的 App 出声；有来电/通知时这里会涨";
        return "最近一次焦点码 " + (AFS ? AFS.last : 0) + "，抢回 " + ((AFS && AFS.kicks) || 0) + " 次" +
          "；短提示 " + DUCK_HOLD_MS + "ms 内不压" + tl;
      })());
}
if ($("#btnAudioDiag")) $("#btnAudioDiag").onclick = () => renderAudioDiag();
if (UI.btnDiag) UI.btnDiag.onclick = () => { openSheet("diag"); renderAudioDiag(); };
if ($("#closeDiag")) $("#closeDiag").onclick = closeSheets;
if ($("#btnDiagSave")) $("#btnDiagSave").onclick = () => {
  try {
    const blob = new Blob([DIAG.text()], { type: "text/plain;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = "duet-diag-" + new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-") + ".txt";
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 4000);
    toast("日志文件已导出");
  } catch (e) {
    toast("导出失败，可先复制日志");
  }
};

/* ===== 网络质量面板（v1.18.0） ===== */
function netCell(k, v, cls, hint, wide) {
  return '<div class="netCell' + (wide ? " wide" : "") + '"><div class="nk">' + k +
    '</div><div class="nv ' + (cls || "") + '">' + v + "</div>" +
    (hint ? '<div class="nh">' + hint + "</div>" : "") + "</div>";
}
function renderNetPanel() {
  if (!UI.netGrid) return;
  const peers = peerList().filter((p) => p && !p.closing);
  const direct = peers.filter((p) => p.paired).length;
  const alive = (APP.mqs || []).filter((m) => m.alive()).length;
  const lats = Object.keys(APP.latById || {})
    .map((id) => APP.latById[id]).filter((v) => v >= 0 && v < 60000);
  const rtt = lats.length ? Math.round(lats.reduce((a, b) => a + b, 0) / lats.length) : null;
  const loss = pingLossRate();

  let how, howCls, howHint;
  if (!APP.room) {
    how = "未进入房间"; howCls = "";
    howHint = "先和对方连上，再回来看网络质量";
  } else if (direct > 0) {
    how = "直连 · " + direct + " 人"; howCls = "ok";
    howHint = alive ? "中转服务器 " + alive + " 个在线，仅用于配对" : "已完全绕过服务器，音质和延迟最稳";
  } else if (alive) {
    how = "经中转 · " + alive + " 个服务器"; howCls = "warn";
    howHint = "直连还没建立，声音会经由服务器转发";
  } else {
    how = "未连接"; howCls = "err";
    howHint = "中转和直连都断开了，正在自动重试";
  }

  const rttCls = rtt == null ? "" : rtt < 80 ? "ok" : rtt < 200 ? "warn" : "err";
  const lossCls = loss == null ? "" : loss === 0 ? "ok" : loss <= 10 ? "warn" : "err";
  const lag = (UI.lagVal && UI.lagVal.textContent) || "—";
  const offset = Math.round(APP.offset || 0);

  UI.netGrid.innerHTML =
    netCell("连接方式", how, howCls, howHint, true) +
    netCell("信令中转", (function () {
      /* 直连（P2P）通了以后，声音和同步其实已经不走服务器了；
         但「谁能找到谁、断线后能不能回来」全靠这里。
         异地时这一格通常是 emqx.io（境外公共站），延迟高、有速率限制，
         所以「能一起听」和「连接稳」是两件事，这一格就是用来分开看的。 */
      const ms = APP.mqs || [];
      if (!APP.room) return "未进房间";
      if (!ms.length) return "没有连接";
      const nice = (u) => String(u || "").replace(/^wss?:\/\//, "").replace(/\/mqtt.*$/, "").replace(/:808[34]$/, "");
      const on = ms.filter((m) => m.alive());
      if (on.length) {
        const names = [];
        on.forEach((m) => {
          const n = nice(m.brokers && m.brokers[0]);
          if (n && names.indexOf(n) < 0) names.push(n);
        });
        const oldest = Math.max.apply(null, on.map((m) => Date.now() - (m.lastRx || 0)));
        return names.join(" + ") + " · " + Math.max(0, Math.round(oldest / 1000)) + " 秒前有包";
      }
      const open = ms.filter((m) => m.connected);
      if (open.length) {
        return "看着连着，已 " + Math.max(0, Math.round((Date.now() - (open[0].lastRx || 0)) / 1000)) + " 秒没回包";
      }
      return "全部断开，正在重连";
    })(), (APP.mqs || []).some((m) => m.alive()) ? "ok" : "warn",
      "同一 Wi-Fi 走自建站（局域网，几毫秒）；异地只能走公共站（境外，200ms 起且有限流）") +
    netCell("延迟", rtt == null ? "—" : rtt + "ms", rttCls,
      rtt == null ? "还没有测到对方" : rtt < 80 ? "很流畅" : rtt < 200 ? "略有延迟" : "延迟偏高，建议换网络") +
    netCell("丢包", loss == null ? "采样中" : loss + "%", lossCls,
      loss == null ? "等几轮心跳" : loss === 0 ? "最近 20 轮全部收到" : "有丢包，可能偶尔卡一下") +
    netCell("对表偏差", (offset > 0 ? "+" : "") + offset + "ms", Math.abs(offset) < 200 ? "ok" : "warn",
      "越大越容易对不齐进度") +
    netCell("播放偏差", lag, "", "点右下角对齐可立即拉回") +
    netCell("弱网降载", NETQ.slow ? "已降级" : "正常", NETQ.slow ? "warn" : "ok",
      NETQ.slow ? "封面和歌词请求已放慢" : "按正常速度加载封面和歌词");

  if (UI.netTip) {
    UI.netTip.textContent = (!APP.room || !peers.length)
      ? "还没有配对。双方连上后这里会显示真实的延迟和丢包。"
      : (loss != null && loss > 10) || (rtt != null && rtt > 200)
        ? "当前网络不太稳：卡顿时可以换 WiFi/流量，或让双方都重新打开应用。"
        : "网络正常。播放偏差只显示不拉拽，点「对齐」才会一次性跳位。";
  }
}
if ($("#closeNet")) $("#closeNet").onclick = closeSheets;
if (UI.btnNet) UI.btnNet.onclick = () => openSheet("net");
if (UI.btnNetPing) UI.btnNetPing.onclick = () => {
  const seq = Math.floor(Math.random() * 1e6);
  pingLogPush(seq);
  publish({ k: "ping", from: APP.me, seq: seq, t1: Date.now() });
  toast("已重新测速", 1200);
  setTimeout(renderNetPanel, 900);
};
if (UI.btnNetDiag) UI.btnNetDiag.onclick = () => openSheet("diag");
if (UI.clockVal) {
  UI.clockVal.style.cursor = "pointer";
  UI.clockVal.title = "查看网络质量";
  UI.clockVal.onclick = () => openSheet("net");
}
setInterval(() => {
  if (sheetOn("net")) renderNetPanel();
}, 1000);

if ($("#btnDiagClear")) $("#btnDiagClear").onclick = () => {
  DIAG.items.length = 0;
  DIAG.render();
  toast("诊断日志已清空");
};
if ($("#btnDiagCopy")) $("#btnDiagCopy").onclick = async () => {
  const txt = DIAG.text();
  try {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(txt);
      toast("日志已复制，粘贴发给开发者即可");
      return;
    }
  } catch (e) {}
  try {
    const ta = document.createElement("textarea");
    ta.value = txt;
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    const ok = document.execCommand("copy");
    document.body.removeChild(ta);
    toast(ok ? "日志已复制" : "复制失败，可长按日志手动复制");
  } catch (e) {
    toast("复制失败，可长按日志手动复制");
  }
};

/* ===================== 本地错误日志（v1.23.0） ===================== */
const ERR_KEY = "duet_errlog_v1";
function errLogAdd(where, msg) {
  try {
    let arr = [];
    try { arr = JSON.parse(localStorage.getItem(ERR_KEY) || "[]"); } catch (e) { arr = []; }
    if (!Array.isArray(arr)) arr = [];
    arr.unshift({ t: Date.now(), w: String(where || "").slice(0, 40), m: String(msg || "").slice(0, 400) });
    localStorage.setItem(ERR_KEY, JSON.stringify(arr.slice(0, 40)));
  } catch (e) {}
}
function errLogText() {
  let arr = [];
  try { arr = JSON.parse(localStorage.getItem(ERR_KEY) || "[]"); } catch (e) { arr = []; }
  if (!Array.isArray(arr) || !arr.length) return "";
  const p = (n) => String(n).padStart(2, "0");
  return arr.map((x) => {
    const d = new Date(x.t || Date.now());
    return d.getFullYear() + "-" + p(d.getMonth() + 1) + "-" + p(d.getDate()) + " " +
      p(d.getHours()) + ":" + p(d.getMinutes()) + ":" + p(d.getSeconds()) +
      " [" + (x.w || "") + "] " + (x.m || "");
  }).join("\n");
}
function openErrSheet() {
  const box = $("#errBody");
  if (box) box.textContent = errLogText() || "暂无记录";
  openSheet("err");
}
/* 同步抛出的错误：以前只写进「错误日志」，诊断面板里看不到，排查时两边对不上时间线；
   而且同一个错连续出现会把 40 条日志刷满。现在进面板 + 1.5 秒内同一个错只记一条。 */
let _errSig = "", _errAt = 0;
window.addEventListener("error", (e) => {
  try {
    const src = String(e.filename || "").split("/").pop();
    const where = src + (e.lineno ? ":" + e.lineno + (e.colno ? ":" + e.colno : "") : "");
    const msg = (e.message || "未知错误") +
      (e.error && e.error.stack ? "\n" + String(e.error.stack).slice(0, 600) : "");
    const sig = where + "|" + msg.slice(0, 160);
    if (sig === _errSig && Date.now() - _errAt < 1500) return;
    _errSig = sig;
    _errAt = Date.now();
    errLogAdd("error", (e.message || "") + (src ? " @" + where : ""));
    try { DIAG.push("错误", (where ? where + " " : "") + String(e.message || "")); } catch (e2) {}
  } catch (e3) {}
});
window.addEventListener("unhandledrejection", (e) => {
  const r = e.reason;
  const msg = (r && (r.stack || r.message)) || String(r);
  errLogAdd("reject", msg);
  try { DIAG.push("错误", "Promise " + String(msg).split("\n")[0]); } catch (e2) {}
});
if ($("#btnErrLog")) $("#btnErrLog").onclick = () => openErrSheet();
if ($("#closeErr")) $("#closeErr").onclick = () => closeSheets();
if ($("#errClear")) $("#errClear").onclick = () => {
  try { localStorage.removeItem(ERR_KEY); } catch (e) {}
  openErrSheet();
  toast("错误日志已清空");
};
if ($("#errCopy")) $("#errCopy").onclick = async () => {
  const txt = errLogText();
  if (!txt) { toast("还没有记录"); return; }
  try {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(txt);
      toast("已复制，粘贴发给开发者即可");
      return;
    }
  } catch (e) {}
  try {
    const ta = document.createElement("textarea");
    ta.value = txt;
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    const ok = document.execCommand("copy");
    document.body.removeChild(ta);
    toast(ok ? "已复制" : "复制失败，可长按日志手动复制");
  } catch (e) { toast("复制失败，可长按日志手动复制"); }
};
/* v1.23.0：给符号按钮补齐无障碍标签，读屏与长按提示都能用 */
(function a11yLabels() {
  const map = {
    btnPlay: "播放或暂停", btnPrev: "上一首", btnNext: "下一首",
    btnOpenList: "打开歌单", btnRoomCode: "复制房间邀请", btnOpenChat: "打开消息",
    btnReconnectTop: "重新连接", btnBackHome: "返回首页", btnProfile: "我的资料",
    btnShuffle: "随机播放", btnRepeat: "循环模式", btnSpeed: "播放速度",
    btnSleep: "睡眠定时", btnLrcMinus: "歌词提前 0.1 秒", btnLrcPlus: "歌词延后 0.1 秒",
    btnLrcReset: "歌词偏移归零", btnLrcCal: "歌词校准", btnLrcSize: "歌词字号",
    btnLrc: "添加歌词", btnLrcAuto: "自动找歌词", btnLyricPoster: "生成歌词海报",
    btnAddSongsMain: "添加歌曲", btnUpdate: "刷新", btnUpdateLater: "稍后再说",
    btnSolo: "单机听歌", btnDuet: "一起听", btnSettings: "设置",
    btnErrLog: "错误日志", closeErr: "收起错误日志",
  };
  Object.keys(map).forEach((id) => {
    const el = document.getElementById(id);
    if (!el) return;
    if (!el.getAttribute("aria-label")) el.setAttribute("aria-label", map[id]);
    if (!el.title) el.title = map[id];
  });
  document.querySelectorAll(".btnPlay,.btnSkip").forEach((el) => {
    if (el.getAttribute("aria-label")) return;
    const t = (el.textContent || "").trim();
    el.setAttribute("aria-label", t === "⏮" ? "上一首" : t === "⏭" ? "下一首" : "播放或暂停");
  });
})();

if (UI.sndOn) UI.sndOn.onchange = () => {
  SND.on = !!UI.sndOn.checked;
  sndSave();
  renderSound();
  if (SND.on) { afRequest(); afSetHold(); }
  else { focusUnduck(); focusResumeBack(); afRelease(); }
};
if (UI.sndWifiOnly) {
  UI.sndWifiOnly.checked = !!SND.wifiOnly;
  UI.sndWifiOnly.onchange = () => {
    SND.wifiOnly = !!UI.sndWifiOnly.checked;
    sndSave();
    toast(SND.wifiOnly ? "已开启：移动网络下不传歌，只同步播放状态" : "已关闭：任何网络都会传歌");
  };
}
if (UI.sndCall) UI.sndCall.querySelectorAll(".chip").forEach((c) => {
  c.onclick = () => { SND.call = c.dataset.v; sndSave(); renderSound(); };
});
if (UI.sndNotice) UI.sndNotice.querySelectorAll(".chip").forEach((c) => {
  c.onclick = () => {
    SND.notice = c.dataset.v;
    sndSave();
    renderSound();
    afSetHold();                 /* 独占开关立刻生效，不用等下次播放 */
    if (SND.notice === "hold") afReassert();
  };
});
renderSound();

/* ===== 锁屏 / 通知栏控制（仅安卓 App）：把当前歌名和播放状态交给原生 ===== */
function mediaSync() {
  if (!MCTL) return;
  const t = findTrack(APP.curId);
  if (!t || !audio.src) return;   /* 没在放歌就不弹通知 */
  try {
    const r = MCTL.update({
      title: t ? biPretty(t.name) : "一起听",
      artist: (APP.pf && APP.pf.name) || "一起听",
      playing: !audio.paused,
      pos: audio.currentTime || 0,
      dur: isFinite(audio.duration) ? audio.duration : 0,
      art: (t && t.coverArt) || "",
    });
    if (r && r.catch) r.catch(() => {});
  } catch (e) {}
}

if (MCTL) {
  try {
    const h = MCTL.addListener ? MCTL.addListener("mediaAction", (d) => {
      const a = d && d.action;
      if (a === "play") { APP.wantPlaying = true; playSafe(); setTimeout(onLocalAction, 80); }
      else if (a === "pause") {
        APP.wantPlaying = false;
        cancelPendingNext();
        try { audio.pause(); } catch (e) {}
        afRelease();
        setTimeout(onLocalAction, 80);
      }
      else if (a === "next") stepTrack(1);
      else if (a === "prev") stepTrack(-1);
      else if (a === "toggle") {
        /* 耳机线控单击：按真实播放状态切换，避免通知栏状态滞后导致反着来 */
        if (audio.paused) { APP.wantPlaying = true; playSafe(); }
        else { APP.wantPlaying = false; try { audio.pause(); } catch (e) {} afRelease(); }
        setTimeout(onLocalAction, 80);
      }
      else if (a === "seek") {
        if (audio.src) {
          audio.currentTime = Number(d.pos) || 0;
          updateLyric(true);
        }
        setTimeout(onLocalAction, 80);
      }
    }) : null;
    if (h && h.catch) h.catch(() => {});
  } catch (e) {}
  audio.addEventListener("play", mediaSync);
  audio.addEventListener("pause", mediaSync);
  audio.addEventListener("playing", mediaSync);   /* 切歌后真出声了才把通知栏改成「播放中」 */
  audio.addEventListener("loadedmetadata", mediaSync);
  audio.addEventListener("seeked", mediaSync);
  /* 播放中每 15 秒刷新一次进度：锁屏/通知栏的进度条不会越走越偏 */
  let _mPosTs = 0;
  audio.addEventListener("timeupdate", () => {
    if (audio.paused) return;
    const now = Date.now();
    if (now - _mPosTs < 15000) return;
    _mPosTs = now;
    mediaSync();
  });
  mediaSync();
}

/* iPhone：用 Safari 打开后「添加到主屏幕」才会全屏；这里给个一次性提示 */
(function () {
  const ua = navigator.userAgent || "";
  const isIOS = /iPad|iPhone|iPod/.test(ua) ||
    (navigator.platform === "MacIntel" && navigator.maxTouchPoints > 1);
  const standalone = navigator.standalone === true ||
    (window.matchMedia && window.matchMedia("(display-mode: standalone)").matches);
  if (!isIOS || standalone) return;
  setTimeout(() => {
    toast("iPhone：点底部「分享」→「添加到主屏幕」，以后就能全屏打开", 6000);
  }, 1500);
})();

/* 注册离线缓存（PWA 必须以 http/https 打开才会生效） */
if ("serviceWorker" in navigator && /^http/.test(location.protocol)) {
  window.addEventListener("load", () => {
    navigator.serviceWorker.register("sw.js").catch(() => {});
  });
}

/* ===== 自动更新 =====
   安卓 App：先问 GitHub 发布页的 version.json（releases/latest/download 永远指向最新一版），
   拿不到再问镜像，最后才问设置里填的局域网地址；有新版就下载 APK 并拉起系统安装器。
   网页版：向线上 index.html 查 APP_VER，有新版提示刷新。
   任何一步失败都静默跳过，绝不影响听歌。 */
const UPD_URL_KEY = "duet_update_url_v1";
const UPD_LOCAL_KEY = "duet_update_local_v1";   // 上次真的连通过的本机服务器（自动记住）
const UPD_AUTO_KEY = "duet_update_auto_v1";
const UPD_TS_KEY = "duet_upd_ts_v2";
const UPD_SRC_KEY = "duet_upd_src_v1";
const UPD_REPO = "luohuayu-design/duet-listen";
const UPD_VER_FILE = "version.json";
const UPD_APK_FILE = "duet-listen.apk";
const UPD_GH = "https://github.com/" + UPD_REPO + "/releases/latest/download/";
/* GitHub 直连，其次两个公开反代（只是给 github.com 套一层；断哪个换下一个） */
const UPD_MIRRORS = ["", "https://ghfast.top/", "https://gh-proxy.com/"];
/* 本机更新服务器的兜底地址：同一个 WiFi 下会抢先返回，连不上就立刻失败，不拖时间 */
const UPD_LOCAL_GUESS = ["http://10.198.98.86:8080"];

APP.updBase = "";        // 设置里手填的本机地址
APP.updLocal = "";       // 自动记住的本机地址（连通过才会写）
APP.updAuto = true;
APP.updBusy = false;
APP.updLastCheck = 0;
APP.updInfo = null;
APP.updSource = "";      // 上次是从「本机服务器」还是「GitHub」查到的
try {
  APP.updBase = localStorage.getItem(UPD_URL_KEY) || "";
  APP.updLocal = localStorage.getItem(UPD_LOCAL_KEY) || "";
  APP.updSource = localStorage.getItem(UPD_SRC_KEY) || "";
  if (localStorage.getItem(UPD_AUTO_KEY) === "0") APP.updAuto = false;
  APP.updLastCheck = Number(sessionStorage.getItem(UPD_TS_KEY) || 0) || 0;
} catch (e) {}

function isNativeApp() {
  try { return !!(window.Capacitor && window.Capacitor.isNativePlatform && window.Capacitor.isNativePlatform()); }
  catch (e) { return false; }
}
function updPlugin() {
  try { return (window.Capacitor && window.Capacitor.Plugins && window.Capacitor.Plugins.Update) || null; }
  catch (e) { return null; }
}
function normUpdBase(v) {
  let s = String(v || "").trim();
  if (!s) return "";
  if (!/^https?:\/\//i.test(s)) s = "http://" + s;
  return s.replace(/\/+$/, "");
}
function updLocalBase() { return normUpdBase(UI.updUrl ? UI.updUrl.value : APP.updBase); }
function saveUpdCfg() {
  APP.updBase = normUpdBase(UI.updUrl ? UI.updUrl.value : APP.updBase);
  APP.updAuto = !!(UI.updAuto && UI.updAuto.checked);
  if (UI.updUrl) UI.updUrl.value = APP.updBase;
  try {
    localStorage.setItem(UPD_URL_KEY, APP.updBase);
    localStorage.setItem(UPD_AUTO_KEY, APP.updAuto ? "1" : "0");
  } catch (e) {}
}
function updStamp() {
  try { return " · " + new Date().toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit" }); }
  catch (e) { return ""; }
}
function setUpdStatus(msg, state) {
  if (UI.updStatusText) UI.updStatusText.textContent = msg;
  if (UI.updSheetStatus) UI.updSheetStatus.textContent = msg;
  if (UI.updDot) {
    UI.updDot.className = "dot" + (state ? " " + state : "");
    UI.updDot.classList.toggle("blink", state === "warn");
  }
}
function renderUpdSettings() {
  if (UI.updUrl) UI.updUrl.value = APP.updBase;
  if (UI.updAuto) UI.updAuto.checked = APP.updAuto;
  if (UI.updDesc) UI.updDesc.textContent = isNativeApp()
    ? "本机服务器和 GitHub 同时查，哪边先回用哪边，发现新版提示下载"
    : "网页版会自动检查新版本，提示后刷新即可";
  if (UI.updStatusText) {
    const onOff = "自动检查已" + (APP.updAuto ? "开启" : "关闭");
    if (!isNativeApp()) {
      UI.updStatusText.textContent = "当前 v" + APP_VER + "，" + onOff + "（网页版直接用线上版本号对比）";
    } else {
      const via = APP.updSource ? " · 上次来源：" + APP.updSource : "";
      const loc = APP.updLocal ? " · 本机 " + APP.updLocal.replace(/^https?:\/\//, "") : "";
      UI.updStatusText.textContent = "当前 v" + APP_VER + "，" + onOff + via + loc;
    }
  }
}
/* 本机服务器的候选基址：设置里填的 → 上次连通记住的 → 校园网老地址 */
function updBaseCandidates() {
  const out = [];
  const push = (v) => { const b = normUpdBase(v); if (b && out.indexOf(b) < 0) out.push(b); };
  push(UI.updUrl ? UI.updUrl.value : APP.updBase);
  push(APP.updLocal);
  UPD_LOCAL_GUESS.forEach(push);
  return out;
}
/* 版本信息候选地址：本机服务器 → GitHub 直连 → 镜像（原生侧是并发抢答，顺序只作兜底） */
function updVersionUrls() {
  const out = [];
  updBaseCandidates().forEach((b) => { out.push(b + "/api/duet-version"); out.push(b + "/duet/version.json"); });
  UPD_MIRRORS.forEach((p) => out.push(p + UPD_GH + UPD_VER_FILE));
  return out.filter((u, i) => u && out.indexOf(u) === i);
}
/* 安装包候选地址：本机服务器 → 发布页里写的地址 → GitHub 直连 → 镜像
   本机优先是因为同一个 WiFi 快得多；万一那边放的是旧包，插件会先用 HEAD 比大小跳过。
   ⚠ version.json 里的 apk 字段是「相对 version.json 所在目录」写的（班级网站是 /duet/xxx.apk），
   以前这里只拼 base + "/" + apk，少了一层 /duet/，本机那条永远是 404，
   插件跳过它去试 GitHub 上的旧包，于是每次都提示「这个源不行，大小对不上」。 */
function updApkUrls(apk, src) {
  const out = [], bases = updBaseCandidates();
  const push = (u) => { if (u && out.indexOf(u) < 0) out.push(u); };
  const name = String(apk || "").replace(/^\/+/, "");
  /* ① 按 version.json 自己的来源地址解析：…/duet/version.json → …/duet/xxx.apk */
  try {
    if (src && /^https?:\/\//i.test(src) && name) push(new URL(name, src).href);
  } catch (e) {}
  bases.forEach((b) => {
    if (name) push(b + "/duet/" + name);   // 班级网站：包在 /duet/ 下
    push(b + "/" + UPD_APK_FILE);          // 独立更新服务器：包直接在根目录
    if (name && name !== UPD_APK_FILE) push(b + "/" + name);
  });
  if (apk && /^https?:\/\//i.test(apk)) push(apk);
  UPD_MIRRORS.forEach((p) => push(p + UPD_GH + UPD_APK_FILE));
  return out;
}
/* 这次是从哪儿查到的，直接写在状态里，不用猜 */
function updSourceLabel(src) {
  const t = String(src || "");
  if (!t) return "";
  return /github\.com|ghfast\.top|gh-proxy\.com/i.test(t) ? "GitHub" : "本机服务器";
}
function rememberUpdSource(src) {
  APP.updSource = updSourceLabel(src);
  try { localStorage.setItem(UPD_SRC_KEY, APP.updSource); } catch (e) {}
  if (APP.updSource !== "本机服务器") return;
  /* 局域网地址走通了就记下来，下次开机直接连它，不用再试探 */
  try {
    const u = new URL(src);
    APP.updLocal = normUpdBase(u.origin);
    localStorage.setItem(UPD_LOCAL_KEY, APP.updLocal);
  } catch (e) {}
}
function showUpdateSheet(r) {
  APP.updInfo = r;
  if (UI.updVer) UI.updVer.textContent = "v" + (r.latestVersion || "?") + "（当前 v" + (r.currentVersion || APP_VER) + "）";
  if (UI.updNotes) {
    UI.updNotes.innerHTML = "";
    const notes = (r.notes && r.notes.length) ? r.notes : ["修复已知问题，建议更新"];
    notes.forEach((n) => {
      const li = document.createElement("li");
      li.textContent = String(n);
      UI.updNotes.appendChild(li);
    });
  }
  if (UI.updProg) UI.updProg.classList.add("hidden");
  if (UI.updProgBar) UI.updProgBar.style.width = "0";
  setUpdStatus("更新包" + (r.size ? " " + (r.size / 1048576).toFixed(1) + "MB" : "") + "，点下面的按钮下载安装");
  openSheet("update");
}
async function checkNativeUpdate(manual) {
  const plugin = updPlugin();
  if (!plugin) {
    if (manual) setUpdStatus("当前不是安卓 App；网页版会自动对比线上版本号", "warn");
    return false;
  }
  if (!manual && !APP.updAuto) return false;
  if (APP.updBusy) return false;
  APP.updBusy = true;
  if (manual) setUpdStatus("正在检查更新…", "warn");
  try {
    const r = await plugin.check({ urls: updVersionUrls(), timeout: 5000 });
    APP.updLastCheck = Date.now();
    try { sessionStorage.setItem(UPD_TS_KEY, String(APP.updLastCheck)); } catch (e) {}
    try { localStorage.setItem(UPD_TS_KEY, String(APP.updLastCheck)); } catch (e) {}
    if (!r || !r.ok) {
      if (manual) setUpdStatus("检查失败：连不上更新服务器，稍后再试（不影响听歌）" + updStamp(), "err");
      else setUpdStatus("当前 v" + APP_VER + " · 这次没连上更新服务器" + updStamp(), "warn");
      return false;
    }
    rememberUpdSource(r.source);
    const via = APP.updSource ? " · 来源：" + APP.updSource : "";
    if (!r.hasUpdate) {
      setUpdStatus("已是最新版本 v" + (r.currentVersion || APP_VER) + via + updStamp(), "ok");
      return false;
    }
    APP.updInfo = r;
    setUpdStatus("发现新版本 v" + r.latestVersion + via + updStamp(), "ok");
    if (manual || r.force) showUpdateSheet(r);   // 手动检查 / 强制更新才直接弹窗
    else showUpdateTip("v" + r.latestVersion, true);  // 自动检查只在顶部挂一条提示
    return true;
  } catch (e) {
    setUpdStatus("检查失败：" + ((e && e.message) || e) + updStamp(), "err");
    return false;
  } finally {
    APP.updBusy = false;
  }
}
/* 原生下载线程会把进度直接 eval 进这个页面（第三条通道，不经过 Capacitor 桥）。
   插件方法调用和插件事件在部分定制 WebView 上会双双失灵，evaluateJavascript 走 WebView 自己的 JS 引擎，
   只要页面活着就一定收得到。真正的绘制逻辑在 startNativeUpdate 里，下载一结束就把它置空。 */
let UPD_PAINT = null;
window.__updProgress = function (loaded, total, pct) {
  if (!UPD_PAINT) return;
  try { UPD_PAINT({ loaded: Number(loaded) || 0, total: Number(total) || 0, percent: Number(pct) || 0 }); } catch (e) {}
};

async function startNativeUpdate() {
  const plugin = updPlugin(), r = APP.updInfo;
  if (!plugin || !r || APP.updBusy) return;
  const urls = updApkUrls(r.apk, r.source);
  if (!urls.length) { setUpdStatus("没有可用的更新包地址"); return; }
  APP.updBusy = true;
  if (UI.updNow) { UI.updNow.disabled = true; UI.updNow.textContent = "下载中…"; }
  if (UI.updProg) { UI.updProg.classList.remove("hidden"); UI.updProg.classList.remove("indet"); }
  if (UI.updProgBar) UI.updProgBar.style.width = "0";
  const host = String(urls[0] || "").replace(/^https?:\/\//i, "").split("/")[0];
  const startedAt = Date.now();
  setUpdStatus("正在从 " + host + " 下载更新包 0%");
  let listener = null, timer = null, lastDraw = 0, gotBytes = 0, warned = false, shownPct = 0, lastTry = 0;
  /* 进度只有一个出口：事件、轮询、原生直推三条通道都走这里，谁先到用谁。
     三条通道的到达时间不一样，晚到的旧快照不能把进度条往回拉。 */
  const paint = (raw) => {
    const p = (raw && raw.data) || raw;   // 事件偶尔会把数据包一层
    if (!p) return;
    const loaded = Number(p.loaded) || 0;
    const total = Number(p.total) || 0;
    /* 已经下到有字节了，又冒出一条「0 字节」的旧快照：丢掉，别让进度条回退 */
    if (loaded === 0 && gotBytes > 0) return;
    /* 原生给了 percent 就用它；万一只给了字节数，就按总大小自己算，不让它死在 0% */
    const calc = total > 0 ? Math.floor(loaded * 100 / total) : 0;
    const rawPct = Math.max(0, Math.min(100, Math.max(Number(p.percent) || 0, calc)));
    const pct = Math.max(shownPct, rawPct);
    shownPct = pct;
    lastDraw = Date.now();
    gotBytes = Math.max(gotBytes, loaded);
    if (UI.updProgBar) UI.updProgBar.style.width = pct + "%";
    if (UI.updProg) UI.updProg.classList.toggle("indet", total <= 0 && pct === 0);   // 拿不到总大小：走不确定进度
    /* 字节数也取最大值：晚到的旧快照不能让「已下载 4.8MB」这种数字往回跳 */
    const shownBytes = Math.max(gotBytes, loaded);
    /* 原生会回报当前正在试哪个地址（换源时这里会跟着变，不再永远显示第一个） */
    const curHost = String(p.url || "").replace(/^https?:\/\//i, "").split("/")[0] || host;
    setUpdStatus(total > 0
      ? "正在从 " + curHost + " 下载更新包 " + pct + "%（" + fmtSize(shownBytes) + " / " + fmtSize(total) + "）"
      : "正在从 " + curHost + " 下载更新包" + (shownBytes > 0 ? "（已下载 " + fmtSize(shownBytes) + "）" : "…"));
  };
  UPD_PAINT = paint;
  try {
    /* 通道一：插件事件（能收到事件的机型最省事）。
       注意绝不能 await：自定义插件在部分 WebView 上 addListener 永远不回调，
       一旦等它，后面的 download() 就永远发不出去——界面就一直停在 0%。 */
    try {
      if (plugin.addListener) {
        const lp = plugin.addListener("updateProgress", (p) => paint(p));
        if (lp && typeof lp.then === "function") lp.then((h) => { listener = h; }).catch(() => {});
        else listener = lp || null;
      }
    } catch (e) {}
    /* 通道二：轮询原生快照；顺便把「卡在 0 字节」这种情况说出来，而不是干等 */
    try {
      if (plugin.progress) {
        timer = setInterval(() => {
          Promise.resolve(plugin.progress({})).then((s) => {
            if (!s) return;
            const el = Date.now() - startedAt;
            /* 换源了（原生 try 递增）：进度从 0 重新算，否则会拿上一个源的下到一半的数字继续往上画 */
            if (Number(s.try) > lastTry) { lastTry = Number(s.try) || 0; shownPct = 0; gotBytes = 0; }
            if (s.running && (Number(s.loaded) || 0) > 0) { paint(s); return; }
            if (s.running && s.error) {
              const bad = String(s.url || "").replace(/^https?:\/\//i, "").split("/")[0] || host;
              paint(s);
              setUpdStatus("这个源不行（" + bad + "：" + s.error + "），正在换下一个…", "warn");
              return;
            }
            if (s.running) {
              paint(s);
              if (!lastDraw && el > 5000 && !warned) setUpdStatus("已连上 " + host + "，正在等第一段数据…", "warn");
              return;
            }
            /* 下载已结束但网页还没收到结果：别继续显示旧进度 */
            if (!s.running && gotBytes === 0 && el > 15000 && !warned) {
              warned = true;
              setUpdStatus("下载一直没有数据过来：可能是网络拦了 " + host + "，换 WiFi 或稍后再点一次", "warn");
            }
          }).catch(() => {});
        }, 250);
      }
    } catch (e) {}
    /* 通道三：原生下载线程直接 eval（上面两条都失灵时唯一还活着的） */
    const d = await plugin.download({ urls: urls, size: r.size || 0, sha256: r.sha256 || "" });
    if (d && d.status === "needPermission") setUpdStatus("请允许「安装未知应用」，然后回来再点一次「立即更新」", "warn");
    else if (d && d.ok) {
      if (UI.updProgBar) UI.updProgBar.style.width = "100%";
      if (UI.updProg) UI.updProg.classList.remove("indet");
      setUpdStatus("下载完成，正在打开系统安装器…", "ok");
    }
    else {
      /* 失败时把不确定动画停掉，别让空进度条一直「跑」得像是还在下 */
      if (UI.updProg) UI.updProg.classList.remove("indet");
      setUpdStatus("更新失败：" + ((d && d.message) || "换网络再试一次"), "err");
    }
  } catch (e) {
    setUpdStatus("更新失败：" + ((e && e.message) || e), "err");
  } finally {
    if (timer) clearInterval(timer);
    UPD_PAINT = null;
    APP.updBusy = false;
    if (UI.updNow) { UI.updNow.disabled = false; UI.updNow.textContent = "立即更新"; }
    if (listener) { try { listener.remove(); } catch (e) {} }
  }
}

/* ===== 网页版更新提示 =====
   本地 HTML 的版本号比线上小，说明服务器已经换了新版本，提示用户刷新一次。
   安卓 App 走上面的发布页检查。 */
/* 慢网 / 省流量时跳过整页更新检查；空闲时再跑后台任务 */
function netCostly() {
  try {
    const c = navigator.connection || navigator.mozConnection || navigator.webkitConnection;
    if (!c) return false;
    if (c.saveData) return true;
    return c.effectiveType === "slow-2g" || c.effectiveType === "2g";
  } catch (e) { return false; }
}
function whenIdle(fn, timeout) {
  const run = () => { try { fn(); } catch (e) {} };
  if (window.requestIdleCallback) requestIdleCallback(run, { timeout: timeout || 3000 });
  else setTimeout(run, 400);
}
function cmpVer(a, b) {
  const pa = String(a).split(".").map(Number);
  const pb = String(b).split(".").map(Number);
  for (let i = 0; i < Math.max(pa.length, pb.length); i++) {
    const x = pa[i] || 0, y = pb[i] || 0;
    if (x !== y) return x > y ? 1 : -1;
  }
  return 0;
}
async function checkUpdate(force) {
  if (!force && netCostly()) return false;
  const native = isNativeApp();
  if (native) return checkNativeUpdate(!!force);
  if (!/^http/.test(location.protocol)) return false;
  try {
    const url = (location.pathname || "/index.html") + "?v=" + Date.now();
    const r = await fetch(url, { cache: "no-store" });
    APP.updLastCheck = Date.now();
    try { sessionStorage.setItem(UPD_TS_KEY, String(APP.updLastCheck)); } catch (e) {}
    if (!r.ok) throw new Error("HTTP " + r.status);
    const html = await r.text();
    let m = html.match(/const APP_VER = "([0-9.]+)"/);
    /* v1.29.0 起主脚本拆到 app.js，index.html 里不再有版本号：补一次 app.js 去读。
       老版本（单文件）仍然能被上面那行直接命中，两种部署方式都兼容。 */
    if (!m) {
      try {
        const r2 = await fetch("app.js?v=" + Date.now(), { cache: "no-store" });
        if (r2.ok) m = (await r2.text()).match(/const APP_VER = "([0-9.]+)"/);
      } catch (e) {}
    }
    if (!m) return false;
    if (cmpVer(m[1], APP_VER) > 0) {
      showUpdateTip(m[1], false);
      if (force) setUpdStatus("网页版有新版本 v" + m[1] + "，点顶部提示刷新" + updStamp(), "warn");
      return true;
    }
    if (force) setUpdStatus("网页版已是最新版本 v" + APP_VER + updStamp(), "ok");
    return false;
  } catch (e) {
    if (force) setUpdStatus("检查失败：" + ((e && e.message) || e) + updStamp(), "err");
    return false;
  }
}
function showUpdateTip(ver, native) {
  if (!UI.upTip) return;
  const txt = $("#upTipText");
  if (txt) txt.textContent = "发现新版本 " + ver;
  UI.upTip.classList.add("on");
  const b1 = $("#btnUpdate"), b2 = $("#btnUpdateLater");
  if (b1) b1.textContent = native ? "去更新" : "刷新";
  if (b1) b1.onclick = () => {
    UI.upTip.classList.remove("on");
    if (native) { if (APP.updInfo) showUpdateSheet(APP.updInfo); }
    else { try { location.reload(); } catch (e) {} }
  };
  if (b2) b2.onclick = () => UI.upTip.classList.remove("on");
}

/* ===== 本机中转地址（同一个 Wi-Fi 直接连这台电脑） ===== */
function setLanStatus(msg, state) {
  if (UI.lanHubStatusText) UI.lanHubStatusText.textContent = msg;
  if (UI.lanHubDot) UI.lanHubDot.className = "dot" + (state ? " " + state : "");
}
function renderLanSettings() {
  if (UI.lanHubUrl) UI.lanHubUrl.value = lanHubManual();   /* 自动模式留空，看状态栏 */
  const eff = lanHubUrl();
  if (!eff) { setLanStatus("还没有地址", "err"); return; }
  /* 状态栏不显示令牌：截图发出去不该带凭据 */
  const pub = (typeof hubIsPublic === "function" && hubIsPublic()) ? " · 公网" : "";
  setLanStatus("当前：" + stripToken(eff).replace(/^wss?:\/\//, "") + (lanHubManual() ? "（手填）" : "（自动）") + pub, "");
}
function saveLanCfg() {
  const raw = UI.lanHubUrl ? UI.lanHubUrl.value.trim() : "";
  if (raw && !normLanHub(raw)) { setLanStatus("地址不对，像 192.168.1.5:8080 这样", "err"); return false; }
  setLanHubUrl(raw);
  if (UI.lanHubUrl) UI.lanHubUrl.value = lanHubManual();
  /* 同一台机器：把「本机更新服务器」也指过去，更新检查与音频兜底复用同一个地址 */
  const eff = lanHubUrl();
  if (/^ws:\/\//i.test(eff)) {
    APP.updLocal = normUpdBase(eff.replace(/^ws:\/\//i, "http://").replace(/\/mqtt$/i, ""));
    try { localStorage.setItem(UPD_LOCAL_KEY, APP.updLocal); } catch (e) {}
    if (typeof renderUpdSettings === "function") renderUpdSettings();
  }
  renderLanSettings();
  return true;
}
function testLanHub() {
  const u = withToken(normLanHub(UI.lanHubUrl ? UI.lanHubUrl.value : "") || lanHubUrl());
  if (!u) { setLanStatus("地址不对", "err"); return; }
  setLanStatus("正在连 " + stripToken(u).replace(/^wss?:\/\//, "") + " …", "warn");
  let done = false, ws = null;
  const t0 = Date.now();
  const fin = (ok, msg) => {
    if (done) return;
    done = true;
    try { ws && ws.close(); } catch (e) {}
    setLanStatus(msg, ok ? "ok" : "err");
    if (ok) { if (UI.lanHubUrl) UI.lanHubUrl.value = stripToken(u); saveLanCfg(); setLanStatus(msg, "ok"); }
  };
  try { ws = new WebSocket(u, ["mqtt"]); } catch (e) { fin(false, "地址不合法"); return; }
  const timer = setTimeout(() => fin(false, "3 秒没响应（电脑没开或不在同一个 Wi-Fi）"), 3000);
  ws.onopen = () => { clearTimeout(timer); fin(true, "连上了，" + (Date.now() - t0) + "ms"); };
  ws.onerror = () => { clearTimeout(timer); fin(false, "连不上（电脑上的服务是不是没在跑）"); };
}

/* 更新设置与检查时机：启动空闲时查一次、回到前台（1 小时节流）、每 6 小时、设置里手动 */
renderUpdSettings();
if (UI.updAuto) UI.updAuto.onchange = () => {
  saveUpdCfg();
  renderUpdSettings();
  if (APP.updAuto) checkUpdate(true);
};
if (UI.updUrl) {
  UI.updUrl.onchange = () => { saveUpdCfg(); renderUpdSettings(); };
  UI.updUrl.onblur = saveUpdCfg;
}
if ($("#btnUpdCheck")) $("#btnUpdCheck").onclick = () => { saveUpdCfg(); checkUpdate(true); };
/* 本机中转地址：输入即保存（失焦/回车），旁边「测试」直接握手一次看毫秒数 */
if (UI.lanHubUrl) {
  UI.lanHubUrl.onchange = () => { saveLanCfg(); };
  UI.lanHubUrl.onblur = () => { saveLanCfg(); };
}
if ($("#btnLanTest")) $("#btnLanTest").onclick = testLanHub;
renderLanSettings();
if (UI.updNow) UI.updNow.onclick = startNativeUpdate;
if (UI.updLater) UI.updLater.onclick = closeSheets;

/* 同一个会话里 1 小时内不重复检查 */
if (Date.now() - APP.updLastCheck > 60 * 60 * 1000) whenIdle(() => checkUpdate(false), 4500);
document.addEventListener("visibilitychange", () => {
  if (document.hidden) return;
  if (Date.now() - APP.updLastCheck < 60 * 60 * 1000) return;
  checkUpdate(false);
});
setInterval(() => { if (!document.hidden) checkUpdate(false); }, 6 * 60 * 60 * 1000);

/* 首屏检查 */
if (!window.RTCPeerConnection) {
  setConn("当前浏览器不支持点对点直连，请用 Chrome 打开", "err");
}
setConn("未连接", "");

/* ===================== v1.24.0：播放页三页签 + 底部播放条 ===================== */
/* 结构与「音乐播放器」对齐：顶部队列/歌曲/歌词三页签、圆形封面、六键小工具行、
   进度条、五键控制（随机/上一/播放/下一/循环），底部常驻播放条 64dp。 */
let _stLrcKey = "", _stQKey = "", _bbKey = "";


const ICON = {
  play: '<svg viewBox="0 0 24 24" fill="currentColor"><path d="M8 5.2v13.6L19 12z"/></svg>',
  pause: '<svg viewBox="0 0 24 24" fill="currentColor"><rect x="7" y="5" width="3.6" height="14" rx="1"/><rect x="13.4" y="5" width="3.6" height="14" rx="1"/></svg>',
  prev: '<svg viewBox="0 0 24 24" fill="currentColor"><rect x="5.5" y="5" width="2.2" height="14" rx="1"/><path d="M19 5.6v12.8L8.5 12z"/></svg>',
  next: '<svg viewBox="0 0 24 24" fill="currentColor"><rect x="16.3" y="5" width="2.2" height="14" rx="1"/><path d="M5 5.6v12.8L15.5 12z"/></svg>',
  shuffle: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M16.5 4.5H20V8"/><path d="M20 4.5l-5.6 5.6"/><path d="M16.5 19.5H20V16"/><path d="M20 19.5l-5.6-5.6"/><path d="M4 6h2.6L14.4 14"/><path d="M4 18h2.6l2.2-2.2"/><path d="M14.4 10l1.4-1.4"/></svg>',
  repeat: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M17 3.5l3 3-3 3"/><path d="M20 6.5H7.5A4 4 0 0 0 3.5 10.5v.5"/><path d="M7 20.5l-3-3 3-3"/><path d="M4 17.5h12.5a4 4 0 0 0 4-4V13"/></svg>',
  speed: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><path d="M4 16.5a8 8 0 1 1 16 0"/><path d="M12 16.5l3.6-4.6"/></svg>',
  eq: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M6 10v8"/><path d="M12 5v13"/><path d="M18 12v6"/></svg>',
  heart: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linejoin="round"><path d="M12 19.5S5 15.2 5 10.6A3.6 3.6 0 0 1 12 8.6a3.6 3.6 0 0 1 7 2c0 4.6-7 8.9-7 8.9z"/></svg>',
  heartOn: '<svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 19.5S5 15.2 5 10.6A3.6 3.6 0 0 1 12 8.6a3.6 3.6 0 0 1 7 2c0 4.6-7 8.9-7 8.9z"/></svg>',
  plus: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><path d="M12 5.5v13M5.5 12h13"/></svg>',
  timer: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><circle cx="12" cy="13.5" r="6.5"/><path d="M12 10.5v3l2 1.2"/><path d="M9.5 3.5h5"/></svg>',
  volume: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M4 9.5h3L11.5 6v12L7 14.5H4z"/><path d="M15 9.5a4 4 0 0 1 0 5"/><path d="M17.6 7a7.5 7.5 0 0 1 0 10"/></svg>',
  queue: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><path d="M4 6.5h16M4 12h16M4 17.5h9"/></svg>',
  note: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><circle cx="7" cy="17.5" r="2.5"/><circle cx="17.5" cy="15.5" r="2.5"/><path d="M9.5 17.5V6.8l10-2v10.7"/></svg>',
  text: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><path d="M5 6.5h14M5 12h9M5 17.5h12"/></svg>'
};
function paintStageIcons() {
  const map = {
    stagePrev: "prev", stageNext: "next", stageShuffle: "shuffle", stageRepeat: "repeat",
    stSpeed: "speed", stSound: "eq", stAdd: "plus", stSleep: "timer", stVol: "volume",
    btnPrev: "prev", btnNext: "next"
  };
  Object.keys(map).forEach((id) => {
    const el = document.getElementById(id);
    if (el) el.innerHTML = ICON[map[id]] || "";
  });
  const tIco = { queue: "queue", song: "note", lyric: "text" };
  const tabs = document.querySelectorAll("#stageTabs .stageTab");
  for (let i = 0; i < tabs.length; i++) {
    const ico = tabs[i].querySelector(".stIco");
    if (ico) ico.innerHTML = ICON[tIco[tabs[i].getAttribute("data-stab")] || "note"];
  }
  const bn = document.getElementById("bbNextBtn");
  if (bn) bn.innerHTML = ICON.next;
  _playState = null; /* 强制重画一次播放键图标 */
  paintPlaySvgs();
}
let _playState = null;
/* 播放/暂停图标：三处按钮（主界面、全屏页、底部条）以前各自被 tick、renderStage、
   loadTrackAudio 反复写，写进去的还是同一串字符 —— 每次都是替换文本节点，白白触发样式与布局。
   现在只由这里写，且状态没变直接返回。用文本而不是 ICON 里的 SVG，是为了跟各按钮原有的
   ▶ / ❚❚ 观感保持一致（换成 SVG 会变成灰色的另一副样子）。 */
function paintPlaySvgs() {
  const paused = !!audio.paused;
  if (_playState === paused) return;
  _playState = paused;
  const g = paused ? "▶" : "❚❚";
  if (UI.stagePlay) UI.stagePlay.textContent = g;
  const b1 = document.getElementById("bbPlay");
  if (b1) b1.textContent = g;
  if (UI.btnPlay) UI.btnPlay.textContent = g;
}

function setStageTab(name) {
  if (["song", "lyric", "queue"].indexOf(name) < 0) name = "song";
  APP.stab = name;
  const map = { song: "stagePaneSong", lyric: "stagePaneLyric", queue: "stagePaneQueue" };
  Object.keys(map).forEach((k) => {
    const el = document.getElementById(map[k]);
    if (el) el.classList.toggle("on", k === name);
  });
  const tabs = document.querySelectorAll("#stageTabs .stageTab");
  for (let i = 0; i < tabs.length; i++) {
    tabs[i].classList.toggle("on", tabs[i].getAttribute("data-stab") === name);
  }
  if (name === "lyric") { _stLrcKey = ""; renderStageLyric(); }
  if (name === "queue") { _stQKey = ""; renderStageQueue(); }
}

function renderStageLyric() {
  const box = document.getElementById("stLrcBox");
  if (!box || (APP.stab || "song") !== "lyric") return;
  const t = findTrack(APP.curId);
  if (!t) { box.innerHTML = ""; return; }
  const lrc = Array.isArray(t.lrc) ? t.lrc : null;
  if (!lrc || !lrc.length) {
    if (_stLrcKey !== "none:" + t.id) {
      _stLrcKey = "none:" + t.id;
      box.innerHTML = '<div class="stLrcLine">' +
        (t.lrcText ? "这首歌只有纯文本歌词，回主界面看完整版" : "还没有歌词，回播放页点「找歌词」") + "</div>";
    }
    return;
  }
  const cur = audio.currentTime - (APP.lrcOff || 0);
  let idx = -1;
  for (let i = 0; i < lrc.length; i++) { if (lrc[i].t <= cur + 0.05) idx = i; else break; }
  const key = t.id + ":" + idx;
  if (_stLrcKey === key) return;
  _stLrcKey = key;
  const from = Math.max(0, idx - 5);
  const to = Math.min(lrc.length, idx + 9);
  let html = "";
  for (let i = from; i < to; i++) {
    html += '<div class="stLrcLine' + (i === idx ? " on" : "") + '">' +
      esc(lrc[i].text || "♪") + "</div>";
  }
  box.innerHTML = html;
  const on = box.querySelector(".stLrcLine.on");
  if (on && on.scrollIntoView) on.scrollIntoView({ block: "center" });
}

function renderStageQueue() {
  const box = document.getElementById("stQueueBox");
  if (!box || (APP.stab || "song") !== "queue") return;
  const cur = findTrack(APP.curId);
  let rest = [];
  try { rest = upcomingList() || []; } catch (e) { rest = []; }
  const key = (cur ? cur.id : "") + ":" + rest.length;
  if (_stQKey === key) return;
  _stQKey = key;
  let html = "";
  if (cur) {
    html += '<div class="stQItem cur" data-id="' + cur.id + '">' +
      (cur.coverUrl ? '<img src="' + esc(cur.coverUrl) + '" alt="" />' : '<span class="stQPh">♪</span>') +
      '<div class="stQMain"><div class="stQName">' + esc(cur.name || "") + "</div>" +
      '<div class="stQMeta">正在播放 · ' + esc(cur.artist || "") + "</div></div></div>";
  }
  html += rest.slice(0, 60).map((t) =>
    '<div class="stQItem" data-id="' + t.id + '">' +
    (t.coverUrl ? '<img src="' + esc(t.coverUrl) + '" alt="" />' : '<span class="stQPh">♪</span>') +
    '<div class="stQMain"><div class="stQName">' + esc(t.name || "") + "</div>" +
    '<div class="stQMeta">' + esc(t.artist || "") + (t.dur ? " · " + fmtTime(t.dur) : "") + "</div></div></div>"
  ).join("");
  if (!html) html = '<div class="stLrcLine" style="padding:20px 0">还没开始播放</div>';
  box.innerHTML = html;
  const rows = box.querySelectorAll(".stQItem");
  for (let i = 0; i < rows.length; i++) {
    rows[i].onclick = () => {
      const id = rows[i].getAttribute("data-id");
      if (id) { selectTrack(id, true); setStageTab("song"); }
    };
  }
}

let _stFavOn = null;
function renderStageExtra() {
  const st = UI.stage;
  if (!st || st.classList.contains("hidden")) return;
  renderStageLyric();
  renderStageQueue();
  const sh = document.getElementById("stageShuffle");
  if (sh) sh.classList.toggle("on", !!APP.shuffle);
  const rp = document.getElementById("stageRepeat");
  if (rp) {
    const m = Number(APP.repeat) || 0;
    rp.classList.toggle("on", m !== 0);
    const rpTx = m === 2 ? "⟳¹" : "⟳";
    if (rp.textContent !== rpTx) rp.textContent = rpTx;
  }
  /* 收藏图标是 innerHTML 重建 SVG：以前每 250ms 无条件重建一次，等于每秒解析 4 次 HTML、
     换 4 次子节点。这里只在收藏状态真的变了才重建。 */
  const fav = document.getElementById("stFav");
  if (fav) {
    const t = findTrack(APP.curId);
    const on = !!(t && t.fav);
    if (_stFavOn !== on) {
      _stFavOn = on;
      fav.innerHTML = ICON[on ? "heartOn" : "heart"];
      fav.classList.toggle("on", on);
    }
  }
  paintPlaySvgs();
  const sv = document.getElementById("stageVol");
  if (sv && document.activeElement !== sv) {
    const vv = UI.vol ? Number(UI.vol.value) / 100 : audio.volume;
    if (Math.abs(Number(sv.value) - vv) > 0.005) sv.value = vv;
  }
  const saved = document.getElementById("stSpeed");
  if (saved) saved.classList.toggle("on", Math.abs((audio.playbackRate || 1) - 1) > 0.01);
}

/* 底部条也被 tick 每 250ms 调一次。以前这里每次都要 querySelector 全文档找 .sheet.on、
   两次 getElementById，然后把歌名/歌手/进度条宽度全部重写一遍。
   现在：状态查 UISTATE（1.31.0 起是唯一真相源）、DOM 引用缓存、写入前比对旧值。 */
const _bbC = { show: null, name: "", artist: "", prog: "", cover: "" };
let _bbBar = null, _bbPtab = null;
function renderBotBar() {
  const bar = _bbBar || (_bbBar = document.getElementById("botBar"));
  if (!bar) return;
  const t = findTrack(APP.curId);
  const stageOpen = !!(UI.stage && !UI.stage.classList.contains("hidden"));
  const onHome = !!(UI.cardHome && !UI.cardHome.classList.contains("hidden"));
  /* 播放页自身已有全套控制（封面/进度/三键/工具行），底部条只留给歌词页与歌单页，
     否则两层播放控件叠在一起，还会盖住页面底部内容 */
  const _pp = _bbPtab || (_bbPtab = document.getElementById("ptabPlay"));
  const onPlayTab = !!(_pp && !_pp.classList.contains("hidden"));
  /* 抽屉打开时也别露出来，否则会从抽屉底部透出来压住列表 */
  const sheetOpen = !!UISTATE.sheet;
  const show = !!t && !stageOpen && !onHome && !onPlayTab && !sheetOpen;
  if (_bbC.show !== show) {
    _bbC.show = show;
    bar.classList.toggle("hidden", !show);
    document.body.classList.toggle("hasBot", show);
  }
  if (!show) return;
  const img = document.getElementById("bbCover");
  if (img) {
    const cu = t.coverUrl || "";
    if (_bbC.cover !== cu) {
      _bbC.cover = cu;
      if (cu) img.src = t.coverUrl; else if (img.getAttribute("src")) img.removeAttribute("src");
    }
  }
  const nameEl = document.getElementById("bbName");
  const nameTxt = biPretty(t.name) || t.name || "—";
  if (nameEl && _bbC.name !== nameTxt) { _bbC.name = nameTxt; nameEl.textContent = nameTxt; }
  const arEl = document.getElementById("bbArtist");
  const arTxt = t.coverArtist || t.artist || "";
  if (arEl && _bbC.artist !== arTxt) { _bbC.artist = arTxt; arEl.textContent = arTxt; }
  const d = audio.duration || 0;
  const fill = document.getElementById("bbProgFill");
  if (fill) {
    const w = (d > 0 ? Math.min(100, (audio.currentTime / d) * 100) : 0).toFixed(1) + "%";
    if (_bbC.prog !== w) { _bbC.prog = w; fill.style.width = w; }
  }
  paintPlaySvgs();
  const key = t.id + ":" + (APP.curId === t.id);
  if (_bbKey !== key) {
    _bbKey = key;
    let rest = [];
    try { rest = upcomingList() || []; } catch (e) { rest = []; }
    const nx = document.getElementById("bbNext");
    if (nx) nx.textContent = rest.length && rest[0] ? "下一首 " + (rest[0].name || "") : "";
    const cnt = document.getElementById("bbCount");
    if (cnt) {
      let all = [];
      try { all = activeTracks() || []; } catch (e) { all = []; }
      const i = all.findIndex((x) => x.id === APP.curId);
      cnt.textContent = all.length ? ((i >= 0 ? i + 1 : 1) + "/" + all.length) : "0/0";
    }
  }
}

/* 绑定：三页签 / 更多 / 六键小工具 / 五键控制 / 底部条 */
(function bindStageUI() {
  const tabs = document.querySelectorAll("#stageTabs .stageTab");
  for (let i = 0; i < tabs.length; i++) {
    tabs[i].onclick = () => setStageTab(tabs[i].getAttribute("data-stab"));
  }
  const more = document.getElementById("stageMore");
  if (more) more.onclick = () => {
    const row = document.getElementById("stageMoreRow");
    if (row) row.classList.toggle("on");
  };
  const sp = document.getElementById("stSpeed");
  if (sp) sp.onclick = () => {
    const a = document.getElementById("stageSpeedRow");
    const b = document.getElementById("stageSpdCustom");
    const on = a && a.classList.contains("show");
    if (a) a.classList.toggle("show", !on);
    if (b) b.classList.toggle("show", !on);
    renderStage();
  };
  const sd = document.getElementById("stSound");
  if (sd) sd.onclick = () => openSheet("sound");
  const fav = document.getElementById("stFav");
  if (fav) fav.onclick = () => {
    if (!APP.curId) return;
    toggleFav(APP.curId);
    renderStageExtra();
  };
  const add = document.getElementById("stAdd");
  if (add) add.onclick = () => { if (APP.curId) openChoose(APP.curId); };
  const slp = document.getElementById("stSleep");
  if (slp) slp.onclick = () => { const b = document.getElementById("btnSleep"); if (b) b.click(); };
  const vol = document.getElementById("stVol");
  if (vol) vol.onclick = () => {
    const w = document.getElementById("stageVolWrap");
    if (w) w.classList.toggle("hidden");
    renderStageExtra();
  };
  const sVol = document.getElementById("stageVol");
  if (sVol) sVol.oninput = () => {
    if (UI.vol) UI.vol.value = String(Math.round(Number(sVol.value) * 100));
    applyVol();
  };
  const shf = document.getElementById("stageShuffle");
  if (shf) shf.onclick = () => {
    const b = document.getElementById("btnShuffle");
    if (b) { b.click(); renderStageExtra(); }
  };
  const rpt = document.getElementById("stageRepeat");
  if (rpt) rpt.onclick = () => {
    const b = document.getElementById("btnRepeat");
    if (b) { b.click(); renderStageExtra(); }
  };
  const bar = document.getElementById("botBar");
  if (bar) bar.onclick = (e) => {
    if (e.target.closest("#bbPlay") || e.target.closest("#bbNextBtn")) return;
    openStage();
  };
  const bp = document.getElementById("bbPlay");
  if (bp) bp.onclick = (e) => { e.stopPropagation(); const b = document.getElementById("btnPlay"); if (b) b.click(); };
  const bn = document.getElementById("bbNextBtn");
  if (bn) bn.onclick = (e) => { e.stopPropagation(); const b = document.getElementById("btnNext"); if (b) b.click(); };
  try { paintStageIcons(); } catch (e) {}
  paintPlaySvgs();
})();

/* ===================== 系统返回键：逐层后退 ===================== */
/* 安卓返回键 / 浏览器后退：关弹层 → 收全屏播放页 → 退选择模式 → 退房间 → 回首页 → 最后才退出 App。
   做法是在历史栈里常驻一条「守卫」记录：只要不在首页就保证 canGoBack()=true，
   返回键先被 popstate 吃掉用来退一层，退到首页时把守卫删掉，这时再按返回系统才会退出。 */
var _backGuard = false, _selfPop = false, _selfPopTimer = 0, _inSheetOpen = false;

function backMaskOn() { return !!UISTATE.sheet; }
function backStageOn() { return !!(UI.stage && !UI.stage.classList.contains("hidden")); }
function backConnOn() { return !!(UI.cardConn && !UI.cardConn.classList.contains("hidden")); }
function backPlayerOn() { return !!(UI.cardPlayer && !UI.cardPlayer.classList.contains("hidden")); }
function backHomeOn() { return !!(UI.cardHome && !UI.cardHome.classList.contains("hidden")); }
function backPlsOn() { const el = document.getElementById("cardPls"); return !!(el && !el.classList.contains("hidden")); }
function backLobbyOn() {
  const b = document.getElementById("lobbyBox");
  return !!(b && !b.classList.contains("hidden"));
}
function backAtRoot() {
  return backHomeOn() && !backConnOn() && !backPlayerOn() && !backStageOn() && !backPlsOn()
    && !backMaskOn() && !backLobbyOn() && !APP.sel && !APP.reorder;
}
/* 退一层：返回 true 表示这一下返回被内部消化掉了 */
function backStep() {
  /* 小菜单浮在抽屉/播放页上面：返回第一下先收它 */
  if (closeMenus()) return true;
  if (backMaskOn()) { closeSheets(); return true; }
  if (backStageOn()) { closeStage(); return true; }
  if (APP.sel) { setSel(false); return true; }
  if (APP.reorder) { setReorder(false); return true; }
  if (backLobbyOn()) {
    try { closeLobbyClient(); } catch (e) { show(UI.lobbyBox, false); }
    return true;
  }
  if (backPlsOn()) { goHome(); return true; }
  if (backPlayerOn() || backConnOn()) {   // 房间内会先弹「确定退出房间」确认
    goHome();
    return true;
  }
  return false;
}
/* 原生 App 的返回键由 MainActivity 转进来（Capacitor 6 自己不管返回键，
   不接管就是直接 finish 退回桌面）。返回 true = 这一下已经被界面吞掉，
   原生那边就什么都不做；返回 false = 已经在首页，交给原生退到桌面。 */
window.__nativeBack = function () {
  try {
    if (!isNativeApp()) return false;
    /* 小菜单开着的时候，返回先把菜单收起来，别直接退一层界面（backStep 里统一处理） */
    return !!backStep();
  } catch (e) { return false; }
};

/* 回到首页后把守卫记录吃掉，让系统返回键恢复成「退出 App」 */
function dropBackGuard() {
  _backGuard = false;
  _selfPop = true;
  clearTimeout(_selfPopTimer);
  _selfPopTimer = setTimeout(() => { _selfPop = false; }, 700);
  try { history.back(); } catch (e) { _selfPop = false; }
}
function syncBackGuard() {
  /* 原生 App：返回键直接由 MainActivity 转给 __nativeBack()，不再往 history 里塞守卫。
     以前这套 popstate 守卫在 WebView 里收不到消息（原生根本没调 canGoBack），
     守卫记录只会白占一条历史。 */
  if (isNativeApp()) return;
  if (backAtRoot()) { if (_backGuard) dropBackGuard(); return; }
  if (_backGuard) return;
  try { history.pushState({ duetBack: 1 }, ""); _backGuard = true; } catch (e) {}
}
window.addEventListener("popstate", () => {
  if (_selfPop) { _selfPop = false; clearTimeout(_selfPopTimer); return; }   // 自己调 back() 引起的，忽略
  _backGuard = false;
  try { backStep(); } catch (e) {}
  syncBackGuard();
});
