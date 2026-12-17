// ═══════════════════════════════════════════════════════════════
// SANKI BUSINESS OS — server.js  v4.0
// Velocity API Direct + Shopify webhooks + full automation
// ═══════════════════════════════════════════════════════════════
const express = require('express');
const compression = require('compression');
const path    = require('path');
const fs      = require('fs');
const crypto  = require('crypto');
const multer  = require('multer');
const Jimp    = require('jimp');
const { gate } = require('./auth');
const { shopifyClient } = require('./modules/shopify-client');
const { buildExactPlan, normalizeSku } = require('./modules/exact-inventory-reconcile');
require('dotenv').config();

// Multer — memory storage for remittance Excel upload (no disk needed)
const upload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 10 * 1024 * 1024 } });

// Atomic JSON write: write to a temp file on the same volume, then rename.
// rename() is atomic on a single filesystem, so a crash mid-write can never
// leave a truncated/corrupt JSON file that bricks loading on next boot.
function atomicWrite(filePath, data) {
  const tmp = filePath + '.tmp-' + process.pid + '-' + Date.now();
  fs.writeFileSync(tmp, data);
  fs.renameSync(tmp, filePath);
}

const app  = express();
const PORT = process.env.PORT || 3000;

// Webhook endpoints need raw body — must come BEFORE express.json()
app.use('/api/webhooks/shopify',  express.raw({ type: 'application/json' }));
app.use('/api/webhooks/velocity', express.raw({ type: 'application/json' }));
app.use(express.json({ limit: '10mb' }));

// AUTH GATE (findings #1–#4) — protects all pages + /api/* except webhooks
// and /api/health. Must come BEFORE static so HTML is not served unauthenticated.
app.use(gate);

// Accounting and reconciliation responses can contain long evidence histories.
// Compress them in transit so growing ledgers do not make every page reload pay
// the full JSON/HTML byte cost. Small responses are left untouched.
app.use(compression({ threshold: 1024 }));

app.use(express.static(path.join(__dirname, 'public'), {
  etag: false,
  setHeaders: (res, fp) => {
    if (fp.endsWith('.html') || /^meta-(ads|linked-workspace|insight-controls)\.(js|css)$/.test(path.basename(fp))) {
      res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate');
      res.setHeader('Pragma', 'no-cache');
      res.setHeader('Expires', '0');
    }
  }
}));

// ── Environment ───────────────────────────────────────────────
const SHOPIFY_STORE          = process.env.SHOPIFY_STORE;
const SHOPIFY_TOKEN          = process.env.SHOPIFY_ACCESS_TOKEN;
const SHOPIFY_WEBHOOK_SECRET = process.env.SHOPIFY_WEBHOOK_SECRET || '';
const VELOCITY_WEBHOOK_TOKEN = process.env.VELOCITY_WEBHOOK_TOKEN || ''; // shared secret for Velocity webhook (?token= or x-webhook-token)
const BITESPEED_API_KEY      = process.env.BITESPEED_API_KEY;
const BITESPEED_APP_ID       = process.env.BITESPEED_APP_ID;
const VELOCITY_API_KEY       = process.env.VELOCITY_API_KEY;    // direct token (long-lived)
const VELOCITY_USERNAME      = process.env.VELOCITY_USERNAME;   // mobile with country code e.g. +91XXXXXXXXXX
const VELOCITY_PASSWORD      = process.env.VELOCITY_PASSWORD;   // Velocity portal password
const VELOCITY_BASE          = 'https://shazam.velocity.in/custom/api/v1';
// Public origin for self-ping + webhook URLs. Prefer explicit SELF_URL, then the
// platform-provided public domain (Railway/Render), then localhost for dev.
const SELF_URL               = process.env.SELF_URL
                             || process.env.RENDER_EXTERNAL_URL
                             || (process.env.RAILWAY_PUBLIC_DOMAIN ? `https://${process.env.RAILWAY_PUBLIC_DOMAIN}` : null)
                             || `http://localhost:${PORT}`;
const RUNTIME_DATA_DIR       = process.env.DATA_PATH
                             ? path.dirname(process.env.DATA_PATH)
                             : __dirname;

// Reclaim abandoned uploads before any module tries to atomically save its
// JSON store. A filename is retained whenever any persisted JSON record still
// references it; only unreferenced files in known upload/statement folders and
// failed atomic-write temporary files are removed.
function sweepAbandonedRuntimeFiles() {
  let jsonCorpus='';
  try {
    for(const name of fs.readdirSync(RUNTIME_DATA_DIR)){
      if(!name.endsWith('.json'))continue;
      try { jsonCorpus+='\n'+fs.readFileSync(path.join(RUNTIME_DATA_DIR,name),'utf8'); } catch {}
    }
  } catch { return {removed:0,freedBytes:0}; }
  const managedDirs=['expense-proofs','bank-statement-drafts','bank-statements','credit-card-statements','fresh-candidates','casuals-candidates','procurement-photos'];
  let removed=0,freedBytes=0;
  for(const dirName of managedDirs){
    const dir=path.join(RUNTIME_DATA_DIR,dirName);let names=[];
    try { names=fs.readdirSync(dir); } catch { continue; }
    for(const name of names){
      const file=path.join(dir,name);let stat;
      try { stat=fs.statSync(file); } catch { continue; }
      if(!stat.isFile()||jsonCorpus.includes(name))continue;
      try { fs.unlinkSync(file);removed++;freedBytes+=stat.size; } catch {}
    }
  }
  try {
    for(const name of fs.readdirSync(RUNTIME_DATA_DIR)){
      if(!/\.tmp-(?:cc-)?\d+-\d+$/.test(name))continue;
      const file=path.join(RUNTIME_DATA_DIR,name);let stat;
      try { stat=fs.statSync(file);if(!stat.isFile())continue;fs.unlinkSync(file);removed++;freedBytes+=stat.size; } catch {}
    }
  } catch {}
  return {removed,freedBytes};
}
const RUN_STORAGE_MAINTENANCE=/^(?:1|true|yes)$/i.test(String(process.env.RUN_STORAGE_MAINTENANCE||''));
if(RUN_STORAGE_MAINTENANCE){
  try {
    const swept=sweepAbandonedRuntimeFiles();
    if(swept.removed)console.log('[storage] removed '+swept.removed+' abandoned file(s), freed '+(swept.freedBytes/1048576).toFixed(2)+' MB');
  } catch(error) { console.error('[storage] abandoned-file sweep failed safely:',error); }
}

// Resumable recovery for a full volume. Linked files are never deleted. Large
// JPEGs in the main proof/photo archives are decoded completely before their
// original is touched, then overwritten only when the readable replacement is
// materially smaller. A restart resumes safely; accounting JSON is never edited.
async function recoverExpenseProofStorage(){
  let compressed=0,freedBytes=0;
  const archives=[['expense-proofs',1400,62,90],['fresh-candidates',1600,68,150],['casuals-candidates',1600,68,150],['procurement-photos',1600,68,150]];
  for(const [dirName,max,quality,minKb] of archives){
    const dir=path.join(RUNTIME_DATA_DIR,dirName);let names=[];
    try{names=fs.readdirSync(dir).filter(name=>/\.jpe?g$/i.test(name));}catch{continue;}
    for(const name of names){
      const fp=path.join(dir,name);let before=0;
      try{before=fs.statSync(fp).size;if(before<minKb*1024)continue;const image=await Jimp.read(fp);if(image.bitmap.width>max||image.bitmap.height>max)image.scaleToFit(max,max);const replacement=await image.quality(quality).getBufferAsync(Jimp.MIME_JPEG);if(replacement.length>=before*.97)continue;fs.writeFileSync(fp,replacement);compressed++;freedBytes+=before-replacement.length;}catch(error){console.warn('[storage] skipped '+dirName+'/'+name+': '+String(error&&error.code||error&&error.message||error));}
    }
  }
  if(compressed)console.log('[storage] compressed '+compressed+' retained image(s), freed '+(freedBytes/1048576).toFixed(2)+' MB');
}

// Owner-confirmed one-time accounting reset: preserve master/configuration
// data while removing transactions before 22 August 2026.
if (String(process.env.RAILWAY_ENVIRONMENT_NAME || '').toLowerCase() === 'production') {
  try {
    const result = require('./modules/one-time-accounting-reset').runOneTimeAccountingReset();
    if (result.ran) console.log('[accounting-reset] completed from', result.cutoffDay);
  } catch (error) {
    console.error('[accounting-reset] failed safely; startup continues without marking completion:', error);
  }
}

// ── Webhook authentication ────────────────────────────────────────
// Shopify signs every webhook with HMAC-SHA256(rawBody, secret) in the
// X-Shopify-Hmac-Sha256 header. We verify it timing-safely over the RAW
// request body (express.raw gives us the Buffer). Production webhooks fail
// closed when their secret is missing; accepting unsigned operational events
// is more dangerous than temporarily disabling ingestion.
let __webhookWarned = false;
function verifyShopifyWebhook(req) {
  if (!SHOPIFY_WEBHOOK_SECRET) {
    if (!__webhookWarned) {
      console.error('[webhook] SHOPIFY_WEBHOOK_SECRET is NOT set — Shopify webhooks are disabled.');
      __webhookWarned = true;
    }
    return false;
  }
  const provided = req.get('X-Shopify-Hmac-Sha256') || '';
  if (!provided) return false;
  const raw = Buffer.isBuffer(req.body) ? req.body
            : Buffer.from(typeof req.body === 'string' ? req.body : JSON.stringify(req.body || ''), 'utf8');
  const digest = crypto.createHmac('sha256', SHOPIFY_WEBHOOK_SECRET).update(raw).digest('base64');
  const a = Buffer.from(digest);
  const b = Buffer.from(provided);
  if (a.length !== b.length) return false;
  try { return crypto.timingSafeEqual(a, b); } catch { return false; }
}

// Velocity has no documented HMAC scheme, so require a shared token as
// ?token= or x-webhook-token. Missing configuration disables the webhook.
function verifyVelocityWebhook(req) {
  if (!VELOCITY_WEBHOOK_TOKEN) return false;
  const provided = req.get('x-webhook-token') || req.query.token || '';
  if (!provided) return false;
  const a = Buffer.from(String(provided));
  const b = Buffer.from(VELOCITY_WEBHOOK_TOKEN);
  if (a.length !== b.length) return false;
  try { return crypto.timingSafeEqual(a, b); } catch { return false; }
}

// ════════════════════════════════════════════════════════════════
//  VELOCITY TOKEN MANAGEMENT  (24-hour tokens, auto-refresh)
// ════════════════════════════════════════════════════════════════
let velToken = null;
let velTokenExpiry = 0;

async function getVelToken() {
  // Still valid (with 5-min buffer)?
  if (velToken && Date.now() < velTokenExpiry - 5 * 60 * 1000) return velToken;

  // Try VELOCITY_API_KEY as direct long-lived token first
  if (VELOCITY_API_KEY && !VELOCITY_USERNAME) {
    velToken = /^Bearer\s/i.test(VELOCITY_API_KEY) ? VELOCITY_API_KEY : 'Bearer ' + VELOCITY_API_KEY;
    velTokenExpiry = Date.now() + 23 * 60 * 60 * 1000; // assume 23 h
    return velToken;
  }

  // Username + password → get fresh token
  if (!VELOCITY_USERNAME || !VELOCITY_PASSWORD) {
    throw new Error('Set VELOCITY_USERNAME + VELOCITY_PASSWORD (or VELOCITY_API_KEY) in Render Environment');
  }
  const fetch = require('node-fetch');

  // Velocity Express uses 'mobile' + 'password' — try both field name variants
  const bodies = [
    { mobile:   VELOCITY_USERNAME, password: VELOCITY_PASSWORD },
    { username: VELOCITY_USERNAME, password: VELOCITY_PASSWORD },
    { email:    VELOCITY_USERNAME, password: VELOCITY_PASSWORD },
    { phone:    VELOCITY_USERNAME, password: VELOCITY_PASSWORD },
  ];

  let lastResp = null;
  for (const body of bodies) {
    const r = await fetch(`${VELOCITY_BASE}/auth-token`, {
      method:  'POST',
      headers: { 'Content-Type': 'application/json' },
      body:    JSON.stringify(body)
    });
    const d = await r.json();
    lastResp = d;
    const tok = d.token || d.access_token || d.data?.token || d.result?.token;
    if (tok) {
      velToken = tok;
      velTokenExpiry = d.expires_at
        ? new Date(d.expires_at).getTime()
        : Date.now() + 23 * 60 * 60 * 1000;
      console.log(`[velocity] ✅ Token refreshed using fields: ${Object.keys(body).join('+')}, expires: ${d.expires_at}`);
      return velToken;
    }
  }
  throw new Error('Velocity auth failed — tried mobile/username/email/phone. Response: ' + JSON.stringify(lastResp));
}

// ════════════════════════════════════════════════════════════════
//  VELOCITY STATUS MAP  (all 20+ Velocity statuses → internal)
// ════════════════════════════════════════════════════════════════
const VEL_STATUS_MAP = {
  pending:                  'not_shipped',
  rejected:                 'cancelled',
  processing:               'not_shipped',
  ready_for_pickup:         'ready_for_pickup',
  pickup_scheduled:         'ready_for_pickup',
  not_picked:               'ready_for_pickup',
  in_transit:               'in_transit',
  out_for_delivery:         'out_for_delivery',
  delivered:                'delivered',
  ndr_raised:               'ndr',
  need_attention:           'ndr',
  reattempt_delivery:       'ndr',
  cancelled:                'cancelled',
  lost:                     'rto',
  rto_initiated:            'rto',
  rto_cancelled:            'in_transit',
  rto_in_transit:           'rto',
  rto_need_attention:       'rto',
  rto_delivered:            'rto',
  externally_fulfilled:     'in_transit',
  return_pickup_scheduled:  'rto',
  return_not_picked:        'rto',
  return_qc_failed:         'rto',
  return_in_transit:        'rto',
  return_delivered:         'rto',
  return_cancelled:         'rto',
  return_ndr_raised:        'rto'
};

function normalizeVelStatus(raw) {
  const s = (raw || '').toLowerCase().trim();
  if (VEL_STATUS_MAP[s]) return VEL_STATUS_MAP[s];
  // Fuzzy fallback
  if (s.includes('deliver') && !s.includes('rto') && !s.includes('return')) return 'delivered';
  if (s.includes('out_for') || s.includes('out for'))                        return 'out_for_delivery';
  if (s.includes('rto') || s.includes('return'))                             return 'rto';
  if (s.includes('ndr') || s.includes('attempt') || s.includes('undeliver')) return 'ndr';
  if (s.includes('transit') || s.includes('pickup'))                         return 'in_transit';
  return 'in_transit';
}

// ════════════════════════════════════════════════════════════════
//  VELOCITY CACHE  (AWB → shipment data, persisted to disk)
// ════════════════════════════════════════════════════════════════
const VEL_CACHE_PATH = path.join(RUNTIME_DATA_DIR, 'velocity_cache.json');
// shipments: { [awb]: { awb, status, internalStatus, currentLocation, deliveredDate,
//              pickupDate, isCod, codAmount, ndrReason, rtoReason, activities[], lastUpdated } }
let velCache = { shipments: {}, lastSync: null, syncing: false };

function loadVelCache() {
  try {
    if (fs.existsSync(VEL_CACHE_PATH)) {
      const c = JSON.parse(fs.readFileSync(VEL_CACHE_PATH, 'utf8'));
      velCache.shipments = c.shipments || {};
      velCache.lastSync  = c.lastSync  || null;
      console.log(`[velocity] Loaded ${Object.keys(velCache.shipments).length} cached shipments`);
    }
  } catch(e) { console.error('[velocity] Cache load failed:', e.message); }
}

function saveVelCache() {
  try {
    atomicWrite(VEL_CACHE_PATH, JSON.stringify(
      { shipments: velCache.shipments, lastSync: velCache.lastSync }, null, 2
    ));
  } catch(e) { console.error('[velocity] Cache save failed:', e.message); }
}

// Parse Velocity tracking response into clean object
function parseVelTracking(awb, rawData) {
  // Velocity Express API response — handle both nested and flat shapes
  const rd = rawData || {};
  // Velocity shazam API returns data directly on the object
  // Fields: current_status, status_description, is_cod, cod_amount, ndr_reason, rto_reason,
  //         delivery_date, pickup_date, location, activities[]
  // Also handle legacy Shiprocket-style: tracking_data.shipment_track[0]
  const td    = rd.tracking_data || rd;
  const track = (td.shipment_track && td.shipment_track[0]) || td || {};

  // Status — try all known field names
  const rawStatus = rd.current_status || rd.status || rd.shipment_status ||
                    td.shipment_status || track.current_status || '';

  // COD
  const isCod     = rd.is_cod !== undefined ? !!rd.is_cod : (td.is_cod !== undefined ? !!td.is_cod : false);
  const codAmount = parseFloat(rd.cod_amount || td.cod_amount || track.cod_amount || 0);

  // Activities — try multiple field names (needed before reason extraction)
  const acts = (rd.activities || rd.tracking_activities || td.shipment_track_activities ||
                track.activities || []).slice(0, 20);

  // NDR reason — check all known locations in priority order
  // 1. Direct fields on root/td/track
  // 2. track.remark / track.reason (Velocity often puts reason here)
  // 3. Scan activities for the most recent NDR activity description
  function extractReason(keywords) {
    // From track object
    const fromTrack = track.remark || track.reason || track.ndr_reason || track.ndr_remark ||
                      track.rto_reason || track.rto_remark || track.remarks || '';
    if (fromTrack && keywords.some(k => rawStatus.toLowerCase().includes(k))) return fromTrack;
    // From activities — find latest activity matching keyword
    for (const act of acts) {
      const actText = (act.activity || act.status || act.description || act.remark || '').toLowerCase();
      if (keywords.some(k => actText.includes(k))) {
        return act.description || act.remark || act.activity || act.status || '';
      }
    }
    return null;
  }

  const ndrReason = rd.ndr_reason || rd.ndr_remarks || rd.ndr_remark ||
                    td.ndr_reason || td.ndr_remarks ||
                    track.ndr_reason || track.ndr_remark ||
                    track.remark || track.reason ||
                    extractReason(['ndr','undeliver','attempt','no attempt','not available','absent','refused','rescheduled','fake attempt']) ||
                    null;

  const rtoReason = rd.rto_reason || rd.rto_remarks || rd.rto_remark ||
                    td.rto_reason || td.rto_remarks ||
                    track.rto_reason || track.rto_remark ||
                    extractReason(['rto','return','returned','return to origin','pickup return']) ||
                    null;

  // Location / dates
  const location     = rd.location || rd.current_location || track.destination || track.origin ||
                       track.current_location || td.current_location || '';
  const deliveredDate= rd.delivery_date || rd.delivered_date || track.delivered_date ||
                       track.delivery_date || td.delivered_date || null;
  const pickupDate   = rd.pickup_date   || track.pickup_date   || td.pickup_date || null;

  return {
    awb,
    rawStatus,
    status:          normalizeVelStatus(rawStatus),
    currentLocation: location,
    deliveredDate,
    pickupDate,
    isCod,
    codAmount,
    ndrReason,
    rtoReason,
    courierName:     rd.courier_name || track.courier_name || 'Velocity',
    activities:      acts,
    lastUpdated:     new Date().toISOString(),
    _raw:            rd  // keep raw so we can inspect in debug endpoint
  };
}

// ════════════════════════════════════════════════════════════════
//  VELOCITY BACKGROUND SYNC  (runs every 30 min)
//  Collects AWBs from Shopify cache → batch-tracks via Velocity API
// ════════════════════════════════════════════════════════════════
async function syncVelocityShipments() {
  const hasAuth = VELOCITY_API_KEY || (VELOCITY_USERNAME && VELOCITY_PASSWORD);
  if (!hasAuth) return;
  if (velCache.syncing) return;
  velCache.syncing = true;

  try {
    const fetch = require('node-fetch');
    const token = await getVelToken();

    // Collect all unique AWBs from Shopify order cache
    const awbSet = new Set();
    ordersCache.orders.forEach(o => {
      (o.fulfillments || []).forEach(f => {
        if (f.tracking_number) awbSet.add(f.tracking_number.trim());
      });
    });

    const allAWBs = Array.from(awbSet);
    if (!allAWBs.length) {
      console.log('[velocity] No AWBs found in order cache — skipping sync');
      velCache.syncing = false;
      return;
    }

    // ── STEP 1: Batch order-tracking (50 per call) ──
    const BATCH = 50;
    let updated = 0;

    for (let i = 0; i < allAWBs.length; i += BATCH) {
      const batch = allAWBs.slice(i, i + BATCH);
      try {
        const r = await fetch(`${VELOCITY_BASE}/order-tracking`, {
          method:  'POST',
          headers: { 'Content-Type': 'application/json', 'Authorization': token },
          body:    JSON.stringify({ awbs: batch })
        });

        if (r.status === 401) { velToken = null; break; }

        const d = await r.json();
        const resultMap = d.result || d.data || {};
        Object.keys(resultMap).forEach(awb => {
          velCache.shipments[awb] = parseVelTracking(awb, resultMap[awb]);
          updated++;
        });
      } catch(batchErr) {
        console.error(`[velocity] Batch error:`, batchErr.message);
      }
    }

    // ── STEP 2: /shipments API — get actual cod_amount + attempt_count per AWB ──
    // Must include DELIVERED orders without codAmount — COD data only comes from /shipments, not tracking
    // Skip only: delivered/rto/cancelled that already have a confirmed codAmount
    const activeAWBs = allAWBs.filter(awb => {
      const s = velCache.shipments[awb];
      if (!s) return true; // never fetched yet
      if (s.status === 'delivered' && !s.codAmount) return true; // delivered but no COD data yet
      if (s.status === 'rto'       && !s.codAmount) return true; // RTO but no COD data yet
      return !['delivered','rto','cancelled'].includes(s.status); // active shipments always
    });

    for (const awb of activeAWBs) {
      try {
        await new Promise(r => setTimeout(r, 300)); // 300ms delay to avoid rate limit
        const r = await fetch(`${VELOCITY_BASE}/shipments`, {
          method:  'POST',
          headers: { 'Content-Type': 'application/json', 'Authorization': token },
          body:    JSON.stringify({ search: awb, per_page: 1 })
        });
        const contentType = r.headers.get('content-type') || '';
        if (!contentType.includes('json')) continue; // skip if rate-limited (returns HTML)
        const d = await r.json();
        const attrs = (d.data && d.data[0] && d.data[0].attributes) || {};
        if (Object.keys(attrs).length && velCache.shipments[awb]) {
          if (attrs.cod_amount)    velCache.shipments[awb].codAmount     = parseFloat(attrs.cod_amount);
          if (attrs.attempt_count !== undefined) velCache.shipments[awb].attemptCount = attrs.attempt_count;
          velCache.shipments[awb].isCod = !!(parseFloat(attrs.cod_amount) > 0);

          // ── Shipping charge extraction (per Velocity API docs) ──────────────
          // /shipments API returns: attrs.fare_breakup (object with shipping_charges, cod_charges, rto_charges etc)
          // Forward-order creation returns: payload.charges.frwd_charges.shipping_charges
          // We check fare_breakup first (most accurate from /shipments), then fall back to known fields
          // ── Velocity fare_breakup structure (confirmed from live API):
          // fare_breakup = { charges: 104, rto_charges: 0, cod_charges: 0, multiplier: 1.408, platform_fee: 0 }
          // "charges" = base shipping cost, "cod_charges" = COD handling fee
          const fb = attrs.fare_breakup || {};
          const shippingCharge = parseFloat(fb.charges || 0);
          const codChargeVel   = parseFloat(fb.cod_charges || 0);
          const rtoCharge      = parseFloat(fb.rto_charges || 0);
          const platformFee    = parseFloat(fb.platform_fee || 0);
          // Total you pay Velocity = shipping + COD fee + platform fee
          const totalVelCharge = shippingCharge + codChargeVel + platformFee;

          if (shippingCharge > 0 || codChargeVel > 0) {
            velCache.shipments[awb].shippingCharge      = shippingCharge;
            velCache.shipments[awb].codChargeVelocity   = codChargeVel;
            velCache.shipments[awb].rtoCharge           = rtoCharge;
            velCache.shipments[awb].platformFee         = platformFee;
            velCache.shipments[awb].totalVelocityCharge = totalVelCharge;
            velCache.shipments[awb].fareBreakup         = fb;
          }
          // NDR / RTO reasons from /shipments attrs (may be more detailed than tracking API)
          const attrNdr = attrs.ndr_reason || attrs.ndr_remark || attrs.ndr_remarks ||
                          attrs.remark || attrs.reason || attrs.remarks || null;
          const attrRto = attrs.rto_reason || attrs.rto_remark || attrs.rto_remarks || null;
          if (attrNdr && ['ndr','undeliver'].some(k => (velCache.shipments[awb].status||'').includes(k)))
            velCache.shipments[awb].ndrReason = attrNdr;
          if (attrRto && velCache.shipments[awb].status === 'rto')
            velCache.shipments[awb].rtoReason = attrRto;
          // If still missing, use remark/reason from attrs regardless of status
          if (!velCache.shipments[awb].ndrReason && !velCache.shipments[awb].rtoReason) {
            const anyReason = attrs.remark || attrs.reason || attrs.remarks || null;
            if (anyReason) velCache.shipments[awb].lastRemark = anyReason;
          }
        }
      } catch(e) { /* skip */ }
    }

    velCache.lastSync = new Date().toISOString();
    saveVelCache();
    console.log(`[velocity] ✅ Synced ${updated}/${allAWBs.length} AWBs, ${activeAWBs.length} COD-checked`);
  } catch(e) {
    console.error('[velocity] Sync failed:', e.message);
  } finally {
    velCache.syncing = false;
  }
}

// ════════════════════════════════════════════════════════════════
//  SHOPIFY CACHE + BACKGROUND SYNC
// ════════════════════════════════════════════════════════════════
const CACHE_PATH = path.join(RUNTIME_DATA_DIR, 'sanki_cache.json');
const DATA_PATH  = process.env.DATA_PATH || path.join(__dirname, 'sanki_data.json');
const META_PATH  = path.join(RUNTIME_DATA_DIR, 'sanki_order_meta.json');

let ordersCache = { orders: [], lastSync: null, syncing: false };
let productsCache = { products: null, lastSync: null };
async function currentProductQuantities(products) {
  const inventory = require('./modules/inventory-state');
  const live = inventory.withCare(await inventory.snapshot());
  const items = new Map(live.items.map(i => [i.id.split('/').pop(), i]));
  return products.map(p => ({ ...p, variants: p.variants.map(v => {
    const item = items.get(String(v.inventoryItemId));
    if (!item) return { ...v, inventory: null, ownedInventory: null, quantityUnavailable: true };
    const q = inventory.quantities(item, live.mapping);
    return { ...v, inventory: q.availableQty, ownedInventory: q.totalQty, cleaningInventory: q.cleaningQty, notForSaleInventory: q.notForSaleQty, stockUpdatedAt: live.at };
  }) }));
}

function loadCache() {
  try {
    if (fs.existsSync(CACHE_PATH)) {
      const c = JSON.parse(fs.readFileSync(CACHE_PATH, 'utf8'));
      ordersCache.orders   = c.orders   || [];
      ordersCache.lastSync = c.lastSync || null;
      console.log(`[cache] Loaded ${ordersCache.orders.length} orders from disk`);
    }
  } catch(e) { console.error('[cache] Load failed:', e.message); }
}

function saveCache() {
  try {
    atomicWrite(CACHE_PATH, JSON.stringify(
      { orders: ordersCache.orders, lastSync: ordersCache.lastSync }, null, 2
    ));
  } catch(e) { console.error('[cache] Save failed:', e.message); }
}

async function shopifyFetch(fetch, url) {
  return shopifyClient.request(url);
}

async function shopifyFetchAll(fetch, startUrl) {
  let all = [], url = startUrl;
  while (url) {
    const r = await shopifyFetch(fetch, url);
    if (!r.ok) {
      const body = await r.text().catch(() => '');
      const err = new Error('Shopify ' + r.status + ' ' + r.statusText + ': ' + body.slice(0, 500));
      err.status = r.status;
      console.error('[shopify] fetchAll error on', url, '->', err.message);
      throw err;
    }
    const d = await r.json();
    const key = Object.keys(d).find(k => Array.isArray(d[k]));
    if (key) all = all.concat(d[key]);
    const link = r.headers.get('Link') || '';
    const next = link.match(/<([^>]+)>;\s*rel="next"/);
    url = next ? next[1] : null;
  }
  return all;
}

function cleanOrder(order) {
  const livm = {};
  (order.line_items || []).forEach(i => {
    if (i.id && i.variant_id) livm[String(i.id)] = String(i.variant_id);
  });
  const rq = {};
  (order.refunds || []).forEach(ref =>
    (ref.refund_line_items || []).forEach(rli => {
      let vid = rli.line_item ? String(rli.line_item.variant_id) : null;
      if (!vid || vid === 'null') vid = rli.line_item_id ? livm[String(rli.line_item_id)] : null;
      if (vid && vid !== 'null') rq[vid] = (rq[vid] || 0) + (rli.quantity || 0);
    })
  );
  const items = (order.line_items || [])
    .filter(i => i.variant_id != null || (i.sku && String(i.sku).trim()))
    .map(i => {
      const vid = i.variant_id != null ? String(i.variant_id) : null;
      return { ...i, quantity: Math.max(0, Number(i.quantity) - (rq[vid] || 0)) };
    })
    .filter(i => i.quantity > 0);
  return { ...order, line_items: items };
}

// Single source of truth for how far back we cache Shopify orders. The periodic
// sync and the /api/orders route both use this so a client can never request a
// wider window than what's actually in the cache and silently get partial data.
const SYNC_DAYS = 180;
async function backgroundSync(days = SYNC_DAYS) {
  if (!SHOPIFY_STORE || !SHOPIFY_TOKEN) return;
  if (ordersCache.syncing) return;
  ordersCache.syncing = true;
  try {
    const fetch = require('node-fetch');
    const since = new Date(); since.setDate(since.getDate() - days);
    const all   = await shopifyFetchAll(fetch,
      `https://${SHOPIFY_STORE}/admin/api/2024-01/orders.json?status=any` +
      `&created_at_min=${since.toISOString()}&limit=250`
    );
    ordersCache.orders   = all.map(cleanOrder);
    ordersCache.lastSync = new Date().toISOString();
    saveCache();
    console.log(`[sync] ✅ ${ordersCache.orders.length} orders at ${ordersCache.lastSync}`);
  } catch(e) {
    console.error('[sync] ❌ Background sync failed:', e.message);
  } finally {
    ordersCache.syncing = false;
  }
}

// ════════════════════════════════════════════════════════════════
//  SHOPIFY WEBHOOKS  (instant real-time order updates)
// ════════════════════════════════════════════════════════════════
app.post('/api/webhooks/shopify', (req, res) => {
  if (!verifyShopifyWebhook(req)) {
    console.warn('[webhook/shopify] rejected: invalid HMAC');
    return res.status(401).send('invalid signature');
  }
  res.status(200).send('OK');
  try {
    const topic = req.headers['x-shopify-topic'] || '';
    const body  = req.body instanceof Buffer ? req.body.toString('utf8') : JSON.stringify(req.body);
    const order = JSON.parse(body);
    if (!order || !order.id) return;

    const cleaned = cleanOrder(order);
    const idx = ordersCache.orders.findIndex(o => o.id === order.id);

    if (topic === 'orders/create') {
      if (idx < 0) ordersCache.orders.unshift(cleaned);
      else         ordersCache.orders[idx] = cleaned;
    } else if (['orders/updated','orders/fulfilled','fulfillments/create','fulfillments/update'].includes(topic)) {
      if (idx >= 0) ordersCache.orders[idx] = cleaned;
      else          ordersCache.orders.unshift(cleaned);
    } else if (topic === 'orders/cancelled') {
      if (idx >= 0) ordersCache.orders[idx] = cleaned; // keep with cancelled_at set
    }

    ordersCache.lastSync = new Date().toISOString();
    saveCache();
    console.log(`[webhook/shopify] ${topic} — ${order.name || order.id}`);

    // The legacy operational cache above is not the accounting sales spine.
    // Refresh the read-only orders ledger as well so a paid POS Cash order
    // reaches Counter Cash immediately instead of waiting for the next poll.
    if (['orders/create','orders/updated','orders/fulfilled'].includes(topic)) {
      setTimeout(() => require('./modules/orders').runSync()
        .catch(error => console.error('[orders] webhook accounting sync error:', error.message)), 1000);
    }

    // Trigger Velocity sync if a new AWB arrived
    if (['fulfillments/create','fulfillments/update','orders/fulfilled'].includes(topic)) {
      setTimeout(() => syncVelocityShipments(), 3000);
    }
  } catch(e) { console.error('[webhook/shopify] Parse error:', e.message); }
});

// ════════════════════════════════════════════════════════════════
//  VELOCITY WEBHOOKS  (instant real-time delivery updates)
//  Configure in Velocity portal: Settings → Webhooks
//  URL: https://sanki-1.onrender.com/api/webhooks/velocity
// ════════════════════════════════════════════════════════════════
app.post('/api/webhooks/velocity', (req, res) => {
  if (!verifyVelocityWebhook(req)) {
    console.warn('[webhook/velocity] rejected: invalid token');
    return res.status(401).send('invalid token');
  }
  res.status(200).send('OK');
  try {
    const body    = req.body instanceof Buffer ? JSON.parse(req.body.toString('utf8')) : req.body;
    const awb     = body.awb_code || body.tracking_number || body.awb || body.waybill;
    const rawSt   = body.current_status || body.status || body.shipment_status || '';
    const ndrR    = body.ndr_reason || null;
    const rtoR    = body.rto_reason || null;

    if (!awb) return;

    if (!velCache.shipments[awb]) velCache.shipments[awb] = { awb };
    Object.assign(velCache.shipments[awb], {
      rawStatus:    rawSt,
      status:       normalizeVelStatus(rawSt),
      ndrReason:    ndrR || velCache.shipments[awb].ndrReason,
      rtoReason:    rtoR || velCache.shipments[awb].rtoReason,
      isCod:        body.is_cod  !== undefined ? body.is_cod  : velCache.shipments[awb].isCod,
      codAmount:    body.cod_amount ? parseFloat(body.cod_amount) : velCache.shipments[awb].codAmount,
      lastUpdated:  new Date().toISOString()
    });
    velCache.lastSync = new Date().toISOString();
    saveVelCache();
    console.log(`[webhook/velocity] ${awb} → ${rawSt} (${normalizeVelStatus(rawSt)})`);
  } catch(e) { console.error('[webhook/velocity] Error:', e.message); }
});

// ════════════════════════════════════════════════════════════════
//  ONE-TIME SETUP: Register Shopify webhooks
// ════════════════════════════════════════════════════════════════
app.get('/api/setup/webhooks', async (req, res) => {
  if (!SHOPIFY_STORE || !SHOPIFY_TOKEN)
    return res.json({ success: false, error: 'SHOPIFY_STORE or SHOPIFY_ACCESS_TOKEN not set' });
  try {
    const fetch = require('node-fetch');
    const webhookUrl = `${SELF_URL}/api/webhooks/shopify`;
    const topics = ['orders/create','orders/updated','orders/cancelled','orders/fulfilled','fulfillments/create','fulfillments/update'];

    const exR = await shopifyFetch(fetch, `https://${SHOPIFY_STORE}/admin/api/2024-01/webhooks.json`);
    const exD = await exR.json();
    const existing = (exD.webhooks || []).map(w => w.topic);

    const results = [];
    for (const topic of topics) {
      if (existing.includes(topic)) { results.push({ topic, status: 'already_exists' }); continue; }
      const cr = await shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/webhooks.json`, {
        method: 'POST',
        headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({ webhook: { topic, address: webhookUrl, format: 'json' } })
      });
      const cd = await cr.json();
      if (cd.webhook) results.push({ topic, status: 'created', id: cd.webhook.id });
      else results.push({ topic, status: 'error', detail: JSON.stringify(cd.errors || cd) });
    }
    res.json({ success: true, webhookUrl, message: 'Shopify webhooks active!', results });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ════════════════════════════════════════════════════════════════
//  ORDERS API  (Shopify data from cache)
// ════════════════════════════════════════════════════════════════
app.get('/api/orders', async (req, res) => {
  try {
    let orders = ordersCache.orders;
    if (!orders.length && SHOPIFY_STORE && SHOPIFY_TOKEN) {
      backgroundSync(SYNC_DAYS).catch(e => console.error("[sync] startup error:", e));
      orders = ordersCache.orders;
    }
    const requestedDays = parseInt(req.query.days) || SYNC_DAYS;
    // Cache only holds SYNC_DAYS of orders; clamp so we never silently return a
    // partial window. `capped` lets the client warn the user the range was limited.
    const days = Math.min(requestedDays, SYNC_DAYS);
    const since = new Date(); since.setDate(since.getDate() - days);
    const filtered = orders.filter(o => new Date(o.created_at) >= since);
    res.json({
      success: true, orders: filtered, total: filtered.length,
      lastSync: ordersCache.lastSync,
      coverageDays: days, requestedDays, capped: requestedDays > SYNC_DAYS
    });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

app.post('/api/orders/sync', async (req, res) => {
  try {
    await backgroundSync(parseInt(req.body.days) || SYNC_DAYS);
    res.json({ success: true, total: ordersCache.orders.length, lastSync: ordersCache.lastSync });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ════════════════════════════════════════════════════════════════
//  VELOCITY API ENDPOINTS
// ════════════════════════════════════════════════════════════════

// Serve Velocity shipment data from cache (instant)
app.get('/api/velocity/shipments', (req, res) => {
  res.json({
    success:  true,
    shipments: velCache.shipments,
    lastSync:  velCache.lastSync,
    total:     Object.keys(velCache.shipments).length
  });
});

// Force a fresh Velocity sync now
app.post('/api/velocity/sync', async (req, res) => {
  // Respond immediately — sync runs in background to avoid Render 30s timeout
  const awbsBefore = Object.keys(velCache.shipments).length;
  res.json({
    success:  true,
    message:  'Sync started in background',
    tracked:  awbsBefore,
    orders:   ordersCache.orders.length,
    syncing:  true
  });
  // Kick off in background (no await)
  (async () => {
    try {
      if (!ordersCache.orders.length && SHOPIFY_STORE && SHOPIFY_TOKEN) {
        console.log('[velocity/sync] ordersCache empty — running Shopify sync first');
        await backgroundSync(SYNC_DAYS);
      }
      await syncVelocityShipments();
    } catch(e) {
      console.error('[velocity/sync] Background error:', e.message);
    }
  })();
});

// Poll endpoint — client checks this to know when sync is done
app.get('/api/velocity/sync/status', (req, res) => {
  res.json({
    syncing:  velCache.syncing,
    tracked:  Object.keys(velCache.shipments).length,
    lastSync: velCache.lastSync,
    orders:   ordersCache.orders.length
  });
});

// Track specific AWBs (also updates cache)
app.post('/api/velocity/track/bulk', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const { awbs } = req.body;
    if (!awbs || !awbs.length) return res.json({ success: false, error: 'No AWBs provided' });
    const token = await getVelToken();
    const r = await fetch(`${VELOCITY_BASE}/order-tracking`, {
      method:  'POST',
      headers: {
        'Content-Type':  'application/json',
        'Authorization': token,
        'token':          token
      },
      body: JSON.stringify({ awbs })
    });
    const d = await r.json();
    // Update cache with fresh data — handle both result/data keys
    const resultMap = d.result || d.data || d.tracking_data || {};
    if (Object.keys(resultMap).length) {
      Object.keys(resultMap).forEach(awb => {
        velCache.shipments[awb] = parseVelTracking(awb, resultMap[awb]);
      });
      velCache.lastSync = new Date().toISOString();
      saveVelCache();
    }
    res.json({ success: true, results: resultMap, raw: d });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ── Discover Velocity remittance endpoint — tries every known pattern and returns raw results ──
app.get('/api/velocity/discover-remittance', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const token = await getVelToken();
    const headers = { 'Content-Type':'application/json', 'Authorization': token, 'token': token };
    const bases = [
      'https://shazam.velocity.in/custom/api/v1',
      'https://shazam.velocity.in/api/v1',
      'https://shazam.velocity.in/api',
      'https://shazam.velocity.in',
    ];
    const paths = [
      '/passbook', '/billing/passbook', '/billing', '/cod-remittance',
      '/remittance', '/settlements', '/finance/passbook', '/wallet/transactions',
      '/cod/remittance', '/reports/cod', '/reports/remittance',
      '/shipping/billing', '/shipping/passbook',
      '/passbook/list', '/remittance/list', '/cod-collection',
    ];
    const results = [];
    for (const base of bases) {
      for (const p of paths) {
        const url = base + p;
        try {
          const r = await fetch(url, { headers, timeout: 5000 });
          const text = await r.text();
          let parsed = null;
          try { parsed = JSON.parse(text); } catch(e) {}
          const hasData = parsed && (parsed.result || parsed.data || parsed.passbook || parsed.transactions || parsed.entries || parsed.remittances);
          results.push({ url, status: r.status, hasData: !!hasData, preview: text.substring(0, 200) });
          if (r.status === 200 && hasData) console.log(`[discover] ✅ FOUND: ${url}`);
        } catch(e) {
          results.push({ url, status: 'error', error: e.message });
        }
      }
    }
    const working = results.filter(r => r.status === 200 && r.hasData);
    res.json({ success: true, working, all: results });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ── Debug: test auth + raw API response for one AWB (helps diagnose integration issues) ──
app.get('/api/velocity/debug/:awb', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const awb   = req.params.awb;
    const token = await getVelToken();
    const headers = { 'Content-Type': 'application/json', 'Authorization': token, 'token': token };

    // Hit both APIs simultaneously to compare responses
    const [trackResp, shipResp] = await Promise.all([
      fetch(`${VELOCITY_BASE}/order-tracking`, {
        method: 'POST', headers,
        body: JSON.stringify({ awbs: [awb] })
      }),
      fetch(`${VELOCITY_BASE}/shipments`, {
        method: 'POST', headers,
        body: JSON.stringify({ search: awb, per_page: 1 })
      })
    ]);

    const trackRaw = await trackResp.json();
    const shipRaw  = await shipResp.json();

    // Extract attrs from /shipments for charge inspection
    const attrs = (shipRaw.data && shipRaw.data[0] && shipRaw.data[0].attributes) || {};
    const fareBreakup = attrs.fare_breakup || 'NOT PRESENT';
    const totalPrice  = attrs.total_price  || 'NOT PRESENT';

    res.json({
      success: true, awb,
      // What each API returns — use this to find charge fields
      trackingAPI: { httpStatus: trackResp.status, response: trackRaw },
      shipmentsAPI: {
        httpStatus: shipResp.status,
        attrsKeys:  Object.keys(attrs),          // ALL field names Velocity sends
        fare_breakup: fareBreakup,               // The documented charge field
        total_price:  totalPrice,
        fullAttrs:    attrs                      // Complete attrs object
      },
      cachedResult: velCache.shipments[awb] || null,
      hint: 'Look at shipmentsAPI.attrsKeys and shipmentsAPI.fullAttrs to find the charge field name for your account'
    });
  } catch(e) {
    res.json({ success: false, error: e.message });
  }
});

// Manually set shipping charge for an AWB (fallback when API doesn't return it)
app.post('/api/velocity/set-charge/:awb', async (req, res) => {
  try {
    const awb = req.params.awb;
    const { shippingCharge, codCharge } = req.body;
    if (!velCache.shipments[awb]) velCache.shipments[awb] = { awb };
    if (shippingCharge != null) {
      velCache.shipments[awb].shippingCharge      = parseFloat(shippingCharge) || 0;
      velCache.shipments[awb].codChargeVelocity   = parseFloat(codCharge) || 0;
      velCache.shipments[awb].totalVelocityCharge = (parseFloat(shippingCharge)||0) + (parseFloat(codCharge)||0);
      velCache.shipments[awb].chargeSource        = 'manual';
    }
    saveVelCache();
    res.json({ success: true, awb, updated: velCache.shipments[awb] });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// Shipping charge summary — all AWBs with freight data + raw attrs for debugging
app.get("/api/velocity/shipping-charges", (req, res) => {
  const ships = Object.values(velCache.shipments);
  const result = ships.map(s => ({
    awb: s.awb, status: s.status, shippingCharge: s.shippingCharge || 0,
    shippingChargeField: s.shippingChargeField || null, isCod: s.isCod, codAmount: s.codAmount || 0,
    rawAttrsKeys: s._attrsRaw ? Object.keys(s._attrsRaw) : [], rawAttrs: s._attrsRaw || {}
  }));
  const withCharge = result.filter(r => r.shippingCharge > 0);
  res.json({
    success: true, total: ships.length, withCharge: withCharge.length,
    totalFreight: withCharge.reduce((s, r) => s + r.shippingCharge, 0),
    attrsFieldsSeen: [...new Set(result.flatMap(r => r.rawAttrsKeys))].sort(),
    sample: result.slice(0, 20)
  });
});

// Auto-calculated COD collection summary
app.get('/api/velocity/cod-summary', (req, res) => {
  // COD logic mirrors Google Script:
  // delivered → collected | rto/cancelled → lost (not collected) | else → pending
  const ships = Object.values(velCache.shipments);
  let collected = 0, pending = 0, lost = 0, collectedCount = 0, pendingCount = 0;
  ships.forEach(s => {
    if (!s.isCod) return;
    const amt = parseFloat(s.codAmount) || 0;
    if (!amt) return;
    const st = s.status || '';
    if (st === 'delivered') {
      collected += amt; collectedCount++;
    } else if (['rto','cancelled'].includes(st)) {
      lost += amt; // RTO = COD came back with shipment
    } else {
      pending += amt; pendingCount++; // in_transit, ndr, out_for_delivery etc
    }
  });
  res.json({ success: true, collected, collectedCount, pending, pendingCount, lost, total: ships.length });
});

// ── Velocity Remittance / Passbook ──
// Tries multiple known endpoint patterns for COD remittance data
app.get('/api/velocity/remittance', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const token = await getVelToken();
    const headers = {
      'Content-Type':  'application/json',
      'Authorization': token,
      'token':          token
    };
    const { from, to, page = 1, limit = 50 } = req.query;
    const body = { from_date: from, to_date: to, page, limit };

    const q = `page=${page}&limit=${limit}${from?'&from_date='+from:''}${to?'&to_date='+to:''}`;
    // Try every known Velocity remittance/passbook endpoint pattern
    const endpoints = [
      // shazam API v1 patterns
      { method: 'GET',  url: `${VELOCITY_BASE}/passbook?${q}` },
      { method: 'POST', url: `${VELOCITY_BASE}/passbook`, body },
      { method: 'GET',  url: `${VELOCITY_BASE}/billing/passbook?${q}` },
      { method: 'GET',  url: `${VELOCITY_BASE}/billing?current_tab=passbook&${q}` },
      { method: 'GET',  url: `${VELOCITY_BASE}/cod-remittance?${q}` },
      { method: 'POST', url: `${VELOCITY_BASE}/cod-remittance`, body },
      { method: 'GET',  url: `${VELOCITY_BASE}/remittance?${q}` },
      { method: 'GET',  url: `${VELOCITY_BASE}/settlements?${q}` },
      { method: 'GET',  url: `${VELOCITY_BASE}/finance/passbook?${q}` },
      { method: 'GET',  url: `${VELOCITY_BASE}/wallet/transactions?${q}` },
      { method: 'GET',  url: `${VELOCITY_BASE}/shipping/billing?current_tab=passbook&${q}` },
      // Alternative base URLs
      { method: 'GET',  url: `https://shazam.velocity.in/api/v1/passbook?${q}` },
      { method: 'GET',  url: `https://shazam.velocity.in/api/passbook?${q}` },
      { method: 'GET',  url: `https://app.velocity.in/custom/api/v1/passbook?${q}` },
      { method: 'GET',  url: `https://dashboard.velocity.in/api/passbook?${q}` },
    ];

    for (const ep of endpoints) {
      try {
        const opts = { method: ep.method, headers };
        if (ep.method === 'POST' && ep.body) opts.body = JSON.stringify(ep.body);
        const r = await fetch(ep.url, opts);
        const d = await r.json();
        if (r.status === 200 && (d.result || d.data || d.passbook || d.transactions || d.remittances)) {
          return res.json({ success: true, endpoint: ep.url, data: d });
        }
      } catch(e) { /* try next */ }
    }

    res.json({ success: false, error: 'No remittance endpoint found. Share the Network tab URL from dashboard.velocity.in/shipping/billing' });
  } catch(e) {
    res.json({ success: false, error: e.message });
  }
});

// ── Velocity Remittance: Upload Excel from Velocity portal ──────────────────
// Velocity portal → Billing → Passbook → Export → upload that file here
// Auto-matches AWB/Order ID to your COD orders and marks them settled
const REMITTANCE_PATH = path.join(RUNTIME_DATA_DIR, 'velocity_remittance.json');
let remittanceData = { entries: [], lastImport: null };
function normalizeVelocitySettlementDate(value) {
  if (value instanceof Date && !isNaN(value)) return value.toISOString().slice(0, 10);
  const raw=String(value||'').trim(),indian=raw.match(/^(\d{1,2})[-\/.](\d{1,2})[-\/.](\d{2,4})/),iso=raw.match(/^(\d{4})[-\/.](\d{1,2})[-\/.](\d{1,2})/);
  if(iso)return iso[1]+'-'+iso[2].padStart(2,'0')+'-'+iso[3].padStart(2,'0');
  if(indian)return(indian[3].length===2?'20'+indian[3]:indian[3])+'-'+indian[2].padStart(2,'0')+'-'+indian[1].padStart(2,'0');
  const parsed=new Date(raw);return isNaN(parsed)?'':parsed.toISOString().slice(0,10);
}
function loadRemittance() {
  try { if (fs.existsSync(REMITTANCE_PATH)) remittanceData = JSON.parse(fs.readFileSync(REMITTANCE_PATH, 'utf8')); }
  catch(e) { console.error('[remittance] Load error:', e.message); }
}
function saveRemittance() {
  try { atomicWrite(REMITTANCE_PATH, JSON.stringify(remittanceData, null, 2)); }
  catch(e) { console.error('[remittance] Save error:', e.message); }
}
loadRemittance();

app.post('/api/velocity/remittance/upload', upload.single('file'), (req, res) => {
  try {
    if (!req.file) return res.json({ success: false, error: 'No file uploaded' });
    const XLSX = require('xlsx');
    const wb   = XLSX.read(req.file.buffer, { type: 'buffer', cellDates: true });
    const ws   = wb.Sheets[wb.SheetNames[0]];
    const rows = XLSX.utils.sheet_to_json(ws, { defval: '' });

    if (!rows.length) return res.json({ success: false, error: 'Excel file is empty' });

    // Detect column names flexibly — Velocity uses different headers across reports
    const sample = rows[0];
    const keys   = Object.keys(sample).map(k => k.toLowerCase().trim());
    function findCol(variants) {
      for (const v of variants) {
        const k = keys.find(k => k.includes(v));
        if (k) return Object.keys(sample).find(ok => ok.toLowerCase().trim() === k);
      }
      return null;
    }
    const awbCol    = findCol(['awb', 'tracking', 'waybill', 'airway']);
    const amtCol    = findCol(['amount', 'cod', 'remit', 'credit', 'value']);
    const dateCol   = findCol(['date', 'credit date', 'remit date', 'transfer']);
    const utrCol    = findCol(['utr', 'ref', 'transaction', 'neft', 'imps']);
    const orderCol  = findCol(['order', 'order id', 'order_id', 'reference']);
    const settlementCol = findCol(['settlement id', 'settlement_id', 'settlement']);
    const statusCol = findCol(['status', 'remark']);

    // Load current order meta from disk so we can update it
    let diskMeta = {};
    try { if (fs.existsSync(META_PATH)) diskMeta = JSON.parse(fs.readFileSync(META_PATH, 'utf8')); } catch(e) {}

    const entries = [];
    let matched = 0;

    rows.forEach(row => {
      const awb    = awbCol    ? String(row[awbCol]   || '').trim() : '';
      const amount = amtCol    ? parseFloat(row[amtCol]) || 0       : 0;
      const date   = dateCol   ? normalizeVelocitySettlementDate(row[dateCol]) : '';
      const utr    = utrCol    ? String(row[utrCol]   || '').trim() : '';
      const ordRef = orderCol  ? String(row[orderCol] || '').trim() : '';
      const settlementId = settlementCol ? String(row[settlementCol] || '').trim() : '';
      const status = statusCol ? String(row[statusCol]|| '').trim() : 'settled';

      // Velocity's COD Settlement Report is payout-level and contains no AWB
      // or Shopify order ID. A dated positive amount with a UTR is still
      // authoritative settlement evidence and must create the clearing-to-bank
      // movement; order-level linkage remains optional enrichment.
      if ((!awb && !ordRef) && !(amount > 0 && date && utr)) return;

      // Preserve the matched Shopify order in the remittance evidence. The
      // accounting ledger consumes this exact link to clear COD receivables.
      const clean=value=>String(value||'').toLowerCase().replace(/[^a-z0-9]/g,'');
      const order = ordersCache.orders.find(o =>
        (awb&&(o.fulfillments || []).some(f => (f.tracking_number || '').trim() === awb)) ||
        (ordRef&&[o.id,o.order_number,o.orderNumber,o.name].map(clean).includes(clean(ordRef)))
      );
      entries.push({ awb, amount, date, utr, ordRef, settlementId, status: status || 'settled', orderId:order&&String(order.id)||'', orderNumber:order&&String(order.order_number||order.orderNumber||order.name||'')||'', raw: row });

      // Auto-match to order meta by AWB or the report's order reference.
      if (order) {
          if (!diskMeta[order.id]) diskMeta[order.id] = {};
          const m = diskMeta[order.id];
          m.settlementStatus = 'settled';
          m.settlementAmount = amount || m.settlementAmount;
          m.settlementDate   = date   || m.settlementDate;
          m.settlementUTR    = utr    || m.settlementUTR;
          m.customerPayment  = 'paid';
          matched++;
      }
    });

    // Persist updated meta back to disk
    atomicWrite(META_PATH, JSON.stringify(diskMeta, null, 2));
    remittanceData.entries    = entries;
    remittanceData.lastImport = new Date().toISOString();
    saveRemittance();

    res.json({
      success: true,
      total:   entries.length,
      matched,
      lastImport: remittanceData.lastImport,
      columns: { awbCol, amtCol, dateCol, utrCol, orderCol, settlementCol }
    });
  } catch(e) {
    console.error('[remittance] Upload error:', e.message);
    res.json({ success: false, error: e.message });
  }
});

app.get('/api/velocity/remittance/data', (req, res) => {
  res.json({ success: true, ...remittanceData });
});

// Velocity webhook setup instructions
app.get('/api/setup/velocity-webhook', (req, res) => {
  res.json({
    success: true,
    webhookUrl: `${SELF_URL}/api/webhooks/velocity`,
    instructions: [
      '1. Log in to your Velocity portal',
      '2. Go to Settings → Webhooks',
      '3. Add webhook URL: ' + `${SELF_URL}/api/webhooks/velocity`,
      '4. Select all status events',
      '5. Save — Velocity will now push every status change instantly'
    ]
  });
});

// ════════════════════════════════════════════════════════════════
//  ORDER META  (call status, remarks, settlement — server-stored)
// ════════════════════════════════════════════════════════════════
app.get('/api/orders/meta', (req, res) => {
  try {
    if (fs.existsSync(META_PATH))
      return res.json({ success: true, meta: JSON.parse(fs.readFileSync(META_PATH, 'utf8')) });
    res.json({ success: true, meta: {} });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

app.post('/api/orders/meta/save', (req, res) => {
  try {
    atomicWrite(META_PATH, JSON.stringify(req.body.meta || req.body, null, 2));
    res.json({ success: true, savedAt: new Date().toISOString() });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

app.patch('/api/orders/meta/:orderId', (req, res) => {
  try {
    let meta = {};
    if (fs.existsSync(META_PATH)) meta = JSON.parse(fs.readFileSync(META_PATH, 'utf8'));
    const id = req.params.orderId;
    meta[id] = { ...(meta[id] || {}), ...req.body, updatedAt: new Date().toISOString() };
    atomicWrite(META_PATH, JSON.stringify(meta, null, 2));
    res.json({ success: true, meta: meta[id] });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ════════════════════════════════════════════════════════════════
//  SHOPIFY — PRODUCTS
// ════════════════════════════════════════════════════════════════
app.get('/api/products', async (req, res) => {
  try {
  if (productsCache.products && productsCache.lastSync && (Date.now()-new Date(productsCache.lastSync).getTime())<30*60*1000) { return res.json({success:true,products:await currentProductQuantities(productsCache.products),total:productsCache.products.length}); }
  productsCache.lastSync = new Date().toISOString();
    const fetch = require('node-fetch');
    const all = await shopifyFetchAll(fetch,
      `https://${SHOPIFY_STORE}/admin/api/2024-01/products.json?limit=250&fields=id,title,status,variants,image,images,vendor,tags,product_type,created_at,updated_at`
    );
    // Fetch InventoryItem.cost from Shopify for landing-cost fallback (throttled)
    const __iids = [];
    for (const __p of all) for (const __v of (__p.variants||[])) if (__v.inventory_item_id) __iids.push(__v.inventory_item_id);
    const costMap = {};
    const __sleep = (ms) => new Promise(r => setTimeout(r, ms));
    for (let __i = 0; __i < __iids.length; __i += 100) {
      const __chunk = __iids.slice(__i, __i + 100);
      const __url = `https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_items.json?ids=${__chunk.join(',')}&limit=100`;
      let __ok = false;
      for (let __try = 0; __try < 4 && !__ok; __try++) {
        try {
          const __r = await shopifyFetch(fetch, __url);
          if (__r.ok) {
            const __d = await __r.json();
            for (const __it of (__d.inventory_items || [])) {
              if (__it.cost != null) costMap[String(__it.id)] = parseFloat(__it.cost);
            }
            __ok = true;
          } else if (__r.status === 429) {
            const __retry = parseFloat(__r.headers.get('Retry-After') || '2');
            await __sleep(Math.max(__retry * 1000, 1500 * (__try + 1)));
          } else {
            console.error('[shopify] inventory_items', __r.status, __r.statusText);
            break;
          }
        } catch(__e) { console.error('[shopify] inventory_items error', __e.message); break; }
      }
      await __sleep(250);
    }
    const products = all.map(p => {
      const vim = {};
      (p.images || []).forEach(img => (img.variant_ids || []).forEach(vid => { vim[String(vid)] = img.src; }));
      const mainImg = p.image ? p.image.src : null;
      return {
        id: p.id, name: p.title, status: p.status, image: mainImg,
        vendor: p.vendor || '', tags: p.tags || '', product_type: p.product_type || '',
        created_at: p.created_at,
        variants: (p.variants || []).map(v => ({
          id: v.id, sku: v.sku || '', price: v.price, compare_at_price: v.compare_at_price,
          inventory: v.inventory_quantity, inventoryItemId: v.inventory_item_id, unitCost: costMap[String(v.inventory_item_id)] != null ? costMap[String(v.inventory_item_id)] : null,
          title: v.title, image: vim[String(v.id)] || mainImg
        }))
      };
    });
    productsCache.products = products;
    productsCache.lastSync = new Date().toISOString();
    res.json({ success: true, products: await currentProductQuantities(products), total: products.length });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ════════════════════════════════════════════════════════════════
//  AI PRODUCT IDENTIFICATION — photo → closest catalog matches
//  POST /api/identify-product  body: { image: "<base64>", mediaType: "image/jpeg" }
//  Sends the uploaded photo + a compact text catalog to Claude vision in one
//  call and returns the top 3–5 matching products with confidence + reason.
// ════════════════════════════════════════════════════════════════
app.post('/api/identify-product', async (req, res) => {
  const KEY = process.env.ANTHROPIC_API_KEY;
  if (!KEY) {
    return res.status(503).json({ success: false, error: 'Photo identification is not configured (ANTHROPIC_API_KEY missing).' });
  }
  const MODEL = process.env.IDENTIFY_MODEL || 'claude-sonnet-4-6';

  let { image, mediaType } = req.body || {};
  if (!image || typeof image !== 'string') {
    return res.status(400).json({ success: false, error: 'No image provided.' });
  }
  // Accept a data: URL or a bare base64 string.
  const m = image.match(/^data:([^;]+);base64,(.*)$/s);
  if (m) { mediaType = m[1]; image = m[2]; }
  mediaType = (mediaType || 'image/jpeg').toLowerCase();
  if (!['image/jpeg','image/png','image/webp','image/gif'].includes(mediaType)) {
    return res.status(400).json({ success: false, error: 'Unsupported image type: ' + mediaType });
  }
  // Guard against oversized payloads (base64 of ~7MB binary ≈ 9.3MB).
  if (image.length > 9.5 * 1024 * 1024) {
    return res.status(413).json({ success: false, error: 'Image too large — please use a smaller photo.' });
  }

  const products = (productsCache.products || []);
  if (!products.length) {
    return res.status(409).json({ success: false, error: 'Product catalog not loaded yet. Open Stock Search once, then retry.' });
  }

  // Build a compact text catalog. Keep it lean to control token cost.
  const catalog = products.map(p => {
    const skus = (p.variants || []).map(v => v.sku).filter(Boolean).slice(0, 6).join(', ');
    return [
      'id=' + p.id,
      'name=' + (p.name || ''),
      p.product_type ? 'type=' + p.product_type : '',
      p.vendor ? 'vendor=' + p.vendor : '',
      p.tags ? 'tags=' + p.tags : '',
      skus ? 'skus=' + skus : ''
    ].filter(Boolean).join(' | ');
  }).join('\n');

  const prompt =
    'You are a product-matching assistant for a streetwear catalog. ' +
    'Look at the attached photo of a garment and find the closest matches in the catalog below. ' +
    'Match on garment type, color, pattern, print/graphic, cut and any visible branding. ' +
    'Return ONLY a JSON object (no prose, no markdown fences) of the form: ' +
    '{"matches":[{"id":<product id from catalog>,"confidence":<0-100 integer>,"reason":"<one short sentence>"}]}. ' +
    'Include between 1 and 5 matches, best first. Use ONLY ids that appear in the catalog. ' +
    'If nothing plausibly matches, return {"matches":[]}.\n\nCATALOG:\n' + catalog;

  try {
    const fetch = require('node-fetch');
    const apiResp = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-api-key': KEY,
        'anthropic-version': '2023-06-01'
      },
      body: JSON.stringify({
        model: MODEL,
        max_tokens: 1024,
        messages: [{
          role: 'user',
          content: [
            { type: 'image', source: { type: 'base64', media_type: mediaType, data: image } },
            { type: 'text', text: prompt }
          ]
        }]
      })
    });

    if (!apiResp.ok) {
      const errText = await apiResp.text().catch(() => '');
      console.error('[identify] anthropic', apiResp.status, errText.slice(0, 500));
      const msg = apiResp.status === 401 ? 'Invalid ANTHROPIC_API_KEY.'
                : apiResp.status === 429 ? 'Rate limited by Claude — try again shortly.'
                : 'Identification service error (' + apiResp.status + ').';
      return res.status(502).json({ success: false, error: msg });
    }

    const data = await apiResp.json();
    const text = (data.content || []).filter(b => b.type === 'text').map(b => b.text).join('').trim();

    // Extract the JSON object even if the model wrapped it in stray text.
    let parsed = null;
    const jsonStart = text.indexOf('{');
    const jsonEnd = text.lastIndexOf('}');
    if (jsonStart >= 0 && jsonEnd > jsonStart) {
      try { parsed = JSON.parse(text.slice(jsonStart, jsonEnd + 1)); } catch { /* fall through */ }
    }
    if (!parsed || !Array.isArray(parsed.matches)) {
      console.error('[identify] unparseable model output:', text.slice(0, 300));
      return res.status(502).json({ success: false, error: 'Could not understand the identification result.' });
    }

    // Resolve ids back to full product records; drop anything unknown.
    const byId = {};
    for (const p of products) byId[String(p.id)] = p;
    const matches = parsed.matches
      .map(mm => {
        const prod = byId[String(mm.id)];
        if (!prod) return null;
        return {
          product: prod,
          confidence: Math.max(0, Math.min(100, parseInt(mm.confidence, 10) || 0)),
          reason: String(mm.reason || '').slice(0, 240)
        };
      })
      .filter(Boolean)
      .slice(0, 5);

    return res.json({ success: true, matches, model: MODEL });
  } catch (e) {
    console.error('[identify] error', e.message);
    return res.status(500).json({ success: false, error: e.message });
  }
});

// ════════════════════════════════════════════════════════════════
//  SHOPIFY — CUSTOMERS
// ════════════════════════════════════════════════════════════════
app.get('/api/shopify/customers', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const customers = await shopifyFetchAll(fetch,
      `https://${SHOPIFY_STORE}/admin/api/2024-01/customers.json?limit=250`
    );
    res.json({ success: true, customers, total: customers.length });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ════════════════════════════════════════════════════════════════
//  SHOPIFY — INVENTORY
// ════════════════════════════════════════════════════════════════
app.get('/api/inventory', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const r = await shopifyFetch(fetch,
      `https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels.json?limit=250`
    );
    const d = await r.json();
    res.json({ success: true, inventory_levels: d.inventory_levels || [] });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

app.post('/api/inventory/adjust', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const { inventoryItemId, adjustment } = req.body;
    if (!inventoryItemId || adjustment == null)
      return res.json({ success: false, error: 'Missing inventoryItemId or adjustment' });
    const lr  = await shopifyFetch(fetch,
      `https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels.json?inventory_item_ids=${inventoryItemId}`
    );
    const ld  = await lr.json();
    const lvls = ld.inventory_levels || [];
    if (!lvls.length) return res.json({ success: false, error: 'No inventory level found' });
    const locId = lvls[0].location_id;
    const ar = await shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels/adjust.json`, {
      method:  'POST',
      headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
      body:    JSON.stringify({ location_id: locId, inventory_item_id: inventoryItemId, available_adjustment: Number(adjustment) })
    });
    const ad = await ar.json();
    if (ad.inventory_level)
      res.json({ success: true, newStock: ad.inventory_level.available, locationId: locId });
    else
      res.json({ success: false, error: JSON.stringify(ad.errors || ad) });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ════════════════════════════════════════════════════════════════
//  BITESPEED — WhatsApp
// ════════════════════════════════════════════════════════════════
app.post('/api/whatsapp/send', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const { phone, templateName, variables, contactName, apiKey: bk, appId: bAppId } = req.body;
    const key   = BITESPEED_API_KEY || bk;
    const appId = BITESPEED_APP_ID  || bAppId;
    if (!key) return res.json({ success: false, error: 'BITESPEED_API_KEY not set' });
    const fmt = (phone || '').replace(/\s/g,'').startsWith('+')
      ? phone.replace(/\s/g,'')
      : '+91' + phone.replace(/\D/g,'');
    const payload = {
      appId, to: fmt, type: 'template',
      template: {
        name: templateName, language: { code: 'en' },
        components: variables && variables.length
          ? [{ type: 'body', parameters: variables.map(v => ({ type: 'text', text: String(v) })) }]
          : []
      }
    };
    const r = await fetch('https://api.bitespeed.co/v1/messages', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${key}` },
      body: JSON.stringify(payload)
    });
    const d = await r.json();
    if (d.messages || d.message_id || r.ok) res.json({ success: true, result: d });
    else res.json({ success: false, error: JSON.stringify(d) });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

app.post('/api/whatsapp/broadcast', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const { phones, templateName, variables } = req.body;
    if (!phones || !phones.length) return res.json({ success: false, error: 'No phones provided' });
    let ok = 0, fail = 0;
    for (const phone of phones) {
      try {
        const r = await fetch(`${SELF_URL}/api/whatsapp/send`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ phone, templateName, variables })
        });
        const d = await r.json();
        if (d.success) ok++; else fail++;
      } catch { fail++; }
    }
    res.json({ success: true, sent: ok, failed: fail, total: phones.length });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ════════════════════════════════════════════════════════════════
//  DATA PERSISTENCE (generic key-value store)
// ════════════════════════════════════════════════════════════════
app.get('/api/data/load', (req, res) => {
  try {
    if (fs.existsSync(DATA_PATH))
      return res.json({ success: true, data: JSON.parse(fs.readFileSync(DATA_PATH, 'utf8')) });
    res.json({ success: true, data: null });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

app.post('/api/data/save', (req, res) => {
  try {
    const dir = path.dirname(DATA_PATH); if (!fs.existsSync(dir)) fs.mkdirSync(dir, {recursive:true}); atomicWrite(DATA_PATH, JSON.stringify(req.body, null, 2));
    res.json({ success: true, savedAt: new Date().toISOString() });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

// ════════════════════════════════════════════════════════════════
//  HEALTH CHECK
// ════════════════════════════════════════════════════════════════
let __shopifyHealthCache = { ok: null, checkedAt: 0, error: null, lastStatus: null };
app.get('/api/health', async (req, res) => {
  let shopifyAuthed = false;
  let shopifyAuthError = null;
  let shopifyAuthStatus = null;
  try {
    if (SHOPIFY_STORE && SHOPIFY_TOKEN) {
      const CACHE_TTL_MS = 60 * 1000;
      if (Date.now() - __shopifyHealthCache.checkedAt < CACHE_TTL_MS && __shopifyHealthCache.checkedAt > 0) {
        shopifyAuthed    = __shopifyHealthCache.ok === true;
        shopifyAuthError = __shopifyHealthCache.error;
        shopifyAuthStatus = __shopifyHealthCache.lastStatus;
      } else {
        const fetch = require('node-fetch');
        const r = await shopifyFetch(fetch, `https://${SHOPIFY_STORE}/admin/api/2024-01/shop.json`);
        shopifyAuthStatus = r.status;
        shopifyAuthed = r.ok;
        if (!r.ok) {
          const body = await r.text().catch(() => '');
          shopifyAuthError = 'Shopify ' + r.status + ' ' + r.statusText + ': ' + body.slice(0, 200);
        }
        __shopifyHealthCache = { ok: shopifyAuthed, checkedAt: Date.now(), error: shopifyAuthError, lastStatus: shopifyAuthStatus };
      }
    } else {
      shopifyAuthError = 'SHOPIFY_STORE or SHOPIFY_ACCESS_TOKEN not set';
    }
  } catch (e) {
    shopifyAuthError = e.message;
  }
  // #4 This endpoint is auth-EXEMPT (keep-alive self-ping + uptime monitors hit it),
  // so it must NOT leak business intel. Return only liveness + a boolean Shopify flag.
  // Full diagnostics (store domain, order counts, sync times, webhook URLs, error bodies)
  // are served from the authenticated /api/health/full below.
  res.json({
    status:    'ok',
    version:   '4.0',
    connected: shopifyAuthed,
    ts: new Date().toISOString()
  });
});

// Detailed diagnostics — behind the auth gate (NOT exempt). Same data the old
// /api/health used to expose to the world.
app.get('/api/health/full', async (req, res) => {
  let shopifyAuthed = __shopifyHealthCache.ok === true;
  let shopifyAuthError = __shopifyHealthCache.error;
  let shopifyAuthStatus = __shopifyHealthCache.lastStatus;
  res.json({
    status:        'ok',
    version:       '4.0',
    store:         SHOPIFY_STORE || 'not configured',
    connected:     shopifyAuthed,
    shopify:       shopifyAuthed,
    shopifyAuthError:  shopifyAuthError,
    shopifyAuthStatus: shopifyAuthStatus,
    velocity:      !!(VELOCITY_API_KEY || VELOCITY_USERNAME),
    bitespeed:     !!BITESPEED_API_KEY,
    cachedOrders:  ordersCache.orders.length,
    cachedAWBs:    Object.keys(velCache.shipments).length,
    lastShopifySync: ordersCache.lastSync,
    lastVelocitySync: velCache.lastSync,
    velocityWebhookUrl: `${SELF_URL}/api/webhooks/velocity`,
    ts: new Date().toISOString()
  });
});

app.get('/api/debug/shopify-probe', async (req, res) => {
  try {
    if (!SHOPIFY_STORE || !SHOPIFY_TOKEN) {
      return res.json({ success: false, error: 'SHOPIFY_STORE or SHOPIFY_TOKEN not set', storeSet: !!SHOPIFY_STORE, tokenSet: !!SHOPIFY_TOKEN });
    }
    const fetch = require('node-fetch');
    const target = (req.query.path || '/admin/api/2024-01/products.json?limit=5');
    const url = 'https://' + SHOPIFY_STORE + target;
    const r = await shopifyFetch(fetch, url);
    const body = await r.text();
    let parsed = null;
    try { parsed = JSON.parse(body); } catch(_) {}
    res.json({
      success: true,
      url,
      status: r.status,
      statusText: r.statusText,
      ok: r.ok,
      headers: { link: r.headers.get('Link') || null, contentType: r.headers.get('Content-Type') || null },
      bodyPreview: body.slice(0, 1200),
      arrayKeys: parsed && typeof parsed === 'object' ? Object.keys(parsed).filter(k => Array.isArray(parsed[k])) : null,
      firstArrayLength: parsed && typeof parsed === 'object' ? (Object.keys(parsed).filter(k => Array.isArray(parsed[k])).map(k => parsed[k].length)[0] ?? null) : null
    });
  } catch(e) { res.json({ success: false, error: e.message }); }
});

app.get('/api/debug/orders', (req, res) => {
  const sku     = req.query.sku || '';
  const matches = [];
  ordersCache.orders.forEach(o => (o.line_items || []).forEach(i => {
    if (!sku || (i.sku || '').toLowerCase().includes(sku.toLowerCase()))
      matches.push({ order_id: o.id, date: o.created_at, name: i.name, sku: i.sku, qty: i.quantity });
  }));
  res.json({ success: true, total_cached: ordersCache.orders.length, matches_found: matches.length, matches });
});

// ── Catch-all SPA ─────────────────────────────────────────────
// === Feature 1: Shopify Collections ===
let collectionsCache = { data: null, lastSync: 0 };
app.get('/api/collections', async (req, res) => {
  try {
    const TTL = 30 * 60 * 1000;
    if (collectionsCache.data && (Date.now() - collectionsCache.lastSync) < TTL) {
      return res.json({ success: true, collections: collectionsCache.data, cached: true });
    }
    const fetch = require('node-fetch');
    const domain = SHOPIFY_STORE;
    if (!domain) {
      return res.status(500).json({ success: false, error: 'SHOPIFY_STORE not configured' });
    }
    const [smart, custom] = await Promise.all([
      shopifyFetchAll(fetch, `https://${domain}/admin/api/2024-07/smart_collections.json?limit=250`).catch(() => []),
      shopifyFetchAll(fetch, `https://${domain}/admin/api/2024-07/custom_collections.json?limit=250`).catch(() => [])
    ]);
    const all = [
      ...((smart || []).map(c => ({ ...c, type: 'smart' }))),
      ...((custom || []).map(c => ({ ...c, type: 'custom' })))
    ];
    const results = [];
    for (const col of all) {
      let productIds = [];
      try {
        if (col.type === 'custom') {
          const collects = await shopifyFetchAll(fetch, `https://${domain}/admin/api/2024-07/collects.json?collection_id=${col.id}&limit=250`);
          productIds = (collects || []).map(c => c.product_id);
        } else {
          const prods = await shopifyFetchAll(fetch, `https://${domain}/admin/api/2024-07/products.json?collection_id=${col.id}&limit=250&fields=id`);
          productIds = (prods || []).map(p => p.id);
        }
      } catch (e) {
        console.error('[collections]', col.id, e.message);
      }
      results.push({ id: col.id, title: col.title, handle: col.handle, type: col.type, productIds });
    }
    collectionsCache = { data: results, lastSync: Date.now() };
    res.json({ success: true, collections: results, cached: false });
  } catch (err) {
    console.error('[/api/collections]', err);
    res.status(500).json({ success: false, error: err.message });
  }
});


// ════════════════════════════════════════════════════════════════
//  SHOWROOM REPLENISHMENT — Phase 1: Setup, Seeding, Audit
// ════════════════════════════════════════════════════════════════
const __srPath = require('path');
const __srFs = require('fs');
const __srDataDir = process.env.DATA_PATH ? __srPath.dirname(process.env.DATA_PATH) : __dirname;
const SHOWROOM_SETTINGS_PATH = __srPath.join(__srDataDir, 'showroom-settings.json');
const SHOWROOM_AUDIT_PATH = __srPath.join(__srDataDir, 'showroom-audit.json');

function loadShowroomSettings() {
  try { return JSON.parse(__srFs.readFileSync(SHOWROOM_SETTINGS_PATH, 'utf8')); }
  catch (e) { return { frontLocationId: '', backLocationId: '', defaultTarget: 1 }; }
}
function saveShowroomSettings(s) {
  try { atomicWrite(SHOWROOM_SETTINGS_PATH, JSON.stringify(s, null, 2)); }
  catch (e) { console.error('[showroom] settings save error:', e.message); }
}
function loadShowroomAudit() {
  try { return JSON.parse(__srFs.readFileSync(SHOWROOM_AUDIT_PATH, 'utf8')); }
  catch (e) { return { entries: [] }; }
}
function saveShowroomAudit(a) {
  try { atomicWrite(SHOWROOM_AUDIT_PATH, JSON.stringify(a, null, 2)); }
  catch (e) { console.error('[showroom] audit save error:', e.message); }
}

// GET /api/showroom/locations
app.get('/api/showroom/locations', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const r = await shopifyFetch(fetch, `https://${SHOPIFY_STORE}/admin/api/2024-01/locations.json`);
    const d = await r.json();
    res.json({ success: true, locations: (d.locations || []).map(l => ({ id: String(l.id), name: l.name, active: l.active !== false })) });
  } catch (e) { res.json({ success: false, error: e.message }); }
});

// GET /api/showroom/settings
app.get('/api/showroom/settings', (req, res) => {
  res.json({ success: true, settings: loadShowroomSettings() });
});

// POST /api/showroom/settings
app.post('/api/showroom/settings', (req, res) => {
  const { frontLocationId, backLocationId, defaultTarget } = req.body || {};
  if (!frontLocationId || !backLocationId) return res.json({ success: false, error: 'Missing front or back location' });
  if (String(frontLocationId) === String(backLocationId)) return res.json({ success: false, error: 'Front and back must be different locations' });
  const t = Number(defaultTarget);
  if (isNaN(t) || t < 0) return res.json({ success: false, error: 'Invalid default target' });
  const s = { frontLocationId: String(frontLocationId), backLocationId: String(backLocationId), defaultTarget: t };
  saveShowroomSettings(s);
  res.json({ success: true, settings: s });
});

// POST /api/showroom/seed/run — executes a batch of moves (used by Reconcile from Floor)
app.post('/api/showroom/seed/run', async (req, res) => {
  try {
    const settings = loadShowroomSettings();
    if (!settings.frontLocationId || !settings.backLocationId) return res.json({ success: false, error: 'Please configure Settings first' });
    const moves = (req.body && req.body.moves) || [];
    if (!Array.isArray(moves) || !moves.length) return res.json({ success: false, error: 'No moves provided' });
    const fetch = require('node-fetch');
    const audit = loadShowroomAudit();
    const results = [];
    const __sleep = (ms) => new Promise(r => setTimeout(r, ms));
    async function adjust(locId, iid, delta) {
      return shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels/adjust.json`, {
        method: 'POST',
        headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({ location_id: Number(locId), inventory_item_id: Number(iid), available_adjustment: delta })
      });
    }
    async function connect(locId, iid) {
      return shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels/connect.json`, {
        method: 'POST',
        headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({ location_id: Number(locId), inventory_item_id: Number(iid) })
      });
    }
    for (const m of moves) {
      const move = Number(m.move);
      if (!m.inventoryItemId || !move) { results.push({ sku: m.sku, ok: false, error: 'invalid move' }); continue; }
      const fromLoc = move > 0 ? settings.backLocationId : settings.frontLocationId;
      const toLoc = move > 0 ? settings.frontLocationId : settings.backLocationId;
      const qty = Math.abs(move);
      try {
        // 1) Try connect to destination first (idempotent) so adjust won't fail with "not connected"
        const rConn = await connect(toLoc, m.inventoryItemId);
        if (!rConn.ok && rConn.status !== 422) {
          // 422 = already connected, that's fine. Other errors are concerning but try to proceed.
          const eb = await rConn.text().catch(() => '');
          console.error('[showroom] connect non-422 fail', rConn.status, eb.slice(0,120));
        }
        // 2) Decrement at source
        const r1 = await adjust(fromLoc, m.inventoryItemId, -qty);
        if (!r1.ok) {
          const eb = await r1.text().catch(() => '');
          results.push({ sku: m.sku, ok: false, error: `from-adjust ${r1.status}: ${eb.slice(0,120)}` });
          audit.entries.unshift({ at: Date.now(), sku: m.sku, name: m.name, fromId: fromLoc, toId: toLoc, qty, source: 'seed', ok: false, error: eb.slice(0,120) });
          await __sleep(250);
          continue;
        }
        // 3) Increment at destination
        const r2 = await adjust(toLoc, m.inventoryItemId, qty);
        if (!r2.ok) {
          const eb = await r2.text().catch(() => '');
          // Rollback the source decrement
          await adjust(fromLoc, m.inventoryItemId, qty).catch(() => null);
          results.push({ sku: m.sku, ok: false, error: `to-adjust ${r2.status}: ${eb.slice(0,120)}` });
          audit.entries.unshift({ at: Date.now(), sku: m.sku, name: m.name, fromId: fromLoc, toId: toLoc, qty, source: 'seed', ok: false, error: eb.slice(0,120) });
          await __sleep(250);
          continue;
        }
        results.push({ sku: m.sku, ok: true, detail: `${fromLoc} → ${toLoc}  qty ${qty}` });
        audit.entries.unshift({ at: Date.now(), sku: m.sku, name: m.name, fromId: fromLoc, toId: toLoc, qty, source: 'seed', ok: true });
      } catch (e) {
        results.push({ sku: m.sku, ok: false, error: e.message });
        audit.entries.unshift({ at: Date.now(), sku: m.sku, name: m.name, fromId: fromLoc, toId: toLoc, qty, source: 'seed', ok: false, error: e.message });
      }
      await __sleep(1200); // throttle between variants (Shopify 2 calls/sec sustained limit)
    }
    if (audit.entries.length > 5000) audit.entries = audit.entries.slice(0, 5000);
    saveShowroomAudit(audit);
    res.json({ success: true, results });
  } catch (e) { res.json({ success: false, error: e.message }); }
});

// GET /api/showroom/audit
app.get('/api/showroom/audit', (req, res) => {
  const a = loadShowroomAudit();
  res.json({ success: true, entries: (a.entries || []).slice(0, 200) });
});


// ════════════════════════════════════════════════════════════════
//  SHOWROOM REPLENISHMENT — Phase 2: Live Queue + Webhook
// ════════════════════════════════════════════════════════════════
const SHOWROOM_QUEUE_PATH = __srPath.join(process.env.DATA_PATH ? __srPath.dirname(process.env.DATA_PATH) : __dirname, 'showroom-queue.json');

function loadShowroomQueue() {
  try { return JSON.parse(__srFs.readFileSync(SHOWROOM_QUEUE_PATH, 'utf8')); }
  catch (e) { return { items: [] }; }
}
function saveShowroomQueue(q) {
  try { atomicWrite(SHOWROOM_QUEUE_PATH, JSON.stringify(q, null, 2)); }
  catch (e) { console.error('[showroom] queue save error:', e.message); }
}

// Helper: enrich queue item with inventoryItemId + image by looking up variant
async function enrichQueueItem(fetch, item) {
  if (item.inventoryItemId && item.image) return item;
  try {
    if (item.variantId) {
      const vr = await shopifyFetch(fetch, `https://${SHOPIFY_STORE}/admin/api/2024-01/variants/${item.variantId}.json`);
      const vd = await vr.json();
      if (vd.variant) {
        item.inventoryItemId = item.inventoryItemId || vd.variant.inventory_item_id;
        // Get image from parent product
        if (!item.image && vd.variant.product_id) {
          const pr = await shopifyFetch(fetch, `https://${SHOPIFY_STORE}/admin/api/2024-01/products/${vd.variant.product_id}.json?fields=image,images,variants`);
          const pd = await pr.json();
          if (pd.product) {
            const vimg = (pd.product.images || []).find(img => (img.variant_ids || []).includes(Number(item.variantId)));
            item.image = (vimg && vimg.src) || (pd.product.image && pd.product.image.src) || null;
            const variant = (pd.product.variants || []).find(v => String(v.id) === String(item.variantId));
            if (variant && !item.variantTitle) item.variantTitle = variant.title;
            if (variant && !item.sku) item.sku = variant.sku;
          }
        }
      }
    }
  } catch (e) { console.error('[showroom] enrich error', item.sku, e.message); }
  return item;
}

// Self-healing prune: drop pending queue items whose FRONT quantity is already
// at/above target. The queue is fed by sale EVENTS (webhook) which never re-check
// live stock, so an item can be physically restocked (front=1 again) yet still
// linger as a phantom "pull from back" task. This makes the queue a live deficit
// view — an item only survives if the front is genuinely empty right now.
// Conservative: if we can't get a live level for an item, we KEEP it (never drop
// something we couldn't verify). Mutates queue.items; returns count removed.
async function pruneRestockedQueue(fetch, queue) {
  const settings = loadShowroomSettings();
  if (!settings.frontLocationId) return 0;
  const target = Number(settings.defaultTarget) || 1;
  const pending = queue.items.filter(x => !x.movedAt);
  if (!pending.length) return 0;

  const sleep = ms => new Promise(r => setTimeout(r, ms));
  // Ensure items have inventoryItemId so their front level is lookup-able.
  // Bounded per call (gentle on rate limits); converges over a few loads.
  const needIid = pending.filter(x => !x.inventoryItemId).slice(0, 40);
  for (const it of needIid) { await enrichQueueItem(fetch, it); await sleep(120); }

  // Batch-fetch live front levels for everything we can identify.
  const iids = [...new Set(pending.filter(x => x.inventoryItemId).map(x => String(x.inventoryItemId)))];
  const frontByIid = {};
  for (let i = 0; i < iids.length; i += 50) {
    const chunk = iids.slice(i, i + 50);
    const url = `https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels.json?inventory_item_ids=${chunk.join(',')}&location_ids=${settings.frontLocationId}&limit=250`;
    try {
      const lr = await shopifyFetch(fetch, url);
      if (lr.ok) {
        const ld = await lr.json();
        for (const lvl of (ld.inventory_levels || [])) frontByIid[String(lvl.inventory_item_id)] = Number(lvl.available) || 0;
      }
    } catch (e) { /* skip chunk; unverified items are kept below */ }
    await sleep(150);
  }

  const keep = new Set();
  for (const it of pending) {
    const iid = String(it.inventoryItemId || '');
    const stocked = iid && Object.prototype.hasOwnProperty.call(frontByIid, iid) && frontByIid[iid] >= target;
    if (!stocked) keep.add(it.id); // keep deficits AND anything we couldn't verify
  }
  const before = queue.items.length;
  queue.items = queue.items.filter(x => x.movedAt || keep.has(x.id));
  const removed = before - queue.items.length;
  if (removed) console.log(`[showroom-prune] dropped ${removed} already-restocked item(s) from queue`);
  return removed;
}

// POST /api/webhooks/shopify/orders-paid — Shopify webhook for sales
// Note: existing server.js already has express.raw on /api/webhooks/shopify base path
app.post('/api/webhooks/shopify/orders-paid', async (req, res) => {
  if (!verifyShopifyWebhook(req)) {
    console.warn('[showroom-wh] rejected: invalid HMAC');
    return res.status(401).json({ ok: false, error: 'invalid signature' });
  }
  try {
    // Body is raw Buffer due to existing express.raw config
    const raw = Buffer.isBuffer(req.body) ? req.body.toString('utf8') : (typeof req.body === 'string' ? req.body : JSON.stringify(req.body));
    const order = JSON.parse(raw);
    res.status(200).json({ ok: true });  // Ack immediately to Shopify
    // Process async after ack
    setImmediate(async () => {
      try {
        const settings = loadShowroomSettings();
        if (!settings.frontLocationId) { console.log('[showroom-wh] no settings, skip'); return; }
        const queue = loadShowroomQueue();

        // Idempotency: Shopify retries webhooks (and acks before processing), so the
        // same order can arrive twice. Skip if we've already processed this order id.
        if (!Array.isArray(queue.processedOrders)) queue.processedOrders = [];
        if (order.id && queue.processedOrders.includes(order.id)) {
          console.log(`[showroom-wh] order ${order.name || order.id} already processed, skipping`);
          return;
        }

        // Determine the location each line item was deducted from
        // POS orders set order.location_id; online orders use fulfillment location
        const orderLocId = String(order.location_id || '');
        const isFrontPOS = orderLocId === String(settings.frontLocationId);

        // Build a map of variant_id -> location_id from fulfillments (for online orders)
        const fulfillmentLocByVariant = {};
        for (const f of (order.fulfillments || [])) {
          for (const li of (f.line_items || [])) {
            if (li.variant_id && f.location_id) fulfillmentLocByVariant[String(li.variant_id)] = String(f.location_id);
          }
        }

        let addedCount = 0;
        for (const item of (order.line_items || [])) {
          if (!item.variant_id || !item.quantity) continue;
          const deductLoc = fulfillmentLocByVariant[String(item.variant_id)] || orderLocId;
          if (String(deductLoc) !== String(settings.frontLocationId)) continue;  // Only front deductions trigger replenishment

          // Look for existing pending entry for same variant
          const existing = queue.items.find(x => String(x.variantId) === String(item.variant_id) && !x.movedAt);
          if (existing) {
            existing.qty += item.quantity;
          } else {
            queue.items.push({
              id: `q_${Date.now()}_${item.variant_id}_${Math.random().toString(36).slice(2,6)}`,
              variantId: item.variant_id,
              inventoryItemId: null,
              sku: item.sku || '',
              name: item.title || item.name || '',
              variantTitle: item.variant_title || '',
              image: null,  // will be enriched on first /api/showroom/queue fetch
              qty: item.quantity,
              addedAt: Date.now(),
              source: 'webhook:orders/paid',
              orderId: order.id,
              orderName: order.name || ''
            });
            addedCount++;
          }
        }
        if (queue.items.length > 1000) queue.items = queue.items.slice(-1000);
        if (order.id) { queue.processedOrders.push(order.id); if (queue.processedOrders.length > 2000) queue.processedOrders = queue.processedOrders.slice(-2000); }
        saveShowroomQueue(queue);
        console.log(`[showroom-wh] order ${order.name || order.id} → added ${addedCount} queue items`);
      } catch (e) { console.error('[showroom-wh] async process error:', e.message); }
    });
  } catch (e) {
    console.error('[showroom] webhook parse error:', e.message);
    res.status(200).json({ ok: false });  // Still ack to avoid Shopify retry storms
  }
});

// GET /api/showroom/queue — list pending replenishments (auto-enriches first 50 items)
app.get('/api/showroom/queue', async (req, res) => {
  try {
    const queue = loadShowroomQueue();
    const fetch = require('node-fetch');
    // Self-heal: drop items whose front is already restocked (see pruneRestockedQueue).
    const pruned = await pruneRestockedQueue(fetch, queue);
    const pending = queue.items.filter(x => !x.movedAt);
    if (!pending.length) { if (pruned) saveShowroomQueue(queue); return res.json({ success: true, items: [], total: 0 }); }
    // Enrich up to 50 unenriched items to populate image+inventoryItemId
    const toEnrich = pending.filter(x => !x.image || !x.inventoryItemId).slice(0, 50);
    let changed = false;
    for (const item of toEnrich) {
      const before = JSON.stringify({i: item.inventoryItemId, img: item.image});
      await enrichQueueItem(fetch, item);
      const after = JSON.stringify({i: item.inventoryItemId, img: item.image});
      if (before !== after) changed = true;
    }
    if (changed || pruned) saveShowroomQueue(queue);
    res.json({ success: true, items: pending.slice(0, 200), total: pending.length });
  } catch (e) {
    res.json({ success: false, error: e.message });
  }
});

// POST /api/showroom/queue/move — execute a queue item move (back → front)
app.post('/api/showroom/queue/move', async (req, res) => {
  try {
    const { id, qty } = (req.body || {});
    if (!id) return res.json({ success: false, error: 'Missing id' });
    const queue = loadShowroomQueue();
    const idx = queue.items.findIndex(x => x.id === id);
    if (idx < 0) return res.json({ success: false, error: 'Queue item not found' });
    const item = queue.items[idx];
    const settings = loadShowroomSettings();
    if (!settings.frontLocationId || !settings.backLocationId) return res.json({ success: false, error: 'Configure Settings first' });

    const fetch = require('node-fetch');
    // B2: the move qty must be a positive integer and can never exceed what's
    // actually queued for this SKU. Number() alone would accept fractions
    // (2.5) or oversized values and pass them straight into the adjust call.
    const requested = Math.max(1, Math.floor(Number(qty || item.qty) || 1));
    let moveQty = Math.min(requested, Math.max(1, Number(item.qty) || 1));

    // Ensure we have inventoryItemId
    if (!item.inventoryItemId) await enrichQueueItem(fetch, item);
    if (!item.inventoryItemId) return res.json({ success: false, error: 'inventory_item_id unavailable' });

    // B1: never move more than physically exists at the back. reconcile/preview
    // caps moves by live backQty; this handler historically did not, so a move
    // against an empty/short back produced negative back + phantom front. The
    // total stays net-zero either way, but the F/B split would silently diverge
    // from reality and the audit log would record a move that didn't happen.
    let backAvail = null;
    try {
      const bl = await shopifyFetch(fetch,
        `https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels.json?inventory_item_ids=${Number(item.inventoryItemId)}&location_ids=${Number(settings.backLocationId)}&limit=250`);
      if (bl.ok) {
        const bd = await bl.json();
        const lvl = (bd.inventory_levels || [])[0];
        if (lvl && typeof lvl.available === 'number') backAvail = lvl.available;
      }
    } catch (e) { /* transient read failure — fall through; no worse than before */ }
    if (backAvail !== null) {
      if (backAvail <= 0) return res.json({ success: false, error: 'No stock at back to move' });
      if (moveQty > backAvail) moveQty = backAvail;
    }

    // Ensure front location is connected to this inventory item (idempotent)
    try {
      await shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels/connect.json`, {
        method: 'POST',
        headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({ location_id: Number(settings.frontLocationId), inventory_item_id: Number(item.inventoryItemId) })
      });
    } catch (e) { /* 422 already connected is fine */ }

    // 1) Decrement at back
    const r1 = await shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels/adjust.json`, {
      method: 'POST',
      headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify({ location_id: Number(settings.backLocationId), inventory_item_id: Number(item.inventoryItemId), available_adjustment: -moveQty })
    });
    if (!r1.ok) {
      const eb = await r1.text().catch(() => '');
      return res.json({ success: false, error: `back-decrement ${r1.status}: ${eb.slice(0,200)}` });
    }
    // 2) Increment at front
    const r2 = await shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels/adjust.json`, {
      method: 'POST',
      headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify({ location_id: Number(settings.frontLocationId), inventory_item_id: Number(item.inventoryItemId), available_adjustment: moveQty })
    });
    if (!r2.ok) {
      // rollback back-decrement
      await shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels/adjust.json`, {
        method: 'POST',
        headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({ location_id: Number(settings.backLocationId), inventory_item_id: Number(item.inventoryItemId), available_adjustment: moveQty })
      }).catch(() => null);
      const eb = await r2.text().catch(() => '');
      return res.json({ success: false, error: `front-increment ${r2.status}: ${eb.slice(0,200)}` });
    }

    // Remove from queue (or decrement qty if partial)
    if (moveQty >= item.qty) queue.items.splice(idx, 1);
    else item.qty -= moveQty;
    saveShowroomQueue(queue);

    // Audit log
    const audit = loadShowroomAudit();
    audit.entries.unshift({
      at: Date.now(),
      sku: item.sku, name: item.name,
      fromId: settings.backLocationId, toId: settings.frontLocationId,
      qty: moveQty,
      source: 'queue:replenish',
      orderId: item.orderId, orderName: item.orderName,
      ok: true
    });
    if (audit.entries.length > 5000) audit.entries = audit.entries.slice(0, 5000);
    saveShowroomAudit(audit);

    res.json({ success: true, removed: moveQty >= item.qty });
  } catch (e) { res.json({ success: false, error: e.message }); }
});

// POST /api/showroom/queue/dismiss — remove from queue without moving inventory
app.post('/api/showroom/queue/dismiss', (req, res) => {
  const { id } = (req.body || {});
  if (!id) return res.json({ success: false, error: 'Missing id' });
  const queue = loadShowroomQueue();
  const before = queue.items.length;
  queue.items = queue.items.filter(x => x.id !== id);
  saveShowroomQueue(queue);
  res.json({ success: true, removed: before - queue.items.length });
});

// POST /api/showroom/webhook/setup — register the orders/paid webhook with Shopify
app.post('/api/showroom/webhook/setup', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const proto = req.headers['x-forwarded-proto'] || req.protocol || 'https';
    const host = req.headers['x-forwarded-host'] || req.get('host');
    const webhookUrl = `${proto}://${host}/api/webhooks/shopify/orders-paid`;
    // List existing
    const lr = await shopifyFetch(fetch, `https://${SHOPIFY_STORE}/admin/api/2024-01/webhooks.json?topic=orders/paid&limit=250`);
    const ld = await lr.json();
    const existing = (ld.webhooks || []).find(w => w.address === webhookUrl);
    if (existing) return res.json({ success: true, webhookId: existing.id, status: 'already registered', address: webhookUrl });
    const r = await shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/webhooks.json`, {
      method: 'POST',
      headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify({ webhook: { topic: 'orders/paid', address: webhookUrl, format: 'json' } })
    });
    const j = await r.json();
    if (!r.ok) return res.json({ success: false, error: `${r.status}: ${JSON.stringify(j).slice(0,300)}` });
    res.json({ success: true, webhookId: j.webhook && j.webhook.id, address: webhookUrl, status: 'created' });
  } catch (e) { res.json({ success: false, error: e.message }); }
});

// GET /api/showroom/webhook/status — check whether webhook is registered
app.get('/api/showroom/webhook/status', async (req, res) => {
  try {
    const fetch = require('node-fetch');
    const proto = req.headers['x-forwarded-proto'] || req.protocol || 'https';
    const host = req.headers['x-forwarded-host'] || req.get('host');
    const expected = `${proto}://${host}/api/webhooks/shopify/orders-paid`;
    const lr = await shopifyFetch(fetch, `https://${SHOPIFY_STORE}/admin/api/2024-01/webhooks.json?topic=orders/paid&limit=250`);
    const ld = await lr.json();
    const hook = (ld.webhooks || []).find(w => w.address === expected);
    res.json({ success: true, registered: !!hook, webhook: hook || null, expectedAddress: expected, allOrdersPaidHooks: (ld.webhooks || []).map(w => ({id: w.id, address: w.address})) });
  } catch (e) { res.json({ success: false, error: e.message }); }
});


// ════════════════════════════════════════════════════════════════
//  SHOWROOM REPLENISHMENT — Phase 3: Inventory Snapshot endpoint
// ════════════════════════════════════════════════════════════════
// GET /api/showroom/inventory — full per-variant breakdown with per-location qtys
app.get('/api/showroom/inventory', async (req, res) => {
  try {
    const settings = loadShowroomSettings();
    if (!settings.frontLocationId || !settings.backLocationId) {
      return res.json({ success: false, error: 'Please configure Settings first' });
    }
    const fetch = require('node-fetch');

    // Pull all products + variants + images + vendor + category
    const all = await shopifyFetchAll(fetch,
      `https://${SHOPIFY_STORE}/admin/api/2024-01/products.json?limit=250&fields=id,title,variants,image,images,vendor,product_type`
    );
    const variants = [];
    for (const p of all) {
      const vim = {};
      (p.images || []).forEach(img => (img.variant_ids || []).forEach(vid => { vim[String(vid)] = img.src; }));
      const mainImg = p.image ? p.image.src : null;
      for (const v of (p.variants || [])) {
        if (!v.inventory_item_id) continue;
        variants.push({
          productId: p.id,
          name: p.title,
          variantTitle: v.title || '',
          sku: v.sku || '',
          variantId: v.id,
          inventoryItemId: v.inventory_item_id,
          vendor: p.vendor || '',
          category: p.product_type || '',
          price: parseFloat(v.price) || 0,
          image: vim[String(v.id)] || mainImg
        });
      }
    }

    // Fetch inventory levels for both locations (50 IDs per batch, retry on 429)
    const iids = variants.map(v => v.inventoryItemId);
    const levels = {};
    const __sleep = (ms) => new Promise(r => setTimeout(r, ms));
    for (let i = 0; i < iids.length; i += 50) {
      const chunk = iids.slice(i, i + 50);
      const url = `https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels.json?inventory_item_ids=${chunk.join(',')}&location_ids=${settings.frontLocationId},${settings.backLocationId}&limit=250`;
      let ok = false;
      for (let t = 0; t < 4 && !ok; t++) {
        try {
          const lr = await shopifyFetch(fetch, url);
          if (lr.ok) {
            const ld = await lr.json();
            for (const lvl of (ld.inventory_levels || [])) {
              const k = String(lvl.inventory_item_id);
              if (!levels[k]) levels[k] = {};
              levels[k][String(lvl.location_id)] = Number(lvl.available) || 0;
            }
            ok = true;
          } else if (lr.status === 429) {
            const ra = parseFloat(lr.headers.get('Retry-After') || '2');
            await __sleep(Math.max(ra * 1000, 1500 * (t + 1)));
          } else { console.error('[showroom/inventory] levels', lr.status); break; }
        } catch (e) { console.error('[showroom/inventory] fetch', e.message); break; }
      }
      await __sleep(200);
    }

    // Build per-variant rows + meta totals + status counts
    const target = Number(settings.defaultTarget) || 1;
    const rows = [];
    let totalUnits = 0, totalFront = 0, totalBack = 0;
    let countOK = 0, countOverstocked = 0, countUnderstocked = 0, countOOS = 0, countOnlyBack = 0;
    for (const v of variants) {
      const lvl = levels[String(v.inventoryItemId)] || {};
      const frontQty = Number(lvl[String(settings.frontLocationId)]) || 0;
      const backQty = Number(lvl[String(settings.backLocationId)]) || 0;
      const total = frontQty + backQty;
      let status = 'ok';
      if (total <= 0) { status = 'oos'; countOOS++; }
      else if (frontQty === 0 && backQty > 0) { status = 'only-back'; countOnlyBack++; }
      else if (frontQty > target) { status = 'overstocked'; countOverstocked++; }
      else if (frontQty < target && backQty > 0) { status = 'understocked'; countUnderstocked++; }
      else countOK++;
      totalUnits += total;
      totalFront += frontQty;
      totalBack += backQty;
      rows.push({ ...v, frontQty, backQty, total, target, status, salesValue: total * v.price });
    }

    res.json({
      success: true,
      meta: {
        totalVariants: variants.length,
        totalUnits, totalFront, totalBack,
        countOK, countOverstocked, countUnderstocked, countOOS, countOnlyBack,
        frontLocationId: settings.frontLocationId,
        backLocationId: settings.backLocationId,
        target
      },
      rows
    });
  } catch (e) { res.json({ success: false, error: e.message }); }
});

// POST /api/showroom/reconcile/exact
// Owner-only, sheet-driven inventory correction. The request is dry-run by
// default and applies only when `apply: true` is supplied. Quantities are set
// as physical `on_hand` amounts (not merely available amounts), because the
// source workbook is a physical Display/Warehouse count.
app.post('/api/showroom/reconcile/exact', async (req, res) => {
  try {
    const roles = Array.isArray(req.user && req.user.roles)
      ? req.user.roles
      : [req.user && req.user.role].filter(Boolean);
    if (!roles.map(role => String(role).toLowerCase()).includes('owner')) {
      return res.status(403).json({ success: false, error: 'Owner only.' });
    }
    const settings = loadShowroomSettings();
    if (!settings.frontLocationId || !settings.backLocationId) {
      return res.status(400).json({ success: false, error: 'Configure Display and Warehouse locations first.' });
    }
    const rows = Array.isArray(req.body && req.body.rows) ? req.body.rows : [];
    if (!rows.length || rows.length > 2000) {
      return res.status(400).json({ success: false, error: 'Provide between 1 and 2,000 SKU rows.' });
    }
    const aliases = req.body && typeof req.body.aliases === 'object' && req.body.aliases
      ? req.body.aliases
      : {};
    const zeroUnlisted = req.body && req.body.zeroUnlisted !== false;
    const apply = req.body && req.body.apply === true;

    async function graphql(query, variables) {
      const response = await shopifyClient.request(
        `https://${SHOPIFY_STORE}/admin/api/2024-01/graphql.json`,
        { method: 'POST', body: JSON.stringify({ query, variables }) }
      );
      const body = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(`Shopify GraphQL ${response.status}: ${JSON.stringify(body).slice(0, 300)}`);
      if (Array.isArray(body.errors) && body.errors.length) {
        throw new Error(body.errors.map(error => error.message).join('; '));
      }
      return body.data || {};
    }

    const all = await shopifyFetchAll(require('node-fetch'),
      `https://${SHOPIFY_STORE}/admin/api/2024-01/products.json?limit=250&fields=id,title,variants`
    );
    const variants = [];
    for (const product of all) {
      for (const variant of product.variants || []) {
        if (!variant.inventory_item_id || !normalizeSku(variant.sku)) continue;
        variants.push({
          productId: String(product.id),
          name: product.title || '',
          sku: variant.sku || '',
          variantId: String(variant.id),
          inventoryItemId: String(variant.inventory_item_id),
        });
      }
    }

    const levels = {};
    const connected = {};
    const inventoryIds = variants.map(variant => `gid://shopify/InventoryItem/${variant.inventoryItemId}`);
    const quantityQuery = `query ExactInventoryLevels($ids: [ID!]!) {
      nodes(ids: $ids) {
        ... on InventoryItem {
          id
          inventoryLevels(first: 2) {
            nodes {
              location { id }
              quantities(names: ["on_hand"]) { name quantity }
            }
          }
        }
      }
    }`;
    for (let index = 0; index < inventoryIds.length; index += 75) {
      const data = await graphql(quantityQuery, { ids: inventoryIds.slice(index, index + 75) });
      for (const node of data.nodes || []) {
        if (!node || !node.id) continue;
        const itemId = String(node.id).split('/').pop();
        levels[itemId] = levels[itemId] || {};
        connected[itemId] = connected[itemId] || {};
        for (const level of (node.inventoryLevels && node.inventoryLevels.nodes) || []) {
          const locationId = String(level.location && level.location.id || '').split('/').pop();
          const quantity = (level.quantities || []).find(entry => entry.name === 'on_hand');
          if (!locationId) continue;
          levels[itemId][locationId] = Number(quantity && quantity.quantity || 0);
          connected[itemId][locationId] = true;
        }
      }
    }

    const plan = buildExactPlan({
      variants,
      levels,
      rows,
      aliases,
      frontLocationId: settings.frontLocationId,
      backLocationId: settings.backLocationId,
      zeroUnlisted,
    });
    const preview = {
      success: true,
      applied: false,
      meta: {
        shopifyVariants: variants.length,
        desiredSkus: plan.desiredSkuCount,
        changes: plan.changes.length,
        missingSkus: plan.missing.length,
        duplicateSkuGroups: plan.duplicateVariants.length,
        ...plan.totals,
      },
      missing: plan.missing,
      duplicates: plan.duplicateVariants,
      sample: plan.changes.slice(0, 100),
    };
    if (!apply) return res.json(preview);
    if (plan.missing.length) {
      return res.status(409).json({ ...preview, error: 'Nothing was changed because one or more sheet SKUs are missing in Shopify.' });
    }

    // Activate only desired non-zero locations that are not yet stocked there.
    // Zero quantities at unconnected locations already equal the desired state.
    const connectErrors = [];
    for (const change of plan.changes) {
      if (change.to <= 0 || (connected[change.inventoryItemId] || {})[change.locationId]) continue;
      const response = await shopifyClient.request(
        `https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels/connect.json`,
        {
          method: 'POST',
          body: JSON.stringify({
            location_id: Number(change.locationId),
            inventory_item_id: Number(change.inventoryItemId),
          }),
        }
      );
      if (!response.ok && response.status !== 422) {
        connectErrors.push({ sku: change.sku, location: change.location, status: response.status, body: (await response.text()).slice(0, 300) });
      } else {
        connected[change.inventoryItemId] = connected[change.inventoryItemId] || {};
        connected[change.inventoryItemId][change.locationId] = true;
      }
    }
    if (connectErrors.length) {
      return res.status(502).json({ ...preview, error: 'Could not activate every required location.', connectErrors });
    }

    const setMutation = `mutation SetExactInventory($input: InventorySetQuantitiesInput!) {
      inventorySetQuantities(input: $input) {
        inventoryAdjustmentGroup { createdAt reason }
        userErrors { field message }
      }
    }`;
    const batches = [];
    for (let index = 0; index < plan.changes.length; index += 200) {
      const slice = plan.changes.slice(index, index + 200);
      const data = await graphql(setMutation, {
        input: {
          name: 'on_hand',
          reason: 'correction',
          ignoreCompareQuantity: true,
          referenceDocumentUri: `gid://sanki/PhysicalInventory/${Date.now()}-${index / 200 + 1}`,
          quantities: slice.map(change => ({
            inventoryItemId: `gid://shopify/InventoryItem/${change.inventoryItemId}`,
            locationId: `gid://shopify/Location/${change.locationId}`,
            quantity: change.to,
          })),
        },
      });
      const result = data.inventorySetQuantities || {};
      const userErrors = result.userErrors || [];
      batches.push({ count: slice.length, userErrors });
      if (userErrors.length) {
        return res.status(502).json({ ...preview, error: 'Shopify rejected an inventory batch.', batches });
      }
    }

    res.json({ ...preview, applied: true, batches });
  } catch (error) {
    console.error('[/api/showroom/reconcile/exact]', error);
    res.status(500).json({ success: false, error: error.message });
  }
});


// ════════════════════════════════════════════════════════════════
//  SHOWROOM REPLENISHMENT — Phase 4: Reconcile from Floor List
// ════════════════════════════════════════════════════════════════
// POST /api/showroom/reconcile/preview
// Body: { skus: ["SKU1","SKU2",...] } — list of SKUs currently hanging at the front showroom
// Returns: moves array (same shape as seed/run accepts) + meta
app.post('/api/showroom/reconcile/preview', async (req, res) => {
  try {
    const settings = loadShowroomSettings();
    if (!settings.frontLocationId || !settings.backLocationId) {
      return res.json({ success: false, error: 'Configure Settings first' });
    }
    const inputSkus = (req.body && req.body.skus) || [];
    if (!Array.isArray(inputSkus) || !inputSkus.length) {
      return res.json({ success: false, error: 'No SKUs provided' });
    }
    const frontSet = new Set(inputSkus.map(s => String(s).trim().toUpperCase()).filter(Boolean));
    if (!frontSet.size) return res.json({ success: false, error: 'No valid SKUs after cleaning' });

    const fetch = require('node-fetch');
    // Pull all products with variants and images
    const all = await shopifyFetchAll(fetch,
      `https://${SHOPIFY_STORE}/admin/api/2024-01/products.json?limit=250&fields=id,title,variants,image,images`
    );
    const variants = [];
    for (const p of all) {
      const vim = {};
      (p.images || []).forEach(img => (img.variant_ids || []).forEach(vid => { vim[String(vid)] = img.src; }));
      const mainImg = p.image ? p.image.src : null;
      for (const v of (p.variants || [])) {
        if (!v.inventory_item_id) continue;
        variants.push({
          name: p.title,
          variantTitle: v.title || '',
          sku: v.sku || '',
          variantId: v.id,
          inventoryItemId: v.inventory_item_id,
          image: vim[String(v.id)] || mainImg
        });
      }
    }
    // Fetch inventory_levels for both locations
    const iids = variants.map(v => v.inventoryItemId);
    const levels = {};
    const __sleep = (ms) => new Promise(r => setTimeout(r, ms));
    for (let i = 0; i < iids.length; i += 50) {
      const chunk = iids.slice(i, i + 50);
      const url = `https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels.json?inventory_item_ids=${chunk.join(',')}&location_ids=${settings.frontLocationId},${settings.backLocationId}&limit=250`;
      let ok = false;
      for (let t = 0; t < 4 && !ok; t++) {
        try {
          const lr = await shopifyFetch(fetch, url);
          if (lr.ok) {
            const ld = await lr.json();
            for (const lvl of (ld.inventory_levels || [])) {
              const k = String(lvl.inventory_item_id);
              if (!levels[k]) levels[k] = {};
              levels[k][String(lvl.location_id)] = Number(lvl.available) || 0;
            }
            ok = true;
          } else if (lr.status === 429) {
            const ra = parseFloat(lr.headers.get('Retry-After') || '2');
            await __sleep(Math.max(ra * 1000, 1500 * (t + 1)));
          } else break;
        } catch (e) { break; }
      }
      await __sleep(200);
    }

    // Compute desired state and required moves
    const moves = [];
    let totalUnitsMoving = 0, unitsToFront = 0, unitsToBack = 0;
    let variantsAlreadyOK = 0, variantsOOS = 0;
    const foundSkus = new Set();
    for (const v of variants) {
      const skuUpper = (v.sku || '').toUpperCase();
      const inList = frontSet.has(skuUpper);
      if (inList) foundSkus.add(skuUpper);
      const lvl = levels[String(v.inventoryItemId)] || {};
      const frontQty = Number(lvl[String(settings.frontLocationId)]) || 0;
      const backQty = Number(lvl[String(settings.backLocationId)]) || 0;
      const total = frontQty + backQty;
      if (total <= 0) { variantsOOS++; continue; }
      // Desired front: 1 if SKU in list AND there's stock to display, else 0
      const desiredFront = (inList && total > 0) ? 1 : 0;
      let move = desiredFront - frontQty;  // positive: move from back→front; negative: move front→back
      // Constrain by available stock
      if (move > 0 && move > backQty) move = backQty;
      if (move < 0 && (-move) > frontQty) move = -frontQty;
      if (move === 0) { variantsAlreadyOK++; continue; }
      moves.push({
        sku: v.sku, name: v.name, variantTitle: v.variantTitle,
        inventoryItemId: v.inventoryItemId,
        frontQty, backQty, desiredFront, desiredBack: total - desiredFront,
        move,
        inList,
        image: v.image
      });
      totalUnitsMoving += Math.abs(move);
      if (move > 0) unitsToFront += move;
      else unitsToBack += -move;
    }

    const notFoundSkus = Array.from(frontSet).filter(s => !foundSkus.has(s)).slice(0, 200);
    res.json({
      success: true,
      meta: {
        skusInList: frontSet.size,
        skusFoundInStore: foundSkus.size,
        skusNotFound: frontSet.size - foundSkus.size,
        variantsToMove: moves.length,
        variantsAlreadyOK,
        variantsOOS,
        totalUnitsMoving,
        unitsToFront,
        unitsToBack,
        totalVariants: variants.length
      },
      moves,
      notFoundSkus
    });
  } catch (e) { res.json({ success: false, error: e.message }); }
});

// ════════════════════════════════════════════════════════════════
//  SHOWROOM REPLENISHMENT — Phase 5: Auto-register webhook,
//  reconcile catch-up scan, and email notifications (Resend)
// ════════════════════════════════════════════════════════════════
const RESEND_API_KEY   = process.env.RESEND_API_KEY || '';
const NOTIFY_EMAIL_TO  = process.env.NOTIFY_EMAIL_TO || 'sankiinventory@gmail.com';
const NOTIFY_EMAIL_FROM= process.env.NOTIFY_EMAIL_FROM || 'SANKI Inventory <onboarding@resend.dev>';
const SHOWROOM_NOTIFY_PATH = __srPath.join(__srDataDir, 'showroom-notify.json');

function loadNotifyState() {
  try { return JSON.parse(__srFs.readFileSync(SHOWROOM_NOTIFY_PATH, 'utf8')); }
  catch (e) { return { lastDigestDate: '', lastNudgeAt: 0, lastNudgeVariantKey: '' }; }
}
function saveNotifyState(s) {
  try { atomicWrite(SHOWROOM_NOTIFY_PATH, JSON.stringify(s, null, 2)); }
  catch (e) { console.error('[showroom-notify] save error:', e.message); }
}

// Return the current time in IST (UTC+5:30) as { hh, mm, dateStr }
function istNow() {
  const d = new Date(Date.now() + 5.5 * 3600 * 1000); // shift to IST
  return {
    hh: d.getUTCHours(),
    mm: d.getUTCMinutes(),
    dateStr: d.toISOString().slice(0, 10) // YYYY-MM-DD in IST
  };
}

// Send an email via Resend HTTP API. If no key is set, log instead of sending
// so the notification logic can be exercised safely before the key is configured.
async function sendEmail(subject, html) {
  if (!RESEND_API_KEY) {
    console.log(`[email:log-only] would send to ${NOTIFY_EMAIL_TO} — "${subject}"`);
    return { ok: false, skipped: true };
  }
  try {
    const fetch = require('node-fetch');
    const r = await fetch('https://api.resend.com/emails', {
      method: 'POST',
      headers: { 'Authorization': `Bearer ${RESEND_API_KEY}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ from: NOTIFY_EMAIL_FROM, to: [NOTIFY_EMAIL_TO], subject, html })
    });
    if (!r.ok) { const body = (await r.text()).slice(0,300); console.error('[email] Resend error', r.status, body); return { ok: false, status: r.status, error: body }; }
    return { ok: true };
  } catch (e) { console.error('[email] send failed:', e.message); return { ok: false, error: e.message }; }
}

function escapeHtml(s) {
  return String(s == null ? '' : s).replace(/[&<>"']/g, c =>
    ({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[c]));
}

// Build a refill digest email body from the current queue items.
function buildRefillEmail(items, title) {
  const appUrl = `${SELF_URL}/showroom-replenishment.html`;
  const rowsHtml = items.map((it, i) => `
    <tr>
      <td style="padding:6px 8px;border:1px solid #e5e7eb;text-align:center;">${i + 1}</td>
      <td style="padding:6px 8px;border:1px solid #e5e7eb;">
        ${it.image ? `<img src="${escapeHtml(it.image)}" width="40" height="40" style="border-radius:4px;object-fit:cover;vertical-align:middle;margin-right:6px;">` : ''}
        ${escapeHtml(it.name)}${it.variantTitle ? `<span style="color:#6b7280;"> / ${escapeHtml(it.variantTitle)}</span>` : ''}
      </td>
      <td style="padding:6px 8px;border:1px solid #e5e7eb;font-family:monospace;">${escapeHtml(it.sku || '')}</td>
      <td style="padding:6px 8px;border:1px solid #e5e7eb;text-align:center;font-weight:600;">${it.qty || 1}</td>
    </tr>`).join('');
  return `
  <div style="font-family:-apple-system,Segoe UI,Roboto,Arial,sans-serif;max-width:640px;margin:0 auto;color:#111827;">
    <h2 style="margin:0 0 4px;">🧥 SANKI — ${escapeHtml(title)}</h2>
    <p style="color:#6b7280;margin:0 0 16px;">${items.length} item${items.length === 1 ? '' : 's'} need moving from the warehouse to the showroom floor.</p>
    <table style="border-collapse:collapse;width:100%;font-size:14px;">
      <thead>
        <tr style="background:#1f2937;color:#fff;">
          <th style="padding:8px;border:1px solid #1f2937;">#</th>
          <th style="padding:8px;border:1px solid #1f2937;text-align:left;">Product / Variant</th>
          <th style="padding:8px;border:1px solid #1f2937;text-align:left;">SKU</th>
          <th style="padding:8px;border:1px solid #1f2937;">Move</th>
        </tr>
      </thead>
      <tbody>${rowsHtml}</tbody>
    </table>
    <p style="margin:16px 0;">
      <a href="${appUrl}" style="background:#111827;color:#fff;padding:10px 16px;border-radius:6px;text-decoration:none;font-weight:600;">Open Replenishment app →</a>
    </p>
    <p style="color:#9ca3af;font-size:12px;">Open the Replenishment Queue tab and confirm each move (sets front = target, warehouse − moved). Sent automatically by SANKI Inventory.</p>
  </div>`;
}

// Register the orders/paid webhook on startup if it isn't already registered.
// Idempotent: checks for an existing hook at our address before creating.
async function ensureOrdersPaidWebhook() {
  if (!SHOPIFY_STORE || !SHOPIFY_TOKEN) return;
  try {
    const fetch = require('node-fetch');
    const webhookUrl = `${SELF_URL}/api/webhooks/shopify/orders-paid`;
    if (webhookUrl.startsWith('http://localhost')) {
      console.log('[showroom-wh] skip auto-register on localhost (no public URL)');
      return;
    }
    const lr = await shopifyFetch(fetch, `https://${SHOPIFY_STORE}/admin/api/2024-01/webhooks.json?topic=orders/paid&limit=250`);
    const ld = await lr.json();
    const existing = (ld.webhooks || []).find(w => w.address === webhookUrl);
    if (existing) { console.log(`[showroom-wh] orders/paid already registered → ${webhookUrl}`); return; }
    const r = await shopifyClient.request(`https://${SHOPIFY_STORE}/admin/api/2024-01/webhooks.json`, {
      method: 'POST',
      headers: { 'X-Shopify-Access-Token': SHOPIFY_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify({ webhook: { topic: 'orders/paid', address: webhookUrl, format: 'json' } })
    });
    const j = await r.json();
    if (!r.ok) { console.error('[showroom-wh] auto-register failed', r.status, JSON.stringify(j).slice(0,200)); return; }
    console.log(`[showroom-wh] ✅ auto-registered orders/paid webhook id=${j.webhook && j.webhook.id} → ${webhookUrl}`);
  } catch (e) { console.error('[showroom-wh] auto-register error:', e.message); }
}

// Reconcile catch-up scan: find variants where front < target and back > 0
// (the webhook only catches sales AFTER registration; this catches everything
// else — pre-existing deficits, POS quirks, manual stock edits) and tops up
// the same queue the webhook feeds, deduped by variantId.
async function reconcileFrontDeficits() {
  if (!SHOPIFY_STORE || !SHOPIFY_TOKEN) return { added: 0 };
  const settings = loadShowroomSettings();
  if (!settings.frontLocationId || !settings.backLocationId) return { added: 0 };
  const target = Number(settings.defaultTarget) || 1;
  try {
    const fetch = require('node-fetch');
    const all = await shopifyFetchAll(fetch,
      `https://${SHOPIFY_STORE}/admin/api/2024-01/products.json?limit=250&fields=id,title,variants,image,images`);
    const variants = [];
    for (const p of all) {
      const vim = {};
      (p.images || []).forEach(img => (img.variant_ids || []).forEach(vid => { vim[String(vid)] = img.src; }));
      const mainImg = p.image ? p.image.src : null;
      for (const v of (p.variants || [])) {
        if (!v.inventory_item_id) continue;
        variants.push({
          variantId: v.id, inventoryItemId: v.inventory_item_id,
          sku: v.sku || '', name: p.title, variantTitle: v.title || '',
          image: vim[String(v.id)] || mainImg
        });
      }
    }
    const iids = variants.map(v => v.inventoryItemId);
    const levels = {};
    const sleep = ms => new Promise(r => setTimeout(r, ms));
    for (let i = 0; i < iids.length; i += 50) {
      const chunk = iids.slice(i, i + 50);
      const url = `https://${SHOPIFY_STORE}/admin/api/2024-01/inventory_levels.json?inventory_item_ids=${chunk.join(',')}&location_ids=${settings.frontLocationId},${settings.backLocationId}&limit=250`;
      try {
        const lr = await shopifyFetch(fetch, url);
        if (lr.ok) {
          const ld = await lr.json();
          for (const lvl of (ld.inventory_levels || [])) {
            const k = String(lvl.inventory_item_id);
            if (!levels[k]) levels[k] = {};
            levels[k][String(lvl.location_id)] = Number(lvl.available) || 0;
          }
        }
      } catch (e) { /* skip chunk on error */ }
      await sleep(200);
    }
    const queue = loadShowroomQueue();
    const pendingVariantIds = new Set(queue.items.filter(x => !x.movedAt).map(x => String(x.variantId)));
    let added = 0;
    for (const v of variants) {
      const lvl = levels[String(v.inventoryItemId)] || {};
      const frontQty = Number(lvl[String(settings.frontLocationId)]) || 0;
      const backQty = Number(lvl[String(settings.backLocationId)]) || 0;
      if (frontQty >= target || backQty <= 0) continue;      // no deficit or nothing to move
      if (pendingVariantIds.has(String(v.variantId))) continue; // already queued
      const moveQty = Math.min(target - frontQty, backQty);   // cap by what's in back
      if (moveQty < 1) continue;
      queue.items.push({
        id: `q_scan_${Date.now()}_${v.variantId}_${Math.random().toString(36).slice(2,6)}`,
        variantId: v.variantId, inventoryItemId: v.inventoryItemId,
        sku: v.sku, name: v.name, variantTitle: v.variantTitle, image: v.image,
        qty: moveQty, addedAt: Date.now(), source: 'scan:reconcile'
      });
      pendingVariantIds.add(String(v.variantId));
      added++;
    }
    if (added) { if (queue.items.length > 1000) queue.items = queue.items.slice(-1000); saveShowroomQueue(queue); }
    console.log(`[showroom-scan] reconcile complete — ${added} deficit item(s) added to queue`);
    return { added };
  } catch (e) { console.error('[showroom-scan] error:', e.message); return { added: 0 }; }
}

// Notification tick — runs frequently; decides when to send the daily digest
// (09:30 IST) and the throttled 2-hourly nudge (11:00–22:00 IST, only on change).
async function notificationTick() {
  try {
    const queue = loadShowroomQueue();
    // Self-heal before deciding what to send, so alerts only list genuine deficits.
    try {
      const fetch = require('node-fetch');
      if (await pruneRestockedQueue(fetch, queue)) saveShowroomQueue(queue);
    } catch (e) { /* prune best-effort; fall through with whatever we have */ }
    const pending = queue.items.filter(x => !x.movedAt);
    const state = loadNotifyState();
    const { hh, mm, dateStr } = istNow();

    // Daily digest at 09:30 IST (fires within the 09:30–09:39 window, once/day)
    if (hh === 9 && mm >= 30 && mm < 40 && state.lastDigestDate !== dateStr) {
      if (pending.length > 0) {
        const html = buildRefillEmail(pending, 'Daily floor refill list');
        await sendEmail(`SANKI floor refill — ${pending.length} item${pending.length===1?'':'s'} to move today`, html);
      } else {
        console.log('[showroom-notify] daily digest: queue empty, nothing to send');
      }
      state.lastDigestDate = dateStr; // mark done even if empty, so we don't recheck all window
      saveNotifyState(state);
      return;
    }

    // Throttled nudge: only during 11:00–22:00 IST, at most every 2h, and only
    // when the set of pending items has changed since the last nudge.
    if (hh >= 11 && hh < 22 && pending.length > 0) {
      const key = pending.map(x => `${x.variantId}:${x.qty}`).sort().join('|');
      const twoHours = 2 * 3600 * 1000;
      const dueByTime = (Date.now() - (state.lastNudgeAt || 0)) >= twoHours;
      const changed = key !== state.lastNudgeVariantKey;
      if (dueByTime && changed) {
        const html = buildRefillEmail(pending, 'New items need restocking');
        await sendEmail(`SANKI floor refill — ${pending.length} pending`, html);
        state.lastNudgeAt = Date.now();
        state.lastNudgeVariantKey = key;
        saveNotifyState(state);
      }
    }
  } catch (e) { console.error('[showroom-notify] tick error:', e.message); }
}

// GET /api/showroom/notify/test — send a test email to confirm the pipeline works
app.get('/api/showroom/notify/test', async (req, res) => {
  const html = `<div style="font-family:sans-serif;">
    <h2>✅ SANKI email test</h2>
    <p>If you're reading this, the refill notification email pipeline is working.</p>
    <p style="color:#6b7280;font-size:12px;">Sent ${new Date().toISOString()}</p></div>`;
  const r = await sendEmail('SANKI email test — refill alerts are live', html);
  res.json({
    success: true,
    to: NOTIFY_EMAIL_TO,
    sent: !!(r && r.ok),
    skipped: !!(r && r.skipped),
    error: (r && r.error) || null,
    note: RESEND_API_KEY ? 'Email dispatched via Resend — check the inbox.' : 'RESEND_API_KEY not set — logged only, no email sent.'
  });
});

// ── Business OS modules (self-contained routers, mounted before the
//    catch-all so their /api/* routes resolve instead of falling
//    through to index.html). Each module owns its own store + helpers.
app.use(require('./modules/rack-locations').router);
app.use(require('./modules/stock-movements').router);
app.use(require('./modules/inventory-care').router);
app.use(require('./modules/auth-users').router);
app.use(require('./modules/daily-sop').router);
app.use(require('./modules/sales').router);
app.use(require('./modules/orders').router);
app.use(require('./modules/procurement').router);
app.use(require('./modules/fresh-procurement').router);
app.use(require('./modules/casuals').router);
app.use(require('./modules/size-tracker').router);
app.use(require('./modules/credit-cards').router);
// Credit-card routes must stay before expenses: POST /api/expenses/:id would
// otherwise interpret "credit-cards" as an expense id and return Not found.
app.use(require('./modules/expenses').router);
app.use(require('./modules/telegram').router);
app.use(require('./modules/seo-control').router);
app.use(require('./modules/meta-ads').router);
app.use(require('./modules/content-production').router);
app.use(require('./modules/salary').router);
app.use(require('./modules/incentives').router);
app.use(require('./modules/pl').router);
app.use(require('./modules/inventory-categorization').router);
app.use(require('./modules/catalogue-images').router);
app.use(require('./modules/image-review').router);
app.use(require('./modules/module-registry').router);

app.get('*', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate');
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// ════════════════════════════════════════════════════════════════
//  START SERVER
// ════════════════════════════════════════════════════════════════
// Start serving immediately so a large retained-image archive cannot keep the
// Railway health check waiting. Recovery remains resumable and runs in the
// background without changing accounting JSON.
app.listen(PORT, async () => {
  // Railway runs the API and all provider pollers in one Node process.  The
  // historical defaults started several large Shopify/Velocity scans within
  // minutes of each other, so reconciliation requests had to compete with
  // hundreds of remote calls and large JSON writes.  Production uses a
  // deliberately quieter cadence; every interval remains overridable.
  const production = String(process.env.RAILWAY_ENVIRONMENT_NAME || '').toLowerCase() === 'production';
  const providerPollersEnabled = !production || /^(?:1|true|yes)$/i.test(String(process.env.ENABLE_BACKGROUND_PROVIDER_SYNCS || ''));
  const interval = (name, fallbackMinutes) => {
    const configured = Number(process.env[name]);
    return Math.max(60 * 1000, (Number.isFinite(configured) && configured > 0 ? configured : fallbackMinutes) * 60 * 1000);
  };
  const startupDelay = (name, fallbackMinutes) => {
    const configured = Number(process.env[name]);
    return Math.max(1000, (Number.isFinite(configured) && configured >= 0 ? configured : fallbackMinutes) * 60 * 1000);
  };
  if(RUN_STORAGE_MAINTENANCE)setImmediate(()=>recoverExpenseProofStorage().catch(error=>console.error('[storage] proof recovery failed safely:',error)));
  const hasVelocity = VELOCITY_API_KEY || (VELOCITY_USERNAME && VELOCITY_PASSWORD);
  console.log(`🚀 SANKI Business OS v4.0 — port ${PORT}`);
  console.log(`   Shopify:   ${SHOPIFY_STORE ? '✅ ' + SHOPIFY_STORE : '❌ not configured'}`);
  console.log(`   Velocity:  ${hasVelocity ? '✅ configured' : '⚠️  set VELOCITY_USERNAME + VELOCITY_PASSWORD in Render'}`);
  console.log(`   Bitespeed: ${BITESPEED_API_KEY ? '✅ configured' : '⚠️  key missing'}`);
  console.log(`   Velocity Webhook URL: ${SELF_URL}/api/webhooks/velocity`);

  // Phase 0 — seed the first admin from DASH_USER/DASH_PASS if no users exist
  // yet (no-lockout migration: the shared login you already use keeps working,
  // now via the login page). Safe to call every boot; it's a no-op once seeded.
  try { require('./modules/auth-users').seedAdminIfEmpty(); }
  catch (e) { console.error('[auth] seed error:', e.message); }

  // Run India-date rental scheduling before slow external syncs.
  try { require('./modules/expenses').startRentalAutomation(); }
  catch (e) { console.error('[rentals] scheduler startup failed:', e.message); }

  // Sales spine — keep the local Shopify-order ledger fresh. Backfills on
  // first run, then incremental every few minutes. Read-only; never writes
  // back to Shopify.
  try {
    // Settlement polling is bounded and must run independently of heavy provider scans.
    require('./modules/orders').startGoKwikSync();
    if(providerPollersEnabled){require('./modules/orders').startAutoSync();}
    else {
      console.log('[sync] background provider polling disabled; running one bounded Shopify recovery after startup');
      // Production keeps recurring provider scans disabled so reconciliation
      // stays responsive. Still run one bounded, read-only Shopify recovery per
      // deploy: this self-heals an order missed by an earlier webhook/importer
      // (for example POS Cash order #2951) without adding permanent polling.
      setTimeout(() => require('./modules/orders').runSync()
        .then(result => console.log(`[orders] startup recovery: +${Number(result && result.imported || 0)}, total ${Number(result && result.total || 0)}`))
        .catch(error => console.error('[orders] startup recovery failed:', error.message)), 30 * 1000);
    }
  }
  catch (e) { console.error('[orders] auto-sync start error:', e.message); }

  // Load caches from disk
  loadCache();
  loadVelCache();
  require('./modules/content-production').router.startSheetSync();

  // Stagger initial provider work in production. Webhooks keep current orders
  // flowing while the server becomes available immediately for accounting.
  if (providerPollersEnabled && SHOPIFY_STORE && SHOPIFY_TOKEN) {
    setTimeout(() => {
      console.log('[sync] Starting deferred Shopify sync...');
      backgroundSync(SYNC_DAYS).catch(e=>console.error('[sync] Initial Shopify sync failed: '+e.message));
    }, startupDelay('SHOPIFY_STARTUP_SYNC_MINUTES', production ? 10 : 0));
  }
  if (providerPollersEnabled && hasVelocity) {
    setTimeout(() => {
      console.log('[velocity] Starting deferred Velocity sync...');
      syncVelocityShipments();
    }, startupDelay('VELOCITY_STARTUP_SYNC_MINUTES', production ? 15 : 0.1));
  }

  // Shopify catalogue/order mirrors do not need to monopolise the accounting
  // process. Webhooks still provide immediate order updates.
  if(providerPollersEnabled)setInterval(() => backgroundSync(SYNC_DAYS), interval('SHOPIFY_BACKGROUND_SYNC_MINUTES', production ? 30 : 15));

  // Provider history is eventually consistent. Hourly polling is sufficient
  // in production and keeps bank reconciliation responsive.
  if(providerPollersEnabled)setInterval(() => syncVelocityShipments(), interval('VELOCITY_BACKGROUND_SYNC_MINUTES', production ? 60 : 30));

  // Discover shipments by Shopify external ID, including orders with no Shopify AWB.
  const autoSyncLogistics=()=>require('./modules/orders').syncLogistics().then(r=>console.log('[velocity-orders] Matched '+r.matchedOrders+' orders from '+r.total+' shipments')).catch(e=>console.error('[velocity-orders] '+e.message));
  if(providerPollersEnabled){
    setInterval(autoSyncLogistics, interval('VELOCITY_LOGISTICS_SYNC_MINUTES', production ? 60 : 10));
    setTimeout(autoSyncLogistics, startupDelay('VELOCITY_LOGISTICS_STARTUP_MINUTES', production ? 20 : 0.33));
  }

  // Provider remittance evidence refresh; bank reconciliation remains separate.
  async function autoSyncRemittance() {
    if (!VELOCITY_API_KEY) return;
    try { const result=await require('./modules/orders').syncFinance(); console.log('[velocity-finance] Checked '+result.checked+' AWBs; '+result.reportedSettled+' provider-reported payouts'); }
    catch(e) { console.log('[velocity-finance] Sync unavailable: '+e.message); }
  }
  if(providerPollersEnabled){
    setInterval(autoSyncRemittance, interval('VELOCITY_FINANCE_SYNC_MINUTES', production ? 360 : 60));
    setTimeout(autoSyncRemittance, startupDelay('VELOCITY_FINANCE_STARTUP_MINUTES', production ? 30 : 0.5));
  }

  const syncVelocityPayouts=()=>{if(!process.env.VELOCITY_MCP_ACCESS_TOKEN||!process.env.VELOCITY_MCP_UID)return;require('./modules/orders').syncVelocityPayouts().then(r=>console.log('[velocity-payouts] Synced '+r.batches+' batches; '+r.allocationIssues+' allocation issues')).catch(e=>console.error('[velocity-payouts] '+e.message));};
  if(providerPollersEnabled){
    setInterval(syncVelocityPayouts, interval('VELOCITY_PAYOUT_SYNC_MINUTES', 60));
    setTimeout(syncVelocityPayouts, startupDelay('VELOCITY_PAYOUT_STARTUP_MINUTES', production ? 1 : 0.67));
  }

  // Self-ping every 14 min to keep Render free tier alive
  setInterval(async () => {
    try { const fetch = require('node-fetch'); await fetch(`${SELF_URL}/api/health`); }
    catch(e) { /* silent */ }
  }, 14 * 60 * 1000);

  // ── Showroom replenishment: webhook + reconcile scan + email notifications ──
  if (SHOPIFY_STORE && SHOPIFY_TOKEN) {
    // 1) Ensure the orders/paid webhook is registered (real-time sale → queue)
    setTimeout(ensureOrdersPaidWebhook, 8 * 1000);
    // 2) Reconcile catch-up scan: 60s after boot, then hourly
    if(providerPollersEnabled){
      setTimeout(reconcileFrontDeficits, 60 * 1000);
      setInterval(reconcileFrontDeficits, 60 * 60 * 1000);
    }
    // 3) Notification tick every 5 min (handles 09:30 IST digest + 2-hourly nudge)
    setInterval(notificationTick, 5 * 60 * 1000);
    console.log(`[showroom] notifications → ${NOTIFY_EMAIL_TO} ${RESEND_API_KEY ? '(Resend live)' : '(log-only, set RESEND_API_KEY)'}`);
  }
});
