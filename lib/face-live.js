/**
 * Face tab — fetch-only bridge to vision board APIs.
 *
 * Live stream overlay  → GET /api/face/stream/boxes/:cameraId
 * Recognition events   → GET /api/face/stream/result/:cameraId
 */

const cameraStore = require('./camera-store');
const detectionStore = require('./detection-store');
const faceStore = require('./face-store');
const faceClusterStore = require('./face-cluster-store');
const { getLiveViewPayload } = require('./camera-analytics');
const { createVisionClient } = require('./vision-api');
const { broadcastFaceUpdate } = require('./event-broadcast');

const FACE_SLUG = 'face';
const faceClient = createVisionClient(
  process.env.VISION_FACE_API_URL || process.env.VISION_API_URL || process.env.BACKEND_API_URL,
  { label: 'face' },
);
const boardCropCache = new Map();
const streamClients = new Map();
const streamLoops = new Map();
const frameCounters = new Map();
/** Throttle cluster ingest per track so one person doesn't spam new crops. */
const clusterIngestAt = new Map();
const CLUSTER_INGEST_MS = 2000;
/** backendId -> { enabled, at } — tripwire saved on board */
const tripwireCache = new Map();
/** backendId -> last segment the user saved (board may echo a legacy schema) */
const savedLineByBackend = new Map();
/** backendId -> Set of recently recorded cross keys (avoid double fire from poll+loop) */
const recordedCrossKeys = new Map();
/** `${backendId}:${trackId}` -> last signed side of the tripwire (for local cross detection) */
const trackLineSide = new Map();
/** `${backendId}:${trackId}` -> ms until live overlay shows cross pulse (not for events) */
const crossOverlayUntil = new Map();
/** `${backendId}:${trackId}` -> ms when intersection-cross was last emitted */
const intersectionCrossFired = new Map();
/** backendId -> Map(trackKey -> last face-detect event ms) */
const recordedFaceDetectKeys = new Map();

const CROSS_EVENT_COOLDOWN_MS = 15000;
const FACE_DETECT_EVENT_COOLDOWN_MS = 60000;
const CROSS_OVERLAY_PULSE_MS = 800;

function clamp01(n) {
  const v = Number(n);
  if (!Number.isFinite(v)) return null;
  return Math.min(1, Math.max(0, v));
}

/**
 * Normalize board line-config to the canonical 2-point segment used by the worker.
 * Supports:
 *   - { line_x1, line_y1, line_x2, line_y2 }
 *   - legacy { line_y, x_start, x_end, direction }
 */
function normalizeBoardLineConfig(cfg) {
  if (!cfg || typeof cfg !== 'object') return null;
  const enabled = cfg.enabled !== false && cfg.enabled !== 0;

  let x1 = clamp01(cfg.line_x1 ?? cfg.x1);
  let y1 = clamp01(cfg.line_y1 ?? cfg.y1);
  let x2 = clamp01(cfg.line_x2 ?? cfg.x2);
  let y2 = clamp01(cfg.line_y2 ?? cfg.y2);

  // Legacy horizontal tripwire used by some board builds
  if ((x1 == null || y1 == null || x2 == null || y2 == null)
    && (cfg.line_y != null || cfg.y != null)) {
    const y = clamp01(cfg.line_y ?? cfg.y);
    x1 = clamp01(cfg.x_start ?? cfg.xStart ?? 0) ?? 0;
    x2 = clamp01(cfg.x_end ?? cfg.xEnd ?? 1) ?? 1;
    y1 = y;
    y2 = y;
  }

  if (x1 == null || y1 == null || x2 == null || y2 == null) {
    return enabled ? { enabled: true, incomplete: true } : { enabled: false };
  }
  return {
    enabled,
    line_x1: x1,
    line_y1: y1,
    line_x2: x2,
    line_y2: y2,
    direction: cfg.direction || 'in',
  };
}

function toWorkerLineFields(norm) {
  if (!norm?.enabled || norm.incomplete) return {};
  if (norm.line_x1 == null) return {};
  return {
    line_x1: norm.line_x1,
    line_y1: norm.line_y1,
    line_x2: norm.line_x2,
    line_y2: norm.line_y2,
    line_enabled: true,
    // legacy aliases some boards still read on stream/start
    line_y: (Number(norm.line_y1) + Number(norm.line_y2)) / 2,
    x_start: Math.min(Number(norm.line_x1), Number(norm.line_x2)),
    x_end: Math.max(Number(norm.line_x1), Number(norm.line_x2)),
    direction: norm.direction || 'in',
  };
}

/** Body for PUT — send segment + legacy so either board build accepts it. */
function toBoardPutBody(body = {}) {
  const norm = normalizeBoardLineConfig({ ...body, enabled: body.enabled !== false });
  if (!norm || norm.incomplete || norm.line_x1 == null) {
    return body || {};
  }
  return {
    enabled: true,
    line_x1: norm.line_x1,
    line_y1: norm.line_y1,
    line_x2: norm.line_x2,
    line_y2: norm.line_y2,
    line_y: (norm.line_y1 + norm.line_y2) / 2,
    x_start: Math.min(norm.line_x1, norm.line_x2),
    x_end: Math.max(norm.line_x1, norm.line_x2),
    direction: body.direction || norm.direction || 'in',
  };
}

function rememberSavedLine(backendId, norm) {
  if (!backendId || !norm?.enabled || norm.line_x1 == null) return;
  savedLineByBackend.set(backendId, {
    enabled: true,
    line_x1: norm.line_x1,
    line_y1: norm.line_y1,
    line_x2: norm.line_x2,
    line_y2: norm.line_y2,
    direction: norm.direction || 'in',
  });
  tripwireCache.set(backendId, { enabled: true, at: Date.now() });
}

function resolveLineForWorker(backendId, boardCfg) {
  const remembered = savedLineByBackend.get(backendId);
  const fromBoard = normalizeBoardLineConfig(boardCfg);
  // Prefer the exact segment the user drew/saved on this dashboard.
  if (remembered?.enabled && remembered.line_x1 != null) {
    return remembered;
  }
  if (fromBoard?.enabled && fromBoard.line_x1 != null) {
    return fromBoard;
  }
  return null;
}

function invalidateTripwireCache(backendId) {
  if (backendId) {
    tripwireCache.delete(backendId);
  } else {
    tripwireCache.clear();
  }
}

async function isTripwireActive(backendId, hintEnabled = false) {
  if (!backendId) return Boolean(hintEnabled);
  if (savedLineByBackend.get(backendId)?.enabled) {
    tripwireCache.set(backendId, { enabled: true, at: Date.now() });
    return true;
  }
  if (hintEnabled) {
    tripwireCache.set(backendId, { enabled: true, at: Date.now() });
    return true;
  }
  const cached = tripwireCache.get(backendId);
  if (cached && Date.now() - cached.at < 2500) return cached.enabled;
  try {
    const lineCfg = await faceClient.apiJson(
      `/api/face/stream/line-config/${encodeURIComponent(backendId)}`,
    );
    const norm = normalizeBoardLineConfig(lineCfg);
    const enabled = Boolean(norm?.enabled && (norm.line_x1 != null || savedLineByBackend.has(backendId)));
    if (enabled && norm?.line_x1 != null) rememberSavedLine(backendId, norm);
    tripwireCache.set(backendId, { enabled, at: Date.now() });
    return enabled;
  } catch {
    return Boolean(hintEnabled);
  }
}

/** STRICT: when tripwire is on, only faces that actually crossed the line. */
function filterCrossedEventFaces(faces) {
  return (Array.isArray(faces) ? faces : []).filter((f) => f && f.crossed === true);
}

function sideOfSegment(px, py, x1, y1, x2, y2) {
  return (x2 - x1) * (py - y1) - (y2 - y1) * (px - x1);
}

function segmentHitsBox(x1, y1, x2, y2, bx1, by1, bx2, by2) {
  const minX = Math.min(bx1, bx2);
  const maxX = Math.max(bx1, bx2);
  const minY = Math.min(by1, by2);
  const maxY = Math.max(by1, by2);
  const samples = [
    [x1, y1], [x2, y2],
    [(x1 + x2) / 2, (y1 + y2) / 2],
  ];
  for (const [px, py] of samples) {
    if (px >= minX && px <= maxX && py >= minY && py <= maxY) return true;
  }
  // Center of box relative to endpoints (coarse intersection)
  const cx = (minX + maxX) / 2;
  const cy = (minY + maxY) / 2;
  const s1 = sideOfSegment(minX, minY, x1, y1, x2, y2);
  const s2 = sideOfSegment(maxX, maxY, x1, y1, x2, y2);
  const s3 = sideOfSegment(minX, maxY, x1, y1, x2, y2);
  const s4 = sideOfSegment(maxX, minY, x1, y1, x2, y2);
  const sides = [s1, s2, s3, s4];
  const hasPos = sides.some((s) => s > 0);
  const hasNeg = sides.some((s) => s < 0);
  if (hasPos && hasNeg) return true;
  return sideOfSegment(cx, cy, x1, y1, x2, y2) === 0;
}

/**
 * Board builds often enable the line but never set `crossed`. Detect crosses
 * here from the saved segment + face motion so Line-crossed events still fire.
 * `justCrossed` is true only on the frame the line is actually crossed (for events).
 * `crossed` is a short live-overlay pulse — not a sustained flag while someone stands on the line.
 */
function annotateLocalCrossings(backendId, faces) {
  const list = Array.isArray(faces) ? faces : [];
  const line = savedLineByBackend.get(backendId);
  if (!backendId || !line?.enabled || line.line_x1 == null) {
    return list.map((f) => ({ ...f, crossed: f?.crossed === true, justCrossed: f?.crossed === true }));
  }
  const { line_x1: x1, line_y1: y1, line_x2: x2, line_y2: y2 } = line;
  const now = Date.now();
  return list.map((f, idx) => {
    let justCrossed = f?.crossed === true;
    const box = f?.box;
    if (!Array.isArray(box) || box.length < 4) {
      return { ...f, crossed: justCrossed, justCrossed };
    }
    const cx = (Number(box[0]) + Number(box[2])) / 2;
    const cy = (Number(box[1]) + Number(box[3])) / 2;
    if (![cx, cy].every(Number.isFinite)) {
      return { ...f, crossed: justCrossed, justCrossed };
    }
    const tid = f.track_id != null ? String(f.track_id) : `box-${idx}-${cx.toFixed(2)}-${cy.toFixed(2)}`;
    const key = `${backendId}:${tid}`;
    const side = sideOfSegment(cx, cy, x1, y1, x2, y2);
    const prev = trackLineSide.get(key);

    if (!justCrossed && prev != null && prev !== 0 && side !== 0 && (prev > 0) !== (side > 0)) {
      justCrossed = true;
      crossOverlayUntil.set(key, now + CROSS_OVERLAY_PULSE_MS);
    } else if (
      !justCrossed
      && prev != null
      && prev !== 0
      && segmentHitsBox(x1, y1, x2, y2, box[0], box[1], box[2], box[3])
      && (now - (intersectionCrossFired.get(key) || 0)) > CROSS_EVENT_COOLDOWN_MS
    ) {
      justCrossed = true;
      intersectionCrossFired.set(key, now);
      crossOverlayUntil.set(key, now + CROSS_OVERLAY_PULSE_MS);
    }

    if (side !== 0) trackLineSide.set(key, side);
    else if (prev == null) trackLineSide.set(key, 0);

    const showOverlay = justCrossed || (crossOverlayUntil.get(key) || 0) > now;
    return { ...f, track_id: f.track_id ?? tid, justCrossed, crossed: showOverlay };
  });
}

function clearLocalCrossingState(backendId) {
  if (!backendId) {
    trackLineSide.clear();
    crossOverlayUntil.clear();
    intersectionCrossFired.clear();
    recordedFaceDetectKeys.clear();
    return;
  }
  const prefix = `${backendId}:`;
  for (const key of [...trackLineSide.keys()]) {
    if (key.startsWith(prefix)) trackLineSide.delete(key);
  }
  for (const key of [...crossOverlayUntil.keys()]) {
    if (key.startsWith(prefix)) crossOverlayUntil.delete(key);
  }
  for (const key of [...intersectionCrossFired.keys()]) {
    if (key.startsWith(prefix)) intersectionCrossFired.delete(key);
  }
  recordedFaceDetectKeys.delete(backendId);
}

/** Only faces that crossed on this exact frame — one real event per crossing. */
function filterJustCrossedEventFaces(faces) {
  return (Array.isArray(faces) ? faces : []).filter((f) => f && f.justCrossed === true);
}

function takeUnseenCrossedFaces(backendId, faces) {
  if (!backendId) return faces;
  let map = recordedCrossKeys.get(backendId);
  if (!map) {
    map = new Map();
    recordedCrossKeys.set(backendId, map);
  }
  const now = Date.now();
  const out = [];
  for (const f of faces) {
    const tid = f.track_id != null ? String(f.track_id) : '';
    const key = tid
      ? `tid:${tid}`
      : [
        f.crop_filename || '',
        Array.isArray(f.box) ? f.box.map((n) => Number(n).toFixed(2)).join(',') : '',
      ].join('|');
    const last = map.get(key) || 0;
    if (now - last < CROSS_EVENT_COOLDOWN_MS) continue;
    map.set(key, now);
    out.push(f);
  }
  if (map.size > 100) {
    const keep = [...map.entries()].sort((a, b) => b[1] - a[1]).slice(0, 50);
    recordedCrossKeys.set(backendId, new Map(keep));
  }
  return out;
}

/** One face-detection event per person — no repeat while they stay in frame. */
function takeUnseenFaceDetectFaces(backendId, faces) {
  if (!backendId) return faces;
  let map = recordedFaceDetectKeys.get(backendId);
  if (!map) {
    map = new Map();
    recordedFaceDetectKeys.set(backendId, map);
  }
  const now = Date.now();
  const out = [];
  for (const f of faces) {
    const tid = f.track_id != null ? String(f.track_id) : '';
    const key = tid
      ? `tid:${tid}`
      : [
        f.crop_filename || '',
        Array.isArray(f.box) ? f.box.map((n) => Number(n).toFixed(2)).join(',') : '',
      ].join('|');
    const last = map.get(key) || 0;
    if (now - last < FACE_DETECT_EVENT_COOLDOWN_MS) continue;
    map.set(key, now);
    out.push({
      ...f,
      crossed: false,
      line_crossed: false,
      lineCrossed: false,
      justCrossed: false,
    });
  }
  if (map.size > 200) {
    const keep = [...map.entries()].sort((a, b) => b[1] - a[1]).slice(0, 100);
    recordedFaceDetectKeys.set(backendId, new Map(keep));
  }
  return out;
}

function addStreamClient(ws, cameraId) {
  if (!streamClients.has(cameraId)) streamClients.set(cameraId, new Set());
  streamClients.get(cameraId).add(ws);
  ws.on('close', () => streamClients.get(cameraId)?.delete(ws));
  ws.on('error', () => streamClients.get(cameraId)?.delete(ws));
}

function broadcastFrame(cameraId, data) {
  const set = streamClients.get(cameraId);
  if (!set || !set.size) return;
  const msg = JSON.stringify(data);
  for (const ws of set) {
    if (ws.readyState === 1) {
      try { ws.send(msg); } catch { set.delete(ws); }
    }
  }
}

function stopFaceStreamLoop(cameraId) {
  streamLoops.get(cameraId)?.stop();
  streamLoops.delete(cameraId);
  frameCounters.delete(cameraId);
}

function startFaceStreamLoop(cameraId, backendId) {
  stopFaceStreamLoop(cameraId);
  const loop = { stopped: false, lastEventAt: 0 };
  frameCounters.set(cameraId, 0);
  async function tick() {
    if (loop.stopped) return;
    const state = detectionStore.getModelState(FACE_SLUG);
    if (!state.inferenceRunning || state.activeCameraId !== cameraId) { loop.stopped = true; return; }
    try {
      const boxData = await faceClient.apiJson(`/api/face/stream/boxes/${encodeURIComponent(backendId)}`);
      const mapped = mapBoxesToFaces(boxData);
      const lineActive = await isTripwireActive(backendId, Boolean(boxData.line_enabled) || mapped.line_enabled);
      // Detect crosses on the dashboard even when the board never sets `crossed`.
      const trackedFaces = lineActive
        ? annotateLocalCrossings(backendId, mapped.faces)
        : mapped.faces;
      // STRICT: with tripwire on, live WS must not send sitting/walking faces — only crosses.
      const overlayFaces = lineActive
        ? trackedFaces.filter((f) => f.crossed === true)
        : trackedFaces;
      const frameId = (frameCounters.get(cameraId) || 0) + 1;
      frameCounters.set(cameraId, frameId);
      broadcastFrame(cameraId, {
        frame_id: frameId,
        faces: overlayFaces,
        frame_w: mapped.frame_w,
        frame_h: mapped.frame_h,
        capture_ts: mapped.capture_ts,
        server_ts: Date.now(),
        line_enabled: lineActive,
      });

      // Events from recognition layer. When tripwire is on, ONLY crossed faces.
      const now = Date.now();
      if (now - loop.lastEventAt >= 250) {
        loop.lastEventAt = now;
        const camera = cameraStore.getCamera(cameraId);
        if (camera) {
          let recognitionFaces = [];
          let hintLine = lineActive;
          try {
            const result = await faceClient.apiJson(`/api/face/stream/result/${encodeURIComponent(backendId)}`);
            hintLine = Boolean(result.line_enabled) || hintLine;
            recognitionFaces = await enrichRecognitionFaces(
              mapResultFaces(result, mapped.frame_w, mapped.frame_h),
            );
          } catch (err) {
            if (err.status !== 404) console.warn('[face-live] stream result:', err.message);
          }
          const gateOn = await isTripwireActive(backendId, hintLine);
          let eventFaces;
          if (gateOn) {
            const annotatedRecog = annotateLocalCrossings(backendId, recognitionFaces);
            const merged = await enrichEventFaces(
              mergeBoxesWithRecognition(trackedFaces, annotatedRecog),
            );
            const crossFaces = takeUnseenCrossedFaces(
              backendId,
              filterJustCrossedEventFaces(merged),
            );
            const faceDetectFaces = takeUnseenFaceDetectFaces(backendId, merged);
            eventFaces = [...crossFaces, ...faceDetectFaces];
            ingestUnknownFacesIntoClusters(camera, recognitionFaces);
            if (crossFaces.length) {
              console.log('[FaceTripwire] recording CROSS event(s)', crossFaces.length);
            }
          } else {
            const merged = await enrichEventFaces(
              mergeBoxesWithRecognition(mapped.faces, recognitionFaces),
            );
            eventFaces = takeUnseenFaceDetectFaces(backendId, merged);
            ingestUnknownFacesIntoClusters(camera, recognitionFaces);
          }
          if (!eventFaces.length) {
            /* no events this tick */
          } else {
            const { newEvents: evts } = await detectionStore.recordFaceDetection(camera, eventFaces, state);
            if (evts?.length) {
              broadcastFaceUpdate(detectionStore.getPayload(FACE_SLUG), evts, {
                faceDatabase: {
                  statistics: faceStore.getStatistics(),
                  recentAlerts: faceStore.listAlerts({ status: 'active' }).slice(0, 5),
                },
              });
            }
          }
        }
      }
    } catch (err) {
      if (err.status !== 404) console.warn('[face-live] stream loop:', err.message);
    }
    if (!loop.stopped) setImmediate(tick);
  }
  loop.stop = () => { loop.stopped = true; };
  streamLoops.set(cameraId, loop);
  tick();
}

function sanitizeCam(camera) {
  if (!camera) return null;
  const { validation, ...rest } = camera;
  return rest;
}

function usingLocalFaceBackend() {
  return Boolean(process.env.VISION_FACE_API_URL);
}

function backendCameraId(camera, state) {
  if (usingLocalFaceBackend()) {
    return camera?.faceBackendId || state?.backendCameraId || null;
  }
  return camera?.backendId || state?.backendCameraId || null;
}

function buildCapabilities(state) {
  const caps = ['face_detection'];
  if (state.features?.genderClassification) caps.push('gender_classification');
  if (state.features?.faceRecognition !== false) caps.push('face_recognition');
  return caps;
}

async function resolveBackendId(cameraId) {
  const camera = cameraStore.getCamera(cameraId);
  const state = detectionStore.getModelState(FACE_SLUG);
  if (!camera) return { camera: null, backendId: null };
  const ensured = await ensureFaceBackendCamera(camera);
  return {
    camera: ensured,
    backendId: backendCameraId(ensured, state),
  };
}

async function getLineConfig(cameraId) {
  const { camera, backendId } = await resolveBackendId(cameraId);
  if (!backendId) return { ok: false, error: 'Camera has no board ID', enabled: false };
  if (!(await faceClient.isReachable())) {
    const remembered = savedLineByBackend.get(backendId);
    if (remembered) {
      return { ok: true, ...remembered, dashboardCameraId: cameraId, backendCameraId: backendId, offline: true };
    }
    return { ok: false, error: 'Vision board offline', enabled: false, camera_id: backendId };
  }
  try {
    console.log('[FaceTripwire] dashboard GET line-config', { dashboardCameraId: cameraId, backendId });
    const data = await faceClient.apiJson(
      `/api/face/stream/line-config/${encodeURIComponent(backendId)}`,
    );
    console.log('[FaceTripwire] board GET line-config OK', data);
    const resolved = resolveLineForWorker(backendId, data);
    if (resolved?.enabled && resolved.line_x1 != null) {
      rememberSavedLine(backendId, resolved);
      return {
        ok: true,
        camera_id: data.camera_id || backendId,
        enabled: true,
        line_x1: resolved.line_x1,
        line_y1: resolved.line_y1,
        line_x2: resolved.line_x2,
        line_y2: resolved.line_y2,
        direction: resolved.direction,
        dashboardCameraId: cameraId,
        backendCameraId: backendId,
        boardRaw: data,
      };
    }
    return {
      ok: true,
      camera_id: data.camera_id || backendId,
      enabled: false,
      line_x1: null,
      line_y1: null,
      line_x2: null,
      line_y2: null,
      dashboardCameraId: cameraId,
      backendCameraId: backendId,
      boardRaw: data,
    };
  } catch (err) {
    console.warn('[FaceTripwire] board GET line-config failed', err.message);
    const remembered = savedLineByBackend.get(backendId);
    if (remembered) {
      return { ok: true, ...remembered, dashboardCameraId: cameraId, backendCameraId: backendId };
    }
    return { ok: false, error: err.message, enabled: false, camera_id: backendId };
  }
}

async function setLineConfig(cameraId, body) {
  const { camera, backendId } = await resolveBackendId(cameraId);
  if (!backendId) return { ok: false, error: 'Camera has no board ID' };
  if (!(await faceClient.isReachable())) {
    return { ok: false, error: 'Vision board offline' };
  }
  try {
    const putBody = toBoardPutBody(body || {});
    const localNorm = normalizeBoardLineConfig(putBody);
    console.log('[FaceTripwire] dashboard PUT line-config', { dashboardCameraId: cameraId, backendId, putBody });
    const data = await faceClient.apiJson(
      `/api/face/stream/line-config/${encodeURIComponent(backendId)}`,
      { method: 'PUT', body: putBody },
    );
    console.log('[FaceTripwire] board PUT line-config OK', data);
    // Always remember the segment the UI drew — board may echo legacy {line_y,...} only.
    if (localNorm?.line_x1 != null) rememberSavedLine(backendId, localNorm);
    else {
      const fromBoard = normalizeBoardLineConfig(data);
      if (fromBoard?.line_x1 != null) rememberSavedLine(backendId, fromBoard);
    }
    recordedCrossKeys.delete(backendId);
    const saved = savedLineByBackend.get(backendId) || localNorm;
    return {
      ok: true,
      camera_id: backendId,
      enabled: true,
      line_x1: saved?.line_x1,
      line_y1: saved?.line_y1,
      line_x2: saved?.line_x2,
      line_y2: saved?.line_y2,
      restarted: Boolean(data.restarted),
      dashboardCameraId: cameraId,
      backendCameraId: backendId,
      boardRaw: data,
    };
  } catch (err) {
    console.warn('[FaceTripwire] board PUT line-config failed', err.message);
    return { ok: false, error: err.message };
  }
}

async function clearLineConfig(cameraId) {
  const { camera, backendId } = await resolveBackendId(cameraId);
  if (!backendId) return { ok: false, error: 'Camera has no board ID' };
  if (!(await faceClient.isReachable())) {
    return { ok: false, error: 'Vision board offline' };
  }
  try {
    console.log('[FaceTripwire] dashboard DELETE line-config', { dashboardCameraId: cameraId, backendId });
    const data = await faceClient.apiJson(
      `/api/face/stream/line-config/${encodeURIComponent(backendId)}`,
      { method: 'DELETE' },
    );
    console.log('[FaceTripwire] board DELETE line-config OK', data);
    savedLineByBackend.delete(backendId);
    invalidateTripwireCache(backendId);
    recordedCrossKeys.delete(backendId);
    clearLocalCrossingState(backendId);
    return { ok: true, ...data, dashboardCameraId: cameraId, backendCameraId: backendId };
  } catch (err) {
    console.warn('[FaceTripwire] board DELETE line-config failed', err.message);
    return { ok: false, error: err.message };
  }
}

async function ensureFaceBackendCamera(camera) {
  if (!usingLocalFaceBackend()) return camera;
  if (camera?.faceBackendId && camera?.faceWhepUrl) return camera;

  const name = camera?.name || 'camera';
  const rtsp = camera?.rtspUrl || '';
  if (!rtsp) return camera;

  try {
    const created = await faceClient.apiJson('/api/cameras', {
      method: 'POST',
      body: {
        name,
        type: 'rtsp',
        url: rtsp,
      },
    });

    const id = created?.id || null;
    if (!id) return camera;

    const host = new URL(faceClient.BASE).hostname || 'localhost';
    const patch = {
      faceBackendId: id,
      faceWhepUrl: created?.whep_url || `http://${host}:8889/${id}/whep`,
      faceHlsUrl: `http://${host}:8888/${id}/index.m3u8`,
      faceLocalRtsp: created?.local_rtsp || `rtsp://${host}:${process.env.MEDIAMTX_RTSP_PORT || 8554}/${id}`,
    };
    return cameraStore.updateCamera(camera.id, patch) || camera;
  } catch (err) {
    console.warn('[face-live] local camera register failed:', err.message);
    return camera;
  }
}

/** Convert board /stream/boxes payload → normalized xyxy boxes for overlay. */
function mapBoxesToFaces(data) {
  const fw = data.frame_width || 1920;
  const fh = data.frame_height || 1080;
  const lineOn = Boolean(data.line_enabled);
  // Keep every detection — tripwire gating happens after local cross annotate.
  const faces = (data.boxes || []).map((b, idx) => {
    const n = b.box_normalized;
    let box = null;
    if (n && Number.isFinite(n.x)) {
      box = [n.x, n.y, n.x + n.w, n.y + n.h];
    } else if (b.box) {
      const { x, y, w, h } = b.box;
      box = [x / fw, y / fh, (x + w) / fw, (y + h) / fh];
    }
    const isKnown = Boolean(b.is_known && (b.person_id || b.name));
    return {
      box,
      // Board `score` on boxes is detection confidence for all_detections.
      detection_score: b.detection_score ?? b.score ?? 0.9,
      match_score: b.match_score ?? (isKnown ? b.score : null),
      gender: b.gender || null,
      track_id: b.track_id ?? b.trackId ?? idx,
      is_known: isKnown,
      match: isKnown
        ? { person_id: b.person_id || null, name: b.name || null, score: b.match_score ?? null }
        : null,
      crop_filename: b.crop_filename || null,
      crop_jpeg: b.crop_jpeg || null,
      crossed: b.crossed === true,
      frame_w: fw,
      frame_h: fh,
    };
  }).filter((f) => Boolean(f.box));

  return {
    faces,
    frame_w: fw,
    frame_h: fh,
    line_enabled: lineOn,
    capture_ts: data.updated_at ? new Date(data.updated_at).getTime() : Date.now(),
  };
}

function boxIou(a, b) {
  if (!a || !b || a.length < 4 || b.length < 4) return 0;
  const ax1 = Math.min(a[0], a[2]);
  const ay1 = Math.min(a[1], a[3]);
  const ax2 = Math.max(a[0], a[2]);
  const ay2 = Math.max(a[1], a[3]);
  const bx1 = Math.min(b[0], b[2]);
  const by1 = Math.min(b[1], b[3]);
  const bx2 = Math.max(b[0], b[2]);
  const by2 = Math.max(b[1], b[3]);
  const ix1 = Math.max(ax1, bx1);
  const iy1 = Math.max(ay1, by1);
  const ix2 = Math.min(ax2, bx2);
  const iy2 = Math.min(ay2, by2);
  const iw = Math.max(0, ix2 - ix1);
  const ih = Math.max(0, iy2 - iy1);
  const inter = iw * ih;
  if (inter <= 0) return 0;
  const areaA = Math.max(0, ax2 - ax1) * Math.max(0, ay2 - ay1);
  const areaB = Math.max(0, bx2 - bx1) * Math.max(0, by2 - by1);
  const union = areaA + areaB - inter;
  return union > 0 ? inter / union : 0;
}

/** Attach recognition crops / identity onto every live overlay bbox. */
function mergeBoxesWithRecognition(boxFaces, recognitionFaces) {
  const recog = Array.isArray(recognitionFaces) ? recognitionFaces : [];
  const used = new Set();
  const merged = (Array.isArray(boxFaces) ? boxFaces : []).map((face) => {
    let best = null;
    let bestScore = 0;
    for (let i = 0; i < recog.length; i += 1) {
      if (used.has(i)) continue;
      const r = recog[i];
      const sameTrack = face.track_id != null && r.track_id != null
        && String(face.track_id) === String(r.track_id);
      const iou = boxIou(face.box, r.box);
      // Prefer track match; otherwise require a real spatial overlap.
      const score = sameTrack ? 1.5 : iou;
      if (score >= (sameTrack ? 1.5 : 0.12) && score >= bestScore) {
        bestScore = score;
        best = { face: r, idx: i };
        if (sameTrack) break;
      }
    }
    if (!best) return face;
    used.add(best.idx);
    const r = best.face;
    const isKnown = Boolean(r.is_known && r.match) || Boolean(face.is_known && face.match);
    return {
      ...face,
      ...r,
      box: face.box || r.box,
      track_id: face.track_id ?? r.track_id,
      detection_score: face.detection_score ?? r.detection_score ?? 0.9,
      crop_jpeg: r.crop_jpeg || face.crop_jpeg || null,
      crop_filename: r.crop_filename || face.crop_filename || null,
      is_known: isKnown,
      match: r.match || face.match || null,
      match_score: r.match_score ?? face.match_score ?? null,
      frame_w: face.frame_w || r.frame_w,
      frame_h: face.frame_h || r.frame_h,
    };
  });

  // Recognition faces with crops that didn't match an overlay box still become events.
  for (let i = 0; i < recog.length; i += 1) {
    if (used.has(i)) continue;
    const r = recog[i];
    if (!r?.crop_jpeg && !r?.crop_filename) continue;
    merged.push({
      ...r,
      detection_score: r.detection_score ?? 0.85,
      track_id: r.track_id ?? `recog-${i}`,
    });
  }
  return merged;
}

/** Map /stream/result faces for event layer only (recognition). */
function mapResultFaces(result, frameW = 1920, frameH = 1080) {
  const fw = result.frame_width || result.frame_w || frameW || 1920;
  const fh = result.frame_height || result.frame_h || frameH || 1080;
  return (result.faces || []).map((f) => {
    // Board returns pixel xywh — normalize to xyxy 0–1 so IoU merge with overlay boxes works.
    let box = null;
    if (Array.isArray(f.box) && f.box.length >= 4) {
      const [a, b, c, d] = f.box.map(Number);
      if ([a, b, c, d].every((v) => Number.isFinite(v))) {
        const looksNorm = [a, b, c, d].every((v) => v >= 0 && v <= 1.05) && c > a && d > b;
        if (looksNorm) {
          box = [a, b, c, d];
        } else if (c > a && d > b && (c > fw * 0.5 || d > fh * 0.5) && c <= fw + 2 && d <= fh + 2) {
          // pixel xyxy
          box = [a / fw, b / fh, c / fw, d / fh];
        } else {
          // pixel xywh (face_worker default)
          box = [a / fw, b / fh, (a + c) / fw, (b + d) / fh];
        }
      }
    }
    const isKnown = Boolean(f.is_known && (f.match || f.person_id));
    const matchScore = isKnown ? (f.match_score ?? f.score ?? null) : null;
    const detectionScore = f.detection_score
      ?? (isKnown ? null : (f.score ?? 0.85));
    return {
      ...f,
      box,
      is_known: isKnown,
      match: f.match || (f.person_id ? { person_id: f.person_id, name: f.name } : null),
      match_score: matchScore,
      detection_score: detectionScore,
      track_id: f.track_id ?? f.trackId ?? null,
      crop_filename: f.crop_filename || null,
      crossed: f.crossed === true,
      frame_w: fw,
      frame_h: fh,
    };
  });
}

async function fetchBoardCropJpeg(cropFilename) {
  if (!cropFilename) return null;
  if (boardCropCache.has(cropFilename)) return boardCropCache.get(cropFilename);
  try {
    // Board serves crops as static files at /crops/<filename>
    const res = await faceClient.apiFetch(`/crops/${encodeURIComponent(cropFilename)}`);
    if (!res.ok) {
      console.warn('[face-live] crop HTTP', res.status, cropFilename);
      return null;
    }
    const buf = Buffer.from(await res.arrayBuffer());
    if (!buf.length || buf.length < 64) return null;
    // Reject HTML/error pages accidentally returned as "image"
    const head = buf.slice(0, 3).toString('hex');
    if (head !== 'ffd8ff' && buf.slice(0, 8).toString() !== '\x89PNG\r\n\x1a\n') {
      console.warn('[face-live] crop not an image:', cropFilename);
      return null;
    }
    const jpeg = buf.toString('base64');
    boardCropCache.set(cropFilename, jpeg);
    if (boardCropCache.size > 120) {
      boardCropCache.delete(boardCropCache.keys().next().value);
    }
    return jpeg;
  } catch (err) {
    console.warn('[face-live] crop fetch failed:', err.message);
    return null;
  }
}

/**
 * Feed unknown faces into dashboard clusters (same person → one named bunch).
 */
function ingestUnknownFacesIntoClusters(camera, recognitionFaces) {
  if (!camera || !Array.isArray(recognitionFaces) || !recognitionFaces.length) return;
  const now = Date.now();
  for (const face of recognitionFaces) {
    if (face?.is_known) continue;
    const emb = face.embedding;
    let jpeg = face.crop_jpeg;
    if (jpeg && typeof jpeg === 'string' && jpeg.startsWith('data:image')) {
      jpeg = jpeg.replace(/^data:image\/\w+;base64,/, '');
    }
    if (!Array.isArray(emb) || emb.length < 64) continue;
    if (!jpeg || jpeg.length < 64) continue;

    const tid = face.track_id != null ? String(face.track_id) : `emb-${Math.round(emb[0] * 1000)}`;
    const key = `${camera.id}:${tid}`;
    const last = clusterIngestAt.get(key) || 0;
    if (now - last < CLUSTER_INGEST_MS) continue;
    clusterIngestAt.set(key, now);
    if (clusterIngestAt.size > 400) {
      const first = clusterIngestAt.keys().next().value;
      clusterIngestAt.delete(first);
    }

    try {
      faceClusterStore.ingestUnknownFace({
        embedding: emb,
        cropJpeg: jpeg,
        cameraId: camera.id,
        cameraName: camera.name,
        score: face.detection_score ?? face.score ?? null,
        gender: face.gender || null,
        trackId: tid,
      });
    } catch (err) {
      console.warn('[face-live] cluster ingest:', err.message);
    }
  }
}

async function enrichRecognitionFaces(faces) {
  const out = [];
  for (const face of faces) {
    let crop_jpeg = face.crop_jpeg || null;
    if ((!crop_jpeg || crop_jpeg.length < 64) && face.crop_filename) {
      crop_jpeg = await fetchBoardCropJpeg(face.crop_filename);
    }
    out.push({ ...face, crop_jpeg: crop_jpeg || face.crop_jpeg || null });
  }
  return out;
}

/** Enrich every live face (boxes + recognition) so events always get a photo when board has one. */
async function enrichEventFaces(faces) {
  return enrichRecognitionFaces(faces);
}

async function selectCamera(cameraId) {
  let camera = cameraStore.getCamera(cameraId);
  if (!camera) return { ok: false, error: 'Camera not found' };

  const state = detectionStore.getModelState(FACE_SLUG);
  if (state.inferenceRunning && state.activeCameraId && state.activeCameraId !== cameraId) {
    await stopLive(state.activeCameraId);
  }

  camera = await ensureFaceBackendCamera(camera);
  const backendId = backendCameraId(camera, state);
  const reachable = await faceClient.isReachable();
  const live = getLiveViewPayload(camera);

  detectionStore.saveModelState(FACE_SLUG, {
    activeCameraId: cameraId,
    inferenceRunning: false,
    streamMode: backendId && reachable ? 'backend' : 'preview',
    backendCameraId: backendId,
  });

  const hlsUrl = usingLocalFaceBackend() ? (camera.faceHlsUrl || null) : (camera.hlsUrl || null);
  const whepUrl = usingLocalFaceBackend() ? (camera.faceWhepUrl || null) : (camera.whepUrl || null);

  return {
    ok: true,
    camera: sanitizeCam(camera),
    preview: live.preview,
    backendReachable: reachable,
    hasStreamUrl: Boolean(live.preview?.whepUrl || live.preview?.hlsUrl || camera.rtspUrl),
    backendCameraId: backendId,
    hlsUrl: hlsUrl || live.preview?.hlsUrl || null,
    whepUrl: whepUrl || live.preview?.whepUrl || null,
    payload: detectionStore.getPayload(FACE_SLUG),
    streamSync: { synced: Boolean(backendId), backendId },
  };
}

async function startLive(cameraId) {
  let camera = cameraStore.getCamera(cameraId);
  if (!camera) return { ok: false, error: 'Camera not found' };

  if (!(await faceClient.isReachable())) {
    return {
      ok: false,
      error: 'Vision board offline — start backend on the board',
      backendError: 'Vision board offline',
      backendConnected: false,
      payload: detectionStore.getPayload(FACE_SLUG),
    };
  }

  camera = await ensureFaceBackendCamera(camera);
  const backendId = backendCameraId(camera, detectionStore.getModelState(FACE_SLUG));
  if (!backendId) {
    return {
      ok: false,
      error: 'Camera has no board ID (backendId) — re-register camera on board',
      backendError: 'Missing backend camera ID',
      backendConnected: false,
      payload: detectionStore.getPayload(FACE_SLUG),
    };
  }

  const state = detectionStore.getModelState(FACE_SLUG);
  const caps = buildCapabilities(state);

  let lineFields = {};
  try {
    const lineCfg = await faceClient.apiJson(
      `/api/face/stream/line-config/${encodeURIComponent(backendId)}`,
    );
    console.log('[FaceTripwire] startLive fetching saved line for board camera', backendId, lineCfg);
    const resolved = resolveLineForWorker(backendId, lineCfg);
    console.log('[FaceTripwire] startLive resolved line', resolved);
    if (resolved?.enabled && resolved.line_x1 != null) {
      rememberSavedLine(backendId, resolved);
      lineFields = toWorkerLineFields(resolved);
    } else {
      tripwireCache.set(backendId, { enabled: false, at: Date.now() });
    }
  } catch (err) {
    const remembered = savedLineByBackend.get(backendId);
    if (remembered) {
      console.warn('[FaceTripwire] line-config fetch failed — using remembered segment', err.message);
      lineFields = toWorkerLineFields(remembered);
    } else if (err.status !== 404) {
      console.warn('[face-live] line-config fetch:', err.message);
    }
  }

  try {
    console.log('[FaceTripwire] startLive POST /api/face/stream/start', {
      camera_id: backendId,
      threshold: state.matchThreshold ?? 0.48,
      capabilities: caps,
      lineFields,
    });
    await faceClient.apiJson('/api/face/stream/start', {
      method: 'POST',
      body: {
        camera_id: backendId,
        threshold: state.matchThreshold ?? 0.48,
        capabilities: caps,
        ...lineFields,
      },
    });
  } catch (err) {
    return {
      ok: false,
      error: err.message || 'Could not start face stream on board',
      backendError: err.message,
      backendConnected: false,
      payload: detectionStore.getPayload(FACE_SLUG),
    };
  }

  detectionStore.saveModelState(FACE_SLUG, {
    activeCameraId: cameraId,
    backendCameraId: backendId,
    inferenceRunning: true,
    streamMode: 'backend',
  });

  startFaceStreamLoop(cameraId, backendId);

  const frame = await getLiveFrame(cameraId);
  return {
    ok: true,
    ...frame,
    backendConnected: true,
    backendError: null,
    backendCameraId: backendId,
    wsUrl: `/ws/face-live?cameraId=${encodeURIComponent(cameraId)}`,
    payload: frame.payload || detectionStore.getPayload(FACE_SLUG),
  };
}

async function stopLive(cameraId) {
  const camera = cameraStore.getCamera(cameraId);
  const state = detectionStore.getModelState(FACE_SLUG);
  const backendId = backendCameraId(camera, state);

  if (backendId && (await faceClient.isReachable())) {
    try {
      await faceClient.apiJson('/api/face/stream/stop', {
        method: 'POST',
        body: { camera_id: backendId },
      });
    } catch (err) {
      console.warn('[face-live] stop stream:', err.message);
    }
  }

  stopFaceStreamLoop(cameraId);
  detectionStore.saveModelState(FACE_SLUG, { inferenceRunning: false });
  const payload = detectionStore.getPayload(FACE_SLUG);
  broadcastFaceUpdate(payload, []);
  return { ok: true, payload };
}

async function getLiveFrame(cameraId) {
  const camera = cameraStore.getCamera(cameraId);
  const state = detectionStore.getModelState(FACE_SLUG);
  const live = camera ? getLiveViewPayload(camera) : { preview: null };
  const backendId = backendCameraId(camera, state);
  const fullPayload = detectionStore.getPayload(FACE_SLUG);

  let faces = [];
  let frameW = null;
  let frameH = null;
  let captureTs = null;
  let backendConnected = false;
  const newEvents = [];

  if (backendId && state.inferenceRunning && (await faceClient.isReachable())) {
    try {
      const boxData = await faceClient.apiJson(`/api/face/stream/boxes/${encodeURIComponent(backendId)}`);
      const mapped = mapBoxesToFaces(boxData);
      const hintLine = Boolean(boxData.line_enabled) || mapped.line_enabled;
      const lineActive = await isTripwireActive(backendId, hintLine);
      const trackedFaces = lineActive
        ? annotateLocalCrossings(backendId, mapped.faces)
        : mapped.faces;
      // STRICT tripwire: frame poll must not return sitting faces as overlay boxes.
      faces = lineActive
        ? trackedFaces.filter((f) => f.crossed === true)
        : trackedFaces;
      frameW = mapped.frame_w;
      frameH = mapped.frame_h;
      captureTs = mapped.capture_ts;
      backendConnected = true;

      // Recognition layer for identity. Tripwire (if saved) gates events strictly.
      let recognitionFaces = [];
      try {
        const result = await faceClient.apiJson(`/api/face/stream/result/${encodeURIComponent(backendId)}`);
        recognitionFaces = await enrichRecognitionFaces(
          mapResultFaces(result, frameW, frameH),
        );
      } catch (err) {
        if (err.status !== 404) console.warn('[face-live] result poll:', err.message);
      }

      if (camera) {
        // Stream loop already records events — avoid double-fire from frame poll.
        const loopRunning = streamLoops.has(cameraId)
          && streamLoops.get(cameraId)
          && !streamLoops.get(cameraId).stopped;
        if (!loopRunning) {
          let eventFaces;
          if (lineActive) {
            const annotatedRecog = annotateLocalCrossings(backendId, recognitionFaces);
            const merged = await enrichEventFaces(
              mergeBoxesWithRecognition(trackedFaces, annotatedRecog),
            );
            const crossFaces = takeUnseenCrossedFaces(
              backendId,
              filterJustCrossedEventFaces(merged),
            );
            const faceDetectFaces = takeUnseenFaceDetectFaces(backendId, merged);
            eventFaces = [...crossFaces, ...faceDetectFaces];
            ingestUnknownFacesIntoClusters(camera, recognitionFaces);
          } else {
            const merged = await enrichEventFaces(
              mergeBoxesWithRecognition(trackedFaces, recognitionFaces),
            );
            eventFaces = takeUnseenFaceDetectFaces(backendId, merged);
            ingestUnknownFacesIntoClusters(camera, recognitionFaces);
          }
          if (eventFaces.length) {
            const { newEvents: evts } = await detectionStore.recordFaceDetection(
              camera,
              eventFaces,
              state,
            );
            newEvents.push(...(evts || []));
          }
        }
      }
    } catch (err) {
      if (err.status !== 404) console.warn('[face-live] boxes poll:', err.message);
    }
  }

  if (newEvents.length) {
    broadcastFaceUpdate(detectionStore.getPayload(FACE_SLUG), newEvents, {
      faceDatabase: {
        statistics: faceStore.getStatistics(),
        recentAlerts: faceStore.listAlerts({ status: 'active' }).slice(0, 5),
      },
    });
  }

  return {
    ok: true,
    camera: sanitizeCam(camera),
    preview: live.preview,
    streamMode: state.streamMode || 'preview',
    backendConnected,
    inferenceRunning: state.inferenceRunning,
    backendCameraId: backendId,
    hlsUrl: camera?.hlsUrl || live.preview?.hlsUrl || null,
    whepUrl: camera?.whepUrl || live.preview?.whepUrl || null,
    faces: state.features?.boundingBoxes !== false ? faces : [],
    faceCount: faces.length,
    capture_ts: captureTs,
    frame_w: frameW,
    frame_h: frameH,
    metrics: fullPayload.faceMetrics,
    features: state.features,
    alerts: state.alerts,
    confidence: state.confidence,
    updatedAt: new Date().toISOString(),
    payload: detectionStore.getPayload(FACE_SLUG),
    newEvents,
  };
}

async function updateLiveConfig(cameraId, patch) {
  detectionStore.updateSettings(FACE_SLUG, patch);
  const camera = cameraStore.getCamera(cameraId);
  const state = detectionStore.getModelState(FACE_SLUG);
  const backendId = backendCameraId(camera, state);

  if (backendId && state.inferenceRunning && (await faceClient.isReachable())) {
    try {
      let lineFields = {};
      try {
        const lineCfg = await faceClient.apiJson(
          `/api/face/stream/line-config/${encodeURIComponent(backendId)}`,
        );
        const resolved = resolveLineForWorker(backendId, lineCfg);
        if (resolved?.enabled && resolved.line_x1 != null) {
          lineFields = toWorkerLineFields(resolved);
        }
      } catch {
        const remembered = savedLineByBackend.get(backendId);
        if (remembered) lineFields = toWorkerLineFields(remembered);
      }
      await faceClient.apiJson('/api/face/stream/stop', { method: 'POST', body: { camera_id: backendId } });
      await faceClient.apiJson('/api/face/stream/start', {
        method: 'POST',
        body: {
          camera_id: backendId,
          threshold: state.matchThreshold ?? 0.48,
          capabilities: buildCapabilities(state),
          ...lineFields,
        },
      });
    } catch (err) {
      console.warn('[face-live] config restart:', err.message);
    }
  }

  return { ok: true, payload: detectionStore.getPayload(FACE_SLUG) };
}

async function startAllLive() {
  const state = detectionStore.getModelState(FACE_SLUG);
  const results = [];
  for (const camId of state.assignedCameraIds || []) {
    try {
      await selectCamera(camId);
      const r = await startLive(camId);
      results.push({ cameraId: camId, ok: r.ok, error: r.error || null });
    } catch (err) {
      results.push({ cameraId: camId, ok: false, error: err.message });
    }
  }
  return { ok: true, results };
}

module.exports = {
  selectCamera,
  startLive,
  stopLive,
  getLiveFrame,
  updateLiveConfig,
  startAllLive,
  addStreamClient,
  getLineConfig,
  setLineConfig,
  clearLineConfig,
};
