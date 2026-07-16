/**
 * Fire & Smoke tab — fetch-only bridge to vision board /api/detect/* APIs.
 */

const cameraStore = require('./camera-store');
const detectionStore = require('./detection-store');
const { getLiveViewPayload } = require('./camera-analytics');
const { createVisionClient } = require('./vision-api');
const { broadcastFireUpdate } = require('./event-broadcast');

const FIRE_SLUG = 'fire-smoke';
const FIRE_MODEL = 'mdl_fire';
const fireClient = createVisionClient(
  process.env.VISION_API_URL || process.env.BACKEND_API_URL,
  { label: 'fire-smoke' },
);

function detectionClass(d) {
  if (d?.kind === 'smoke' || d?.kind === 'fire') return d.kind;
  const raw = d?.class ?? d?.label ?? d?.type ?? d?.class_name ?? d?.name ?? d?.category ?? '';
  if (typeof raw === 'number') {
    if (raw === 1) return 'smoke';
    if (raw === 0) return 'fire';
    return '';
  }
  return String(raw).toLowerCase().trim();
}

function isFireClass(cls) {
  return Boolean(cls) && (cls.includes('fire') || cls.includes('flame'));
}

function isSmokeClass(cls) {
  return Boolean(cls) && cls.includes('smoke');
}

function buildCapabilities(state) {
  const f = state?.features || {};
  const caps = [];
  if (f.fireDetection !== false) caps.push('fire_detection');
  if (f.smokeDetection !== false) caps.push('smoke_detection');
  return caps.length ? caps : ['fire_detection', 'smoke_detection'];
}

function clamp01(n) {
  if (!Number.isFinite(n)) return 0;
  return Math.max(0, Math.min(1, n));
}

function normalizeBox(box, frameW, frameH) {
  if (!Array.isArray(box) || box.length < 4) return null;
  const nums = box.map(Number);
  if (!nums.every((v) => Number.isFinite(v))) return null;
  let [x1, y1, x2, y2] = nums;
  if (x2 < x1) [x1, x2] = [x2, x1];
  if (y2 < y1) [y1, y2] = [y2, y1];
  if (x2 <= x1 || y2 <= y1) return null;
  if (nums.every((v) => v >= -0.05 && v <= 1.05)) {
    return [clamp01(x1), clamp01(y1), clamp01(x2), clamp01(y2)];
  }
  const W = Number(frameW) || 1920;
  const H = Number(frameH) || 1080;
  return [clamp01(x1 / W), clamp01(y1 / H), clamp01(x2 / W), clamp01(y2 / H)];
}

async function resolveFrameSize(jpegB64, cached) {
  if (cached?.w >= 8 && cached?.h >= 8) return cached;
  if (!jpegB64 || typeof jpegB64 !== 'string' || jpegB64.length < 64) return cached || null;
  try {
    const sharp = require('sharp');
    const meta = await sharp(
      Buffer.from(String(jpegB64).replace(/^data:image\/\w+;base64,/, ''), 'base64'),
      { failOn: 'none' },
    ).metadata();
    if (meta.width >= 8 && meta.height >= 8) return { w: meta.width, h: meta.height };
  } catch {
    /* ignore */
  }
  return cached || null;
}

function extractJpeg(result) {
  const raw = result?.jpeg || result?.snapshot_jpeg || result?.frame_jpeg || null;
  if (typeof raw !== 'string' || raw.length < 64) return null;
  return raw.replace(/^data:image\/\w+;base64,/, '');
}

function normalizeBoardDetections(result, state, frameSize) {
  const conf = Math.max(Number(state.confidence) || 0.50, 0.50);
  const f = state.features || {};
  const list = Array.isArray(result?.detections) ? result.detections : [];
  const out = [];

  for (const d of list) {
    const cls = detectionClass(d);
    const score = Number(d?.score ?? d?.confidence ?? 0);
    if (!Number.isFinite(score) || score < conf) continue;
    const isSmoke = isSmokeClass(cls);
    const isFire = isFireClass(cls);
    if (!isFire && !isSmoke) continue;
    if (isFire && f.fireDetection === false) continue;
    if (isSmoke && f.smokeDetection === false) continue;

    const box = normalizeBox(d.box || d.bbox, frameSize?.w, frameSize?.h);
    if (!box) continue;

    out.push({
      ...d,
      class: isSmoke ? 'smoke' : 'fire',
      label: isSmoke ? 'smoke' : 'fire',
      score,
      confidence: score,
      box,
      frame_w: frameSize?.w || null,
      frame_h: frameSize?.h || null,
    });
  }

  if (result && result.fire_detected === false) {
    return out.filter((d) => d.class !== 'fire');
  }
  if (result && result.smoke_detected === false) {
    return out.filter((d) => d.class !== 'smoke');
  }
  return out;
}

function filterDetections(detections, state) {
  return normalizeBoardDetections({ detections }, state, null);
}

const streamClients = new Map();
const streamLoops = new Map();
const frameCounters = new Map();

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

function stopFireStreamLoop(cameraId) {
  streamLoops.get(cameraId)?.stop();
  streamLoops.delete(cameraId);
  frameCounters.delete(cameraId);
}

function startFireStreamLoop(cameraId, backendId) {
  stopFireStreamLoop(cameraId);
  const loop = { stopped: false, lastEventAt: 0, lastGoodJpeg: null, frameSize: null };
  frameCounters.set(cameraId, 0);
  async function tick() {
    if (loop.stopped) return;
    const state = detectionStore.getModelState(FIRE_SLUG);
    if (!state.inferenceRunning || state.activeCameraId !== cameraId) { loop.stopped = true; return; }
    try {
      const result = await fireClient.apiJson(`/api/detect/result/${encodeURIComponent(backendId)}/${FIRE_MODEL}`);
      const freshJpeg = extractJpeg(result);
      if (freshJpeg) {
        loop.lastGoodJpeg = freshJpeg;
        loop.frameSize = await resolveFrameSize(freshJpeg, loop.frameSize);
      }
      const snapshotJpeg = freshJpeg || loop.lastGoodJpeg || null;
      const detections = normalizeBoardDetections(result, state, loop.frameSize);
      const frameId = (frameCounters.get(cameraId) || 0) + 1;
      frameCounters.set(cameraId, frameId);
      broadcastFrame(cameraId, {
        frame_id: frameId,
        detections,
        fps: result?.fps ?? result?.inference_fps ?? null,
        inference_ms: result?.inference_ms ?? null,
        capture_ts: Date.now(),
        server_ts: Date.now(),
      });

      // Emit events as soon as board result + jpeg are ready (no artificial lag).
      const now = Date.now();
      if (detections.length && snapshotJpeg && now - loop.lastEventAt >= 80) {
        loop.lastEventAt = now;
        const camera = cameraStore.getCamera(cameraId);
        if (camera) {
          const { newEvents } = await detectionStore.recordFireDetection(
            camera,
            detections,
            {},
            snapshotJpeg,
          );
          if (newEvents.length) {
            console.log(`[fire-live] ${newEvents.length} new event(s) on ${camera.name || cameraId}`);
            broadcastFireUpdate(detectionStore.getPayload(FIRE_SLUG), newEvents);
          }
        }
      }
    } catch (err) {
      if (err.status !== 404) console.warn('[fire-live] stream loop:', err.message);
    }
    if (!loop.stopped) setImmediate(tick);
  }
  loop.stop = () => { loop.stopped = true; };
  streamLoops.set(cameraId, loop);
  tick();
}

function sanitizeCam(camera) {
  const { password, ...safe } = camera;
  return safe;
}

function backendCameraId(camera, state) {
  return camera?.backendId || state?.backendCameraId || null;
}

function getActiveZonePolygon(state, cameraId) {
  const zones = Array.isArray(state?.zones) ? state.zones : [];
  const match = zones.find(
    (z) =>
      z.enabled !== false
      && Array.isArray(z.points)
      && z.points.length >= 3
      && (!z.cameraId || z.cameraId === cameraId),
  );
  return match?.points || null;
}

async function pushZoneToBoard(backendId, cameraId, state) {
  if (!backendId || !(await fireClient.isReachable())) return;
  const zone = getActiveZonePolygon(state, cameraId);
  if (!zone) return;
  try {
    await fireClient.apiJson('/api/detect/zone', {
      method: 'POST',
      body: {
        camera_id: backendId,
        model_id: FIRE_MODEL,
        zone,
      },
    });
  } catch (err) {
    console.warn('[fire-live] zone:', err.message);
  }
}

function buildMetrics(detections, state, workerMeta = {}) {
  let fireCount = 0;
  let smokeCount = 0;
  for (const d of detections) {
    const cls = detectionClass(d);
    if (isSmokeClass(cls)) smokeCount += 1;
    else fireCount += 1;
  }
  const count = detections.length;
  const peak = Math.max(count, state._peakToday || 0);
  return {
    current: count,
    fireCount,
    smokeCount,
    peakToday: peak,
    alertActive: count > 0,
    fps: workerMeta.fps ?? null,
    inferenceMs: workerMeta.inference_ms ?? workerMeta.inferenceMs ?? null,
  };
}

async function selectCamera(cameraId) {
  const camera = cameraStore.getCamera(cameraId);
  if (!camera) return { ok: false, error: 'Camera not found' };

  const state = detectionStore.getModelState(FIRE_SLUG);
  if (state.inferenceRunning && state.activeCameraId && state.activeCameraId !== cameraId) {
    await stopLive(state.activeCameraId);
  }

  const backendId = backendCameraId(camera, state);
  const reachable = await fireClient.isReachable();
  const live = getLiveViewPayload(camera);

  detectionStore.saveModelState(FIRE_SLUG, {
    activeCameraId: cameraId,
    inferenceRunning: false,
    streamMode: backendId && reachable ? 'backend' : 'preview',
    backendCameraId: backendId,
  });

  return {
    ok: true,
    camera: sanitizeCam(camera),
    preview: live.preview,
    backendReachable: reachable,
    hasStreamUrl: Boolean(live.preview?.whepUrl || live.preview?.hlsUrl || camera.rtspUrl),
    backendCameraId: backendId,
    hlsUrl: camera.hlsUrl || live.preview?.hlsUrl || null,
    whepUrl: camera.whepUrl || live.preview?.whepUrl || null,
    payload: detectionStore.getPayload(FIRE_SLUG),
  };
}

async function resyncStream(cameraId) {
  return { ok: false, error: 'Re-sync cameras on the vision board directly' };
}

async function prewarmWorker(cameraId) {
  const camera = cameraStore.getCamera(cameraId);
  if (!camera) return { ok: false, error: 'Camera not found' };
  const backendId = backendCameraId(camera, detectionStore.getModelState(FIRE_SLUG));
  if (!backendId) return { ok: false, error: 'No board camera ID' };
  return { ok: true, prewarmed: false, backendId };
}

async function startLive(cameraId) {
  const camera = cameraStore.getCamera(cameraId);
  if (!camera) return { ok: false, error: 'Camera not found' };

  if (!(await fireClient.isReachable())) {
    return {
      ok: false,
      error: 'Vision board offline — start backend on the board',
      backendError: 'Vision board offline',
      backendConnected: false,
      payload: detectionStore.getPayload(FIRE_SLUG),
    };
  }

  const backendId = backendCameraId(camera, detectionStore.getModelState(FIRE_SLUG));
  if (!backendId) {
    return {
      ok: false,
      error: 'Camera has no board ID (backendId)',
      backendError: 'Missing backend camera ID',
      backendConnected: false,
      payload: detectionStore.getPayload(FIRE_SLUG),
    };
  }

  const state = detectionStore.getModelState(FIRE_SLUG);
  const conf = Math.max(Number(state.confidence) || 0.50, 0.50);
  const fps = Math.min(state.fpsRate || 10, 15);
  const zone = getActiveZonePolygon(state, cameraId);
  const capabilities = buildCapabilities(state);

  try {
    await fireClient.apiJson('/api/detect/start', {
      method: 'POST',
      body: {
        camera_id: backendId,
        model_id: FIRE_MODEL,
        confidence: conf,
        fps,
        capabilities,
        ...(zone ? { zone } : {}),
      },
    });
  } catch (err) {
    return {
      ok: false,
      error: err.message || 'Could not start fire worker',
      backendError: err.message,
      backendConnected: false,
      payload: detectionStore.getPayload(FIRE_SLUG),
    };
  }

  if (zone) await pushZoneToBoard(backendId, cameraId, state);

  const presenceMap = { ...(state._firePresence || {}) };
  presenceMap[String(cameraId)] = { fire: false, smoke: false };

  detectionStore.saveModelState(FIRE_SLUG, {
    activeCameraId: cameraId,
    inferenceRunning: true,
    streamMode: 'backend',
    workerSource: 'backend',
    backendCameraId: backendId,
    _peakToday: state._peakToday || 0,
    // Reset so the first board detection creates an event immediately.
    _eventCooldowns: {},
    _firePresence: presenceMap,
  });

  startFireStreamLoop(cameraId, backendId);

  return {
    ok: true,
    backendConnected: true,
    streamMode: 'backend',
    workerSource: 'backend',
    backendError: null,
    backendCameraId: backendId,
    wsUrl: `/ws/fire-live?cameraId=${encodeURIComponent(cameraId)}`,
    payload: detectionStore.getPayload(FIRE_SLUG),
  };
}

async function stopLive(cameraId) {
  const camera = cameraStore.getCamera(cameraId);
  const state = detectionStore.getModelState(FIRE_SLUG);
  const backendId = backendCameraId(camera, state);

  if (backendId && (await fireClient.isReachable())) {
    try {
      await fireClient.apiJson('/api/detect/stop', {
        method: 'POST',
        body: { camera_id: backendId, model_id: FIRE_MODEL },
      });
    } catch (err) {
      console.warn('[fire-live] stop:', err.message);
    }
  }

  stopFireStreamLoop(cameraId);
  detectionStore.saveModelState(FIRE_SLUG, {
    inferenceRunning: false,
    streamMode: 'preview',
    workerSource: null,
    _lastEventKey: null,
  });

  return { ok: true, payload: detectionStore.getPayload(FIRE_SLUG) };
}

async function getLiveFrame(cameraId) {
  const camera = cameraStore.getCamera(cameraId);
  if (!camera) {
    return {
      ok: true,
      error: 'Camera not found',
      inferenceRunning: false,
      backendConnected: false,
      metrics: { current: 0, peakToday: 0, fps: null, inferenceMs: null, presenceActive: false },
      detections: [],
      payload: detectionStore.getPayload(FIRE_SLUG),
    };
  }

  const state = detectionStore.getModelState(FIRE_SLUG);
  const live = getLiveViewPayload(camera);
  const backendId = backendCameraId(camera, state);

  let detections = [];
  let backendConnected = false;
  let result = null;

  if (backendId && state.inferenceRunning && (await fireClient.isReachable())) {
    try {
      result = await fireClient.apiJson(
        `/api/detect/result/${encodeURIComponent(backendId)}/${FIRE_MODEL}`,
      );
      backendConnected = true;
      const jpeg = extractJpeg(result);
      const frameSize = jpeg ? await resolveFrameSize(jpeg, null) : null;
      detections = normalizeBoardDetections(result, state, frameSize);
    } catch (err) {
      if (err.status !== 404) console.warn('[fire-live] poll:', err.message);
    }
  }

  const fps = result?.fps ?? result?.inference_fps ?? null;
  const inferenceMs = result?.inference_ms ?? null;
  const metrics = buildMetrics(detections, state, { fps, inference_ms: inferenceMs });

  if (metrics.current > (state._peakToday || 0)) {
    detectionStore.saveModelState(FIRE_SLUG, {
      _peakToday: metrics.current,
      _liveMetrics: {
        current: metrics.current,
        fireCount: metrics.fireCount,
        smokeCount: metrics.smokeCount,
        fps: metrics.fps,
        inferenceMs: metrics.inferenceMs,
      },
    });
    metrics.peakToday = metrics.current;
  } else {
    metrics.peakToday = state._peakToday || metrics.current;
    detectionStore.saveModelState(FIRE_SLUG, {
      _liveMetrics: {
        current: metrics.current,
        fireCount: metrics.fireCount,
        smokeCount: metrics.smokeCount,
        fps: metrics.fps,
        inferenceMs: metrics.inferenceMs,
      },
    });
  }

  if (state.inferenceRunning && camera) {
    const snapshotJpeg = extractJpeg(result);
    const { newEvents } = await detectionStore.recordFireDetection(
      camera,
      detections,
      {},
      snapshotJpeg,
    );
    const fullPayload = detectionStore.getPayload(FIRE_SLUG);
    if (newEvents.length) {
      console.log(`[fire-live] frame poll: ${newEvents.length} new event(s) on ${camera.name || cameraId}`);
      broadcastFireUpdate(fullPayload, newEvents);
    }
  }

  return {
    ok: true,
    camera: sanitizeCam(camera),
    preview: live.preview,
    streamMode: state.streamMode || 'preview',
    workerSource: state.workerSource || null,
    backendConnected,
    inferenceRunning: state.inferenceRunning,
    backendCameraId: backendId,
    hlsUrl: camera.hlsUrl || live.preview?.hlsUrl || null,
    whepUrl: camera.whepUrl || live.preview?.whepUrl || null,
    detections,
    fireCount: detections.filter((d) => isFireClass(detectionClass(d))).length,
    smokeCount: detections.filter((d) => isSmokeClass(detectionClass(d))).length,
    metrics: {
      ...metrics,
      skippedFrames: result?.skipped_frames ?? null,
      inferenceFps: result?.inference_fps ?? fps,
    },
    features: state.features,
    alerts: state.alerts,
    confidence: state.confidence,
    minObjectSizePx: state.minObjectSizePx,
    updatedAt: new Date().toISOString(),
    payload: detectionStore.getPayload(FIRE_SLUG),
  };
}

async function updateLiveConfig(cameraId, patch) {
  detectionStore.updateSettings(FIRE_SLUG, patch);
  const camera = cameraStore.getCamera(cameraId);
  const state = detectionStore.getModelState(FIRE_SLUG);
  const backendId = backendCameraId(camera, state);

  if (backendId && state.inferenceRunning && (await fireClient.isReachable())) {
    try {
      await fireClient.apiJson('/api/detect/config', {
        method: 'PUT',
        body: {
          camera_id: backendId,
          model_id: FIRE_MODEL,
          confidence: Math.max(Number(state.confidence) || 0.55, 0.55),
          fps: Math.min(state.fpsRate || 15, 15),
        },
      });
    } catch (err) {
      console.warn('[fire-live] config:', err.message);
    }
    if (patch.zones !== undefined) {
      await pushZoneToBoard(backendId, cameraId, state);
    }
  }

  return { ok: true, payload: detectionStore.getPayload(FIRE_SLUG) };
}

function getActiveCameraId() {
  return detectionStore.getModelState(FIRE_SLUG).activeCameraId || null;
}

async function startAllLive() {
  const state = detectionStore.getModelState(FIRE_SLUG);
  const assignedIds = state.assignedCameraIds || [];
  if (!assignedIds.length) {
    return { ok: false, error: 'No cameras assigned to fire detection' };
  }
  if (!(await fireClient.isReachable())) {
    return { ok: false, error: 'Vision board offline' };
  }

  const progress = [];
  for (const cameraId of assignedIds) {
    try {
      const r = await startLive(cameraId);
      progress.push({ cameraId, ok: r.ok, error: r.error || null });
    } catch (err) {
      progress.push({ cameraId, ok: false, error: err.message });
    }
  }

  return {
    ok: true,
    progress,
    payload: detectionStore.getPayload(FIRE_SLUG),
  };
}

module.exports = {
  selectCamera,
  startLive,
  stopLive,
  startAllLive,
  getLiveFrame,
  updateLiveConfig,
  resyncStream,
  prewarmWorker,
  getActiveCameraId,
  addStreamClient,
};
