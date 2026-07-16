/**
 * Dispatch detection alerts to configured channels (email live; WhatsApp/Telegram later).
 */

const path = require('path');
const alertNotifyStore = require('./alert-notify-store');

let transporterPromise = null;
let transporterKey = null;
const recentSendAt = new Map();
const SEND_COOLDOWN_MS = 60_000;

function resetTransporterCache() {
  transporterPromise = null;
  transporterKey = null;
}

/**
 * Prefer user-entered Sender + App Password from Alert Configuration.
 * Fall back to SMTP_* env / Atomic Center only if UI credentials are incomplete.
 */
function loadSmtpConfig() {
  const email = alertNotifyStore.getInternalConfig().channels.email;
  if (email.senderEmail && email.appPassword) {
    const isGmail = /@(gmail|googlemail)\.com$/i.test(email.senderEmail);
    return {
      host: isGmail ? 'smtp.gmail.com' : (process.env.SMTP_HOST || 'smtp.gmail.com'),
      port: Number(process.env.SMTP_PORT || 587),
      user: email.senderEmail,
      pass: email.appPassword,
      from: email.senderEmail,
      name: 'Atomo Forge',
      tls: false,
      source: 'user',
    };
  }

  if (process.env.SMTP_HOST && process.env.SMTP_USER && process.env.SMTP_PASS) {
    return {
      host: process.env.SMTP_HOST,
      port: Number(process.env.SMTP_PORT || 587),
      user: process.env.SMTP_USER,
      pass: process.env.SMTP_PASS,
      from: process.env.SMTP_FROM || process.env.SMTP_USER,
      name: process.env.SMTP_NAME || 'Atomo Forge',
      tls: process.env.SMTP_TLS === 'true',
      source: 'env',
    };
  }

  return null;
}

function getSmtpStatus() {
  const email = alertNotifyStore.getInternalConfig().channels.email;
  const smtp = loadSmtpConfig();
  const ready = Boolean(smtp?.host && smtp?.user && smtp?.pass);
  return {
    configured: ready,
    host: smtp?.host || (email.senderEmail ? 'smtp.gmail.com' : null),
    from: email.senderEmail || smtp?.from || null,
    hasSender: Boolean(email.senderEmail),
    hasAppPassword: Boolean(email.appPassword),
    hasRecipients: email.recipients.length > 0,
    source: smtp?.source || null,
  };
}

function resolveNodemailer() {
  try {
    return require('nodemailer');
  } catch (err) {
    try {
      return require(path.join(
        __dirname,
        '..',
        'atomic',
        'MeshCentral-master',
        'node_modules',
        'nodemailer',
      ));
    } catch {
      const e = new Error(
        'Email package (nodemailer) is not installed. Run: npm install nodemailer',
      );
      e.code = 'NODEMAILER_MISSING';
      e.cause = err;
      throw e;
    }
  }
}

async function getTransporter() {
  const smtp = loadSmtpConfig();
  if (!smtp?.host || !smtp?.user || !smtp?.pass) return null;

  const key = `${smtp.host}:${smtp.port}:${smtp.user}:${smtp.pass}`;
  if (transporterPromise && transporterKey === key) return transporterPromise;

  transporterKey = key;
  transporterPromise = (async () => {
    const nodemailer = resolveNodemailer();
    const secure = smtp.tls || Number(smtp.port) === 465;
    const options = smtp.user.toLowerCase().endsWith('@gmail.com')
      || smtp.user.toLowerCase().endsWith('@googlemail.com')
      ? { service: 'gmail', auth: { user: smtp.user, pass: smtp.pass } }
      : {
        host: smtp.host,
        port: Number(smtp.port) || 587,
        secure,
        auth: { user: smtp.user, pass: smtp.pass },
      };
    return nodemailer.createTransport(options);
  })().catch((err) => {
    console.warn('[alert-notify] transporter failed:', err.message);
    transporterPromise = null;
    transporterKey = null;
    throw err;
  });
  return transporterPromise;
}

function shouldNotifyEmail(alertType) {
  const cfg = alertNotifyStore.getInternalConfig();
  const email = cfg.channels.email;
  if (!email.enabled || !email.available) return false;
  if (!email.recipients.length) return false;
  if (!email.senderEmail || !email.appPassword) return false;
  if (!email.events?.[alertType]) return false;
  return true;
}

function cooldownKey(alert, channel) {
  return `${channel}:${alert.type || 'alert'}:${alert.cameraId || ''}:${alert.personId || alert.personName || 'any'}`;
}

function canSendNow(key) {
  const last = recentSendAt.get(key) || 0;
  if (Date.now() - last < SEND_COOLDOWN_MS) return false;
  recentSendAt.set(key, Date.now());
  if (recentSendAt.size > 400) {
    const first = recentSendAt.keys().next().value;
    recentSendAt.delete(first);
  }
  return true;
}

function buildEmailContent(alert, { hasPhoto = false } = {}) {
  const title = alert.title || 'Atomo Forge Alert';
  const when = alert.createdAt
    ? new Date(alert.createdAt).toLocaleString()
    : new Date().toLocaleString();
  const person = alert.personName || null;
  const confPct = alert.confidence != null
    ? `${Math.round(Number(alert.confidence) * (Number(alert.confidence) <= 1 ? 100 : 1))}%`
    : null;
  const lines = [
    title,
    '',
    alert.message || 'A detection alert was raised.',
    '',
    person ? `Person: ${person}` : null,
    `Type: ${alert.type || 'alert'}`,
    `Severity: ${alert.severity || 'warning'}`,
    `Camera: ${alert.cameraName || 'Unknown'}`,
    `Location: ${alert.location || '—'}`,
    confPct ? `Confidence: ${confPct}` : null,
    `Time: ${when}`,
    hasPhoto ? 'Photo: attached (detection snapshot)' : null,
    '',
    '— Atomo Forge Alert Configuration',
  ].filter(Boolean);

  const text = lines.join('\n');
  const photoBlock = hasPhoto
    ? `
      <div style="margin:0 0 16px">
        <img src="cid:face-snapshot@atomo" alt="${escapeHtml(person || alert.title || 'Detection snapshot')}"
          style="display:block;max-width:480px;width:100%;border-radius:10px;border:1px solid #e5e5e5" />
        <p style="margin:8px 0 0;font-size:12px;color:#8e8e8e">Detection photo${person ? ` — ${escapeHtml(person)}` : ''}</p>
      </div>`
    : '';
  const html = `
    <div style="font-family:Segoe UI,Arial,sans-serif;max-width:560px;color:#1a1a1a">
      <h2 style="margin:0 0 12px;font-size:18px">${escapeHtml(title)}</h2>
      <p style="margin:0 0 16px;color:#5c5c5c">${escapeHtml(alert.message || 'A detection alert was raised.')}</p>
      ${photoBlock}
      <table style="border-collapse:collapse;width:100%;font-size:14px">
        ${person ? `<tr><td style="padding:6px 0;color:#8e8e8e">Person</td><td style="padding:6px 0;font-weight:600">${escapeHtml(person)}</td></tr>` : ''}
        <tr><td style="padding:6px 0;color:#8e8e8e">Type</td><td style="padding:6px 0">${escapeHtml(alert.type || 'alert')}</td></tr>
        <tr><td style="padding:6px 0;color:#8e8e8e">Severity</td><td style="padding:6px 0">${escapeHtml(alert.severity || 'warning')}</td></tr>
        <tr><td style="padding:6px 0;color:#8e8e8e">Camera</td><td style="padding:6px 0">${escapeHtml(alert.cameraName || 'Unknown')}</td></tr>
        <tr><td style="padding:6px 0;color:#8e8e8e">Location</td><td style="padding:6px 0">${escapeHtml(alert.location || '—')}</td></tr>
        ${confPct ? `<tr><td style="padding:6px 0;color:#8e8e8e">Confidence</td><td style="padding:6px 0">${escapeHtml(confPct)}</td></tr>` : ''}
        <tr><td style="padding:6px 0;color:#8e8e8e">Time</td><td style="padding:6px 0">${escapeHtml(when)}</td></tr>
      </table>
      <p style="margin:20px 0 0;font-size:12px;color:#8e8e8e">Sent by Atomo Forge · Alert Configuration</p>
    </div>
  `;
  const subjectPerson = person ? `${person} — ${title}` : title;
  return { subject: `[Atomo Forge] ${subjectPerson}`, text, html };
}

function escapeHtml(value) {
  return String(value || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function normalizeAlertJpeg(jpeg) {
  if (!jpeg || typeof jpeg !== 'string' || jpeg.length < 64) return null;
  const raw = jpeg.replace(/^data:image\/\w+;base64,/, '');
  return raw.length >= 64 ? raw : null;
}

function safeAttachmentName(alert) {
  const base = String(alert.personName || alert.type || 'alert')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-|-$/g, '')
    .slice(0, 40) || 'alert';
  return `${base}-detected.jpg`;
}

function resolveAlertJpeg(alert) {
  const direct = normalizeAlertJpeg(alert?.snapshotJpeg);
  if (direct) return direct;
  const eventId = alert?.snapshotEventId;
  if (!eventId) return null;
  try {
    const detectionStore = require('./detection-store');
    const snap = detectionStore.getEventSnapshot(eventId);
    return normalizeAlertJpeg(snap?.jpeg) || null;
  } catch {
    return null;
  }
}

async function sendEmailAlert(alert) {
  if (!shouldNotifyEmail(alert?.type)) {
    return { ok: false, skipped: true, reason: 'email_disabled_or_unconfigured' };
  }
  const key = cooldownKey(alert, 'email');
  if (!canSendNow(key)) {
    return { ok: false, skipped: true, reason: 'cooldown' };
  }

  const smtp = loadSmtpConfig();
  const transport = await getTransporter();
  if (!smtp || !transport) {
    return { ok: false, error: 'Add Sender email and App password in Alert Configuration' };
  }

  const cfg = alertNotifyStore.getInternalConfig();
  const jpeg = resolveAlertJpeg(alert);
  const { subject, text, html } = buildEmailContent(alert, { hasPhoto: Boolean(jpeg) });
  const fromAddr = smtp.from || smtp.user;
  const mail = {
    from: `"Atomo Forge" <${fromAddr}>`,
    to: cfg.channels.email.recipients.join(', '),
    subject,
    text,
    html,
  };

  if (jpeg) {
    const filename = safeAttachmentName(alert);
    const buf = Buffer.from(jpeg, 'base64');
    mail.attachments = [
      {
        filename,
        content: buf,
        contentType: 'image/jpeg',
        cid: 'face-snapshot@atomo',
      },
      {
        filename,
        content: buf,
        contentType: 'image/jpeg',
      },
    ];
  }

  await transport.sendMail(mail);

  return {
    ok: true,
    channel: 'email',
    recipients: cfg.channels.email.recipients.length,
    hasPhoto: Boolean(jpeg),
  };
}

async function dispatchAlert(alert) {
  if (!alert) return { ok: false, error: 'No alert' };
  const results = { email: null, whatsapp: null, telegram: null };

  try {
    results.email = await sendEmailAlert(alert);
  } catch (err) {
    console.warn('[alert-notify] email failed:', err.message);
    results.email = { ok: false, error: err.message };
  }

  results.whatsapp = { ok: false, skipped: true, reason: 'unavailable' };
  results.telegram = { ok: false, skipped: true, reason: 'unavailable' };

  return { ok: Boolean(results.email?.ok), results };
}

async function sendTestEmail(toEmail) {
  const email = String(toEmail || '').trim().toLowerCase();
  if (!email || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
    return { ok: false, error: 'Enter a valid receiver email address' };
  }
  const smtp = loadSmtpConfig();
  if (!smtp?.host || !smtp?.user || !smtp?.pass) {
    return { ok: false, error: 'Add Sender email and App password first, then Save' };
  }

  let transport;
  try {
    transport = await getTransporter();
  } catch (err) {
    if (err.code === 'NODEMAILER_MISSING') {
      return { ok: false, error: err.message };
    }
    return { ok: false, error: err.message || 'Could not create email transporter' };
  }
  if (!transport) {
    return { ok: false, error: 'Add Sender email and App password first, then Save' };
  }

  const fromAddr = smtp.from || smtp.user;
  try {
    await transport.sendMail({
      from: `"Atomo Forge" <${fromAddr}>`,
      to: email,
      subject: '[Atomo Forge] Test alert email',
      text: 'This is a test alert from Atomo Forge Alert Configuration. Email delivery is working.',
      html: '<p>This is a <strong>test alert</strong> from Atomo Forge Alert Configuration.</p><p>Email delivery is working.</p>',
    });
  } catch (err) {
    const msg = String(err?.response || err?.message || 'SMTP send failed');
    if (/Invalid login|Username and Password not accepted|BadCredentials|EAUTH/i.test(msg)) {
      return {
        ok: false,
        error: 'Gmail rejected the App password. Create a new 16-character App Password for this sender Gmail, paste it, then Save and retry.',
      };
    }
    return { ok: false, error: msg };
  }

  return { ok: true, to: email };
}

module.exports = {
  getSmtpStatus,
  dispatchAlert,
  sendTestEmail,
  sendEmailAlert,
  resetTransporterCache,
};
