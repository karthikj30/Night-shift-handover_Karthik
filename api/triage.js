const { readBody, sendJson } = require('./_agent');

const VALID_STATUS = new Set(['open', 'ack', 'resolved']);

module.exports = async function handler(req, res) {
  if (req.method === 'GET') {
    return sendJson(res, 200, { items: {}, storage: 'ephemeral_serverless' });
  }
  if (req.method !== 'POST') {
    return sendJson(res, 405, { error: 'Method not allowed' });
  }
  try {
    const raw = await readBody(req);
    let body = {};
    if (raw.length) {
      try {
        body = JSON.parse(raw.toString('utf8'));
      } catch {
        return sendJson(res, 400, { error: 'Invalid JSON body' });
      }
    }
    const key = String(body.key || '').trim();
    if (!key) {
      return sendJson(res, 400, { error: 'Missing key' });
    }
    const status = VALID_STATUS.has(body.status) ? body.status : 'ack';
    const note = String(body.note || '');
    const item = {
      key,
      status,
      note,
      updated_at: new Date().toISOString(),
    };
    return sendJson(res, 200, { ok: true, key, item });
  } catch (err) {
    return sendJson(res, 500, { error: err?.message || 'Triage update failed' });
  }
};
