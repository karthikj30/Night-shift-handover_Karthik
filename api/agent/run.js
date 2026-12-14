const {
  loadDocs,
  readBody,
  runNocAgent,
  sendJson,
} = require('../_agent');

module.exports = async function handler(req, res) {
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
    const question = String(body.question || '').trim();
    if (!question) {
      return sendJson(res, 400, { error: 'Missing question' });
    }
    const view = String(body.view || 'base');
    const history = Array.isArray(body.history) ? body.history : [];
    const allowActions = body.allow_actions !== false;
    const { baseDoc, changeDoc } = await loadDocs(req);
    const [code, payload] = await runNocAgent({
      question,
      baseDoc,
      changeDoc,
      view,
      history,
      allowActions,
    });
    return sendJson(res, code, payload);
  } catch (err) {
    return sendJson(res, 500, { error: err?.message || 'Agent invocation failed' });
  }
};
