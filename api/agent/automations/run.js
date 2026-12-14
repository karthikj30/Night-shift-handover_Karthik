const {
  AUTOMATIONS,
  loadDocs,
  readBody,
  runNocAgent,
  sendJson,
} = require('../../_agent');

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
    const playbookId = String(body.playbook_id || body.id || 'shift_handover_brief');
    const pb = AUTOMATIONS[playbookId];
    if (!pb) {
      return sendJson(res, 404, {
        error: `Unknown playbook_id: ${playbookId}`,
        available: Object.keys(AUTOMATIONS),
      });
    }
    const view = String(body.view || 'base');
    const { baseDoc, changeDoc } = await loadDocs(req);
    const [code, payload] = await runNocAgent({
      question: pb.question || pb.name || playbookId,
      baseDoc,
      changeDoc,
      view,
      history: [],
      allowActions: true,
      playbookId,
    });
    return sendJson(res, code, {
      ...payload,
      playbook_id: playbookId,
      playbook_name: pb.name || playbookId,
      ran_at: new Date().toISOString(),
    });
  } catch (err) {
    return sendJson(res, 500, { error: err?.message || 'Automation run failed' });
  }
};
