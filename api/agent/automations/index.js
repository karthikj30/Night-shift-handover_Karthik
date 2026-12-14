const { AUTOMATIONS, sendJson } = require('../../_agent');

module.exports = async function handler(req, res) {
  if (req.method !== 'GET') {
    return sendJson(res, 405, { error: 'Method not allowed' });
  }
  const playbooks = Object.entries(AUTOMATIONS).map(([id, pb]) => ({
    id,
    name: pb.name || id,
    description: pb.description || pb.question || '',
  }));
  return sendJson(res, 200, { playbooks, recent_runs: [] });
};
