const {
  DEFAULT_MODEL,
  DEFAULT_WHISPER_MODEL,
  sendJson,
  toolSchemas,
} = require('../_agent');

module.exports = async function handler(req, res) {
  if (req.method !== 'GET') {
    return sendJson(res, 405, { error: 'Method not allowed' });
  }
  const configured = Boolean((process.env.GROQ_API_KEY || '').trim());
  return sendJson(res, 200, {
    configured,
    model: DEFAULT_MODEL,
    whisper_model: DEFAULT_WHISPER_MODEL,
    tools: toolSchemas(true).map((t) => t.function.name),
    runtime: 'vercel-serverless',
  });
};
