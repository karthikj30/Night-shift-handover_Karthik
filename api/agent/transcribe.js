const {
  readBody,
  sendJson,
  transcribeAudioBuffer,
} = require('../_agent');

module.exports = async function handler(req, res) {
  if (req.method !== 'POST') {
    return sendJson(res, 405, { error: 'Method not allowed' });
  }
  try {
    const buf = await readBody(req);
    if (!buf || !buf.length) {
      return sendJson(res, 400, { error: 'Empty audio body' });
    }
    const contentType = String(req.headers['content-type'] || 'audio/webm');
    const ext = contentType.includes('mp4')
      ? 'm4a'
      : contentType.includes('ogg')
        ? 'ogg'
        : contentType.includes('wav')
          ? 'wav'
          : 'webm';
    const [code, payload] = await transcribeAudioBuffer(buf, `voice.${ext}`, contentType);
    return sendJson(res, code, payload);
  } catch (err) {
    return sendJson(res, 500, { error: err?.message || 'Transcription failed' });
  }
};
