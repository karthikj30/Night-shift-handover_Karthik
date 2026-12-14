/* Web Worker: owns the sites routed to it (same job as pipeline/worker.py). */
importScripts('core.js');
let part = null;
self.onmessage = (e) => {
  const m = e.data;
  if (m.type === 'init') { part = new NSCore.Partition(m.cfg, m.cols, m.cellIndex); return; }
  if (m.type === 'batch') {
    part.ingest(m.lines, m.closeIv);
    const d = part.drain();
    self.postMessage({ type: 'ack', delta: d, closedUpto: part.closedUpto, buffered: part.buffered, stats: part.stats, integrity: part.exportIntegrity() }, [d.buffer]);
    return;
  }
  if (m.type === 'late') {
    part.ingestLate(m.lines);
    const d = part.drain();
    self.postMessage({ type: 'ack', delta: d, closedUpto: part.closedUpto, buffered: part.buffered, stats: part.stats, integrity: part.exportIntegrity() }, [d.buffer]);
    return;
  }
  if (m.type === 'end') {
    part.finish();
    const d = part.drain();
    self.postMessage({ type: 'done', delta: d, closedUpto: part.closedUpto, buffered: 0, stats: part.stats, integrity: part.exportIntegrity() }, [d.buffer]);
  }
};
