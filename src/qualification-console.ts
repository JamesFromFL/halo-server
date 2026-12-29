import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { randomBytes } from 'node:crypto';
import { qualificationPhases, type QualificationPhase } from './qualification-control.ts';

export type QualificationCommand = 'motion' | 'live' | 'combined' | 'disarm' | 'stop';
const commands = new Set<QualificationCommand>(['motion', 'live', 'combined', 'disarm', 'stop']);
const escape = (value: string) => value.replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]!);

/** Local operator controls only. A GET, refresh, or status read can never arm media. */
export async function startQualificationConsole(options: {
  cameraName: string; pairingPin: string;
  allowedPhases?: readonly QualificationPhase[];
  status(): object;
  command(command: QualificationCommand): Promise<void>;
}): Promise<{ url: string; close(): Promise<void> }> {
  const path = `/qualification/${randomBytes(32).toString('hex')}/`;
  const enabledPhases = new Set(options.allowedPhases ?? qualificationPhases);
  const labels: Record<QualificationPhase, string> = {
    live: 'Arm Live View', motion: 'Arm motion recording', combined: 'Arm combined test',
  };
  const buttons = qualificationPhases.filter(phase => enabledPhases.has(phase))
    .map(phase => `<button name="command" value="${phase}">${labels[phase]}</button>`).join('');
  let origin = '', closing = false, commandDenied = false;
  const sockets = new Set<import('node:net').Socket>();
  const respond = (res: ServerResponse, code: number, body: string, html = false) => {
    res.writeHead(code, { 'Content-Type': html ? 'text/html; charset=utf-8' : 'text/plain; charset=utf-8',
      'Cache-Control': 'no-store', 'Content-Security-Policy': "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
      // Firefox applies this policy to native form Origin as well. Preserve the
      // local origin for the strict POST guard; disclose no cross-origin referrer.
      'Referrer-Policy': 'same-origin', 'X-Content-Type-Options': 'nosniff', 'Cross-Origin-Resource-Policy': 'same-origin' });
    res.end(body);
  };
  const handle = async (req: IncomingMessage, res: ServerResponse) => {
    if (closing || req.headers.host !== new URL(origin).host || req.url !== path) { respond(res, 404, 'Unavailable'); return; }
    if (req.method === 'POST') {
      if (req.headers.origin !== origin || req.headers['content-type'] !== 'application/x-www-form-urlencoded') {
        respond(res, 403, 'Local same-origin form required'); return;
      }
      let body = '';
      for await (const chunk of req) {
        body += String(chunk);
        if (Buffer.byteLength(body) > 64) { respond(res, 413, 'Request too large'); return; }
      }
      const fields = new URLSearchParams(body);
      const command = fields.get('command') as QualificationCommand;
      if ([...fields.keys()].length !== 1 || !commands.has(command)) { respond(res, 400, 'Unknown control'); return; }
      if (command !== 'stop' && (!enabledPhases.size || (command !== 'disarm' && !enabledPhases.has(command)))) {
        respond(res, 403, 'This stage is outside the test scope'); return;
      }
      // Redirect denied commands as well. A browser refresh must never
      // replay an arm request after the reason for denial has changed.
      try { await options.command(command); commandDenied = false; }
      catch { commandDenied = true; }
      // Never include a command in a redirect URL; revisiting a page is inert.
      if (!res.destroyed) { res.writeHead(303, { Location: path, 'Cache-Control': 'no-store' }); res.end(); }
      return;
    }
    if (req.method !== 'GET') { respond(res, 405, 'GET or POST required'); return; }
    let state = 'Status unavailable. Stop the test before continuing.';
    try { state = escape(JSON.stringify(options.status(), null, 2)); }
    catch { /* The stop control must outlive a failed status read. */ }
    respond(res, 200, `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Halo — isolated camera qualification</title>
      <style>body{font:17px system-ui;color:#eee;background:#242424;max-width:760px;margin:3rem auto;padding:1rem}h1{font-size:1.6rem}section{background:#303030;padding:1.2rem;border-radius:12px;margin:1rem 0}button,a{font:inherit}button{color:#fff;background:#375a8e;border:1px solid #617ca5;border-radius:8px;padding:.7rem 1rem;margin:.3rem}button[value=stop]{background:#9b2936}button[value=disarm]{background:#555}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:.85rem}code{font-size:1.3rem}</style>
      <h1>Halo camera qualification</h1><p>Only ${escape(options.cameraName)} is authorized. Production Halo is outside this test.</p>
      ${commandDenied ? '<p role="alert">Command denied. Check the current state below. No retry was made.</p>' : ''}
      <form method="post"><button name="command" value="stop">STOP ENTIRE TEST</button></form>
      <section><h2>Separate Apple Home accessory</h2><p>Add <strong>Halo Qualification Camera</strong>. Keep this pairing code private: <code>${escape(options.pairingPin)}</code>.</p><p>Previews are unavailable by design. Pairing and changing settings do not authorize media.</p></section>
      <section>${enabledPhases.size
        ? '<h2>Explicit test stages</h2><p>Each arm permits at most one source attempt. The approved test limits apply even after a failed attempt.</p>'
        : '<h2>Pairing only</h2><p>Ring is disconnected. Live View, previews and recording cannot start. Apple Home can save settings and select a recording format.</p>'}
      ${enabledPhases.size ? `<form method="post">${buttons}<button name="command" value="disarm">Disarm media</button></form>` : ''}</section>
      <section><h2>Current state</h2><pre>${state}</pre><a href="${path}">Refresh state</a></section><p>Stop immediately for unexpected camera activity. Closing this page leaves an armed stage active. Use Stop or the independent emergency-stop command. All run deadlines still apply.</p></html>`, true);
  };
  const server = createServer((req, res) => { void handle(req, res).catch(() => { if (!res.headersSent) respond(res, 400, 'Request failed'); else res.destroy(); }); });
  server.requestTimeout = 3000; server.headersTimeout = 3000; server.maxConnections = 8;
  server.on('connection', socket => { sockets.add(socket); socket.once('close', () => sockets.delete(socket)); });
  await new Promise<void>((resolve, reject) => { server.once('error', reject); server.listen(0, '127.0.0.1', () => { server.removeListener('error', reject); resolve(); }); });
  const address = server.address(); if (!address || typeof address === 'string') throw new Error('local-console-unavailable');
  origin = `http://127.0.0.1:${address.port}`;
  return { url: `${origin}${path}`, close: async () => {
    if (closing) return; closing = true;
    await new Promise<void>(resolve => { server.close(() => resolve()); for (const socket of sockets) socket.destroy(); });
  } };
}
