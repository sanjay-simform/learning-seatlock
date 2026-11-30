import { SMTPServer } from 'smtp-server';

/**
 * Local fake SMTP server: accepts and discards mail. Behaviour by recipient prefix (see recipient()):
 *   bounce-*  550 permanent      flaky-*  451 on the first 2 attempts, then accepted
 *   dead-*    451 always         anything else: accepted
 * Provider cap (like SES/SendGrid/Gmail): at most `limit` recipients per sliding `windowMs`; beyond that every RCPT
 * gets `450 4.7.1` until the window frees up. A sender that ignores the cap sees temporary failures, not data loss.
 * Swap for a real catcher (e.g. Mailpit) by pointing SMTP_HOST/SMTP_PORT at it.
 */
export async function startFakeSmtp(port: number, cap: { limit?: number; windowMs?: number } = {}) {
  let { limit = Infinity, windowMs = 60_000 } = cap;
  const recent: number[] = []; // arrival times inside the window, oldest first
  const flakySeen = new Map<string, number>(); // ponytail: unbounded, fine for a lab; use a TTL map for long runs
  const stats = { accepted: 0, rejectedPermanent: 0, rejectedTemporary: 0, throttled: 0 };
  const reject = (code: number, msg: string) => Object.assign(new Error(msg), { responseCode: code });

  const server = new SMTPServer({
    authOptional: true,
    disabledCommands: ['STARTTLS', 'AUTH'],
    logger: false,
    onRcptTo(addr, _session, cb) {
      const a = addr.address;
      const now = Date.now();
      while (recent.length && now - (recent[0] as number) >= windowMs) recent.shift();
      if (recent.length >= limit) {
        stats.throttled++;
        return cb(reject(450, `4.7.1 rate limit exceeded: ${limit} messages per ${Math.round(windowMs / 1000)}s`));
      }
      recent.push(now);
      if (a.startsWith('bounce-')) {
        stats.rejectedPermanent++;
        return cb(reject(550, 'mailbox does not exist'));
      }
      if (a.startsWith('dead-')) {
        stats.rejectedTemporary++;
        return cb(reject(451, 'mailbox temporarily unavailable'));
      }
      if (a.startsWith('flaky-')) {
        const n = (flakySeen.get(a) ?? 0) + 1;
        flakySeen.set(a, n);
        if (n <= 2) {
          stats.rejectedTemporary++;
          return cb(reject(451, 'greylisted, try again later'));
        }
      }
      cb();
    },
    onData(stream, _session, cb) {
      stream.resume(); // discard the body
      stream.on('end', () => {
        stats.accepted++;
        cb();
      });
    },
  });
  server.on('error', (e) => console.error('[smtp] error', e.message));
  await new Promise<void>((res) => server.listen(port, '127.0.0.1', res));
  const addr = server.server.address();
  return {
    port: typeof addr === 'object' && addr ? addr.port : port,
    stats,
    setCap(l: number, w = windowMs) {
      limit = l;
      windowMs = w;
      recent.length = 0; // a new cap starts with an empty window
    },
    close: () => new Promise<void>((res) => server.close(() => res())),
  };
}
