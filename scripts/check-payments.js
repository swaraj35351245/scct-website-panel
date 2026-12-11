// Diagnoses the payment setup from the hosting server itself.
// Usage: npm run check-payments   (or: node scripts/check-payments.js)
const dns = require('dns').promises;
const net = require('net');
const payments = require('../lib/payments');

function tcpProbe(host, port, timeoutMs = 6000) {
  return new Promise(resolve => {
    const started = Date.now();
    const socket = net.connect({ host, port, family: 4 });
    const done = result => { socket.destroy(); resolve(result); };
    socket.setTimeout(timeoutMs, () => done(`TIMEOUT after ${timeoutMs} ms (blocked by firewall?)`));
    socket.once('connect', () => done(`OK in ${Date.now() - started} ms`));
    socket.once('error', err => done(`FAILED: ${err.code || err.message}`));
  });
}

(async () => {
  const url = String(process.env.PAYMENTS_DATABASE_URL || '').trim().replace(/^['"]|['"]$/g, '');
  console.log('PAYMENTS_DATABASE_URL :', url ? 'set' : 'MISSING');
  console.log('RAZORPAY_KEY_ID       :', process.env.RAZORPAY_KEY_ID ? 'set' : 'MISSING');
  console.log('RAZORPAY_KEY_SECRET   :', process.env.RAZORPAY_KEY_SECRET ? 'set' : 'MISSING');
  if (!url) process.exit(1);

  let host;
  try { host = new URL(url).hostname; } catch { console.log('The database URL is not a valid URL.'); process.exit(1); }
  try {
    const addresses = await dns.lookup(host, { all: true });
    console.log('DNS                   :', addresses.map(a => a.address).join(', '));
  } catch (err) {
    console.log('DNS                   : FAILED', err.code, '(host name is wrong or DNS is blocked)');
  }
  console.log('Port 443 (HTTPS)      :', await tcpProbe(host, 443));
  console.log('Port 5432 (Postgres)  :', await tcpProbe(host, 5432));
  console.log('Razorpay API (443)    :', await tcpProbe('api.razorpay.com', 443));

  const ok = await payments.checkConnection();
  console.log(ok ? '\nPayment database is working.' : '\nPayment database is NOT working - see the messages above.');
  process.exit(ok ? 0 : 1);
})();
