import { connect } from 'cloudflare:sockets';
const UUID = '9b031a24-d3c6-4f4a-8ed1-00b732f3b3e6';
export default {
  async fetch(request) {
    const upgrade = request.headers.get('Upgrade');
    if (!upgrade || upgrade.toLowerCase() !== 'websocket') {
      return new Response('qingyou ok', { status: 200 });
    }
    const pair = new WebSocketPair();
    const client = pair[0], server = pair[1];
    server.accept();
    let remote = null, remoteWriter = null;
    const early = request.headers.get('sec-websocket-protocol') || '';
    async function handleFirst(chunk) {
      const buf = new Uint8Array(chunk);
      if (buf.length < 24) throw new Error('short');
      const uuid = [...buf.slice(1,17)].map(b=>b.toString(16).padStart(2,'0')).join('');
      const fmt = uuid.slice(0,8)+'-'+uuid.slice(8,12)+'-'+uuid.slice(12,16)+'-'+uuid.slice(16,20)+'-'+uuid.slice(20);
      if (fmt !== UUID) throw new Error('uuid');
      const opt = buf[17];
      let i = 18 + opt;
      const cmd = buf[i]; i++;
      const port = (buf[i] << 8) | buf[i+1]; i += 2;
      const atype = buf[i]; i++;
      let host = '';
      if (atype === 1) { host = [...buf.slice(i,i+4)].join('.'); i += 4; }
      else if (atype === 2) { const len = buf[i]; i++; host = new TextDecoder().decode(buf.slice(i,i+len)); i += len; }
      else if (atype === 3) { const parts=[]; for(let k=0;k<8;k++){parts.push(((buf[i]<<8)|buf[i+1]).toString(16)); i+=2;} host = parts.join(':'); }
      else throw new Error('atype');
      if (cmd === 2) throw new Error('udp');
      remote = connect({ hostname: host, port });
      remoteWriter = remote.writable.getWriter();
      server.send(new Uint8Array([buf[0], 0]));
      const rest = buf.slice(i);
      if (rest.length) await remoteWriter.write(rest);
      remote.readable.pipeTo(new WritableStream({
        write(c) { try { server.send(c); } catch(e) {} },
        close() { try { server.close(); } catch(e) {} }
      })).catch(()=>{});
    }
    let first = true;
    let processing = Promise.resolve();
    server.addEventListener('message', (event) => {
      const data = event.data;
      processing = processing.then(async () => {
        try {
          if (first) { first = false; await handleFirst(data); }
          else if (remoteWriter) await remoteWriter.write(data);
        } catch(e) { try { server.close(); } catch(_){} }
      });
    });
    server.addEventListener('close', () => { try { remote && remote.close(); } catch(e){} });
    if (early) {
      try {
        const bin = atob(early.replace(/-/g,'+').replace(/_/g,'/'));
        const bytes = Uint8Array.from(bin, c => c.charCodeAt(0));
        processing = processing.then(async () => { if (first) { first=false; await handleFirst(bytes.buffer); } }).catch(()=>{});
      } catch(e) {}
    }
    return new Response(null, { status: 101, webSocket: client });
  }
};
