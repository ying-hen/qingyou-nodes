const http=require('http'),net=require('net'),{WebSocketServer}=require('ws');
const UUID=(process.env.UUID||'9b031a24-d3c6-4f4a-8ed1-00b732f3b3e6').replace(/-/g,'');
const srv=http.createServer((q,r)=>{r.end('qingyou ok')});
const wss=new WebSocketServer({server:srv});
wss.on('connection',ws=>{
 let buf=Buffer.alloc(0),tcp=null,head=false;
 ws.on('message',d=>{
  if(tcp){tcp.write(d);return}
  buf=Buffer.concat([buf,d]);
  if(buf.length<24)return;
  const id=buf.subarray(1,17).toString('hex');
  if(id!==UUID){ws.close();return}
  let o=17;const opt=buf[o++];o+=opt;const cmd=buf[o++];const port=buf.readUInt16BE(o);o+=2;const atyp=buf[o++];
  let host='';
  if(atyp===1){host=[...buf.subarray(o,o+4)].join('.');o+=4}
  else if(atyp===2){const l=buf[o++];host=buf.subarray(o,o+l).toString();o+=l}
  else if(atyp===3){host='::1';o+=16}
  tcp=net.connect(port,host,()=>{ws.send(Buffer.from([0,0]));const rest=buf.subarray(o);if(rest.length)tcp.write(rest)});
  tcp.on('data',c=>ws.readyState===1&&ws.send(c));
  tcp.on('close',()=>ws.close());tcp.on('error',()=>ws.close());
 });
 ws.on('close',()=>tcp&&tcp.destroy());
});
srv.listen(process.env.PORT||8080,()=>console.log('qingyou up'));
