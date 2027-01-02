import { connect } from 'cloudflare:sockets';
const UUID='9b031a24-d3c6-4f4a-8ed1-00b732f3b3e6';
export default{async fetch(req,env,ctx){
 if(req.headers.get('Upgrade')!=='websocket')return new Response('qingyou ok');
 const [client,server]=Object.values(new WebSocketPair());
 server.accept();
 let remote=null,writer=null,first=true;
 const queue=[];
 async function handle(data){
  const buf=new Uint8Array(data);
  if(first){
   first=false;
   const id=[...buf.slice(1,17)].map(b=>b.toString(16).padStart(2,'0')).join('');
   const fmt=id.slice(0,8)+'-'+id.slice(8,12)+'-'+id.slice(12,16)+'-'+id.slice(16,20)+'-'+id.slice(20);
   if(fmt!==UUID)throw 0;
   let i=18+buf[17];const cmd=buf[i++];const port=(buf[i]<<8)|buf[i+1];i+=2;const at=buf[i++];
   let host='';
   if(at===1){host=[...buf.slice(i,i+4)].join('.');i+=4}
   else if(at===2){const l=buf[i++];host=new TextDecoder().decode(buf.slice(i,i+l));i+=l}
   else{const p=[];for(let k=0;k<8;k++){p.push(((buf[i]<<8)|buf[i+1]).toString(16));i+=2}host=p.join(':')}
   remote=connect({hostname:host,port});
   writer=remote.writable.getWriter();
   server.send(new Uint8Array([buf[0],0]));
   const rest=buf.slice(i);if(rest.length)await writer.write(rest);
   ctx.waitUntil(remote.readable.pipeTo(new WritableStream({write(c){server.send(c)},close(){try{server.close()}catch(e){}}})));
  }else if(writer)await writer.write(buf);
 }
 server.addEventListener('message',e=>{ctx.waitUntil(handle(e.data).catch(()=>{try{server.close()}catch(x){}}))});
 server.addEventListener('close',()=>{try{remote&&remote.close()}catch(e){}});
 return new Response(null,{status:101,webSocket:client});
}}
