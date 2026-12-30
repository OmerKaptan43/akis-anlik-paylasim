import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';
const root=path.dirname(fileURLToPath(import.meta.url)), data=path.join(root,'.uploads');
fs.mkdirSync(data,{recursive:true});
const clients=new Set(), messages=new Map(), uploads=new Map(), TTL=30000, LIMIT=20*1024**3;
const broadcast=(event,obj)=>{for(const c of clients)c.write('event: '+event+'\ndata: '+JSON.stringify(obj)+'\n\n')};
function publish(m){m.id=crypto.randomUUID();m.expires=Date.now()+TTL;messages.set(m.id,m);broadcast('message',m);return m}
setInterval(()=>{for(const [id,m] of messages)if(m.expires<=Date.now()){messages.delete(id);if(m.fileId)fs.rm(path.join(data,m.fileId),{force:true},()=>{});broadcast('expire',{id})}},500);
async function body(req){let s='';for await(const c of req){s+=c;if(s.length>65536)throw Error('Mesaj çok uzun')}return JSON.parse(s)}
function reply(res,code,obj){res.writeHead(code,{'Content-Type':'application/json; charset=utf-8'});res.end(JSON.stringify(obj))}
const server=http.createServer(async(req,res)=>{try{
const u=new URL(req.url,'http://localhost');
if(req.method==='GET'&&u.pathname==='/events'){res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache','Connection':'keep-alive'});res.write('event: init\ndata: '+JSON.stringify([...messages.values()].filter(m=>m.expires>Date.now()))+'\n\n');clients.add(res);req.on('close',()=>clients.delete(res));return}
if(req.method==='POST'&&u.pathname==='/message'){const b=await body(req);let name=String(b.name||'Misafir').slice(0,32), text=String(b.text||'').trim().slice(0,4000);if(!text)return reply(res,400,{error:'Mesaj boş'});return reply(res,200,publish({name,text,type:'text'}))}
if(req.method==='POST'&&u.pathname==='/upload'){
const size=Number(req.headers['content-length']);if(!Number.isSafeInteger(size)||size<0||size>LIMIT)return reply(res,413,{error:'Dosya sınırı 20 GB'});
const id=crypto.randomUUID(), f=path.join(data,id);
const name=(u.searchParams.get('name')||'Misafir').slice(0,32), filename=(u.searchParams.get('filename')||'dosya').slice(0,240);
try{await pipeline(req,fs.createWriteStream(f,{flags:'wx'}));}catch(e){fs.rm(f,{force:true},()=>{});throw e}
return reply(res,200,publish({name,filename,size,fileId:id,type:'file'}))}
if(req.method==='GET'&&u.pathname.startsWith('/file/')){const id=u.pathname.slice(6), m=[...messages.values()].find(m=>m.fileId===id&&m.expires>Date.now());if(!m)return reply(res,404,{error:'Süresi doldu'});res.writeHead(200,{'Content-Type':'application/octet-stream','Content-Length':m.size,'Content-Disposition':"attachment; filename*=UTF-8''"+encodeURIComponent(m.filename)});fs.createReadStream(path.join(data,id)).pipe(res);return}
if(req.method==='GET'&&u.pathname==='/'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});fs.createReadStream(path.join(root,'index.html')).pipe(res);return}
reply(res,404,{error:'Bulunamadı'});
}catch(e){if(!res.headersSent&&!res.destroyed)reply(res,400,{error:e.message})}});
server.requestTimeout=0;server.listen(process.env.PORT||3000,'0.0.0.0',()=>console.log('http://localhost:'+(process.env.PORT||3000)));
