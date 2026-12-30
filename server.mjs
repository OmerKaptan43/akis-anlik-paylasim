import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';
const root=path.dirname(fileURLToPath(import.meta.url)), data=path.join(root,'.uploads');
fs.mkdirSync(data,{recursive:true});
const clients=new Set(), messages=new Map(), batches=new Map(), TTL=30000, LIMIT=20*1024**3;
const uuid=()=>crypto.randomUUID();
const broadcast=(event,obj)=>{for(const c of clients)c.write('event: '+event+'\ndata: '+JSON.stringify(obj)+'\n\n')};
function publish(m){m.id=uuid();m.expires=Date.now()+TTL;messages.set(m.id,m);broadcast('message',m);return m}
function discard(files){for(const f of files)fs.rm(path.join(data,f.fileId),{force:true},()=>{})}
setInterval(()=>{
 for(const [id,m] of messages)if(m.expires<=Date.now()){messages.delete(id);discard(m.files|| (m.fileId?[m]:[]));broadcast('expire',{id})}
 for(const [id,b] of batches)if(!b.active&&Date.now()-b.touched>3600000){batches.delete(id);discard(b.files)}
},500);
async function body(req){let s='';for await(const c of req){s+=c;if(s.length>65536)throw Error('Mesaj çok uzun')}return JSON.parse(s)}
function reply(res,code,obj){res.writeHead(code,{'Content-Type':'application/json; charset=utf-8'});res.end(JSON.stringify(obj))}
const cleanName=s=>String(s||'dosya').replace(/[\\/\x00-\x1f]/g,'_').replace(/^\.+/,'_').slice(0,240)||'dosya';
async function storeFile(req,filename){
 const size=Number(req.headers['content-length']);
 if(!Number.isSafeInteger(size)||size<0||size>LIMIT)throw Error('Dosya sınırı 20 GB');
 const fileId=uuid(), f=path.join(data,fileId);
 try{await pipeline(req,fs.createWriteStream(f,{flags:'wx'}));return {fileId,filename:cleanName(filename),size}}
 catch(e){fs.rm(f,{force:true},()=>{});throw e}
}
const table=Uint32Array.from({length:256},(_,n)=>{for(let k=0;k<8;k++)n=n&1?0xedb88320^(n>>>1):n>>>1;return n>>>0});
function crcUpdate(crc,chunk){for(const b of chunk)crc=table[(crc^b)&255]^(crc>>>8);return crc>>>0}
function buf(n){return Buffer.alloc(n)}
// Streaming ZIP64, stored entries. File contents are never buffered in memory.
async function* zipFiles(files){
 let offset=0n;const central=[];const used=new Set();
 for(const f of files){
  let name=f.filename, n=1;while(used.has(name)){name= '('+(n++)+') '+f.filename}used.add(name);
  const nb=Buffer.from(name), start=offset, h=buf(30), ex=buf(20);
  h.writeUInt32LE(0x04034b50,0);h.writeUInt16LE(45,4);h.writeUInt16LE(0x808,6);h.writeUInt16LE(33,12);
  h.writeUInt32LE(0xffffffff,18);h.writeUInt32LE(0xffffffff,22);h.writeUInt16LE(nb.length,26);h.writeUInt16LE(20,28);
  ex.writeUInt16LE(1,0);ex.writeUInt16LE(16,2);
  for(const v of [h,nb,ex]){yield v;offset+=BigInt(v.length)}
  let crc=0xffffffff,size=0n;
  for await(const chunk of fs.createReadStream(path.join(data,f.fileId))){crc=crcUpdate(crc,chunk);size+=BigInt(chunk.length);yield chunk;offset+=BigInt(chunk.length)}
  crc=(crc^0xffffffff)>>>0;
  const d=buf(24);d.writeUInt32LE(0x08074b50,0);d.writeUInt32LE(crc,4);d.writeBigUInt64LE(size,8);d.writeBigUInt64LE(size,16);yield d;offset+=24n;
  const c=buf(46),z=buf(28);c.writeUInt32LE(0x02014b50,0);c.writeUInt16LE(45,4);c.writeUInt16LE(45,6);c.writeUInt16LE(0x808,8);c.writeUInt16LE(33,14);c.writeUInt32LE(crc,16);c.writeUInt32LE(0xffffffff,20);c.writeUInt32LE(0xffffffff,24);c.writeUInt16LE(nb.length,28);c.writeUInt16LE(28,30);c.writeUInt32LE(0xffffffff,42);
  z.writeUInt16LE(1,0);z.writeUInt16LE(24,2);z.writeBigUInt64LE(size,4);z.writeBigUInt64LE(size,12);z.writeBigUInt64LE(start,20);
  central.push(c,nb,z);
 }
 const begin=offset;for(const v of central){yield v;offset+=BigInt(v.length)}
 const cs=offset-begin, end=buf(56);end.writeUInt32LE(0x06064b50,0);end.writeBigUInt64LE(44n,4);end.writeUInt16LE(45,12);end.writeUInt16LE(45,14);end.writeBigUInt64LE(BigInt(files.length),24);end.writeBigUInt64LE(BigInt(files.length),32);end.writeBigUInt64LE(cs,40);end.writeBigUInt64LE(begin,48);yield end;
 const loc=buf(20);loc.writeUInt32LE(0x07064b50,0);loc.writeBigUInt64LE(offset,8);loc.writeUInt32LE(1,16);yield loc;
 const e=buf(22);e.writeUInt32LE(0x06054b50,0);e.writeUInt16LE(0xffff,8);e.writeUInt16LE(0xffff,10);e.writeUInt32LE(0xffffffff,12);e.writeUInt32LE(0xffffffff,16);yield e;
}
const server=http.createServer(async(req,res)=>{try{
 const u=new URL(req.url,'http://localhost');
 if(req.method==='GET'&&u.pathname==='/events'){res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache','Connection':'keep-alive'});res.write('event: init\ndata: '+JSON.stringify([...messages.values()].filter(m=>m.expires>Date.now()))+'\n\n');clients.add(res);req.on('close',()=>clients.delete(res));return}
 if(req.method==='POST'&&u.pathname==='/message'){const b=await body(req);let name=String(b.name||'Misafir').slice(0,32), text=String(b.text||'').trim().slice(0,4000);if(!text)return reply(res,400,{error:'Mesaj boş'});return reply(res,200,publish({name,text,type:'text'}))}
 if(req.method==='POST'&&u.pathname==='/bundle'){const b=await body(req),id=uuid();batches.set(id,{name:String(b.name||'Misafir').slice(0,32),files:[],active:false,touched:Date.now()});return reply(res,200,{id})}
 const match=u.pathname.match(/^\/bundle\/([a-f0-9-]+)\/(file|finish|cancel)$/);
 if(req.method==='POST'&&match){
  const [,id,action]=match,b=batches.get(id);if(!b||b.active)return reply(res,404,{error:'Paylaşım bulunamadı'});
  b.touched=Date.now();
  if(action==='cancel'){batches.delete(id);discard(b.files);return reply(res,200,{ok:true})}
  if(action==='finish'){if(!b.files.length)return reply(res,400,{error:'Dosya yok'});batches.delete(id);return reply(res,200,publish({name:b.name,type:'bundle',files:b.files,size:b.files.reduce((s,f)=>s+f.size,0)}))}
  if(b.files.length>=1000)return reply(res,400,{error:'En fazla 1000 dosya'});
  b.active=true;try{b.files.push(await storeFile(req,u.searchParams.get('filename')))}finally{b.active=false;b.touched=Date.now()}
  return reply(res,200,{ok:true});
 }
 if(req.method==='POST'&&u.pathname==='/upload'){const f=await storeFile(req,u.searchParams.get('filename'));return reply(res,200,publish({...f,name:(u.searchParams.get('name')||'Misafir').slice(0,32),type:'file'}))}
 if(req.method==='GET'&&u.pathname.startsWith('/zip/')){
  const m=messages.get(u.pathname.slice(5));if(!m||m.type!=='bundle'||m.expires<=Date.now())return reply(res,404,{error:'Süresi doldu'});
  res.writeHead(200,{'Content-Type':'application/zip','Content-Disposition':'attachment; filename="akis-dosyalar.zip"'});
  return await pipeline(Readable.from(zipFiles(m.files)),res);
 }
 if(req.method==='GET'&&u.pathname.startsWith('/file/')){
  const id=u.pathname.slice(6);let f;
  for(const m of messages.values())if(m.expires>Date.now()){f=m.fileId===id?m:m.files?.find(x=>x.fileId===id);if(f)break}
  if(!f)return reply(res,404,{error:'Süresi doldu'});
  res.writeHead(200,{'Content-Type':'application/octet-stream','Content-Length':f.size,'Content-Disposition':"attachment; filename*=UTF-8''"+encodeURIComponent(f.filename)});
  return await pipeline(fs.createReadStream(path.join(data,id)),res);
 }
 if(req.method==='GET'&&u.pathname==='/'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});return await pipeline(fs.createReadStream(path.join(root,'index.html')),res)}
 reply(res,404,{error:'Bulunamadı'});
}catch(e){if(!res.headersSent&&!res.destroyed)reply(res,400,{error:e.message})}});
server.requestTimeout=0;server.listen(process.env.PORT||3000,'0.0.0.0',()=>console.log('Akış hazır'));
