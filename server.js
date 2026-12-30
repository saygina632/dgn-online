import express from 'express';
import makeWASocket,{DisconnectReason,useMultiFileAuthState} from 'baileys';
import pino from 'pino';
import QRCode from 'qrcode';
import fs from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';
import {S3Client,PutObjectCommand,GetObjectCommand,ListObjectsV2Command} from '@aws-sdk/client-s3';

const app=express(); app.use(express.json({limit:'1mb'})); app.use(express.static('public'));
const PORT=process.env.PORT||3000, DATA=process.env.DATA_DIR||'/data', AUTH_DIR=process.env.AUTH_DIR||(process.env.ARCHIVE_S3_BUCKET?'/tmp/dgn-auth':path.join(DATA,'auth'));
await fs.mkdir(DATA,{recursive:true});
const archiveBucket=process.env.ARCHIVE_S3_BUCKET||'';
const archiveS3=(process.env.ARCHIVE_S3_ENDPOINT&&process.env.ARCHIVE_S3_ACCESS_KEY_ID&&process.env.ARCHIVE_S3_SECRET_ACCESS_KEY)
 ? new S3Client({region:process.env.ARCHIVE_S3_REGION||'auto',endpoint:process.env.ARCHIVE_S3_ENDPOINT,forcePathStyle:false,credentials:{accessKeyId:process.env.ARCHIVE_S3_ACCESS_KEY_ID,secretAccessKey:process.env.ARCHIVE_S3_SECRET_ACCESS_KEY}})
 : null;
async function archiveLogEntry(entry){
 if(!archiveS3||!archiveBucket)return;
 const day=String(entry.at||new Date().toISOString()).slice(0,10);
 const key='logs/'+day+'/'+Date.now()+'-'+crypto.randomUUID()+'.json';
 await archiveS3.send(new PutObjectCommand({Bucket:archiveBucket,Key:key,Body:JSON.stringify(entry),ContentType:'application/json'}));
}
const file=path.join(DATA,'state.json');
const blank={selected:[],target:'',running:false,groups:[],seen:[],history:[],senderPhones:{},counts:{received:0,forwarded:0,duplicates:0,filtered:0}};
let state;
try{state={...blank,...JSON.parse(await fs.readFile(file,'utf8'))}}
catch{
 try{
  state={...blank,...JSON.parse(await fs.readFile(file+'.bak','utf8'))};
  await fs.rename(file+'.bak',file);
  console.log('[DGN] state.json bozuk bulundu; son sağlam yedek geri yüklendi');
 }catch{state=structuredClone(blank);console.error('[DGN] state.json okunamadı ve sağlam yedek yok; WhatsApp oturumu korunur, grup/hedef ayarları yeniden seçilmelidir');}
}
let sock=null,qrData=null,waStatus='Bağlı değil',groups=Array.isArray(state.groups)?state.groups:[],busy=false;
// Disk acil bakımı: ilan geçmişi ve eski mükerrer kayıtları silinir; WhatsApp oturumu,
// kaynak/hedef grup ayarları ve gönderen eşleşmeleri korunur.
if(Array.isArray(state.history))state.history=[];
if(Array.isArray(state.seen)&&state.seen.length>500)state.seen=state.seen.slice(0,500);

const save=async()=>{
 state.groups=groups;
 const tmp=file+'.tmp',backup=file+'.bak';
 await fs.writeFile(tmp,JSON.stringify(state,null,2));
 let moved=false;
 try{await fs.rename(file,backup);moved=true}catch(e){if(e.code!=='ENOENT')throw e}
 try{await fs.rename(tmp,file)}
 catch(e){if(moved){try{await fs.rename(backup,file)}catch{}}throw e}
};
async function pruneRecoverableAuthBackups(){
 let removed=0,recovered=0,freed=0;
 const root=path.join(DATA,'auth');
 async function walk(dir){
  let entries=[];try{entries=await fs.readdir(dir,{withFileTypes:true})}catch{return}
  for(const ent of entries){const p=path.join(dir,ent.name);try{
   if(ent.isDirectory()){await walk(p);continue}
   if(!ent.isFile()||!p.endsWith('.json.bak'))continue;
   const primary=p.slice(0,-4);
   let primaryValid=false;
   try{JSON.parse(await fs.readFile(primary,'utf8'));primaryValid=true}catch{}
   if(primaryValid){
    const st=await fs.stat(p);
    await fs.unlink(p);
    removed++;freed+=st.size;
    continue;
   }
   // Ana dosya eksik/bozuksa, yalnızca geçerli yedekten geri yükle.
   try{
    const backupRaw=await fs.readFile(p,'utf8');
    JSON.parse(backupRaw);
    let oldSize=0;try{oldSize=(await fs.stat(primary)).size;await fs.unlink(primary)}catch{}
    await fs.rename(p,primary);
    recovered++;freed+=oldSize;
   }catch{}
  }catch{}}
 }
 await walk(root);
 console.log('[DGN] güvenli auth bakımı: silinen gereksiz yedek='+removed+', yedekten kurtarılan anahtar='+recovered+', kazanılan bayt='+freed);
 return {removed,recovered,freed};
}
async function prepareAuthStorage(){
 console.log('[DGN] ayrı WhatsApp oturum deposu hazırlığı başladı');
 const legacy=path.join(DATA,'auth');
 await fs.mkdir(AUTH_DIR,{recursive:true});
 console.log('[DGN] oturum çalışma dizini hazır; S3='+(!!archiveS3)+', bucket='+(!!archiveBucket));
 if(!archiveS3||!archiveBucket){
  if(path.resolve(AUTH_DIR)===path.resolve(legacy))return;
  const sourceExists=await fs.stat(legacy).then(()=>true).catch(()=>false);
  if(!sourceExists)throw new Error('WhatsApp oturumu için yerel veya harici yedek bulunamadı');
  await fs.cp(legacy,AUTH_DIR,{recursive:true,force:true});
  return;
 }
 async function walk(root){
  const paths=[];
  async function visit(dir){
   let entries=[];try{entries=await fs.readdir(dir,{withFileTypes:true})}catch{return}
   const subdirs=[];
   for(const ent of entries){
    const p=path.join(dir,ent.name);
    if(ent.isDirectory())subdirs.push(p);
    else if(ent.isFile())paths.push({path:p,relative:path.relative(root,p).split(path.sep).join('/')});
   }
   for(const child of subdirs)await visit(child);
  }
  await visit(root);
  const out=[];
  for(let i=0;i<paths.length;i+=128){
   const batch=paths.slice(i,i+128);
   const measured=await Promise.all(batch.map(async item=>{
    const st=await fs.stat(item.path);
    return {...item,size:st.size,mtime:st.mtimeMs};
   }));
   out.push(...measured);
  }
  return out;
 }
 async function listAuthObjects(){
  const out=[];let token;
  do{
   const page=await archiveS3.send(new ListObjectsV2Command({Bucket:archiveBucket,Prefix:'auth/',ContinuationToken:token}));
   for(const item of page.Contents||[])if(item.Key&&item.Size!==undefined)out.push({key:item.Key,size:item.Size});
   token=page.IsTruncated?page.NextContinuationToken:undefined;
  }while(token);
  return out;
 }
 console.log('[DGN] harici depodaki WhatsApp oturum dosyaları kontrol ediliyor');
 const remote=await listAuthObjects();
 console.log('[DGN] harici oturum dosyası sayısı='+remote.length);
 const cache=new Map();
 if(remote.length){
  let total=0;
  for(const item of remote){
   const rel=item.key.slice(5);if(!rel||rel.includes('../'))continue;
   const target=path.join(AUTH_DIR,...rel.split('/'));
   await fs.mkdir(path.dirname(target),{recursive:true});
   const obj=await archiveS3.send(new GetObjectCommand({Bucket:archiveBucket,Key:item.key}));
   const bytes=Buffer.from(await obj.Body.transformToByteArray());
   await fs.writeFile(target,bytes);
   total+=bytes.length;
   cache.set(rel,{size:bytes.length,mtime:(await fs.stat(target)).mtimeMs});
  }
  const expected=remote.reduce((n,x)=>n+x.size,0);
  if(total!==expected)throw new Error('Harici WhatsApp oturumu doğrulanamadı; eski oturum dosyaları korunuyor');
  console.log('[DGN] WhatsApp oturumu ayrı nesne deposundan geri yüklendi; dosya='+remote.length+', bayt='+total);
 }else{
  console.log('[DGN] mevcut WhatsApp oturumu yerel diskten okunuyor');
  const source=await walk(legacy);
  console.log('[DGN] yerel oturum dosyası sayısı='+source.length);
  if(!source.length)throw new Error('Eski WhatsApp oturum dosyaları bulunamadı; oturum başlatılmadı');
  console.log('[DGN] WhatsApp oturumu harici depoya hazırlanıyor; dosya='+source.length+', bayt='+source.reduce((n,x)=>n+x.size,0));
  await fs.cp(legacy,AUTH_DIR,{recursive:true,force:true});
  const copied=await walk(AUTH_DIR);
  console.log('[DGN] WhatsApp oturumu geçici alana kopyalandı; dosya='+copied.length);
  const localBytes=copied.reduce((n,x)=>n+x.size,0);
  if(copied.length!==source.length||localBytes!==source.reduce((n,x)=>n+x.size,0))throw new Error('WhatsApp oturumu kopyası doğrulanamadı; eski oturum dosyaları korundu');
  for(let i=0;i<copied.length;i+=8){
   const batch=copied.slice(i,i+8);
   await Promise.all(batch.map(async item=>{
    const body=await fs.readFile(item.path);
    await archiveS3.send(new PutObjectCommand({Bucket:archiveBucket,Key:'auth/'+item.relative,Body:body,ContentType:'application/json'}));
    cache.set(item.relative,{size:item.size,mtime:item.mtime});
   }));
   console.log('[DGN] WhatsApp oturumu yedekleniyor; '+Math.min(i+batch.length,copied.length)+'/'+copied.length);
  }
  const check=await listAuthObjects();
  const checkBytes=check.reduce((n,x)=>n+x.size,0);
  if(check.length!==copied.length||checkBytes!==localBytes)throw new Error('WhatsApp oturumu harici depoya tam doğrulanamadı; eski dosyalar silinmedi');
  await fs.rm(legacy,{recursive:true,force:true});
  console.log('[DGN] WhatsApp oturumu ayrı depoya kopyalandı ve doğrulandı; eski kopya güvenli biçimde taşındı; dosya='+check.length+', bayt='+checkBytes);
 }
 let syncing=false;
 const syncAuth=async()=>{
  if(syncing)return;syncing=true;
  try{
   const current=await walk(AUTH_DIR),present=new Set();
   for(const item of current){
    present.add(item.relative);
    const old=cache.get(item.relative);
    if(old&&old.size===item.size&&old.mtime===item.mtime)continue;
    const body=await fs.readFile(item.path);
    await archiveS3.send(new PutObjectCommand({Bucket:archiveBucket,Key:'auth/'+item.relative,Body:body,ContentType:'application/json'}));
    cache.set(item.relative,{size:item.size,mtime:item.mtime});
   }
   for(const key of [...cache.keys()])if(!present.has(key))cache.delete(key);
  }catch(e){console.error('[DGN] WhatsApp oturumu harici yedekleme hatası:',e.message)}
  finally{syncing=false}
 };
 setInterval(syncAuth,15000);
}
const hash=s=>crypto.createHash('sha256').update(s).digest('hex');
const clean=s=>String(s||'').toLocaleLowerCase('tr-TR').normalize('NFD').replace(/[\u0300-\u036f]/g,'').replace(/https?:\/\/\S+/g,' ').replace(/[^a-z0-9çğıöşü+\s]/gi,' ').replace(/\s+/g,' ').trim();
function isJobAd(s){
 const raw=String(s||'').trim();
 const t=clean(raw);
 const words=t.split(' ').filter(Boolean);
 if(t.length<8||words.length<2)return false;

 // Fiyat/iş tartışması, sohbet ve soru niteliğindeki grup mesajlarını ele.
 const chatPatterns=[
  /\b(arkadaslar|beyler|abicim)\b/,
  /\b(fiyatlari|fiyatlar|kmden)\b/,
  /\b(git gide|geri cek|dusuruyor|atiyor|atiliyor|atildi)\b/,
  /\b(ne yapiyoruz|sizce|bence|neden|niye|tartisma|sohbet)\b/,
  /\b(mi|mu|miyiz|muyuz)\b/
 ];
 // Yanıt/sohbet mesajları sayı ve "iş" kelimesi taşısa bile ilan değildir.
 const replyPatterns=[
  /\b(biri|birisi)\b.{0,45}\b(aldi|aldı|almis|almış|kapti|kaptı)(?=\s|$|[.,!?])/,
  /\b(sonra|ardindan|tekrar|yeniden)\b.{0,45}\b(atildi|atıldı|paylasildi|paylaşıldı|gonderildi|yayinlandi)(?=\s|$|[.,!?])/,
  /\b(donuyor|donup duruyor)\b/
 ];
 if(replyPatterns.some(re=>re.test(t)))return false;
 const chatHits=chatPatterns.filter(re=>re.test(t)).length;
 const explicitDiscussion=/fiyatlar.{0,45}(geri cek|dus|at)|ne yapiyoruz.{0,70}fiyat|fiyat.{0,50}(tartis|konus)/.test(t);
 if(explicitDiscussion || (chatHits>=2 && raw.length>65))return false;

 const hasNumber=/\d{2,}/.test(raw);
 const routeWords=(raw.toLocaleLowerCase('tr-TR').match(/[a-zçğıöşü]{3,}/g)||[]);
 const hasHyphenRoute=/(?:[a-zçğıöşü]{3,})\s*(?:-|→|➡|➜)\s*(?:[a-zçğıöşü]{3,})/i.test(raw.toLocaleLowerCase('tr-TR'));
 const hasSlashRoute=/\//.test(raw);
 const hasDistance=/\b\d+\s*km\b/i.test(raw);
 const hasPriceAfterDistance=/\b\d+\s*km\b[\s\S]*?\b\d{2,}\s*\+*/i.test(raw);
 const jobTerms=[
  'is','arac','sofor','personel','eleman','kurye','nakliye','transfer','servis',
  'yuk','yolcu','sefer','kapasite','komisyon','gunluk','araniyor','alinir',
  'lazim','calisma','tasima','isci','usta','montaj','temizlik','koltuk','yatak',
  'baza','kamyon','kamyonet','minibus','taksi','vip','acil','sabah','aksam',
  'gece','haftalik','yevmiye','maas','isbası','isbasinda'
 ];
 const hasJobTerm=jobTerms.some(x=>words.includes(clean(x)));
 const hasWorkPhrase=/(is var|eleman aran|personel aran|sofor aran|arac aran|yuk var|sefer var|yolcu alimi|is\s*al[iı]n[iı]yor|komisyon yok|kapasite)/i.test(t);

 // Kısa ama gerçek güzergâh ilanlarını koru. Bölge + mesafe/fiyat satırlarını ele.
 if(hasNumber&&hasHyphenRoute&&raw.length<=180)return true;
 // Üç veya daha fazla yer adı içeren çok duraklı güzergâhları kabul et.
 if(hasNumber&&hasSlashRoute&&(!hasDistance||hasPriceAfterDistance)&&routeWords.length>=2&&raw.length<=220)return true;
 // İlanın ilk satırı kısa güzergâhsa, devamındaki açıklamalar kabulü engellemesin.
 const firstLine=raw.split(/\r?\n/).map(x=>x.trim()).find(Boolean)||'';
 const firstLineWords=firstLine.toLocaleLowerCase('tr-TR').match(/[a-zçğıöşü]{3,}/g)||[];
 const firstLineHasNumber=/\d{2,}/.test(firstLine);
 const firstLineHasSlash=/\//.test(firstLine);
 const firstLineHasDistance=/\b\d+\s*km\b/i.test(firstLine);
 const firstLineHasPriceAfterDistance=/\b\d+\s*km\b[\s\S]*?\b\d{2,}\s*\+*/i.test(firstLine);
 if(firstLineHasNumber&&firstLineHasSlash&&(!firstLineHasDistance||firstLineHasPriceAfterDistance)&&firstLineWords.length>=2&&firstLine.length<=100)return true;
 // "GOP AVCILAR 750++" gibi büyük harfli bölge + ücret ilanlarını koru.
 const placePart=raw.replace(/\d[\s\S]*$/,'').trim();
 const uppercasePlaces=placePart.length>0&&placePart===placePart.toLocaleUpperCase('tr-TR')&&routeWords.length>=2;
 if(hasNumber&&!hasSlashRoute&&(!hasDistance||hasPriceAfterDistance)&&uppercasePlaces&&raw.length<=100)return true;
 // Açık iş/araç/sefer bağlamı olmayan iki bölge + rakam metinlerini otomatik ilan sayma.
 const chatterWords=['fiyat','fiyatlar','arkadaslar','beyler','bence','sizce','neden','niye','sohbet','tartisma','merhaba','selam'];
 const hasPlaceAmount=hasNumber&&words.length>=3&&words.length<=7&&raw.length<=100&&
  words.filter(x=>/[a-zçğıöşü]{3,}/i.test(x)&&!chatterWords.includes(x)).length>=2;
 if(hasPlaceAmount&&(hasWorkPhrase||hasJobTerm))return true;
 // Açık iş/araç/sefer ifadesi veya iş terimiyle birlikte ücret/saat/kapasite.
 if(hasWorkPhrase)return true;
 if(hasJobTerm&&hasNumber)return true;
 // "Yakuplu Capacity 700 Komisyon yok" gibi kısa, yapılandırılmış ilanlar.
 if(hasNumber&&words.some(x=>['kapasite','komisyon','gunluk','yevmiye'].includes(x)))return true;
 return false;
}
function jobTokens(s){return [...new Set(clean(s).split(' ').filter(x=>x.length>2&&!['komisyon','acil','araniyor','is','var','lutfen'].includes(x)))];}
function sameJob(a,b){
 // Telefon numaralarını benzerlik hesabından çıkar; iletişim satırı değişse de aynı ilan tanınsın.
 const stripPhones=s=>String(s||'').replace(/(?:\\+?\\d[\\d\\s().-]{8,}\\d)/g,' ');
 const left=stripPhones(a),right=stripPhones(b);
 const A=jobTokens(left),B=jobTokens(right);
 if(A.length<5||B.length<5)return false;
 // İlanın ücret/mesafe/kapasite rakamları farklıysa farklı ilan kabul et.
 const numsA=(clean(left).match(/\\d+/g)||[]).sort();
 const numsB=(clean(right).match(/\\d+/g)||[]).sort();
 if(numsA.join('|')!==numsB.join('|'))return false;
 const common=A.filter(x=>B.includes(x)).length;
 const union=new Set([...A,...B]).size;
 // Küçük biçim/yazım farklarını yakala; kısa ve genel mesajları mükerrer sayma.
 return union>=5&&common/union>=0.80;
}
const log=(type,text,source='')=>{const entry={id:Date.now()+Math.random(),at:new Date().toISOString(),type,text:String(text).slice(0,600),source};state.history.unshift(entry);state.history=state.history.slice(0,300);archiveLogEntry(entry).catch(e=>console.error('[DGN] archive write failed:',e.message));console.log('[DGN]',type,String(text).slice(0,240),source?'source='+String(source).slice(0,100):'')};
process.on('unhandledRejection',reason=>{const message=reason instanceof Error?reason.stack||reason.message:String(reason);log('error','WhatsApp arka plan hatası yakalandı; servis kapatılmadı: '+message);save().catch(()=>{});});
const auth=(req,res,next)=>{const p=process.env.ADMIN_PASSWORD;if(!p)return res.status(503).json({error:'ADMIN_PASSWORD tanımlanmamış'});if(req.headers.authorization!=='Bearer '+p)return res.status(401).json({error:'Şifre hatalı'});next()};
async function loadGroups(){
 if(!sock)return;
 try{
  const all=await sock.groupFetchAllParticipating();
  const entries=Object.entries(all||{});
  if(!entries.length&&groups.length){log('warning','WhatsApp grup listesi boş döndü; kayıtlı liste korundu');return;}
  const known=state.groupNames||{};
  const next=entries.map(([id,g])=>({id,name:String(g?.subject||known[id]||groups.find(x=>x.id===id)?.name||'').trim()}));
  // WhatsApp bazen grup listesini başlıksız döndürüyor; eksik adları tek tek metadata ile tamamla.
  const byId=new Map(next.map(g=>[g.id,{id:g.id,name:g.name||g.id}]));
  for(const id of state.selected||[]){
   if(!byId.has(id))byId.set(id,{id,name:known[id]||groups.find(g=>g.id===id)?.name||id});
  }
  const missing=[...byId.values()].filter(g=>!g.name||g.name===g.id);
  for(let i=0;i<missing.length;i+=5){
   await Promise.allSettled(missing.slice(i,i+5).map(async g=>{
    const meta=await sock.groupMetadata(g.id);
    const name=String(meta?.subject||'').trim();
    if(name)g.name=name;
   }));
  }
  // Bulunan tüm gerçek adları kalıcı önbelleğe al; çözülemeyenlerde eski adı koru.
  for(const g of byId.values()){
   if(g.name&&g.name!==g.id)known[g.id]=g.name;
   else g.name=known[g.id]||groups.find(x=>x.id===g.id)?.name||g.id;
  }
  state.groupNames=known;
  groups=[...byId.values()].sort((a,b)=>a.name.localeCompare(b.name,'tr'));
  await save();
 }catch(e){log('error','Gruplar okunamadı: '+e.message)}
}
function unwrapMessage(message){
 let m=message;
 for(let i=0;i<6&&m;i++){
  const next=m.ephemeralMessage?.message||m.viewOnceMessage?.message||m.viewOnceMessageV2?.message||m.viewOnceMessageV2Extension?.message||m.documentWithCaptionMessage?.message||m.editedMessage?.message;
  if(!next)break;
  m=next;
 }
 return m||{};
}
function extractBody(message){
 const m=unwrapMessage(message);
 return {msg:m,body:m.conversation||m.extendedTextMessage?.text||m.imageMessage?.caption||m.videoMessage?.caption||m.documentMessage?.caption||m.documentWithCaptionMessage?.message?.documentMessage?.caption||m.buttonsResponseMessage?.selectedDisplayText||m.listResponseMessage?.title||''};
}
function phoneJid(value){
 const raw=String(value||'').trim();
 if(!raw)return '';
 const parts=raw.split('@');
 if(parts.length>1&&parts[1]!=='s.whatsapp.net'&&parts[1]!=='c.us')return '';
 const number=parts[0].split(':')[0];
 // Baileys may expose a PN as a WhatsApp JID or as a plain international
 // phone number (notably contact.phoneNumber / lidMapping payloads).
 if(!parts[1]&&!/^\+?[\d\s().-]{10,20}$/.test(number))return '';
 const digits=number.replace(/\D/g,'');
 return digits.length>=10&&digits.length<=15?'+'+digits:'';
}
function rememberSenderMapping(lidValue,pnValue){
 const lid=String(lidValue||'').trim(), pn=String(pnValue||'').trim();
 if(!lid.endsWith('@lid'))return false;
 const phone=phoneJid(pn);
 if(!phone)return false;
 state.senderPhones={...(state.senderPhones||{}),[lid]:phone};
 return true;
}
async function extractSenderPhone(message){
 const key=message?.key||{};
 // First use every phone-number field Baileys may provide on group-message keys.
 const candidates=[key.senderPn,key.participantPn,key.participantAlt,key.remoteJidAlt,key.participant,message?.participant];
 for(const value of candidates){const phone=phoneJid(value);if(phone)return phone;}
 // Some contacts expose only a LID on the message. Reuse mappings learned from
 // contacts.upsert / lid-mapping.update before consulting Baileys' auth store.
 const lids=[key.participant,key.participantAlt,message?.participant].filter(x=>String(x||'').endsWith('@lid'));
 for(const lid of lids){
  const remembered=phoneJid(state.senderPhones?.[String(lid)]);
  if(remembered)return remembered;
  try{
   const mapped=await sock?.signalRepository?.lidMapping?.getPNForLID(String(lid));
   const phone=phoneJid(mapped);
   if(phone){rememberSenderMapping(lid,mapped);await save();return phone;}
  }catch(e){log('warning','Gönderen numarası LID eşlemesinden çözülemedi');}
 }
 return '';
}
function ingestContactMappings(items){
 let changed=false;
 const list=Array.isArray(items)?items:(items&&typeof items==='object'?[items]:[]);
 for(const c of list){
  const id=String(c?.id||c?.jid||'').trim();
  const lid=String(c?.lid||c?.lidJid||'').trim();
  const pn=c?.phoneNumber||c?.pn||c?.phone||'';
  if(id.endsWith('@lid')&&pn)changed=rememberSenderMapping(id,pn)||changed;
  if(lid.endsWith('@lid')&&(id.includes('@s.whatsapp.net')||id.includes('@c.us')))changed=rememberSenderMapping(lid,id)||changed;
  if(lid.endsWith('@lid')&&pn)changed=rememberSenderMapping(lid,pn)||changed;
  // Some Baileys versions report the pair as {lid, pn}.
  if(id.endsWith('@lid')&&c?.pn)changed=rememberSenderMapping(id,c.pn)||changed;
 }
 return changed;
}
async function resolveGroupName(id){const cached=String(groups.find(g=>g.id===id)?.name||state.groupNames?.[id]||'').trim();if(cached&&cached!==id)return cached;try{const meta=await sock?.groupMetadata(id);const name=String(meta?.subject||'').trim();if(name){state.groupNames={...(state.groupNames||{}),[id]:name};groups=groups.map(g=>g.id===id?{...g,name}:g);await save();return name;}}catch(e){log('warning','Kaynak grup adı alınamadı; ilan adı beklemeden işlenecek: '+e.message)}return 'Kaynak grup (adı alınamadı)';}
async function startWA(){if(busy||sock)return;busy=true;waStatus='Bağlantı kuruluyor';log('system','WhatsApp bağlantısı başlatılıyor; kayıtlı oturum korunuyor');try{const {state:creds,saveCreds}=await useMultiFileAuthState(AUTH_DIR);sock=makeWASocket({auth:creds,logger:pino({level:'silent'}),printQRInTerminal:false,browser:['DGN ONLINE','Chrome','1.0.0'],syncFullHistory:true,markOnlineOnConnect:false});sock.ev.on('creds.update',saveCreds);
sock.ev.on('contacts.upsert',async contacts=>{if(ingestContactMappings(contacts)){await save();log('system','WhatsApp kişi listesinden gönderen numara eşleşmeleri kaydedildi')}});
sock.ev.on('contacts.update',async contacts=>{if(ingestContactMappings(contacts)){await save();log('system','Güncellenen WhatsApp kişi eşleşmeleri kaydedildi')}});
sock.ev.on('lid-mapping.update',async mappings=>{let changed=false;for(const item of Array.isArray(mappings)?mappings:[]){changed=rememberSenderMapping(item?.lid,item?.pn)||changed;}if(changed){await save();log('system','WhatsApp LID-numara eşleşmeleri kalıcı kaydedildi')}});
sock.ev.on('connection.update',async u=>{if(u.connection||u.qr||u.lastDisconnect){const code=u.lastDisconnect?.error?.output?.statusCode;log('connection','Bağlantı olayı: '+(u.connection||'durum güncellemesi')+(u.qr?' / QR üretildi':'')+(code?' / kod='+code:''));}if(u.qr){qrData=await QRCode.toDataURL(u.qr);waStatus='QR kodu bekleniyor'}if(u.connection==='open'){qrData=null;waStatus='WhatsApp bağlı';await loadGroups();const selectedCount=(state.selected||[]).length;if(state.target&&selectedCount){state.running=true;await save();log('system','Kayıtlı hedef ve kaynak gruplar korundu; dağıtım otomatik başlatıldı (seçili='+selectedCount+')')}else{state.running=false;await save();log('warning','Dağıtım başlamadı: hedef grup veya seçili kaynak grup ayarı eksik')}log('system','WhatsApp bağlantısı kuruldu')}if(u.connection==='close'){waStatus='Bağlantı kesildi';sock=null;qrData=null;const code=u.lastDisconnect?.error?.output?.statusCode;if(code!==DisconnectReason.loggedOut)setTimeout(()=>startWA().catch(()=>{}),5000);else log('error','Oturum kapandı; yeniden QR okutulmalı')}}); 
sock.ev.on('groups.update',async updates=>{try{for(const item of updates||[]){const id=String(item?.id||'');if(!id.endsWith('@g.us'))continue;const name=String(item?.subject||'').trim();if(!name)continue;state.groupNames={...(state.groupNames||{}),[id]:name};const at=groups.findIndex(g=>g.id===id);if(at>=0)groups[at]={...groups[at],name};else groups.push({id,name});}groups.sort((a,b)=>a.name.localeCompare(b.name,'tr'));await save();}catch(e){log('warning','Grup güncellemesi kaydedilemedi: '+e.message)}});
sock.ev.on('messages.upsert',async({messages,type})=>{
 log('receive','WhatsApp mesaj olayı: type='+type+', adet='+(messages?.length||0)+', dağıtım='+(state.running?'açık':'kapalı')+', seçili='+state.selected.length);
 if(type!=='notify'||!state.running)return;
 for(const m of messages||[]){
  try{
   const jid=m.key?.remoteJid||'';
   let skip='';
   if(!jid.endsWith('@g.us'))skip='Grup dışı JID';
   else if(jid===state.target)skip='Hedef grubun kendi mesajı';
   else if(!state.selected.includes(jid))skip='Kaynak grup seçili değil';
   else if(m.key?.fromMe)skip='Kendi gönderdiğimiz mesaj';
   if(skip){log('skip',skip+'; JID türü='+jid.split('@').pop());continue}
   const extracted=extractBody(m.message);
   const msg=extracted.msg,body=extracted.body;
   if(!String(body).trim()){log('skip','Mesaj metni çıkarılamadı; içerik türleri='+Object.keys(msg||{}).join(','));continue}
   const source=await resolveGroupName(jid);
   state.counts.received++;
   const normalized=clean(body),jobAd=isJobAd(body);
   const contextInfo=msg?.extendedTextMessage?.contextInfo||msg?.imageMessage?.contextInfo||msg?.videoMessage?.contextInfo||msg?.documentMessage?.contextInfo;
   if(normalized.length<8){state.counts.filtered++;log('filtered','Mesaj çok kısa: '+String(body).slice(0,100),source);continue}
   if((contextInfo?.stanzaId||contextInfo?.quotedMessage)&&!jobAd){state.counts.filtered++;log('filtered','İş ilanı içermeyen alıntı/yanıt aktarılmadı: '+String(body).slice(0,120),source);continue}
   if(!jobAd){state.counts.filtered++;log('filtered','İlan filtresinden geçmedi: '+String(body).slice(0,180),source);continue}
   const h=hash(normalized);
   if(state.seen.some(x=>x.hash===h)){state.counts.duplicates++;log('duplicate','Aynı ilan tekrarlandı',source);continue}
   const near=state.seen.find(x=>sameJob(x.text,body));
   if(near){state.counts.duplicates++;log('review','Benzer ilan kontrol için atlandı',source);continue}
   // İletişim başlıklarını ve telefon numarası içeren satırları hiçbir koşulda aktarma.
   const route=String(body).replace(/\r\n?/g,'\n').split('\n')
    .map(x=>x.trim())
    .filter(Boolean)
    .filter(line=>!/(?:iletişim|iletisim|telefon|numara|whatsapp|contact|☎|📞)/i.test(line))
    .filter(line=>{const digits=(line.match(/\d/g)||[]).length;return digits<10;})
    .slice(0,5).join('\n');
   // İlanlarda telefon numarası paylaşımı kapalı: yanlış/eksik numara aktarımını önle.
   const out='✦ DGN ONLINE ✦\n\n'+route+'\n\nKAYNAK GRUP\n'+source+'\n\nDOĞRU İŞ, DOĞRU GRUP';
   const reservation={hash:h,text:body,at:Date.now(),source,pending:true};
   state.seen.unshift(reservation);state.seen=state.seen.slice(0,500);await save();
   try{await sock.sendMessage(state.target,{text:out});reservation.pending=false;state.counts.forwarded++;log('sent',route,source);await save()}
   catch(sendError){state.seen=state.seen.filter(x=>x!==reservation);await save();throw sendError}
  }catch(e){log('error','İlan işleme hatası: '+e.message)}
 }
});;log('system','Mesaj dinleyicisi kuruldu');}catch(e){sock=null;waStatus='Hata: '+e.message;log('error',e.message)}finally{busy=false}}
app.get('/api/health',(q,r)=>r.json({ok:true,brand:'DGN ONLINE',whatsapp:waStatus,running:state.running,selectedCount:state.selected.length,targetConfigured:!!state.target,counts:state.counts}));
app.post('/api/login',(q,r)=>{if(!process.env.ADMIN_PASSWORD)return r.status(503).json({error:'Şifre henüz ayarlanmamış'});r.status(q.body.password===process.env.ADMIN_PASSWORD?200:401).json({ok:q.body.password===process.env.ADMIN_PASSWORD})});
app.use('/api',auth);
app.get('/api/state',(q,r)=>r.json({status:waStatus,qr:qrData,groups,selected:state.selected,target:state.target,running:state.running,counts:state.counts,history:state.history.slice(0,100)}));
app.post('/api/connect',async(q,r)=>{startWA().catch(()=>{});r.json({ok:true})});
app.post('/api/refresh',async(q,r)=>{await loadGroups();r.json({groups})});
app.post('/api/selection',async(q,r)=>{state.selected=Array.isArray(q.body.selected)?q.body.selected.filter(x=>groups.some(g=>g.id===x)):[];await save();r.json({ok:true})});
app.post('/api/target',async(q,r)=>{const id=q.body.target;if(id&&!groups.some(g=>g.id===id))return r.status(400).json({error:'Hedef grup bulunamadı'});state.target=id||'';await save();r.json({ok:true})});
app.post('/api/run',async(q,r)=>{if(q.body.running&&(!sock||!state.target||!state.selected.length))return r.status(400).json({error:'WhatsApp, hedef grup ve kaynak gruplar hazır olmalı'});state.running=!!q.body.running;await save();r.json({running:state.running})});
app.post('/api/logout',async(q,r)=>{state.running=false;await save();try{await sock?.logout()}catch{}sock=null;qrData=null;waStatus='Oturum kapatıldı';r.json({ok:true})});
app.listen(PORT,'0.0.0.0',()=>{console.log('DGN ONLINE listening on '+PORT);setTimeout(async()=>{try{await pruneRecoverableAuthBackups();await prepareAuthStorage();await startWA()}catch(e){log('error','Oturum depolama hazırlığı tamamlanamadı; eski WhatsApp oturumu korundu ve yeni oturum başlatılmadı: '+e.message)}},1500)});
