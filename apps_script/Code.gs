/** AURUM FLOW 1.1 — Google Apps Script cloud storage gateway and private dashboard. */
const AFLOW = {
  VERSION: 'AURUM FLOW 1.1',
  ROOT_NAME: 'AURUM_FLOW_DATA',
  MAX_PART_BYTES: 4 * 1024 * 1024 + 1024,
  VALID_KINDS: ['trades_raw','orderbook_raw','trades_1m','large_trades','price_profile','orderbook_1m','inventory','cot_gold','dashboard']
};

function setupAurumFlow() {
  const props = PropertiesService.getScriptProperties();
  let rootId = props.getProperty('AFLOW_ROOT_ID');
  let root = null;
  if (rootId) {
    try { root = DriveApp.getFolderById(rootId); } catch (e) { root = null; }
  }
  if (!root) {
    const folders = DriveApp.getFoldersByName(AFLOW.ROOT_NAME);
    root = folders.hasNext() ? folders.next() : DriveApp.createFolder(AFLOW.ROOT_NAME);
    props.setProperty('AFLOW_ROOT_ID', root.getId());
  }
  let upload = props.getProperty('AFLOW_UPLOAD_TOKEN');
  if (!upload) {
    upload = Utilities.getUuid().replace(/-/g, '') + Utilities.getUuid().replace(/-/g, '');
    props.setProperty('AFLOW_UPLOAD_TOKEN', upload);
  }
  let pin = props.getProperty('AFLOW_ACCESS_PIN');
  if (!pin) {
    pin = Utilities.getUuid().replace(/-/g, '').slice(0, 16).toUpperCase();
    props.setProperty('AFLOW_ACCESS_PIN', pin);
  }
  Logger.log('AURUM FLOW SETUP CORRECTO');
  Logger.log('Carpeta privada: ' + root.getUrl());
  Logger.log('AFLOW_UPLOAD_TOKEN (copiar a GitHub Secret): ' + upload);
  Logger.log('AFLOW_ACCESS_PIN (para entrar al panel): ' + pin);
  Logger.log('No compartas estos dos códigos. No vuelvas a ejecutar setupAurumFlow si ya guardaste los códigos.');
  return {ok: true, version: AFLOW.VERSION, folder: root.getUrl(), uploadToken: upload, accessPin: pin};
}

function doGet() {
  return HtmlService.createHtmlOutputFromFile('Index')
    .setTitle('AURUM FLOW — Gold Market Intelligence')
    .setXFrameOptionsMode(HtmlService.XFrameOptionsMode.ALLOWALL);
}

function doPost(e) {
  try {
    const expected = PropertiesService.getScriptProperties().getProperty('AFLOW_UPLOAD_TOKEN');
    const given = e && e.parameter ? String(e.parameter.token || '') : '';
    if (!expected || !constantTimeEquals_(expected, given)) return jsonOut_({ok:false,error:'No autorizado'}, 401);
    const body = e && e.postData && e.postData.contents ? JSON.parse(e.postData.contents) : {};
    const action = String(body.action || '');
    if (action === 'ping') return jsonOut_({ok:true,version:AFLOW.VERSION,drive:true});
    if (action === 'get_manifest') {
      const date = validDate_(body.date);
      return jsonOut_({ok:true,manifest:readManifest_(date)});
    }
    if (action === 'get_dashboard') {
      const date = validDate_(body.date);
      const folder = getDateFolder_(date);
      if (!folder) return jsonOut_({ok:true,dashboard:null});
      const manifest = readManifestFromFolder_(folder);
      const desc = manifest && (manifest.files || []).filter(function(x){ return x.kind === 'dashboard'; })[0];
      if (!desc || !desc.parts || desc.parts.length !== 1) return jsonOut_({ok:true,dashboard:null});
      const file = findFileByName_(folder, desc.parts[0].name);
      if (!file) return jsonOut_({ok:true,dashboard:null});
      return jsonOut_({ok:true,dashboard:JSON.parse(file.getBlob().getDataAsString('UTF-8'))});
    }
    if (action === 'upload_part') return jsonOut_(uploadPart_(body));
    if (action === 'commit_day') return jsonOut_(commitDay_(body));
    return jsonOut_({ok:false,error:'Acción no reconocida'}, 400);
  } catch (err) {
    return jsonOut_({ok:false,error:String(err && err.message ? err.message : err)}, 500);
  }
}

function uploadPart_(p) {
  const date = validDate_(p.date);
  const kind = String(p.kind || '');
  if (AFLOW.VALID_KINDS.indexOf(kind) < 0) throw new Error('Tipo de archivo no permitido');
  const name = String(p.filename || '');
  if (!/^[a-zA-Z0-9_.-]{1,180}$/.test(name)) throw new Error('Nombre de archivo no válido');
  const data = String(p.data_b64 || '');
  if (!data || data.length > 6 * 1024 * 1024) throw new Error('Parte vacía o demasiado grande');
  const bytes = Utilities.base64Decode(data);
  if (bytes.length > AFLOW.MAX_PART_BYTES) throw new Error('La parte supera el tamaño permitido');
  const storageLimit = 15 * 1024 * 1024 * 1024;
  const storageUsed = DriveApp.getStorageUsed();
  if (storageUsed + bytes.length > storageLimit - 200 * 1024 * 1024) throw new Error('Espacio gratuito de Drive casi lleno. Libera espacio o aumenta la cuota antes de continuar.');
  const folder = dateFolder_(date);
  const it = folder.getFilesByName(name);
  while (it.hasNext()) it.next().setTrashed(true); // Idempotencia en reintentos de Actions.
  const blob = Utilities.newBlob(bytes, 'application/octet-stream', name);
  const file = folder.createFile(blob);
  return {ok:true,file_id:file.getId(),name:file.getName(),size:bytes.length,date:date,kind:kind};
}

function commitDay_(p) {
  const date = validDate_(p.date);
  const manifest = p.manifest;
  if (!manifest || String(manifest.date || '') !== date) throw new Error('Manifiesto inválido');
  if (!Array.isArray(manifest.files) || !manifest.sources || !manifest.summary) throw new Error('Al manifiesto le faltan campos');
  const folder = dateFolder_(date);
  const it = folder.getFilesByName('manifest.json');
  while (it.hasNext()) it.next().setTrashed(true);
  const file = folder.createFile('manifest.json', JSON.stringify(manifest), 'application/json');
  return {ok:true,date:date,manifest_id:file.getId(),files:manifest.files.length};
}

function getDashboardData(pin, requestedDate) {
  if (!validAccess_(pin)) throw new Error('PIN incorrecto o temporalmente bloqueado');
  const root = rootFolder_();
  const iter = root.getFolders();
  const history = [];
  while (iter.hasNext()) {
    const f = iter.next();
    const name = f.getName();
    if (!/^\d{4}-\d{2}-\d{2}$/.test(name)) continue;
    const manifest = readManifestFromFolder_(f);
    if (manifest) history.push({date:name, sources:manifest.sources || {}, summary:manifest.summary || {}, updated_at:manifest.updated_at || ''});
  }
  history.sort(function(a,b){ return a.date < b.date ? 1 : (a.date > b.date ? -1 : 0); });
  const date = requestedDate && /^\d{4}-\d{2}-\d{2}$/.test(String(requestedDate)) ? String(requestedDate) : (history.length ? history[0].date : '');
  if (!date) return {ok:true,version:AFLOW.VERSION,history:history.slice(0,90),selected:null,dashboard:null,files:[],storage:{used:DriveApp.getStorageUsed(),limit:15*1024*1024*1024,free:Math.max(0,15*1024*1024*1024-DriveApp.getStorageUsed())}};
  const folder = getDateFolder_(date);
  if (!folder) return {ok:true,version:AFLOW.VERSION,history:history.slice(0,90),selected:null,dashboard:null,files:[]};
  const manifest = readManifestFromFolder_(folder);
  if (!manifest) return {ok:true,version:AFLOW.VERSION,history:history.slice(0,90),selected:null,dashboard:null,files:[]};
  let dashboard = null;
  const desc = (manifest.files || []).filter(function(x){ return x.kind === 'dashboard'; })[0];
  if (desc && desc.parts && desc.parts.length === 1) {
    const file = findFileByName_(folder, desc.parts[0].name);
    if (file) {
      try { dashboard = JSON.parse(file.getBlob().getDataAsString('UTF-8')); } catch (e) { dashboard = null; }
    }
  }
  const files = [];
  (manifest.files || []).forEach(function(item){
    const clean = {kind:item.kind,original_filename:item.original_filename,size:item.size,sha256:item.sha256,parts:[]};
    (item.parts || []).forEach(function(part){
      const file = findFileByName_(folder, part.name);
      if (file) clean.parts.push({name:part.name,url:file.getUrl(),size:part.size});
    });
    files.push(clean);
  });
  return {ok:true,version:AFLOW.VERSION,history:history.slice(0,90),selected:manifest,dashboard:dashboard,files:files,
    storage:{used:DriveApp.getStorageUsed(),limit:15*1024*1024*1024,free:Math.max(0,15*1024*1024*1024-DriveApp.getStorageUsed())}};
}

function validAccess_(pin) {
  const cache = CacheService.getScriptCache();
  const key = 'aflow_pin_fails';
  const fails = Number(cache.get(key) || 0);
  if (fails >= 12) return false;
  const expected = PropertiesService.getScriptProperties().getProperty('AFLOW_ACCESS_PIN') || '';
  const good = expected && constantTimeEquals_(expected, String(pin || ''));
  if (good) cache.remove(key); else cache.put(key, String(fails + 1), 300);
  return !!good;
}

function readManifest_(date) {
  const folder = getDateFolder_(date);
  return folder ? readManifestFromFolder_(folder) : null;
}
function readManifestFromFolder_(folder) {
  const file = findFileByName_(folder, 'manifest.json');
  if (!file) return null;
  try { return JSON.parse(file.getBlob().getDataAsString('UTF-8')); } catch (e) { return null; }
}
function findFileByName_(folder, name) {
  const it = folder.getFilesByName(name);
  return it.hasNext() ? it.next() : null;
}
function rootFolder_() {
  const id = PropertiesService.getScriptProperties().getProperty('AFLOW_ROOT_ID');
  if (!id) throw new Error('Ejecuta setupAurumFlow primero');
  return DriveApp.getFolderById(id);
}
function getDateFolder_(date) {
  const it = rootFolder_().getFoldersByName(date);
  return it.hasNext() ? it.next() : null;
}
function dateFolder_(date) {
  const it = rootFolder_().getFoldersByName(date);
  return it.hasNext() ? it.next() : rootFolder_().createFolder(date);
}
function validDate_(s) {
  const v = String(s || '');
  if (!/^\d{4}-\d{2}-\d{2}$/.test(v)) throw new Error('Fecha no válida');
  const d = new Date(v + 'T00:00:00Z');
  if (isNaN(d.getTime()) || d.toISOString().slice(0,10) !== v) throw new Error('Fecha no válida');
  return v;
}
function constantTimeEquals_(a,b) {
  a=String(a); b=String(b);
  if (a.length !== b.length) return false;
  let out=0; for (let i=0;i<a.length;i++) out |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return out === 0;
}
function jsonOut_(obj, status) {
  // ContentService responses use JSON; status is kept in the payload because web apps standardize HTTP responses.
  if (status) obj.http_status = status;
  return ContentService.createTextOutput(JSON.stringify(obj)).setMimeType(ContentService.MimeType.JSON);
}
