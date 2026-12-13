'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
const {permanentlyDeletePo}=require('../modules/procurement');

test('permanent PO deletion requires the exact PO number and removes only that purchase record',()=>{
 const po={id:'PO-0099',vendor:'Test Vendor',billNo:'B-99',status:'posted',lines:[{sku:'KEEP-EXTERNAL'}]};
 const store={pos:{'PO-0099':po,'PO-0100':{id:'PO-0100'}},purchaseNotifications:[{id:'N1',poId:'PO-0099'},{id:'N2',poId:'PO-0100'}],externalAccounting:{keep:true}};
 assert.throws(()=>permanentlyDeletePo(store,'PO-0099','owner','PO-0009'),/exact PO number/);
 assert.equal(store.pos['PO-0099'],po);
 const audit=permanentlyDeletePo(store,'PO-0099','owner-user','PO-0099');
 assert.equal(store.pos['PO-0099'],undefined);
 assert.ok(store.pos['PO-0100']);
 assert.deepEqual(store.purchaseNotifications.map(item=>item.id),['N2']);
 assert.deepEqual(store.externalAccounting,{keep:true});
 assert.deepEqual(audit,{poId:'PO-0099',vendor:'Test Vendor',billNo:'B-99',status:'posted',lineCount:1,deletedAt:audit.deletedAt,deletedBy:'owner-user'});
 assert.equal(store.purchaseDeletionLog.at(-1).poId,'PO-0099');
});

test('Owner-only permanent-delete control is available for every PO status and requires typed confirmation',()=>{
 const html=fs.readFileSync(path.join(__dirname,'..','public','procurement.html'),'utf8');
 const source=fs.readFileSync(path.join(__dirname,'..','modules','procurement.js'),'utf8');
 assert.match(html,/if\(isOwnerUser\(\)\) actionButtons\+=.*hardDeletePoBtn/);
 assert.match(html,/Type '\+po\.id\+' to confirm/);
 assert.match(html,/confirmPoId:po\.id/);
 assert.match(source,/router\.delete\('\/api\/procurement\/pos\/:id\/permanent'/);
 assert.match(source,/if \(!isOwner\(req\)\) return res\.status\(403\)/);
 assert.match(source,/req\.body && req\.body\.confirmPoId/);
});
