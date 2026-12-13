'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
const {movePurchasesToDeleted,restoreDeletedPurchases}=require('../modules/procurement');

test('bulk delete moves complete purchases to a recoverable Owner recycle bin',()=>{
  const store={
    pos:{
      'PO-0001':{id:'PO-0001',vendor:'ONE',billNo:'B1',status:'posted',lines:[{sku:'SKU-1',photoUrl:'/one.jpg'}],workflow:{activity:[{type:'posted'}]}},
      'PO-0002':{id:'PO-0002',vendor:'TWO',billNo:'B2',status:'received',lines:[{sku:'SKU-2'}]},
      'PO-0003':{id:'PO-0003',vendor:'THREE',lines:[]}
    },
    purchaseNotifications:[{id:'N1',poId:'PO-0001'},{id:'N2',poId:'PO-0003'}]
  };
  const moved=movePurchasesToDeleted(store,['PO-0001','PO-0002','PO-0001'],'owner-user');
  assert.deepEqual(moved.map(item=>item.poId),['PO-0001','PO-0002']);
  assert.deepEqual(Object.keys(store.pos),['PO-0003']);
  assert.equal(store.deletedPurchases['PO-0001'].po.lines[0].photoUrl,'/one.jpg');
  assert.deepEqual(store.deletedPurchases['PO-0001'].po.workflow.activity,[{type:'posted'}]);
  assert.deepEqual(store.deletedPurchases['PO-0001'].notifications.map(item=>item.id),['N1']);
  assert.deepEqual(store.purchaseNotifications.map(item=>item.id),['N2']);
  assert.equal(store.purchaseDeletionLog.at(-1).recoverable,true);
});

test('restore returns multiple POs and their notifications to the active store',()=>{
  const store={pos:{},purchaseNotifications:[],deletedPurchases:{
    'PO-0001':{po:{id:'PO-0001',lines:[{sku:'SKU-1'}]},deletedAt:'earlier',deletedBy:'owner',notifications:[{id:'N1',poId:'PO-0001'}]},
    'PO-0002':{po:{id:'PO-0002',lines:[{sku:'SKU-2'}]},deletedAt:'earlier',deletedBy:'owner',notifications:[]}
  }};
  const restored=restoreDeletedPurchases(store,['PO-0001','PO-0002'],'owner-user');
  assert.deepEqual(restored.map(item=>item.poId),['PO-0001','PO-0002']);
  assert.deepEqual(Object.keys(store.pos).sort(),['PO-0001','PO-0002']);
  assert.deepEqual(store.purchaseNotifications.map(item=>item.id),['N1']);
  assert.deepEqual(store.deletedPurchases,{});
  assert.equal(store.purchaseRestoreLog.at(-1).restoredBy,'owner-user');
});

test('bulk delete and restore validate every PO before changing any record',()=>{
  const store={pos:{'PO-0001':{id:'PO-0001'}},deletedPurchases:{}};
  assert.throws(()=>movePurchasesToDeleted(store,['PO-0001','PO-MISSING'],'owner'),/not found/);
  assert.ok(store.pos['PO-0001']);
  assert.deepEqual(store.deletedPurchases,{});
  store.deletedPurchases['PO-0002']={po:{id:'PO-0002'}};
  store.pos['PO-0002']={id:'PO-0002',newer:true};
  assert.throws(()=>restoreDeletedPurchases(store,['PO-0002'],'owner'),/active purchase already uses/);
  assert.equal(store.deletedPurchases['PO-0002'].po.id,'PO-0002');
});

test('Owner UI supports multi-select delete, Deleted purchases, restore, and full-detail search',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','procurement.html'),'utf8');
  const source=fs.readFileSync(path.join(__dirname,'..','modules','procurement.js'),'utf8');
  assert.match(html,/Move selected to Deleted purchases/);
  assert.match(html,/Deleted purchases.*\('\+deletedPurchases\.length\+'\)/s);
  assert.match(html,/Restore selected/);
  assert.match(html,/\/api\/procurement\/deleted-purchases\/delete/);
  assert.match(html,/\/api\/procurement\/deleted-purchases\/restore/);
  assert.match(html,/Search within '\+esc\(po\.id\)/);
  assert.match(html,/Product, SKU, amount, colour, size/);
  assert.match(html,/JSON\.stringify\(po\)/);
  assert.match(source,/Only the Owner can delete purchases/);
  assert.match(source,/Only the Owner can restore purchases/);
});
