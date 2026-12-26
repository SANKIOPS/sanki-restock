'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const source=require.resolve('../modules/rental-source.json');require.cache[source]={id:source,filename:source,loaded:true,exports:{id:'SYNTHETIC-OWN-TRANSFER',rows:[]}};
const temp=fs.mkdtempSync(path.join(os.tmpdir(),'own-transfer-workflow-'));process.env.DATA_PATH=path.join(temp,'data.json');
const file=path.join(temp,'expenses.json');fs.writeFileSync(file,JSON.stringify({expenses:{},receipts:[],receivables:{},oneTimeMigrations:{}}));
const {router}=require('../modules/expenses'),read=()=>JSON.parse(fs.readFileSync(file,'utf8')),clone=x=>JSON.parse(JSON.stringify(x));
let baseline,seq=0;const date='2097-08-23',account='IndusInd Bank 7883',other='ICICI Bank 0993';
function dispatch(route,body={},options={}){return new Promise((resolve,reject)=>{let status=200,ended=false;const finish=body=>{if(!ended){ended=true;resolve({status,body});}},headers={};const req={method:options.method||'POST',path:route,url:route,originalUrl:route,baseUrl:'',body,query:options.query||{},params:{},headers:{'user-agent':'Synthetic own-transfer workflow'},get(name){return this.headers[name]||'';},user:{role:options.role||'owner',roles:[options.role||'owner'],username:options.username||'synthetic-owner',permissions:options.permissions||{}}},res={statusCode:200,headersSent:false,status(n){status=n;this.statusCode=n;return this;},setHeader(k,v){headers[k]=v;},getHeader(k){return headers[k];},removeHeader(k){delete headers[k];},json(b){this.headersSent=true;finish(b);return this;},send(b){finish(b);return this;},end(b){finish(b);return this;}};router.handle(req,res,error=>error?reject(error):finish(undefined));});}
test.before(async()=>{assert.equal((await dispatch('/api/expenses/config',{}, {method:'GET'})).status,200);baseline=read();});
test.after(()=>fs.rmSync(temp,{recursive:true,force:true}));
function seed(incoming=false,options={}){const id='BRD-OWN-WORKFLOW-'+(++seq),debit=incoming?0:1000,credit=incoming?1000:0,opening=10000;const draft={id,nature:'SAMAST',account,transactions:[{date,debit,credit,balance:opening+credit-debit,reference:'890000'+String(seq).padStart(6,'0'),description:'Verified transfer between own accounts'}],summary:{from:date,to:date,openingBalance:opening,closingBalance:opening+credit-debit,totalDebits:debit,totalCredits:credit,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',createdBy:'synthetic-owner',createdAt:date+'T10:00:00Z',expiresAt:'2099-01-01T00:00:00Z',...options};const store={...clone(baseline),expenses:{},transfers:[],receipts:[],adjustments:[],reconciliationExpenses:[],bankTruthMovements:[],bankStatements:{},bankReconciliationDrafts:{[id]:draft},bankReconciliationApprovals:{},bankDateOverrides:{},bankReconciliationLinks:{},openingBalances:{},openingBalancesByNature:{PERSONAL:{[account]:opening,[other]:0}},physicalBankOpeningBalances:{[account]:opening},auditLog:[],auditSeq:0,transferSeq:0,adjSeq:0};fs.writeFileSync(file,JSON.stringify(store));return draft;}
function body(draft,extra={}){return{draftId:draft.id,rowId:'bank-0',action:'create_internal_transfer',ownAccountTransfer:true,otherNature:'PERSONAL',otherAccount:other,principalAmount:1000,chargeAmount:0,reason:'Verified own-account bank transfer',...extra};}
test('Owner can finalize a registry-derived PERSONAL internal transfer once, with no expense offset',async()=>{const d=seed();const reviewed=await dispatch('/api/expenses/bank-statements/resolve',body(d));assert.equal(reviewed.status,200,JSON.stringify(reviewed.body));assert.equal(reviewed.body.balanceDifference,0);assert.equal(read().transfers.length,0);const finalized=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id});assert.equal(finalized.status,200,JSON.stringify(finalized.body));const saved=read();assert.equal(saved.transfers.length,1);assert.equal(saved.transfers[0].fromNature,'PERSONAL');assert.equal(saved.transfers[0].toNature,'PERSONAL');assert.equal(saved.transfers[0].amount,1000);assert.equal(saved.reconciliationExpenses.filter(e=>e.date===date).length,0);assert.equal(saved.receipts.length,0);assert.ok(saved.transfers[0].ownAccountTransfer);const second=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id});assert.ok(second.status>=400);assert.equal(read().transfers.length,1);});
test('incoming own-account creation derives PERSONAL, links its exact source and finalizes without another transfer',async()=>{const d=seed(true);const incoming=await dispatch('/api/expenses/bank-statements/create-incoming',{draftId:d.id,rowId:'bank-0',sourceKind:'internal',ownAccountTransfer:true,fromNature:'PERSONAL',fromAccount:other,note:'Verified transfer between own personal accounts'});assert.equal(incoming.status,200,JSON.stringify(incoming.body));assert.equal(read().transfers.length,1);assert.equal(read().transfers[0].toNature,'PERSONAL');const finalized=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id});assert.equal(finalized.status,200,JSON.stringify(finalized.body));assert.equal(read().transfers.length,1);assert.equal(read().receipts.length,0);assert.equal(read().reconciliationExpenses.filter(e=>e.date===date).length,0);});
test('manual own-account selection binds registry identities and rejects a same physical account under another entity',async()=>{seed();const base={ownAccountTransfer:true,fromNature:'SANKI',fromAccount:'Axis Bank 3448',toNature:'PERSONAL',toAccount:account,amount:100,date,proof:'/synthetic-proof.jpg',note:'Verified own funds movement'};const made=await dispatch('/api/expenses/transfers',base);assert.equal(made.status,200,JSON.stringify(made.body));assert.equal(made.body.transfer.classification,'owner_withdrawal');assert.ok(made.body.transfer.ownAccountSelection);const before=read().transfers.length;for(const patch of [{toNature:'SAMAST'},{fromNature:'PERSONAL',fromAccount:account,toNature:'SAMAST',toAccount:account},{toAccount:'Unknown Personal 6666'}]){const denied=await dispatch('/api/expenses/transfers',{...base,...patch});assert.ok(denied.status>=400,JSON.stringify(denied));assert.equal(read().transfers.length,before);}});
test('Owner own-account reconciliation supports authorized business-to-business routes and Prashant can review transfers between the approved banks',async()=>{const business='Tiana Traders IndusInd 0437',d=seed(false,{nature:'SANKI',account:business});const store=read();store.openingBalances={[business]:10000};fs.writeFileSync(file,JSON.stringify(store));const resolved=await dispatch('/api/expenses/bank-statements/resolve',body(d,{otherNature:'SAMAST',otherAccount:'Kirti Nagar Cash',classification:'inter_entity_loan'}));assert.equal(resolved.status,200,JSON.stringify(resolved.body));const finalized=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id});assert.equal(finalized.status,200,JSON.stringify(finalized.body));assert.equal(read().transfers[0].classification,'inter_entity_loan');const p=seed();const reviewed=await dispatch('/api/expenses/bank-statements/resolve',body(p),{role:'admin',username:'prashant'});assert.equal(reviewed.status,200,reviewed.body.error);assert.equal(read().transfers.length,0);});
test('authoritative manual SAMAST attribution survives own-account finalization and cannot be silently changed after review',async()=>{const manual={nature:'SAMAST',source:'manual',reason:'Confirmed business ownership',by:'synthetic-owner',at:date+'T09:00:00Z'},d=seed(false,{transactionOwnership:{'bank-0':manual}});const reviewed=await dispatch('/api/expenses/bank-statements/resolve',body(d));assert.equal(reviewed.status,200,JSON.stringify(reviewed.body));assert.equal(read().bankReconciliationDrafts[d.id].resolutions['bank-0'].postingNature,'SAMAST');const finalized=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id});assert.equal(finalized.status,200,JSON.stringify(finalized.body));assert.equal(read().transfers[0].fromNature,'SAMAST');assert.equal(read().transfers[0].toNature,'PERSONAL');assert.equal(read().transfers[0].classification,'owner_withdrawal');const changed=seed(false,{transactionOwnership:{'bank-0':manual}});assert.equal((await dispatch('/api/expenses/bank-statements/resolve',body(changed))).status,200);const store=read();store.bankReconciliationDrafts[changed.id].transactionOwnership['bank-0'].reason='Changed authoritative evidence';fs.writeFileSync(file,JSON.stringify(store));const before=fs.readFileSync(file,'utf8'),rejected=await dispatch('/api/expenses/bank-statements/finalize',{draftId:changed.id});assert.equal(rejected.status,409);assert.equal(fs.readFileSync(file,'utf8'),before);});
test('incoming transfer selection metadata is revalidated independently of registry-inference metadata',async()=>{const d=seed(true);const made=await dispatch('/api/expenses/bank-statements/create-incoming',{draftId:d.id,rowId:'bank-0',sourceKind:'internal',ownAccountTransfer:true,fromNature:'PERSONAL',fromAccount:other,note:'Verified own personal incoming transfer'});assert.equal(made.status,200);const store=read();store.transfers[0].ownAccountSelection={...store.transfers[0].ownAccountSelection,fromAccount:'ICICI Bank 0992'};fs.writeFileSync(file,JSON.stringify(store));const before=fs.readFileSync(file,'utf8'),finalized=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id});assert.equal(finalized.status,409);assert.match(finalized.body.error,/recorded selection|own-account/i);assert.equal(fs.readFileSync(file,'utf8'),before);});
test('new reference-verified financial sources block an already staged own-transfer rather than being ignored',async()=>{const d=seed();assert.equal((await dispatch('/api/expenses/bank-statements/resolve',body(d))).status,200);const store=read();store.expenses['EX-NEW-SOURCE']={id:'EX-NEW-SOURCE',nature:'PERSONAL',date,amount:1000,status:'paid',paidAmount:1000,approvedAt:date,vendor:'Synthetic existing source',particulars:'Separate logged bill',ledger:'Shopping',payments:[{id:'PAY-001',date,amount:1000,account,bankReference:d.transactions[0].reference}],reimbursementPayments:[]};fs.writeFileSync(file,JSON.stringify(store));const before=fs.readFileSync(file,'utf8'),finalized=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id});assert.equal(finalized.status,409);assert.equal(fs.readFileSync(file,'utf8'),before);assert.equal(read().transfers.length,0);});
test('finalization submission rechecks current personal-account permission rather than trusting a retained own-mode flag',async()=>{const d=seed(),actor={role:'admin',username:'prashant',permissions:{personalAccounting:true}};assert.equal((await dispatch('/api/expenses/bank-statements/resolve',body(d,{otherAccount:'Gagan Personal Cash'}),actor)).status,200);const before=fs.readFileSync(file,'utf8'),submitted=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id},{role:'admin',username:'prashant'});assert.equal(submitted.status,409);assert.match(submitted.body.error,/current account permissions/i);assert.equal(fs.readFileSync(file,'utf8'),before);assert.deepEqual(read().bankReconciliationApprovals,{});});

test('active registered cash ledgers work in manual transfers with an exact delegated withdrawal', async () => {
  seed();
  const store = read();
  const fromAccount = 'Cash New', toAccount = 'Gagan Sir Personal Cash New';
  store.accountLedgers = {
    'ACL-0001': { id: 'ACL-0001', name: fromAccount, nature: 'SANKI', type: 'cash', active: true, teamAccess: true },
    'ACL-0002': { id: 'ACL-0002', name: toAccount, nature: 'PERSONAL', type: 'cash', active: true, teamAccess: true }
  };
  fs.writeFileSync(file, JSON.stringify(store));
  const prashant = { role: 'accounting', username: 'prashant', permissions: { businessAccounting: true } };
  const config = actor => dispatch('/api/expenses/config', {}, { ...actor, method: 'GET' });
  const transfer = { fromAccount, toAccount, fromNature: 'SANKI', toNature: 'PERSONAL',
    classification: 'owner_withdrawal', amount: 100, date, note: 'Synthetic cash handover', proof: '/synthetic-proof.jpg' };
  const save = (values, actor) => dispatch('/api/expenses/transfers', { ...transfer, ...values }, actor);

  const owner = (await config()).body;
  for (const name of [fromAccount, toAccount]) assert.ok(owner.manualOwnTransferAccounts.some(item => item.account === name));
  const staff = (await config(prashant)).body;
  assert.ok(staff.manualOwnTransferAccounts.some(item => item.account === fromAccount));
  assert.ok(!staff.manualOwnTransferAccounts.some(item => item.account === toAccount));
  assert.equal(staff.delegatedCashWithdrawalRoute.toAccount, toAccount);
  assert.deepEqual(staff.ledgerAccountsByNature.PERSONAL, []);
  assert.equal((await dispatch('/api/expenses/account-ledger', {}, {
    ...prashant, method: 'GET', query: { nature: 'PERSONAL', account: toAccount }
  })).status, 403);
  assert.equal((await save({ ownAccountTransfer: true }, { ...prashant, permissions: {} })).status, 403);
  assert.equal((await save({ ownAccountTransfer: true }, { ...prashant, username: 'different-approver' })).status, 403);
  for (const patch of [{ fromAccount: 'Counter Cash' }, { toAccount: 'Gagan Personal Cash' },
    { fromAccount: toAccount, toAccount: fromAccount, fromNature: 'PERSONAL', toNature: 'SANKI' }]) {
    assert.equal((await save({ ...patch, ownAccountTransfer: true }, prashant)).status, 403);
  }
  assert.equal((await save({ note: '' }, prashant)).status, 400);
  assert.equal((await save({ proof: '' }, prashant)).status, 400);
  const posted = await save({ ownAccountTransfer: true }, prashant);
  assert.equal(posted.status, 200, JSON.stringify(posted.body));
  assert.equal(posted.body.transfer.classification, 'owner_withdrawal');
  assert.equal(posted.body.transfer.toNature, 'PERSONAL');
  assert.equal((await save({}, prashant)).status, 200);
  assert.equal((await save({ ownAccountTransfer: true }, {})).status, 200);
  const latest = read();
  assert.equal(latest.transfers.length, 3);
  assert.deepEqual(latest.expenses, {});
  latest.accountLedgers['ACL-0002'].teamAccess = false;
  fs.writeFileSync(file, JSON.stringify(latest));
  assert.equal((await config(prashant)).body.delegatedCashWithdrawalRoute, null);
  assert.equal((await save({}, prashant)).status, 403);
  latest.accountLedgers['ACL-0002'].active = false;
  fs.writeFileSync(file, JSON.stringify(latest));
  assert.ok(!(await config()).body.manualOwnTransferAccounts.some(item => item.account === toAccount));
  assert.equal((await save({ ownAccountTransfer: true }, {})).status, 403);
  assert.equal(read().transfers.length, 3);
});

test('Prashant can transfer between approved bank and business ledgers without opening other private ledgers', async () => {
  seed();
  const actor = { role: 'admin', username: 'prashant' };
  const accounts = (await dispatch('/api/expenses/config', {}, { ...actor, method: 'GET' })).body;
  for (const name of ['IndusInd Bank 7883', 'ICICI Bank 0992', 'ICICI Bank 0993', 'Kirti Nagar Cash']) {
    assert.equal(accounts.manualOwnTransferAccounts.filter(item => item.account === name).length, 1, name);
  }
  const payload = { ownAccountTransfer: true, fromNature: 'PERSONAL', fromAccount: 'ICICI Bank 0992',
    toNature: 'SAMAST', toAccount: 'Kirti Nagar Cash', amount: 750, date, note: 'Cash moved for VARDHAN', proof: '/synthetic-proof.jpg' };
  const recorded = await dispatch('/api/expenses/transfers', payload, actor);
  assert.equal(recorded.status, 200, recorded.body.error);
  assert.equal(recorded.body.transfer.classification, 'owner_contribution');
  const refused = await dispatch('/api/expenses/transfers', { ...payload, toNature: 'PERSONAL', toAccount: 'Namita 5464' }, actor);
  assert.equal(refused.status, 403, refused.body.error);
  assert.equal(read().transfers.length, 1);
});

test('an ICICI statement can stage and finalize an account transfer in each existing bank book', async () => {
  for (const bank of ['ICICI Bank 0992', 'ICICI Bank 0993']) {
    for (const nature of ['PERSONAL', 'SAMAST']) {
      const d = seed(false, { account: bank, nature }), store = read();
      store.openingBalancesByNature[nature] = { [bank]: 10000 };
      fs.writeFileSync(file, JSON.stringify(store));
      const reviewed = await dispatch('/api/expenses/bank-statements/resolve',
        body(d, { otherNature: 'SANKI', otherAccount: 'Axis Bank 3448' }), { role: 'admin', username: 'prashant' });
      assert.equal(reviewed.status, 200, reviewed.body.error);
      assert.equal(read().transfers.length, 0);
      const final = await dispatch('/api/expenses/bank-statements/finalize', { draftId: d.id });
      assert.equal(final.status, 200, final.body.error);
      const saved = read();
      assert.deepEqual(saved.transfers.map(t => [t.fromAccount, t.fromNature, t.toAccount, t.amount]), [[bank, nature, 'Axis Bank 3448', 1000]]);
      assert.deepEqual(saved.expenses, {});
    }
  }
});

test('an exact bank business entity correction preserves the reviewed match and survives finalization', async () => {
  const draft = seed(), store = read(), source = {
    id: 'TR-00127', date, fromNature: 'PERSONAL', toNature: 'SANKI', nature: 'PERSONAL',
    fromAccount: account, toAccount: 'Axis Bank 3448', amount: 1000, classification: 'owner_contribution',
    bankReference: draft.transactions[0].reference, note: 'Verified transfer'
  };
  store.transfers.push(source);
  fs.writeFileSync(file, JSON.stringify(store));
  const get = () => dispatch('/api/expenses/bank-statements', {}, { method: 'GET', query: { nature: 'SAMAST', account } });
  const beforeView = (await get()).body.draft;
  assert.equal(beforeView.rows.find(row => row.id === 'bank-0').app.id, source.id);
  const before = read();
  const route = '/api/expenses/bank-statements/set-business-entity';
  const body = { account, nature: 'SAMAST', targetNature: 'SANKI', reason: 'Verified original reporting entity', items: [{ draftId: draft.id, rowId: 'bank-0' }] };
  const preview = await dispatch(route, { ...body, dryRun: true }, { role: 'admin', username: 'prashant' });
  assert.equal(preview.status, 200, preview.body.error);
  assert.deepEqual(preview.body.changes[0].linkedRecordIds, [source.id]);
  assert.deepEqual(read(), before);
  const stale = await dispatch(route, { ...body, targetNature: 'SAMAST', dryRun: false, fingerprint: preview.body.fingerprint });
  assert.equal(stale.status, 409);
  const saved = await dispatch(route, { ...body, dryRun: false, fingerprint: preview.body.fingerprint });
  assert.equal(saved.status, 200, saved.body.error);
  const after = read();
  for (const field of ['transfers', 'bankStatements', 'bankReconciliationDrafts', 'bankReconciliationApprovals', 'expenses', 'adjustments']) {
    assert.deepEqual(after[field], before[field], field);
  }
  assert.equal(after.auditLog.at(-1).action, 'BANK_BUSINESS_ENTITY_CHANGED');
  const afterView = (await get()).body.draft, row = afterView.rows.find(row => row.id === 'bank-0');
  assert.deepEqual([row.bankAttribution.businessNature, row.bankAttribution.bankNature], ['SANKI', 'PERSONAL']);
  assert.equal(row.app.id, source.id);
  assert.equal(afterView.ledgerClosing, beforeView.ledgerClosing);
  assert.equal(afterView.bankClosing, beforeView.bankClosing);
  assert.equal(afterView.balanceDifference, beforeView.balanceDifference);
  const finalized = await dispatch('/api/expenses/bank-statements/finalize', { draftId: draft.id });
  assert.equal(finalized.status, 200, finalized.body.error);
  const record = read().bankStatements[account].imports.at(-1);
  const history = await dispatch('/api/expenses/bank-statements/history/' + record.id, {}, { method: 'GET', query: { account, nature: 'SAMAST' } });
  assert.equal(history.status, 200, history.body.error);
  const historical = history.body.record.reconciliationRows.find(row => row.id === 'bank-0');
  assert.deepEqual([historical.bankAttribution.businessNature, historical.bankAttribution.bankNature], ['SANKI', 'PERSONAL']);
  assert.deepEqual(historical.linkedRecordIds, [source.id]);
});

for(const reportingEntity of [false,true]) test('a shared-bank receipt and staged own transfer complete Owner approval and history: reporting entity '+reportingEntity, async()=>{
  const d=seed(),s=read(),draft=s.bankReconciliationDrafts[d.id];
  draft.transactions.push({date,credit:2000,debit:0,balance:11000,reference:'990001234567',description:'External refund received'});
  Object.assign(draft.summary,{closingBalance:11000,totalCredits:2000});
  fs.writeFileSync(file,JSON.stringify(s));
  if(reportingEntity){
    const bulk={draftId:d.id,account,nature:'SAMAST',rowIds:['bank-1'],targetNature:'SAMAST',reason:'Confirmed reporting entity',dryRun:true};
    const preview=await dispatch('/api/expenses/bank-statements/assign-entity-bulk',bulk);assert.equal(preview.status,200,JSON.stringify(preview.body));
    const applied=await dispatch('/api/expenses/bank-statements/assign-entity-bulk',{...bulk,dryRun:false,fingerprint:preview.body.fingerprint});assert.equal(applied.status,200,JSON.stringify(applied.body));
  }
  const incoming=await dispatch('/api/expenses/bank-statements/create-incoming',{draftId:d.id,rowId:'bank-1',sourceKind:'external',source:'Synthetic payer',receiptType:'refund',category:'Refund Received',note:'Verified refund'});
  assert.equal(incoming.status,200,JSON.stringify(incoming.body));
  assert.equal((await dispatch('/api/expenses/bank-statements/resolve',body(d))).status,200);
  const requested=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id},{role:'admin',username:'prashant',permissions:{personalAccounting:true}});assert.equal(requested.status,202,JSON.stringify(requested.body));
  const finalized=await dispatch('/api/expenses/bank-statements/finalize',{draftId:d.id,approveRequestId:requested.body.approval.id});
  assert.equal(finalized.status,200,JSON.stringify(finalized.body));
  const saved=read();assert.equal(saved.transfers.length,1);assert.equal(saved.receipts.length,1);
  assert.equal(saved.bankReconciliationApprovals[requested.body.approval.id].status,'approved');
  assert.equal(saved.bankReconciliationDrafts[d.id],undefined);
  assert.equal(saved.bankStatements[account].imports[0].reconciliationRows.length,2);
});
