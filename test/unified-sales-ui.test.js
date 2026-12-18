const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const path=require('node:path');
const source=fs.readFileSync(path.join(__dirname,'../public/sales-orders.js'),'utf8');
function harness(){
 const nodes=new Map(),node=id=>{if(!nodes.has(id))nodes.set(id,{value:'',innerHTML:'',textContent:'',hidden:false,dataset:{},setAttribute(){},addEventListener(){}});return nodes.get(id);};
 const context={console,URL,Intl,Date,Map,Set,encodeURIComponent,document:{getElementById:node,querySelector:()=>node('tabs'),querySelectorAll:()=>[]},window:{SalesLedger:{renderData(...args){context.renderArgs=args;}}},FormData:class{constructor(form){return Object.entries(form.values);}},fetch:async(...args)=>{context.requests.push(args);return{ok:true,json:async()=>({success:true,dispatch:{remarks:'saved'}})}},requests:[]};
 vm.createContext(context);
 vm.runInContext(source.slice(0,source.indexOf("$('financeSync').onclick="))+`\n globalThis.ui={contact,details,batchDetails,filteredDay,render,saveDispatch,summary,focusedDetails,settlementLabel,products,open(id,kind){activePanel={id:String(id),kind};},seed(data){integrated=data;orders=data.orders;dailyVerification=data.dailyVerification;batches=new Map(data.paymentBatches.map(b=>[b.id,b]));},view(name){activeView=name;renderView();},visible(ids){visibleIds=new Set(ids);}};})();`,context);
 return{...context,node,context};
}
function order(id){return{id,name:'#'+id,createdAt:'2026-12-17T07:00:00Z',customer:{name:'<Alice>',phone:'+91 9999999999',email:'alice@example.com'},shipAddress:{address1:'Test street'},channel:'Website',currency:'INR',total:100,received:100,balance:0,refunded:0,paymentType:'Prepaid',paymentMethods:['Paytm'],lineItems:[{title:'Shirt',qty:1}],shipments:[{courier:'Blue Dart',awb:'123'}],dispatch:{},payments:[],moneyJourney:[],remittanceEvidence:[]};}
function data(){return{orders:[order('1'),order('2')],paymentBatches:[],dailyVerification:[{date:'2026-12-17',orderIds:['1','2'],orderCount:2,totalSales:200,paymentVerified:200,providerDeductions:2,groups:[{key:'channel_Website',label:'Website',orderIds:['1','2'],orderCount:2,totalSales:200}]}],salesLedger:{reviews:[{orderId:'1',sale:100,paymentVerified:100,providerDeductions:2,reconciled:true},{orderId:'2',sale:100,paymentVerified:100,providerDeductions:0,reconciled:false}]}};}
test('every order expansion includes safe customer contacts, shipments and dispatch without a popup',()=>{const h=harness();h.ui.seed(data());const html=h.ui.details(order('1'));assert.match(html,/mailto:alice%40example.com/);assert.match(html,/tel:\+919999999999/);assert.match(html,/&lt;Alice&gt;/);assert.match(html,/Blue Dart/);assert.match(html,/dispatch-form/);assert.equal(h.ui.contact('','tel'),'Not available');assert.doesNotMatch(h.ui.contact('javascript:alert(1)','tel'),/href=/);assert.doesNotMatch(source,/batchDialog/);assert.match(source,/\$\('productZoom'\)\.showModal\(\)/);});
test('common filters recalculate daily totals and nested groups from the same selected orders',()=>{const h=harness();h.ui.seed(data());h.node('search').value='alice@example.com';h.node('attention').value='reconciled';h.ui.render();const html=h.node('rows').innerHTML;assert.match(html,/#1/);assert.doesNotMatch(html,/#2/);const day=h.ui.filteredDay(data().dailyVerification[0]);assert.equal(day.orderCount,1);assert.equal(day.totalSales,100);assert.equal(day.providerDeductions,2);assert.equal(day.groups[0].totalSales,100);assert.equal(day.groups[0].orderCount,1);h.ui.view('settlements');assert.deepEqual([...h.context.renderArgs[3].ids],['1']);assert.equal(h.context.renderArgs[3].status,'reconciled');assert.equal(h.node('ordersView').hidden,true);assert.equal(h.node('settlementView').hidden,false);});
test('dispatch save uses only the existing dispatch endpoint and leaves financial records untouched',async()=>{const h=harness();h.ui.seed(data());const button={},result={},form={dataset:{order:'1',dirty:'true'},values:{courier:'Blue Dart',packingStatus:'packed',deliveredAt:'',dueAmount:'',remarks:'saved'},querySelector:s=>s==='button[type=submit]'?button:result};await h.ui.saveDispatch({preventDefault(){},target:{closest:()=>form}});assert.equal(h.context.requests.length,1);assert.equal(h.context.requests[0][0],'/api/orders-ledger/1/dispatch');const body=JSON.parse(h.context.requests[0][1].body);assert.equal(body.courier,'Blue Dart');assert.equal('dueAmount' in body,false);assert.equal('deliveredAt' in body,false);assert.equal(result.textContent,'Dispatch saved.');assert.equal(form.dataset.dirty,'');});

test('unlinked batch payments keep their identifiers and bank proof visible inline',()=>{const h=harness(),d=data();d.paymentBatches=[{id:'PB1',status:'Pending',gross:100,net:98,fees:2,otherDeductions:0,sourcePayoutIds:[],payments:[{transactionId:'TX-UNLINKED',amount:100,fees:2,net:98,linkStatus:'Unlinked'}],bankEvidence:[{account:'Axis 3448',amount:98,transactionId:'BANK1'}]}];h.ui.seed(d);const html=h.ui.batchDetails('PB1');assert.match(html,/TX-UNLINKED/);assert.match(html,/Unlinked/);assert.match(html,/BANK1/);assert.match(html,/<details/);});


test('compact row separates fourteen fields, preserves unknown amounts and makes POS shipping conditional',()=>{
 const h=harness();h.ui.seed(data());const o={...order('1'),channel:'POS',shipments:[],orderStatus:'fulfilled',received:null,balance:null};
 const html=h.ui.summary(o);assert.equal((html.match(/<td[ >]/g)||[]).length,14);assert.match(html,/N\/A/);assert.match(html,/Completed/);assert.match(html,/Unknown/);assert.doesNotMatch(html,/₹0\.00/);assert.doesNotMatch(html,/No shipment recorded/);
 o.shipments=[{courier:'Blue Dart',awb:'123'}];o.deliveryStatus='In transit';assert.match(h.ui.summary(o),/In transit/);assert.doesNotMatch(h.ui.summary(o),/N\/A/);
});
test('only the selected section expands and switching orders closes the previous section',()=>{
 const h=harness();h.ui.seed(data());h.ui.open('1','products');let html=h.ui.summary(order('1'));assert.match(html,/Products · #1/);assert.doesNotMatch(html,/Customer payments<|Where the money is|dispatch-form/);
 assert.doesNotMatch(h.ui.summary(order('2')),/focused-detail/);h.ui.open('2','settlement');assert.doesNotMatch(h.ui.summary(order('1')),/focused-detail/);assert.match(h.ui.summary(order('2')),/Settlement · #2/);
});
test('every purchased product is rendered with safe, individually zoomable photos',()=>{
 const h=harness(),o=order('1');o.lineItems=[{title:'Shirt <red>',variantTitle:'XL',qty:2,image:'https://cdn.shopify.com/red.jpg'},{title:'Trousers',qty:1,image:'javascript:alert(1)'}];
 const html=h.ui.products(o);assert.equal((html.match(/class="product"/g)||[]).length,2);assert.match(html,/data-image="https:\/\/cdn.shopify.com\/red.jpg"/);assert.match(html,/Shirt &lt;red&gt;/);assert.match(html,/Qty 2/);assert.match(html,/Trousers/);assert.doesNotMatch(html,/javascript:/);
});
test('settlement detail shows its source blocker without opening products or customer details',()=>{
 const h=harness(),o=order('2');h.ui.seed(data());o.paymentEvidenceNote='The imported Paytm payment report ends 2026-12-06. A later Paytm report is needed.';
 assert.equal(h.ui.settlementLabel(o),'Report missing');const html=h.ui.focusedDetails(o,'settlement');assert.match(html,/2026-12-06/);assert.doesNotMatch(html,/Test street|class="product"|dispatch-form/);
 assert.match(h.ui.focusedDetails(o,'customer'),/tel:\+919999999999/);
});


test('paid Shopify status without receipt evidence stays unknown, while confirmed unpaid orders show zero',()=>{
 const h=harness();h.ui.seed(data());const o={...order('2'),financialStatus:'paid',received:0,balance:100,payments:[]};
 let html=h.ui.summary(o);assert.match(html,/Customer payments for #2: Unknown/);assert.doesNotMatch(html,/Customer payments for #2: ₹0\.00/);
 o.financialStatus='pending';html=h.ui.summary(o);assert.match(html,/Customer payments for #2: ₹0\.00/);
});
