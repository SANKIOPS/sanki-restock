'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
const {purchaseImageProfile}=require('../modules/purchase-image-review');

test('clicked purchase expands inline into one progressive workflow table',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','procurement.html'),'utf8');
  assert.match(html,/function mountInlinePoDetail\(id,html\)/);
  assert.match(html,/row\.parentNode\.insertBefore\(detailRow,row\.nextSibling\)/);
  assert.match(html,/Complete purchase workflow/);
  assert.match(html,/\(costReviewMode\?'Image':'References'\)/);
  assert.match(html,/<th>Product name<\/th><th>Vendor code<\/th><th>Group<\/th>/);
  assert.match(html,/<th>Ordered<\/th><th>Received<\/th><th>Purchase cost<\/th><th>Weight \/ pc<\/th>/);
  assert.match(html,/<th>Freight \/ pc<\/th><th>Logistics \/ pc<\/th><th>Selling price<\/th><th>Compare at<\/th><th>Calculated landed<\/th><th>Final landed \(Owner\)<\/th>/);
  assert.match(html,/<th>Image status<\/th><th>Barcode · Shopify · activity<\/th>/);
  assert.doesNotMatch(html,/id="costCalculationFold"|id="receivedProductsFold"|<h2>Product images<\/h2>/);
  assert.doesNotMatch(html,/poDetailHost'\)\.scrollIntoView/);
});

test('final landed cost status is explicit and opens the owner cost column',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','procurement.html'),'utf8');
  const source=fs.readFileSync(path.join(__dirname,'..','modules','procurement.js'),'utf8');
  assert.match(source,/if \(po\.status === 'received'\) return 'received_awaiting_weight_submission'/);
  assert.doesNotMatch(source,/allReceivedLinesWeighed && finalLandedCostMissing/);
  assert.match(html,/Final landed cost awaiting Owner/);
  assert.match(html,/class="pill '\+m\[0\]\+' poStatusJump"/);
  assert.match(html,/openPo\(button\.getAttribute\('data-po'\),'final-landed'\)/);
  assert.match(html,/function focusOpenPoSection\(focus\)/);
  assert.match(html,/data-final-landed-input/);
  assert.match(html,/id="approveFinalLandedBtn">Approve final landed costs/);
  assert.match(html,/cost-review-mode/);
  assert.match(html,/Final landed cost approval/);
  assert.match(html,/class="thumb cost-review-thumb"/);
  assert.match(html,/title="Click to zoom"/);
  assert.match(html,/copyAutomatic:false/);
  assert.match(source,/Only the Owner can confirm final landed cost/);
  assert.match(source,/Record purchase approval before submitting weights/);
  assert.match(source,/Purchase approval is missing/);
});

test('Casuals and Funky have separate image defaults and women uppers stay tucked',()=>{
  const casuals=purchaseImageProfile({line:'casuals'},{productType:'Shirt',audience:'Women'});
  const funky=purchaseImageProfile({line:'funky'},{productType:'Top',audience:'Women'});
  assert.deepEqual([casuals.name,casuals.defaults.modelOrigin,casuals.defaults.aesthetic,casuals.defaults.shoes,casuals.defaults.tuck],['SANKI Casuals','International','Limestone estate','Leather loafers','Tucked in']);
  assert.deepEqual([funky.name,funky.defaults.modelOrigin,funky.defaults.aesthetic,funky.defaults.shoes,funky.defaults.tuck],['SANKI Funky','Indian','Streetwear','Minimal white sneakers','Tucked in']);
  assert.equal(funky.defaults.watch,false);
  assert.equal(casuals.defaults.watch,true);
});

test('product group can be corrected line by line and is part of the frozen ordered baseline',()=>{
  const source=fs.readFileSync(path.join(__dirname,'..','modules','procurement.js'),'utf8');
  assert.match(source,/ORDERED_FIELDS = \['qty', 'line'/);
  assert.match(source,/LINE_EDIT_FIELDS = \['designName', 'designCode', 'line'/);
  assert.match(source,/k === 'line' \? normLine\(e\[k\]\)/);
});

test('Admin and Owner receive a separate ordered-versus-received difference report',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','procurement.html'),'utf8');
  assert.match(html,/function poDifferenceReport\(po\)/);
  assert.match(html,/⚠ Arrival differences/);
  assert.match(html,/Ordered \/ desired/);
  assert.match(html,/Actually received/);
  assert.match(html,/Line amount/);
  assert.match(html,/if\(isAdminOrOwnerUser\(\)\)h\+=poDifferenceReport\(po\)/);
  assert.match(html,/reviewed\?'':' open'/);
  assert.match(html,/products changed ·/);
  assert.match(html,/Review required/);
});

test('approval strip exposes missing legacy approvals instead of inferring completed stages',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','procurement.html'),'utf8');
  assert.match(html,/Purchase approval not recorded/);
  assert.match(html,/Weight approval pending/);
  assert.match(html,/Landed cost .*locked/);
  assert.match(html,/Record purchase approval/);
  assert.match(html,/Later approvals are locked/);
});
