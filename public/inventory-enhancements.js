(function(){'use strict';
var page=Number(SankiNavigation.text('page',/^[1-9]\d{0,5}$/,'1')),pageSize=50,stockAt='',stockRequest=0,stockLoading=false,stockTimer,stockQueued=false;
var canCare=false,canCosts=false,canMoveTrousers=false,accessReady=false;
window.sankiInventoryAccess.then(function(access){accessReady=true;canCare=access.care;canCosts=access.owner;canMoveTrousers=access.owner;if(!canCosts&&mode==='attention')mode='all';if(stockAt)render()});
var barcodeHandle='',detailInflight={},pendingProductOpen=null,view=window.SankiInventoryView;
var products=[],legacyMode=SankiNavigation.choice('view',['all','catalogue','owned','soldOut','outOfStock','lowStock','available','cleaning','miscellaneous','other','funky','casuals','display','warehouse','attention'],'all'),activeStore=SankiNavigation.choice('store',['sanki','stockly'],legacyMode==='funky'?'stockly':'sanki'),mode=legacyMode==='funky'||legacyMode==='casuals'?'all':legacyMode,filters={},q=SankiNavigation.text('search',/^[^<>]*$/,''),expandedHandle='',details={},attentionData=null,attentionLoading=false,attentionFilters={articleGroup:'',category:'',productType:'',gender:'',collection:''},attentionSelected=new Set();
var selectedTrousers=new Set(),recentTrouserMoves=new Set(),savingTrouserMoves=false,trouserMoveMessage='';
var sizeFamilyChoice=new Map(),salesCoverage=null,adjustmentCoverage=null,historyRevision="";
var fields={Category:'category','Product type':'productType',Gender:'gender',Collection:'collection',Fit:'fit',Design:'design',Fabric:'fabric',Season:'season',Sleeves:'sleeves'};
var filterKeys={Vendor:'vendor',Colour:'colour',Size:'size',Location:'location','Cost status':'cost_status'};
Object.keys(fields).concat(Object.keys(filterKeys)).forEach(function(label){filters[label]=SankiNavigation.text('filter_'+(fields[label]||filterKeys[label]),/^[^<>]*$/,'');});
document.getElementById('search').value=q;
function esc(v){return String(v==null?'':v).replace(/[&<>"']/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]})}function sum(xs,k){return xs.reduce(function(n,p){return n+(Number(p[k])||0)},0)}
function storeDefinition(key){return key==='stockly'?{key:'stockly',name:'STOCKLY',line:'Funky',collection:'SANKI Funky'}:{key:'sanki',name:'SANKI',line:'Casuals',collection:'SANKI Casuals'}}
function inStore(p,key){return String(p.collection||'')===storeDefinition(key||activeStore).collection}
function storeProducts(){return products.filter(function(p){return inStore(p)})}
function productVendors(p){return Array.from(new Set([].concat(p&&p.vendors||[],[].concat.apply([],((p&&p.variants)||[]).map(function(v){return v.vendors||[]}))).map(function(v){return String(v||'').trim()}).filter(Boolean))).sort()}
function vendorDirectory(){var map={};products.forEach(function(p){productVendors(p).forEach(function(name){var key=name.toLowerCase(),entry=map[key]||(map[key]={name:name,casual:false,funky:false});if(inStore(p,'sanki'))entry.casual=true;if(inStore(p,'stockly'))entry.funky=true})});return Object.keys(map).map(function(key){var entry=map[key];entry.kind=entry.casual&&entry.funky?'Casual + Funky':entry.casual?'Casual':'Funky';return entry}).sort(function(a,b){return a.name.localeCompare(b.name)})}
function vendorKind(name){var key=String(name||'').toLowerCase(),entry=vendorDirectory().find(function(v){return v.name.toLowerCase()===key});return entry?entry.kind:''}
function inMode(p,colour){return(typeof inStore!=='function'||inStore(p))&&view.includes(p,mode,colour)}
function locationMatches(v,value){if(!value)return true;if(value==='Display')return Number(v.displayQty)>0;if(value==='Warehouse')return Number(v.warehouseQty)>0;if(value==='Other location')return Number(v.otherQty)>0;if(value==='Dry cleaning')return Number(v.cleaningQty)>0;if(value==='Not for sale')return Number(v.notForSaleQty)>0;return Number(v.committedQty||0)+Number(v.otherUnavailableQty||0)>0}
function costStatus(v){return Number(v.unitCost)>0?'Cost recorded':'Cost missing'}
function matchingVariants(p,except,stockMode){var colour=except==='Colour'?'':filters.Colour,vendor=String(filters.Vendor||'').trim().toLowerCase();return view.visibleVariants(p,stockMode||mode,colour).filter(function(v){if(except!=='Vendor'&&vendor&&(v.vendors||[]).every(function(name){return String(name).toLowerCase().indexOf(vendor)<0}))return false;if(except!=='Size'&&filters.Size&&String(v.size||'')!==filters.Size)return false;if(except!=='Location'&&filters.Location&&!locationMatches(v,filters.Location))return false;if(except!=='Cost status'&&filters['Cost status']&&costStatus(v)!==filters['Cost status'])return false;return true})}
function audienceLabels(product){
 if(product.sharedTrouserAudience)return ['Women','Men'];
 if(product.trouserMoveId)return ['Women'];
 return [product.gender];
}
function matches(p,except){
 if(barcodeHandle&&p.handle!==barcodeHandle)return false;
 if(!inMode(p,except==='Colour'?'':filters.Colour))return false;
 for(var label in fields){
  if(label===except||!filters[label]||['Vendor','Colour','Size','Location','Cost status'].includes(label))continue;
  var values=label==='Gender'?audienceLabels(p):[String(p[fields[label]]||'')];
  if(!values.includes(filters[label]))return false;
 }
 var vars=matchingVariants(p,except);
 if(!vars.length)return false;
 if(!q)return true;
 var hay=[p.title,p.handle,p.category,p.productType,p.fit,audienceLabels(p).join(' '),p.design,p.fabric,p.collection,p.season,p.sleeves]
  .concat(typeof productVendors==='function'?productVendors(p):(p.vendors||[]))
  .concat(vars.flatMap(function(v){return[v.sku,v.variant,v.size,view.variantColour(v,p),v.price,v.unitCost,v.availableQty,v.totalQty,v.displayQty,v.warehouseQty,v.warehouseRack].concat(v.vendors||[],v.warehouseRacks||[],v.displayRacks||[])}))
  .join(' ').toLowerCase();
 return q.toLowerCase().split(/\s+/).every(function(x){return hay.indexOf(x)>=0});
}
function project(p){
 var vars=matchingVariants(p,'');
 var vendors=Array.from(new Set(vars.flatMap(function(v){return v.vendors||[]}))).sort();
 var stockTotals=view.stockTotals(matchingVariants(p,'','catalogue'));
 var out=Object.assign({},p,{variants:vars,vendors:vendors,stockTotals:stockTotals,hiddenSkuCount:(p.variants||[]).length-vars.length});
 ['displayQty','warehouseQty','otherQty','availableQty','cleaningQty','notForSaleQty','otherUnavailableQty','committedQty','totalQty'].forEach(function(key){
  out[key]=vars.reduce(function(n,v){return n+Number(v[key]||0)},0);
 });
 return out;
}
function selected(){
 return products.filter(function(p){return matches(p,'')}).map(project).sort(view.compareRecordedSales);
}
function variantCount(modeName,predicate,rows){return(rows||storeProducts()).reduce(function(n,p){return n+view.visibleVariants(p,modeName).filter(predicate||function(){return true}).length},0)}
function saleValue(ps){return ps.reduce(function(total,p){return total+(p.variants||[]).reduce(function(n,v){return n+Number(v.availableQty||0)*Number(v.price||0)},0)},0)}
function costValue(ps){return ps.reduce(function(total,p){return total+(p.variants||[]).reduce(function(n,v){return n+Number(v.totalQty||0)*Number(v.unitCost||0)},0)},0)}
function knownMargin(ps){return ps.reduce(function(total,p){return total+(p.variants||[]).reduce(function(n,v){return Number(v.unitCost)>0?n+Number(v.availableQty||0)*(Number(v.price||0)-Number(v.unitCost)):n},0)},0)}
function renderStoreTabs(){var host=document.getElementById('storeTabs');if(!host)return;var definitions=[storeDefinition('sanki'),storeDefinition('stockly')];host.innerHTML=definitions.map(function(def){var rows=products.filter(function(p){return inStore(p,def.key)}),available=sum(rows,'availableQty'),owned=sum(rows,'totalQty');return'<button type="button" class="store-tab '+(activeStore===def.key?'active':'')+'" data-store="'+def.key+'" aria-pressed="'+(activeStore===def.key?'true':'false')+'"><span class="store-tab-name">'+def.name+'</span><span class="store-tab-line">'+def.line+'</span><span class="store-tab-count">'+available.toLocaleString()+' available · '+owned.toLocaleString()+' owned</span></button>'}).join('');[].forEach.call(host.querySelectorAll('[data-store]'),function(button){button.onclick=function(){var next=button.dataset.store;if(next===activeStore)return;cancelProductOpen();activeStore=next;barcodeHandle='';mode='all';filters={};q='';page=1;expandedHandle='';document.getElementById('search').value='';render()}})}
function cards(){var scope=storeProducts(),attentionCount=attentionData?(attentionData.products||[]).filter(function(p){return inStore(p)}).length:'!';var data=[['all','Available now',sum(scope,'availableQty').toLocaleString(),'Sellable'],['soldOut','Sold out',variantCount('soldOut',null,scope).toLocaleString(),'No pieces'],['lowStock','Low stock',variantCount('lowStock',null,scope).toLocaleString(),'1–3 pieces'],['owned','Total owned',sum(scope,'totalQty').toLocaleString(),'Physical'],['display','On display',sum(scope,'displayQty').toLocaleString(),'In store'],['warehouse','Warehouse',sum(scope,'warehouseQty').toLocaleString(),'Back stock'],['cleaning','Dry cleaning',sum(scope,'cleaningQty').toLocaleString(),'Being cleaned'],['miscellaneous','Not for sale',sum(scope,'notForSaleQty').toLocaleString(),'Miscellaneous'],['all','Potential sales',money(saleValue(scope)),'Current prices'],['attention','Needs attention',attentionCount,'Missing cost']];if(!canCosts)data=data.filter(function(c){return c[0]!=='attention'});var host=document.getElementById('cards');host.innerHTML=data.map(function(c){return'<button class="card '+(mode===c[0]&&c[0]!=='all'?'active':'')+'" data-mode="'+c[0]+'"><span>'+c[1]+'</span><strong>'+c[2]+'</strong><small>'+c[3]+'</small></button>'}).join('');[].forEach.call(host.querySelectorAll('.card'),function(b){b.onclick=function(){cancelProductOpen();mode=b.dataset.mode;page=1;expandedHandle='';if(mode==='attention')loadAttention();else{normalizeFilters();render()}}})}
function allowedValues(label){var matching=products.filter(function(p){return matches(p,label)}),values;if(label==='Vendor')values=[].concat.apply([],matching.map(productVendors));else if(label==='Gender')values=matching.flatMap(audienceLabels);else if(label==='Colour')values=[].concat.apply([],matching.map(function(p){return matchingVariants(p,label).map(function(v){return view.variantColour(v,p)})}));else if(label==='Size')values=[].concat.apply([],matching.map(function(p){return matchingVariants(p,label).map(function(v){return v.size})}));else if(label==='Location')values=['Display','Warehouse','Other location','Dry cleaning','Not for sale','Committed / unavailable'].filter(function(v){return matching.some(function(p){return matchingVariants(p,label).some(function(x){return locationMatches(x,v)})})});else if(label==='Cost status')values=['Cost recorded','Cost missing'].filter(function(v){return matching.some(function(p){return matchingVariants(p,label).some(function(x){return costStatus(x)===v})})});else values=matching.map(function(p){return p[fields[label]]});return Array.from(new Set(values.filter(Boolean))).sort()}
function normalizeFilters(){if(filters.Colour)filters.Colour=view.colourLabel(filters.Colour)}
function filterSelect(label){if(label==='Vendor'){var vendors=vendorDirectory();return'<label class="vendor-filter"><span>Vendor</span><input type="search" data-vendor-filter list="inventoryVendorOptions" value="'+esc(filters.Vendor||'')+'" placeholder="All vendors" autocomplete="off" aria-label="Choose or type a vendor"><datalist id="inventoryVendorOptions">'+vendors.map(function(v){return'<option value="'+esc(v.name)+'" label="'+esc(v.kind)+'"></option>'}).join('')+'</datalist></label>'}var vals=allowedValues(label);if(filters[label]&&vals.indexOf(filters[label])<0)vals=[filters[label]].concat(vals);return'<label><span>'+label+'</span><select data-label="'+label+'"><option value="">All</option>'+vals.map(function(v){return'<option value="'+esc(v)+'"'+(filters[label]===v?' selected':'')+'>'+esc(v)+'</option>'}).join('')+'</select></label>'}
function buildFilters(){
 var host=document.getElementById('filters'),statuses=[['all','Available now'],['catalogue','All listings'],['owned','All owned pieces'],['lowStock','Low stock (1–3)'],['soldOut','Sold out / zero owned'],['display','On display'],['warehouse','In warehouse'],['cleaning','Dry cleaning'],['miscellaneous','Not for sale'],['other','Committed / unavailable']],renderFilter=typeof filterSelect==='function'?filterSelect:null;
 if(typeof renderFilter!=='function')renderFilter=function(label){var vals=allowedValues(label);return'<label><span>'+label+'</span><select data-label="'+label+'"><option value="">All</option>'+vals.map(function(v){return'<option value="'+esc(v)+'">'+esc(v)+'</option>'}).join('')+'</select></label>'};
 if(!host.querySelector){host.innerHTML=Object.keys(fields).map(renderFilter).join('');[].forEach.call(host.querySelectorAll('select'),function(s){s.onchange=function(){cancelProductOpen();filters[s.dataset.label]=s.value;page=1;expandedHandle='';normalizeFilters();render()}});return}
 var primary=['Vendor','Gender','Category','Product type','Colour','Size','Location'],advanced=['Fit','Design','Fabric','Season','Sleeves'];if(typeof canCosts!=='undefined'&&canCosts)advanced.push('Cost status');
 host.innerHTML='<div class="primary-filters"><label><span>Stock status</span><select data-mode-filter>'+statuses.map(function(s){return'<option value="'+s[0]+'"'+(mode===s[0]?' selected':'')+'>'+s[1]+'</option>'}).join('')+'</select></label>'+primary.map(renderFilter).join('')+'<button class="more-filters" type="button" aria-expanded="false">More filters</button></div><div class="advanced-filters" hidden>'+advanced.map(renderFilter).join('')+'</div>';
 var more=host.querySelector('.more-filters'),advancedHost=host.querySelector('.advanced-filters'),hasAdvanced=advanced.some(function(label){return filters[label]});
 if(hasAdvanced){advancedHost.hidden=false;more.setAttribute('aria-expanded','true');more.textContent='Fewer filters'}
 more.onclick=function(){advancedHost.hidden=!advancedHost.hidden;more.setAttribute('aria-expanded',String(!advancedHost.hidden));more.textContent=advancedHost.hidden?'More filters':'Fewer filters'};
 host.querySelector('[data-mode-filter]').onchange=function(){cancelProductOpen();mode=this.value;page=1;expandedHandle='';render()};
 [].forEach.call(host.querySelectorAll('select[data-label]'),function(s){s.onchange=function(){cancelProductOpen();filters[s.dataset.label]=s.value;page=1;expandedHandle='';normalizeFilters();render()}});
 var vendorInput=host.querySelector('[data-vendor-filter]');if(vendorInput){var applyVendor=function(){cancelProductOpen();filters.Vendor=vendorInput.value.trim();page=1;expandedHandle='';render()};vendorInput.onchange=applyVendor;vendorInput.onkeydown=function(e){if(e.key==='Enter'){e.preventDefault();applyVendor()}}}
}
function thumb(p){return p.image?'<img class="product-thumb" src="'+esc(p.image)+'" alt="'+esc(p.title)+'" loading="lazy" data-gallery="'+esc(p.handle)+'">':'<span class="image-placeholder">No image</span>'}
function money(value){if(value==null||String(value).trim()===''||!Number.isFinite(Number(value))||Number(value)<0)return '—';return '₹'+Number(value).toLocaleString('en-IN',{minimumFractionDigits:Number(value)%1?2:0,maximumFractionDigits:2})}
function productPrice(p){var prices=(p.variants||[]).map(function(v){return v.price}).filter(function(v){return v!=null&&String(v).trim()!==''&&Number.isFinite(Number(v))&&Number(v)>=0}).map(Number);if(!prices.length)return '—';var low=Math.min.apply(null,prices),high=Math.max.apply(null,prices);return money(low)+(low===high?'':' – '+money(high))}
function vendorCell(p){var names=typeof productVendors==='function'?productVendors(p):(p.vendors||[]),kinds=typeof vendorKind==='function'?Array.from(new Set(names.map(vendorKind).filter(Boolean))):[];return'<td class="inventory-vendor"><b>'+(names.length?names.map(esc).join(', '):'—')+'</b><small class="catalog-note">'+esc(kinds.join(' · '))+'</small></td>'}
function historyCount(total,key,missing){
 var known=key==='available'?total.variants:total[key+'Known'];
 if(!known)return missing;
 return Number(total[key]).toLocaleString()+(known<total.variants?'+':'');
}
function receivedNote(){
 return 'Pieces recorded for matching SKUs in posted purchases and submitted receipts. A dash means the receipt quantity is missing; + means some SKUs have no receipt quantity.';
}
function soldNote(){
 if(!salesCoverage)return 'Shopify sales history unavailable.';
 return 'Recorded Shopify sales after item refunds, including custom POS lines named with an exact, unique SKU. Synced '+new Date(salesCoverage.asOf).toLocaleDateString()+
  (salesCoverage.oldestOrderAt?' · earliest recorded order '+new Date(salesCoverage.oldestOrderAt).toLocaleDateString():'')+'.';
}
function adjustmentNote(){
 return adjustmentCoverage
  ? 'Net pieces removed in recorded Shopify stock adjustments from '+adjustmentCoverage.since+' through '+adjustmentCoverage.until+
    '. Matching manual deductions for custom POS sales are counted under Sold.'
  : 'Shopify stock adjustment history is unavailable.';
}
function unexplainedNote(){
 return 'Recorded receipts minus sales, stock adjustments and stock still owned. An incomplete history can leave a gap.';
}
function ownedStockSummary(p){
 var held=Number(p.cleaningQty||0)+Number(p.notForSaleQty||0)+Number(p.committedQty||0)+Number(p.otherUnavailableQty||0);
 if(!p.stockTotals||!canCosts)return held?'<small class="catalog-note">'+held+' held / unavailable</small>':'';
 var rows=[
  ['Received',historyCount(p.stockTotals,'received','—'),receivedNote()],
  ['Available',Number(p.availableQty||0).toLocaleString(),'Available pieces in the current view.'],
  ['Sold',historyCount(p.stockTotals,'sold','—'),soldNote()],
  ['Adjusted out',historyCount(p.stockTotals,'adjustedOut','—'),adjustmentNote()]
 ];
 if(p.stockTotals.unexplained>0)rows.push(['Unexplained',historyCount(p.stockTotals,'unexplained','—'),unexplainedNote()]);
 if(held>0)rows.push(['Held',held.toLocaleString(),'Pieces in cleaning, committed or otherwise unavailable.']);
 return '<dl class="owned-stock-summary">'+rows.map(function(row){
  return '<div title="'+esc(row[2])+'"><dt>'+row[0]+'</dt><dd>'+row[1]+'</dd></div>';
 }).join('')+'</dl>';
}
function sizeHistoryRows(table){
 var entries=[table.totals].concat(table.cells);
 var rows=[['Available','available','Shopify available stock across locations.']];
 if(canMoveTrousers){
  rows=[['Received','received',receivedNote()]].concat(rows,[['Sold','sold',soldNote()],['Adjusted out','adjustedOut',adjustmentNote()]]);
  if(table.totals.unexplained>0)rows.push(['Unexplained','unexplained',unexplainedNote()]);
 }
 return '<div class="size-grid" role="table" aria-label="Stock by size">'+
  '<div role="row" class="size-grid-head"><span role="columnheader">Size</span>'+
  entries.map(function(cell){return '<span role="columnheader">'+esc(cell.size||'Total')+'</span>'}).join('')+'</div>'+
  rows.map(function(row){
   var key=row[1],title=esc(row[2]);
   return '<div role="row" class="size-grid-'+key+'"><span role="rowheader" title="'+title+'">'+row[0]+'</span>'+
    entries.map(function(cell){
     var known=key==='available'?cell.variants:cell[key+'Known'];
     var display=historyCount(cell,key,'—');
     var explanation=known||key==='adjustedOut'?title:'No confirmed '+row[0].toLowerCase()+' quantity.';
     return '<span role="cell" title="'+explanation+'">'+display+'</span>';
    }).join('')+'</div>';
  }).join('')+'</div>';
}
function addSizeSummaries(host){
 var names={waist:'Waist sizes',letter:'Letter sizes',other:'Other sizes'};
 [].forEach.call(host.querySelectorAll('tr[data-handle]'),function(row){
  var product=products.find(function(item){return item.handle===row.dataset.handle}),cell=row.children[4];
  if(!product||!cell)return;
  // Include sold-out variants of the chosen colour or size even in Available now.
  var visible=new Set(matchingVariants(product,''));
  var variants=matchingVariants(product,'','catalogue').map(function(v){
   return visible.has(v)?v:Object.assign({},v,{availableQty:0});
  });
  var tables=view.sizeTables(variants);
  if(!tables.length)return;
  var choice=tables.find(function(t){return t.family===sizeFamilyChoice.get(product.handle)})||tables[0];
  var note=document.createElement('div');note.className='inventory-size-summary';
  if(tables.length>1){
   var select=document.createElement('select');select.setAttribute('aria-label','Size system for '+product.title);
   select.innerHTML=tables.map(function(t){return '<option value="'+t.family+'">'+names[t.family]+'</option>'}).join('');
   select.value=choice.family;note.appendChild(select);
   select.onchange=function(){
    sizeFamilyChoice.set(product.handle,select.value);
    panel.innerHTML=sizeHistoryRows(tables.find(function(t){return t.family===select.value}));
   };
  }
  var panel=document.createElement('div');panel.className='size-grid-scroll';panel.innerHTML=sizeHistoryRows(choice);
  note.appendChild(panel);cell.appendChild(note);
 });
}
function productRow(p){
 var sales=saleValue([p]),cost=costValue([p]);
 var missingCost=(p.variants||[]).some(function(v){return Number(v.totalQty)>0&&!(Number(v.unitCost)>0)});
 var status=p.availableQty<=0?(p.totalQty>0?'Held / unavailable':'Sold out'):p.availableQty<=3?'Low stock':'Available';
 var pill=status==='Available'?'is-available':status==='Low stock'?'is-low':'is-out';
 var sku=(p.variants[0]&&p.variants[0].sku)||'SKU pending';
 return '<tr data-handle="'+esc(p.handle)+'"><td class="article"><div class="article-cell">'+thumb(p)+
  '<span><b>'+esc(p.title)+'</b><small>'+esc(sku)+' · '+p.variants.length+' matching SKU'+
  (p.variants.length===1?'':'s')+' · '+(expandedHandle===p.handle?'Hide details':'Open details')+'</small></span></div></td>'+
  '<td><b>'+esc(p.category||'Unclassified')+'</b><small class="catalog-note">'+esc(p.productType||'Type not set')+'</small>'+
  (p.classificationIssues&&p.classificationIssues.length?'<small class="metadata-review" title="'+esc(p.classificationIssues.join('; '))+'">Needs classification review</small>':'')+'</td>'+
  '<td><b>'+esc(p.gender||'Not set')+'</b><small class="catalog-note">'+esc(String(p.collection||'Uncategorised').replace('SANKI ',''))+'</small></td>'+vendorCell(p)+
  '<td><b>'+Number(p.availableQty).toLocaleString()+'</b><small class="catalog-note">'+p.displayQty+' display · '+p.warehouseQty+' warehouse'+(p.otherQty?' · '+p.otherQty+' other':'')+'</small></td>'+
  '<td><b>'+Number(p.totalQty).toLocaleString()+'</b>'+ownedStockSummary(p)+'</td>'+
  '<td class="inventory-price"><b>'+(canCosts?money(cost)+(missingCost?' + missing':''):'Private')+'</b><small class="catalog-note">Owned stock cost</small></td>'+
  '<td class="inventory-price"><b>'+money(sales)+'</b><small class="catalog-note">Potential sales</small></td>'+
  '<td><span class="stock-pill '+pill+'">'+status+'</span></td></tr>';
}
function renderSummary(xs){var variants=xs.reduce(function(n,p){return n+(p.variants||[]).length},0),available=sum(xs,'availableQty'),owned=sum(xs,'totalQty'),sales=saleValue(xs),cost=costValue(xs),held=Math.max(0,owned-available),missing=xs.reduce(function(n,p){return n+(p.variants||[]).filter(function(v){return Number(v.totalQty)>0&&!(Number(v.unitCost)>0)}).length},0),vendors=Array.from(new Set([].concat.apply([],xs.map(productVendors)))).sort();var data=[['Vendors',vendors.length?vendors.join(', '):'—'],['Products',xs.length.toLocaleString()],['Matching SKUs',variants.toLocaleString()],['Available pieces',available.toLocaleString()],['Total owned',owned.toLocaleString()],['Held / unavailable',held.toLocaleString()],['Potential sales',money(sales)]];if(canCosts){data.push(['Known stock cost',money(cost)]);data.push(['Margin on costed SKUs',money(knownMargin(xs))]);}var host=document.getElementById('filteredSummary');host.innerHTML='<div class="summary-heading"><div><p class="eyebrow">CURRENT RESULT</p><h2>What you have right now</h2></div><span>'+xs.length+' matching products'+(canCosts&&missing?' · '+missing+' SKU'+(missing===1?'':'s')+' missing cost':'')+'</span></div><div class="summary-grid">'+data.map(function(item){return'<div><span>'+item[0]+'</span><strong>'+item[1]+'</strong></div>'}).join('')+'</div>'}
function expansionRow(p){var d=details[p.handle];if(!d)return'<tr class="expanded-row"><td colspan="9"><div class="loading-gallery">Loading all product images and SKUs…</div></td></tr>';var gallery=(d.images||[]).map(function(src,i){return'<img class="gallery-thumb" src="'+esc(src)+'" alt="'+esc(p.title)+' image '+(i+1)+'" loading="lazy" data-gallery-index="'+i+'">'}).join('')||'<span class="image-placeholder">No images</span>';var skus=(p.variants||[]).map(function(v){var imgs=d.variantImages[v.sku]||d.images||[],src=imgs[0]||p.image||'';return'<div class="sku-card">'+(src?'<img class="sku-image" src="'+esc(src)+'" alt="'+esc(v.sku)+'" data-sku-gallery="'+esc(v.sku)+'">':'<span class="image-placeholder">No image</span>')+'<div><b>'+esc(v.sku||'SKU pending')+'</b><small>'+esc(v.variant||[v.size,v.colour].filter(Boolean).join(' · '))+'</small></div><div><small>DISPLAY</small><b>'+v.displayQty+' pieces</b></div><div class="warehouse"><small>WAREHOUSE · '+esc(v.warehouseRack||'Rack not listed')+(v.rackReferenceNeedsVerification?' · Verify rack':'')+'</small><b>'+v.warehouseQty+' pieces</b></div><div class="total"><small>TOTAL OWNED</small><b>'+Number(v.totalQty)+'</b></div><div class="sku-price"><small>PRICE</small><b>'+money(v.price)+'</b></div><div class="care-breakdown">Available '+v.availableQty+' · Dry cleaning '+v.cleaningQty+' · Not for sale '+v.notForSaleQty+' · Other locations '+v.otherQty+' · Committed / other unavailable '+(v.committedQty+v.otherUnavailableQty)+(canCosts?' · Landed cost '+money(v.unitCost):'')+(canCare?' · <a href="/inventory-care.html?sku='+encodeURIComponent(v.sku)+'">Open dry cleaning &amp; miscellaneous</a>':'')+'</div></div>'}).join('');return'<tr class="expanded-row"><td colspan="9"><div class="product-expansion" data-expanded="'+esc(p.handle)+'"><div class="expansion-head"><div><h3>'+esc(p.title)+'</h3><span class="sub">'+(p.variants||[]).length+' matching SKUs · '+(d.images||[]).length+' product images'+(p.hiddenSkuCount?' · '+p.hiddenSkuCount+' other SKUs hidden by filters':'')+'</span></div><button class="expand-close" type="button">Close</button></div><div class="gallery-strip">'+gallery+'</div><div class="sku-grid">'+skus+'</div></div></td></tr>'}
function loadAttention(){attentionLoading=true;render();fetch('/api/inventory-costs/attention').then(function(r){return r.json().then(function(d){if(!r.ok||!d.success)throw new Error(d.error||'Cost audit unavailable');return d})}).then(function(d){attentionData=d;attentionLoading=false;render()}).catch(function(e){attentionData={products:[],productCount:0,error:e.message};attentionLoading=false;render()})}
function attentionGroup(p){var primary=[p.category,p.productType].filter(Boolean).join(' ').toLowerCase(),value=[primary,p.title].filter(Boolean).join(' ').toLowerCase(),sets=/dress|jumpsuit|romper|co-?ord|coord|set\b/,uppers=/shirt|t-?shirt|tee|top|blouse|sweatshirt|sweater|hoodie|jacket|coat|kurti|upper|winter wear/,bottoms=/trouser|pant|jean|denim|jogger|legging|short|skirt|lower|bottom/;if(sets.test(primary))return'Sets & dresses';if(uppers.test(primary))return'Uppers';if(bottoms.test(primary))return'Bottoms';if(sets.test(value))return'Sets & dresses';if(uppers.test(value))return'Uppers';if(bottoms.test(value))return'Bottoms';return'Other'}
function attentionRow(p){var pieces=p.missingSkus.reduce(function(n,s){return n+s.totalQty},0),display=p.missingSkus.reduce(function(n,s){return n+Number(s.displayQty||0)},0),warehouse=p.missingSkus.reduce(function(n,s){return n+Number(s.warehouseQty||0)},0),checked=attentionSelected.has(p.handle)?' checked':'';return'<div class="missing-cost-row" data-cost-handle="'+esc(p.handle)+'"><label class="row-select"><input type="checkbox" data-cost-select'+checked+'><span class="sr-only">Select '+esc(p.title)+'</span></label>'+(p.image?'<img class="attention-image" src="'+esc(p.image)+'" alt="'+esc(p.title)+'" data-cost-image title="Click to view and zoom all images">':'<span class="attention-image image-placeholder">No image</span>')+'<div class="attention-article"><b>'+esc(p.title)+'</b><small>'+esc(p.collection)+' · '+esc(p.category||p.productType||'Uncategorised')+'</small></div><div class="attention-group"><b>'+esc(attentionGroup(p))+'</b><small>'+p.missingSkus.length+' SKU'+(p.missingSkus.length===1?'':'s')+'</small></div><div class="attention-missing"><b>'+pieces+' pc'+(pieces===1?'':'s')+'</b><small>missing cost</small></div><div class="attention-stock"><span>D '+display+'</span><span>W '+warehouse+'</span></div><label class="article-cost-label"><span class="sr-only">Landed cost per piece for '+esc(p.title)+'</span><input class="article-cost" type="number" min="0.01" step="0.01" placeholder="₹ / piece"></label><button type="button" class="save-cost">Save</button><span class="cost-status" aria-live="polite"></span></div>'}
function filteredAttention(){return(attentionData&&attentionData.products||[]).filter(function(p){return inStore(p)&&(!attentionFilters.articleGroup||attentionGroup(p)===attentionFilters.articleGroup)&&(!attentionFilters.category||p.category===attentionFilters.category)&&(!attentionFilters.productType||p.productType===attentionFilters.productType)&&(!attentionFilters.gender||p.gender===attentionFilters.gender)&&(!attentionFilters.collection||p.collection===attentionFilters.collection)})}
function attentionFilterBar(){var scoped=(attentionData.products||[]).filter(function(p){return inStore(p)}),defs=[['articleGroup','Article group'],['category','Category'],['productType','Product type'],['gender','Gender']];return defs.map(function(d){var values=d[0]==='articleGroup'?['Uppers','Bottoms','Sets & dresses','Other']:Array.from(new Set(scoped.map(function(p){return p[d[0]]}).filter(Boolean))).sort();return'<label><span>'+d[1]+'</span><select data-attention-filter="'+d[0]+'"><option value="">All '+d[1]+'</option>'+values.map(function(v){return'<option value="'+esc(v)+'"'+(attentionFilters[d[0]]===v?' selected':'')+'>'+esc(v)+'</option>'}).join('')+'</select></label>'}).join('')}
function categoryAveragePanel(){var stats=(attentionData.categoryAverages||[]).filter(function(s){return!attentionFilters.category||s.category===attentionFilters.category});return'<div class="category-averages"><div class="average-heading"><p class="eyebrow">CURRENT COST BENCHMARK</p><h3>Average landed cost by category</h3><span>Weighted by in-stock pieces that already have landed cost.</span></div><div class="average-grid">'+(stats.map(function(s){return'<div class="average-card"><span>'+esc(s.category)+'</span><strong>₹'+Number(s.averageCost).toLocaleString('en-IN',{minimumFractionDigits:2,maximumFractionDigits:2})+'</strong><small>'+s.costedSkus+' costed SKUs · '+s.costedPieces+' pieces</small></div>'}).join('')||'<div class="average-empty">No costed stock is available for this category yet.</div>')+'</div></div>'}
function updateAttentionSelection(host){var selectedProducts=(attentionData.products||[]).filter(function(p){return attentionSelected.has(p.handle)}),selectedSkus=selectedProducts.reduce(function(n,p){return n+p.missingSkus.length},0),label=host.querySelector('#selectedCostCount'),button=host.querySelector('#saveSelectedCost'),clear=host.querySelector('#clearCostSelection');if(label)label.textContent=selectedProducts.length+' article'+(selectedProducts.length===1?'':'s')+' · '+selectedSkus+' SKU'+(selectedSkus===1?'':'s')+' selected';if(button)button.disabled=!selectedSkus;if(clear)clear.disabled=!selectedProducts.length}
function renderAttention(){document.querySelector('.inventory-list').classList.add('cost-attention-mode');cards();document.getElementById('filteredSummary').innerHTML='';document.getElementById('viewTitle').textContent=storeDefinition(activeStore).name+' · Missing landed costs';var host=document.getElementById('rows');if(attentionLoading){document.getElementById('filters').innerHTML='';document.getElementById('count').textContent='Checking landed costs…';host.innerHTML='<tr><td colspan="9" class="empty">Loading articles without landed cost…</td></tr>';return}if(!attentionData){loadAttention();return}if(attentionData.error){document.getElementById('filters').innerHTML='';document.getElementById('count').textContent='Audit unavailable';host.innerHTML='<tr><td colspan="9" class="empty">'+esc(attentionData.error)+'</td></tr>';return}var filtered=filteredAttention(),skuCount=filtered.reduce(function(n,p){return n+p.missingSkus.length},0),pieceCount=filtered.reduce(function(n,p){return n+p.missingSkus.reduce(function(q,s){return q+s.totalQty},0)},0);document.getElementById('filters').innerHTML=attentionFilterBar();[].forEach.call(document.querySelectorAll('[data-attention-filter]'),function(s){s.onchange=function(){attentionFilters[s.dataset.attentionFilter]=s.value;render()}});document.getElementById('count').textContent=filtered.length+' articles · '+skuCount+' SKUs · '+pieceCount+' pieces';var bulk='<div class="bulk-cost"><label class="select-filtered"><input id="selectFilteredCosts" type="checkbox"> Select all '+filtered.length+' shown</label><span id="selectedCostCount">0 articles selected</span><button id="clearCostSelection" class="clear-cost-selection" type="button" disabled>Clear</button><label class="bulk-cost-input"><span>LANDED COST / PIECE</span><input id="bulkCost" type="number" min="0.01" step="0.01" placeholder="₹ amount"></label><button id="saveSelectedCost" type="button" disabled>Apply to selected</button><button id="saveBulkCost" class="secondary" type="button"'+(skuCount?'':' disabled')+'>Apply to all '+skuCount+' shown SKUs</button><span id="bulkStatus" aria-live="polite"></span></div>';var heading='<div class="missing-cost-head"><span></span><span>Image</span><span>Article</span><span>Group</span><span>Missing</span><span>Stock</span><span>Cost / piece</span><span></span></div>';host.innerHTML='<tr class="attention-row"><td colspan="9">'+bulk+'<div class="attention-list">'+heading+(filtered.map(attentionRow).join('')||'<div class="empty">No missing-cost articles match these filters.</div>')+'</div></td></tr>';var bulkInput=host.querySelector('#bulkCost'),bulkStatus=host.querySelector('#bulkStatus'),allBtn=host.querySelector('#saveBulkCost'),selectedBtn=host.querySelector('#saveSelectedCost'),selectAll=host.querySelector('#selectFilteredCosts'),clear=host.querySelector('#clearCostSelection');allBtn.onclick=function(){var skus=[].concat.apply([],filtered.map(function(p){return p.missingSkus}));saveItems(skus,Number(bulkInput.value),allBtn,bulkStatus,'all '+filtered.length+' shown articles')};selectedBtn.onclick=function(){var selectedProducts=(attentionData.products||[]).filter(function(p){return attentionSelected.has(p.handle)}),skus=[].concat.apply([],selectedProducts.map(function(p){return p.missingSkus}));saveItems(skus,Number(bulkInput.value),selectedBtn,bulkStatus,selectedProducts.length+' selected articles')};selectAll.onchange=function(){filtered.forEach(function(p){if(selectAll.checked)attentionSelected.add(p.handle);else attentionSelected.delete(p.handle)});[].forEach.call(host.querySelectorAll('[data-cost-select]'),function(box){box.checked=selectAll.checked});updateAttentionSelection(host)};clear.onclick=function(){attentionSelected.clear();[].forEach.call(host.querySelectorAll('[data-cost-select]'),function(box){box.checked=false});selectAll.checked=false;updateAttentionSelection(host)};[].forEach.call(host.querySelectorAll('.missing-cost-row'),function(row){var p=attentionData.products.find(function(x){return x.handle===row.dataset.costHandle}),image=row.querySelector('[data-cost-image]'),box=row.querySelector('[data-cost-select]');if(image)image.onclick=function(){loadDetails(p,function(d){openZoom(d.images&&d.images.length?d.images:[p.image],0,p.title)})};box.onchange=function(){if(box.checked)attentionSelected.add(p.handle);else attentionSelected.delete(p.handle);selectAll.checked=filtered.length>0&&filtered.every(function(x){return attentionSelected.has(x.handle)});updateAttentionSelection(host)};row.querySelector('.save-cost').onclick=function(){saveCost(p,row)}});selectAll.checked=filtered.length>0&&filtered.every(function(p){return attentionSelected.has(p.handle)});updateAttentionSelection(host)}
function removeSaved(ids){var saved=new Set(ids);attentionData.products=attentionData.products.map(function(p){return Object.assign({},p,{missingSkus:p.missingSkus.filter(function(s){return!saved.has(s.inventoryItemId)})})}).filter(function(p){return p.missingSkus.length});var remaining=new Set(attentionData.products.map(function(p){return p.handle}));attentionSelected.forEach(function(handle){if(!remaining.has(handle))attentionSelected.delete(handle)});attentionData.productCount=attentionData.products.length;attentionData.missingSkus=attentionData.products.reduce(function(n,p){return n+p.missingSkus.length},0);attentionData.missingPieces=attentionData.products.reduce(function(n,p){return n+p.missingSkus.reduce(function(q,s){return q+s.totalQty},0)},0)}
function saveItems(skus,cost,button,status,label){if(!Number.isFinite(cost)||cost<=0){status.textContent='Enter a valid cost greater than zero.';return}var ids=skus.map(function(s){return s.inventoryItemId});if(!window.confirm('Save ₹'+cost.toFixed(2)+' as landed cost for '+ids.length+' SKUs in '+label+'?'))return;button.disabled=true;status.textContent='Saving to Shopify…';fetch('/api/inventory-costs/set',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({cost:cost,inventoryItemIds:ids})}).then(function(r){return r.json().then(function(d){if(!r.ok||!d.success)throw new Error(d.error||'Save failed');return d})}).then(function(d){removeSaved(ids);status.textContent='Saved ₹'+Number(d.cost).toFixed(2)+' for '+d.updated+' SKUs.';setTimeout(render,900)}).catch(function(e){button.disabled=false;status.textContent=e.message})}
function saveCost(p,row){saveItems(p.missingSkus,Number(row.querySelector('.article-cost').value),row.querySelector('.save-cost'),row.querySelector('.cost-status'),p.title)}
function preserveRow(anchor,change){
 var wrap=document.querySelector('.table-wrap'),before=anchor&&anchor.getBoundingClientRect().top,internal=wrap.scrollHeight>wrap.clientHeight;
 // Keep enough space for the current viewport while a panel shrinks. Without
 // this, the browser clamps the page scroll before the row can be anchored.
 if(anchor&&!internal)wrap.style.minHeight=wrap.getBoundingClientRect().height+'px';
 change();
 if(anchor&&!anchor.isConnected)anchor=findProductRow(anchor.dataset.handle);
 if(anchor&&anchor.isConnected){
  var delta=anchor.getBoundingClientRect().top-before;if(Math.abs(delta)>1){if(internal)wrap.scrollTop+=delta;else window.scrollBy(0,delta)}
  if(!internal){var rect=wrap.getBoundingClientRect(),below=document.documentElement.scrollHeight-(rect.bottom+window.scrollY),needed=window.innerHeight-rect.top-below;wrap.style.minHeight=Math.max(wrap.querySelector('table').getBoundingClientRect().height,needed,0)+'px'}
 }
}
function bindExpansion(host){
 var exp=host.querySelector('[data-expanded]');if(!exp)return;
 var p=products.find(function(x){return x.handle===exp.dataset.expanded}),d=details[p.handle];
 exp.querySelector('.expand-close').onclick=function(e){e.stopPropagation();var row=findProductRow(p.handle);expandedHandle='';updateExpansion(row);if(row)row.focus({preventScroll:true})};
 [].forEach.call(exp.querySelectorAll('[data-gallery-index]'),function(im){im.onclick=function(e){e.stopPropagation();openZoom(d.images,Number(im.dataset.galleryIndex),p.title)}});
 [].forEach.call(exp.querySelectorAll('[data-sku-gallery]'),function(im){im.onclick=function(e){e.stopPropagation();openZoom(d.variantImages[im.dataset.skuGallery]||d.images,0,im.alt)}});
}
function findProductRow(handle){return [].find.call(document.getElementById('rows').querySelectorAll('tr[data-handle]'),function(row){return row.dataset.handle===handle})}
function rowVariants(p){return typeof matchingVariants==='function'?matchingVariants(p,''):view.visibleVariants(p,mode,filters.Colour)}
function rowProduct(p){return typeof project==='function'?project(p):view.listProduct(p,mode,filters.Colour)}
function updateExpansion(anchor){
 var host=document.getElementById('rows');
 preserveRow(anchor,function(){
  [].forEach.call(host.querySelectorAll('.expanded-row'),function(row){row.remove()});
  [].forEach.call(host.querySelectorAll('tr[data-handle]'),function(row){var open=row.dataset.handle===expandedHandle,p=products.find(function(x){return x.handle===row.dataset.handle}),v=rowVariants(p)[0];row.setAttribute('aria-expanded',String(open));row.querySelector('.article small').textContent=(v&&v.sku||'SKU pending')+' · '+(open?'Hide details':'Open details')});
  var row=findProductRow(expandedHandle);if(row){var p=products.find(function(x){return x.handle===expandedHandle});row.insertAdjacentHTML('afterend',expansionRow(rowProduct(p)));bindExpansion(host)}
 });
}
function bindProductRows(host){
 [].forEach.call(host.querySelectorAll('tr[data-handle]'),function(row){
  row.tabIndex=0;row.setAttribute('aria-expanded',String(row.dataset.handle===expandedHandle));
  row.onclick=function(e){cancelProductOpen();var p=products.find(function(x){return x.handle===row.dataset.handle});
   if(e.target.closest('[data-gallery]')){e.stopPropagation();loadDetails(p,function(d){openZoom(d.images,0,p.title)});return}
   if(e.target.closest('a,button,input,select'))return;
   expandedHandle=expandedHandle===p.handle?'':p.handle;updateExpansion(row);if(expandedHandle)loadDetails(p);
  };
  row.onkeydown=function(e){if(e.target===row&&(e.key==='Enter'||e.key===' ')){e.preventDefault();row.click()}};
 });
}
function afterTrouserMove(product){
 if(!recentTrouserMoves.has(product.handle))return product;
 if(product.gender==='Men'&&!product.trouserMoveId){recentTrouserMoves.delete(product.handle);return product}
 return Object.assign({},product,{gender:'Men',trouserMoveId:null,sharedTrouserAudience:false,shopifyMenOnly:false,
  classificationIssues:(product.classificationIssues||[]).filter(function(issue){return !/gender/i.test(issue)})});
}
function renderTrouserActions(host,visible){
 var toolbar=document.getElementById('trouserActions');
 if(!toolbar)return;
 toolbar.hidden=!canMoveTrousers||activeStore!=='sanki'||mode==='attention';
 if(toolbar.hidden){selectedTrousers.clear();return}
 var shortcut=toolbar.querySelector('[data-womens-trousers]');
 var button=toolbar.querySelector('[data-move-trousers]');
 var status=toolbar.querySelector('[role="status"]');
 var reviewing=filters.Gender==='Women'&&filters.Category==='Trousers';
 shortcut.setAttribute('aria-pressed',String(reviewing));
 shortcut.onclick=function(){
  cancelProductOpen();barcodeHandle='';expandedHandle='';q='';page=1;mode='catalogue';
  filters={Gender:'Women',Category:'Trousers'};trouserMoveMessage='';
  selectedTrousers.clear();document.getElementById('search').value='';render();
 };
 var candidates=visible.filter(function(p){return p.trouserMoveId});
 var selectable=new Map(candidates.map(function(p){return [p.trouserMoveId,p]}));
 selectedTrousers.forEach(function(id){if(!selectable.has(id))selectedTrousers.delete(id)});
 function paint(){
  button.hidden=!reviewing&&!selectedTrousers.size;
  button.disabled=savingTrouserMoves||!selectedTrousers.size;
  button.textContent=savingTrouserMoves?'Moving…':'Move selected to Men'+(selectedTrousers.size?' ('+selectedTrousers.size+')':'');
  status.textContent=trouserMoveMessage;
 }
 if(reviewing){
  var byHandle=new Map(candidates.map(function(p){return [p.handle,p]}));
  host.querySelectorAll('tr[data-handle]').forEach(function(row){
   var p=byHandle.get(row.dataset.handle);
   if(!p)return;
   var checkbox=document.createElement('input');
   checkbox.type='checkbox';checkbox.className='trouser-move-choice';
   checkbox.setAttribute('aria-label','Select '+p.title+' to move to Men');
   checkbox.checked=selectedTrousers.has(p.trouserMoveId);checkbox.disabled=savingTrouserMoves;
   checkbox.onchange=function(){
    if(checkbox.checked&&selectedTrousers.size>=20){
     checkbox.checked=false;trouserMoveMessage='Select up to 20 trousers at a time.';
    }else{
     if(checkbox.checked)selectedTrousers.add(p.trouserMoveId);else selectedTrousers.delete(p.trouserMoveId);
     trouserMoveMessage='';
    }
    paint();
   };
   row.querySelector('.article-cell').prepend(checkbox);
   row.children[2].querySelector('b').textContent=p.sharedTrouserAudience?'Women + Men':'Women';
   if(p.shopifyMenOnly){
    var note=document.createElement('small');note.className='catalog-note';note.textContent='Men on Shopify';
    row.children[2].appendChild(note);
   }
  });
 }
 paint();
 button.onclick=async function(){
  if(savingTrouserMoves||!selectedTrousers.size)return;
  var ids=[...selectedTrousers];
  var names=ids.map(function(id){return selectable.get(id).title}).join('\n');
  if(!window.confirm('Move these trousers to Men in Inventory and Shopify? This applies to all sizes and colours of each listing.\n\n'+names))return;
  savingTrouserMoves=true;trouserMoveMessage='';render();
  try{
   var response=await fetch('/api/owner/inventory-trousers/move-to-men',{
    method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({productIds:ids})
   });
   var result=await response.json();
   if(!response.ok||!result.success)throw new Error(result.error||'The move could not be saved.');
   result.moved.forEach(function(p){recentTrouserMoves.add(p.handle);selectedTrousers.delete(p.id)});
   products=products.map(afterTrouserMove);
   attentionData=null;
   trouserMoveMessage=(result.moved.length?result.moved.length+' moved to Men. ':'')+
    (result.storefrontPending?'Shopify’s collection update is still syncing. ':'')+
    result.failed.map(function(p){return p.title+': '+p.error}).join(' · ');
   if(result.moved.length)refreshStock(true);
  }catch(error){
   trouserMoveMessage=error.message;
  }finally{
   savingTrouserMoves=false;render();
  }
 };
}
function render(){
 var context={store:typeof activeStore==='undefined'?'sanki':activeStore,view:mode,page:page,search:q};Object.keys(fields).concat(Object.keys(filterKeys)).forEach(function(label){context['filter_'+(fields[label]||filterKeys[label])]=filters[label]||null;});SankiNavigation.set(context);renderStoreTabs();
 if(mode==='attention'&&!accessReady)return;
 if(mode==='attention'){document.getElementById('pagination').hidden=true;renderTrouserActions(null,[]);renderAttention();return}
 document.querySelector('.inventory-list').classList.remove('cost-attention-mode');
 var anchor=findProductRow(expandedHandle);
 if(!anchor)document.querySelector('.table-wrap').style.minHeight='';
 preserveRow(anchor,function(){
  cards();buildFilters();var xs=selected(),pages=Math.max(1,Math.ceil(xs.length/pageSize));page=Math.max(1,Math.min(page,pages));SankiNavigation.set({page:page});var start=(page-1)*pageSize;
  renderSummary(xs);document.getElementById('count').textContent=(xs.length?'Showing '+(start+1)+'–'+Math.min(start+pageSize,xs.length)+' of '+xs.length:'0')+' products · '+sum(xs,'availableQty').toLocaleString()+' available pieces'+(salesCoverage?' · Most sold first':'');renderPagination(pages,xs.length);
  document.getElementById('viewTitle').textContent=storeDefinition(activeStore).name+' · '+{all:'Available inventory',catalogue:'All listings',owned:'All owned inventory',soldOut:'Sold out / zero owned',lowStock:'Low stock',outOfStock:'Zero available',available:'Available for sale',cleaning:'Dry cleaning',miscellaneous:'Not for sale',other:'Other unavailable / committed',display:'Display inventory',warehouse:'Warehouse inventory'}[mode];
  var host=document.getElementById('rows'),visible=xs.slice(start,start+pageSize);
  host.innerHTML=visible.map(productRow).join('')||'<tr><td colspan="9" class="empty">No inventory matches this search and filter combination. Use Reset filters to see everything again.</td></tr>';
  addSizeSummaries(host);bindProductRows(host);updateExpansion();renderTrouserActions(host,visible);
 });
}
function loadDetails(p,done){
 if(details[p.handle]&&!details[p.handle].error){if(done)done(details[p.handle]);return Promise.resolve(details[p.handle])}
 if(!detailInflight[p.handle]){
  detailInflight[p.handle]=fetch('/api/inventory-categorization/catalog/'+encodeURIComponent(p.handle)).then(function(r){if(!r.ok)throw new Error('Gallery unavailable');return r.json()}).then(function(d){if(!d.success)throw new Error(d.error||'Gallery unavailable');details[p.handle]={images:Array.isArray(d.images)?d.images:[],variantImages:d.variantImages||{}};return details[p.handle]}).catch(function(e){details[p.handle]={images:p.images||[],variantImages:{},error:e.message};return details[p.handle]}).then(function(d){delete detailInflight[p.handle];if(expandedHandle===p.handle)updateExpansion(findProductRow(p.handle));return d});
 }
 return detailInflight[p.handle].then(function(d){if(done)done(d);return d});
}
function cancelProductOpen(){pendingProductOpen=null}
function applyProductOpen(p){barcodeHandle='';if(typeof activeStore!=='undefined')activeStore=String(p.collection||'')==='SANKI Funky'?'stockly':'sanki';mode=view.includes(p,'all')?'all':'outOfStock';filters={};page=1;q=p.handle.toLowerCase();document.getElementById('search').value=p.handle;expandedHandle=p.handle;render();loadDetails(p)}
function retryProductOpen(refreshing,error){
 if(!pendingProductOpen)return;
 var p=products.find(function(x){return x.handle===pendingProductOpen.handle});
 if(p){pendingProductOpen=null;applyProductOpen(p);return}
 if(error||!refreshing){pendingProductOpen=null;document.getElementById('stockSource').textContent='The selected article could not be loaded'+(error?': '+error:'. It is not in the latest inventory catalogue')+'. Use Refresh quantities, then select the photo result again to retry.'}
}
function requestProductOpen(handle){
 if(typeof handle!=='string'||!handle)return;
 cancelProductOpen();var p=products.find(function(x){return x.handle===handle});
 if(p){applyProductOpen(p);return}
 pendingProductOpen={handle:handle};document.getElementById('stockSource').textContent='Refreshing inventory to open the selected photo result…';refreshStock(true);
}
var lightbox=document.createElement('div');lightbox.className='lightbox';lightbox.innerHTML='<div class="lightbox-stage"><img alt=""></div><span class="lightbox-count"></span><div class="lightbox-tools"><button type="button" data-action="prev" aria-label="Previous image">‹</button><button type="button" data-action="minus" aria-label="Zoom out">−</button><button type="button" data-action="plus" aria-label="Zoom in">+</button><button type="button" data-action="next" aria-label="Next image">›</button><button type="button" data-action="close" aria-label="Close">×</button></div>';document.body.appendChild(lightbox);var scale=1,zoomImages=[],zoomIndex=0,zoomTitle='',zoomImage=lightbox.querySelector('img');function showZoom(){scale=1;zoomImage.src=zoomImages[zoomIndex]||'';zoomImage.alt=zoomTitle+' image '+(zoomIndex+1);zoomImage.style.transform='scale(1)';lightbox.querySelector('.lightbox-count').textContent=zoomImages.length?(zoomIndex+1)+' / '+zoomImages.length:''}function openZoom(images,index,title){zoomImages=(images||[]).filter(Boolean);if(!zoomImages.length)return;zoomIndex=Math.max(0,Math.min(index||0,zoomImages.length-1));zoomTitle=title||'Product';showZoom();lightbox.classList.add('open')}lightbox.onclick=function(e){var a=e.target.dataset.action;if(a==='plus'){scale=Math.min(4,scale+.5);zoomImage.style.transform='scale('+scale+')'}else if(a==='minus'){scale=Math.max(.5,scale-.5);zoomImage.style.transform='scale('+scale+')'}else if(a==='next'){zoomIndex=(zoomIndex+1)%zoomImages.length;showZoom()}else if(a==='prev'){zoomIndex=(zoomIndex-1+zoomImages.length)%zoomImages.length;showZoom()}else if(a==='close'||e.target===lightbox||e.target.classList.contains('lightbox-stage'))lightbox.classList.remove('open')};
document.getElementById('search').oninput=function(e){cancelProductOpen();barcodeHandle='';q=e.target.value.trim().toLowerCase();page=1;expandedHandle='';normalizeFilters();render()};document.getElementById('reset').onclick=function(){cancelProductOpen();barcodeHandle='';mode='all';filters={};q='';page=1;expandedHandle='';document.getElementById('search').value='';render()};document.addEventListener('keydown',function(e){if(e.key==='Escape')lightbox.classList.remove('open');if(lightbox.classList.contains('open')&&e.key==='ArrowRight'){zoomIndex=(zoomIndex+1)%zoomImages.length;showZoom()}if(lightbox.classList.contains('open')&&e.key==='ArrowLeft'){zoomIndex=(zoomIndex-1+zoomImages.length)%zoomImages.length;showZoom()}});
function renderPagination(pages,count){var nav=document.getElementById('pagination');nav.hidden=!count;nav.innerHTML='<button type="button" id="previousPage"'+(page===1?' disabled':'')+'>Previous</button><span role="status">Page '+page+' of '+pages+' · '+pageSize+' products per page</span><button type="button" id="nextPage"'+(page===pages?' disabled':'')+'>Next</button>';function move(delta){cancelProductOpen();page+=delta;expandedHandle='';render();document.querySelector('.table-wrap').scrollTop=0}document.getElementById('previousPage').onclick=function(){move(-1)};document.getElementById('nextPage').onclick=function(){move(1)}}
function refreshStock(force){
 if(stockLoading){stockQueued=stockQueued||force;return}
 stockLoading=true;clearTimeout(stockTimer);var request=++stockRequest,b=document.getElementById('refreshStock');b.disabled=true;
 fetch('/api/inventory-categorization/catalog?knownAt='+encodeURIComponent(stockAt)+'&knownHistory='+encodeURIComponent(historyRevision)+(force?'&refresh=1':'')).then(function(r){return r.json().then(function(d){if(!r.ok||!d.success)throw new Error(d.error||'Shopify quantities unavailable');return d})}).then(function(d){
  if(request!==stockRequest)return;
  if(d.products){
   products=d.products.map(afterTrouserMove);stockAt=d.at;historyRevision=d.historyRevision||'';
   salesCoverage=d.salesCoverage||null;adjustmentCoverage=d.adjustmentCoverage||null;normalizeFilters();render();
  }
  document.getElementById('stockSource').textContent=(stockAt?'Shopify quantities · Last confirmed update '+new Date(stockAt).toLocaleString():'Waiting for the first confirmed Shopify quantities')+(d.refreshing?' · Refreshing in the background…':'')+(d.refreshError?' · Refresh failed: '+d.refreshError+' · Previous quantities remain visible.':'')+' · Total owned includes cleaning, not-for-sale and committed pieces. Warehouse racks follow RIS SHEET NEW UPDATE.xlsx and approved movements. Display is one location.';
  if(!stockAt)document.getElementById('rows').innerHTML='<tr><td colspan="9" class="empty">'+(d.refreshError?'Unable to confirm quantities. Use Refresh quantities to retry.':'Loading confirmed quantities. The catalogue will appear when Shopify responds.')+'</td></tr>';
  if(d.adjustmentsUnavailable||d.adjustmentsRefreshing&&!d.adjustmentCoverage||d.adjustmentCoverage?.imported){
   document.getElementById('stockSource').textContent+=d.adjustmentCoverage?.imported
    ? ' · Shopify stock adjustments imported through '+d.adjustmentCoverage.until+'.'
    : d.adjustmentsRefreshing?' · Loading Shopify stock adjustments…':
      d.adjustmentCoverage?' · Showing last synced stock adjustments.':' · Shopify stock adjustment history unavailable.';
  }
  var importControl=document.getElementById('adjustmentImport');
  if(importControl)importControl.hidden=!(d.historyRevision&&(d.adjustmentsUnavailable||d.adjustmentCoverage?.imported));
  if(d.refreshing||d.adjustmentsRefreshing&&!d.adjustmentCoverage)stockTimer=setTimeout(function(){refreshStock(false)},3000);
  if(!stockQueued)retryProductOpen(!!d.refreshing,d.refreshError);
 }).catch(function(e){if(request!==stockRequest)return;document.getElementById('stockSource').textContent='Shopify inventory could not be refreshed: '+e.message+(stockAt?' · Last confirmed update '+new Date(stockAt).toLocaleString()+'. Previous quantities remain visible.':'');if(!stockQueued)retryProductOpen(false,e.message);if(!stockAt)document.getElementById('rows').innerHTML='<tr><td colspan="9" class="empty">Unable to confirm quantities. Use Refresh quantities to retry.</td></tr>'}).finally(function(){stockLoading=false;b.disabled=false;if(stockQueued){stockQueued=false;refreshStock(true)}})
}
document.getElementById('adjustmentFile').onchange=async function(event){
 var input=event.currentTarget,file=input.files[0],status=document.getElementById('adjustmentImportStatus');
 if(!file)return;
 if(file.size>5000000){status.textContent='Choose a JSON Lines export under 5 MB.';input.value='';return}
 input.disabled=true;status.textContent='Importing Shopify history…';
 try{
  var response=await fetch('/api/owner/inventory-adjustments/import',{
   method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify({filename:file.name,contents:await file.text()})
  });
  var result=await response.json();
  if(!response.ok||!result.success)throw new Error(result.error||'Could not import Shopify history.');
  status.textContent='Imported through '+result.until+'.';
  refreshStock(false);
 }catch(error){status.textContent=error.message}
 finally{input.value='';input.disabled=false}
};
document.getElementById('refreshStock').onclick=function(){refreshStock(true)};window.addEventListener('storage',function(e){if(e.key==='sanki_inventory_care_updated')refreshStock(false)});setInterval(function(){if(!document.hidden)refreshStock(false)},60000);refreshStock(false);
window.addEventListener('inventory:barcode-match',function(e){cancelProductOpen();barcodeHandle=e.detail.handle;var p=products.find(function(x){return x.handle===barcodeHandle}),matched=p&&(p.variants||[]).find(function(v){return String(v.sku||'').trim().toLowerCase()===e.detail.sku.trim().toLowerCase()});if(p&&typeof activeStore!=='undefined')activeStore=String(p.collection||'')==='SANKI Funky'?'stockly':'sanki';mode=matched?(Number(matched.availableQty||0)>0?'all':'outOfStock'):p&&!view.includes(p,'all')?'outOfStock':'all';filters={};page=1;q=e.detail.sku.trim().toLowerCase();document.getElementById('search').value=e.detail.sku;expandedHandle=p?p.handle:'';normalizeFilters();render();if(p)loadDetails(p)});
window.addEventListener('inventory:open-product',function(e){requestProductOpen(e.detail.handle)});
})();
