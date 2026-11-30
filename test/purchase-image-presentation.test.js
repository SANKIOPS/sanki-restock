'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),os=require('os'),path=require('path');
const root=fs.mkdtempSync(path.join(os.tmpdir(),'purchase-gallery-'));process.env.DATA_PATH=path.join(root,'data.json');process.env.PROCUREMENT_PATH=path.join(root,'procurement.json');process.env.SHOPIFY_STORE='test.myshopify.com';process.env.SHOPIFY_ACCESS_TOKEN='test';
const {createDraftProduct}=require('../modules/procurement'),{shopifyClient}=require('../modules/shopify-client');
const fixture=require('./listing-photo-fixture');fs.mkdirSync(path.join(root,'procurement-photos'),{recursive:true});fs.writeFileSync(path.join(root,'procurement-photos','result.jpg'),fixture);
const order=['front','detail','angle','back','product'];let current,field,body,stock=[],metaWrites=0,broken=false;
shopifyClient.request=async(url,options={})=>{
 const data=options.body?JSON.parse(options.body):{},method=options.method||'GET';let result={};
 if(method==='POST'&&/\/products.json$/.test(url)){body=data.product;current={id:71,handle:'shirt',title:'Shirt',status:'draft',images:body.images.map((im,n)=>({id:100+n,alt:im.alt,position:n+1})),variants:body.variants.map((v,n)=>({...v,id:n+1,inventory_item_id:200+n,image_id:null}))};result={product:current};}
 else if(method==='POST'&&url.includes('/metafields.json')){metaWrites++;field={...data.metafield,id:5};result={metafield:field};}
 else if(method==='PUT'&&url.includes('/images/')){for(const v of current.variants)if(data.image.variant_ids.includes(v.id))v.image_id=data.image.id;result={image:data.image};}
 else if(method==='GET'&&url.includes('/metafields.json'))result={metafields:[field]};
 else if(method==='GET'&&url.includes('/products/71.json'))result={product:{...current,status:broken?'active':'draft'}};
 else if(method==='POST'&&url.includes('/inventory_levels/set.json'))stock.push(data);
 else throw Error('Unexpected Shopify operation '+method+' '+url);
 return{ok:true,status:200,json:async()=>structuredClone(result),text:async()=>JSON.stringify(result)};
};
const product=()=>({colour:'Brown',productType:'Shirt',seo:{title:'Shirt',handle:'shirt',bodyHtml:'<p>Shirt</p>',imageAlt:'Brown shirt',metaTitle:'Shirt',metaDescription:'Brown shirt',tags:['Casuals']},variants:[{sizeCode:'S',sku:'SKU-S',qty:3,price:1299},{sizeCode:'M',sku:'SKU-M',qty:2,price:1299}],images:order.map(view=>({url:'/api/procurement/photo/result.jpg',reviewView:view,reviewJobId:'approved-job',alt:'SANKI review approved-job '+view}))});
test.after(()=>fs.rmSync(root,{recursive:true,force:true}));
test('new purchase draft carries five-view order and approved thumbnail mapping without changing sizes or activation',async()=>{
 const p=product(),result=await createDraftProduct(p,'44');assert.equal(result.imagesUploaded,5);assert.equal(body.status,'draft');assert.deepEqual(body.images.map(i=>i.alt),order.map(v=>'SANKI review approved-job '+v));assert.deepEqual(body.variants.map(v=>[v.option2,v.sku]),[['S','SKU-S'],['M','SKU-M']]);assert.deepEqual(stock.map(s=>s.available),[3,2]);assert.equal(metaWrites,1);const mapping=JSON.parse(field.value);assert.equal(mapping.variants['1'].front,'SANKI review approved-job front');assert.equal(mapping.variants['2'].detail,'SANKI review approved-job detail');assert.ok(current.variants.every(v=>v.image_id===100));
});
test('unconfirmed draft presentation stops before stock setup and retains the created product receipt',async()=>{
 broken=true;stock=[];let receipt;await assert.rejects(createDraftProduct(product(),'44',{onCreated:r=>receipt=r}),/not confirmed/);assert.equal(receipt.productId,'71');assert.equal(stock.length,0);broken=false;
});
