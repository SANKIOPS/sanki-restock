'use strict';
// Product-only lookup: no stock quantities, costs, customer data or financial writes.
const cache=new Map(),pending=new Map(),TTL=6*3600000;
const safe=value=>{try{const u=new URL(value);return u.protocol==='https:'?u.href:'';}catch{return '';}};
async function load(items,client,now=Date.now()){
 const ids=[...new Set((items||[]).map(i=>String(i.productId||'')).filter(id=>/^\d+$/.test(id)))].slice(0,100);
 const missing=ids.filter(id=>!cache.has(id)||now-cache.get(id).at>TTL);
 if(missing.length){
  const key=missing.slice().sort().join(',');let request=pending.get(key);
  if(!request){request=(async()=>{
   const r=await client.request('/admin/api/2024-01/products.json?ids='+encodeURIComponent(key)+'&limit=100&fields=id,image,images,variants',{timeout:15000,maxRetries:1});
   if(!r.ok)throw Error('Product photos are temporarily unavailable ('+r.status+').');
   const body=await r.json();if(!Array.isArray(body.products))throw Error('Unexpected product photo response.');
   for(const p of body.products){const id=String(p.id);if(!missing.includes(id))continue;const main=safe(p.image?.src),variants=new Map();for(const image of p.images||[])for(const variant of image.variant_ids||[])variants.set(String(variant),safe(image.src));
    const rows=[{productId:id,image:main},...(p.variants||[]).map(v=>({productId:id,variantId:String(v.id),sku:v.sku||'',image:variants.get(String(v.id))||main}))];cache.set(id,{at:now,rows});
   }
   for(const id of missing)if(!cache.has(id))cache.set(id,{at:now,rows:[]});
   while(cache.size>2000)cache.delete(cache.keys().next().value);
  })().finally(()=>pending.delete(key));pending.set(key,request);}await request;
 }
 return ids.flatMap(id=>cache.get(id)?.rows||[]).filter(row=>row.image);
}
module.exports={load};
